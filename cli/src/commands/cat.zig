//! Cat command - outputs all rows of a parquet file

const std = @import("std");
const parquet = @import("parquet");
const helpers = @import("../helpers.zig");
const safe = parquet.safe;

pub const default_max_values = (parquet.AllocationLimits{}).max_row_values;

/// `max_values` limits the values (rows times columns) held at once: those of a row group in
/// JSON mode, those of the file for a table.
pub fn run(allocator: std.mem.Allocator, io: std.Io, file_path: []const u8, json_mode: bool, max_values: usize) !void {
    var stdout_buf: [16384]u8 = undefined;
    var stdout_writer = std.Io.File.stdout().writerStreaming(io, &stdout_buf);
    const stdout = &stdout_writer.interface;

    var stderr_buf: [4096]u8 = undefined;
    var stderr_writer = std.Io.File.stderr().writerStreaming(io, &stderr_buf);
    const stderr = &stderr_writer.interface;

    // Open the file
    const file = std.Io.Dir.cwd().openFile(io, file_path, .{}) catch |err| {
        try stderr.print("Error: Cannot open file '{s}': {}\n", .{ file_path, err });
        try stderr.flush();
        std.process.exit(1);
    };
    defer file.close(io);

    // Create dynamic reader — handles all types including INT96 and nested
    var reader = parquet.openFileDynamic(allocator, file, io, .{ .limits = .{ .max_row_values = max_values } }) catch |err| {
        try stderr.print("Error: Cannot read parquet file: {}\n", .{err});
        try stderr.flush();
        std.process.exit(1);
    };
    defer reader.deinit();

    const column_names = try getTopLevelColumnNames(allocator, reader.getSchema());
    defer allocator.free(column_names);

    var most_rows: i64 = if (json_mode) 0 else reader.getTotalNumRows();
    if (json_mode) for (reader.metadata.row_groups) |rg| {
        most_rows = @max(most_rows, rg.num_rows);
    };
    const values = (safe.cast(most_rows) catch 0) *| column_names.len;
    if (values > max_values) {
        try stderr.print("Error: {} values (rows times columns) would be held at once, more than the limit of {}. Raise it with --max-values.\n", .{ values, max_values });
        try stderr.flush();
        std.process.exit(1);
    }

    if (json_mode) {
        try outputJson(allocator, &reader, column_names, stdout);
    } else {
        try printTable(allocator, &reader, column_names, std.math.maxInt(usize), stdout);
    }

    try stdout.flush();
}

fn outputJson(
    allocator: std.mem.Allocator,
    reader: *parquet.DynamicReader,
    column_names: []const []const u8,
    writer: *std.Io.Writer,
) !void {
    var iter = reader.rowIterator();
    defer iter.deinit();

    while (try iter.next()) |row| {
        try writer.writeAll("{");
        for (row.values, 0..) |val, col_idx| {
            if (col_idx > 0) try writer.writeAll(",");
            if (col_idx < column_names.len) {
                try writeJsonString(writer, column_names[col_idx]);
            } else {
                try writer.print("\"col{d}\"", .{col_idx});
            }
            try writer.writeAll(":");
            try writeJsonValue(allocator, writer, val);
        }
        try writer.writeAll("}\n");
    }
}

/// Prints the first `max_rows` rows as a table.
pub fn printTable(
    allocator: std.mem.Allocator,
    reader: *parquet.DynamicReader,
    column_names: []const []const u8,
    max_rows: usize,
    writer: *std.Io.Writer,
) !void {
    const total_rows: usize = safe.cast(reader.getTotalNumRows()) catch 0;
    const rows_to_show = @min(max_rows, total_rows);

    if (rows_to_show == 0 or column_names.len == 0) {
        try writer.writeAll("(empty table)\n");
        return;
    }

    // Buffer all rows as formatted strings for column width calculation
    var all_rows: std.ArrayListUnmanaged([][]const u8) = .empty;
    defer {
        for (all_rows.items) |row| {
            for (row) |cell| allocator.free(cell);
            allocator.free(row);
        }
        all_rows.deinit(allocator);
    }

    var header: std.ArrayList([]const u8) = .empty;
    defer {
        for (header.items) |name| allocator.free(name);
        header.deinit(allocator);
    }
    var col_widths = try allocator.alloc(usize, column_names.len);
    defer allocator.free(col_widths);
    for (column_names, col_widths) |name, *width| {
        try header.ensureUnusedCapacity(allocator, 1);
        const shown = try std.fmt.allocPrint(allocator, "{f}", .{helpers.text(name)});
        header.appendAssumeCapacity(shown);
        width.* = shown.len;
    }

    for (0..reader.getNumRowGroups()) |rg_idx| {
        const first_row = all_rows.items.len;
        if (first_row == rows_to_show) break;
        var reads: helpers.ColumnReads = .{ .allocator = allocator, .reader = reader, .row_group = rg_idx, .num_columns = column_names.len };
        while (try reads.next()) |part| {
            defer part.deinit();
            const shown = part.rows[0..@min(part.rows.len, rows_to_show - first_row)];
            if (part.first_column == 0) for (shown) |_| {
                try all_rows.ensureUnusedCapacity(allocator, 1);
                const cells = try allocator.alloc([]const u8, column_names.len);
                @memset(cells, "");
                all_rows.appendAssumeCapacity(cells);
            };
            for (shown, all_rows.items[first_row..]) |row, cells| {
                for (row.values, part.first_column..) |value, col_idx| {
                    const cell = try formatCellValue(allocator, value);
                    cells[col_idx] = cell;
                    col_widths[col_idx] = @max(col_widths[col_idx], cell.len);
                }
            }
        }
    }

    // Print header
    try writer.writeAll("|");
    for (header.items, 0..) |name, i| {
        try writer.print(" {s:<[1]} |", .{ name, col_widths[i] });
    }
    try writer.writeAll("\n");

    // Print separator
    try writer.writeAll("|");
    for (col_widths) |width| {
        for (0..width + 2) |_| {
            try writer.writeByte('-');
        }
        try writer.writeAll("|");
    }
    try writer.writeAll("\n");

    // Print rows
    for (all_rows.items) |row| {
        try writer.writeAll("|");
        for (row, 0..) |cell, i| {
            try writer.print(" {s:<[1]} |", .{ cell, col_widths[i] });
        }
        try writer.writeAll("\n");
    }

    if (total_rows > rows_to_show) {
        try writer.print("\n({} of {} rows shown)\n", .{ rows_to_show, total_rows });
    }
}

// ============================================================================
// JSON formatting
// ============================================================================

fn writeJsonValue(allocator: std.mem.Allocator, writer: *std.Io.Writer, val: parquet.Value) !void {
    switch (val) {
        .null_val => try writer.writeAll("null"),
        .bool_val => |v| try writer.writeAll(if (v) "true" else "false"),
        .int32_val => |v| try writer.print("{}", .{v}),
        .int64_val => |v| try writer.print("{}", .{v}),
        .float_val => |v| try writeJsonFloat(f32, v, writer),
        .double_val => |v| try writeJsonFloat(f64, v, writer),
        .bytes_val => |v| try writeJsonString(writer, v),
        .fixed_bytes_val => |v| {
            if (isPrintable(v)) {
                try writeJsonString(writer, v);
            } else {
                try writeJsonHex(writer, v);
            }
        },
        .list_val => |items| {
            try writer.writeAll("[");
            for (items, 0..) |item, i| {
                if (i > 0) try writer.writeAll(",");
                try writeJsonValue(allocator, writer, item);
            }
            try writer.writeAll("]");
        },
        .map_val => |entries| {
            try writer.writeAll("{");
            for (entries, 0..) |entry, i| {
                if (i > 0) try writer.writeAll(",");
                if (entry.key.asBytes()) |k| {
                    try writeJsonString(writer, k);
                } else {
                    // A JSON key is a string: the key's own JSON, escaped.
                    var key: std.Io.Writer.Allocating = .init(allocator);
                    defer key.deinit();
                    try writeJsonValue(allocator, &key.writer, entry.key);
                    try writeJsonString(writer, key.written());
                }
                try writer.writeAll(":");
                try writeJsonValue(allocator, writer, entry.value);
            }
            try writer.writeAll("}");
        },
        .struct_val => |fields| {
            try writer.writeAll("{");
            for (fields, 0..) |field, i| {
                if (i > 0) try writer.writeAll(",");
                try writeJsonString(writer, field.name);
                try writer.writeAll(":");
                try writeJsonValue(allocator, writer, field.value);
            }
            try writer.writeAll("}");
        },
    }
}

fn writeJsonFloat(comptime T: type, v: T, writer: *std.Io.Writer) !void {
    if (std.math.isInf(v)) {
        try writer.writeAll(if (v < 0) "\"-inf\"" else "\"inf\"");
    } else if (std.math.isNan(v)) {
        try writer.writeAll("\"nan\"");
    } else {
        try writer.print("{d}", .{v});
    }
}

fn writeJsonString(writer: *std.Io.Writer, s: []const u8) !void {
    try writer.writeAll("\"");
    var chars: helpers.CharIterator = .{ .bytes = s };
    while (chars.next()) |char| {
        // JSON text is UTF-8: a byte that is not becomes the replacement character.
        const code = char.code orelse std.unicode.replacement_character;
        switch (code) {
            '"' => try writer.writeAll("\\\""),
            '\\' => try writer.writeAll("\\\\"),
            '\n' => try writer.writeAll("\\n"),
            '\r' => try writer.writeAll("\\r"),
            '\t' => try writer.writeAll("\\t"),
            else => if (char.code == null or helpers.isControl(code)) {
                try writer.print("\\u{x:0>4}", .{code});
            } else {
                try writer.writeAll(char.bytes);
            },
        }
    }
    try writer.writeAll("\"");
}

fn writeJsonHex(writer: *std.Io.Writer, data: []const u8) !void {
    try writer.writeAll("\"");
    for (data) |b| {
        try writer.print("{x:0>2}", .{b});
    }
    try writer.writeAll("\"");
}

// ============================================================================
// Table cell formatting
// ============================================================================

fn formatCellValue(allocator: std.mem.Allocator, val: parquet.Value) ![]const u8 {
    return switch (val) {
        .null_val => try allocator.dupe(u8, "null"),
        .bool_val => |v| try allocator.dupe(u8, if (v) "true" else "false"),
        .int32_val => |v| try std.fmt.allocPrint(allocator, "{}", .{v}),
        .int64_val => |v| try std.fmt.allocPrint(allocator, "{}", .{v}),
        .float_val => |v| try formatFloat(allocator, f32, v),
        .double_val => |v| try formatFloat(allocator, f64, v),
        .bytes_val => |v| try formatStringForTable(allocator, v),
        .fixed_bytes_val => |v| try formatStringForTable(allocator, v),
        .list_val, .map_val, .struct_val => blk: {
            var out: std.Io.Writer.Allocating = .init(allocator);
            defer out.deinit();
            out.writer.print("{}", .{val}) catch return error.OutOfMemory;
            break :blk try std.fmt.allocPrint(allocator, "{f}", .{helpers.text(out.written())});
        },
    };
}

fn formatFloat(allocator: std.mem.Allocator, comptime T: type, v: T) ![]const u8 {
    if (std.math.isInf(v)) {
        return try allocator.dupe(u8, if (v < 0) "-inf" else "inf");
    } else if (std.math.isNan(v)) {
        return try allocator.dupe(u8, "nan");
    }
    return try std.fmt.allocPrint(allocator, "{d}", .{v});
}

fn formatStringForTable(allocator: std.mem.Allocator, data: []const u8) ![]const u8 {
    if (!isPrintable(data)) {
        if (data.len > 16) {
            var buf = try allocator.alloc(u8, 16 * 2 + 3);
            for (0..16) |i| {
                _ = std.fmt.bufPrint(buf[i * 2 ..][0..2], "{x:0>2}", .{data[i]}) catch unreachable;
            }
            buf[32] = '.';
            buf[33] = '.';
            buf[34] = '.';
            return buf;
        }
        var buf = try allocator.alloc(u8, data.len * 2);
        for (data, 0..) |b, i| {
            _ = std.fmt.bufPrint(buf[i * 2 ..][0..2], "{x:0>2}", .{b}) catch unreachable;
        }
        return buf;
    }

    if (data.len > 50) {
        // Cut before a UTF-8 sequence, not inside it.
        var end: usize = 47;
        while (end > 44 and data[end] & 0xc0 == 0x80) end -= 1;
        return try std.fmt.allocPrint(allocator, "{f}...", .{helpers.text(data[0..end])});
    }
    return try std.fmt.allocPrint(allocator, "{f}", .{helpers.text(data)});
}

fn isPrintable(data: []const u8) bool {
    for (data) |c| {
        if (c < 32 and c != '\t' and c != '\n' and c != '\r') return false;
    }
    return true;
}

// ============================================================================
// Schema helpers
// ============================================================================

pub fn getTopLevelColumnNames(
    allocator: std.mem.Allocator,
    schema_elements: []const parquet.format.SchemaElement,
) ![]const []const u8 {
    if (schema_elements.len == 0) return try allocator.alloc([]const u8, 0);

    if (schema_elements[0].num_children == null) {
        // Flat schema: all leaf elements are top-level columns
        var count: usize = 0;
        for (schema_elements[1..]) |elem| {
            if (elem.type_ != null and elem.num_children == null) count += 1;
        }
        var names = try allocator.alloc([]const u8, count);
        var idx: usize = 0;
        for (schema_elements[1..]) |elem| {
            if (elem.type_ != null and elem.num_children == null) {
                names[idx] = elem.name;
                idx += 1;
            }
        }
        return names;
    }

    const indices = try parquet.format.topLevelIndices(allocator, schema_elements);
    defer allocator.free(indices);
    const names = try allocator.alloc([]const u8, indices.len);
    for (names, indices) |*name, idx| name.* = schema_elements[idx].name;
    return names;
}
