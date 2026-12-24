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

    var columns = try Columns.init(allocator, &reader);
    defer columns.deinit(allocator);

    var most_rows: u128 = 0;
    if (json_mode) {
        // A negative count is an error of the read.
        for (reader.metadata.row_groups) |rg| most_rows = @max(most_rows, std.math.cast(u64, rg.num_rows) orelse 0);
    } else {
        most_rows = try helpers.rowCount(reader.metadata.row_groups);
    }
    const values = most_rows *| columns.names.len;
    if (values > max_values) {
        try stderr.print("Error: {} values (rows times columns) would be held at once, more than the limit of {}. Raise it with --max-values.\n", .{ values, max_values });
        try stderr.flush();
        std.process.exit(1);
    }

    const printed = if (json_mode)
        outputJson(allocator, &reader, columns, stdout)
    else
        printTable(allocator, &reader, columns, std.math.maxInt(usize), stdout);
    printed catch |err| switch (err) {
        error.AllocationLimitExceeded => {
            try stdout.flush();
            try helpers.exitAtLimit(stderr);
        },
        else => return err,
    };

    try stdout.flush();
}

/// The top-level columns of a file: their names, and their types as far as printing needs
/// them, which is which integers are unsigned.
pub const Columns = struct {
    names: []const []const u8,
    /// The Arrow schema of the file's columns; `children[i]` is the type of column `i`.
    types: parquet.ArrowSchema,

    pub fn init(allocator: std.mem.Allocator, reader: *const parquet.DynamicReader) !Columns {
        // The Arrow schema follows the schema tree that the row values are assembled from. A
        // leaf keeps no annotation but its signedness, because no other changes how a value
        // prints, and an invalid one must not end the export.
        const elements = try allocator.dupe(parquet.format.SchemaElement, reader.getSchema());
        defer allocator.free(elements);
        for (elements) |*element| {
            if (element.num_children != null) continue;
            const unsigned = parquet.format.isUnsigned(element.logical_type, element.converted_type);
            element.logical_type = null;
            element.converted_type = null;
            if (unsigned) element.converted_type = switch (element.type_ orelse continue) {
                .int32 => parquet.format.ConvertedType.UINT_32,
                .int64 => parquet.format.ConvertedType.UINT_64,
                else => null,
            };
        }
        var metadata = reader.metadata;
        metadata.schema = elements;
        var types = try parquet.exportSchemaAsArrow(allocator, metadata);
        errdefer types.doRelease();

        const indices = try parquet.format.topLevelIndices(allocator, elements);
        defer allocator.free(indices);
        // Chunks under a schema without columns are rows that no read would show.
        if (indices.len == 0) for (reader.metadata.row_groups) |rg| {
            if (rg.columns.len > 0) return error.InvalidSchema;
        };
        const names = try allocator.alloc([]const u8, indices.len);
        for (names, indices) |*name, index| name.* = elements[index].name;
        return .{ .names = names, .types = types };
    }

    pub fn deinit(self: *Columns, allocator: std.mem.Allocator) void {
        allocator.free(self.names);
        self.types.doRelease();
    }
};

/// The type of child `i` of `parent`.
fn child(parent: *const parquet.ArrowSchema, i: usize) *const parquet.ArrowSchema {
    return parent.children.?[i];
}

fn outputJson(
    allocator: std.mem.Allocator,
    reader: *parquet.DynamicReader,
    columns: Columns,
    writer: *std.Io.Writer,
) !void {
    var iter = reader.rowIterator();
    defer iter.deinit();

    while (try iter.next()) |row| {
        try writer.writeAll("{");
        for (row.values, columns.names, 0..) |val, name, col_idx| {
            if (col_idx > 0) try writer.writeAll(",");
            try writeJsonString(writer, name);
            try writer.writeAll(":");
            try writeJsonValue(allocator, writer, val, child(&columns.types, col_idx));
        }
        try writer.writeAll("}\n");
    }
}

/// The most bytes that a table cell is padded to. One long name or value would otherwise make
/// every row as long.
const max_padding = 256;

/// Prints the first `max_rows` rows as a table.
pub fn printTable(
    allocator: std.mem.Allocator,
    reader: *parquet.DynamicReader,
    columns: Columns,
    max_rows: usize,
    writer: *std.Io.Writer,
) !void {
    const column_names = columns.names;
    const total_rows = try helpers.rowCount(reader.metadata.row_groups);
    const rows_to_show: usize = safe.cast(@min(total_rows, max_rows)) catch unreachable; // at most max_rows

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
                    const cell = try formatCellValue(allocator, value, child(&columns.types, col_idx));
                    cells[col_idx] = cell;
                    col_widths[col_idx] = @max(col_widths[col_idx], cell.len);
                }
            }
        }
    }

    for (col_widths) |*width| width.* = @min(width.*, max_padding);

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

fn writeJsonValue(allocator: std.mem.Allocator, writer: *std.Io.Writer, val: parquet.Value, column_type: *const parquet.ArrowSchema) !void {
    switch (val) {
        .null_val => try writer.writeAll("null"),
        .bool_val => |v| try writer.writeAll(if (v) "true" else "false"),
        .int32_val => |v| try writeInt(writer, v, column_type),
        .int64_val => |v| try writeInt(writer, v, column_type),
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
                try writeJsonValue(allocator, writer, item, child(column_type, 0));
            }
            try writer.writeAll("]");
        },
        .map_val => |entries| {
            const entry_type = child(column_type, 0);
            try writer.writeAll("{");
            for (entries, 0..) |entry, i| {
                if (i > 0) try writer.writeAll(",");
                if (entry.key.asBytes()) |k| {
                    try writeJsonString(writer, k);
                } else {
                    // A JSON key is a string: the key's own JSON, escaped.
                    var key: std.Io.Writer.Allocating = .init(allocator);
                    defer key.deinit();
                    try writeJsonValue(allocator, &key.writer, entry.key, child(entry_type, 0));
                    try writeJsonString(writer, key.written());
                }
                try writer.writeAll(":");
                try writeJsonValue(allocator, writer, entry.value, child(entry_type, 1));
            }
            try writer.writeAll("}");
        },
        .struct_val => |fields| {
            try writer.writeAll("{");
            for (fields, 0..) |field, i| {
                if (i > 0) try writer.writeAll(",");
                try writeJsonString(writer, field.name);
                try writer.writeAll(":");
                try writeJsonValue(allocator, writer, field.value, child(column_type, i));
            }
            try writer.writeAll("}");
        },
    }
}

/// Writes an integer of a column of `column_type`; an unsigned one holds the bits of its value.
fn writeInt(writer: *std.Io.Writer, v: anytype, column_type: *const parquet.ArrowSchema) !void {
    const Unsigned = @Int(.unsigned, @bitSizeOf(@TypeOf(v)));
    switch (column_type.format[0]) {
        'I', 'L' => try writer.print("{}", .{@as(Unsigned, @bitCast(v))}),
        else => try writer.print("{}", .{v}),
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

fn formatCellValue(allocator: std.mem.Allocator, val: parquet.Value, column_type: *const parquet.ArrowSchema) ![]const u8 {
    return switch (val) {
        .null_val => try allocator.dupe(u8, "null"),
        .bool_val => |v| try allocator.dupe(u8, if (v) "true" else "false"),
        .float_val => |v| try formatFloat(allocator, f32, v),
        .double_val => |v| try formatFloat(allocator, f64, v),
        .bytes_val => |v| try formatStringForTable(allocator, v),
        .fixed_bytes_val => |v| try formatStringForTable(allocator, v),
        // Integers and nested values print as in JSON.
        .int32_val, .int64_val, .list_val, .map_val, .struct_val => blk: {
            var out: std.Io.Writer.Allocating = .init(allocator);
            defer out.deinit();
            try writeJsonValue(allocator, &out.writer, val, column_type);
            break :blk try out.toOwnedSlice();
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
