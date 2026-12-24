//! Column command - per-column deep dive across all row groups
//!
//! Usage:
//!   pqi column <file>                     -- all columns summary
//!   pqi column <file> <col1> [col2...]    -- detailed view for named columns
//!
//! A nested column is named by its dotted path, such as `address.city`; its own name (`city`)
//! serves when no other column has it. `[2]` names a column by the number that `pqi rowgroups`
//! and the message for an ambiguous name print.

const std = @import("std");
const parquet = @import("parquet");
const helpers = @import("../helpers.zig");

pub fn run(allocator: std.mem.Allocator, io: std.Io, file_path: []const u8, column_names: []const []const u8) !void {
    var stdout_buf: [8192]u8 = undefined;
    var stdout_writer = std.Io.File.stdout().writerStreaming(io, &stdout_buf);
    const stdout = &stdout_writer.interface;

    var stderr_buf: [4096]u8 = undefined;
    var stderr_writer = std.Io.File.stderr().writerStreaming(io, &stderr_buf);
    const stderr = &stderr_writer.interface;

    const file = std.Io.Dir.cwd().openFile(io, file_path, .{}) catch |err| {
        try stderr.print("Error: Cannot open file '{s}': {}\n", .{ file_path, err });
        try stderr.flush();
        std.process.exit(1);
    };
    defer file.close(io);

    var reader = parquet.openFileDynamic(allocator, file, io, .{}) catch |err| {
        try stderr.print("Error: Cannot read parquet file: {}\n", .{err});
        try stderr.flush();
        std.process.exit(1);
    };
    defer reader.deinit();

    var leaves = try helpers.Leaves.init(allocator, reader.getSchema(), &.{});
    defer leaves.deinit();

    if (column_names.len == 0) {
        try printAllColumnsSummary(stdout, &reader, &leaves);
    } else {
        // Every name is selected before anything is printed: a bad one ends the command.
        const selected = try allocator.alloc(usize, column_names.len);
        defer allocator.free(selected);
        for (selected, column_names) |*index, name| index.* = try selectLeaf(stderr, &leaves, name);

        for (selected, 0..) |index, i| {
            if (i > 0) try stdout.writeAll("\n");
            try printColumnDetail(stdout, &reader, leaves.columns[index], leaves.wholePath(index));
        }
    }

    try stdout.flush();
}

/// The column that `name` names: the one with that dotted path, or else the one whose own name
/// it is, or else the one of that number in brackets. Exits with an error when no column or
/// several have it.
fn selectLeaf(stderr: *std.Io.Writer, leaves: *const helpers.Leaves, name: []const u8) !usize {
    var matches: Matches = .{ .leaves = leaves, .name = name, .by_path = for (0..leaves.columns.len) |index| {
        if (leaves.path(index).eql(name)) break true;
    } else false };
    if (matches.next()) |first| {
        var other = matches.next() orelse return first;
        try stderr.print("Error: Column name '{f}' is ambiguous. Columns with it:\n  [{}] {f}\n", .{ helpers.text(name), first, leaves.path(first) });
        while (true) {
            try stderr.print("  [{}] {f}\n", .{ other, leaves.path(other) });
            other = matches.next() orelse break;
        }
        try stderr.writeAll("Name one by its number, such as '[0]'.\n");
    } else if (numberedLeaf(leaves, name)) |index| {
        return index;
    } else {
        try stderr.print("Error: Column '{f}' not found\n", .{helpers.text(name)});
    }
    try stderr.flush();
    std.process.exit(1);
}

/// The column that `name` gives by number, such as `[2]`, or `[ 2]` as `pqi rowgroups` pads it;
/// null when it gives none.
fn numberedLeaf(leaves: *const helpers.Leaves, name: []const u8) ?usize {
    if (name.len < 2 or name[0] != '[' or name[name.len - 1] != ']') return null;
    const index = std.fmt.parseUnsigned(usize, std.mem.trimStart(u8, name[1 .. name.len - 1], " "), 10) catch return null;
    return if (index < leaves.columns.len) index else null;
}

/// The indices of the columns whose dotted path, or else whose own name, is `name`.
const Matches = struct {
    leaves: *const helpers.Leaves,
    name: []const u8,
    by_path: bool,
    index: usize = 0,

    fn next(self: *Matches) ?usize {
        while (self.index < self.leaves.columns.len) {
            const index = self.index;
            self.index += 1;
            const matched = if (self.by_path)
                self.leaves.path(index).eql(self.name)
            else
                std.mem.eql(u8, self.leaves.columns[index].element.name, self.name);
            if (matched) return index;
        }
        return null;
    }
};

fn printAllColumnsSummary(
    stdout: *std.Io.Writer,
    reader: *parquet.DynamicReader,
    leaves: *const helpers.Leaves,
) !void {
    var logical_type_buf: [64]u8 = undefined;

    for (leaves.columns, 0..) |leaf, col_idx| {
        const elem = leaf.element;

        try stdout.print("{f}: {s}", .{
            leaves.path(col_idx),
            helpers.physicalTypeToString(leaf.physicalType()),
        });

        if (elem.logical_type) |lt| {
            const lt_str = lt.toDetailedString(&logical_type_buf);
            try stdout.print("/{f}", .{helpers.text(lt_str)});
        }

        try stdout.print(" ({s})", .{helpers.repetitionToString(elem.repetition_type)});

        // Aggregate across row groups. The counts come from the file, so the sums saturate.
        var total_values: i64 = 0;
        var total_nulls: i64 = 0;
        var total_compressed: i64 = 0;
        var total_uncompressed: i64 = 0;
        var has_nulls = false;

        for (reader.metadata.row_groups) |rg| {
            if (col_idx >= rg.columns.len) continue;
            if (rg.columns[col_idx].meta_data) |meta| {
                total_values +|= meta.num_values;
                total_compressed +|= meta.total_compressed_size;
                total_uncompressed +|= meta.total_uncompressed_size;
                if (meta.statistics) |stats| {
                    if (stats.null_count) |nc| {
                        total_nulls +|= nc;
                        has_nulls = true;
                    }
                }
            }
        }

        try stdout.print(", values: {}", .{total_values});
        if (has_nulls and total_nulls > 0) {
            try stdout.print(", nulls: {}", .{total_nulls});
        }
        try stdout.print(", compressed: {} bytes", .{total_compressed});
        if (total_uncompressed != total_compressed) {
            try stdout.print(", uncompressed: {} bytes", .{total_uncompressed});
        }
        try stdout.writeAll("\n");
    }
}

fn printColumnDetail(
    stdout: *std.Io.Writer,
    reader: *parquet.DynamicReader,
    leaf: parquet.format.ColumnInfo,
    path: helpers.Leaves.Path,
) !void {
    const elem = leaf.element;

    var logical_type_buf: [64]u8 = undefined;

    try stdout.print("Column: {f}\n", .{path});
    try stdout.print("  Physical type: {s}\n", .{helpers.physicalTypeToString(leaf.physicalType())});
    if (elem.logical_type) |lt| {
        try stdout.print("  Logical type:  {f}\n", .{helpers.text(lt.toDetailedString(&logical_type_buf))});
    }
    try stdout.print("  Repetition:    {s}\n", .{helpers.repetitionToString(elem.repetition_type)});
    if (elem.type_ == .fixed_len_byte_array) {
        if (elem.type_length) |len| {
            try stdout.print("  Type length:   {}\n", .{len});
        }
    }

    // Per-row-group detail
    for (reader.metadata.row_groups, 0..) |rg, rg_idx| {
        if (leaf.column_index >= rg.columns.len) continue;
        const meta = rg.columns[leaf.column_index].meta_data orelse continue;

        try stdout.print("\n  Row Group {}:\n", .{rg_idx});

        // Encodings
        try stdout.writeAll("    Encodings:    ");
        for (meta.encodings, 0..) |enc, i| {
            if (i > 0) try stdout.writeAll(", ");
            try stdout.writeAll(helpers.encodingToString(enc));
        }
        try stdout.writeAll("\n");

        try stdout.print("    Codec:        {s}\n", .{helpers.codecToString(meta.codec)});
        try stdout.print("    Values:       {}\n", .{meta.num_values});
        try stdout.print("    Compressed:   {} bytes\n", .{meta.total_compressed_size});
        try stdout.print("    Uncompressed: {} bytes\n", .{meta.total_uncompressed_size});

        if (meta.dictionary_page_offset) |dpo| {
            if (dpo > 0) {
                try stdout.writeAll("    Dictionary:   yes\n");
            }
        }

        if (meta.statistics) |stats| {
            if (stats.null_count) |nc| {
                try stdout.print("    Null count:   {}\n", .{nc});
            }
            if (stats.distinct_count) |dc| {
                try stdout.print("    Distinct:     {}\n", .{dc});
            }
            if (stats.getMinBytes() != null) {
                try stdout.writeAll("    Min:          ");
                try helpers.printStatValue(stdout, stats.getMinBytes(), leaf);
                try stdout.writeAll("\n");
            }
            if (stats.getMaxBytes() != null) {
                try stdout.writeAll("    Max:          ");
                try helpers.printStatValue(stdout, stats.getMaxBytes(), leaf);
                try stdout.writeAll("\n");
            }
        }
    }
}
