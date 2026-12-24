//! Stats command - displays parquet file statistics

const std = @import("std");
const parquet = @import("parquet");
const helpers = @import("../helpers.zig");

pub fn run(allocator: std.mem.Allocator, io: std.Io, file_path: []const u8) !void {
    var stdout_buf: [8192]u8 = undefined;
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

    // Get file size
    const file_stat = file.stat(io) catch |err| {
        try stderr.print("Error: Cannot stat file: {}\n", .{err});
        try stderr.flush();
        std.process.exit(1);
    };
    const file_size = file_stat.size;

    // Create reader
    var reader = parquet.openFileDynamic(allocator, file, io, .{}) catch |err| {
        try stderr.print("Error: Cannot read parquet file: {}\n", .{err});
        try stderr.flush();
        std.process.exit(1);
    };
    defer reader.deinit();

    var leaves = try helpers.Leaves.init(allocator, reader.getSchema());
    defer leaves.deinit();
    const rows = helpers.rowCount(reader.metadata.row_groups) catch |err| {
        try stderr.print("Error: Cannot count the rows: {}\n", .{err});
        try stderr.flush();
        std.process.exit(1);
    };

    // Determine compression codec(s) used
    var compression_set = std.AutoHashMap(parquet.format.CompressionCodec, void).init(allocator);
    defer compression_set.deinit();

    for (reader.metadata.row_groups) |rg| {
        for (rg.columns) |col| {
            if (col.meta_data) |meta| {
                compression_set.put(meta.codec, {}) catch {};
            }
        }
    }

    // Print stats
    try stdout.print("File: {s}\n", .{file_path});
    try helpers.formatFileSize(stdout, file_size);
    try stdout.print("Rows: {}\n", .{rows});
    try stdout.print("Row Groups: {}\n", .{reader.getNumRowGroups()});
    try stdout.print("Columns: {}\n", .{leaves.columns.len});

    // Print compression
    try stdout.writeAll("Compression: ");
    var first = true;
    var iter = compression_set.keyIterator();
    while (iter.next()) |codec| {
        if (!first) try stdout.writeAll(", ");
        try stdout.writeAll(helpers.codecToString(codec.*));
        first = false;
    }
    if (first) try stdout.writeAll("(none)");
    try stdout.writeAll("\n");

    // Print created_by if available
    if (reader.metadata.created_by) |created_by| {
        try stdout.print("Created by: {f}\n", .{helpers.text(created_by)});
    }

    // Print version
    try stdout.print("Format version: {}\n", .{reader.metadata.version});

    // Print key-value metadata if present
    if (reader.metadata.key_value_metadata) |kvs| {
        try stdout.writeAll("\nMetadata:\n");
        for (kvs) |kv| {
            try stdout.print("  {f}: {f}\n", .{ helpers.text(kv.key), helpers.text(kv.value orelse "(null)") });
        }
    }

    // Print row group details
    if (reader.getNumRowGroups() > 1) {
        try stdout.writeAll("\nRow Groups:\n");
        for (reader.metadata.row_groups, 0..) |rg, i| {
            try stdout.print("  [{:>2}] {} rows, {} bytes\n", .{
                i,
                rg.num_rows,
                rg.total_byte_size,
            });
        }
    }

    // Print column statistics (for first row group)
    try stdout.writeAll("\nColumn Statistics:\n");
    for (leaves.columns, leaves.paths, 0..) |leaf, path, col_idx| {
        const stats = reader.getColumnStatistics(col_idx, 0);

        try stdout.print("  [{:>2}] {f} ({s}): ", .{
            col_idx,
            helpers.text(path),
            helpers.physicalTypeToString(leaf.physicalType()),
        });

        if (stats) |s| {
            try stdout.writeAll("min=");
            try helpers.printStatValue(stdout, s.getMinBytes(), leaf);

            try stdout.writeAll(", max=");
            try helpers.printStatValue(stdout, s.getMaxBytes(), leaf);

            if (s.null_count) |nc| {
                try stdout.print(", nulls={}", .{nc});
            }
            try stdout.writeAll("\n");
        } else {
            try stdout.writeAll("(no statistics)\n");
        }
    }

    try stdout.flush();
}
