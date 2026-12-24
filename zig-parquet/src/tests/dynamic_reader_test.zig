//! Tests for DynamicReader
//!
//! Verifies schema-agnostic reading by writing with DynamicWriter
//! and reading back with DynamicReader.

const std = @import("std");
const io = std.testing.io;
const parquet = @import("../lib.zig");
const DynamicReader = parquet.DynamicReader;
const DynamicWriter = parquet.DynamicWriter;
const TypeInfo = parquet.TypeInfo;
const Value = parquet.Value;
const Row = parquet.Row;
const build_options = @import("build_options");
const read_helpers = @import("read_helpers.zig");
const TestFile = read_helpers.TestFile;
const freeRows = read_helpers.freeRows;

// =============================================================================
// Test: Basic primitives roundtrip
// =============================================================================

// =============================================================================
// Test: String columns roundtrip
// =============================================================================

// =============================================================================
// Test: Optional fields roundtrip
// =============================================================================

// =============================================================================
// Test: Multiple row groups
// =============================================================================

test "DynamicReader: multiple row groups" {
    const allocator = std.testing.allocator;

    const tmp_path = "test_dynamic_multirowgroup.parquet";
    defer std.Io.Dir.cwd().deleteFile(io, tmp_path) catch {};

    {
        const file = try std.Io.Dir.cwd().createFile(io, tmp_path, .{});
        defer file.close(io);

        var writer = try parquet.createFileDynamic(allocator, file, io);
        defer writer.deinit();

        try writer.addColumn("id", TypeInfo.int32, .{});
        try writer.addColumn("value", TypeInfo.int64, .{});
        writer.setRowGroupSize(2);
        try writer.begin();

        try writer.setInt32(0, 1);
        try writer.setInt64(1, 100);
        try writer.addRow();
        try writer.setInt32(0, 2);
        try writer.setInt64(1, 200);
        try writer.addRow();
        // auto-flush after 2 rows

        try writer.setInt32(0, 3);
        try writer.setInt64(1, 300);
        try writer.addRow();
        try writer.setInt32(0, 4);
        try writer.setInt64(1, 400);
        try writer.addRow();

        try writer.close();
    }

    var test_file = try TestFile.open(tmp_path);
    defer test_file.deinit();
    const reader = &test_file.reader;

    try std.testing.expectEqual(@as(usize, 2), reader.getNumRowGroups());
    try std.testing.expectEqual(@as(i64, 4), reader.getTotalNumRows());

    // Read first row group
    const rows1 = try reader.readAllRows(0);
    defer freeRows(allocator, rows1);

    try std.testing.expectEqual(@as(usize, 2), rows1.len);
    try std.testing.expectEqual(@as(?i32, 1), rows1[0].getColumn(0).?.asInt32());
    try std.testing.expectEqual(@as(?i32, 2), rows1[1].getColumn(0).?.asInt32());

    // Read second row group
    const rows2 = try reader.readAllRows(1);
    defer freeRows(allocator, rows2);

    try std.testing.expectEqual(@as(usize, 2), rows2.len);
    try std.testing.expectEqual(@as(?i32, 3), rows2[0].getColumn(0).?.asInt32());
    try std.testing.expectEqual(@as(?i32, 4), rows2[1].getColumn(0).?.asInt32());
}

// =============================================================================
// Test: Compression roundtrip
// =============================================================================

test "DynamicReader: compressed data roundtrip" {
    if (!build_options.supports_zstd) return;
    const allocator = std.testing.allocator;

    const tmp_path = "test_dynamic_compressed.parquet";
    defer std.Io.Dir.cwd().deleteFile(io, tmp_path) catch {};

    {
        const file = try std.Io.Dir.cwd().createFile(io, tmp_path, .{});
        defer file.close(io);

        var writer = try parquet.createFileDynamic(allocator, file, io);
        defer writer.deinit();

        try writer.addColumn("id", TypeInfo.int32, .{});
        try writer.addColumn("name", TypeInfo.string, .{});
        try writer.addColumn("value", TypeInfo.int64, .{});
        writer.setCompression(.zstd);
        try writer.begin();

        try writer.setInt32(0, 1);
        try writer.setBytes(1, "First");
        try writer.setInt64(2, 100);
        try writer.addRow();

        try writer.setInt32(0, 2);
        try writer.setBytes(1, "Second");
        try writer.setInt64(2, 200);
        try writer.addRow();

        try writer.close();
    }

    var test_file = try TestFile.open(tmp_path);
    defer test_file.deinit();
    const reader = &test_file.reader;

    const rows = try reader.readAllRows(0);
    defer freeRows(allocator, rows);

    try std.testing.expectEqual(@as(usize, 2), rows.len);
    try std.testing.expectEqual(@as(?i32, 1), rows[0].getColumn(0).?.asInt32());
    try std.testing.expectEqualStrings("First", rows[0].getColumn(1).?.asBytes().?);
    try std.testing.expectEqual(@as(?i64, 100), rows[0].getColumn(2).?.asInt64());
}

// =============================================================================
// Test: Dictionary encoding roundtrip
// =============================================================================
