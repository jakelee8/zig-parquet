//! Basic round-trip tests for the Parquet writer
//!
//! Tests write files using the Writer API and read them back with the DynamicReader
//! to verify correctness for all physical types.

const std = @import("std");
const io = std.testing.io;
const parquet = @import("../lib.zig");
const helpers = @import("write_helpers.zig");
const format = parquet.format;
const build_options = @import("build_options");

/// Writes `data` to `columns` and reads it back.
fn expectRoundTrip(columns: []const parquet.ColumnDef, data: anytype) !void {
    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();
    try tmp.writeColumns(columns, data);

    var reader = try tmp.openReader();
    defer reader.deinit();
    try std.testing.expectEqual(@as(i64, @intCast(data[0].len)), reader.metadata.num_rows);
    try std.testing.expectEqual(@as(usize, 1), reader.metadata.row_groups.len);
    try helpers.expectColumns(&reader, data);
}

test "round-trip i64 column" {
    try expectRoundTrip(
        &.{.{ .name = "id", .type_ = .int64, .optional = false }},
        .{&[_]i64{ 1, 2, 3, 4, 5, 100, -50, 0, 999999, -123456 }},
    );
}

test "round-trip nullable i64 column" {
    try expectRoundTrip(
        &.{.{ .name = "value", .type_ = .int64, .optional = true }},
        .{&[_]?i64{ 1, null, 3, null, 5 }},
    );
}

test "round-trip double column" {
    try expectRoundTrip(
        &.{.{ .name = "price", .type_ = .double, .optional = false }},
        .{&[_]f64{ 1.5, 2.25, 3.125, -4.5, 0.0 }},
    );
}

test "round-trip multiple columns" {
    try expectRoundTrip(&.{
        .{ .name = "id", .type_ = .int64, .optional = false },
        .{ .name = "value", .type_ = .double, .optional = true },
    }, .{ &[_]i64{ 1, 2, 3 }, &[_]?f64{ 1.5, null, 3.5 } });
}

test "round-trip i32 column" {
    try expectRoundTrip(
        &.{.{ .name = "count", .type_ = .int32, .optional = false }},
        .{&[_]i32{ 1, -2, 3, 0, 2147483647, -2147483648 }},
    );
}

test "round-trip bool column" {
    try expectRoundTrip(
        &.{.{ .name = "flag", .type_ = .boolean, .optional = false }},
        .{&[_]bool{ true, false, true, true, false, false, true, false }},
    );
}

test "round-trip float column" {
    try expectRoundTrip(
        &.{.{ .name = "temp", .type_ = .float, .optional = false }},
        .{&[_]f32{ 1.5, -2.25, 0.0, 3.14159 }},
    );
}

test "round-trip byte_array column" {
    const allocator = std.testing.allocator;
    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();
    const values = [_][]const u8{ "hello", "world" };
    try tmp.writeColumns(&.{.{ .name = "name", .type_ = .byte_array, .optional = false }}, .{&values});

    // Verify magic bytes
    const stat = try tmp.file.stat(io);
    const file_data = try allocator.alloc(u8, stat.size);
    defer allocator.free(file_data);
    _ = try tmp.file.readPositionalAll(io, file_data, 0);
    try std.testing.expectEqualStrings("PAR1", file_data[0..4]);

    // The footer should have the correct schema
    var reader = try tmp.openReader();
    defer reader.deinit();

    try std.testing.expectEqual(@as(i64, 2), reader.metadata.num_rows);

    const schema_elem = reader.metadata.schema[1];
    try std.testing.expectEqual(format.PhysicalType.byte_array, schema_elem.type_.?);
    try std.testing.expectEqual(format.RepetitionType.required, schema_elem.repetition_type.?);

    // Verify offsets make sense
    const meta = reader.metadata.row_groups[0].columns[0].meta_data.?;
    try std.testing.expect(meta.data_page_offset >= 4); // After PAR1
    try std.testing.expect(meta.total_compressed_size > 0);

    try helpers.expectColumns(&reader, .{&values});
}

test "round-trip fixed_len_byte_array column" {
    try expectRoundTrip(
        &.{.{ .name = "uuid", .type_ = .fixed_len_byte_array, .optional = false, .type_length = 4 }},
        .{&[_][]const u8{ "ABCD", "1234", "test" }},
    );
}

test "dictionary cardinality fallback" {
    const allocator = std.testing.allocator;
    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();

    // Write using DynamicWriter with high-cardinality data
    var ids: [2000]i64 = undefined;
    for (&ids, 0..) |*id, i| id.* = @intCast(i);
    {
        var writer = try parquet.createFileDynamic(allocator, tmp.file, io);
        defer writer.deinit();
        try writer.addColumn("id", parquet.TypeInfo.int64, .{});
        try writer.begin();
        try helpers.addRows(&writer, .{&ids});
        try writer.close();
    }

    var reader = try tmp.openReader();
    defer reader.deinit();
    try std.testing.expectEqual(@as(i64, 2000), reader.metadata.num_rows);
    try helpers.expectColumns(&reader, .{&ids});
}

fn expectSortingColumns(expected: []const format.SortingColumn, row_group: format.RowGroup) !void {
    const actual = row_group.sorting_columns orelse return error.TestExpectedSortingColumns;
    try std.testing.expectEqualSlices(format.SortingColumn, expected, actual);
}

test "round-trip sorting_columns metadata via DynamicWriter" {
    const allocator = std.testing.allocator;
    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();

    const sorting_cols = [_]format.SortingColumn{
        .{ .column_idx = 0, .descending = false, .nulls_first = false },
        .{ .column_idx = 1, .descending = true, .nulls_first = true },
    };
    {
        var writer = try parquet.createFileDynamic(allocator, tmp.file, io);
        defer writer.deinit();
        writer.sorting_columns = &sorting_cols;
        try writer.addColumn("id", parquet.TypeInfo.int64, .{});
        try writer.addColumn("name", parquet.TypeInfo.string, .{});
        try writer.begin();
        try helpers.addRows(&writer, .{ &[_]i64{ 1, 2 }, &[_][]const u8{ "alice", "bob" } });
        try writer.close();
    }

    var reader = try tmp.openReader();
    defer reader.deinit();
    try std.testing.expectEqual(@as(usize, 1), reader.metadata.row_groups.len);
    try expectSortingColumns(&sorting_cols, reader.metadata.row_groups[0]);
}

test "round-trip sorting_columns metadata via Writer" {
    const allocator = std.testing.allocator;
    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();

    const sorting_cols = [_]format.SortingColumn{
        .{ .column_idx = 0, .descending = true, .nulls_first = false },
    };
    {
        var writer = try parquet.writeToFile(allocator, tmp.file, io, &.{.{ .name = "value", .type_ = .int64, .optional = false }});
        defer writer.deinit();
        writer.sorting_columns = &sorting_cols;
        try writer.writeColumn(i64, 0, &.{ 100, 50, 10 });
        try writer.close();
    }

    var reader = try tmp.openReader();
    defer reader.deinit();
    try expectSortingColumns(&sorting_cols, reader.metadata.row_groups[0]);
}

test "sorting_columns defaults to null" {
    const allocator = std.testing.allocator;
    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();

    // Write without setting sorting_columns
    {
        var writer = try parquet.createFileDynamic(allocator, tmp.file, io);
        defer writer.deinit();
        try writer.addColumn("id", parquet.TypeInfo.int64, .{});
        try writer.begin();
        try helpers.addRows(&writer, .{&[_]i64{1}});
        try writer.close();
    }

    var reader = try tmp.openReader();
    defer reader.deinit();
    try std.testing.expectEqual(@as(?[]const format.SortingColumn, null), reader.metadata.row_groups[0].sorting_columns);
}

/// Checks the sizes and the offset of every row group of `bytes` against its column chunks.
fn expectRowGroupMetadata(bytes: []const u8, row_groups: usize) !void {
    var reader = try parquet.openBufferDynamic(std.testing.allocator, bytes, .{});
    defer reader.deinit();
    try std.testing.expectEqual(row_groups, reader.metadata.row_groups.len);
    for (reader.metadata.row_groups) |row_group| {
        var uncompressed: i64 = 0;
        var compressed: i64 = 0;
        var first_page: i64 = std.math.maxInt(i64);
        for (row_group.columns) |chunk| {
            const metadata = chunk.meta_data.?;
            uncompressed += metadata.total_uncompressed_size;
            compressed += metadata.total_compressed_size;
            first_page = @min(first_page, metadata.dictionary_page_offset orelse metadata.data_page_offset);
        }
        try std.testing.expectEqual(uncompressed, row_group.total_byte_size);
        try std.testing.expectEqual(@as(?i64, compressed), row_group.total_compressed_size);
        try std.testing.expectEqual(@as(?i64, first_page), row_group.file_offset);
    }
}

test "a row group has the uncompressed size of its chunks and the offset of its first page" {
    const allocator = std.testing.allocator;
    const codec: format.CompressionCodec = if (build_options.supports_zstd) .zstd else .uncompressed;
    const values: [1000]i64 = @splat(7);

    var typed = try parquet.writeToBuffer(allocator, &.{.{ .name = "a", .type_ = .int64, .codec = codec }});
    defer typed.deinit();
    try typed.writeColumn(i64, 0, &values);
    try typed.close();
    const typed_bytes = try typed.toOwnedSlice();
    defer allocator.free(typed_bytes);
    try expectRowGroupMetadata(typed_bytes, 1);

    var dynamic = try parquet.createBufferDynamic(allocator);
    defer dynamic.deinit();
    try dynamic.addColumn("a", .int64, .{ .compression = codec });
    try dynamic.begin();
    dynamic.setRowGroupSize(500);
    for (values) |value| {
        try dynamic.setInt64(0, value);
        try dynamic.addRow();
    }
    try dynamic.close();
    const dynamic_bytes = try dynamic.toOwnedSlice();
    defer allocator.free(dynamic_bytes);
    try expectRowGroupMetadata(dynamic_bytes, 2);
}

test "a row group without columns has no offset" {
    const allocator = std.testing.allocator;
    var writer = try parquet.writeToBuffer(allocator, &.{});
    defer writer.deinit();
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer allocator.free(bytes);
    var reader = try parquet.openBufferDynamic(allocator, bytes, .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(?i64, null), reader.metadata.row_groups[0].file_offset);
}
