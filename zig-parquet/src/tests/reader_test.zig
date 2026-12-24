//! Reader integration tests
//!
//! Tests that read actual Parquet files and verify the data.

const std = @import("std");
const io = std.testing.io;
const parquet = @import("../lib.zig");
const format = parquet.format;
const read_helpers = @import("read_helpers.zig");
const TestFile = read_helpers.TestFile;
const freeRows = read_helpers.freeRows;

const basic_types = "../test-files-arrow/basic/basic_types_plain_uncompressed.parquet";

test "read basic_types_plain_uncompressed.parquet" {

    var test_file = try TestFile.open(basic_types);
    defer test_file.deinit();
    const reader = &test_file.reader;

    // Verify metadata
    try std.testing.expectEqual(@as(i64, 5), reader.metadata.num_rows);
    try std.testing.expectEqual(@as(usize, 1), reader.metadata.row_groups.len);

    // Schema should have 9 elements (1 root + 8 columns)
    try std.testing.expectEqual(@as(usize, 9), reader.metadata.schema.len);

    const columns = [_]struct { name: []const u8, type_: format.PhysicalType }{
        .{ .name = "bool_col", .type_ = .boolean },
        .{ .name = "int32_col", .type_ = .int32 },
        .{ .name = "int64_col", .type_ = .int64 },
        .{ .name = "float_col", .type_ = .float },
        .{ .name = "double_col", .type_ = .double },
        .{ .name = "string_col", .type_ = .byte_array },
        .{ .name = "binary_col", .type_ = .byte_array },
        .{ .name = "fixed_binary_col", .type_ = .fixed_len_byte_array },
    };
    try std.testing.expectEqual(columns.len, reader.getNumColumns());

    // Verify row group metadata
    const rg = reader.metadata.row_groups[0];
    try std.testing.expectEqual(@as(i64, 5), rg.num_rows);
    try std.testing.expectEqual(columns.len, rg.columns.len);

    for (columns, rg.columns, 0..) |column, chunk, i| {
        errdefer std.debug.print("column {s}\n", .{column.name});
        try std.testing.expectEqualStrings(column.name, reader.getLeafSchemaElement(i).?.name);
        try std.testing.expectEqual(column.type_, chunk.meta_data.?.type_);
    }
}

test "read int32 column values" {
    const allocator = std.testing.allocator;

    var test_file = try TestFile.open(basic_types);
    defer test_file.deinit();
    const reader = &test_file.reader;

    // Read int32_col (column index 1)
    // Expected: [1, -2, 2147483647, -2147483648, None]
    const rows = try reader.readAllRows(0);
    defer freeRows(allocator, rows);

    try std.testing.expectEqual(@as(usize, 5), rows.len);

    // Check values
    try std.testing.expectEqual(@as(i32, 1), rows[0].getColumn(1).?.asInt32().?);
    try std.testing.expectEqual(@as(i32, -2), rows[1].getColumn(1).?.asInt32().?);
    try std.testing.expectEqual(@as(i32, 2147483647), rows[2].getColumn(1).?.asInt32().?);
    try std.testing.expectEqual(@as(i32, -2147483648), rows[3].getColumn(1).?.asInt32().?);
    try std.testing.expect(rows[4].getColumn(1).?.isNull());
}

test "read int64 column values" {
    const allocator = std.testing.allocator;

    var test_file = try TestFile.open(basic_types);
    defer test_file.deinit();
    const reader = &test_file.reader;

    // Read int64_col (column index 2)
    // Expected: [1, -2, 9223372036854775807, None, 0]
    const rows = try reader.readAllRows(0);
    defer freeRows(allocator, rows);

    try std.testing.expectEqual(@as(usize, 5), rows.len);

    try std.testing.expectEqual(@as(i64, 1), rows[0].getColumn(2).?.asInt64().?);
    try std.testing.expectEqual(@as(i64, -2), rows[1].getColumn(2).?.asInt64().?);
    try std.testing.expectEqual(@as(i64, 9223372036854775807), rows[2].getColumn(2).?.asInt64().?);
    try std.testing.expect(rows[3].getColumn(2).?.isNull());
    try std.testing.expectEqual(@as(i64, 0), rows[4].getColumn(2).?.asInt64().?);
}

test "read float column values" {
    const allocator = std.testing.allocator;

    var test_file = try TestFile.open(basic_types);
    defer test_file.deinit();
    const reader = &test_file.reader;

    // Read float_col (column index 3)
    // Expected: [1.5, -2.5, inf, -inf, None]
    const rows = try reader.readAllRows(0);
    defer freeRows(allocator, rows);

    try std.testing.expectEqual(@as(usize, 5), rows.len);

    try std.testing.expectEqual(@as(f32, 1.5), rows[0].getColumn(3).?.asFloat().?);
    try std.testing.expectEqual(@as(f32, -2.5), rows[1].getColumn(3).?.asFloat().?);
    try std.testing.expect(std.math.isPositiveInf(rows[2].getColumn(3).?.asFloat().?));
    try std.testing.expect(std.math.isNegativeInf(rows[3].getColumn(3).?.asFloat().?));
    try std.testing.expect(rows[4].getColumn(3).?.isNull());
}

test "read double column values" {
    const allocator = std.testing.allocator;

    var test_file = try TestFile.open(basic_types);
    defer test_file.deinit();
    const reader = &test_file.reader;

    // Read double_col (column index 4)
    // Expected: [1.5, -2.5, 1.7976931348623157e308, None, 0.0]
    const rows = try reader.readAllRows(0);
    defer freeRows(allocator, rows);

    try std.testing.expectEqual(@as(usize, 5), rows.len);

    try std.testing.expectEqual(@as(f64, 1.5), rows[0].getColumn(4).?.asDouble().?);
    try std.testing.expectEqual(@as(f64, -2.5), rows[1].getColumn(4).?.asDouble().?);
    try std.testing.expectEqual(@as(f64, 1.7976931348623157e308), rows[2].getColumn(4).?.asDouble().?);
    try std.testing.expect(rows[3].getColumn(4).?.isNull());
    try std.testing.expectEqual(@as(f64, 0.0), rows[4].getColumn(4).?.asDouble().?);
}

test "read string column values" {
    const allocator = std.testing.allocator;

    var test_file = try TestFile.open(basic_types);
    defer test_file.deinit();
    const reader = &test_file.reader;

    // Read string_col (column index 5)
    // Expected: ["hello", "world", "", None, "🎉 unicode"]
    const rows = try reader.readAllRows(0);
    defer freeRows(allocator, rows);

    try std.testing.expectEqual(@as(usize, 5), rows.len);

    try std.testing.expectEqualStrings("hello", rows[0].getColumn(5).?.asBytes().?);
    try std.testing.expectEqualStrings("world", rows[1].getColumn(5).?.asBytes().?);
    try std.testing.expectEqualStrings("", rows[2].getColumn(5).?.asBytes().?);
    try std.testing.expect(rows[3].getColumn(5).?.isNull());
    try std.testing.expectEqualStrings("🎉 unicode", rows[4].getColumn(5).?.asBytes().?);
}

test "read bool column values" {
    const allocator = std.testing.allocator;

    var test_file = try TestFile.open(basic_types);
    defer test_file.deinit();
    const reader = &test_file.reader;

    // Read bool_col (column index 0)
    // Expected: [True, False, True, None, False]
    const rows = try reader.readAllRows(0);
    defer freeRows(allocator, rows);

    try std.testing.expectEqual(@as(usize, 5), rows.len);

    try std.testing.expectEqual(true, rows[0].getColumn(0).?.asBool().?);
    try std.testing.expectEqual(false, rows[1].getColumn(0).?.asBool().?);
    try std.testing.expectEqual(true, rows[2].getColumn(0).?.asBool().?);
    try std.testing.expect(rows[3].getColumn(0).?.isNull());
    try std.testing.expectEqual(false, rows[4].getColumn(0).?.asBool().?);
}

test "read binary column values" {
    const allocator = std.testing.allocator;

    var test_file = try TestFile.open(basic_types);
    defer test_file.deinit();
    const reader = &test_file.reader;

    // Read binary_col (column index 6)
    // Expected: [b"\x00\x01\x02", b"", None, b"\xff" * 100, b"test"]
    const rows = try reader.readAllRows(0);
    defer freeRows(allocator, rows);

    try std.testing.expectEqual(@as(usize, 5), rows.len);

    try std.testing.expectEqualSlices(u8, &[_]u8{ 0x00, 0x01, 0x02 }, rows[0].getColumn(6).?.asBytes().?);
    try std.testing.expectEqualSlices(u8, &[_]u8{}, rows[1].getColumn(6).?.asBytes().?);
    try std.testing.expect(rows[2].getColumn(6).?.isNull());
    try std.testing.expectEqual(@as(usize, 100), rows[3].getColumn(6).?.asBytes().?.len);
    try std.testing.expectEqual(@as(u8, 0xff), rows[3].getColumn(6).?.asBytes().?[0]);
    try std.testing.expectEqualStrings("test", rows[4].getColumn(6).?.asBytes().?);
}

test "read fixed_len_byte_array column values" {
    const allocator = std.testing.allocator;

    var test_file = try TestFile.open(basic_types);
    defer test_file.deinit();
    const reader = &test_file.reader;

    // Read fixed_binary_col (column index 7) - 16-byte fixed length
    const rows = try reader.readAllRows(0);
    defer freeRows(allocator, rows);

    try std.testing.expectEqual(@as(usize, 5), rows.len);

    // uuid1
    const expected_uuid1 = [_]u8{ 0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0, 0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0 };
    try std.testing.expectEqualSlices(u8, &expected_uuid1, rows[0].getColumn(7).?.asBytes().?);

    // uuid2 - all zeros
    const expected_uuid2: [16]u8 = @splat(0);
    try std.testing.expectEqualSlices(u8, &expected_uuid2, rows[1].getColumn(7).?.asBytes().?);

    // uuid3 - all 0xff
    const expected_uuid3: [16]u8 = @splat(0xff);
    try std.testing.expectEqualSlices(u8, &expected_uuid3, rows[2].getColumn(7).?.asBytes().?);

    // null
    try std.testing.expect(rows[3].getColumn(7).?.isNull());

    // uuid4
    const expected_uuid4 = [_]u8{ 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10 };
    try std.testing.expectEqualSlices(u8, &expected_uuid4, rows[4].getColumn(7).?.asBytes().?);
}
