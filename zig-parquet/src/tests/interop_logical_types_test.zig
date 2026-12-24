//! Interop tests for logical types
//!
//! Tests reading PyArrow-generated Parquet files with logical type annotations
//! to verify our reader correctly parses logical types from real-world files.

const std = @import("std");
const io = std.testing.io;
const parquet = @import("../lib.zig");
const format = parquet.format;
const read_helpers = @import("read_helpers.zig");
const TestFile = read_helpers.TestFile;
const freeRows = read_helpers.freeRows;

/// The `tag` annotation of `element`, which must have one.
fn annotation(element: format.SchemaElement, comptime tag: std.meta.Tag(format.LogicalType)) !@FieldType(format.LogicalType, @tagName(tag)) {
    const logical_type = element.logical_type orelse return error.WrongLogicalType;
    if (logical_type != tag) return error.WrongLogicalType;
    return @field(logical_type, @tagName(tag));
}

test "read PyArrow STRING logical type" {
    const allocator = std.testing.allocator;

    var test_file = try TestFile.open("../test-files-arrow/logical_types/string.parquet");
    defer test_file.deinit();
    const reader = &test_file.reader;

    // Verify metadata
    try std.testing.expectEqual(@as(i64, 5), reader.metadata.num_rows);

    // Check schema has STRING logical type
    const schema = reader.getSchema();
    try std.testing.expect(schema.len >= 3); // root + 2 columns

    // str_col - STRING logical type
    const str_col_schema = schema[1];
    try std.testing.expectEqual(format.PhysicalType.byte_array, str_col_schema.type_.?);
    try annotation(str_col_schema, .string);

    // str_required - also STRING
    const str_req_schema = schema[2];
    try annotation(str_req_schema, .string);

    // Read and verify data
    const rows = try reader.readAllRows(0);
    defer freeRows(allocator, rows);

    try std.testing.expectEqual(@as(usize, 5), rows.len);
    try std.testing.expectEqualStrings("hello", rows[0].getColumn(0).?.asBytes().?);
    try std.testing.expectEqualStrings("world", rows[1].getColumn(0).?.asBytes().?);
    try std.testing.expectEqualStrings("", rows[2].getColumn(0).?.asBytes().?);
    try std.testing.expectEqualStrings("unicode: 🎉", rows[3].getColumn(0).?.asBytes().?);
    try std.testing.expect(rows[4].getColumn(0).?.isNull());
}

test "read PyArrow DATE logical type" {
    const allocator = std.testing.allocator;

    var test_file = try TestFile.open("../test-files-arrow/logical_types/date.parquet");
    defer test_file.deinit();
    const reader = &test_file.reader;

    try std.testing.expectEqual(@as(i64, 5), reader.metadata.num_rows);

    // Check schema has DATE logical type
    const schema = reader.getSchema();
    const date_col_schema = schema[1];

    try std.testing.expectEqual(format.PhysicalType.int32, date_col_schema.type_.?);
    try annotation(date_col_schema, .date);

    // Read and verify data (days since epoch)
    const rows = try reader.readAllRows(0);
    defer freeRows(allocator, rows);

    try std.testing.expectEqual(@as(usize, 5), rows.len);

    // 2024-01-15 = 19737 days since 1970-01-01
    try std.testing.expectEqual(@as(i32, 19737), rows[0].getColumn(0).?.asInt32().?);
    // 1970-01-01 = 0 days
    try std.testing.expectEqual(@as(i32, 0), rows[1].getColumn(0).?.asInt32().?);
    // 2000-06-15 = 11123 days
    try std.testing.expectEqual(@as(i32, 11123), rows[2].getColumn(0).?.asInt32().?);
    // 1999-12-31 = 10956 days
    try std.testing.expectEqual(@as(i32, 10956), rows[3].getColumn(0).?.asInt32().?);
    // null
    try std.testing.expect(rows[4].getColumn(0).?.isNull());
}

test "read PyArrow TIMESTAMP logical type" {
    const allocator = std.testing.allocator;

    var test_file = try TestFile.open("../test-files-arrow/logical_types/timestamp.parquet");
    defer test_file.deinit();
    const reader = &test_file.reader;

    try std.testing.expectEqual(@as(i64, 5), reader.metadata.num_rows);

    const schema = reader.getSchema();

    const timestamps = [_]struct { column: usize, utc: bool, unit: format.TimeUnit }{
        .{ .column = 1, .utc = true, .unit = .millis },
        .{ .column = 2, .utc = true, .unit = .micros },
        .{ .column = 3, .utc = true, .unit = .nanos },
        .{ .column = 4, .utc = false, .unit = .micros },
    };
    try std.testing.expectEqual(format.PhysicalType.int64, schema[1].type_.?);
    for (timestamps) |want| {
        errdefer std.debug.print("schema element {d}\n", .{want.column});
        const timestamp = try annotation(schema[want.column], .timestamp);
        try std.testing.expectEqual(want.utc, timestamp.is_adjusted_to_utc);
        try std.testing.expectEqual(want.unit, timestamp.unit);
    }

    // Read millis column and verify data
    const rows = try reader.readAllRows(0);
    defer freeRows(allocator, rows);

    try std.testing.expectEqual(@as(usize, 5), rows.len);
    // First value should be non-null (col 0 = ts_millis_utc)
    try std.testing.expect(!rows[0].getColumn(0).?.isNull());
    // Fourth value should be null
    try std.testing.expect(rows[3].getColumn(0).?.isNull());
}

test "read PyArrow TIME logical type" {
    const allocator = std.testing.allocator;

    var test_file = try TestFile.open("../test-files-arrow/logical_types/time.parquet");
    defer test_file.deinit();
    const reader = &test_file.reader;

    try std.testing.expectEqual(@as(i64, 5), reader.metadata.num_rows);

    const schema = reader.getSchema();

    const times = [_]struct { column: usize, physical: format.PhysicalType, unit: format.TimeUnit }{
        .{ .column = 1, .physical = .int32, .unit = .millis },
        .{ .column = 2, .physical = .int64, .unit = .micros },
        .{ .column = 3, .physical = .int64, .unit = .nanos },
    };
    for (times) |want| {
        errdefer std.debug.print("schema element {d}\n", .{want.column});
        try std.testing.expectEqual(want.physical, schema[want.column].type_.?);
        try std.testing.expectEqual(want.unit, (try annotation(schema[want.column], .time)).unit);
    }

    // Read all rows and verify millis column (col 0, INT32)
    const rows = try reader.readAllRows(0);
    defer freeRows(allocator, rows);

    try std.testing.expectEqual(@as(usize, 5), rows.len);

    // 10:30:00 = 37800000 ms
    try std.testing.expectEqual(@as(i32, 37800000), rows[0].getColumn(0).?.asInt32().?);
    // 00:00:00 = 0 ms
    try std.testing.expectEqual(@as(i32, 0), rows[1].getColumn(0).?.asInt32().?);
    // 23:59:59 = 86399000 ms
    try std.testing.expectEqual(@as(i32, 86399000), rows[2].getColumn(0).?.asInt32().?);
    // null
    try std.testing.expect(rows[3].getColumn(0).?.isNull());
    // 12:00:00 = 43200000 ms
    try std.testing.expectEqual(@as(i32, 43200000), rows[4].getColumn(0).?.asInt32().?);
}

test "read PyArrow DECIMAL logical type" {

    var test_file = try TestFile.open("../test-files-arrow/logical_types/decimal.parquet");
    defer test_file.deinit();
    const reader = &test_file.reader;

    try std.testing.expectEqual(@as(i64, 5), reader.metadata.num_rows);

    const schema = reader.getSchema();

    const decimals = [_]struct { column: usize, precision: i32, scale: i32 }{
        .{ .column = 1, .precision = 9, .scale = 2 },
        .{ .column = 2, .precision = 18, .scale = 4 },
        .{ .column = 3, .precision = 38, .scale = 10 },
    };
    for (decimals) |want| {
        errdefer std.debug.print("schema element {d}\n", .{want.column});
        const decimal = try annotation(schema[want.column], .decimal);
        try std.testing.expectEqual(want.precision, decimal.precision);
        try std.testing.expectEqual(want.scale, decimal.scale);
    }
}

test "read PyArrow INT types logical type" {
    const allocator = std.testing.allocator;

    var test_file = try TestFile.open("../test-files-arrow/logical_types/int_types.parquet");
    defer test_file.deinit();
    const reader = &test_file.reader;

    try std.testing.expectEqual(@as(i64, 5), reader.metadata.num_rows);

    const schema = reader.getSchema();

    // int8_col, uint8_col and uint64_col
    const integers = [_]struct { column: usize, physical: format.PhysicalType, bit_width: i8, signed: bool }{
        .{ .column = 1, .physical = .int32, .bit_width = 8, .signed = true },
        .{ .column = 5, .physical = .int32, .bit_width = 8, .signed = false },
        .{ .column = 8, .physical = .int64, .bit_width = 64, .signed = false },
    };
    for (integers) |want| {
        errdefer std.debug.print("schema element {d}\n", .{want.column});
        try std.testing.expectEqual(want.physical, schema[want.column].type_.?);
        const int = try annotation(schema[want.column], .int);
        try std.testing.expectEqual(want.bit_width, int.bit_width);
        try std.testing.expectEqual(want.signed, int.is_signed);
    }

    // Read int8 data and verify (col 0)
    const rows = try reader.readAllRows(0);
    defer freeRows(allocator, rows);

    try std.testing.expectEqual(@as(usize, 5), rows.len);
    try std.testing.expectEqual(@as(i32, 1), rows[0].getColumn(0).?.asInt32().?);
    try std.testing.expectEqual(@as(i32, -128), rows[1].getColumn(0).?.asInt32().?);
    try std.testing.expectEqual(@as(i32, 127), rows[2].getColumn(0).?.asInt32().?);
}

test "read PyArrow FLOAT16 logical type" {
    const allocator = std.testing.allocator;

    var test_file = try TestFile.open("../test-files-arrow/logical_types/float16.parquet");
    defer test_file.deinit();
    const reader = &test_file.reader;

    try std.testing.expectEqual(@as(i64, 5), reader.metadata.num_rows);

    const schema = reader.getSchema();

    // float16_col - FLOAT16 (FIXED_LEN_BYTE_ARRAY(2))
    const f16_schema = schema[1];
    try std.testing.expectEqual(format.PhysicalType.fixed_len_byte_array, f16_schema.type_.?);
    try std.testing.expectEqual(@as(?i32, 2), f16_schema.type_length);
    try annotation(f16_schema, .float16);

    // Read data and verify it's 2-byte values
    const rows = try reader.readAllRows(0);
    defer freeRows(allocator, rows);

    try std.testing.expectEqual(@as(usize, 5), rows.len);
    // First non-null value should be 2 bytes
    const val = rows[0].getColumn(0).?;
    if (val.isNull()) return error.ExpectedValue;
    try std.testing.expectEqual(@as(usize, 2), val.asBytes().?.len);
}

test "read PyArrow JSON logical type" {
    const allocator = std.testing.allocator;

    var test_file = try TestFile.open("../test-files-arrow/logical_types/json.parquet");
    defer test_file.deinit();
    const reader = &test_file.reader;

    try std.testing.expectEqual(@as(i64, 5), reader.metadata.num_rows);

    const schema = reader.getSchema();

    // json_col - JSON (stored as large_string in PyArrow)
    const json_schema = schema[1];
    // Note: PyArrow stores JSON as large_string which is still BYTE_ARRAY
    try std.testing.expectEqual(format.PhysicalType.byte_array, json_schema.type_.?);

    // Read data
    const rows = try reader.readAllRows(0);
    defer freeRows(allocator, rows);

    try std.testing.expectEqual(@as(usize, 5), rows.len);
    try std.testing.expectEqualStrings("{\"name\": \"Alice\", \"age\": 30}", rows[0].getColumn(0).?.asBytes().?);
}
