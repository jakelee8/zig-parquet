//! Logical type round-trip tests for the Parquet writer
//!
//! Tests write files with various logical types and verify they are
//! preserved when reading back.

const std = @import("std");
const parquet = @import("../lib.zig");
const helpers = @import("write_helpers.zig");
const format = parquet.format;

/// Writes `values` to `column` and expects the footer to give it `physical`, `type_length` if
/// that is not null, and `logical`.
fn expectLogicalType(
    column: parquet.ColumnDef,
    values: anytype,
    physical: format.PhysicalType,
    type_length: ?i32,
    logical: format.LogicalType,
) !void {
    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();
    try tmp.writeColumns(&.{column}, .{values});

    var reader = try tmp.openReader();
    defer reader.deinit();
    const schema = reader.getSchema();
    try std.testing.expect(schema.len >= 2);
    const element = schema[1];
    try std.testing.expectEqual(physical, element.type_.?);
    if (type_length) |length| try std.testing.expectEqual(@as(?i32, length), element.type_length);
    try std.testing.expect(element.logical_type != null);
    try std.testing.expectEqual(logical, element.logical_type.?);
}

test "round-trip STRING logical type" {
    try expectLogicalType(
        parquet.ColumnDef.string("name", false),
        &[_][]const u8{ "hello", "world" },
        .byte_array,
        null,
        .string,
    );
}

test "round-trip TIMESTAMP logical type" {
    try expectLogicalType(
        parquet.ColumnDef.timestamp("created_at", .micros, true, false),
        &[_]i64{ 1704067200000000, 1704153600000000 }, // 2024-01-01, 2024-01-02
        .int64,
        null,
        .{ .timestamp = .{ .is_adjusted_to_utc = true, .unit = .micros } },
    );
}

test "round-trip DATE logical type" {
    try expectLogicalType(
        parquet.ColumnDef.date("birth_date", false),
        &[_]i32{ 19724, 19725 }, // 2024-01-01, 2024-01-02
        .int32,
        null,
        .date,
    );
}

test "round-trip TIME logical type" {
    try expectLogicalType(
        parquet.ColumnDef.time("event_time", .millis, false, false),
        &[_]i32{ 43200000, 86399999 }, // 12:00:00, 23:59:59.999
        .int32, // millis uses INT32
        null,
        .{ .time = .{ .is_adjusted_to_utc = false, .unit = .millis } },
    );
}

test "round-trip DECIMAL logical type" {
    try expectLogicalType(
        parquet.ColumnDef.decimal("amount", 9, 2, false),
        &[_]i32{ 12345, -99999, 0 }, // 123.45, -999.99
        .int32,
        null,
        .{ .decimal = .{ .precision = 9, .scale = 2 } },
    );
}

test "round-trip UUID logical type" {
    const uuid1 = [_]u8{ 0x12, 0x34, 0x56, 0x78, 0x12, 0x34, 0x56, 0x78, 0x12, 0x34, 0x56, 0x78, 0x12, 0x34, 0x56, 0x78 };
    const uuid2: [16]u8 = @splat(0);
    try expectLogicalType(
        parquet.ColumnDef.uuid("id", false),
        &[_][]const u8{ &uuid1, &uuid2 },
        .fixed_len_byte_array,
        16,
        .uuid,
    );
}

test "round-trip INT8 logical type" {
    try expectLogicalType(
        parquet.ColumnDef.int8("tiny_val", false),
        &[_]i32{ 1, -128, 127 },
        .int32,
        null,
        .{ .int = .{ .bit_width = 8, .is_signed = true } },
    );
}

test "round-trip UINT32 logical type" {
    try expectLogicalType(
        parquet.ColumnDef.uint32("unsigned_val", false),
        &[_]i32{ 0, 2147483647, -1 }, // -1 is 4294967295 as unsigned
        .int32,
        null,
        .{ .int = .{ .bit_width = 32, .is_signed = false } },
    );
}

test "round-trip FLOAT16 logical type" {
    try expectLogicalType(
        parquet.ColumnDef.float16("half_precision", false),
        &[_][]const u8{ &.{ 0x00, 0x3C }, &.{ 0x00, 0x00 } }, // 1.0, 0.0
        .fixed_len_byte_array,
        2,
        .float16,
    );
}

test "round-trip ENUM logical type" {
    try expectLogicalType(
        parquet.ColumnDef.enum_("status", false),
        &[_][]const u8{ "ACTIVE", "INACTIVE", "PENDING" },
        .byte_array,
        null,
        .enum_,
    );
}

test "round-trip JSON logical type" {
    try expectLogicalType(
        parquet.ColumnDef.json("data", false),
        &[_][]const u8{ "{\"name\":\"Alice\"}", "[]", "{\"nested\":{\"key\":\"value\"}}" },
        .byte_array,
        null,
        .json,
    );
}

test "nanosecond times have no converted type" {
    const allocator = std.testing.allocator;
    var writer = try parquet.writeToBuffer(allocator, &.{
        parquet.ColumnDef.timestamp("timestamp", .nanos, true, false),
        parquet.ColumnDef.time("time", .nanos, false, false),
    });
    defer writer.deinit();
    try writer.writeColumn(i64, 0, &.{1});
    try writer.writeColumn(i64, 1, &.{1});
    try writer.close();
    const typed = try writer.toOwnedSlice();
    defer allocator.free(typed);

    var dynamic = try parquet.createBufferDynamic(allocator);
    defer dynamic.deinit();
    const timestamp = try dynamic.allocSchemaNode(.{ .int64 = .{ .logical = parquet.TypeInfo.timestamp_nanos.logical } });
    const time = try dynamic.allocSchemaNode(.{ .int64 = .{ .logical = parquet.TypeInfo.time_nanos.logical } });
    try dynamic.addColumnNested("timestamp", timestamp, .{});
    try dynamic.addColumnNested("time", time, .{});
    try dynamic.begin();
    try dynamic.close();
    const nested = try dynamic.toOwnedSlice();
    defer allocator.free(nested);

    for ([_][]const u8{ typed, nested }) |bytes| {
        var reader = try parquet.openBufferDynamic(allocator, bytes, .{});
        defer reader.deinit();
        for (reader.getSchema()[1..]) |element| {
            try std.testing.expect(element.logical_type != null);
            try std.testing.expectEqual(@as(?i32, null), element.converted_type);
        }
    }
}
