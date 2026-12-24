//! Logical type round-trip tests for the Parquet writer
//!
//! Tests write files with various logical types and verify they are
//! preserved when reading back.

const std = @import("std");
const parquet = @import("../lib.zig");
const helpers = @import("write_helpers.zig");
const format = parquet.format;

/// Writes `values` to `column`, reads them back, and expects the footer to give the column
/// `physical`, `type_length` if that is not null, and `logical`.
fn expectLogicalType(
    column: parquet.ColumnDef,
    values: anytype,
    physical: format.PhysicalType,
    type_length: ?i32,
    logical: format.LogicalType,
) !void {
    errdefer std.debug.print("column {s}\n", .{column.name});
    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();
    try tmp.writeColumns(&.{column}, .{values});

    var reader = try tmp.openReader();
    defer reader.deinit();
    const element = reader.getSchema()[1];
    try std.testing.expectEqual(physical, element.type_.?);
    if (type_length) |length| try std.testing.expectEqual(@as(?i32, length), element.type_length);
    try std.testing.expect(element.logical_type != null);
    try std.testing.expectEqual(logical, element.logical_type.?);
    try helpers.expectColumns(&reader, .{values});
}

test "round-trip of each ColumnDef logical type" {
    const Def = parquet.ColumnDef;
    const uuid1: [16]u8 = "0123456789ABCDEF".*;
    const uuid2: [16]u8 = @splat(0);

    try expectLogicalType(Def.string("string", false), &[_][]const u8{ "hello", "world" }, .byte_array, null, .string);
    try expectLogicalType(Def.date("date", false), &[_]i32{ 19724, 19725 }, .int32, null, .date);
    try expectLogicalType(
        Def.timestamp("timestamp", .micros, true, false),
        &[_]i64{ 1704067200000000, 1704153600000000 },
        .int64,
        null,
        .{ .timestamp = .{ .is_adjusted_to_utc = true, .unit = .micros } },
    );
    try expectLogicalType(
        Def.time("time_millis", .millis, false, false),
        &[_]i32{ 43200000, 86399999 },
        .int32,
        null,
        .{ .time = .{ .is_adjusted_to_utc = false, .unit = .millis } },
    );
    try expectLogicalType(
        Def.time("time_micros", .micros, false, false),
        &[_]i64{ 3600000000, 7200000000 },
        .int64,
        null,
        .{ .time = .{ .is_adjusted_to_utc = false, .unit = .micros } },
    );
    try expectLogicalType(
        Def.decimal("decimal9", 9, 2, false),
        &[_]i32{ 12345, -99999, 0 },
        .int32,
        null,
        .{ .decimal = .{ .precision = 9, .scale = 2 } },
    );
    try expectLogicalType(
        Def.decimal("decimal18", 18, 4, false),
        &[_]i64{ 123456789012345678, -1, 0 },
        .int64,
        null,
        .{ .decimal = .{ .precision = 18, .scale = 4 } },
    );
    try expectLogicalType(Def.uuid("uuid", false), &[_][]const u8{ &uuid1, &uuid2 }, .fixed_len_byte_array, 16, .uuid);
    try expectLogicalType(Def.int8("int8", false), &[_]i32{ 1, -128, 127 }, .int32, null, .{ .int = .{ .bit_width = 8, .is_signed = true } });
    // -1 is 4294967295 as unsigned
    try expectLogicalType(Def.uint32("uint32", false), &[_]i32{ 0, 2147483647, -1 }, .int32, null, .{ .int = .{ .bit_width = 32, .is_signed = false } });
    // 1.0 and 0.0
    try expectLogicalType(Def.float16("float16", false), &[_][]const u8{ &.{ 0x00, 0x3C }, &.{ 0x00, 0x00 } }, .fixed_len_byte_array, 2, .float16);
    try expectLogicalType(Def.enum_("enum", false), &[_][]const u8{ "ACTIVE", "INACTIVE" }, .byte_array, null, .enum_);
    try expectLogicalType(Def.json("json", false), &[_][]const u8{ "{\"name\":\"Alice\"}", "[]" }, .byte_array, null, .json);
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
