//! Tests for list column support
//!
//! Tests reading and writing list columns from Parquet files.

const std = @import("std");
const io = std.testing.io;
const parquet = @import("../lib.zig");
const helpers = @import("helpers.zig");

const Value = parquet.Value;

/// A list of INT32 values. A null in `items` is a null element.
fn int32List(comptime items: []const ?i32) Value {
    comptime var values: [items.len]Value = undefined;
    inline for (items, &values) |item, *value| value.* = if (item) |v| .{ .int32_val = v } else .null_val;
    const final = values;
    return .{ .list_val = &final };
}

// =============================================================================
// Read Tests
// =============================================================================

test "read list_int.parquet" {
    try helpers.expectFile("../test-files-arrow/nested/list_int.parquet", .{&[_]Value{
        int32List(&.{ 1, 2, 3 }),
        int32List(&.{ 4, 5 }),
        int32List(&.{6}),
        int32List(&.{}),
        int32List(&.{ 7, 8, 9, 10 }),
    }});
}

test "read list_nullable.parquet" {
    try helpers.expectFile("../test-files-arrow/nested/list_nullable.parquet", .{&[_]Value{
        int32List(&.{ 1, null, 3 }),
        .null_val,
        int32List(&.{ 4, 5 }),
        int32List(&.{}),
        int32List(&.{ null, null }),
    }});
}

// =============================================================================
// Write Round-Trip Tests
// =============================================================================

test "write and read list column with null, empty and null elements" {
    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();
    {
        const columns = [_]parquet.ColumnDef{parquet.ColumnDef.listInt32("numbers", true)};
        var writer = try parquet.writeToFile(std.testing.allocator, tmp.file, io, &columns);
        defer writer.deinit();
        try writer.writeListColumnI32(0, &.{
            .{ .value = &.{ .{ .value = 1 }, .{ .value = 2 }, .{ .value = 3 } } },
            .null_value,
            .{ .value = &.{} },
            .{ .value = &.{ .{ .value = 4 }, .null_value, .{ .value = 5 } } },
        });
        try writer.close();
    }

    var reader = try tmp.openReader();
    defer reader.deinit();
    try helpers.expectColumns(&reader, .{&[_]Value{ int32List(&.{ 1, 2, 3 }), .null_val, int32List(&.{}), int32List(&.{ 4, null, 5 }) }});
}
