//! Tests for list column support
//!
//! Tests reading and writing list columns from Parquet files.

const std = @import("std");
const io = std.testing.io;
const parquet = @import("../lib.zig");
const helpers = @import("write_helpers.zig");

const Value = parquet.Value;
const Optional = parquet.Optional;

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

fn expectListFile(path: []const u8, expected: []const Value) !void {
    const file = std.Io.Dir.cwd().openFile(io, path, .{}) catch |err| {
        std.debug.print("Skipping test - file not found: {}\n", .{err});
        return;
    };
    defer file.close(io);

    var reader = try parquet.openFileDynamic(std.testing.allocator, file, io, .{});
    defer reader.deinit();
    try std.testing.expect(reader.getSchema().len > 0);
    try helpers.expectColumns(&reader, .{expected});
}

test "read list_int.parquet" {
    try expectListFile("../test-files-arrow/nested/list_int.parquet", &.{
        int32List(&.{ 1, 2, 3 }),
        int32List(&.{ 4, 5 }),
        int32List(&.{6}),
        int32List(&.{}),
        int32List(&.{ 7, 8, 9, 10 }),
    });
}

test "read list_nullable.parquet" {
    try expectListFile("../test-files-arrow/nested/list_nullable.parquet", &.{
        int32List(&.{ 1, null, 3 }),
        .null_val,
        int32List(&.{ 4, 5 }),
        int32List(&.{}),
        int32List(&.{ null, null }),
    });
}

// =============================================================================
// Write Round-Trip Tests
// =============================================================================

/// Writes `lists` to one INT32 list column and expects the rows `expected`.
fn expectListRoundTrip(lists: []const Optional([]const Optional(i32)), expected: []const Value) !void {
    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();
    {
        const columns = [_]parquet.ColumnDef{parquet.ColumnDef.listInt32("numbers", true)};
        var writer = try parquet.writeToFile(std.testing.allocator, tmp.file, io, &columns);
        defer writer.deinit();
        try writer.writeListColumnI32(0, lists);
        try writer.close();
    }

    var reader = try tmp.openReader();
    defer reader.deinit();
    try helpers.expectColumns(&reader, .{expected});
}

test "write and read list of i32" {
    try expectListRoundTrip(&.{
        .{ .value = &.{ .{ .value = 1 }, .{ .value = 2 }, .{ .value = 3 } } },
        .{ .value = &.{ .{ .value = 4 }, .{ .value = 5 } } },
    }, &.{ int32List(&.{ 1, 2, 3 }), int32List(&.{ 4, 5 }) });
}

test "write and read list with null list" {
    try expectListRoundTrip(&.{
        .{ .value = &.{.{ .value = 1 }} },
        .null_value,
        .{ .value = &.{.{ .value = 2 }} },
    }, &.{ int32List(&.{1}), .null_val, int32List(&.{2}) });
}

test "write and read list with empty list" {
    try expectListRoundTrip(&.{
        .{ .value = &.{.{ .value = 1 }} },
        .{ .value = &.{} },
        .{ .value = &.{.{ .value = 2 }} },
    }, &.{ int32List(&.{1}), int32List(&.{}), int32List(&.{2}) });
}

test "write and read list with null elements" {
    try expectListRoundTrip(&.{
        .{ .value = &.{ .{ .value = 1 }, .null_value, .{ .value = 3 } } },
    }, &.{int32List(&.{ 1, null, 3 })});
}
