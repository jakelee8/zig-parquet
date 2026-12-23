//! A column has one shape and one schema in both writers: what a `ColumnDef` with several flags
//! is written as, which write calls fit it, and which schemas are refused before any output.

const std = @import("std");
const parquet = @import("../lib.zig");
const format = parquet.format;
const Optional = parquet.Optional;
const ColumnDef = parquet.ColumnDef;
const SchemaNode = parquet.SchemaNode;
const Value = parquet.Value;

const testing = std.testing;
const MapEntry = @import("../core/map_encoder.zig").MapEntry;

test "a ColumnDef with two flags has the shape of the first, and other write calls are refused" {
    var both = ColumnDef.list("l", .int32, true);
    both.is_map = true;
    both.map_value_type = .int32;
    const columns = [_]ColumnDef{ both, ColumnDef.map("m", .int32, .int32, true) };
    var writer = try parquet.writeToBuffer(testing.allocator, &columns);
    defer writer.deinit();

    const no_maps: []const Optional([]const MapEntry(i32, i32)) = &.{.null_value};
    try testing.expectError(error.TypeMismatch, writer.writeMapColumn(i32, i32, 0, no_maps));
    for (0..2) |column| {
        try testing.expectError(error.TypeMismatch, writer.writeColumn(i32, column, &.{1}));
        try testing.expectError(error.TypeMismatch, writer.writeNestedColumn(column, &.{.null_val}));
    }
    try writer.writeListColumn(i32, 0, &.{.{ .value = &.{.{ .value = 7 }} }});
    try writer.writeMapColumn(i32, i32, 1, no_maps);
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer testing.allocator.free(bytes);

    var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{});
    defer reader.deinit();
    const rows = try reader.readAllRows(0);
    defer freeRows(rows);
    try testing.expectEqual(7, rows[0].getColumn(0).?.asList().?[0].asInt32().?);
    try testing.expect(rows[0].getColumn(1).?.isNull());
}

test "a column of a node refuses the flat write calls" {
    const element: SchemaNode = .{ .int32 = .{} };
    const columns = [_]ColumnDef{ColumnDef.fromNode("n", &element)};
    var writer = try parquet.writeToBuffer(testing.allocator, &columns);
    defer writer.deinit();
    try testing.expectError(error.TypeMismatch, writer.writeColumn(i32, 0, &.{1}));
}

fn freeRows(rows: []parquet.Row) void {
    for (rows) |row| row.deinit();
    testing.allocator.free(rows);
}

/// Opens a typed writer of the one column and expects `error.InvalidSchema`, with no byte
/// written to the target.
fn expectRefused(column: ColumnDef) !void {
    var written: usize = 0;
    const target: parquet.WriteTarget = .{ .ptr = &written, .vtable = &.{ .write = countWrite, .close = closeTarget } };
    try testing.expectError(error.InvalidSchema, parquet.Writer.initWithTarget(testing.allocator, target, &.{column}));
    try testing.expectEqual(0, written);
}

fn countWrite(ptr: *anyopaque, data: []const u8) parquet.WriteError!void {
    const written: *usize = @ptrCast(@alignCast(ptr));
    written.* += data.len;
}

fn closeTarget(_: *anyopaque) parquet.WriteError!void {}

const Wrapper = enum { list, struct_, optional };

/// `levels` nodes of one kind around an INT32 leaf.
fn wrap(arena: std.mem.Allocator, kind: Wrapper, levels: usize) !*const SchemaNode {
    const leaf = try arena.create(SchemaNode);
    leaf.* = .{ .int32 = .{} };
    var node: *const SchemaNode = leaf;
    for (0..levels) |_| {
        const outer = try arena.create(SchemaNode);
        outer.* = switch (kind) {
            .list => .{ .list = node },
            .optional => .{ .optional = node },
            .struct_ => .{ .struct_ = .{ .fields = try arena.dupe(SchemaNode.Field, &.{.{ .name = "f", .node = node }}) } },
        };
        node = outer;
    }
    return node;
}

test "both writers accept 64 levels of nesting and refuse 65" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    for (std.enums.values(Wrapper)) |kind| {
        const deep = try wrap(arena.allocator(), kind, 64);
        const columns = [_]ColumnDef{ColumnDef.fromNode("n", deep)};
        var typed = try parquet.writeToBuffer(testing.allocator, &columns);
        defer typed.deinit();
        var dynamic = try parquet.createBufferDynamic(testing.allocator);
        defer dynamic.deinit();
        try dynamic.addColumnNested("n", deep, .{});

        const too_deep = try wrap(arena.allocator(), kind, 65);
        try expectRefused(ColumnDef.fromNode("n", too_deep));
        try testing.expectError(error.InvalidArgument, dynamic.addColumnNested("m", too_deep, .{}));
    }
}

test "both writers refuse a fixed length that is not positive" {
    var dynamic = try parquet.createBufferDynamic(testing.allocator);
    defer dynamic.deinit();
    for ([_]?i32{ null, 0, -1 }) |length| {
        try expectRefused(.{ .name = "f", .type_ = .fixed_len_byte_array, .type_length = length });
        try expectRefused(.{ .name = "l", .type_ = .fixed_len_byte_array, .type_length = length, .is_list = true });
        try testing.expectError(error.InvalidArgument, dynamic.addColumn("f", .{ .physical = .fixed_bytes, .logical = null, .type_length = length }, .{}));
    }
    const empty: SchemaNode = .{ .fixed_len_byte_array = .{ .len = 0 } };
    const list: SchemaNode = .{ .list = &empty };
    try expectRefused(ColumnDef.fromNode("n", &list));
    try testing.expectError(error.InvalidArgument, dynamic.addColumnNested("n", &list, .{}));
}

test "the typed writer refuses a column without a shape" {
    try expectRefused(.{ .name = "s", .type_ = .int32, .is_struct = true });
    try expectRefused(.{ .name = "s", .type_ = .int32, .is_struct = true, .struct_fields = &.{} });
    try expectRefused(.{ .name = "m", .type_ = .int32, .is_map = true });
}

test "an optional node inside an optional node adds no level" {
    const element: SchemaNode = .{ .int32 = .{} };
    const once: SchemaNode = .{ .optional = &element };
    const twice: SchemaNode = .{ .optional = &once };
    const list: SchemaNode = .{ .list = &twice };
    const columns = [_]ColumnDef{ColumnDef.fromNode("l", &list)};
    var writer = try parquet.writeToBuffer(testing.allocator, &columns);
    defer writer.deinit();
    try writer.writeNestedColumn(0, &.{.{ .list_val = &.{ .{ .int32_val = 7 }, .null_val } }});
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer testing.allocator.free(bytes);

    var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{});
    defer reader.deinit();
    const rows = try reader.readAllRows(0);
    defer freeRows(rows);
    const items = rows[0].getColumn(0).?.asList().?;
    try testing.expectEqual(2, items.len);
    try testing.expectEqual(7, items[0].asInt32().?);
    try testing.expect(items[1].isNull());
}
