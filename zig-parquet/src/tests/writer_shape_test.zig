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

const Wrapper = enum { list, struct_, optional, map };

/// `levels` nodes of one kind around an INT32 leaf.
fn wrap(arena: std.mem.Allocator, kind: Wrapper, levels: usize) !*const SchemaNode {
    const leaf = try arena.create(SchemaNode);
    leaf.* = .{ .int32 = .{} };
    var node: *const SchemaNode = leaf;
    for (0..levels) |_| {
        const outer = try arena.create(SchemaNode);
        outer.* = switch (kind) {
            .list => .{ .list = node },
            .map => .{ .map = .{ .key = leaf, .value = node } },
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

    // A struct node without fields, as a column and as a field.
    const empty: SchemaNode = .{ .struct_ = .{ .fields = &.{} } };
    const holder: SchemaNode = .{ .struct_ = .{ .fields = &.{.{ .name = "e", .node = &empty }} } };
    for ([_]*const SchemaNode{ &empty, &holder }) |node| {
        try expectRefused(ColumnDef.fromNode("s", node));
        var dynamic = try parquet.createBufferDynamic(testing.allocator);
        defer dynamic.deinit();
        try testing.expectError(error.InvalidArgument, dynamic.addColumnNested("s", node, .{}));
    }
}

test "64 maps in each other's values are written and read back" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var value: Value = .{ .int32_val = 7 };
    for (0..64) |_| {
        const entry = try a.alloc(Value.MapEntryValue, 1);
        entry[0] = .{ .key = .{ .int32_val = 1 }, .value = value };
        value = .{ .map_val = entry };
    }

    var writer = try parquet.createBufferDynamic(testing.allocator);
    defer writer.deinit();
    try writer.addColumnNested("m", try wrap(a, .map, 64), .{});
    try writer.begin();
    try writer.setValue(0, value);
    try writer.addRow();
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer testing.allocator.free(bytes);

    var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{});
    defer reader.deinit();
    const rows = try reader.readAllRows(0);
    defer freeRows(rows);
    var read = rows[0].getColumn(0).?;
    for (0..64) |_| read = read.map_val[0].value;
    try testing.expectEqual(7, read.asInt32().?);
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

test "writeNestedColumn refuses a wrong container, and writes a column of no rows" {
    const element: SchemaNode = .{ .int32 = .{} };
    const list: SchemaNode = .{ .list = &element };
    const columns = [_]ColumnDef{ColumnDef.fromNode("l", &list)};
    var writer = try parquet.writeToBuffer(testing.allocator, &columns);
    defer writer.deinit();
    try testing.expectError(error.TypeMismatch, writer.writeNestedColumn(0, &.{.{ .int32_val = 7 }}));
    // Nothing of the column was written.
    try writer.writeNestedColumn(0, &.{});
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer testing.allocator.free(bytes);

    var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{});
    defer reader.deinit();
    const rows = try reader.readAllRows(0);
    defer freeRows(rows);
    try testing.expectEqual(0, rows.len);
}

/// A dynamic writer of an INT32 column `id`, a list column `tags` and a struct column `s`
/// with a required INT32 field `x` and a list field `names`.
fn openNested(allocator: std.mem.Allocator) !parquet.DynamicWriter {
    var writer = try parquet.createBufferDynamic(allocator);
    errdefer writer.deinit();
    const int = try writer.allocSchemaNode(.{ .int32 = .{} });
    const string = try writer.allocSchemaNode(.{ .byte_array = .{} });
    const fields = try writer.allocSchemaFields(2);
    fields[0] = .{ .name = "x", .node = int };
    fields[1] = .{ .name = "names", .node = try writer.allocSchemaNode(.{ .list = string }) };
    try writer.addColumn("id", .int32, .{});
    try writer.addColumnNested("tags", try writer.allocSchemaNode(.{ .list = int }), .{});
    try writer.addColumnNested("s", try writer.allocSchemaNode(.{ .struct_ = .{ .fields = fields } }), .{});
    try writer.begin();
    return writer;
}

const tags: Value = .{ .list_val = &.{ .{ .int32_val = 1 }, .{ .int32_val = 2 } } };
const names: Value = .{ .list_val = &.{ .{ .bytes_val = "a" }, .{ .bytes_val = "b" } } };
const record: Value = .{ .struct_val = &.{ .{ .name = "x", .value = .{ .int32_val = 3 } }, .{ .name = "names", .value = names } } };

fn setNestedRow(writer: *parquet.DynamicWriter, id: usize, s: Value) !void {
    try writer.setInt32(0, @intCast(id));
    try writer.setValue(1, tags);
    try writer.setValue(2, s);
}

/// Closes `writer` and expects `count` rows of `setNestedRow` with `record`.
fn expectNestedRows(writer: *parquet.DynamicWriter, count: usize) !void {
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer writer.allocator.free(bytes);
    var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{});
    defer reader.deinit();
    const rows = try reader.readAllRows(0);
    defer freeRows(rows);
    try testing.expectEqual(count, rows.len);
    for (rows, 0..) |row, i| {
        try testing.expectEqual(@as(i32, @intCast(i)), row.getColumn(0).?.asInt32().?);
        const list = row.getColumn(1).?.asList().?;
        try testing.expectEqual(2, list.len);
        try testing.expectEqual(2, list[1].asInt32().?);
        const s = row.getColumn(2).?;
        try testing.expectEqual(3, s.getField("x").?.asInt32().?);
        try testing.expectEqualStrings("b", s.getField("names").?.asList().?[1].asBytes().?);
    }
}

test "addRow adds nothing when a value of a nested column does not fit" {
    var writer = try openNested(testing.allocator);
    defer writer.deinit();
    // The second nested column has a value of another type after its first field.
    try setNestedRow(&writer, 0, .{ .struct_val = &.{ .{ .name = "x", .value = .{ .int32_val = 3 } }, .{ .name = "names", .value = .{ .int32_val = 4 } } } });
    try testing.expectError(error.InvalidData, writer.addRow());
    // The row is still current.
    try writer.setValue(2, record);
    try writer.addRow();
    try setNestedRow(&writer, 1, record);
    try writer.addRow();
    try expectNestedRows(&writer, 2);
}

test "addRow adds nothing when an allocation fails, at each allocation in turn" {
    const row_count = 40;
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var failing: std.testing.FailingAllocator = .init(testing.allocator, .{});
        var writer = try openNested(failing.allocator());
        defer writer.deinit();
        failing.fail_index = failing.alloc_index + fail_index;
        failing.resize_fail_index = failing.resize_index;
        var failed = false;
        for (0..row_count) |i| {
            // The setters copy, so they can fail too; setting a row again replaces it.
            setNestedRow(&writer, i, record) catch |err| {
                try testing.expectEqual(error.OutOfMemory, err);
                failed = true;
                failing.fail_index = std.math.maxInt(usize);
                failing.resize_fail_index = std.math.maxInt(usize);
                try setNestedRow(&writer, i, record);
            };
            writer.addRow() catch |err| {
                try testing.expectEqual(error.OutOfMemory, err);
                failed = true;
                failing.fail_index = std.math.maxInt(usize);
                failing.resize_fail_index = std.math.maxInt(usize);
                try writer.addRow();
            };
        }
        failing.fail_index = std.math.maxInt(usize);
        failing.resize_fail_index = std.math.maxInt(usize);
        try expectNestedRows(&writer, row_count);
        if (!failed) break;
    }
}

test "both writers refuse an optional map key" {
    const int: SchemaNode = .{ .int32 = .{} };
    const optional: SchemaNode = .{ .optional = &int };
    const map: SchemaNode = .{ .map = .{ .key = &optional, .value = &int } };
    try expectRefused(ColumnDef.fromNode("m", &map));
    var dynamic = try parquet.createBufferDynamic(testing.allocator);
    defer dynamic.deinit();
    try testing.expectError(error.InvalidArgument, dynamic.addColumnNested("m", &map, .{}));
}
