//! Tests for nested type composition
//!
//! Tests the new SchemaNode, Value, and nested flatten/assemble functionality
//! for complex nested structures like list<struct>, struct<list>, map<list>.

const std = @import("std");
const io = std.testing.io;
const schema_mod = @import("../core/schema.zig");
const value_mod = @import("../core/value.zig");
const nested_mod = @import("../core/nested.zig");
const format = @import("../core/format.zig");
const leaf_table = @import("../core/leaf_table.zig");
const Writer = @import("../core/writer.zig").Writer;

const SchemaNode = schema_mod.SchemaNode;
const Value = value_mod.Value;

/// The split column of a top-level column of `node`, allocated in `arena`.
fn splitColumn(arena: std.mem.Allocator, node: *const SchemaNode) !nested_mod.SplitColumn {
    const elements = try arena.alloc(format.SchemaElement, 1 + Writer.countSchemaElements(node));
    elements[0] = .{ .name = "schema", .num_children = 1 };
    _ = try Writer.generateSchemaFromNodeStatic(elements, 1, "c", node, .required);
    const leaves = (try leaf_table.build(arena, elements))[0];
    const infos = try arena.alloc(format.ColumnInfo, leaves.len);
    for (infos, leaves) |*info, leaf| info.* = leaf.info;
    return nested_mod.SplitColumn.init(arena, node, infos);
}

/// The split column of one row, `value`.
fn splitRow(arena: std.mem.Allocator, node: *const SchemaNode, value: Value) !nested_mod.SplitColumn {
    var column = try splitColumn(arena, node);
    try column.stage(arena, value);
    column.commit();
    return column;
}

// =============================================================================
// SchemaNode Tests
// =============================================================================

test "SchemaNode levels and leaf count" {
    const leaf: SchemaNode = .{ .int32 = .{} };
    const string: SchemaNode = .{ .byte_array = .{} };
    const optional_string: SchemaNode = .{ .optional = &string };
    const ints: SchemaNode = .{ .list = &leaf };
    const strings: SchemaNode = .{ .list = &string };
    const named: SchemaNode = .{ .struct_ = .{ .fields = &.{ .{ .name = "id", .node = &leaf }, .{ .name = "name", .node = &optional_string } } } };
    const tagged: SchemaNode = .{ .struct_ = .{ .fields = &.{ .{ .name = "id", .node = &leaf }, .{ .name = "tags", .node = &strings } } } };
    const map: SchemaNode = .{ .map = .{ .key = &string, .value = &ints } };

    const Case = struct { name: []const u8, node: SchemaNode, max_def: u8, max_rep: u8 };
    for ([_]Case{
        .{ .name = "list<struct<id, optional name>>", .node = .{ .list = &named }, .max_def = 2, .max_rep = 1 },
        .{ .name = "struct<id, list<string> tags>", .node = tagged, .max_def = 1, .max_rep = 1 },
        // optional(+1 def), map(+1 def, +1 rep), list(+1 def, +1 rep)
        .{ .name = "optional<map<string, list<int32>>>", .node = .{ .optional = &map }, .max_def = 3, .max_rep = 2 },
    }) |case| {
        errdefer std.debug.print("case {s}\n", .{case.name});
        const levels = try case.node.computeLevels();
        try std.testing.expectEqual(case.max_def, levels.max_def);
        try std.testing.expectEqual(case.max_rep, levels.max_rep);
        try std.testing.expectEqual(@as(usize, 2), case.node.countLeafColumns());
    }
}

// =============================================================================
// Splitting rows into leaf columns
// =============================================================================

test "split list of int" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();

    const element = SchemaNode{ .int32 = .{} };
    const schema = SchemaNode{ .list = &element };

    const items = [_]Value{
        .{ .int32_val = 10 },
        .{ .int32_val = 20 },
        .{ .int32_val = 30 },
    };
    const value = Value{ .list_val = &items };

    var column = try splitRow(arena.allocator(), &schema, value);
    try std.testing.expectEqual(1, column.leaves.len);
    const got = column.leaves[0].committed(.int32);
    try std.testing.expectEqualSlices(i32, &.{ 10, 20, 30 }, got.values);
    try std.testing.expectEqualSlices(u32, &.{ 1, 1, 1 }, got.def); // list present
    try std.testing.expectEqualSlices(u32, &.{ 0, 1, 1 }, got.rep);
}

test "split struct with two fields" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();

    const id_node = SchemaNode{ .int64 = .{} };
    const score_node = SchemaNode{ .double = .{} };
    const schema = SchemaNode{ .struct_ = .{
        .fields = &[_]SchemaNode.Field{
            .{ .name = "id", .node = &id_node },
            .{ .name = "score", .node = &score_node },
        },
    } };

    const fields = [_]Value.FieldValue{
        .{ .name = "id", .value = .{ .int64_val = 100 } },
        .{ .name = "score", .value = .{ .double_val = 95.5 } },
    };
    const value = Value{ .struct_val = &fields };

    var column = try splitRow(arena.allocator(), &schema, value);
    try std.testing.expectEqual(2, column.leaves.len);
    try std.testing.expectEqualSlices(i64, &.{100}, column.leaves[0].committed(.int64).values);
    try std.testing.expectEqualSlices(f64, &.{95.5}, column.leaves[1].committed(.double).values);
    for ([_][]const u32{ column.leaves[0].committed(.int64).def, column.leaves[1].committed(.double).def }) |def| {
        try std.testing.expectEqualSlices(u32, &.{0}, def); // required all the way
    }
}

test "split simple map" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();

    const key_node = SchemaNode{ .byte_array = .{} };
    const value_node = SchemaNode{ .int32 = .{} };
    const bare_map = SchemaNode{ .map = .{ .key = &key_node, .value = &value_node } };
    const schema = SchemaNode{ .optional = &bare_map };

    const entries = [_]Value.MapEntryValue{
        .{ .key = .{ .bytes_val = "x" }, .value = .{ .int32_val = 1 } },
        .{ .key = .{ .bytes_val = "y" }, .value = .{ .int32_val = 2 } },
    };
    const value = Value{ .map_val = &entries };

    var column = try splitRow(arena.allocator(), &schema, value);
    // Map has 2 leaf columns: key and value
    try std.testing.expectEqual(2, column.leaves.len);
    const keys = column.leaves[0].committed(.byte_array).values;
    try std.testing.expectEqual(2, keys.len);
    try std.testing.expectEqualStrings("x", keys[0]);
    try std.testing.expectEqualStrings("y", keys[1]);
    try std.testing.expectEqualSlices(i32, &.{ 1, 2 }, column.leaves[1].committed(.int32).values);
    // The optional map and its entries give the key 2 levels; the value, which the footer
    // makes OPTIONAL, 3.
    try std.testing.expectEqualSlices(u32, &.{ 2, 2 }, column.leaves[0].committed(.byte_array).def);
    try std.testing.expectEqualSlices(u32, &.{ 3, 3 }, column.leaves[1].committed(.int32).def);
    for ([_][]const u32{ column.leaves[0].committed(.byte_array).rep, column.leaves[1].committed(.int32).rep }) |rep| {
        try std.testing.expectEqualSlices(u32, &.{ 0, 1 }, rep);
    }
}

test "split null values" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();

    const int_node = SchemaNode{ .int32 = .{} };
    const schema = SchemaNode{ .optional = &int_node };

    const value = Value{ .null_val = {} };

    var column = try splitRow(arena.allocator(), &schema, value);
    try std.testing.expectEqual(1, column.leaves.len);
    const got = column.leaves[0].committed(.int32);
    try std.testing.expectEqual(0, got.values.len);
    try std.testing.expectEqualSlices(u32, &.{0}, got.def); // null at def=0
}

test "split empty list" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();

    const element = SchemaNode{ .int32 = .{} };
    const schema = SchemaNode{ .list = &element };

    const empty_items = [_]Value{};
    const value = Value{ .list_val = &empty_items };

    var column = try splitRow(arena.allocator(), &schema, value);
    try std.testing.expectEqual(1, column.leaves.len);
    const got = column.leaves[0].committed(.int32);
    // Empty list: marker at def=0 (repeated group has no instances)
    try std.testing.expectEqual(0, got.values.len);
    try std.testing.expectEqualSlices(u32, &.{0}, got.def);
}

// =============================================================================
// Parquet round-trip tests
// =============================================================================

const parquet = @import("../lib.zig");
const helpers = @import("write_helpers.zig");
const ColumnDef = parquet.ColumnDef;

fn int(v: i32) Value {
    return .{ .int32_val = v };
}

fn text(v: []const u8) Value {
    return .{ .bytes_val = v };
}

/// One column written with `writeNestedColumn`, and the rows read back.
const Nested = struct {
    written: helpers.Written,
    rows: []parquet.Row,

    fn deinit(self: *Nested) void {
        helpers.freeRows(self.rows);
        self.written.deinit();
    }

    fn value(self: Nested, row: usize) Value {
        return self.rows[row].values[0];
    }
};

/// Writes `values` to one column of `node`, and expects one row per value.
fn writeAndRead(node: *const SchemaNode, values: []const Value) !Nested {
    var writer = try parquet.writeToBuffer(std.testing.allocator, &.{ColumnDef.fromNode("c", node)});
    defer writer.deinit();
    try writer.writeNestedColumn(0, values);

    var written = try helpers.closeAndOpen(&writer);
    errdefer written.deinit();
    const rows = try written.reader.readAllRows(0);
    errdefer helpers.freeRows(rows);
    try std.testing.expectEqual(values.len, rows.len);
    return .{ .written = written, .rows = rows };
}

/// Writes `values` to one column of `node` and expects to read them back.
fn expectRoundTrip(node: *const SchemaNode, values: []const Value) !void {
    var read = try writeAndRead(node, values);
    defer read.deinit();
    try helpers.expectColumn(read.rows, 0, values);
}

const int32_node: SchemaNode = .{ .int32 = .{} };
const string_node: SchemaNode = .{ .byte_array = .{} };
const int32_list_node: SchemaNode = .{ .list = &int32_node };
const string_int_map_node: SchemaNode = .{ .map = .{ .key = &string_node, .value = &int32_node } };
const optional_string_int_map_node: SchemaNode = .{ .optional = &string_int_map_node };

const empty_list: Value = .{ .list_val = &.{} };
const empty_map: Value = .{ .map_val = &.{} };

test "round-trip list<struct<id:i64, name:bytes, score:f64>>" {
    const id_node: SchemaNode = .{ .int64 = .{} };
    const score_node: SchemaNode = .{ .double = .{} };
    const struct_node: SchemaNode = .{ .struct_ = .{ .fields = &.{
        .{ .name = "id", .node = &id_node },
        .{ .name = "name", .node = &string_node },
        .{ .name = "score", .node = &score_node },
    } } };
    const item = struct {
        fn f(comptime id: i64, comptime name: []const u8, comptime score: f64) Value {
            const fields = comptime [_]Value.FieldValue{
                .{ .name = "id", .value = .{ .int64_val = id } },
                .{ .name = "name", .value = .{ .bytes_val = name } },
                .{ .name = "score", .value = .{ .double_val = score } },
            };
            return .{ .struct_val = &fields };
        }
    }.f;
    try expectRoundTrip(&.{ .list = &struct_node }, &.{
        .{ .list_val = &.{ item(1, "Alice", 95.5), item(2, "Bob", 88.0) } },
        .{ .list_val = &.{item(100, "Carol", 77.3)} },
    });
}

test "round-trip struct<id:i32, name:bytes, scores:list<i32>>" {
    const node: SchemaNode = .{ .struct_ = .{ .fields = &.{
        .{ .name = "id", .node = &int32_node },
        .{ .name = "name", .node = &string_node },
        .{ .name = "scores", .node = &int32_list_node },
    } } };
    const rows: []const Value = comptime &.{
        .{ .struct_val = &.{
            .{ .name = "id", .value = .{ .int32_val = 10 } },
            .{ .name = "name", .value = .{ .bytes_val = "Alice" } },
            .{ .name = "scores", .value = .{ .list_val = &.{ .{ .int32_val = 90 }, .{ .int32_val = 85 }, .{ .int32_val = 92 } } } },
        } },
        .{ .struct_val = &.{
            .{ .name = "id", .value = .{ .int32_val = 20 } },
            .{ .name = "name", .value = .{ .bytes_val = "Bob" } },
            .{ .name = "scores", .value = .{ .list_val = &.{.{ .int32_val = 88 }} } },
        } },
    };
    var read = try writeAndRead(&node, rows);
    defer read.deinit();
    // A struct of 3 fields is 3 physical columns.
    try std.testing.expectEqual(@as(usize, 3), read.written.reader.metadata.row_groups[0].columns.len);
    try helpers.expectColumn(read.rows, 0, rows);
}

test "round-trip optional<map<string, i32>> with null, empty and populated rows" {
    try expectRoundTrip(&optional_string_int_map_node, comptime &.{
        .{ .map_val = &.{ .{ .key = .{ .bytes_val = "a" }, .value = .{ .int32_val = 1 } }, .{ .key = .{ .bytes_val = "b" }, .value = .{ .int32_val = 2 } } } },
        .null_val,
        .{ .map_val = &.{} },
        .{ .map_val = &.{.{ .key = .{ .bytes_val = "x" }, .value = .{ .int32_val = 42 } }} },
    });
}

test "round-trip list<list<i32>>" {
    const rows: []const Value = comptime &.{
        .{ .list_val = &.{ .{ .list_val = &.{ .{ .int32_val = 1 }, .{ .int32_val = 2 } } }, .{ .list_val = &.{.{ .int32_val = 3 }} } } },
        .{ .list_val = &.{.{ .list_val = &.{.{ .int32_val = 4 }} }} },
        .{ .list_val = &.{} },
        .{ .list_val = &.{ .{ .list_val = &.{} }, .{ .list_val = &.{ .{ .int32_val = 5 }, .{ .int32_val = 6 } } } } },
    };
    var read = try writeAndRead(&.{ .list = &int32_list_node }, rows);
    defer read.deinit();
    try helpers.expectValue(rows[0], read.value(0));
    try helpers.expectValue(rows[1], read.value(1));
    // A bare list without entries may read as null, also as an inner list.
    try helpers.expectNullOr(empty_list, read.value(2));
    const last = read.value(3).asList().?;
    try std.testing.expectEqual(@as(usize, 2), last.len);
    try helpers.expectNullOr(empty_list, last[0]);
    try helpers.expectValue(rows[3].list_val[1], last[1]);
}

test "round-trip optional<list<i32>> with null rows" {
    const rows: []const Value = comptime &.{
        .{ .list_val = &.{ .{ .int32_val = 1 }, .{ .int32_val = 2 } } },
        .null_val,
        .{ .list_val = &.{} },
        .{ .list_val = &.{.{ .int32_val = 3 }} },
    };
    var read = try writeAndRead(&.{ .optional = &int32_list_node }, rows);
    defer read.deinit();
    try helpers.expectValue(rows[0], read.value(0));
    try helpers.expectValue(rows[1], read.value(1));
    try helpers.expectNullOr(empty_list, read.value(2));
    try helpers.expectValue(rows[3], read.value(3));
}

test "round-trip list<optional<i32>> with null elements" {
    const element: SchemaNode = .{ .optional = &int32_node };
    const rows: []const Value = comptime &.{
        .{ .list_val = &.{ .{ .int32_val = 1 }, .null_val, .{ .int32_val = 3 } } },
        .{ .list_val = &.{.null_val} },
        .{ .list_val = &.{} },
    };
    var read = try writeAndRead(&.{ .list = &element }, rows);
    defer read.deinit();
    try helpers.expectValue(rows[0], read.value(0));
    try helpers.expectValue(rows[1], read.value(1));
    try helpers.expectNullOr(empty_list, read.value(2));
}

test "round-trip map<string, list<i32>>" {
    const map: SchemaNode = .{ .map = .{ .key = &string_node, .value = &int32_list_node } };
    const rows: []const Value = comptime &.{
        .{ .map_val = &.{
            .{ .key = .{ .bytes_val = "tags" }, .value = .{ .list_val = &.{ .{ .int32_val = 1 }, .{ .int32_val = 2 } } } },
            .{ .key = .{ .bytes_val = "ids" }, .value = .{ .list_val = &.{.{ .int32_val = 3 }} } },
        } },
        .{ .map_val = &.{.{ .key = .{ .bytes_val = "empty" }, .value = .{ .list_val = &.{} } }} },
        .{ .map_val = &.{} },
    };
    var read = try writeAndRead(&.{ .optional = &map }, rows);
    defer read.deinit();
    try helpers.expectValue(rows[0], read.value(0));
    const second = read.value(1).asMap().?;
    try std.testing.expectEqual(@as(usize, 1), second.len);
    try helpers.expectValue(text("empty"), second[0].key);
    try helpers.expectNullOr(empty_list, second[0].value);
    try helpers.expectNullOr(empty_map, read.value(2));
}

test "round-trip list<map<string, i32>>" {
    const rows: []const Value = comptime &.{
        .{ .list_val = &.{
            .{ .map_val = &.{.{ .key = .{ .bytes_val = "a" }, .value = .{ .int32_val = 1 } }} },
            .{ .map_val = &.{.{ .key = .{ .bytes_val = "b" }, .value = .{ .int32_val = 2 } }} },
        } },
        .{ .list_val = &.{.{ .map_val = &.{} }} },
        .{ .list_val = &.{} },
    };
    var read = try writeAndRead(&.{ .list = &optional_string_int_map_node }, rows);
    defer read.deinit();
    try helpers.expectValue(rows[0], read.value(0));
    const second = read.value(1).asList().?;
    try std.testing.expectEqual(@as(usize, 1), second.len);
    try helpers.expectNullOr(empty_map, second[0]);
    try helpers.expectNullOr(empty_list, read.value(2));
}

test "round-trip struct<id:i32, meta:map<string, i32>>" {
    const node: SchemaNode = .{ .struct_ = .{ .fields = &.{
        .{ .name = "id", .node = &int32_node },
        .{ .name = "meta", .node = &optional_string_int_map_node },
    } } };
    const rows: []const Value = comptime &.{
        .{ .struct_val = &.{
            .{ .name = "id", .value = .{ .int32_val = 1 } },
            .{ .name = "meta", .value = .{ .map_val = &.{
                .{ .key = .{ .bytes_val = "a" }, .value = .{ .int32_val = 10 } },
                .{ .key = .{ .bytes_val = "b" }, .value = .{ .int32_val = 20 } },
            } } },
        } },
        .{ .struct_val = &.{
            .{ .name = "id", .value = .{ .int32_val = 2 } },
            .{ .name = "meta", .value = .{ .map_val = &.{} } },
        } },
    };
    var read = try writeAndRead(&node, rows);
    defer read.deinit();
    try helpers.expectValue(rows[0], read.value(0));
    try helpers.expectValue(int(2), read.value(1).getField("id").?);
    try helpers.expectNullOr(empty_map, read.value(1).getField("meta").?);
}

test "round-trip map<string, struct<x:i32, y:i32>>" {
    const point: SchemaNode = .{ .struct_ = .{ .fields = &.{
        .{ .name = "x", .node = &int32_node },
        .{ .name = "y", .node = &int32_node },
    } } };
    const map: SchemaNode = .{ .map = .{ .key = &string_node, .value = &point } };
    const rows: []const Value = comptime &.{
        .{ .map_val = &.{.{ .key = .{ .bytes_val = "pt" }, .value = .{ .struct_val = &.{
            .{ .name = "x", .value = .{ .int32_val = 1 } },
            .{ .name = "y", .value = .{ .int32_val = 2 } },
        } } }} },
        .{ .map_val = &.{} },
    };
    var read = try writeAndRead(&.{ .optional = &map }, rows);
    defer read.deinit();
    try helpers.expectValue(rows[0], read.value(0));
    try helpers.expectNullOr(empty_map, read.value(1));
}

test "nested leaves keep their logical types" {
    const Case = struct {
        name: []const u8,
        node: SchemaNode,
        logical: format.LogicalType,
        values: [2]Value,
    };
    const uuid1 = [16]u8{ 0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0, 0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0 };
    const uuid2 = [16]u8{ 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff };
    const cases = [_]Case{
        .{ .name = "string", .node = SchemaNode.string(), .logical = .string, .values = .{ text("Alice"), text("Bob") } },
        .{ .name = "date", .node = SchemaNode.date(), .logical = .date, .values = .{ int(19000), int(19365) } },
        .{
            .name = "timestamp_micros",
            .node = SchemaNode.timestamp(.micros, true),
            .logical = .{ .timestamp = .{ .is_adjusted_to_utc = true, .unit = .micros } },
            .values = .{ .{ .int64_val = 1705321800000000 }, .{ .int64_val = 1705325400000000 } },
        },
        .{
            .name = "timestamp_millis",
            .node = SchemaNode.timestamp(.millis, false),
            .logical = .{ .timestamp = .{ .is_adjusted_to_utc = false, .unit = .millis } },
            .values = .{ .{ .int64_val = 1705321800000 }, .{ .int64_val = 1705325400000 } },
        },
        .{
            .name = "time_millis",
            .node = SchemaNode.time(.millis, true),
            .logical = .{ .time = .{ .is_adjusted_to_utc = true, .unit = .millis } },
            .values = .{ int(45045000), int(64800000) },
        },
        .{
            .name = "time_micros",
            .node = SchemaNode.time(.micros, false),
            .logical = .{ .time = .{ .is_adjusted_to_utc = false, .unit = .micros } },
            .values = .{ .{ .int64_val = 45045000000 }, .{ .int64_val = 64800000000 } },
        },
        .{
            .name = "price",
            .node = SchemaNode.decimal(10, 2),
            .logical = .{ .decimal = .{ .precision = 10, .scale = 2 } },
            .values = .{ .{ .int64_val = 12345 }, .{ .int64_val = 99999 } },
        },
        .{
            .name = "quantity",
            .node = SchemaNode.decimal(5, 0),
            .logical = .{ .decimal = .{ .precision = 5, .scale = 0 } },
            .values = .{ int(100), int(50) },
        },
        .{ .name = "int8", .node = SchemaNode.signedInt(8), .logical = .{ .int = .{ .bit_width = 8, .is_signed = true } }, .values = .{ int(-128), int(127) } },
        .{ .name = "int16", .node = SchemaNode.signedInt(16), .logical = .{ .int = .{ .bit_width = 16, .is_signed = true } }, .values = .{ int(32767), int(-32768) } },
        .{
            .name = "uint32",
            .node = SchemaNode.unsignedInt(32),
            .logical = .{ .int = .{ .bit_width = 32, .is_signed = false } },
            .values = .{ int(@bitCast(@as(u32, 4000000000))), int(0) },
        },
        .{ .name = "json", .node = SchemaNode.json(), .logical = .json, .values = .{ text("{\"name\":\"Alice\",\"age\":30}"), text("[1,2,3]") } },
        .{ .name = "uuid", .node = SchemaNode.uuid(), .logical = .uuid, .values = .{ .{ .fixed_bytes_val = &uuid1 }, .{ .fixed_bytes_val = &uuid2 } } },
        .{ .name = "enum", .node = SchemaNode.enumType(), .logical = .enum_, .values = .{ text("PENDING"), text("COMPLETED") } },
    };

    // One struct field per case, and a list<STRING> column.
    var fields: [cases.len]SchemaNode.Field = undefined;
    var row_fields: [2][cases.len]Value.FieldValue = undefined;
    for (&cases, &fields, 0..) |*case, *field, i| {
        field.* = .{ .name = case.name, .node = &case.node };
        for (&row_fields, case.values) |*row, value| row[i] = .{ .name = case.name, .value = value };
    }
    const record: SchemaNode = .{ .struct_ = .{ .fields = &fields } };
    const records = [_]Value{ .{ .struct_val = &row_fields[0] }, .{ .struct_val = &row_fields[1] } };
    const string: SchemaNode = SchemaNode.string();
    const tags: []const Value = comptime &.{
        .{ .list_val = &.{ .{ .bytes_val = "rust" }, .{ .bytes_val = "zig" }, .{ .bytes_val = "go" } } },
        .{ .list_val = &.{.{ .bytes_val = "python" }} },
    };

    var writer = try parquet.writeToBuffer(std.testing.allocator, &.{
        ColumnDef.fromNode("record", &record),
        ColumnDef.fromNode("tags", &.{ .list = &string }),
    });
    defer writer.deinit();
    try writer.writeNestedColumn(0, &records);
    try writer.writeNestedColumn(1, tags);

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    const schema = written.reader.metadata.schema;
    for (cases) |case| {
        errdefer std.debug.print("field {s}\n", .{case.name});
        const element = for (schema) |element| {
            if (std.mem.eql(u8, element.name, case.name)) break element;
        } else return error.TestExpectedElement;
        try std.testing.expect(element.logical_type != null);
        try std.testing.expectEqual(case.logical, element.logical_type.?);
        if (case.logical == .uuid) {
            try std.testing.expectEqual(format.PhysicalType.fixed_len_byte_array, element.type_.?);
            try std.testing.expectEqual(@as(?i32, 16), element.type_length);
        }
    }
    // The last element is the element of "tags".
    try std.testing.expectEqual(format.LogicalType.string, schema[schema.len - 1].logical_type.?);

    try helpers.expectColumns(&written.reader, .{ &records, tags });
}

test "read old_list_structure.parquet (2-level list<list<int32>>)" {
    const file = std.Io.Dir.cwd().openFile(io, "../test-files-wild/parquet-testing/data/old_list_structure.parquet", .{}) catch |err| {
        std.debug.print("Could not open old_list_structure.parquet: {}\n", .{err});
        return err;
    };
    defer file.close(io);

    var reader = try parquet.openFileDynamic(std.testing.allocator, file, io, .{});
    defer reader.deinit();

    // One row: [[1, 2], [3, 4]]
    try helpers.expectColumns(&reader, .{comptime &[_]Value{.{ .list_val = &.{
        .{ .list_val = &.{ .{ .int32_val = 1 }, .{ .int32_val = 2 } } },
        .{ .list_val = &.{ .{ .int32_val = 3 }, .{ .int32_val = 4 } } },
    } }}});
}
