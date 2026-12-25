//! `writeRowGroupFromArrow` writes a batch whole or not at all, and refuses what the schema has
//! no place for.

const std = @import("std");
const parquet = @import("../lib.zig");
const c_writer = @import("../api/c/writer.zig");
const err = @import("../api/c/error.zig");
const helpers = @import("helpers.zig");
const freeRows = helpers.freeRows;

const ArrowArray = parquet.ArrowArray;
const ArrowSchema = parquet.ArrowSchema;
const ColumnDef = parquet.ColumnDef;
const SchemaNode = parquet.SchemaNode;
const Writer = parquet.Writer;
const testing = std.testing;

fn array(length: i64, buffers: []?*anyopaque, children: []*ArrowArray) ArrowArray {
    return .{
        .length = length,
        .null_count = -1,
        .offset = 0,
        .n_buffers = @intCast(buffers.len),
        .n_children = @intCast(children.len),
        .buffers = buffers.ptr,
        .children = children.ptr,
        .dictionary = null,
        .release = null,
        .private_data = null,
    };
}

fn schemaOf(fmt: [*:0]const u8, name: [*:0]const u8, children: []*ArrowSchema) ArrowSchema {
    return .{
        .format = fmt,
        .name = name,
        .metadata = null,
        .flags = 0,
        .n_children = @intCast(children.len),
        .children = children.ptr,
        .dictionary = null,
        .release = null,
        .private_data = null,
    };
}

/// Prints integers, nulls and what contains them.
fn printValue(out: *std.Io.Writer, value: parquet.Value) !void {
    switch (value) {
        .null_val => try out.writeAll("null,"),
        .int32_val => |v| try out.print("{d},", .{v}),
        .list_val => |items| {
            try out.writeAll("[");
            for (items) |item| try printValue(out, item);
            try out.writeAll("]");
        },
        .struct_val => |fields| {
            try out.writeAll("(");
            for (fields) |field| try printValue(out, field.value);
            try out.writeAll(")");
        },
        else => return error.TestUnexpectedResult,
    }
}

/// Closes `writer` and returns its rows, printed.
fn rowsOf(arena: std.mem.Allocator, writer: *Writer) ![]const u8 {
    var file = try helpers.closeAndRead(writer);
    defer file.deinit();
    const rows = file.rows;
    var out: std.Io.Writer.Allocating = .init(arena);
    for (rows) |row| for (row.values) |value| try printValue(&out.writer, value);
    return out.toOwnedSlice();
}

/// A batch of the columns a: int32, l: list<int32> (a schema node) and b: int32, all required.
const Batch = struct {
    a: [2]i32 = .{ 1, 2 },
    items: [3]i32 = .{ 3, 4, 5 },
    offsets: [3]i32 = .{ 0, 2, 3 },
    b: [2]i32 = .{ 6, 7 },
    /// The validity of `b`.
    valid: u8 = 0b11,
    a_buffers: [2]?*anyopaque = undefined,
    item_buffers: [2]?*anyopaque = undefined,
    list_buffers: [2]?*anyopaque = undefined,
    b_buffers: [2]?*anyopaque = undefined,
    item: ArrowArray = undefined,
    list_children: [1]*ArrowArray = undefined,
    arrays: [3]ArrowArray = undefined,
    item_schema: ArrowSchema = undefined,
    list_schema_children: [1]*ArrowSchema = undefined,
    schemas: [3]ArrowSchema = undefined,

    const int_node: SchemaNode = .{ .int32 = .{} };
    const list_node: SchemaNode = .{ .list = &int_node };
    const columns = [_]ColumnDef{
        .{ .name = "a", .type_ = .int32 },
        ColumnDef.fromNode("l", &list_node),
        .{ .name = "b", .type_ = .int32 },
    };

    fn link(self: *Batch) void {
        self.a_buffers = .{ null, &self.a };
        self.item_buffers = .{ null, &self.items };
        self.list_buffers = .{ null, &self.offsets };
        self.b_buffers = .{ &self.valid, &self.b };
        self.item = array(3, &self.item_buffers, &.{});
        self.list_children = .{&self.item};
        self.arrays = .{
            array(2, &self.a_buffers, &.{}),
            array(2, &self.list_buffers, &self.list_children),
            array(2, &self.b_buffers, &.{}),
        };
        self.item_schema = schemaOf("i", "element", &.{});
        self.list_schema_children = .{&self.item_schema};
        self.schemas = .{ schemaOf("i", "a", &.{}), schemaOf("+l", "l", &self.list_schema_children), schemaOf("i", "b", &.{}) };
    }

    fn write(self: *Batch, writer: *Writer) !void {
        return parquet.writeRowGroupFromArrow(writer, testing.allocator, &self.arrays, &self.schemas);
    }
};

test "a batch with an error in its last column can be corrected" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var batch: Batch = .{};
    batch.link();

    var clean = try parquet.writeToBuffer(testing.allocator, &Batch.columns);
    defer clean.deinit();
    try batch.write(&clean);
    const want = try rowsOf(arena.allocator(), &clean);
    try testing.expectEqualStrings("1,[3,4,]6,2,[5,]7,", want);

    var writer = try parquet.writeToBuffer(testing.allocator, &Batch.columns);
    defer writer.deinit();
    writer.write_page_index = true;
    batch.valid = 0b01;
    try testing.expectError(error.NullInRequiredColumn, batch.write(&writer));
    // Another row count, and another choice of the page index.
    batch.valid = 0b11;
    batch.arrays[2].length = 1;
    writer.write_page_index = false;
    try testing.expectError(error.RowCountMismatch, batch.write(&writer));
    try testing.expectError(error.ColumnNotWritten, writer.close());
    batch.arrays[2].length = 2;
    try batch.write(&writer);
    // The writer has one row group, which a refused batch leaves alone.
    try testing.expectError(error.ColumnAlreadyWritten, batch.write(&writer));
    try testing.expectEqualStrings(want, try rowsOf(arena.allocator(), &writer));
    try testing.expectError(error.InvalidState, batch.write(&writer));
}

test "a batch needs every column, and only unwritten ones" {
    var batch: Batch = .{};
    batch.link();
    var writer = try parquet.writeToBuffer(testing.allocator, &Batch.columns);
    defer writer.deinit();
    try testing.expectError(error.InvalidColumnIndex, parquet.writeRowGroupFromArrow(&writer, testing.allocator, batch.arrays[0..2], batch.schemas[0..2]));
    // A column of another call stays.
    try writer.writeColumn(i32, 2, &.{ 8, 9 });
    try testing.expectError(error.ColumnAlreadyWritten, batch.write(&writer));
    try testing.expectError(error.ColumnAlreadyWritten, writer.writeColumn(i32, 2, &.{ 8, 9 }));
}

test "a batch that an allocation failure ended can be written again" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var batch: Batch = .{};
    batch.link();
    var want: ?[]const u8 = null;
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var failing: testing.FailingAllocator = .init(testing.allocator, .{});
        var writer = try parquet.writeToBuffer(failing.allocator(), &Batch.columns);
        defer writer.deinit();
        failing.fail_index = failing.alloc_index + fail_index;
        failing.resize_fail_index = failing.resize_index;
        const result = parquet.writeRowGroupFromArrow(&writer, failing.allocator(), &batch.arrays, &batch.schemas);
        const failed = failing.has_induced_failure;
        failing.fail_index = std.math.maxInt(usize);
        failing.resize_fail_index = std.math.maxInt(usize);
        if (result) |_| {} else |e| {
            if (writer.target_writer.failure != null) {
                // The buffer behind the writer could not grow, which is a refused write.
                try testing.expectEqual(error.OutOfMemory, e);
                try testing.expectError(error.OutOfMemory, writer.close());
                continue;
            }
            try testing.expectEqual(error.OutOfMemory, e);
            try batch.write(&writer);
        }
        const rows = try rowsOf(arena.allocator(), &writer);
        if (want) |w| try testing.expectEqualStrings(w, rows) else want = rows;
        if (!failed) break;
    }
}

test "a struct array needs every field, and hidden values under a null struct are not read" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const columns = [_]ColumnDef{.{
        .name = "s",
        .type_ = .int32,
        .is_struct = true,
        .optional = true,
        .struct_fields = &.{
            .{ .name = "days", .type_ = .int32, .optional = true, .logical_type = .date },
            .{ .name = "amount", .type_ = .int32, .optional = true, .logical_type = .{ .decimal = .{ .precision = 9, .scale = 0 } } },
        },
    }};
    // The second row is null, and what lies under it does not fit INT32.
    var days = [_]i64{ 86_400_000, std.math.maxInt(i64) };
    var amounts = [_]i128{ 5, 1 << 100 };
    var valid: u8 = 0b01;
    var days_buffers = [_]?*anyopaque{ null, &days };
    var amount_buffers = [_]?*anyopaque{ null, &amounts };
    var days_array = array(2, &days_buffers, &.{});
    var amount_array = array(2, &amount_buffers, &.{});
    var children = [_]*ArrowArray{ &days_array, &amount_array };
    var buffers = [_]?*anyopaque{&valid};
    var days_schema = schemaOf("tdm", "days", &.{});
    var amount_schema = schemaOf("d:9,0", "amount", &.{});
    var schema_children = [_]*ArrowSchema{ &days_schema, &amount_schema };

    var writer = try parquet.writeToBuffer(testing.allocator, &columns);
    defer writer.deinit();
    try testing.expectError(error.TypeMismatch, parquet.writeRowGroupFromArrow(
        &writer,
        testing.allocator,
        &.{array(2, &buffers, children[0..1])},
        &.{schemaOf("+s", "s", schema_children[0..1])},
    ));
    const whole = array(2, &buffers, &children);
    const schema = schemaOf("+s", "s", &schema_children);
    valid = 0b11;
    try testing.expectError(error.IntegerOverflow, parquet.writeRowGroupFromArrow(&writer, testing.allocator, &.{whole}, &.{schema}));
    valid = 0b01;
    try parquet.writeRowGroupFromArrow(&writer, testing.allocator, &.{whole}, &.{schema});
    var file = try helpers.closeAndRead(&writer);
    defer file.deinit();
    const rows = file.rows;
    const fields = rows[0].values[0].struct_val;
    try testing.expectEqual(1, fields[0].value.int32_val);
    try testing.expectEqual(5, fields[1].value.int32_val);
}

/// Writes one array as the one column `def`, and returns its rows, printed.
fn written(arena: std.mem.Allocator, def: ColumnDef, arr: ArrowArray, schema: ArrowSchema) ![]const u8 {
    var writer = try parquet.writeToBuffer(testing.allocator, &.{def});
    defer writer.deinit();
    try parquet.writeRowGroupFromArrow(&writer, testing.allocator, &.{arr}, &.{schema});
    return rowsOf(arena, &writer);
}

test "the children of a struct have the names of its fields, in their order" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const int: SchemaNode = .{ .int32 = .{} };
    const nullable: SchemaNode = .{ .optional = &int };
    const node: SchemaNode = .{ .struct_ = .{ .fields = &.{ .{ .name = "a", .node = &nullable }, .{ .name = "b", .node = &nullable } } } };
    const list: SchemaNode = .{ .list = &node };
    const flat: ColumnDef = .{ .name = "s", .type_ = .int32, .is_struct = true, .struct_fields = &.{
        .{ .name = "a", .type_ = .int32, .optional = true },
        .{ .name = "b", .type_ = .int32, .optional = true },
    } };

    var first = [_]i32{ 1, 2 };
    var second = [_]i32{ 7, 8 };
    var first_buffers = [_]?*anyopaque{ null, &first };
    var second_buffers = [_]?*anyopaque{ null, &second };
    var first_array = array(2, &first_buffers, &.{});
    var second_array = array(2, &second_buffers, &.{});
    var no_validity = [_]?*anyopaque{null};
    var a_schema = schemaOf("i", "a", &.{});
    var b_schema = schemaOf("i", "b", &.{});
    var c_schema = schemaOf("i", "c", &.{});
    var children = [_]*ArrowArray{ &first_array, &second_array, &second_array };
    var in_order = [_]*ArrowSchema{ &a_schema, &b_schema, &c_schema };
    var swapped_arrays = [_]*ArrowArray{ &second_array, &first_array };
    var swapped = [_]*ArrowSchema{ &b_schema, &a_schema };
    var misnamed = [_]*ArrowSchema{ &a_schema, &c_schema };
    var offsets = [_]i32{ 0, 1, 2 };
    var list_buffers = [_]?*anyopaque{ null, &offsets };

    for ([_]ColumnDef{ flat, ColumnDef.fromNode("s", &node), ColumnDef.fromNode("s", &list) }, 0..) |def, shape| {
        const Case = struct { arrays: []*ArrowArray, schemas: []*ArrowSchema, fits: bool };
        for ([_]Case{
            .{ .arrays = children[0..2], .schemas = in_order[0..2], .fits = true },
            .{ .arrays = &swapped_arrays, .schemas = &swapped, .fits = false },
            .{ .arrays = children[0..2], .schemas = &misnamed, .fits = false },
            .{ .arrays = children[0..1], .schemas = in_order[0..1], .fits = false },
            .{ .arrays = &children, .schemas = &in_order, .fits = false },
        }) |case| {
            var struct_array = array(2, &no_validity, case.arrays);
            var struct_schema = schemaOf("+s", "s", case.schemas);
            var list_children = [_]*ArrowArray{&struct_array};
            var list_schemas = [_]*ArrowSchema{&struct_schema};
            const got = if (shape == 2)
                written(a, def, array(2, &list_buffers, &list_children), schemaOf("+l", "s", &list_schemas))
            else
                written(a, def, struct_array, struct_schema);
            if (!case.fits) {
                try testing.expectError(error.TypeMismatch, got);
            } else try testing.expectEqualStrings(if (shape == 2) "[(1,7,)][(2,8,)]" else "(1,7,)(2,8,)", try got);
        }
    }

    // The schemas are compared, and not the rows: these have no struct.
    var all_null: u8 = 0;
    var null_buffers = [_]?*anyopaque{&all_null};
    const optional_node: SchemaNode = .{ .optional = &node };
    for ([_]i64{ 2, 0 }) |rows| {
        try testing.expectError(error.TypeMismatch, written(a, ColumnDef.fromNode("s", &optional_node), array(rows, &null_buffers, children[0..2]), schemaOf("+s", "s", &misnamed)));
    }

    // The fields of a flat struct are addressed by their index, and may share a name.
    const flat_twice: ColumnDef = .{ .name = "s", .type_ = .int32, .is_struct = true, .struct_fields = &.{
        .{ .name = "a", .type_ = .int32, .optional = true },
        .{ .name = "a", .type_ = .int32, .optional = true },
    } };
    var same_names = [_]*ArrowSchema{ &a_schema, &a_schema };
    try testing.expectEqualStrings("(1,7,)(2,8,)", try written(a, flat_twice, array(2, &no_validity, children[0..2]), schemaOf("+s", "s", &same_names)));
}

test "a batch has the names of the columns, in their order" {
    var batch: Batch = .{};
    batch.link();
    var writer = try parquet.writeToBuffer(testing.allocator, &Batch.columns);
    defer writer.deinit();
    std.mem.swap(ArrowArray, &batch.arrays[0], &batch.arrays[2]);
    std.mem.swap(ArrowSchema, &batch.schemas[0], &batch.schemas[2]);
    try testing.expectError(error.TypeMismatch, batch.write(&writer));
    std.mem.swap(ArrowArray, &batch.arrays[0], &batch.arrays[2]);
    std.mem.swap(ArrowSchema, &batch.schemas[0], &batch.schemas[2]);
    try batch.write(&writer);
}

test "lists of fixed-length elements are written with their imported schema" {
    // Two rows of one element each: 32 bytes hold the elements of every width.
    var data: [32]u8 = undefined;
    for (&data, 0..) |*byte, i| byte.* = @intCast(i % 16);
    var decimals = [_]i128{ 12345678901234567890, -7 };
    var offsets = [_]i32{ 0, 1, 2 };
    for ([_]struct { [*:0]const u8, *anyopaque, []const u8, []const u8 }{
        .{ "w:16", &data, data[0..16], data[16..] },
        .{ "e", &data, data[0..2], data[2..4] },
        .{ "d:20,2", &decimals, &.{ 0, 0xab, 0x54, 0xa9, 0x8c, 0xeb, 0x1f, 0x0a, 0xd2 }, &.{ 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xf9 } },
    }) |case| {
        const fmt, const values, const first, const second = case;
        var element_buffers = [_]?*anyopaque{ null, values };
        var elements = array(2, &element_buffers, &.{});
        var children = [_]*ArrowArray{&elements};
        var buffers = [_]?*anyopaque{ null, &offsets };
        var element_schema = schemaOf(fmt, "element", &.{});
        var schemas = [_]*ArrowSchema{&element_schema};
        var schema = schemaOf("+l", "l", &schemas);
        var roots = [_]*ArrowSchema{&schema};
        const root = schemaOf("+s", "", &roots);
        const defs = try parquet.importSchemaFromArrow(testing.allocator, &root);
        defer parquet.freeImportedColumnDefs(testing.allocator, defs);

        var writer = try parquet.writeToBuffer(testing.allocator, defs);
        defer writer.deinit();
        try parquet.writeRowGroupFromArrow(&writer, testing.allocator, &.{array(2, &buffers, &children)}, &.{schema});
        var file = try helpers.closeAndRead(&writer);
        defer file.deinit();
        const rows = file.rows;
        for (rows, [_][]const u8{ first, second }) |row, want| {
            try testing.expectEqualSlices(u8, want, row.values[0].list_val[0].asBytes().?);
        }
    }
}

test "only the elements that a list addresses are read" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const int: SchemaNode = .{ .int32 = .{} };
    const list: SchemaNode = .{ .list = &int };
    const optional: SchemaNode = .{ .optional = &list };
    const flat: ColumnDef = .{ .name = "l", .type_ = .int32, .optional = true, .is_list = true };
    const node = ColumnDef.fromNode("l", &optional);

    // Values that fit INT32 lie between ones that do not.
    const big = 1 << 100;
    var decimals = [_]i128{ big, 5, 6, big, 7, big };
    var decimal_buffers = [_]?*anyopaque{ null, &decimals };
    var elements = array(decimals.len, &decimal_buffers, &.{});
    var children = [_]*ArrowArray{&elements};
    var element_schema = schemaOf("d:9,0", "element", &.{});
    var schemas = [_]*ArrowSchema{&element_schema};
    const schema = schemaOf("+l", "l", &schemas);
    // The lists [big], [5, 6], null over big, [7] and [big]; the slice holds the middle three.
    var offsets = [_]i32{ 0, 1, 3, 4, 5, 6 };
    var valid: u8 = 0b11011;
    var buffers = [_]?*anyopaque{ &valid, &offsets };
    var lists = array(3, &buffers, &children);
    lists.offset = 1;
    const amount: parquet.format.LogicalType = .{ .decimal = .{ .precision = 9, .scale = 0 } };
    const amount_int: SchemaNode = .{ .int32 = .{ .logical = amount } };
    const amount_list: SchemaNode = .{ .list = &amount_int };
    const amount_optional: SchemaNode = .{ .optional = &amount_list };
    var amount_flat = flat;
    amount_flat.logical_type = amount;
    const amounts = [_]ColumnDef{ amount_flat, ColumnDef.fromNode("l", &amount_optional) };
    for (amounts) |def| try testing.expectEqualStrings("[5,6,]null,[7,]", try written(a, def, lists, schema));
    lists.length = 4;
    for (amounts) |def| try testing.expectError(error.IntegerOverflow, written(a, def, lists, schema));

    // Elements that no list addresses need no buffers, and neither does an array without rows.
    var no_buffers = [_]?*anyopaque{ null, null };
    elements = array(3, &no_buffers, &.{});
    var element_int = schemaOf("i", "element", &.{});
    schemas[0] = &element_int;
    var empty_offsets = [_]i32{ 3, 3, 3 };
    buffers = .{ null, &empty_offsets };
    lists = array(2, &buffers, &children);
    for ([_]ColumnDef{ flat, node }) |def| {
        try testing.expectEqualStrings("[][]", try written(a, def, lists, schema));
        try testing.expectEqualStrings("", try written(a, def, array(0, &no_buffers, &children), schema));
        // The same elements in use.
        empty_offsets = .{ 0, 1, 3 };
        try testing.expectError(error.TypeMismatch, written(a, def, lists, schema));
        empty_offsets = .{ 3, 3, 3 };
    }
}

test "an array of the null type is refused in every place" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const int: SchemaNode = .{ .int32 = .{} };
    const nullable: SchemaNode = .{ .optional = &int };
    const list: SchemaNode = .{ .list = &nullable };
    const node: SchemaNode = .{ .struct_ = .{ .fields = &.{.{ .name = "a", .node = &list }} } };
    var nulls = array(2, &.{}, &.{});
    var null_schema = schemaOf("n", "a", &.{});
    var children = [_]*ArrowArray{&nulls};
    var schemas = [_]*ArrowSchema{&null_schema};
    var no_validity = [_]?*anyopaque{null};
    try testing.expectError(error.TypeMismatch, written(arena.allocator(), ColumnDef.fromNode("s", &node), array(2, &no_validity, &children), schemaOf("+s", "s", &schemas)));
    try testing.expectError(error.TypeMismatch, written(arena.allocator(), .{ .name = "a", .type_ = .int32, .optional = true }, nulls, null_schema));
}

test "a map array has no null key" {
    const columns = [_]ColumnDef{.{ .name = "m", .type_ = .int32, .is_map = true, .map_value_type = .boolean }};
    var keys = [_]i32{ 1, 2 };
    var values: u8 = 0b10;
    var key_valid: u8 = 0b01;
    var offsets = [_]i32{ 0, 2 };
    var key_buffers = [_]?*anyopaque{ &key_valid, &keys };
    var value_buffers = [_]?*anyopaque{ null, &values };
    var key_array = array(2, &key_buffers, &.{});
    var value_array = array(2, &value_buffers, &.{});
    var entry_children = [_]*ArrowArray{ &key_array, &value_array };
    var entry_buffers = [_]?*anyopaque{null};
    var entries = array(2, &entry_buffers, &entry_children);
    var children = [_]*ArrowArray{&entries};
    var buffers = [_]?*anyopaque{ null, &offsets };
    var key_schema = schemaOf("i", "key", &.{});
    var value_schema = schemaOf("b", "value", &.{});
    var entry_schemas = [_]*ArrowSchema{ &key_schema, &value_schema };
    var entries_schema = schemaOf("+s", "entries", &entry_schemas);
    var schema_children = [_]*ArrowSchema{&entries_schema};
    const map = array(1, &buffers, &children);
    const schema = schemaOf("+m", "m", &schema_children);

    var writer = try parquet.writeToBuffer(testing.allocator, &columns);
    defer writer.deinit();
    try testing.expectError(error.NullInRequiredColumn, parquet.writeRowGroupFromArrow(&writer, testing.allocator, &.{map}, &.{schema}));
    key_valid = 0b11;
    try parquet.writeRowGroupFromArrow(&writer, testing.allocator, &.{map}, &.{schema});
    var file = try helpers.closeAndRead(&writer);
    defer file.deinit();
    const rows = file.rows;
    const got = rows[0].values[0].map_val;
    try testing.expectEqual(2, got.len);
    try testing.expect(!got[0].value.bool_val);
    try testing.expect(got[1].value.bool_val);
}

test "the C writer takes a corrected batch" {
    var batch: Batch = .{};
    batch.link();
    var children = [_]*ArrowArray{ &batch.arrays[0], &batch.arrays[1], &batch.arrays[2] };
    var schema_children = [_]*ArrowSchema{ &batch.schemas[0], &batch.schemas[1], &batch.schemas[2] };
    var buffers = [_]?*anyopaque{null};
    const root = array(2, &buffers, &children);
    const schema = schemaOf("+s", "", &schema_children);

    var handle: ?*anyopaque = null;
    try testing.expectEqual(err.ZP_OK, c_writer.zp_writer_open_memory(&handle));
    defer c_writer.zp_writer_free(handle);
    try testing.expectEqual(err.ZP_OK, c_writer.zp_writer_set_schema(handle, &schema));
    var none = array(2, &buffers, &.{});
    none.children = null;
    const no_schema = schemaOf("+s", "", &.{});
    try testing.expectEqual(err.ZP_ERROR_INVALID_ARGUMENT, c_writer.zp_writer_write_row_group(handle, &none, &no_schema));
    batch.valid = 0b01;
    try testing.expect(c_writer.zp_writer_write_row_group(handle, &root, &schema) != err.ZP_OK);
    batch.valid = 0b11;
    try testing.expectEqual(err.ZP_OK, c_writer.zp_writer_write_row_group(handle, &root, &schema));
    try testing.expectEqual(err.ZP_OK, c_writer.zp_writer_close(handle));
}

/// Writes an empty array of `fmt` to column `def`.
fn writeEmpty(def: ColumnDef, fmt: [*:0]const u8, children: []*ArrowArray, schemas: []*ArrowSchema) !void {
    var buffers = [_]?*anyopaque{ null, null, null };
    var writer = try parquet.writeToBuffer(testing.allocator, &.{def});
    defer writer.deinit();
    try parquet.writeRowGroupFromArrow(&writer, testing.allocator, &.{array(0, &buffers, children)}, &.{schemaOf(fmt, "x", schemas)});
}

test "a batch column has a type whose values the column takes" {
    const Def = ColumnDef;
    const int8 = Def.int8("x", false);
    const int16 = Def.int16("x", false);
    const uint16 = Def.uint16("x", false);
    const uint32 = Def.uint32("x", false);
    const int32: Def = .{ .name = "x", .type_ = .int32 };
    const int64: Def = .{ .name = "x", .type_ = .int64 };
    const bytes: Def = .{ .name = "x", .type_ = .byte_array };
    const string = Def.string("x", false);
    const float16 = Def.float16("x", false);
    const millis = Def.timestamp("x", .millis, false, false);
    const utc_millis = Def.timestamp("x", .millis, true, false);
    const converted_millis: Def = .{ .name = "x", .type_ = .int64, .converted_type = parquet.format.ConvertedType.TIMESTAMP_MILLIS };
    const decimal = Def.decimal("x", 10, 2, false);
    const cases = [_]struct { [*:0]const u8, Def, bool }{
        // Integers of a range that the column holds, and unsigned ones by value.
        .{ "c", int8, true },
        .{ "c", int32, true },
        .{ "s", int8, false },
        .{ "i", int8, false },
        .{ "i", int16, false },
        .{ "i", int64, false },
        .{ "l", int32, false },
        .{ "C", int16, true },
        .{ "C", int32, true },
        .{ "C", int8, false },
        .{ "S", uint16, true },
        .{ "I", int32, true },
        .{ "I", int64, true },
        .{ "I", uint16, false },
        .{ "L", int64, true },
        .{ "L", uint32, false },
        .{ "c", uint16, false },
        .{ "i", uint32, false },
        // Values that only share the storage.
        .{ "i", Def.date("x", false), false },
        .{ "tdD", int32, false },
        .{ "tdD", Def.date("x", false), true },
        .{ "tdm", Def.date("x", false), true },
        .{ "tts", Def.time("x", .millis, false, false), true },
        .{ "ttu", Def.time("x", .nanos, false, false), false },
        .{ "tss:", millis, true },
        .{ "tsm:", millis, true },
        .{ "tsn:", millis, false },
        .{ "tsu:", millis, false },
        .{ "tsm:", utc_millis, false },
        .{ "tsm:", int64, false },
        .{ "tsm:Europe/Paris", utc_millis, true },
        .{ "tsm:UTC", converted_millis, true },
        .{ "tsu:UTC", converted_millis, false },
        .{ "d:5,2", decimal, true },
        .{ "d:10,2", decimal, true },
        .{ "d:11,2", decimal, false },
        .{ "d:5,4", decimal, false },
        .{ "d:9,0", int32, false },
        .{ "u", string, true },
        .{ "U", string, true },
        .{ "u", bytes, true },
        .{ "z", bytes, true },
        .{ "Z", bytes, true },
        .{ "z", string, false },
        .{ "u", Def.bson("x", false), false },
        .{ "z", Def.bson("x", false), true },
        .{ "e", float16, true },
        .{ "w:2", float16, false },
        .{ "w:16", Def.uuid("x", false), true },
        .{ "w:8", Def.uuid("x", false), false },
        .{ "w:12", Def.interval("x", false), true },
        .{ "f", .{ .name = "x", .type_ = .int32 }, false },
    };
    for (cases) |case| {
        const fmt, const def, const fits = case;
        errdefer std.debug.print("{s} into {any}\n", .{ fmt, def });
        const result = writeEmpty(def, fmt, &.{}, &.{});
        if (fits) try result else try testing.expectError(error.TypeMismatch, result);
    }
}

test "the leaves of nested columns have types whose values they take" {
    const millis: SchemaNode = .{ .int64 = .{ .logical = .{ .timestamp = .{ .is_adjusted_to_utc = false, .unit = .millis } } } };
    const int8: SchemaNode = .{ .int32 = .{ .logical = .{ .int = .{ .bit_width = 8, .is_signed = true } } } };
    var buffers = [_]?*anyopaque{ null, null, null };
    for ([_]struct { *const SchemaNode, [*:0]const u8, [*:0]const u8 }{
        .{ &millis, "tsm:", "tsu:" },
        .{ &int8, "c", "i" },
    }) |case| {
        const leaf, const fits, const other = case;
        const list: SchemaNode = .{ .list = leaf };
        const struct_: SchemaNode = .{ .struct_ = .{ .fields = &.{.{ .name = "a", .node = leaf }} } };
        const map: SchemaNode = .{ .map = .{ .key = &int8, .value = leaf } };
        for ([_][*:0]const u8{ fits, other }) |fmt| {
            var value = array(0, &buffers, &.{});
            var key = array(0, &buffers, &.{});
            var one = [_]*ArrowArray{&value};
            var pair = [_]*ArrowArray{ &key, &value };
            var entries = array(0, &buffers, &pair);
            var entry = [_]*ArrowArray{&entries};

            var value_schema = schemaOf(fmt, "a", &.{});
            var key_schema = schemaOf("c", "key", &.{});
            var one_schema = [_]*ArrowSchema{&value_schema};
            var pair_schemas = [_]*ArrowSchema{ &key_schema, &value_schema };
            var entries_schema = schemaOf("+s", "entries", &pair_schemas);
            var entry_schema = [_]*ArrowSchema{&entries_schema};

            const results = [_]anyerror!void{
                writeEmpty(ColumnDef.fromNode("x", &list), "+l", &one, &one_schema),
                writeEmpty(ColumnDef.fromNode("x", &struct_), "+s", &one, &one_schema),
                writeEmpty(ColumnDef.fromNode("x", &map), "+m", &entry, &entry_schema),
            };
            for (results) |result| {
                if (fmt == fits) try result else try testing.expectError(error.TypeMismatch, result);
            }
        }
        // The same for the flat columns of a list and a struct.
        const logical = switch (leaf.*) {
            .int32 => |p| p.logical,
            .int64 => |p| p.logical,
            else => unreachable,
        };
        const physical: parquet.format.PhysicalType = if (leaf.* == .int32) .int32 else .int64;
        var value = array(0, &buffers, &.{});
        var one = [_]*ArrowArray{&value};
        var value_schema = schemaOf(other, "a", &.{});
        var one_schema = [_]*ArrowSchema{&value_schema};
        const flat_list: ColumnDef = .{ .name = "x", .type_ = physical, .logical_type = logical, .is_list = true };
        const flat_struct: ColumnDef = .{ .name = "x", .type_ = .int32, .is_struct = true, .struct_fields = &.{.{ .name = "a", .type_ = physical, .logical_type = logical }} };
        try testing.expectError(error.TypeMismatch, writeEmpty(flat_list, "+l", &one, &one_schema));
        try testing.expectError(error.TypeMismatch, writeEmpty(flat_struct, "+s", &one, &one_schema));
    }
}

test "a map key takes the values of its converted type" {
    const Converted = parquet.format.ConvertedType;
    const above_i32: u32 = 3_000_000_000;
    const Case = struct { i32, [*:0]const u8, u32, bool };
    for ([_]Case{
        .{ Converted.UINT_32, "I", above_i32, true },
        .{ Converted.UINT_32, "i", above_i32, false },
        .{ Converted.DATE, "tdD", 5, true },
        .{ Converted.DATE, "i", 5, false },
    }) |case| {
        const converted, const fmt, const stored, const fits = case;
        errdefer std.debug.print("{s} into converted type {d}\n", .{ fmt, converted });
        var offsets = [_]i32{ 0, 1 };
        var keys = [_]u32{stored};
        var values = [_]i32{1};
        var none = [_]?*anyopaque{null};
        var map_buffers = [_]?*anyopaque{ null, &offsets };
        var key_buffers = [_]?*anyopaque{ null, &keys };
        var value_buffers = [_]?*anyopaque{ null, &values };
        var key = array(1, &key_buffers, &.{});
        var value = array(1, &value_buffers, &.{});
        var pair = [_]*ArrowArray{ &key, &value };
        var entries = array(1, &none, &pair);
        var entry = [_]*ArrowArray{&entries};
        var key_schema = schemaOf(fmt, "key", &.{});
        var value_schema = schemaOf("i", "value", &.{});
        var pair_schemas = [_]*ArrowSchema{ &key_schema, &value_schema };
        var entries_schema = schemaOf("+s", "entries", &pair_schemas);
        var entry_schema = [_]*ArrowSchema{&entries_schema};

        var writer = try parquet.writeToBuffer(testing.allocator, &.{.{ .name = "x", .type_ = .int32, .converted_type = converted, .is_map = true, .map_value_type = .int32 }});
        defer writer.deinit();
        const result = parquet.writeRowGroupFromArrow(&writer, testing.allocator, &.{array(1, &map_buffers, &entry)}, &.{schemaOf("+m", "x", &entry_schema)});
        if (!fits) {
            try testing.expectError(error.TypeMismatch, result);
            continue;
        }
        try result;
        var read = try helpers.closeAndRead(&writer);
        defer read.deinit();
        const got: u32 = @bitCast(read.rows[0].getColumn(0).?.map_val[0].key.int32_val);
        try testing.expectEqual(stored, got);
    }
}

test "a decimal in a list takes the storage of its column" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const Case = struct { from: [*:0]const u8, to: i32, node: SchemaNode };
    for ([_]Case{
        .{ .from = "d:5,0", .to = 12, .node = .{ .int64 = .{ .logical = .{ .decimal = .{ .precision = 12, .scale = 0 } } } } },
        .{ .from = "d:25,0", .to = 30, .node = .{ .fixed_len_byte_array = .{ .len = 13, .logical = .{ .decimal = .{ .precision = 30, .scale = 0 } } } } },
    }) |case| {
        const list: SchemaNode = .{ .list = &case.node };
        var values = [_]i128{-7};
        var offsets = [_]i32{ 0, 1 };
        var value_buffers = [_]?*anyopaque{ null, &values };
        var list_buffers = [_]?*anyopaque{ null, &offsets };
        var elements = array(1, &value_buffers, &.{});
        var children = [_]*ArrowArray{&elements};
        var element_schema = schemaOf(case.from, "element", &.{});
        var schemas = [_]*ArrowSchema{&element_schema};

        var writer = try parquet.writeToBuffer(testing.allocator, &.{ColumnDef.fromNode("l", &list)});
        defer writer.deinit();
        try parquet.writeRowGroupFromArrow(&writer, testing.allocator, &.{array(1, &list_buffers, &children)}, &.{schemaOf("+l", "l", &schemas)});
        var file = try helpers.closeAndRead(&writer);
        defer file.deinit();
        const rows = file.rows;
        const got = rows[0].values[0].list_val[0];
        if (case.to == 12) {
            try testing.expectEqual(-7, got.int64_val);
        } else {
            const want = @as([12]u8, @splat(0xff)) ++ [_]u8{0xf9};
            try testing.expectEqualSlices(u8, &want, got.asBytes().?);
        }
    }
}

test "a dictionary-encoded array is refused, in the schema and in a batch" {
    var dictionary_schema = schemaOf("u", "", &.{});
    for (0..4) |place| {
        var leaf = schemaOf("i", "element", &.{});
        var key = schemaOf("i", "key", &.{});
        var one = [_]*ArrowSchema{&leaf};
        var pair = [_]*ArrowSchema{ &key, &leaf };
        var entries = schemaOf("+s", "entries", &pair);
        var entry = [_]*ArrowSchema{&entries};
        var column = switch (place) {
            0 => schemaOf("i", "x", &.{}),
            1 => schemaOf("+l", "x", &one),
            2 => schemaOf("+s", "x", &one),
            else => schemaOf("+m", "x", &entry),
        };
        (if (place == 0) &column else &leaf).dictionary = &dictionary_schema;
        var columns = [_]*ArrowSchema{&column};
        const root = schemaOf("+s", "", &columns);
        try testing.expectError(error.UnsupportedType, parquet.importSchemaFromArrow(testing.allocator, &root));
    }

    var batch: Batch = .{};
    batch.link();
    var writer = try parquet.writeToBuffer(testing.allocator, &Batch.columns);
    defer writer.deinit();
    batch.schemas[0].dictionary = &dictionary_schema;
    try testing.expectError(error.UnsupportedType, batch.write(&writer));
    batch.schemas[0].dictionary = null;
    var indices = array(0, &batch.a_buffers, &.{});
    batch.item.dictionary = &indices;
    try testing.expectError(error.UnsupportedType, batch.write(&writer));
    batch.item.dictionary = null;
    try batch.write(&writer);
}

test "a batch is a struct array: its offset applies to its columns, and no row of it is null" {
    var batch: Batch = .{};
    batch.link();
    var children = [_]*ArrowArray{ &batch.arrays[0], &batch.arrays[1], &batch.arrays[2] };
    var schema_children = [_]*ArrowSchema{ &batch.schemas[0], &batch.schemas[1], &batch.schemas[2] };
    const schema = schemaOf("+s", "", &schema_children);
    var valid: u8 = 0b01;
    var buffers = [_]?*anyopaque{&valid};

    var handle: ?*anyopaque = null;
    try testing.expectEqual(err.ZP_OK, c_writer.zp_writer_open_memory(&handle));
    defer c_writer.zp_writer_free(handle);
    var batch_schema = schema;
    try testing.expectEqual(err.ZP_OK, c_writer.zp_writer_set_schema(handle, &batch_schema));

    var rows = array(2, &buffers, &children);
    try testing.expect(c_writer.zp_writer_write_row_group(handle, &rows, &schema) != err.ZP_OK);
    try testing.expect(std.mem.indexOf(u8, std.mem.span(c_writer.zp_writer_error_message(handle)), "NullInRequiredColumn") != null);
    valid = 0b11;

    // A negative offset, which the offset of a column would make up for, and columns that
    // are shorter than the struct's offset and length say.
    batch.arrays[0].offset = 1;
    batch.arrays[0].length = 1;
    rows.length = 1;
    for ([_]i64{ -1, 1 }) |offset| {
        rows.offset = offset;
        try testing.expectEqual(err.ZP_ERROR_INVALID_ARGUMENT, c_writer.zp_writer_write_row_group(handle, &rows, &schema));
    }

    // The second entry of each column.
    batch.arrays[0].offset = 0;
    batch.arrays[0].length = 2;
    rows.offset = 1;
    try testing.expectEqual(err.ZP_OK, c_writer.zp_writer_write_row_group(handle, &rows, &schema));
    try testing.expectEqual(err.ZP_OK, c_writer.zp_writer_close(handle));
    var data: [*]const u8 = undefined;
    var len: usize = 0;
    try testing.expectEqual(err.ZP_OK, c_writer.zp_writer_get_buffer(handle, &data, &len));
    var reader = try parquet.openBufferDynamic(testing.allocator, data[0..len], .{});
    defer reader.deinit();
    const read = try reader.readAllRows(0);
    defer freeRows(testing.allocator, read);
    try testing.expectEqual(1, read.len);
    try testing.expectEqual(2, read[0].values[0].int32_val);
    try testing.expectEqual(5, read[0].values[1].list_val[0].int32_val);
    try testing.expectEqual(7, read[0].values[2].int32_val);
}

test "a decimal scale is between 0 and the precision" {
    for ([_][*:0]const u8{ "d:5,-2", "d:5,6" }) |fmt| {
        var column = schemaOf(fmt, "x", &.{});
        var columns = [_]*ArrowSchema{&column};
        const root = schemaOf("+s", "", &columns);
        try testing.expectError(error.InvalidSchema, parquet.importSchemaFromArrow(testing.allocator, &root));
    }
}

test "an array whose offset and length pass the largest int64 is refused" {
    var values = [_]i32{1};
    var buffers = [_]?*anyopaque{ null, &values };
    var huge = array(1, &buffers, &.{});
    huge.offset = std.math.maxInt(i64);
    var writer = try parquet.writeToBuffer(testing.allocator, &.{.{ .name = "a", .type_ = .int32 }});
    defer writer.deinit();
    try testing.expectError(error.TypeMismatch, parquet.writeRowGroupFromArrow(&writer, testing.allocator, &.{huge}, &.{schemaOf("i", "a", &.{})}));
}

test "a flat map column takes keys and values of logical types" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var date = [_]i64{86_400_000};
    var seconds = [_]i64{2};
    var small = [_]i8{-3};
    var unsigned = [_]u64{5};
    var amount = [_]i64{7};
    var narrow = [_]u32{9};
    const Case = struct { from: [*:0]const u8, data: *anyopaque, to: parquet.format.PhysicalType, logical: ?parquet.format.LogicalType, want: []const u8 };
    for ([_]Case{
        .{ .from = "tdm", .data = &date, .to = .int32, .logical = .date, .want = "1" },
        .{ .from = "tss:", .data = &seconds, .to = .int64, .logical = .{ .timestamp = .{ .is_adjusted_to_utc = false, .unit = .millis } }, .want = "2000" },
        .{ .from = "c", .data = &small, .to = .int32, .logical = .{ .int = .{ .bit_width = 8, .is_signed = true } }, .want = "-3" },
        .{ .from = "L", .data = &unsigned, .to = .int64, .logical = .{ .int = .{ .bit_width = 64, .is_signed = false } }, .want = "5" },
        .{ .from = "d:12,2,64", .data = &amount, .to = .int64, .logical = .{ .decimal = .{ .precision = 12, .scale = 2 } }, .want = "7" },
        .{ .from = "I", .data = &narrow, .to = .int64, .logical = null, .want = "9" },
    }) |case| {
        var def = ColumnDef.map("m", .int32, case.to, true);
        def.logical_type = .date;
        def.map_value_logical_type = case.logical;
        var keys = [_]i32{11};
        var offsets = [_]i32{ 0, 1 };
        var key_buffers = [_]?*anyopaque{ null, &keys };
        var value_buffers = [_]?*anyopaque{ null, case.data };
        var key_array = array(1, &key_buffers, &.{});
        var value_array = array(1, &value_buffers, &.{});
        var entry_children = [_]*ArrowArray{ &key_array, &value_array };
        var entry_buffers = [_]?*anyopaque{null};
        var entries = array(1, &entry_buffers, &entry_children);
        var children = [_]*ArrowArray{&entries};
        var buffers = [_]?*anyopaque{ null, &offsets };
        var key_schema = schemaOf("tdD", "key", &.{});
        var value_schema = schemaOf(case.from, "value", &.{});
        var entry_schemas = [_]*ArrowSchema{ &key_schema, &value_schema };
        var entries_schema = schemaOf("+s", "entries", &entry_schemas);
        var schema_children = [_]*ArrowSchema{&entries_schema};

        var writer = try parquet.writeToBuffer(testing.allocator, &.{def});
        defer writer.deinit();
        try parquet.writeRowGroupFromArrow(&writer, testing.allocator, &.{array(1, &buffers, &children)}, &.{schemaOf("+m", "m", &schema_children)});
        var file = try helpers.closeAndRead(&writer);
        defer file.deinit();
        const rows = file.rows;
        const entry = rows[0].values[0].map_val[0];
        try testing.expectEqual(11, entry.key.int32_val);
        const got: i64 = if (entry.value == .int32_val) entry.value.int32_val else entry.value.int64_val;
        try testing.expectEqualStrings(case.want, try std.fmt.allocPrint(arena.allocator(), "{d}", .{got}));
    }
}

test "a flat list column takes a large list" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var values = [_]i32{ 1, 2, 3 };
    var offsets = [_]i64{ 0, 2, 2, 3 };
    var value_buffers = [_]?*anyopaque{ null, &values };
    var elements = array(3, &value_buffers, &.{});
    var children = [_]*ArrowArray{&elements};
    var valid: u8 = 0b101;
    var buffers = [_]?*anyopaque{ &valid, &offsets };
    var element_schema = schemaOf("i", "element", &.{});
    var schemas = [_]*ArrowSchema{&element_schema};
    const def: ColumnDef = .{ .name = "l", .type_ = .int32, .optional = true, .is_list = true };
    try testing.expectEqualStrings("[1,2,]null,[3,]", try written(arena.allocator(), def, array(3, &buffers, &children), schemaOf("+L", "l", &schemas)));
}

/// `ArrowSchema.metadata` of key and value pairs.
fn metadataOf(arena: std.mem.Allocator, pairs: []const [2][]const u8) ![*:0]const u8 {
    var out: std.Io.Writer.Allocating = .init(arena);
    try out.writer.writeAll(&std.mem.toBytes(@as(i32, @intCast(pairs.len))));
    for (pairs) |pair| for (pair) |text| {
        try out.writer.writeAll(&std.mem.toBytes(@as(i32, @intCast(text.len))));
        try out.writer.writeAll(text);
    };
    return (try out.toOwnedSliceSentinel(0)).ptr;
}

test "16 bytes are a UUID only when the Arrow schema names that extension type" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const key = "ARROW:extension:name";
    const uuid = try metadataOf(arena.allocator(), &.{ .{ "k", "" }, .{ key, "arrow.uuid" } });
    const other = try metadataOf(arena.allocator(), &.{.{ key, "arrow.json" }});
    const none = try metadataOf(arena.allocator(), &.{});

    for ([_]struct { [*:0]const u8, ?[*:0]const u8, bool }{
        .{ "w:16", null, false },
        .{ "w:16", none, false },
        .{ "w:16", other, false },
        .{ "w:16", uuid, true },
        .{ "w:8", uuid, false },
    }) |case| {
        const fmt, const metadata, const is_uuid = case;
        // A column, the element of a list and the field of a struct.
        var leaf = schemaOf(fmt, "x", &.{});
        leaf.metadata = metadata;
        var child = [_]*ArrowSchema{&leaf};
        var list = schemaOf("+l", "l", &child);
        var struct_ = schemaOf("+s", "s", &child);
        var columns = [_]*ArrowSchema{ &leaf, &list, &struct_ };
        var root = schemaOf("+s", "", &columns);
        // The import, and the import of the schema that a file with its columns exports.
        for (0..2) |_| {
            const defs = try parquet.importSchemaFromArrow(testing.allocator, &root);
            defer parquet.freeImportedColumnDefs(testing.allocator, defs);
            var writer = try parquet.writeToBuffer(testing.allocator, defs);
            defer writer.deinit();
            var leaves: usize = 0;
            for (writer.schema) |element| if (element.type_ != null) {
                leaves += 1;
                try testing.expectEqual(is_uuid, element.logical_type != null and element.logical_type.? == .uuid);
            };
            try testing.expectEqual(3, leaves);
            root.doRelease();
            root = try parquet.exportSchemaAsArrow(testing.allocator, .{ .schema = writer.schema });
        }
        root.doRelease();
    }

    var leaf = schemaOf("w:16", "x", &.{});
    const negative = std.mem.toBytes([2]i32{ 1, -1 }) ++ [1]u8{0};
    leaf.metadata = @ptrCast(&negative);
    var columns = [_]*ArrowSchema{&leaf};
    try testing.expectError(error.InvalidSchema, parquet.importSchemaFromArrow(testing.allocator, &schemaOf("+s", "", &columns)));
}
