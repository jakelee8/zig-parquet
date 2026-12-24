//! Unsigned integers and timestamps through the Arrow path, and the bounds that files hold for
//! unsigned and float columns.

const std = @import("std");
const parquet = @import("../lib.zig");
const arrow = @import("../core/arrow.zig");
const arrow_batch = @import("../core/arrow_batch.zig");
const api_writer = @import("../api/zig/writer.zig");
const api_reader = @import("../api/zig/reader.zig");

const allocator = std.testing.allocator;
const SchemaNode = parquet.SchemaNode;
const Value = parquet.Value;

const u32_type: parquet.format.LogicalType = .{ .int = .{ .bit_width = 32, .is_signed = false } };
const u64_type: parquet.format.LogicalType = .{ .int = .{ .bit_width = 64, .is_signed = false } };

fn rowValues(arena: std.mem.Allocator, row: usize) ![]const Value {
    const a: u32 = if (row == 0) 5 else std.math.maxInt(u32) - 1;
    const b: u64 = if (row == 0) 6 else std.math.maxInt(u64) - 1;
    const small: Value = .{ .int32_val = @bitCast(a) };
    const large: Value = .{ .int64_val = @bitCast(b) };
    const fields = try arena.dupe(Value.FieldValue, &.{ .{ .name = "a", .value = small }, .{ .name = "b", .value = large } });
    const deep = try arena.dupe(Value.FieldValue, &.{.{ .name = "l", .value = .{ .list_val = try arena.dupe(Value, &.{ small, small }) } }});
    return arena.dupe(Value, &.{
        small,
        large,
        .{ .list_val = try arena.dupe(Value, &.{ small, small }) },
        .{ .list_val = try arena.dupe(Value, &.{large}) },
        .{ .struct_val = fields },
        .{ .struct_val = deep },
    });
}

fn unsignedFile() ![]u8 {
    var writer = try api_writer.createBufferDynamic(allocator);
    defer writer.deinit();
    const small = try writer.allocSchemaNode(.{ .int32 = .{ .logical = u32_type } });
    const large = try writer.allocSchemaNode(.{ .int64 = .{ .logical = u64_type } });
    const list_small = try writer.allocSchemaNode(.{ .list = small });
    const list_large = try writer.allocSchemaNode(.{ .list = large });
    const fields = try writer.allocSchemaFields(2);
    fields[0] = .{ .name = "a", .node = small };
    fields[1] = .{ .name = "b", .node = large };
    const deep = try writer.allocSchemaFields(1);
    deep[0] = .{ .name = "l", .node = list_small };
    try writer.addColumn("a", .uint32, .{});
    try writer.addColumn("b", .uint64, .{});
    try writer.addColumnNested("list_a", list_small, .{});
    try writer.addColumnNested("list_b", list_large, .{});
    try writer.addColumnNested("s", try writer.allocSchemaNode(.{ .struct_ = .{ .fields = fields } }), .{});
    try writer.addColumnNested("deep", try writer.allocSchemaNode(.{ .struct_ = .{ .fields = deep } }), .{});
    writer.write_page_index = true;
    try writer.begin();
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    for (0..2) |row| {
        for (try rowValues(arena.allocator(), row), 0..) |v, col| switch (v) {
            .int32_val => |i| try writer.setInt32(col, i),
            .int64_val => |i| try writer.setInt64(col, i),
            else => try writer.setValue(col, v),
        };
        try writer.addRow();
    }
    try writer.close();
    return writer.toOwnedSlice();
}

/// Reads `file` as Arrow and writes the arrays to a new file with the schema they came with.
fn rewrite(file: []const u8) ![]u8 {
    var reader = try api_reader.openBufferDynamic(allocator, file, .{});
    defer reader.deinit();
    var batch = try arrow_batch.readColumns(allocator, reader.getSource(), reader.metadata, 0, .{});
    defer batch.deinit();
    const defs = try arrow_batch.importSchemaFromArrow(allocator, &batch.schema);
    defer arrow_batch.freeImportedColumnDefs(allocator, defs);
    var writer = try api_writer.writeToBuffer(allocator, defs);
    defer writer.deinit();
    writer.write_page_index = true;
    var schemas: [6]arrow.ArrowSchema = undefined;
    for (batch.arrays, 0..) |_, i| schemas[i] = batch.schema.children.?[i].*;
    try arrow_batch.writeRowGroupFromArrow(&writer, allocator, batch.arrays, schemas[0..batch.arrays.len]);
    try writer.close();
    return writer.toOwnedSlice();
}

fn expectUnsignedFile(file: []const u8) !void {
    var reader = try api_reader.openBufferDynamic(allocator, file, .{});
    defer reader.deinit();
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const rows = try reader.readAllRows(0);
    defer {
        for (rows) |row| row.deinit();
        allocator.free(rows);
    }
    for (rows, 0..) |row, r| for (try rowValues(arena.allocator(), r), row.values) |want, got| {
        try std.testing.expectEqualDeep(want, got);
    };
    for (reader.metadata.schema) |element| if (element.type_) |t| {
        try std.testing.expectEqualDeep(if (t == .int32) u32_type else u64_type, element.logical_type.?);
    };
    // The bounds are in the unsigned order, which the deprecated fields do not have.
    for (reader.metadata.row_groups[0].columns) |chunk| {
        const meta = chunk.meta_data.?;
        const stats = meta.statistics.?;
        const min, const max = if (meta.type_ == .int32)
            .{ "\x05\x00\x00\x00", "\xfe\xff\xff\xff" }
        else
            .{ "\x06\x00\x00\x00\x00\x00\x00\x00", "\xfe\xff\xff\xff\xff\xff\xff\xff" };
        try std.testing.expectEqualSlices(u8, min, stats.min_value.?);
        try std.testing.expectEqualSlices(u8, max, stats.max_value.?);
        try std.testing.expectEqual(null, stats.min);
        try std.testing.expectEqual(null, stats.max);
        try std.testing.expect(chunk.column_index_offset != null);
        try std.testing.expect(chunk.offset_index_offset != null);
    }
}

test "unsigned integers above the signed range survive a write from Arrow" {
    const file = try unsignedFile();
    defer allocator.free(file);
    try expectUnsignedFile(file);
    const copy = try rewrite(file);
    defer allocator.free(copy);
    try expectUnsignedFile(copy);
}

test "Arrow timestamps with any time zone are written as adjusted to UTC" {
    const Case = struct { format: [:0]const u8, utc: bool };
    for ([_]Case{
        .{ .format = "tsu:", .utc = false },
        .{ .format = "tsu:UTC", .utc = true },
        .{ .format = "tsu:Europe/Paris", .utc = true },
        .{ .format = "tsn:+02:00", .utc = true },
    }) |case| {
        var child: arrow.ArrowSchema = std.mem.zeroes(arrow.ArrowSchema);
        child.format = case.format.ptr;
        child.name = "t";
        var children = [_]*arrow.ArrowSchema{&child};
        var root: arrow.ArrowSchema = std.mem.zeroes(arrow.ArrowSchema);
        root.format = "+s";
        root.name = "";
        root.n_children = 1;
        root.children = &children;
        const defs = try arrow_batch.importSchemaFromArrow(allocator, &root);
        defer arrow_batch.freeImportedColumnDefs(allocator, defs);
        try std.testing.expectEqual(case.utc, defs[0].logical_type.?.timestamp.is_adjusted_to_utc);
    }
}

const Fixture = struct {
    values: [2]u64,
    offsets: [2]i32 = .{ 0, 2 },
    leaf_buffers: [2]?*anyopaque = undefined,
    list_buffers: [2]?*anyopaque = undefined,
    leaf: arrow.ArrowArray = undefined,
    leaf_schema: arrow.ArrowSchema = undefined,
    list: arrow.ArrowArray = undefined,
    list_schema: arrow.ArrowSchema = undefined,
    child: [1]*arrow.ArrowArray = undefined,
    child_schema: [1]*arrow.ArrowSchema = undefined,

    /// Two values of `leaf_format` ("I" or "L"), as a column and as one list.
    fn init(self: *Fixture, leaf_format: [*:0]const u8, large: u64) void {
        self.* = .{ .values = .{ 5, large } };
        if (leaf_format[0] == 'I') @as(*[2]u32, @ptrCast(&self.values)).* = .{ 5, @intCast(large) };
        self.leaf_buffers = .{ null, @ptrCast(&self.values) };
        self.list_buffers = .{ null, @ptrCast(&self.offsets) };
        self.leaf = std.mem.zeroes(arrow.ArrowArray);
        self.leaf.length = 2;
        self.leaf.n_buffers = 2;
        self.leaf.buffers = &self.leaf_buffers;
        self.leaf_schema = std.mem.zeroes(arrow.ArrowSchema);
        self.leaf_schema.format = leaf_format;
        self.leaf_schema.name = "x";
        self.child = .{&self.leaf};
        self.child_schema = .{&self.leaf_schema};
        self.list = self.leaf;
        self.list.length = 1;
        self.list.buffers = &self.list_buffers;
        self.list.n_children = 1;
        self.list.children = &self.child;
        self.list_schema = self.leaf_schema;
        self.list_schema.format = "+l";
        self.list_schema.n_children = 1;
        self.list_schema.children = &self.child_schema;
    }
};

test "unsigned Arrow values are stored as numbers in columns that are not unsigned" {
    const Def = parquet.ColumnDef;
    const cases = [_]struct { format: [:0]const u8, large: u64, target: parquet.format.PhysicalType, fits: bool }{
        .{ .format = "I", .large = 4_000_000_000, .target = .int64, .fits = true },
        .{ .format = "I", .large = 4_000_000_000, .target = .int32, .fits = false },
        .{ .format = "I", .large = 7, .target = .int32, .fits = true },
        .{ .format = "L", .large = (1 << 63) + 5, .target = .int64, .fits = false },
        .{ .format = "L", .large = 1 << 62, .target = .int64, .fits = true },
    };
    for (cases) |case| {
        var fixture: Fixture = undefined;
        fixture.init(case.format, case.large);
        const leaf: SchemaNode = if (case.target == .int32) .{ .int32 = .{} } else .{ .int64 = .{} };
        const list: SchemaNode = .{ .list = &leaf };
        const defs = [_]Def{
            .{ .name = "x", .type_ = case.target, .optional = false },
            .{ .name = "x", .type_ = case.target, .optional = false, .is_list = true },
            Def.fromNode("x", &list),
        };
        for (defs, 0..) |def, shape| {
            var writer = try api_writer.writeToBuffer(allocator, &.{def});
            defer writer.deinit();
            const array = if (shape == 0) fixture.leaf else fixture.list;
            const schema = if (shape == 0) fixture.leaf_schema else fixture.list_schema;
            const result = arrow_batch.writeRowGroupFromArrow(&writer, allocator, &.{array}, &.{schema});
            if (!case.fits) {
                // A nested column reports every value that does not convert as TypeMismatch.
                try std.testing.expectError(if (shape == 2) error.TypeMismatch else error.IntegerOverflow, result);
                continue;
            }
            try result;
            try writer.close();
            const file = try writer.toOwnedSlice();
            defer allocator.free(file);
            var reader = try api_reader.openBufferDynamic(allocator, file, .{});
            defer reader.deinit();
            const rows = try reader.readAllRows(0);
            defer {
                for (rows) |row| row.deinit();
                allocator.free(rows);
            }
            const got = if (shape == 0) rows[1].values[0] else rows[0].values[0].list_val[1];
            const number: i64 = if (got == .int32_val) got.int32_val else got.int64_val;
            try std.testing.expectEqual(@as(i64, @intCast(case.large)), number);
        }
    }
}

test "the bounds of a float column follow the format's rules for zero and NaN" {
    const nan = std.math.nan(f64);
    for ([_][4]f64{ .{ 0.0, -0.0, 0.0, -0.0 }, .{ 1.0, 2.0, nan, nan } }, 0..) |values, case| {
        var writer = try api_writer.createBufferDynamic(allocator);
        defer writer.deinit();
        try writer.addColumn("d", .double_, .{ .use_dictionary = false });
        writer.write_page_index = true;
        writer.setMaxPageSize(16); // two values
        try writer.begin();
        for (values) |v| {
            try writer.setDouble(0, v);
            try writer.addRow();
        }
        try writer.close();
        const file = try writer.toOwnedSlice();
        defer allocator.free(file);
        var reader = try api_reader.openBufferDynamic(allocator, file, .{});
        defer reader.deinit();
        const chunk = reader.metadata.row_groups[0].columns[0];
        try std.testing.expect(chunk.offset_index_offset != null);
        // The second page of the second case holds only NaN.
        try std.testing.expectEqual(case == 0, chunk.column_index_offset != null);
        if (case == 0) {
            const stats = chunk.meta_data.?.statistics.?;
            try std.testing.expectEqualSlices(u8, &@as([8]u8, @bitCast(@as(f64, -0.0))), stats.min_value.?);
            try std.testing.expectEqualSlices(u8, &@as([8]u8, @bitCast(@as(f64, 0.0))), stats.max_value.?);
        }
    }
}
