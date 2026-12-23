//! Unsigned integers and timestamps through the Arrow path, and the bounds that files hold for
//! columns whose order differs from that of their physical type.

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
    // Signed bounds of these values would be [maximum - 1, 5]: every reader would skip row 0
    // or row 1.
    for (reader.metadata.row_groups[0].columns) |chunk| {
        const stats = chunk.meta_data.?.statistics.?;
        try std.testing.expectEqual(null, stats.min_value);
        try std.testing.expectEqual(null, stats.max_value);
        try std.testing.expectEqual(null, chunk.column_index_offset);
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
