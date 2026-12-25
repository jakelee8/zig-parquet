//! INTERVAL Type Tests
//!
//! Tests for INTERVAL type support:
//! - Round-trip write/read with Writer/Reader API
//! - Round-trip write/read with DynamicWriter/DynamicReader API
//! - Nullable interval columns
//! - Statistics are NOT written (per Parquet spec, sort order is undefined)

const std = @import("std");
const io = std.testing.io;
const parquet = @import("../lib.zig");
const helpers = @import("helpers.zig");
const format = parquet.format;
const types = parquet.types;
const Interval = types.Interval;
const TypeInfo = parquet.TypeInfo;

test "round-trip INTERVAL with Writer/Reader API" {
    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();

    const intervals = [_][12]u8{
        Interval.fromComponents(1, 15, 3600000).toBytes(), // 1 month, 15 days, 1 hour
        Interval.fromComponents(0, 0, 1000).toBytes(), // 1 second
        Interval.fromComponents(12, 0, 0).toBytes(), // 1 year
    };
    const values = [_][]const u8{ &intervals[0], &intervals[1], &intervals[2] };
    try tmp.writeColumns(&.{parquet.ColumnDef.interval("duration", false)}, .{&values});

    var reader = try tmp.openReader();
    defer reader.deinit();

    const col_schema = reader.getSchema()[1]; // First column (schema[0] is root)
    try std.testing.expectEqual(format.PhysicalType.fixed_len_byte_array, col_schema.type_.?);
    try std.testing.expectEqual(@as(i32, 12), col_schema.type_length.?);
    try std.testing.expect(col_schema.converted_type != null);
    try std.testing.expectEqual(@as(i32, format.ConvertedType.INTERVAL), col_schema.converted_type.?);
    // INTERVAL uses ConvertedType only
    try std.testing.expect(col_schema.logical_type == null);

    try helpers.expectColumns(&reader, .{&values});
}

test "round-trip nullable INTERVAL with DynamicWriter/DynamicReader API" {
    const values = [_]?*const [12]u8{
        &Interval.fromMonths(6).toBytes(),
        null,
        &Interval.fromSeconds(90).toBytes(),
    };

    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();
    {
        var writer = try parquet.createFileDynamic(std.testing.allocator, tmp.file, io);
        defer writer.deinit();
        try writer.addColumn("duration", TypeInfo.interval, .{});
        try writer.begin();
        try helpers.addRows(&writer, .{&values});
        try writer.close();
    }

    var reader = try tmp.openReader();
    defer reader.deinit();
    try helpers.expectColumns(&reader, .{&values});
}

test "INTERVAL statistics are not written" {
    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();
    try tmp.writeColumns(&.{parquet.ColumnDef.interval("duration", false)}, .{&[_][]const u8{
        &Interval.fromMonths(1).toBytes(),
        &Interval.fromMonths(12).toBytes(),
    }});

    var reader = try tmp.openReader();
    defer reader.deinit();
    const stats = reader.getColumnStatistics(0, 0);

    // INTERVAL has no sort order, so it has no min and max.
    try std.testing.expectEqual(null, stats.?.getMinBytes());
    try std.testing.expectEqual(null, stats.?.getMaxBytes());
}

test "INTERVAL leaves of nested columns keep their type, and 12 plain bytes have none" {
    const SchemaNode = parquet.SchemaNode;
    const interval: SchemaNode = .interval();
    const optional: SchemaNode = .{ .optional = &interval };
    const list: SchemaNode = .{ .list = &optional };
    const plain: SchemaNode = .fixedBinary(12);
    const map: SchemaNode = .{ .map = .{ .key = &interval, .value = &optional } };
    const node: SchemaNode = .{ .struct_ = .{ .fields = &.{
        .{ .name = "list", .node = &list },
        .{ .name = "map", .node = &map },
        .{ .name = "plain", .node = &plain },
    } } };

    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();
    try writer.addColumnNested("nested", &node, .{});
    try writer.addColumn("flat_plain", .fixedBytes(12), .{});
    try writer.begin();
    const month = Interval.fromMonths(1).toBytes();
    const second = Interval.fromSeconds(1).toBytes();
    const value: parquet.Value = .{ .struct_val = &.{
        .{ .name = "list", .value = .{ .list_val = &.{ .{ .fixed_bytes_val = &month }, .null_val } } },
        .{ .name = "map", .value = .{ .map_val = &.{.{ .key = .{ .fixed_bytes_val = &second }, .value = .{ .fixed_bytes_val = &month } }} } },
        .{ .name = "plain", .value = .{ .fixed_bytes_val = &second } },
    } };
    try writer.setValue(0, value);
    try writer.setBytes(1, &month);
    try writer.addRow();
    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();
    const reader = &written.reader;

    const INTERVAL = format.ConvertedType.INTERVAL;
    for ([_]?i32{ INTERVAL, INTERVAL, INTERVAL, null, null }, 0..) |converted, leaf| {
        errdefer std.debug.print("leaf {d}\n", .{leaf});
        try std.testing.expectEqual(converted, reader.getLeafSchemaElement(leaf).?.converted_type);
        // INTERVAL has no sort order, so it has no min.
        try std.testing.expectEqual(converted == null, reader.getColumnStatistics(leaf, 0).?.getMinBytes() != null);
    }

    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const read = try SchemaNode.buildFromElements(arena.allocator(), reader.getSchema(), 1);
    try std.testing.expectEqualDeep(&node, read.node);

    const rows = try reader.readAllRows(0);
    defer helpers.freeRows(std.testing.allocator, rows);
    try helpers.expectValueEqual(value, rows[0].getColumn(0).?);
}
