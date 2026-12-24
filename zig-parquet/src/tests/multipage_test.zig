//! Multi-page Writer/Reader Tests
//!
//! Comprehensive tests for multi-page support across all column types.
//! These tests verify that data written with row group size constraints
//! can be correctly read back, using the DynamicWriter/DynamicReader APIs.

const std = @import("std");
const parquet = @import("../lib.zig");
const helpers = @import("write_helpers.zig");
const DynamicWriter = parquet.DynamicWriter;
const DynamicReader = parquet.DynamicReader;
const TypeInfo = parquet.TypeInfo;
const Row = parquet.Row;
const SchemaNode = parquet.SchemaNode;
const build_options = @import("build_options");

/// Rows of each test: three row groups of `group_size`.
const row_count = 12;
const group_size = 4;

fn readAllRowsAllGroups(reader: *DynamicReader) ![]Row {
    const allocator = std.testing.allocator;
    var all_rows: std.ArrayList(Row) = .empty;
    errdefer {
        for (all_rows.items) |r| r.deinit();
        all_rows.deinit(allocator);
    }
    for (0..reader.getNumRowGroups()) |rg| {
        const rows = try reader.readAllRows(rg);
        defer allocator.free(rows);
        errdefer for (rows) |r| r.deinit();
        try all_rows.appendSlice(allocator, rows);
    }
    return all_rows.toOwnedSlice(allocator);
}

/// What was written and every row of every row group.
const Read = struct {
    written: helpers.Written,
    rows: []Row,

    fn deinit(self: *Read) void {
        helpers.freeRows(self.rows);
        self.written.deinit();
    }
};

/// Closes `writer` and reads what it wrote. Expects `count` rows, and column 0 to number them.
fn closeAndReadAll(writer: *DynamicWriter, count: usize) !Read {
    var written = try helpers.closeAndOpen(writer);
    errdefer written.deinit();
    try std.testing.expectEqual(@as(i64, @intCast(count)), written.reader.getTotalNumRows());
    const rows = try readAllRowsAllGroups(&written.reader);
    errdefer helpers.freeRows(rows);
    try std.testing.expectEqual(count, rows.len);
    for (rows, 0..) |row, i| {
        const number = row.getColumn(0).?;
        try std.testing.expectEqual(@as(i64, @intCast(i)), number.asInt32() orelse number.asInt64().?);
    }
    return .{ .written = written, .rows = rows };
}

// =============================================================================
// Byte Array Multi-page Tests
// =============================================================================

test "multi-page: nullable byte array column" {
    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();

    try writer.addColumn("id", TypeInfo.int32, .{});
    try writer.addColumn("name", TypeInfo.string, .{});
    writer.setRowGroupSize(group_size);
    try writer.begin();

    var name: [16]u8 = undefined;
    for (0..row_count) |i| {
        try writer.setInt32(0, @intCast(i));
        if (i % 3 == 0) {
            try writer.setNull(1);
        } else {
            try writer.setBytes(1, try std.fmt.bufPrint(&name, "name_{d}", .{i}));
        }
        try writer.addRow();
    }

    var read = try closeAndReadAll(&writer, row_count);
    defer read.deinit();
    for (read.rows, 0..) |row, i| {
        if (i % 3 == 0) {
            try std.testing.expect(row.getColumn(1).?.isNull());
        } else {
            try std.testing.expectEqualStrings(try std.fmt.bufPrint(&name, "name_{d}", .{i}), row.getColumn(1).?.asBytes().?);
        }
    }
}

// =============================================================================
// List Multi-page Tests
// =============================================================================

test "multi-page: nullable list column" {
    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();

    try writer.addColumn("id", TypeInfo.int32, .{});
    const element_node = try writer.allocSchemaNode(.{ .int32 = .{} });
    const list_node = try writer.allocSchemaNode(.{ .list = element_node });
    const opt_node = try writer.allocSchemaNode(.{ .optional = list_node });
    try writer.addColumnNested("values", opt_node, .{});
    writer.setRowGroupSize(group_size);
    try writer.begin();

    for (0..row_count) |i| {
        try writer.setInt32(0, @intCast(i));
        if (i % 4 == 0) {
            try writer.setNull(1);
        } else {
            try writer.beginList(1);
            for (0..(i % 3) + 1) |j| {
                try writer.appendNestedValue(1, .{ .int32_val = @intCast(i * 10 + j) });
            }
            try writer.endList(1);
        }
        try writer.addRow();
    }

    var read = try closeAndReadAll(&writer, row_count);
    defer read.deinit();
    for (read.rows, 0..) |row, i| {
        const val = row.getColumn(1).?;
        if (i % 4 == 0) {
            try std.testing.expect(val.isNull());
        } else {
            const list = val.asList().?;
            try std.testing.expectEqual((i % 3) + 1, list.len);
            for (list, 0..) |v, j| {
                try std.testing.expectEqual(@as(i32, @intCast(i * 10 + j)), v.asInt32().?);
            }
        }
    }
}

// =============================================================================
// Compression + Multi-page Tests
// =============================================================================

test "multi-page: with zstd compression" {
    if (!build_options.supports_zstd) return;

    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();

    try writer.addColumn("id", TypeInfo.int64, .{});
    try writer.addColumn("value", TypeInfo.int64, .{});
    writer.setCompression(.zstd);
    writer.setRowGroupSize(group_size);
    try writer.begin();

    for (0..row_count) |i| {
        try writer.setInt64(0, @intCast(i));
        try writer.setInt64(1, @intCast(i * 2));
        try writer.addRow();
    }

    var read = try closeAndReadAll(&writer, row_count);
    defer read.deinit();
    for (read.rows, 0..) |row, i| {
        try std.testing.expectEqual(@as(i64, @intCast(i * 2)), row.getColumn(1).?.asInt64().?);
    }
}

// =============================================================================
// Edge Case Tests
// =============================================================================

test "multi-page: single value per page" {
    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();

    try writer.addColumn("id", TypeInfo.int64, .{});
    writer.setRowGroupSize(1);
    try writer.begin();

    for (0..3) |i| {
        try writer.setInt64(0, @intCast(i));
        try writer.addRow();
    }

    var read = try closeAndReadAll(&writer, 3);
    defer read.deinit();
}

test "multi-page: all nulls in nullable column" {
    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();

    try writer.addColumn("id", TypeInfo.int32, .{});
    try writer.addColumn("value", TypeInfo.int64, .{});
    writer.setRowGroupSize(group_size);
    try writer.begin();

    for (0..row_count) |i| {
        try writer.setInt32(0, @intCast(i));
        try writer.setNull(1);
        try writer.addRow();
    }

    var read = try closeAndReadAll(&writer, row_count);
    defer read.deinit();
    for (read.rows) |row| try std.testing.expect(row.getColumn(1).?.isNull());
}

/// Writes `row_count` rows of an id and a list of INT32: `len(i)` items `i`, `i + 1`, ... in
/// row `i`. Reads them back; an empty list may be read as null.
fn expectListRows(len: *const fn (usize) usize) !void {
    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();

    try writer.addColumn("id", TypeInfo.int32, .{});
    const element_node = try writer.allocSchemaNode(.{ .int32 = .{} });
    const list_node = try writer.allocSchemaNode(.{ .list = element_node });
    try writer.addColumnNested("values", list_node, .{});
    writer.setRowGroupSize(group_size);
    try writer.begin();

    for (0..row_count) |i| {
        try writer.setInt32(0, @intCast(i));
        try writer.beginList(1);
        for (0..len(i)) |j| try writer.appendNestedValue(1, .{ .int32_val = @intCast(i + j) });
        try writer.endList(1);
        try writer.addRow();
    }

    var read = try closeAndReadAll(&writer, row_count);
    defer read.deinit();
    for (read.rows, 0..) |row, i| {
        const col = row.getColumn(1).?;
        if (col.asList()) |list| {
            try std.testing.expectEqual(len(i), list.len);
            for (list, 0..) |v, j| try std.testing.expectEqual(@as(i32, @intCast(i + j)), v.asInt32().?);
        } else {
            try std.testing.expect(col.isNull());
            try std.testing.expectEqual(@as(usize, 0), len(i));
        }
    }
}

test "multi-page: empty lists" {
    // Row groups without any leaf value.
    try expectListRows(struct {
        fn len(_: usize) usize {
            return 0;
        }
    }.len);
}

test "multi-page: mixed empty and non-empty lists" {
    try expectListRows(struct {
        fn len(i: usize) usize {
            return if (i % 2 == 0) 0 else 3;
        }
    }.len);
}

// =============================================================================
// Nested List Multi-page Tests
// =============================================================================

test "multi-page: nested list (list of list)" {
    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();

    try writer.addColumn("id", TypeInfo.int32, .{});
    const inner_element = try writer.allocSchemaNode(.{ .int32 = .{} });
    const inner_list = try writer.allocSchemaNode(.{ .list = inner_element });
    const outer_list = try writer.allocSchemaNode(.{ .list = inner_list });
    try writer.addColumnNested("matrix", outer_list, .{});
    writer.setRowGroupSize(group_size);
    try writer.begin();

    for (0..row_count) |i| {
        try writer.setInt32(0, @intCast(i));
        try writer.beginList(1);
        for (0..(i % 3) + 1) |j| {
            try writer.beginList(1);
            for (0..((i + j) % 3) + 1) |k| {
                try writer.appendNestedValue(1, .{ .int32_val = @intCast(i * 100 + j * 10 + k) });
            }
            try writer.endList(1);
        }
        try writer.endList(1);
        try writer.addRow();
    }

    var read = try closeAndReadAll(&writer, row_count);
    defer read.deinit();
    for (read.rows, 0..) |row, i| {
        try std.testing.expectEqual((i % 3) + 1, row.getColumn(1).?.asList().?.len);
    }
}

// =============================================================================
// Multi-page Map Tests
// =============================================================================

test "multi-page: map column" {
    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();

    try writer.addColumn("id", TypeInfo.int32, .{});
    const key_node = try writer.allocSchemaNode(.{ .byte_array = .{ .logical = .string } });
    const val_node = try writer.allocSchemaNode(.{ .int32 = .{} });
    const map_node = try writer.allocSchemaNode(.{ .map = .{ .key = key_node, .value = val_node } });
    try writer.addColumnNested("data", map_node, .{});
    writer.setRowGroupSize(group_size);
    try writer.begin();

    var key: [16]u8 = undefined;
    for (0..row_count) |i| {
        try writer.setInt32(0, @intCast(i));
        try writer.beginMap(1);
        for (0..(i % 4) + 1) |j| {
            try writer.beginMapEntry(1);
            try writer.appendNestedBytes(1, try std.fmt.bufPrint(&key, "k{d}_{d}", .{ i, j }));
            try writer.appendNestedValue(1, .{ .int32_val = @intCast(i * 10 + j) });
            try writer.endMapEntry(1);
        }
        try writer.endMap(1);
        try writer.addRow();
    }

    var read = try closeAndReadAll(&writer, row_count);
    defer read.deinit();
    for (read.rows, 0..) |row, i| {
        const map = row.getColumn(1).?.asMap().?;
        try std.testing.expectEqual((i % 4) + 1, map.len);
        for (map, 0..) |entry, j| {
            try std.testing.expectEqualStrings(try std.fmt.bufPrint(&key, "k{d}_{d}", .{ i, j }), entry.key.asBytes().?);
            try std.testing.expectEqual(@as(i32, @intCast(i * 10 + j)), entry.value.asInt32().?);
        }
    }
}

// =============================================================================
// Multi-page Struct with List Tests
// =============================================================================

test "multi-page: struct with list field" {
    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();

    try writer.addColumn("id", TypeInfo.int32, .{});

    const label_node = try writer.allocSchemaNode(.{ .byte_array = .{ .logical = .string } });
    const tag_element = try writer.allocSchemaNode(.{ .int32 = .{} });
    const tags_list = try writer.allocSchemaNode(.{ .list = tag_element });
    const fields = try writer.allocSchemaFields(2);
    fields[0] = .{ .name = try writer.dupeSchemaName("label"), .node = label_node };
    fields[1] = .{ .name = try writer.dupeSchemaName("tags"), .node = tags_list };
    const struct_node = try writer.allocSchemaNode(.{ .struct_ = .{ .fields = fields } });
    try writer.addColumnNested("inner", struct_node, .{});
    writer.setRowGroupSize(group_size);
    try writer.begin();

    var label: [16]u8 = undefined;
    for (0..row_count) |i| {
        try writer.setInt32(0, @intCast(i));

        // Build the tags list value first (can't nest list inside struct builder)
        var tag_items: [3]parquet.Value = undefined;
        const tags = tag_items[0 .. (i % 3) + 1];
        for (tags, 0..) |*item, j| item.* = .{ .int32_val = @intCast(i * 100 + j) };

        try writer.beginStruct(1);
        try writer.setStructFieldBytes(1, 0, try std.fmt.bufPrint(&label, "label_{d}", .{i}));
        try writer.setStructField(1, 1, .{ .list_val = tags });
        try writer.endStruct(1);
        try writer.addRow();
    }

    var read = try closeAndReadAll(&writer, row_count);
    defer read.deinit();
    for (read.rows, 0..) |row, i| {
        const s = row.getColumn(1).?;
        try std.testing.expectEqualStrings(try std.fmt.bufPrint(&label, "label_{d}", .{i}), s.getField("label").?.asBytes().?);
        const tags = s.getField("tags").?.asList().?;
        try std.testing.expectEqual((i % 3) + 1, tags.len);
        for (tags, 0..) |tag, j| {
            try std.testing.expectEqual(@as(i32, @intCast(i * 100 + j)), tag.asInt32().?);
        }
    }
}
