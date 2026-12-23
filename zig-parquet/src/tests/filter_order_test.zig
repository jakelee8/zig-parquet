//! Filtered reads compare a page's bounds in the order of the column's type, and use no bounds
//! whose order the footer does not give.

const std = @import("std");
const io = std.testing.io;
const parquet = @import("../lib.zig");
const format = parquet.format;
const page_filter = @import("../core/page_filter.zig");
const thrift = @import("../core/thrift/mod.zig");

const ColumnFilter = parquet.ColumnFilter;
const Value = parquet.Value;
const testing = std.testing;

fn freeRows(rows: []parquet.Row) void {
    for (rows) |row| row.deinit();
    testing.allocator.free(rows);
}

fn filteredRowCount(reader: *parquet.DynamicReader, filter: ColumnFilter) !usize {
    const rows = try reader.readRowsFiltered(0, &.{filter});
    defer freeRows(rows);
    return rows.len;
}

test "a filter reads PyArrow's bounds in the order of the column's type" {
    // Two pages of four rows per column (test-files-arrow/generate.py).
    const file = try std.Io.Dir.cwd().openFile(io, "../test-files-arrow/multipage/filter_bounds.parquet", .{});
    defer file.close(io);
    var reader = try parquet.openFileDynamic(testing.allocator, file, io, .{});
    defer reader.deinit();

    const u32_bits = struct {
        fn of(value: u32) i32 {
            return @bitCast(value);
        }
    }.of;
    const Case = struct { filter: ColumnFilter, rows: usize };
    const cases = [_]Case{
        // uint32: the first page is [1, 5, 4294967294, 2].
        .{ .filter = page_filter.cmpI32(0, .eq, u32_bits(5)), .rows = 4 },
        .{ .filter = page_filter.cmpI32(0, .eq, u32_bits(4294967294)), .rows = 4 },
        .{ .filter = page_filter.cmpI32(0, .gt, u32_bits(100)), .rows = 4 },
        // decimal(25, 0): the first page is [-5, 3, 7, -9].
        .{ .filter = page_filter.cmpBytes(1, .eq, "\x03"), .rows = 4 },
        .{ .filter = page_filter.cmpBytes(1, .lt, "\xf8"), .rows = 4 },
        // double: the first page is [1, NaN, 1, 1], with 1 as both bounds.
        .{ .filter = page_filter.cmpF64(2, .ne, 1.0), .rows = 8 },
        // int64: an i32 predicate does not fit, and keeps every page.
        .{ .filter = page_filter.cmpI32(3, .eq, 6), .rows = 8 },
        .{ .filter = page_filter.cmpI64(3, .eq, 6), .rows = 4 },
    };
    for (cases) |case| try testing.expectEqual(case.rows, try filteredRowCount(&reader, case.filter));
}

/// `bytes` with `column_orders` in its footer replaced.
fn withOrders(bytes: []const u8, orders: format.FileMetaData.ColumnOrders) ![]u8 {
    var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{});
    defer reader.deinit();
    var metadata = reader.metadata;
    metadata.column_orders = orders;
    var tw = thrift.CompactWriter.init(testing.allocator);
    defer tw.deinit();
    try metadata.serialize(&tw);
    const footer = tw.getWritten();

    const old_len = std.mem.readInt(u32, bytes[bytes.len - 8 ..][0..4], .little);
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(testing.allocator);
    try out.appendSlice(testing.allocator, bytes[0 .. bytes.len - 8 - old_len]);
    try out.appendSlice(testing.allocator, footer);
    var len: [4]u8 = undefined;
    std.mem.writeInt(u32, &len, @intCast(footer.len), .little);
    try out.appendSlice(testing.allocator, &len);
    try out.appendSlice(testing.allocator, format.PARQUET_MAGIC);
    return out.toOwnedSlice(testing.allocator);
}

/// An INT32 column of the values 0 to 7 in pages of two, with a page index.
fn writeIndexed(columns: []const parquet.ColumnDef) ![]u8 {
    var writer = try parquet.writeToBuffer(testing.allocator, columns);
    defer writer.deinit();
    writer.max_page_size = 8;
    writer.write_page_index = true;
    try writer.writeColumn(i32, 0, &.{ 0, 1, 2, 3, 4, 5, 6, 7 });
    try writer.close();
    return writer.toOwnedSlice();
}

test "a file without a column order for the column keeps every page" {
    const bytes = try writeIndexed(&.{.{ .name = "v", .type_ = .int32 }});
    defer testing.allocator.free(bytes);
    const filter = page_filter.cmpI32(0, .eq, 3);
    {
        var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{});
        defer reader.deinit();
        try testing.expectEqual(2, try filteredRowCount(&reader, filter));
    }
    const cases = [_]format.FileMetaData.ColumnOrders{ .undeclared, .{ .listed = &.{.other} }, .{ .listed = &.{} } };
    for (cases) |orders| {
        const changed = try withOrders(bytes, orders);
        defer testing.allocator.free(changed);
        var reader = try parquet.openBufferDynamic(testing.allocator, changed, .{});
        defer reader.deinit();
        try testing.expectEqual(8, try filteredRowCount(&reader, filter));
    }
}

test "a column with a logical type the library does not know has no order, and reads as before" {
    var writer = try parquet.writeToBuffer(testing.allocator, &.{.{ .name = "s", .type_ = .byte_array, .logical_type = .string }});
    defer writer.deinit();
    writer.max_page_size = 8;
    writer.write_page_index = true;
    try writer.writeColumn([]const u8, 0, &.{ "a", "b", "c", "d", "e", "f", "g", "h" });
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer testing.allocator.free(bytes);

    // Field 10 of the schema element holds the union member 1, STRING. Member 11 is UNKNOWN,
    // which the library does not parse; the converted type UTF8 stays beside it.
    const string_type = "\x4c\x1c\x00\x00";
    try testing.expectEqual(1, std.mem.count(u8, bytes, string_type));
    bytes[std.mem.indexOf(u8, bytes, string_type).? + 1] = 0xbc;

    var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{});
    defer reader.deinit();
    const element = reader.metadata.schema[1];
    try testing.expect(element.unknown_annotation);
    try testing.expectEqual(null, element.logical_type);
    try testing.expectEqual(8, try filteredRowCount(&reader, page_filter.cmpBytes(0, .eq, "c")));

    var schema = try @import("../core/arrow_batch.zig").exportSchemaAsArrow(testing.allocator, reader.metadata);
    defer schema.doRelease();
    try testing.expectEqualStrings("u", std.mem.span(schema.children.?[0].format));
}
