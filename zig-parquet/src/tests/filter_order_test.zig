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

const Kind = enum { u32, u64, f16, decimal, string, f64 };
const kinds = std.enums.values(Kind);

/// A value of one of the columns, as it is compared.
const Key = union(enum) {
    integer: i128,
    number: f64,
    text: []const u8,

    fn matches(self: Key, op: page_filter.Op, probe: Key) bool {
        const order: std.math.Order = switch (self) {
            .integer => |a| std.math.order(a, probe.integer),
            .number => |a| blk: {
                // NaN differs from every value and is neither below nor above it.
                if (std.math.isNan(a)) return op == .ne;
                break :blk std.math.order(a, probe.number);
            },
            .text => |a| std.mem.order(u8, a, probe.text),
        };
        return switch (op) {
            .eq => order == .eq,
            .ne => order != .eq,
            .lt => order == .lt,
            .le => order != .gt,
            .gt => order == .gt,
            .ge => order != .lt,
        };
    }
};

const row_count = 12;
const nan = std.math.nan(f64);

/// Values on both sides of the sign bit, so that a signed or bytewise order gives wrong bounds.
fn keys(kind: Kind) [row_count]Key {
    const integers: [row_count]i128 = switch (kind) {
        .u32 => .{ 1, 5, 0xffff_fffe, 2, 0x7fff_ffff, 0x8000_0000, 10, 11, 4_000_000_000, 3, 12, 13 },
        .u64 => .{ 1, 5, 0xffff_ffff_ffff_fffe, 2, 0x7fff_ffff_ffff_ffff, 0x8000_0000_0000_0000, 10, 11, 1 << 62, 3, 12, 13 },
        .decimal => .{ -5, 3, 7, -9, 100, -100, 0, 1, -1, 1_000_000, -1_000_000, 42 },
        .f16, .f64 => {
            const numbers = [row_count]f64{ 1, nan, 1, 1, -1, -0.0, 0.0, 2, nan, -2, 5, -5 };
            var out: [row_count]Key = undefined;
            for (&out, numbers) |*key, n| key.* = .{ .number = n };
            return out;
        },
        .string => {
            const strings = [row_count][]const u8{ "a", "\x80", "z", "", "ab", "\xff", "b", "c", "d", "e", "f", "g" };
            var out: [row_count]Key = undefined;
            for (&out, strings) |*key, s| key.* = .{ .text = s };
            return out;
        },
    };
    var out: [row_count]Key = undefined;
    for (&out, integers) |*key, n| key.* = .{ .integer = n };
    return out;
}

fn low(comptime T: type, value: i128) T {
    const Unsigned = @Int(.unsigned, @bitSizeOf(T));
    return @bitCast(@as(Unsigned, @intCast(value)));
}

/// `key` as the writers and the filters take it.
fn valueOf(arena: std.mem.Allocator, kind: Kind, key: Key) !Value {
    return switch (kind) {
        .u32 => .{ .int32_val = low(i32, key.integer) },
        .u64 => .{ .int64_val = low(i64, key.integer) },
        .f64 => .{ .double_val = key.number },
        .string => .{ .bytes_val = key.text },
        .f16 => blk: {
            const bytes = try arena.alloc(u8, 2);
            std.mem.writeInt(u16, bytes[0..2], @bitCast(@as(f16, @floatCast(key.number))), .little);
            break :blk .{ .bytes_val = bytes };
        },
        .decimal => blk: {
            // DECIMAL(25, 0) takes 11 bytes.
            const bytes = try arena.alloc(u8, 11);
            std.mem.writeInt(i88, bytes[0..11], @intCast(key.integer), .big);
            break :blk .{ .bytes_val = bytes };
        },
    };
}

fn filterOf(kind: Kind, column: usize, op: page_filter.Op, probe: Value) ColumnFilter {
    return switch (kind) {
        .u32 => page_filter.cmpI32(column, op, probe.int32_val),
        .u64 => page_filter.cmpI64(column, op, probe.int64_val),
        .f64 => page_filter.cmpF64(column, op, probe.double_val),
        .f16, .decimal, .string => page_filter.cmpBytes(column, op, probe.bytes_val),
    };
}

const uint32_type: format.LogicalType = .{ .int = .{ .bit_width = 32, .is_signed = false } };
const uint64_type: format.LogicalType = .{ .int = .{ .bit_width = 64, .is_signed = false } };
const decimal_type: format.LogicalType = .{ .decimal = .{ .precision = 25, .scale = 0 } };

fn columnDef(kind: Kind) parquet.ColumnDef {
    const name = @tagName(kind);
    return switch (kind) {
        .u32 => .{ .name = name, .type_ = .int32, .logical_type = uint32_type },
        .u64 => .{ .name = name, .type_ = .int64, .logical_type = uint64_type },
        .f64 => .{ .name = name, .type_ = .double },
        .string => .{ .name = name, .type_ = .byte_array, .logical_type = .string },
        .f16 => .{ .name = name, .type_ = .fixed_len_byte_array, .type_length = 2, .logical_type = .float16 },
        .decimal => .{ .name = name, .type_ = .fixed_len_byte_array, .type_length = 11, .logical_type = decimal_type },
    };
}

fn leafNode(kind: Kind) parquet.SchemaNode {
    return switch (kind) {
        .u32 => .{ .int32 = .{ .logical = uint32_type } },
        .u64 => .{ .int64 = .{ .logical = uint64_type } },
        .f64 => .{ .double = .{} },
        .string => .{ .byte_array = .{ .logical = .string } },
        .f16 => .{ .fixed_len_byte_array = .{ .len = 2, .logical = .float16 } },
        .decimal => .{ .fixed_len_byte_array = .{ .len = 11, .logical = decimal_type } },
    };
}

const Layout = enum { flat, list };

/// A file of the column of `kind`, with its values in row order and a page index.
fn writeTyped(arena: std.mem.Allocator, kind: Kind, layout: Layout) ![]u8 {
    var values: [row_count]Value = undefined;
    for (&values, keys(kind)) |*value, key| value.* = try valueOf(arena, kind, key);

    const element = try arena.create(parquet.SchemaNode);
    element.* = leafNode(kind);
    const list = try arena.create(parquet.SchemaNode);
    list.* = .{ .list = element };
    const column = if (layout == .flat) columnDef(kind) else parquet.ColumnDef.fromNode("l", list);

    var writer = try parquet.writeToBuffer(testing.allocator, &.{column});
    defer writer.deinit();
    writer.max_page_size = 16;
    writer.write_page_index = true;
    if (layout == .list) {
        var rows: [row_count]Value = undefined;
        for (&rows, 0..) |*row, i| row.* = .{ .list_val = values[i..][0..1] };
        try writer.writeNestedColumn(0, &rows);
    } else switch (kind) {
        inline .u32, .u64, .f64, .string => |k| {
            const T = switch (k) {
                .u32 => i32,
                .u64 => i64,
                .f64 => f64,
                else => []const u8,
            };
            var typed: [row_count]T = undefined;
            for (&typed, values) |*out, value| out.* = switch (k) {
                .u32 => value.int32_val,
                .u64 => value.int64_val,
                .f64 => value.double_val,
                else => value.bytes_val,
            };
            try writer.writeColumn(T, 0, &typed);
        },
        .f16, .decimal => {
            var typed: [row_count][]const u8 = undefined;
            for (&typed, values) |*out, value| out.* = value.bytes_val;
            try writer.writeColumnFixedByteArray(0, &typed);
        },
    }
    try writer.close();
    return writer.toOwnedSlice();
}

fn writeDynamic(arena: std.mem.Allocator, kind: Kind, layout: Layout) ![]u8 {
    var writer = try parquet.createBufferDynamic(testing.allocator);
    defer writer.deinit();
    writer.write_page_index = true;
    writer.setMaxPageSize(16);
    if (layout == .flat) {
        const column = columnDef(kind);
        const physical: parquet.TypeInfo = switch (kind) {
            .u32 => .uint32,
            .u64 => .uint64,
            .f64 => .double_,
            .string => .string,
            .f16 => .float16,
            .decimal => .forDecimal(25, 0),
        };
        try writer.addColumn(column.name, physical, .{});
    } else {
        const element = try writer.allocSchemaNode(leafNode(kind));
        try writer.addColumnNested("l", try writer.allocSchemaNode(.{ .list = element }), .{});
    }
    try writer.begin();
    for (keys(kind)) |key| {
        const value = try valueOf(arena, kind, key);
        if (layout == .flat) {
            try writer.setValue(0, value);
        } else {
            try writer.beginList(0);
            try writer.appendNestedValue(0, value);
            try writer.endList(0);
        }
        try writer.addRow();
    }
    try writer.close();
    return writer.toOwnedSlice();
}

/// The value of the file's only column in `row`.
fn cell(row: parquet.Row, layout: Layout) Value {
    const value = row.getColumn(0).?;
    return if (layout == .flat) value else value.list_val[0];
}

fn sameValue(a: Value, b: Value) bool {
    return switch (a) {
        .bytes_val, .fixed_bytes_val => std.mem.eql(u8, a.asBytes().?, b.asBytes().?),
        .double_val => |x| @as(u64, @bitCast(x)) == @as(u64, @bitCast(b.double_val)),
        else => std.meta.eql(a, b),
    };
}

test "each filter operator keeps every matching row of both writers' files" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for (kinds) |kind| for (std.enums.values(Layout)) |layout| for ([_]bool{ false, true }) |dynamic| {
        errdefer std.debug.print("{s} {s} dynamic={}\n", .{ @tagName(kind), @tagName(layout), dynamic });
        const bytes = if (dynamic) try writeDynamic(a, kind, layout) else try writeTyped(a, kind, layout);
        defer testing.allocator.free(bytes);
        var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{});
        defer reader.deinit();

        const column = keys(kind);
        var fewest: usize = row_count;
        for (column) |probe| {
            if (probe == .number and std.math.isNan(probe.number)) continue;
            const wanted = try valueOf(a, kind, probe);
            for (std.enums.values(page_filter.Op)) |op| {
                const rows = try reader.readRowsFiltered(0, &.{filterOf(kind, 0, op, wanted)});
                defer freeRows(rows);
                fewest = @min(fewest, rows.len);
                // Every matching value is among the kept rows as often as in the file.
                for (column) |key| {
                    if (!key.matches(op, probe)) continue;
                    const value = try valueOf(a, kind, key);
                    var in_file: usize = 0;
                    for (column) |other| in_file += @intFromBool(sameValue(value, try valueOf(a, kind, other)));
                    var kept: usize = 0;
                    for (rows) |row| kept += @intFromBool(sameValue(value, cell(row, layout)));
                    try testing.expectEqual(in_file, kept);
                }
            }
        }
        // The bounds are there, and pages are skipped by them.
        try testing.expect(fewest < row_count);
    };
}

test "a file without column_orders keeps every page of columns with bounds" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]Kind{ .u32, .f16 }) |kind| {
        const bytes = try writeTyped(a, kind, .flat);
        defer testing.allocator.free(bytes);
        const changed = try withOrders(bytes, .undeclared);
        defer testing.allocator.free(changed);
        var reader = try parquet.openBufferDynamic(testing.allocator, changed, .{});
        defer reader.deinit();
        const probe = try valueOf(a, kind, keys(kind)[0]);
        try testing.expectEqual(row_count, try filteredRowCount(&reader, filterOf(kind, 0, .eq, probe)));
    }

    // A BYTE_ARRAY decimal: 256, 2 and 768.
    const element: parquet.SchemaNode = .{ .byte_array = .{ .logical = decimal_type } };
    var writer = try parquet.writeToBuffer(testing.allocator, &.{parquet.ColumnDef.fromNode("d", &element)});
    defer writer.deinit();
    writer.max_page_size = 1;
    writer.write_page_index = true;
    try writer.writeNestedColumn(0, &.{ .{ .bytes_val = "\x01\x00" }, .{ .bytes_val = "\x02" }, .{ .bytes_val = "\x03\x00" } });
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer testing.allocator.free(bytes);
    const changed = try withOrders(bytes, .undeclared);
    defer testing.allocator.free(changed);
    for ([_]struct { []const u8, usize }{ .{ bytes, 1 }, .{ changed, 3 } }) |case| {
        var reader = try parquet.openBufferDynamic(testing.allocator, case[0], .{});
        defer reader.deinit();
        try testing.expectEqual(case[1], try filteredRowCount(&reader, page_filter.cmpBytes(0, .eq, "\x02")));
    }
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
