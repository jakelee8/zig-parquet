//! Comprehensive round-trip tests for all compression codecs
//!
//! Tests write → read → compare for all supported compression formats.

const std = @import("std");
const io = std.testing.io;
const parquet = @import("../lib.zig");
const build_options = @import("build_options");
const helpers = @import("write_helpers.zig");
const Value = parquet.Value;
const DynRow = parquet.Row;
const TypeInfo = parquet.TypeInfo;
const SchemaNode = parquet.SchemaNode;

const ALL_CODECS = blk: {
    var codecs: []const parquet.format.CompressionCodec = &.{};
    for (std.enums.values(parquet.format.CompressionCodec)) |codec| {
        if (parquet.internals.compress.isSupported(codec)) codecs = codecs ++ .{codec};
    }
    break :blk codecs;
};

const uuid_low = [16]u8{ 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10 };
const uuid_high = [16]u8{ 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1A, 0x1B, 0x1C, 0x1D, 0x1E, 0x1F, 0x20 };
const uuid_descending = [16]u8{ 0xFF, 0xFE, 0xFD, 0xFC, 0xFB, 0xFA, 0xF9, 0xF8, 0xF7, 0xF6, 0xF5, 0xF4, 0xF3, 0xF2, 0xF1, 0xF0 };

fn f16Bytes(value: f16) [2]u8 {
    return @bitCast(value);
}

/// A column `val` written by `writeToFile`, open for reading.
const StatisticsFile = struct {
    tmp: helpers.TmpFile,
    reader: parquet.DynamicReader,

    fn deinit(self: *StatisticsFile) void {
        self.reader.deinit();
        self.tmp.deinit();
    }
};

fn writeStatistics(column: parquet.ColumnDef, values: anytype) !StatisticsFile {
    var tmp = try helpers.TmpFile.create();
    errdefer tmp.deinit();
    try tmp.writeColumns(&.{column}, .{values});
    return .{ .tmp = tmp, .reader = try tmp.openReader() };
}

/// Adds a row whose column 0 is a list of `items`.
fn addInt32List(writer: *parquet.DynamicWriter, items: []const i32) !void {
    try writer.beginList(0);
    for (items) |item| try writer.appendNestedValue(0, .{ .int32_val = item });
    try writer.endList(0);
    try writer.addRow();
}

test "round-trip all codecs with mixed types" {
    const data = .{
        &[_]i32{ 1, 2, 3, 4, 5 },
        &[_]i64{ -100, 0, std.math.maxInt(i64), 300, 500 },
        &[_]f64{ 1.1, 2.2, 3.3, 4.4, 5.5 },
        &[_][]const u8{ "hello", "world", "test", "data", "parquet" },
    };

    for (ALL_CODECS) |codec| {
        errdefer std.debug.print("codec {t}\n", .{codec});
        var str_col = parquet.ColumnDef.string("name", false);
        str_col.codec = codec;

        var tmp = try helpers.TmpFile.create();
        defer tmp.deinit();
        try tmp.writeColumns(&.{
            .{ .name = "int32_col", .type_ = .int32, .optional = false, .codec = codec },
            .{ .name = "int64_col", .type_ = .int64, .optional = false, .codec = codec },
            .{ .name = "double_col", .type_ = .double, .optional = false, .codec = codec },
            str_col,
        }, data);

        var reader = try tmp.openReader();
        defer reader.deinit();
        try std.testing.expectEqual(@as(i64, 5), reader.metadata.num_rows);
        for (reader.metadata.row_groups[0].columns) |chunk| {
            try std.testing.expectEqual(codec, chunk.meta_data.?.codec);
        }
        try helpers.expectColumns(&reader, data);
    }
}

test "round-trip all physical types" {
    const data = .{
        &[_]bool{ true, false, true, true, false },
        &[_]i32{ 1, -2, 3, -4, 5 },
        &[_]i64{ 100, -200, 300, -400, 500 },
        &[_]f32{ 1.5, 2.5, 3.5, 4.5, 5.5 },
        &[_]f64{ 1.111, 2.222, 3.333, 4.444, 5.555 },
        &[_][]const u8{ "hello", "world", "test", "data", "end" },
        // Fixed-length byte arrays (4 bytes each)
        &[_][]const u8{ "AAAA", "BBBB", "CCCC", "DDDD", "EEEE" },
    };

    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();
    try tmp.writeColumns(&.{
        .{ .name = "bool_col", .type_ = .boolean, .optional = false },
        .{ .name = "int32_col", .type_ = .int32, .optional = false },
        .{ .name = "int64_col", .type_ = .int64, .optional = false },
        .{ .name = "float_col", .type_ = .float, .optional = false },
        .{ .name = "double_col", .type_ = .double, .optional = false },
        .{ .name = "byte_array_col", .type_ = .byte_array, .optional = false },
        .{ .name = "fixed_col", .type_ = .fixed_len_byte_array, .optional = false, .type_length = 4 },
    }, data);

    var reader = try tmp.openReader();
    defer reader.deinit();
    try std.testing.expectEqual(@as(i64, 5), reader.metadata.num_rows);
    try helpers.expectColumns(&reader, data);
}

test "round-trip validates compression actually works" {
    if (!build_options.supports_zstd) return;

    // A column of compressible data
    const values: [100]i64 = @splat(42);

    var plain = try helpers.TmpFile.create();
    defer plain.deinit();
    try plain.writeColumns(&.{.{ .name = "value", .type_ = .int64, .optional = false, .codec = .uncompressed }}, .{&values});

    var compressed = try helpers.TmpFile.create();
    defer compressed.deinit();
    try compressed.writeColumns(&.{.{ .name = "value", .type_ = .int64, .optional = false, .codec = .zstd }}, .{&values});

    try std.testing.expect((try compressed.file.stat(io)).size < (try plain.file.stat(io)).size);

    var reader = try compressed.openReader();
    defer reader.deinit();
    try std.testing.expectEqual(@as(i64, 100), reader.metadata.num_rows);
    try helpers.expectColumns(&reader, .{&values});
}

// =============================================================================
// Statistics round-trip tests (low-level Writer/Reader)
// =============================================================================

test "round-trip statistics i64 with nulls" {
    var written = try writeStatistics(
        .{ .name = "val", .type_ = .int64, .optional = true },
        &[_]?i64{ std.math.maxInt(i64), null, std.math.minInt(i64), 0, null },
    );
    defer written.deinit();
    const s = written.reader.getColumnStatistics(0, 0).?;
    try std.testing.expectEqual(std.math.minInt(i64), s.minAsI64().?);
    try std.testing.expectEqual(std.math.maxInt(i64), s.maxAsI64().?);
    try std.testing.expectEqual(@as(i64, 2), s.null_count.?);
}

test "round-trip statistics byte array" {
    var written = try writeStatistics(parquet.ColumnDef.string("val", false), &[_][]const u8{ "cherry", "apple", "banana" });
    defer written.deinit();
    const s = written.reader.getColumnStatistics(0, 0).?;
    try std.testing.expectEqualStrings("apple", s.getMinBytes().?);
    try std.testing.expectEqualStrings("cherry", s.getMaxBytes().?);
}

test "round-trip statistics double" {
    var written = try writeStatistics(.{ .name = "val", .type_ = .double, .optional = false }, &[_]f64{ 3.14, -2.71, 0.0, 1.618 });
    defer written.deinit();
    const s = written.reader.getColumnStatistics(0, 0).?;
    try std.testing.expectApproxEqAbs(@as(f64, -2.71), s.minAsF64().?, 0.001);
    try std.testing.expectApproxEqAbs(@as(f64, 3.14), s.maxAsF64().?, 0.001);
}

test "round-trip statistics boolean" {
    var written = try writeStatistics(.{ .name = "val", .type_ = .boolean, .optional = false }, &[_]bool{ true, false, true, true, false });
    defer written.deinit();
    const s = written.reader.getColumnStatistics(0, 0).?;
    try std.testing.expectEqual(@as(u8, 0), s.getMinBytes().?[0]);
    try std.testing.expectEqual(@as(u8, 1), s.getMaxBytes().?[0]);
}

test "round-trip statistics float" {
    var written = try writeStatistics(.{ .name = "val", .type_ = .float, .optional = false }, &[_]f32{ 1.5, -2.5, 3.14, 0.0 });
    defer written.deinit();
    const s = written.reader.getColumnStatistics(0, 0).?;
    try std.testing.expectApproxEqAbs(@as(f32, -2.5), s.minAsF32().?, 0.001);
    try std.testing.expectApproxEqAbs(@as(f32, 3.14), s.maxAsF32().?, 0.01);
}

test "round-trip statistics fixed byte array" {
    const val0 = [_]u8{ 0x10, 0x20, 0x30, 0x40 };
    const val1 = [_]u8{ 0x01, 0x02, 0x03, 0x04 };
    const val2 = [_]u8{ 0xFF, 0xFF, 0xFF, 0xFF };
    var written = try writeStatistics(
        .{ .name = "val", .type_ = .fixed_len_byte_array, .optional = false, .type_length = 4 },
        &[_][]const u8{ &val0, &val1, &val2 },
    );
    defer written.deinit();
    const s = written.reader.getColumnStatistics(0, 0).?;
    try std.testing.expectEqualSlices(u8, &val1, s.getMinBytes().?);
    try std.testing.expectEqualSlices(u8, &val2, s.getMaxBytes().?);
}

test "round-trip statistics edge values i32" {
    var written = try writeStatistics(
        .{ .name = "val", .type_ = .int32, .optional = false },
        &[_]i32{ std.math.maxInt(i32), std.math.minInt(i32), 0 },
    );
    defer written.deinit();
    const s = written.reader.getColumnStatistics(0, 0).?;
    try std.testing.expectEqual(std.math.minInt(i32), s.minAsI32().?);
    try std.testing.expectEqual(std.math.maxInt(i32), s.maxAsI32().?);
    try std.testing.expectEqual(@as(i64, 0), s.null_count.?);
}

test "round-trip statistics all nulls" {
    var written = try writeStatistics(.{ .name = "val", .type_ = .int64, .optional = true }, &[_]?i64{ null, null, null, null, null });
    defer written.deinit();
    const s = written.reader.getColumnStatistics(0, 0).?;
    try std.testing.expectEqual(@as(i64, 5), s.null_count.?);
}

// =============================================================================
// DynamicWriter/DynamicReader round-trip tests
// =============================================================================

test "round-trip optional columns of every physical type (DynamicWriter)" {
    const data = .{
        &[_]?bool{ true, true, true, null, false, false, false, false, true, null },
        &[_]?i32{ 0, 1, null, -1, 256, -256, 65536, std.math.maxInt(i32), std.math.minInt(i32), null },
        &[_]?i64{ 0, null, 1, -1, 0x0102030405060708, std.math.maxInt(i64), std.math.minInt(i64), null, 1, 1 },
        &[_]?f32{ 20.5, null, 21.0, 21.5, null, 0.0, -1.5, 1.41421, 3.5, null },
        &[_]?f64{ 1.5, 2.7, null, 3.14159, null, 2.71828, 1.41421, null, 0.0, -1.5 },
        &[_]?[]const u8{ "a", null, "", "bbb", "a", null, "a", "cc", "a", "a" },
    };

    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();
    try writer.addColumn("bool", TypeInfo.bool_, .{});
    try writer.addColumn("int32", TypeInfo.int32, .{});
    try writer.addColumn("int64", TypeInfo.int64, .{});
    try writer.addColumn("float", TypeInfo.float_, .{});
    try writer.addColumn("double", TypeInfo.double_, .{});
    try writer.addColumn("string", TypeInfo.string, .{});
    try writer.begin();
    try helpers.addRows(&writer, data);

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();
    try helpers.expectColumns(&written.reader, data);
}

test "round-trip optional logical type columns (DynamicWriter)" {
    const D38 = parquet.Decimal(38, 10);
    const data = .{
        &[_]?i32{ -1, null, 127, -128 }, // int8
        &[_]?i32{ -1000, null, 32767, null }, // int16
        &[_]?i32{ 255, null, 0, 1 }, // uint8
        &[_]?i32{ 65535, null, 0, null }, // uint16
        &[_]?i32{ 100000, null, 0, 42 }, // uint32
        &[_]?i64{ 999999999, null, 0, null }, // uint64
        &[_]?i32{ 18000, null, 19500, 0 }, // date
        &[_]?i64{ 1700000000_000000, null, 0, null }, // timestamp micros
        &[_]?i64{ 1700000000_000, null, 0, -86400_000 }, // timestamp millis
        &[_]?i64{ 1700000000_000000000, null, 0, null }, // timestamp nanos
        &[_]?i64{ 37800_000000, null, 86399_999999, null }, // time micros
        &[_]?i32{ 37800_000, null, 86399_999, 0 }, // time millis
        &[_]?i64{ 37800_000000000, null, 86399_999999999, null }, // time nanos
        &[_]?i32{ 12345, null, -99999, 0 }, // decimal(9,2)
        &[_]?i64{ 123456789012345678, -1, null, 0 }, // decimal(18,4)
        &[_]?*const [16]u8{ &D38.fromUnscaled(1).bytes, &D38.fromUnscaled(-1).bytes, null, &D38.fromUnscaled(0).bytes },
        &[_]?*const [16]u8{ &uuid_low, null, &uuid_descending, null }, // uuid
        &[_]?*const [2]u8{ &f16Bytes(1.5), null, &f16Bytes(-2.25), &f16Bytes(65504.0) }, // float16
    };
    const types = [_]TypeInfo{
        TypeInfo.int8,
        TypeInfo.int16,
        TypeInfo.uint8,
        TypeInfo.uint16,
        TypeInfo.uint32,
        TypeInfo.uint64,
        TypeInfo.date,
        TypeInfo.timestamp_micros,
        TypeInfo.timestamp_millis,
        TypeInfo.timestamp_nanos,
        TypeInfo.time_micros,
        TypeInfo.time_millis,
        TypeInfo.time_nanos,
        TypeInfo.forDecimal(9, 2),
        TypeInfo.forDecimal(18, 4),
        TypeInfo.forDecimal(38, 10),
        TypeInfo.uuid,
        TypeInfo.float16,
    };

    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();
    var names: [types.len][3]u8 = undefined;
    for (types, &names, 0..) |type_info, *name, i| {
        // A buffer of three bytes holds every name.
        try writer.addColumn(std.fmt.bufPrint(name, "c{d}", .{i}) catch unreachable, type_info, .{});
    }
    try writer.begin();
    try helpers.addRows(&writer, data);

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();
    try helpers.expectColumns(&written.reader, data);
}

test "round-trip FLBA with byte_stream_split encoding (low-level Writer)" {
    const values = [_][]const u8{ &.{ 0xAA, 0xBB, 0xCC, 0xDD }, &.{ 0x11, 0x22, 0x33, 0x44 }, &.{ 0xFF, 0x00, 0xFF, 0x00 } };

    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();
    try tmp.writeColumns(&.{.{
        .name = "fixed_col",
        .type_ = .fixed_len_byte_array,
        .optional = false,
        .type_length = 4,
        .value_encoding = .byte_stream_split,
    }}, .{&values});

    var reader = try tmp.openReader();
    defer reader.deinit();
    try std.testing.expectEqual(@as(i64, 3), reader.metadata.num_rows);
    const encodings = reader.metadata.row_groups[0].columns[0].meta_data.?.encodings;
    try std.testing.expect(std.mem.indexOfScalar(parquet.format.Encoding, encodings, .byte_stream_split) != null);
    try helpers.expectColumns(&reader, .{&values});
}

test "round-trip list of UUIDs (DynamicWriter)" {
    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();

    const list_node = try writer.allocSchemaNode(.{ .list = try writer.allocSchemaNode(.{ .fixed_len_byte_array = .{ .len = 16, .logical = .uuid } }) });
    try writer.addColumnNested("ids", list_node, .{});
    try writer.begin();

    // Rows: [low, high], [descending], []
    for ([_][]const *const [16]u8{ &.{ &uuid_low, &uuid_high }, &.{&uuid_descending}, &.{} }) |ids| {
        try writer.beginList(0);
        for (ids) |id| try writer.appendNestedFixedBytes(0, id);
        try writer.endList(0);
        try writer.addRow();
    }

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();
    const rows = try written.reader.readAllRows(0);
    defer helpers.freeRows(rows);

    try std.testing.expectEqual(@as(usize, 3), rows.len);
    try helpers.expectValue(Value{ .list_val = &.{ .{ .bytes_val = &uuid_low }, .{ .bytes_val = &uuid_high } } }, rows[0].getColumn(0).?);
    try helpers.expectValue(Value{ .list_val = &.{.{ .bytes_val = &uuid_descending }} }, rows[1].getColumn(0).?);
    try helpers.expectNullOr(Value{ .list_val = &.{} }, rows[2].getColumn(0).?);
}

test "round-trip list of structs with UUID field (DynamicWriter)" {
    const uuid2 = [_]u8{ 0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0x00 };
    const entry1: Value = .{ .struct_val = &.{
        .{ .name = "tag", .value = .{ .int32_val = 1 } },
        .{ .name = "id", .value = .{ .fixed_bytes_val = &uuid_low } },
    } };
    const entry2: Value = .{ .struct_val = &.{
        .{ .name = "tag", .value = .{ .int32_val = 2 } },
        .{ .name = "id", .value = .{ .fixed_bytes_val = &uuid2 } },
    } };
    const entry42: Value = .{ .struct_val = &.{
        .{ .name = "tag", .value = .{ .int32_val = 42 } },
        .{ .name = "id", .value = .{ .fixed_bytes_val = &uuid_low } },
    } };
    const lists = [_]Value{ .{ .list_val = &.{ entry1, entry2 } }, .{ .list_val = &.{entry42} } };

    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();

    const fields = try writer.allocSchemaFields(2);
    fields[0] = .{ .name = "tag", .node = try writer.allocSchemaNode(.{ .int32 = .{} }) };
    fields[1] = .{ .name = "id", .node = try writer.allocSchemaNode(.{ .fixed_len_byte_array = .{ .len = 16, .logical = .uuid } }) };
    const struct_node = try writer.allocSchemaNode(.{ .struct_ = .{ .fields = fields } });
    const list_node = try writer.allocSchemaNode(.{ .list = struct_node });
    try writer.addColumnNested("entries", list_node, .{});
    try writer.begin();

    for (lists) |list| {
        try writer.beginList(0);
        for (list.list_val) |element| try writer.appendNestedValue(0, element);
        try writer.endList(0);
        try writer.addRow();
    }

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();
    const rows = try written.reader.readAllRows(0);
    defer helpers.freeRows(rows);
    try helpers.expectColumn(rows, 0, &lists);
}

test "round-trip map<string, i32> (DynamicWriter)" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    const key_node = try writer.allocSchemaNode(.{ .byte_array = .{ .logical = .string } });
    const val_node = try writer.allocSchemaNode(.{ .optional = try writer.allocSchemaNode(.{ .int32 = .{} }) });
    const map_inner = try writer.allocSchemaNode(.{ .map = .{ .key = key_node, .value = val_node } });
    const map_node = try writer.allocSchemaNode(.{ .optional = map_inner });
    try writer.addColumnNested("attrs", map_node, .{});
    try writer.begin();

    // Row 0: {a:1, b:2}
    try writer.beginMap(0);
    try writer.beginMapEntry(0);
    try writer.appendNestedBytes(0, "a");
    try writer.appendNestedValue(0, .{ .int32_val = 1 });
    try writer.endMapEntry(0);
    try writer.beginMapEntry(0);
    try writer.appendNestedBytes(0, "b");
    try writer.appendNestedValue(0, .{ .int32_val = 2 });
    try writer.endMapEntry(0);
    try writer.endMap(0);
    try writer.addRow();

    // Row 1: {c:3}
    try writer.beginMap(0);
    try writer.beginMapEntry(0);
    try writer.appendNestedBytes(0, "c");
    try writer.appendNestedValue(0, .{ .int32_val = 3 });
    try writer.endMapEntry(0);
    try writer.endMap(0);
    try writer.addRow();

    // Row 2: {} (empty map)
    try writer.beginMap(0);
    try writer.endMap(0);
    try writer.addRow();

    // Row 3: null
    try writer.setNull(0);
    try writer.addRow();

    // Row 4: {d:4, e:null, f:6}
    try writer.beginMap(0);
    try writer.beginMapEntry(0);
    try writer.appendNestedBytes(0, "d");
    try writer.appendNestedValue(0, .{ .int32_val = 4 });
    try writer.endMapEntry(0);
    try writer.beginMapEntry(0);
    try writer.appendNestedBytes(0, "e");
    try writer.appendNestedValue(0, .{ .null_val = {} });
    try writer.endMapEntry(0);
    try writer.beginMapEntry(0);
    try writer.appendNestedBytes(0, "f");
    try writer.appendNestedValue(0, .{ .int32_val = 6 });
    try writer.endMapEntry(0);
    try writer.endMap(0);
    try writer.addRow();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    const rows = try written.reader.readAllRows(0);
    defer helpers.freeRows(rows);

    try std.testing.expectEqual(@as(usize, 5), rows.len);

    // Row 0: {a:1, b:2}
    const map0 = rows[0].getColumn(0).?.asMap().?;
    try std.testing.expectEqual(@as(usize, 2), map0.len);
    try std.testing.expectEqualStrings("a", map0[0].key.asBytes().?);
    try std.testing.expectEqual(@as(?i32, 1), map0[0].value.asInt32());
    try std.testing.expectEqualStrings("b", map0[1].key.asBytes().?);
    try std.testing.expectEqual(@as(?i32, 2), map0[1].value.asInt32());

    // Row 1: {c:3}
    const map1 = rows[1].getColumn(0).?.asMap().?;
    try std.testing.expectEqual(@as(usize, 1), map1.len);
    try std.testing.expectEqualStrings("c", map1[0].key.asBytes().?);
    try std.testing.expectEqual(@as(?i32, 3), map1[0].value.asInt32());

    // Row 2: {}
    const map2 = rows[2].getColumn(0).?.asMap().?;
    try std.testing.expectEqual(@as(usize, 0), map2.len);

    // Row 3: null
    try std.testing.expect(rows[3].getColumn(0).?.isNull());

    // Row 4: {d:4, e:null, f:6}
    const map4 = rows[4].getColumn(0).?.asMap().?;
    try std.testing.expectEqual(@as(usize, 3), map4.len);
    try std.testing.expectEqualStrings("d", map4[0].key.asBytes().?);
    try std.testing.expectEqual(@as(?i32, 4), map4[0].value.asInt32());
    try std.testing.expectEqualStrings("e", map4[1].key.asBytes().?);
    try std.testing.expect(map4[1].value.isNull());
    try std.testing.expectEqualStrings("f", map4[2].key.asBytes().?);
    try std.testing.expectEqual(@as(?i32, 6), map4[2].value.asInt32());
}

test "round-trip map<i32, i64> (DynamicWriter)" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    const key_node = try writer.allocSchemaNode(.{ .int32 = .{} });
    const val_node = try writer.allocSchemaNode(.{ .optional = try writer.allocSchemaNode(.{ .int64 = .{} }) });
    const map_inner = try writer.allocSchemaNode(.{ .map = .{ .key = key_node, .value = val_node } });
    const map_node = try writer.allocSchemaNode(.{ .optional = map_inner });
    try writer.addColumnNested("lookup", map_node, .{});
    try writer.begin();

    // Row 0: {100:1000000, 200:null, 300:-999}
    try writer.beginMap(0);
    try writer.beginMapEntry(0);
    try writer.appendNestedValue(0, .{ .int32_val = 100 });
    try writer.appendNestedValue(0, .{ .int64_val = 1_000_000 });
    try writer.endMapEntry(0);
    try writer.beginMapEntry(0);
    try writer.appendNestedValue(0, .{ .int32_val = 200 });
    try writer.appendNestedValue(0, .{ .null_val = {} });
    try writer.endMapEntry(0);
    try writer.beginMapEntry(0);
    try writer.appendNestedValue(0, .{ .int32_val = 300 });
    try writer.appendNestedValue(0, .{ .int64_val = -999 });
    try writer.endMapEntry(0);
    try writer.endMap(0);
    try writer.addRow();

    // Row 1: {} (empty)
    try writer.beginMap(0);
    try writer.endMap(0);
    try writer.addRow();

    // Row 2: null
    try writer.setNull(0);
    try writer.addRow();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    const rows = try written.reader.readAllRows(0);
    defer helpers.freeRows(rows);

    try std.testing.expectEqual(@as(usize, 3), rows.len);

    const map0 = rows[0].getColumn(0).?.asMap().?;
    try std.testing.expectEqual(@as(usize, 3), map0.len);
    try std.testing.expectEqual(@as(?i32, 100), map0[0].key.asInt32());
    try std.testing.expectEqual(@as(?i64, 1_000_000), map0[0].value.asInt64());
    try std.testing.expectEqual(@as(?i32, 200), map0[1].key.asInt32());
    try std.testing.expect(map0[1].value.isNull());
    try std.testing.expectEqual(@as(?i32, 300), map0[2].key.asInt32());
    try std.testing.expectEqual(@as(?i64, -999), map0[2].value.asInt64());

    const map1 = rows[1].getColumn(0).?.asMap().?;
    try std.testing.expectEqual(@as(usize, 0), map1.len);

    try std.testing.expect(rows[2].getColumn(0).?.isNull());
}

test "round-trip struct with bool and f32 fields (DynamicWriter)" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    try writer.addColumn("id", TypeInfo.int32, .{});
    const fields = try writer.allocSchemaFields(3);
    fields[0] = .{ .name = "flag", .node = try writer.allocSchemaNode(.{ .boolean = .{} }) };
    fields[1] = .{ .name = "score", .node = try writer.allocSchemaNode(.{ .float = .{} }) };
    fields[2] = .{ .name = "tag", .node = try writer.allocSchemaNode(.{ .int32 = .{} }) };
    const struct_node = try writer.allocSchemaNode(.{ .struct_ = .{ .fields = fields } });
    try writer.addColumnNested("data", struct_node, .{});
    try writer.begin();

    try writer.setInt32(0, 1);
    try writer.beginStruct(1);
    try writer.setStructField(1, 0, .{ .bool_val = true });
    try writer.setStructField(1, 1, .{ .float_val = 3.14 });
    try writer.setStructField(1, 2, .{ .int32_val = 10 });
    try writer.endStruct(1);
    try writer.addRow();

    try writer.setInt32(0, 2);
    try writer.beginStruct(1);
    try writer.setStructField(1, 0, .{ .bool_val = false });
    try writer.setStructField(1, 1, .{ .float_val = -0.5 });
    try writer.setStructField(1, 2, .{ .int32_val = 20 });
    try writer.endStruct(1);
    try writer.addRow();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    const rows = try written.reader.readAllRows(0);
    defer helpers.freeRows(rows);

    try std.testing.expectEqual(@as(usize, 2), rows.len);

    try std.testing.expectEqual(@as(?i32, 1), rows[0].getColumn(0).?.asInt32());
    const s0 = rows[0].getColumn(1).?.asStruct().?;
    try std.testing.expectEqual(@as(?bool, true), s0[0].value.asBool());
    try std.testing.expectApproxEqAbs(@as(f32, 3.14), s0[1].value.asFloat().?, 0.01);
    try std.testing.expectEqual(@as(?i32, 10), s0[2].value.asInt32());

    try std.testing.expectEqual(@as(?i32, 2), rows[1].getColumn(0).?.asInt32());
    const s1 = rows[1].getColumn(1).?.asStruct().?;
    try std.testing.expectEqual(@as(?bool, false), s1[0].value.asBool());
    try std.testing.expectApproxEqAbs(@as(f32, -0.5), s1[1].value.asFloat().?, 0.01);
    try std.testing.expectEqual(@as(?i32, 20), s1[2].value.asInt32());
}

// =============================================================================
// Statistics round-trip tests for logical types (low-level Writer/Reader)
// =============================================================================

test "round-trip statistics int32 logical types" {
    const allocator = std.testing.allocator;

    var tmp_dir = std.testing.tmpDir(.{});
    defer tmp_dir.cleanup();

    const i8_vals = [_]i32{ 5, -3, 127, -128, 0 };
    const i16_vals = [_]i32{ 1000, -500, 32767, -32768, 0 };
    const u8_vals = [_]i32{ 0, 100, 255, 50, 200 };
    const u16_vals = [_]i32{ 0, 30000, 65535, 100, 50000 };
    const u32_vals = [_]i32{ 0, 1000, 2000000, 500, 1500000 };
    const date_vals = [_]i32{ 18000, 19000, 17500, 19500, 18500 };
    const time_ms_vals = [_]i32{ 0, 43200000, 86399999, 1000, 60000 };
    const dec9_vals = [_]i32{ 123456789, -999999999, 0, 500000000, -100 };

    {
        const file = try tmp_dir.dir.createFile(io, "stats_int32_logical.parquet", .{});
        defer file.close(io);

        const columns = [_]parquet.ColumnDef{
            parquet.ColumnDef.int8("i8_col", false),
            parquet.ColumnDef.int16("i16_col", false),
            parquet.ColumnDef.uint8("u8_col", false),
            parquet.ColumnDef.uint16("u16_col", false),
            parquet.ColumnDef.uint32("u32_col", false),
            parquet.ColumnDef.date("date_col", false),
            parquet.ColumnDef.time("time_ms_col", .millis, false, false),
            parquet.ColumnDef.decimal("dec9_col", 9, 2, false),
        };

        var writer = try parquet.writeToFile(allocator, file, io, &columns);
        defer writer.deinit();

        try writer.writeColumn(i32, 0, &i8_vals);
        try writer.writeColumn(i32, 1, &i16_vals);
        try writer.writeColumn(i32, 2, &u8_vals);
        try writer.writeColumn(i32, 3, &u16_vals);
        try writer.writeColumn(i32, 4, &u32_vals);
        try writer.writeColumn(i32, 5, &date_vals);
        try writer.writeColumn(i32, 6, &time_ms_vals);
        try writer.writeColumn(i32, 7, &dec9_vals);
        try writer.close();
    }

    {
        const file = try tmp_dir.dir.openFile(io, "stats_int32_logical.parquet", .{});
        defer file.close(io);

        var reader = try parquet.openFileDynamic(allocator, file, io, .{});
        defer reader.deinit();

        const Expectation = struct { col: usize, min: i32, max: i32 };
        const expectations = [_]Expectation{
            .{ .col = 0, .min = -128, .max = 127 },
            .{ .col = 1, .min = -32768, .max = 32767 },
            .{ .col = 2, .min = 0, .max = 255 },
            .{ .col = 3, .min = 0, .max = 65535 },
            .{ .col = 4, .min = 0, .max = 2000000 },
            .{ .col = 5, .min = 17500, .max = 19500 },
            .{ .col = 6, .min = 0, .max = 86399999 },
            .{ .col = 7, .min = -999999999, .max = 500000000 },
        };

        for (expectations) |exp| {
            const stats = reader.getColumnStatistics(exp.col, 0);
            try std.testing.expect(stats != null);
            const s = stats.?;
            try std.testing.expectEqual(exp.min, s.minAsI32().?);
            try std.testing.expectEqual(exp.max, s.maxAsI32().?);
            try std.testing.expectEqual(@as(i64, 0), s.null_count.?);
        }
    }
}

test "round-trip statistics int64 logical types" {
    const allocator = std.testing.allocator;

    var tmp_dir = std.testing.tmpDir(.{});
    defer tmp_dir.cleanup();

    const u64_vals = [_]i64{ 0, 1000000, 4294967296, 100, 9999999999 };
    const ts_us_vals = [_]i64{ 1700000000000000, 1600000000000000, 1800000000000000, 1650000000000000, 1750000000000000 };
    const ts_ms_vals = [_]i64{ 1700000000000, 1600000000000, 1800000000000, 1650000000000, 1750000000000 };
    const ts_ns_vals = [_]i64{ 1700000000000000000, 1600000000000000000, 1800000000000000000, 1650000000000000000, 1750000000000000000 };
    const time_us_vals = [_]i64{ 0, 43200000000, 86399999999, 1000000, 60000000 };
    const time_ns_vals = [_]i64{ 0, 43200000000000, 86399999999999, 1000000000, 60000000000 };
    const dec18_vals = [_]i64{ 1234567890123456, -9999999999999999, 0, 5000000000000000, -100 };

    {
        const file = try tmp_dir.dir.createFile(io, "stats_int64_logical.parquet", .{});
        defer file.close(io);

        const columns = [_]parquet.ColumnDef{
            parquet.ColumnDef.uint64("u64_col", false),
            parquet.ColumnDef.timestamp("ts_us_col", .micros, true, false),
            parquet.ColumnDef.timestamp("ts_ms_col", .millis, true, false),
            parquet.ColumnDef.timestamp("ts_ns_col", .nanos, true, false),
            parquet.ColumnDef.time("time_us_col", .micros, false, false),
            parquet.ColumnDef.time("time_ns_col", .nanos, false, false),
            parquet.ColumnDef.decimal("dec18_col", 18, 4, false),
        };

        var writer = try parquet.writeToFile(allocator, file, io, &columns);
        defer writer.deinit();

        try writer.writeColumn(i64, 0, &u64_vals);
        try writer.writeColumn(i64, 1, &ts_us_vals);
        try writer.writeColumn(i64, 2, &ts_ms_vals);
        try writer.writeColumn(i64, 3, &ts_ns_vals);
        try writer.writeColumn(i64, 4, &time_us_vals);
        try writer.writeColumn(i64, 5, &time_ns_vals);
        try writer.writeColumn(i64, 6, &dec18_vals);
        try writer.close();
    }

    {
        const file = try tmp_dir.dir.openFile(io, "stats_int64_logical.parquet", .{});
        defer file.close(io);

        var reader = try parquet.openFileDynamic(allocator, file, io, .{});
        defer reader.deinit();

        const Expectation = struct { col: usize, min: i64, max: i64 };
        const expectations = [_]Expectation{
            .{ .col = 0, .min = 0, .max = 9999999999 },
            .{ .col = 1, .min = 1600000000000000, .max = 1800000000000000 },
            .{ .col = 2, .min = 1600000000000, .max = 1800000000000 },
            .{ .col = 3, .min = 1600000000000000000, .max = 1800000000000000000 },
            .{ .col = 4, .min = 0, .max = 86399999999 },
            .{ .col = 5, .min = 0, .max = 86399999999999 },
            .{ .col = 6, .min = -9999999999999999, .max = 5000000000000000 },
        };

        for (expectations) |exp| {
            const stats = reader.getColumnStatistics(exp.col, 0);
            try std.testing.expect(stats != null);
            const s = stats.?;
            try std.testing.expectEqual(exp.min, s.minAsI64().?);
            try std.testing.expectEqual(exp.max, s.maxAsI64().?);
            try std.testing.expectEqual(@as(i64, 0), s.null_count.?);
        }
    }
}

test "round-trip statistics fixed byte array logical types" {
    const allocator = std.testing.allocator;

    var tmp_dir = std.testing.tmpDir(.{});
    defer tmp_dir.cleanup();

    const uuid_a = [_]u8{ 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF };
    const uuid_b = [_]u8{ 0xFF, 0xEE, 0xDD, 0xCC, 0xBB, 0xAA, 0x99, 0x88, 0x77, 0x66, 0x55, 0x44, 0x33, 0x22, 0x11, 0x00 };
    const uuid_c = [_]u8{ 0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0xA0, 0xB0, 0xC0, 0xD0, 0xE0, 0xF0, 0x01 };
    const uuid_values = [_][]const u8{ &uuid_a, &uuid_b, &uuid_c };
    const uuid_expected_min = uuid_a;
    const uuid_expected_max = uuid_b;

    const f16_half: f16 = 0.5;
    const f16_one: f16 = 1.0;
    const f16_three: f16 = 3.0;
    const f16_bytes_half: [2]u8 = @bitCast(f16_half);
    const f16_bytes_one: [2]u8 = @bitCast(f16_one);
    const f16_bytes_three: [2]u8 = @bitCast(f16_three);
    const f16_values = [_][]const u8{ &f16_bytes_one, &f16_bytes_half, &f16_bytes_three };

    const dec_small = @as([15]u8, @splat(0)) ++ [_]u8{1};
    const dec_medium = @as([15]u8, @splat(0)) ++ [_]u8{100};
    const dec_large = @as([14]u8, @splat(0)) ++ [_]u8{ 1, 0 };
    const dec_values = [_][]const u8{ &dec_medium, &dec_small, &dec_large };
    const dec_expected_min = dec_small;
    const dec_expected_max = dec_large;

    {
        const file = try tmp_dir.dir.createFile(io, "stats_fixed_logical.parquet", .{});
        defer file.close(io);

        const columns = [_]parquet.ColumnDef{
            parquet.ColumnDef.uuid("uuid_col", false),
            parquet.ColumnDef.float16("f16_col", false),
            parquet.ColumnDef.decimal("dec38_col", 38, 10, false),
        };

        var writer = try parquet.writeToFile(allocator, file, io, &columns);
        defer writer.deinit();

        try writer.writeColumnFixedByteArray(0, &uuid_values);
        try writer.writeColumnFixedByteArray(1, &f16_values);
        try writer.writeColumnFixedByteArray(2, &dec_values);
        try writer.close();
    }

    {
        const file = try tmp_dir.dir.openFile(io, "stats_fixed_logical.parquet", .{});
        defer file.close(io);

        var reader = try parquet.openFileDynamic(allocator, file, io, .{});
        defer reader.deinit();

        {
            const stats = reader.getColumnStatistics(0, 0);
            try std.testing.expect(stats != null);
            const s = stats.?;
            try std.testing.expectEqualSlices(u8, &uuid_expected_min, s.getMinBytes().?);
            try std.testing.expectEqualSlices(u8, &uuid_expected_max, s.getMaxBytes().?);
            try std.testing.expectEqual(@as(i64, 0), s.null_count.?);
        }

        {
            const stats = reader.getColumnStatistics(1, 0);
            try std.testing.expect(stats != null);
            const s = stats.?;
            // In the numeric order, which the bytes do not have.
            try std.testing.expectEqualSlices(u8, &f16_bytes_half, s.getMinBytes().?);
            try std.testing.expectEqualSlices(u8, &f16_bytes_three, s.getMaxBytes().?);
            try std.testing.expectEqual(@as(i64, 0), s.null_count.?);
        }

        {
            const stats = reader.getColumnStatistics(2, 0);
            try std.testing.expect(stats != null);
            const s = stats.?;
            try std.testing.expectEqualSlices(u8, &dec_expected_min, s.getMinBytes().?);
            try std.testing.expectEqualSlices(u8, &dec_expected_max, s.getMaxBytes().?);
            try std.testing.expectEqual(@as(i64, 0), s.null_count.?);
        }
    }
}

// =============================================================================
// WriteTarget external target round-trip tests
// =============================================================================

test "round-trip optional list of i32 (DynamicWriter)" {
    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();

    const list_inner = try writer.allocSchemaNode(.{ .list = try writer.allocSchemaNode(.{ .int32 = .{} }) });
    const opt_list = try writer.allocSchemaNode(.{ .optional = list_inner });
    try writer.addColumnNested("ints", opt_list, .{});
    try writer.begin();

    try addInt32List(&writer, &.{ 1, -2, 3 });
    try writer.setNull(0);
    try writer.addRow();
    try addInt32List(&writer, &.{});

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();
    const rows = try written.reader.readAllRows(0);
    defer helpers.freeRows(rows);

    try std.testing.expectEqual(@as(usize, 3), rows.len);
    const list0 = rows[0].getColumn(0).?.asList().?;
    try std.testing.expectEqual(@as(usize, 3), list0.len);
    try std.testing.expectEqual(@as(?i32, 1), list0[0].asInt32());
    try std.testing.expect(rows[1].getColumn(0).?.isNull());
    try helpers.expectNullOr(Value{ .list_val = &.{} }, rows[2].getColumn(0).?);
}

test "round-trip optional nested list (DynamicWriter)" {
    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();

    const inner = try writer.allocSchemaNode(.{ .list = try writer.allocSchemaNode(.{ .int32 = .{} }) });
    const outer = try writer.allocSchemaNode(.{ .list = inner });
    const opt = try writer.allocSchemaNode(.{ .optional = outer });
    try writer.addColumnNested("values", opt, .{});
    try writer.begin();

    // Row 0: [[1,2,3],[42]]
    const first: Value = .{ .list_val = &.{ .{ .int32_val = 1 }, .{ .int32_val = 2 }, .{ .int32_val = 3 } } };
    const second: Value = .{ .list_val = &.{.{ .int32_val = 42 }} };
    try writer.beginList(0);
    try writer.appendNestedValue(0, first);
    try writer.appendNestedValue(0, second);
    try writer.endList(0);
    try writer.addRow();

    // Row 1: null
    try writer.setNull(0);
    try writer.addRow();

    // Row 2: [[]]
    try writer.beginList(0);
    try writer.appendNestedValue(0, .{ .list_val = &.{} });
    try writer.endList(0);
    try writer.addRow();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();
    const rows = try written.reader.readAllRows(0);
    defer helpers.freeRows(rows);

    try std.testing.expectEqual(@as(usize, 3), rows.len);
    const outer0 = rows[0].getColumn(0).?.asList().?;
    try std.testing.expectEqual(@as(usize, 2), outer0.len);
    try helpers.expectValue(first, outer0[0]);
    try std.testing.expect(rows[1].getColumn(0).?.isNull());
    const outer2 = rows[2].getColumn(0).?.asList().?;
    try std.testing.expectEqual(@as(usize, 1), outer2.len);
    try helpers.expectNullOr(Value{ .list_val = &.{} }, outer2[0]);
}

test "path properties with list column (items.list.element)" {
    if (!build_options.supports_zstd) return;
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    const list_node = try writer.allocSchemaNode(.{ .list = try writer.allocSchemaNode(.{ .int32 = .{} }) });
    try writer.addColumnNested("items", list_node, .{});

    writer.setCompression(.uncompressed);
    try writer.setPathProperties("items.list.element", .{ .compression = .zstd });

    try writer.begin();

    try writer.beginList(0);
    try writer.appendNestedValue(0, .{ .int32_val = 10 });
    try writer.appendNestedValue(0, .{ .int32_val = 20 });
    try writer.endList(0);
    try writer.addRow();

    try writer.beginList(0);
    try writer.appendNestedValue(0, .{ .int32_val = 30 });
    try writer.endList(0);
    try writer.addRow();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    // Verify the column chunk metadata records zstd compression
    const rg = written.reader.metadata.row_groups[0];
    try std.testing.expectEqual(@as(usize, 1), rg.columns.len);
    const md = rg.columns[0].meta_data.?;
    try std.testing.expectEqual(parquet.CompressionCodec.zstd, md.codec);

    // Verify data roundtrips correctly
    const rows = try written.reader.readAllRows(0);
    defer helpers.freeRows(rows);

    try std.testing.expectEqual(@as(usize, 2), rows.len);
    const list0 = rows[0].getColumn(0).?.asList().?;
    try std.testing.expectEqual(@as(usize, 2), list0.len);
    try std.testing.expectEqual(@as(?i32, 10), list0[0].asInt32());
    try std.testing.expectEqual(@as(?i32, 20), list0[1].asInt32());

    const list1 = rows[1].getColumn(0).?.asList().?;
    try std.testing.expectEqual(@as(usize, 1), list1.len);
    try std.testing.expectEqual(@as(?i32, 30), list1[0].asInt32());
}

test "path properties override column-level properties" {
    if (!build_options.supports_snappy or !build_options.supports_zstd) return;
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    try writer.addColumn("id", TypeInfo.int32, .{});
    const fields = try writer.allocSchemaFields(2);
    fields[0] = .{ .name = "name", .node = try writer.allocSchemaNode(.{ .byte_array = .{ .logical = .string } }) };
    fields[1] = .{ .name = "code", .node = try writer.allocSchemaNode(.{ .int32 = .{} }) };
    const struct_node = try writer.allocSchemaNode(.{ .struct_ = .{ .fields = fields } });
    // Column-level: snappy
    try writer.addColumnNested("data", struct_node, .{ .compression = .snappy });

    // Path-level: override data.name to zstd, data.code inherits column-level snappy
    try writer.setPathProperties("data.name", .{ .compression = .zstd });

    try writer.begin();

    try writer.setInt32(0, 1);
    try writer.beginStruct(1);
    try writer.setStructFieldBytes(1, 0, "hello");
    try writer.setStructField(1, 1, .{ .int32_val = 42 });
    try writer.endStruct(1);
    try writer.addRow();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    const rg = written.reader.metadata.row_groups[0];
    // 3 column chunks: id, data.name, data.code
    try std.testing.expectEqual(@as(usize, 3), rg.columns.len);

    // id: global default (uncompressed)
    try std.testing.expectEqual(parquet.CompressionCodec.uncompressed, rg.columns[0].meta_data.?.codec);
    // data.name: path override -> zstd
    try std.testing.expectEqual(parquet.CompressionCodec.zstd, rg.columns[1].meta_data.?.codec);
    // data.code: column-level -> snappy
    try std.testing.expectEqual(parquet.CompressionCodec.snappy, rg.columns[2].meta_data.?.codec);

    // Verify data roundtrips
    const rows = try written.reader.readAllRows(0);
    defer helpers.freeRows(rows);

    try std.testing.expectEqual(@as(usize, 1), rows.len);
    try std.testing.expectEqual(@as(?i32, 1), rows[0].getColumn(0).?.asInt32());
    const s0 = rows[0].getColumn(1).?.asStruct().?;
    try std.testing.expectEqualStrings("hello", s0[0].value.asBytes().?);
    try std.testing.expectEqual(@as(?i32, 42), s0[1].value.asInt32());
}

test "path properties with non-matching path are silently ignored" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    try writer.addColumn("id", TypeInfo.int32, .{});
    const fields = try writer.allocSchemaFields(1);
    fields[0] = .{ .name = "name", .node = try writer.allocSchemaNode(.{ .byte_array = .{ .logical = .string } }) };
    const struct_node = try writer.allocSchemaNode(.{ .struct_ = .{ .fields = fields } });
    try writer.addColumnNested("info", struct_node, .{});

    // Set path properties for a path that doesn't exist in the schema
    try writer.setPathProperties("info.nonexistent", .{ .compression = .zstd });
    try writer.setPathProperties("totally.wrong.path", .{ .compression = .gzip });

    try writer.begin();

    try writer.setInt32(0, 1);
    try writer.beginStruct(1);
    try writer.setStructFieldBytes(1, 0, "test");
    try writer.endStruct(1);
    try writer.addRow();

    // Should be able to read the file without issues
    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    const rg = written.reader.metadata.row_groups[0];
    // Non-matching paths should not affect anything: both columns get default (uncompressed)
    try std.testing.expectEqual(parquet.CompressionCodec.uncompressed, rg.columns[0].meta_data.?.codec);
    try std.testing.expectEqual(parquet.CompressionCodec.uncompressed, rg.columns[1].meta_data.?.codec);

    const rows = try written.reader.readAllRows(0);
    defer helpers.freeRows(rows);

    try std.testing.expectEqual(@as(usize, 1), rows.len);
    try std.testing.expectEqual(@as(?i32, 1), rows[0].getColumn(0).?.asInt32());
    try std.testing.expectEqualStrings("test", rows[0].getColumn(1).?.asStruct().?[0].value.asBytes().?);
}

test "per-leaf compression verified in file metadata" {
    if (!build_options.supports_gzip or !build_options.supports_snappy or !build_options.supports_zstd) return;
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    try writer.addColumn("x", TypeInfo.int32, .{ .compression = .gzip });
    try writer.addColumn("y", TypeInfo.float_, .{ .compression = .snappy });
    try writer.addColumn("z", TypeInfo.double_, .{});

    writer.setCompression(.zstd);

    try writer.begin();

    try writer.setInt32(0, 1);
    try writer.setFloat(1, 2.5);
    try writer.setDouble(2, 3.14);
    try writer.addRow();

    try writer.setInt32(0, 4);
    try writer.setFloat(1, 5.5);
    try writer.setDouble(2, 6.28);
    try writer.addRow();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    const rg = written.reader.metadata.row_groups[0];
    try std.testing.expectEqual(@as(usize, 3), rg.columns.len);

    // x: column-level gzip overrides global zstd
    try std.testing.expectEqual(parquet.CompressionCodec.gzip, rg.columns[0].meta_data.?.codec);
    // y: column-level snappy overrides global zstd
    try std.testing.expectEqual(parquet.CompressionCodec.snappy, rg.columns[1].meta_data.?.codec);
    // z: no column-level override, inherits global zstd
    try std.testing.expectEqual(parquet.CompressionCodec.zstd, rg.columns[2].meta_data.?.codec);

    const rows = try written.reader.readAllRows(0);
    defer helpers.freeRows(rows);

    try std.testing.expectEqual(@as(usize, 2), rows.len);
    try std.testing.expectEqual(@as(?i32, 1), rows[0].getColumn(0).?.asInt32());
    try std.testing.expectEqual(@as(?f32, 2.5), rows[0].getColumn(1).?.asFloat());
    try std.testing.expectEqual(@as(?f64, 3.14), rows[0].getColumn(2).?.asDouble());
}

test "nested struct leaf with dictionary encoding via path properties" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    try writer.addColumn("id", TypeInfo.int32, .{});
    const fields = try writer.allocSchemaFields(1);
    fields[0] = .{ .name = "city", .node = try writer.allocSchemaNode(.{ .byte_array = .{ .logical = .string } }) };
    const struct_node = try writer.allocSchemaNode(.{ .struct_ = .{ .fields = fields } });
    try writer.addColumnNested("addr", struct_node, .{});

    writer.setUseDictionary(false);
    try writer.setPathProperties("addr.city", .{ .use_dictionary = true });

    try writer.begin();

    try writer.setInt32(0, 1);
    try writer.beginStruct(1);
    try writer.setStructFieldBytes(1, 0, "NYC");
    try writer.endStruct(1);
    try writer.addRow();

    try writer.setInt32(0, 2);
    try writer.beginStruct(1);
    try writer.setStructFieldBytes(1, 0, "LA");
    try writer.endStruct(1);
    try writer.addRow();

    try writer.setInt32(0, 3);
    try writer.beginStruct(1);
    try writer.setStructFieldBytes(1, 0, "NYC");
    try writer.endStruct(1);
    try writer.addRow();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    const rg = written.reader.metadata.row_groups[0];
    // id (flat) + addr.city (nested leaf) = 2 column chunks
    try std.testing.expectEqual(@as(usize, 2), rg.columns.len);

    // addr.city should have dictionary page offset set
    const city_meta = rg.columns[1].meta_data.?;
    try std.testing.expect(city_meta.dictionary_page_offset != null);

    // Verify rle_dictionary in encodings
    var has_rle_dict = false;
    for (city_meta.encodings) |enc| {
        if (enc == .rle_dictionary) has_rle_dict = true;
    }
    try std.testing.expect(has_rle_dict);

    // Verify data roundtrips
    const rows = try written.reader.readAllRows(0);
    defer helpers.freeRows(rows);

    try std.testing.expectEqual(@as(usize, 3), rows.len);
    try std.testing.expectEqualStrings("NYC", rows[0].getColumn(1).?.asStruct().?[0].value.asBytes().?);
    try std.testing.expectEqualStrings("LA", rows[1].getColumn(1).?.asStruct().?[0].value.asBytes().?);
    try std.testing.expectEqualStrings("NYC", rows[2].getColumn(1).?.asStruct().?[0].value.asBytes().?);
}

test "nested struct int leaf with delta encoding via path properties" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    const fields = try writer.allocSchemaFields(2);
    fields[0] = .{ .name = "name", .node = try writer.allocSchemaNode(.{ .byte_array = .{ .logical = .string } }) };
    fields[1] = .{ .name = "score", .node = try writer.allocSchemaNode(.{ .int32 = .{} }) };
    const struct_node = try writer.allocSchemaNode(.{ .struct_ = .{ .fields = fields } });
    try writer.addColumnNested("data", struct_node, .{});

    writer.setUseDictionary(false);
    try writer.setPathProperties("data.score", .{ .encoding = .delta_binary_packed });

    try writer.begin();

    try writer.beginStruct(0);
    try writer.setStructFieldBytes(0, 0, "alice");
    try writer.setStructField(0, 1, .{ .int32_val = 100 });
    try writer.endStruct(0);
    try writer.addRow();

    try writer.beginStruct(0);
    try writer.setStructFieldBytes(0, 0, "bob");
    try writer.setStructField(0, 1, .{ .int32_val = 200 });
    try writer.endStruct(0);
    try writer.addRow();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    const rg = written.reader.metadata.row_groups[0];
    // data.name + data.score = 2 column chunks
    try std.testing.expectEqual(@as(usize, 2), rg.columns.len);

    // data.score should use delta_binary_packed encoding
    const score_meta = rg.columns[1].meta_data.?;
    var has_delta = false;
    for (score_meta.encodings) |enc| {
        if (enc == .delta_binary_packed) has_delta = true;
    }
    try std.testing.expect(has_delta);

    const rows = try written.reader.readAllRows(0);
    defer helpers.freeRows(rows);

    try std.testing.expectEqual(@as(usize, 2), rows.len);
    const s0 = rows[0].getColumn(0).?.asStruct().?;
    try std.testing.expectEqualStrings("alice", s0[0].value.asBytes().?);
    try std.testing.expectEqual(@as(?i32, 100), s0[1].value.asInt32());

    const s1 = rows[1].getColumn(0).?.asStruct().?;
    try std.testing.expectEqualStrings("bob", s1[0].value.asBytes().?);
    try std.testing.expectEqual(@as(?i32, 200), s1[1].value.asInt32());
}

test "nested list byte_array with dictionary encoding (default)" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    const list_node = try writer.allocSchemaNode(.{ .list = try writer.allocSchemaNode(.{ .byte_array = .{ .logical = .string } }) });
    try writer.addColumnNested("tags", list_node, .{});

    // DynamicWriter defaults to use_dictionary=true, which now applies to nested columns
    try writer.begin();

    try writer.beginList(0);
    try writer.appendNestedBytes(0, "red");
    try writer.appendNestedBytes(0, "blue");
    try writer.endList(0);
    try writer.addRow();

    try writer.beginList(0);
    try writer.appendNestedBytes(0, "red");
    try writer.appendNestedBytes(0, "green");
    try writer.endList(0);
    try writer.addRow();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    const rg = written.reader.metadata.row_groups[0];
    try std.testing.expectEqual(@as(usize, 1), rg.columns.len);

    // Should have dictionary page offset set (default use_dictionary=true)
    const tags_meta = rg.columns[0].meta_data.?;
    try std.testing.expect(tags_meta.dictionary_page_offset != null);

    var has_rle_dict = false;
    for (tags_meta.encodings) |enc| {
        if (enc == .rle_dictionary) has_rle_dict = true;
    }
    try std.testing.expect(has_rle_dict);

    const rows = try written.reader.readAllRows(0);
    defer helpers.freeRows(rows);

    try std.testing.expectEqual(@as(usize, 2), rows.len);

    const list0 = rows[0].getColumn(0).?.asList().?;
    try std.testing.expectEqual(@as(usize, 2), list0.len);
    try std.testing.expectEqualStrings("red", list0[0].asBytes().?);
    try std.testing.expectEqualStrings("blue", list0[1].asBytes().?);

    const list1 = rows[1].getColumn(0).?.asList().?;
    try std.testing.expectEqual(@as(usize, 2), list1.len);
    try std.testing.expectEqualStrings("red", list1[0].asBytes().?);
    try std.testing.expectEqualStrings("green", list1[1].asBytes().?);
}

test "nested struct leaf columns have statistics in metadata" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    const fields = try writer.allocSchemaFields(2);
    fields[0] = .{ .name = "name", .node = try writer.allocSchemaNode(.{ .byte_array = .{ .logical = .string } }) };
    fields[1] = .{ .name = "score", .node = try writer.allocSchemaNode(.{ .int32 = .{} }) };
    const struct_node = try writer.allocSchemaNode(.{ .struct_ = .{ .fields = fields } });
    try writer.addColumnNested("data", struct_node, .{});

    writer.setUseDictionary(false);
    try writer.begin();

    try writer.beginStruct(0);
    try writer.setStructFieldBytes(0, 0, "alice");
    try writer.setStructField(0, 1, .{ .int32_val = 10 });
    try writer.endStruct(0);
    try writer.addRow();

    try writer.beginStruct(0);
    try writer.setStructFieldBytes(0, 0, "charlie");
    try writer.setStructField(0, 1, .{ .int32_val = 30 });
    try writer.endStruct(0);
    try writer.addRow();

    try writer.beginStruct(0);
    try writer.setStructFieldBytes(0, 0, "bob");
    try writer.setStructField(0, 1, .{ .int32_val = 20 });
    try writer.endStruct(0);
    try writer.addRow();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    const rg = written.reader.metadata.row_groups[0];
    try std.testing.expectEqual(@as(usize, 2), rg.columns.len);

    // data.name (byte_array leaf) should have statistics
    const name_stats = rg.columns[0].meta_data.?.statistics.?;
    try std.testing.expectEqualStrings("alice", name_stats.min_value.?);
    try std.testing.expectEqualStrings("charlie", name_stats.max_value.?);
    try std.testing.expectEqual(@as(i64, 0), name_stats.null_count.?);

    // data.score (int32 leaf) should have statistics
    const score_stats = rg.columns[1].meta_data.?.statistics.?;
    const min_i32 = std.mem.readInt(i32, score_stats.min_value.?[0..4], .little);
    const max_i32 = std.mem.readInt(i32, score_stats.max_value.?[0..4], .little);
    try std.testing.expectEqual(@as(i32, 10), min_i32);
    try std.testing.expectEqual(@as(i32, 30), max_i32);
    try std.testing.expectEqual(@as(i64, 0), score_stats.null_count.?);
}

test "nested struct leaf statistics include null count" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    const fields = try writer.allocSchemaFields(1);
    fields[0] = .{ .name = "val", .node = try writer.allocSchemaNode(.{ .int32 = .{} }) };
    const struct_node = try writer.allocSchemaNode(.{ .struct_ = .{ .fields = fields } });
    // Optional, so that a row can hold a null struct.
    try writer.addColumnNested("item", try writer.allocSchemaNode(.{ .optional = struct_node }), .{});

    writer.setUseDictionary(false);
    try writer.begin();

    try writer.beginStruct(0);
    try writer.setStructField(0, 0, .{ .int32_val = 5 });
    try writer.endStruct(0);
    try writer.addRow();

    // Null struct row -- leaf gets null via def_level
    try writer.setNull(0);
    try writer.addRow();

    try writer.beginStruct(0);
    try writer.setStructField(0, 0, .{ .int32_val = 15 });
    try writer.endStruct(0);
    try writer.addRow();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    const rg = written.reader.metadata.row_groups[0];
    const stats = rg.columns[0].meta_data.?.statistics.?;
    const min_i32 = std.mem.readInt(i32, stats.min_value.?[0..4], .little);
    const max_i32 = std.mem.readInt(i32, stats.max_value.?[0..4], .little);
    try std.testing.expectEqual(@as(i32, 5), min_i32);
    try std.testing.expectEqual(@as(i32, 15), max_i32);
    try std.testing.expect(stats.null_count.? >= 1);
}

test "nested list leaf has statistics" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    const elem = try writer.allocSchemaNode(.{ .int32 = .{} });
    const list_node = try writer.allocSchemaNode(.{ .list = elem });
    try writer.addColumnNested("scores", list_node, .{});

    writer.setUseDictionary(false);
    try writer.begin();

    try writer.beginList(0);
    try writer.appendNestedValue(0, .{ .int32_val = 100 });
    try writer.appendNestedValue(0, .{ .int32_val = 50 });
    try writer.appendNestedValue(0, .{ .int32_val = 200 });
    try writer.endList(0);
    try writer.addRow();

    try writer.beginList(0);
    try writer.appendNestedValue(0, .{ .int32_val = 75 });
    try writer.endList(0);
    try writer.addRow();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    const rg = written.reader.metadata.row_groups[0];
    const stats = rg.columns[0].meta_data.?.statistics.?;
    const min_i32 = std.mem.readInt(i32, stats.min_value.?[0..4], .little);
    const max_i32 = std.mem.readInt(i32, stats.max_value.?[0..4], .little);
    try std.testing.expectEqual(@as(i32, 50), min_i32);
    try std.testing.expectEqual(@as(i32, 200), max_i32);
}

test "nested dict-encoded leaf has statistics" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    const fields = try writer.allocSchemaFields(1);
    fields[0] = .{ .name = "city", .node = try writer.allocSchemaNode(.{ .byte_array = .{ .logical = .string } }) };
    const struct_node = try writer.allocSchemaNode(.{ .struct_ = .{ .fields = fields } });
    try writer.addColumnNested("loc", struct_node, .{});

    try writer.setPathProperties("loc.city", .{ .use_dictionary = true });
    try writer.begin();

    try writer.beginStruct(0);
    try writer.setStructFieldBytes(0, 0, "NYC");
    try writer.endStruct(0);
    try writer.addRow();

    try writer.beginStruct(0);
    try writer.setStructFieldBytes(0, 0, "LA");
    try writer.endStruct(0);
    try writer.addRow();

    try writer.beginStruct(0);
    try writer.setStructFieldBytes(0, 0, "NYC");
    try writer.endStruct(0);
    try writer.addRow();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    const rg = written.reader.metadata.row_groups[0];
    const stats = rg.columns[0].meta_data.?.statistics.?;
    try std.testing.expectEqualStrings("LA", stats.min_value.?);
    try std.testing.expectEqualStrings("NYC", stats.max_value.?);
    try std.testing.expectEqual(@as(i64, 0), stats.null_count.?);
}

test "addColumn and addColumnNested reject duplicate column names" {
    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();

    try writer.addColumn("id", TypeInfo.int32, .{});
    try writer.addColumn("name", TypeInfo.string, .{});
    try std.testing.expectError(error.DuplicateColumnName, writer.addColumn("id", TypeInfo.int64, .{}));

    const fields = try writer.allocSchemaFields(1);
    fields[0] = .{ .name = "x", .node = try writer.allocSchemaNode(.{ .int32 = .{} }) };
    const struct_node = try writer.allocSchemaNode(.{ .struct_ = .{ .fields = fields } });
    try std.testing.expectError(error.DuplicateColumnName, writer.addColumnNested("name", struct_node, .{}));
}

test "setBytes validates fixed-length byte array length" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    try writer.addColumn("uid", TypeInfo.uuid, .{});
    try writer.begin();

    // UUID expects exactly 16 bytes
    try std.testing.expectError(error.InvalidFixedLength, writer.setBytes(0, "too short"));
    try std.testing.expectError(error.InvalidFixedLength, writer.setBytes(0, "this is way too long for a uuid field"));

    // Correct length should succeed
    try writer.setBytes(0, "0123456789abcdef");
}

// =============================================================================
// Column projection tests
// =============================================================================

test "readRowsProjected reads subset of flat columns" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    try writer.addColumn("id", TypeInfo.int32, .{});
    try writer.addColumn("name", TypeInfo.string, .{});
    try writer.addColumn("score", TypeInfo.double_, .{});
    try writer.addColumn("active", TypeInfo.bool_, .{});
    try writer.begin();

    try writer.setInt32(0, 1);
    try writer.setBytes(1, "alice");
    try writer.setDouble(2, 95.5);
    try writer.setBool(3, true);
    try writer.addRow();

    try writer.setInt32(0, 2);
    try writer.setBytes(1, "bob");
    try writer.setDouble(2, 88.0);
    try writer.setBool(3, false);
    try writer.addRow();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    // Project columns 1 (name) and 2 (score)
    const rows = try written.reader.readRowsProjected(0, &.{ 1, 2 });
    defer helpers.freeRows(rows);

    try std.testing.expectEqual(@as(usize, 2), rows.len);
    // Each row should have exactly 2 values (dense packing)
    try std.testing.expectEqual(@as(usize, 2), rows[0].columnCount());

    // Row 0: name=alice, score=95.5
    try std.testing.expectEqualStrings("alice", rows[0].getColumn(0).?.asBytes().?);
    try std.testing.expectApproxEqAbs(@as(f64, 95.5), rows[0].getColumn(1).?.asDouble().?, 0.001);

    // Row 1: name=bob, score=88.0
    try std.testing.expectEqualStrings("bob", rows[1].getColumn(0).?.asBytes().?);
    try std.testing.expectApproxEqAbs(@as(f64, 88.0), rows[1].getColumn(1).?.asDouble().?, 0.001);
}

test "readRowsProjected out-of-range index returns error" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    try writer.addColumn("x", TypeInfo.int32, .{});
    try writer.addColumn("y", TypeInfo.int64, .{});
    try writer.begin();

    try writer.setInt32(0, 1);
    try writer.setInt64(1, 2);
    try writer.addRow();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    // Column index 5 does not exist (only 0 and 1)
    const result = written.reader.readRowsProjected(0, &.{5});
    try std.testing.expectError(error.InvalidArgument, result);
}

test "readRowsProjected with nested struct columns" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    // Top-level column 0: flat int
    try writer.addColumn("id", TypeInfo.int32, .{});

    // Top-level column 1: struct with 2 leaf columns
    const fields = try writer.allocSchemaFields(2);
    fields[0] = .{ .name = "city", .node = try writer.allocSchemaNode(.{ .byte_array = .{ .logical = .string } }) };
    fields[1] = .{ .name = "zip", .node = try writer.allocSchemaNode(.{ .int32 = .{} }) };
    const struct_node = try writer.allocSchemaNode(.{ .struct_ = .{ .fields = fields } });
    try writer.addColumnNested("address", struct_node, .{});

    // Top-level column 2: flat string
    try writer.addColumn("note", TypeInfo.string, .{});

    try writer.begin();

    // Row 1
    try writer.setInt32(0, 1);
    try writer.beginStruct(1);
    try writer.setStructFieldBytes(1, 0, "NYC");
    try writer.setStructField(1, 1, .{ .int32_val = 10001 });
    try writer.endStruct(1);
    try writer.setBytes(2, "first");
    try writer.addRow();

    // Row 2
    try writer.setInt32(0, 2);
    try writer.beginStruct(1);
    try writer.setStructFieldBytes(1, 0, "LA");
    try writer.setStructField(1, 1, .{ .int32_val = 90001 });
    try writer.endStruct(1);
    try writer.setBytes(2, "second");
    try writer.addRow();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    // Project columns 0 (id) and 1 (address struct), skip column 2 (note)
    const rows = try written.reader.readRowsProjected(0, &.{ 0, 1 });
    defer helpers.freeRows(rows);

    try std.testing.expectEqual(@as(usize, 2), rows.len);
    try std.testing.expectEqual(@as(usize, 2), rows[0].columnCount());

    // Row 0: id=1, address={city:"NYC", zip:10001}
    try std.testing.expectEqual(@as(?i32, 1), rows[0].getColumn(0).?.asInt32());
    const s0 = rows[0].getColumn(1).?.asStruct().?;
    try std.testing.expectEqualStrings("NYC", s0[0].value.asBytes().?);
    try std.testing.expectEqual(@as(?i32, 10001), s0[1].value.asInt32());

    // Row 1: id=2, address={city:"LA", zip:90001}
    try std.testing.expectEqual(@as(?i32, 2), rows[1].getColumn(0).?.asInt32());
    const s1 = rows[1].getColumn(1).?.asStruct().?;
    try std.testing.expectEqualStrings("LA", s1[0].value.asBytes().?);
    try std.testing.expectEqual(@as(?i32, 90001), s1[1].value.asInt32());
}

// =============================================================================
// DynamicReader statistics tests
// =============================================================================

test "getColumnStatistics roundtrip with multi-row-group file" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    try writer.addColumn("value", parquet.TypeInfo.int32, .{});
    try writer.addColumn("name", parquet.TypeInfo.string, .{});
    try writer.begin();

    // Row group 0: values 10, 20, null
    try writer.setInt32(0, 10);
    try writer.setBytes(1, "alpha");
    try writer.addRow();
    try writer.setInt32(0, 20);
    try writer.setBytes(1, "beta");
    try writer.addRow();
    try writer.setNull(0);
    try writer.setBytes(1, "gamma");
    try writer.addRow();
    try writer.flush();

    // Row group 1: values 100, 200
    try writer.setInt32(0, 100);
    try writer.setBytes(1, "delta");
    try writer.addRow();
    try writer.setInt32(0, 200);
    try writer.setBytes(1, "epsilon");
    try writer.addRow();
    try writer.flush();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    try std.testing.expectEqual(@as(usize, 2), written.reader.getNumRowGroups());

    // RG 0: int32 column should have min=10, max=20, null_count=1
    const stats0 = written.reader.getColumnStatistics(0, 0);
    try std.testing.expect(stats0 != null);
    const s0 = stats0.?;
    try std.testing.expectEqual(@as(?i64, 1), s0.null_count);
    const min0_bytes = s0.min_value orelse s0.min;
    try std.testing.expect(min0_bytes != null);
    const min0 = std.mem.readInt(i32, min0_bytes.?[0..4], .little);
    try std.testing.expectEqual(@as(i32, 10), min0);
    const max0_bytes = s0.max_value orelse s0.max;
    try std.testing.expect(max0_bytes != null);
    const max0 = std.mem.readInt(i32, max0_bytes.?[0..4], .little);
    try std.testing.expectEqual(@as(i32, 20), max0);

    // RG 1: int32 column should have min=100, max=200, null_count=0
    const stats1 = written.reader.getColumnStatistics(0, 1);
    try std.testing.expect(stats1 != null);
    const s1 = stats1.?;
    try std.testing.expectEqual(@as(?i64, 0), s1.null_count);
    const min1_bytes = s1.min_value orelse s1.min;
    try std.testing.expect(min1_bytes != null);
    const min1 = std.mem.readInt(i32, min1_bytes.?[0..4], .little);
    try std.testing.expectEqual(@as(i32, 100), min1);
    const max1_bytes = s1.max_value orelse s1.max;
    try std.testing.expect(max1_bytes != null);
    const max1 = std.mem.readInt(i32, max1_bytes.?[0..4], .little);
    try std.testing.expectEqual(@as(i32, 200), max1);

    // getColumnMetaData should also work
    const meta0 = written.reader.getColumnMetaData(0, 0);
    try std.testing.expect(meta0 != null);
    try std.testing.expectEqual(parquet.format.PhysicalType.int32, meta0.?.type_);
}

test "getColumnStatistics returns null for out-of-range indices" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    try writer.addColumn("x", parquet.TypeInfo.int32, .{});
    try writer.begin();
    try writer.setInt32(0, 42);
    try writer.addRow();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    // Valid
    try std.testing.expect(written.reader.getColumnStatistics(0, 0) != null);

    // Out-of-range column
    try std.testing.expectEqual(@as(?parquet.format.Statistics, null), written.reader.getColumnStatistics(99, 0));

    // Out-of-range row group
    try std.testing.expectEqual(@as(?parquet.format.Statistics, null), written.reader.getColumnStatistics(0, 99));

    // Out-of-range both
    try std.testing.expectEqual(@as(?parquet.format.Statistics, null), written.reader.getColumnStatistics(99, 99));

    // Same for getColumnMetaData
    try std.testing.expect(written.reader.getColumnMetaData(0, 0) != null);
    try std.testing.expectEqual(@as(?parquet.format.ColumnMetaData, null), written.reader.getColumnMetaData(99, 0));
}

// =============================================================================
// RowIterator tests
// =============================================================================

test "rowIterator multi-row-group seamless traversal" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    try writer.addColumn("val", parquet.TypeInfo.int32, .{});
    try writer.begin();

    // Row group 0: values 1, 2
    try writer.setInt32(0, 1);
    try writer.addRow();
    try writer.setInt32(0, 2);
    try writer.addRow();
    try writer.flush();

    // Row group 1: values 3, 4, 5
    try writer.setInt32(0, 3);
    try writer.addRow();
    try writer.setInt32(0, 4);
    try writer.addRow();
    try writer.setInt32(0, 5);
    try writer.addRow();
    try writer.flush();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    try std.testing.expectEqual(@as(usize, 2), written.reader.getNumRowGroups());

    var iter = written.reader.rowIterator();
    defer iter.deinit();

    var collected: [5]i32 = undefined;
    var count: usize = 0;
    while (try iter.next()) |row| {
        collected[count] = row.getColumn(0).?.asInt32().?;
        count += 1;
    }

    try std.testing.expectEqual(@as(usize, 5), count);
    try std.testing.expectEqual([_]i32{ 1, 2, 3, 4, 5 }, collected);
    try std.testing.expectEqual(@as(?*const DynRow, null), try iter.next());
}

test "rowIteratorProjected only returns projected columns" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    try writer.addColumn("a", parquet.TypeInfo.int32, .{});
    try writer.addColumn("b", parquet.TypeInfo.string, .{});
    try writer.addColumn("c", parquet.TypeInfo.double_, .{});
    try writer.begin();

    try writer.setInt32(0, 1);
    try writer.setBytes(1, "hello");
    try writer.setDouble(2, 3.14);
    try writer.addRow();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    // Project only columns "b" (index 1) and "c" (index 2)
    var iter = written.reader.rowIteratorProjected(&.{ 1, 2 });
    defer iter.deinit();

    const row = (try iter.next()).?;
    try std.testing.expectEqual(@as(usize, 2), row.columnCount());

    const b_bytes = row.getColumn(0).?.asBytes().?;
    try std.testing.expectEqualStrings("hello", b_bytes);
    try std.testing.expectEqual(@as(?f64, 3.14), row.getColumn(1).?.asDouble());

    try std.testing.expectEqual(@as(?*const DynRow, null), try iter.next());
}

test "rowIterator on empty file returns null immediately" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    try writer.addColumn("x", parquet.TypeInfo.int32, .{});
    try writer.begin();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    var iter = written.reader.rowIterator();
    defer iter.deinit();

    try std.testing.expectEqual(@as(?*const DynRow, null), try iter.next());
}

test "round-trip required columns (DynamicWriter)" {
    const allocator = std.testing.allocator;
    const format = parquet.format;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    try writer.addColumn("id", TypeInfo.int32.asRequired(), .{});
    try writer.addColumn("name", TypeInfo.string.asRequired(), .{});
    try writer.addColumn("score", TypeInfo.float_, .{});
    try writer.begin();

    try writer.setInt32(0, 1);
    try writer.setBytes(1, "alice");
    try writer.setFloat(2, 1.5);
    try writer.addRow();

    try writer.setInt32(0, 2);
    try writer.setBytes(1, "bob");
    try writer.setNull(2);
    try writer.addRow();

    try writer.setInt32(0, 3);
    try writer.setBytes(1, "charlie");
    try writer.setFloat(2, 3.5);
    try writer.addRow();

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();

    // schema[0] is the root "schema" element; columns start at index 1
    try std.testing.expectEqual(format.RepetitionType.required, written.reader.metadata.schema[1].repetition_type.?);
    try std.testing.expectEqual(format.RepetitionType.required, written.reader.metadata.schema[2].repetition_type.?);
    try std.testing.expectEqual(format.RepetitionType.optional, written.reader.metadata.schema[3].repetition_type.?);

    const rows = try written.reader.readAllRows(0);
    defer helpers.freeRows(rows);

    try std.testing.expectEqual(@as(usize, 3), rows.len);

    try std.testing.expectEqual(@as(?i32, 1), rows[0].getColumn(0).?.asInt32());
    try std.testing.expectEqualStrings("alice", rows[0].getColumn(1).?.asBytes().?);
    try std.testing.expectApproxEqAbs(@as(f32, 1.5), rows[0].getColumn(2).?.asFloat().?, 0.01);

    try std.testing.expectEqual(@as(?i32, 2), rows[1].getColumn(0).?.asInt32());
    try std.testing.expectEqualStrings("bob", rows[1].getColumn(1).?.asBytes().?);
    try std.testing.expect(rows[1].getColumn(2).?.isNull());

    try std.testing.expectEqual(@as(?i32, 3), rows[2].getColumn(0).?.asInt32());
    try std.testing.expectEqualStrings("charlie", rows[2].getColumn(1).?.asBytes().?);
    try std.testing.expectApproxEqAbs(@as(f32, 3.5), rows[2].getColumn(2).?.asFloat().?, 0.01);
}

test "required column rejects setNull (DynamicWriter)" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    try writer.addColumn("id", TypeInfo.int32.asRequired(), .{});
    try writer.begin();

    const result = writer.setNull(0);
    try std.testing.expectError(error.InvalidArgument, result);
}

test "required column rejects unset addRow (DynamicWriter)" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    try writer.addColumn("id", TypeInfo.int32.asRequired(), .{});
    try writer.addColumn("name", TypeInfo.string, .{});
    try writer.begin();

    try writer.setBytes(1, "alice");
    const result = writer.addRow();
    try std.testing.expectError(error.InvalidArgument, result);
}

test "round-trip all-null optional UUID column with dictionary encoding (DynamicWriter)" {
    const values = [_]?*const [16]u8{ null, null, null };

    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();
    try writer.addColumn("id", TypeInfo.uuid, .{});
    try writer.begin();
    try helpers.addRows(&writer, .{&values});

    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();
    try helpers.expectColumns(&written.reader, .{&values});
}
