//! The footer and statistics options of the typed `Writer`: `statistics_max_bytes`,
//! `page_index_columns`, `key_value_metadata` and `schema_name`. Each test writes a file and
//! reads its footer back with DynamicReader.

const std = @import("std");
const parquet = @import("../lib.zig");
const format = parquet.format;
const Optional = parquet.Optional;
const ColumnDef = parquet.ColumnDef;

const columns = [_]ColumnDef{
    .{ .name = "id", .type_ = .int64 },
    .{ .name = "name", .type_ = .byte_array, .optional = true },
    .{ .name = "digest", .type_ = .fixed_len_byte_array, .type_length = 8 },
};

const Options = struct {
    statistics_max_bytes: ?usize = null,
    page_index_columns: ?[]const []const u8 = null,
    key_value_metadata: ?[]const format.KeyValue = null,
    schema_name: ?[]const u8 = null,
};

/// Three rows: names "a", null, "bbbbb"; digests "00000000" and "11111111".
fn writeFile(allocator: std.mem.Allocator, options: Options) ![]u8 {
    var writer = try parquet.writeToBuffer(allocator, &columns);
    defer writer.deinit();
    writer.max_page_size = 8;
    writer.write_page_index = true;
    writer.page_index_columns = options.page_index_columns;
    writer.statistics_max_bytes = options.statistics_max_bytes;
    writer.key_value_metadata = options.key_value_metadata;
    if (options.schema_name) |name| writer.schema_name = name;
    try writer.writeColumnOptional(i64, 0, &.{ .{ .value = 1 }, .{ .value = 2 }, .{ .value = 3 } });
    try writer.writeColumnOptional([]const u8, 1, &.{ .{ .value = "a" }, .null_value, .{ .value = "bbbbb" } });
    try writer.writeColumnFixedByteArrayOptional(2, &.{ .{ .value = "00000000" }, .{ .value = "11111111" }, .{ .value = "11111111" } });
    try writer.close();
    return writer.toOwnedSlice();
}

fn statsOf(reader: *const parquet.DynamicReader, column: usize) format.Statistics {
    return reader.metadata.row_groups[0].columns[column].meta_data.?.statistics.?;
}

test "writer options: statistics_max_bytes omits each byte-array min and max longer than the limit" {
    const allocator = std.testing.allocator;
    const bytes = try writeFile(allocator, .{ .statistics_max_bytes = 4 });
    defer allocator.free(bytes);
    var reader = try parquet.openBufferDynamic(allocator, bytes, .{});
    defer reader.deinit();

    // "a" fits, "bbbbb" does not; the null count stays.
    const name = statsOf(&reader, 1);
    try std.testing.expectEqualStrings("a", name.min_value.?);
    try std.testing.expectEqual(@as(?[]const u8, null), name.max_value);
    try std.testing.expectEqual(@as(?[]const u8, null), name.max);
    try std.testing.expectEqual(@as(?i64, 1), name.null_count);
    // Both 8-byte digests are over the limit.
    const digest = statsOf(&reader, 2);
    try std.testing.expectEqual(@as(?[]const u8, null), digest.min_value);
    try std.testing.expectEqual(@as(?[]const u8, null), digest.max_value);
    try std.testing.expectEqual(@as(?[]const u8, null), digest.min);
    try std.testing.expectEqual(@as(?[]const u8, null), digest.max);
    // An INT64 min and max is kept whatever the limit.
    const id = statsOf(&reader, 0);
    try std.testing.expect(id.min_value != null and id.max_value != null);
}

test "writer options: statistics_max_bytes keeps a min or max of exactly the limit, and null keeps all" {
    const allocator = std.testing.allocator;
    for ([_]?usize{ 8, null }) |limit| {
        const bytes = try writeFile(allocator, .{ .statistics_max_bytes = limit });
        defer allocator.free(bytes);
        var reader = try parquet.openBufferDynamic(allocator, bytes, .{});
        defer reader.deinit();
        try std.testing.expectEqualStrings("bbbbb", statsOf(&reader, 1).max_value.?);
        try std.testing.expectEqualStrings("00000000", statsOf(&reader, 2).min_value.?);
        try std.testing.expectEqualStrings("11111111", statsOf(&reader, 2).max_value.?);
    }
}

test "writer options: page_index_columns indexes the named columns only" {
    const allocator = std.testing.allocator;
    const bytes = try writeFile(allocator, .{ .page_index_columns = &.{ "id", "digest" } });
    defer allocator.free(bytes);
    var reader = try parquet.openBufferDynamic(allocator, bytes, .{});
    defer reader.deinit();
    const chunks = reader.metadata.row_groups[0].columns;
    for (chunks, [_]bool{ true, false, true }) |chunk, indexed| {
        try std.testing.expectEqual(indexed, chunk.offset_index_offset != null);
        try std.testing.expectEqual(indexed, chunk.column_index_offset != null);
    }
    var pir = parquet.PageIndexReader.init(allocator, reader.getSource());
    var oi = (try pir.readOffsetIndex(&chunks[0])) orelse return error.TestExpectedOffsetIndex;
    defer oi.deinit(allocator);
    try std.testing.expect(oi.page_locations.len >= 2);
    const rows = try reader.readAllRows(0);
    defer {
        for (rows) |row| row.deinit();
        allocator.free(rows);
    }
    try std.testing.expectEqual(@as(usize, 3), rows.len);
}

test "writer options: page_index_columns null indexes every column" {
    const allocator = std.testing.allocator;
    const bytes = try writeFile(allocator, .{});
    defer allocator.free(bytes);
    var reader = try parquet.openBufferDynamic(allocator, bytes, .{});
    defer reader.deinit();
    for (reader.metadata.row_groups[0].columns) |chunk| try std.testing.expect(chunk.offset_index_offset != null);
}

test "writer options: key_value_metadata and schema_name reach the footer" {
    const allocator = std.testing.allocator;
    const pairs = [_]format.KeyValue{ .{ .key = "k1", .value = "v1" }, .{ .key = "k2", .value = null } };
    const bytes = try writeFile(allocator, .{ .key_value_metadata = &pairs, .schema_name = "root_name" });
    defer allocator.free(bytes);
    var reader = try parquet.openBufferDynamic(allocator, bytes, .{});
    defer reader.deinit();
    const kvs = reader.metadata.key_value_metadata.?;
    try std.testing.expectEqual(@as(usize, 2), kvs.len);
    try std.testing.expectEqualStrings("k1", kvs[0].key);
    try std.testing.expectEqualStrings("v1", kvs[0].value.?);
    try std.testing.expectEqualStrings("k2", kvs[1].key);
    try std.testing.expectEqual(@as(?[]const u8, null), kvs[1].value);
    try std.testing.expectEqualStrings("root_name", reader.metadata.schema[0].name);
}

test "writer options: the defaults write no key-value pairs and the root name schema" {
    const allocator = std.testing.allocator;
    const bytes = try writeFile(allocator, .{});
    defer allocator.free(bytes);
    var reader = try parquet.openBufferDynamic(allocator, bytes, .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(?[]format.KeyValue, null), reader.metadata.key_value_metadata);
    try std.testing.expectEqualStrings("schema", reader.metadata.schema[0].name);
}

test "writer options: the properties of a path apply to a flat column of a DynamicWriter" {
    if (!@import("build_options").supports_zstd) return;
    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();
    try writer.addColumn("s", parquet.TypeInfo.string, .{});
    try writer.setPathProperties("s", .{ .compression = .zstd });
    try writer.begin();
    try writer.setBytes(0, "a");
    try writer.addRow();
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer std.testing.allocator.free(bytes);

    var reader = try parquet.openBufferDynamic(std.testing.allocator, bytes, .{});
    defer reader.deinit();
    try std.testing.expectEqual(format.CompressionCodec.zstd, reader.metadata.row_groups[0].columns[0].meta_data.?.codec);
}

test "writer options: a DynamicWriter refuses an encoding that does not fit, where it is set" {
    const allocator = std.testing.allocator;
    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();
    const unsupported = error.UnsupportedEncoding;

    try std.testing.expectError(unsupported, writer.addColumn("b", .bool_, .{ .encoding = .rle_dictionary }));
    try std.testing.expectError(unsupported, writer.addColumn("f", .uuid, .{ .encoding = .rle_dictionary }));
    try std.testing.expectError(unsupported, writer.addColumn("s", .string, .{ .encoding = .delta_binary_packed }));

    const int = try writer.allocSchemaNode(.{ .int32 = .{} });
    const string = try writer.allocSchemaNode(.{ .byte_array = .{} });
    const fields = try writer.allocSchemaFields(2);
    fields[0] = .{ .name = "i", .node = int };
    fields[1] = .{ .name = "s", .node = string };
    const record = try writer.allocSchemaNode(.{ .struct_ = .{ .fields = fields } });
    // A column's encoding is for every leaf.
    try std.testing.expectError(unsupported, writer.addColumnNested("n", record, .{ .encoding = .delta_binary_packed }));

    // A path that has its column already.
    try writer.addColumnNested("n", record, .{});
    try std.testing.expectError(unsupported, writer.setPathProperties("n.i", .{ .encoding = .delta_byte_array }));
    try std.testing.expectError(unsupported, writer.setPathProperties("n.s", .{ .encoding = .byte_stream_split }));
    // A path that gets its column later.
    try writer.setPathProperties("later", .{ .encoding = .delta_byte_array });
    try std.testing.expectError(unsupported, writer.addColumn("later", .int32, .{}));
    try writer.addColumn("later", .string, .{});
    // An encoding that fits no type is refused for any path.
    try std.testing.expectError(unsupported, writer.setPathProperties("nowhere", .{ .encoding = .bit_packed }));
}

test "writer options: rle_dictionary asks for a dictionary also with dictionaries off" {
    const allocator = std.testing.allocator;
    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();
    writer.setUseDictionary(false);
    try writer.setIntEncoding(.rle_dictionary);
    try writer.addColumn("int_setting", .int32, .{});
    try writer.addColumn("column", .string, .{ .encoding = .rle_dictionary });
    try writer.addColumnNested("path", try writer.allocSchemaNode(.{ .double = .{} }), .{});
    try writer.setPathProperties("path", .{ .encoding = .rle_dictionary });
    try writer.begin();
    try writer.setInt32(0, 1);
    try writer.setBytes(1, "a");
    try writer.setValue(2, .{ .double_val = 2 });
    try writer.addRow();
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer allocator.free(bytes);
    var reader = try parquet.openBufferDynamic(allocator, bytes, .{});
    defer reader.deinit();
    for (reader.metadata.row_groups[0].columns) |chunk| {
        try expectEncoding(chunk, .rle_dictionary);
        try std.testing.expect(chunk.meta_data.?.dictionary_page_offset != null);
    }
}

fn expectEncoding(chunk: format.ColumnChunk, encoding: format.Encoding) !void {
    try std.testing.expect(std.mem.indexOfScalar(format.Encoding, chunk.meta_data.?.encodings, encoding) != null);
}

test "writer options: the typed Writer refuses a value_encoding that does not fit" {
    const refused = [_]ColumnDef{
        .{ .name = "s", .type_ = .byte_array, .value_encoding = .delta_binary_packed },
        .{ .name = "f", .type_ = .fixed_len_byte_array, .type_length = 4, .value_encoding = .rle_dictionary },
        .{ .name = "b", .type_ = .boolean, .is_list = true, .value_encoding = .byte_stream_split },
    };
    for (refused) |column| {
        try std.testing.expectError(error.UnsupportedEncoding, parquet.writeToBuffer(std.testing.allocator, &.{column}));
    }
}

test "writer options: value_encoding applies to the leaves of list, struct and map columns" {
    const allocator = std.testing.allocator;
    var list = ColumnDef.listInt64("list", true);
    list.value_encoding = .delta_binary_packed;
    var struct_ = ColumnDef.struct_("struct", &.{.{ .name = "a", .type_ = .int32 }}, true);
    struct_.value_encoding = .delta_binary_packed;
    var map = ColumnDef.map("map", .int32, .int64, true);
    map.value_encoding = .rle_dictionary;
    var writer = try parquet.writeToBuffer(allocator, &.{ .{ .name = "flat", .type_ = .int64, .value_encoding = .delta_binary_packed }, list, struct_, map });
    defer writer.deinit();
    try writer.writeColumn(i64, 0, &.{1});
    try writer.writeListColumn(i64, 1, &.{.{ .value = &.{.{ .value = 1 }} }});
    try writer.writeStructField(i32, 2, 0, &.{1}, &.{false});
    try writer.writeMapColumn(i32, i64, 3, &.{.{ .value = &.{.{ .key = 1, .value = .{ .value = 2 } }} }});
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer allocator.free(bytes);
    var reader = try parquet.openBufferDynamic(allocator, bytes, .{});
    defer reader.deinit();
    const chunks = reader.metadata.row_groups[0].columns;
    for (chunks[0..3]) |chunk| try expectEncoding(chunk, .delta_binary_packed);
    for (chunks[3..]) |chunk| try expectEncoding(chunk, .rle_dictionary);
}

const Properties = parquet.internals.writer.ColumnProperties;

test "writer options: the most specific properties decide whether there is a dictionary" {
    const Case = struct { setting: format.Encoding = .plain, column: Properties = .{}, path: Properties = .{}, want: format.Encoding };
    const cases = [_]Case{
        .{ .setting = .rle_dictionary, .column = .{ .use_dictionary = false }, .want = .plain },
        .{ .column = .{ .encoding = .rle_dictionary }, .path = .{ .use_dictionary = false }, .want = .plain },
        .{ .column = .{ .encoding = .plain }, .path = .{ .use_dictionary = true }, .want = .rle_dictionary },
        // Without a dictionary, the column's encoding still holds.
        .{ .column = .{ .encoding = .delta_binary_packed }, .path = .{ .use_dictionary = false }, .want = .delta_binary_packed },
        .{ .column = .{ .use_dictionary = true }, .path = .{ .encoding = .plain }, .want = .plain },
        // Within one set of properties, the encoding decides.
        .{ .column = .{ .encoding = .rle_dictionary, .use_dictionary = false }, .want = .rle_dictionary },
        .{ .column = .{ .encoding = .plain, .use_dictionary = true }, .want = .plain },
    };
    const allocator = std.testing.allocator;
    for (cases) |case| {
        var writer = try parquet.createBufferDynamic(allocator);
        defer writer.deinit();
        try writer.setIntEncoding(case.setting);
        try writer.addColumn("a", .int32, case.column);
        try writer.setPathProperties("a", case.path);
        try writer.begin();
        try writer.setInt32(0, 1);
        try writer.addRow();
        try writer.close();
        const bytes = try writer.toOwnedSlice();
        defer allocator.free(bytes);
        var reader = try parquet.openBufferDynamic(allocator, bytes, .{});
        defer reader.deinit();
        const chunk = reader.metadata.row_groups[0].columns[0];
        try expectEncoding(chunk, case.want);
        try std.testing.expectEqual(case.want == .rle_dictionary, chunk.meta_data.?.dictionary_page_offset != null);
    }
}

test "writer options: a dictionary beyond its limit gives way to the int and float encodings" {
    const allocator = std.testing.allocator;
    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();
    try writer.setIntEncoding(.delta_binary_packed);
    try writer.setFloatEncoding(.byte_stream_split);
    writer.setDictionarySizeLimit(8);
    try writer.addColumn("int", .int32, .{});
    try writer.addColumn("float", .float_, .{});
    try writer.addColumnNested("nested_int", try writer.allocSchemaNode(.{ .int32 = .{} }), .{});
    try writer.addColumnNested("nested_float", try writer.allocSchemaNode(.{ .float = .{} }), .{});
    try writer.addColumn("own", .int64, .{ .encoding = .delta_binary_packed });
    try writer.setPathProperties("own", .{ .use_dictionary = true });
    try writer.begin();
    for (0..10) |i| {
        const number: i32 = @intCast(i);
        try writer.setInt32(0, number);
        try writer.setFloat(1, @floatFromInt(i));
        try writer.setValue(2, .{ .int32_val = number });
        try writer.setValue(3, .{ .float_val = @floatFromInt(i) });
        try writer.setInt64(4, number);
        try writer.addRow();
    }
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer allocator.free(bytes);
    var reader = try parquet.openBufferDynamic(allocator, bytes, .{});
    defer reader.deinit();
    const chunks = reader.metadata.row_groups[0].columns;
    for (chunks[0..4], 0..) |chunk, i| {
        try expectEncoding(chunk, if (i % 2 == 0) .delta_binary_packed else .byte_stream_split);
    }
    // A column's own encoding is also what its path's dictionary gives way to.
    try expectEncoding(chunks[4], .delta_binary_packed);
    for (chunks) |chunk| try std.testing.expectEqual(null, chunk.meta_data.?.dictionary_page_offset);
}

test "writer options: a null in a required column is refused in every encoding, and the column can be written again" {
    const allocator = std.testing.allocator;
    const Encodings = []const format.Encoding;
    const int_encodings: Encodings = &.{ .plain, .rle_dictionary, .delta_binary_packed, .byte_stream_split };
    const bytes_encodings: Encodings = &.{ .plain, .rle_dictionary, .delta_length_byte_array, .delta_byte_array };

    for (int_encodings, bytes_encodings) |int_encoding, bytes_encoding| {
        var writer = try parquet.writeToBuffer(allocator, &.{
            .{ .name = "int", .type_ = .int32, .value_encoding = int_encoding },
            .{ .name = "bytes", .type_ = .byte_array, .value_encoding = bytes_encoding },
        });
        defer writer.deinit();
        const refused = error.NullInRequiredColumn;
        try std.testing.expectError(refused, writer.writeColumnOptional(i32, 0, &.{ .{ .value = 1 }, .null_value, .{ .value = 2 } }));
        try std.testing.expectError(refused, writer.writeColumnOptional([]const u8, 1, &.{ .{ .value = "a" }, .null_value, .{ .value = "b" } }));
        try writer.writeColumn(i32, 0, &.{ 1, 2, 1 });
        try writer.writeColumn([]const u8, 1, &.{ "a", "b", "a" });
        try writer.close();
        const bytes = try writer.toOwnedSlice();
        defer allocator.free(bytes);

        var reader = try parquet.openBufferDynamic(allocator, bytes, .{});
        defer reader.deinit();
        const rows = try reader.readAllRows(0);
        defer {
            for (rows) |row| row.deinit();
            allocator.free(rows);
        }
        try std.testing.expectEqual(3, rows.len);
        for (rows, [_]i32{ 1, 2, 1 }, [_][]const u8{ "a", "b", "a" }) |row, int, text| {
            try std.testing.expectEqual(int, row.values[0].asInt32().?);
            try std.testing.expectEqualStrings(text, row.values[1].asBytes().?);
        }
    }
}
