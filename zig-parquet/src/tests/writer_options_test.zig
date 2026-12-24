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
