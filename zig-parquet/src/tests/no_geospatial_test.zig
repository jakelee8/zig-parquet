//! The writer built with `enable_geospatial` off (build.zig runs this file over that build alone): a GEOMETRY column is written and read
//! back, and the footer holds no GeoParquet pair.

const std = @import("std");
const parquet = @import("parquet");

test "no geospatial: a geometry column is written, and the footer holds no geo pair" {
    const allocator = std.testing.allocator;
    const columns = [_]parquet.ColumnDef{
        .{ .name = "id", .type_ = .int64 },
        .{ .name = "shape", .type_ = .byte_array, .optional = true, .logical_type = .{ .geometry = .{} } },
    };
    var writer = try parquet.writeToBuffer(allocator, &columns);
    defer writer.deinit();
    writer.key_value_metadata = &.{.{ .key = "k", .value = "v" }};
    // WKB of POINT(1 2), little-endian.
    const point = "\x01\x01\x00\x00\x00" ++ "\x00\x00\x00\x00\x00\x00\xf0\x3f" ++ "\x00\x00\x00\x00\x00\x00\x00\x40";
    try writer.writeColumnOptional(i64, 0, &.{ .{ .value = 1 }, .{ .value = 2 } });
    try writer.writeColumnOptional([]const u8, 1, &.{ .{ .value = point }, .null_value });
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer allocator.free(bytes);

    var reader = try parquet.openBufferDynamic(allocator, bytes, .{});
    defer reader.deinit();
    const kvs = reader.metadata.key_value_metadata.?;
    try std.testing.expectEqual(@as(usize, 1), kvs.len);
    try std.testing.expectEqualStrings("k", kvs[0].key);
    const stats = reader.metadata.row_groups[0].columns[1].meta_data.?.statistics.?;
    try std.testing.expectEqual(@as(?i64, 1), stats.null_count);
    const rows = try reader.readAllRows(0);
    defer {
        for (rows) |row| row.deinit();
        allocator.free(rows);
    }
    try std.testing.expectEqual(@as(usize, 2), rows.len);
}
