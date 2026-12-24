//! Compression round-trip tests for the Parquet writer
//!
//! Tests write files using various compression codecs and read them back
//! to verify correctness.

const std = @import("std");
const parquet = @import("../lib.zig");
const helpers = @import("write_helpers.zig");
const build_options = @import("build_options");

test "compression codec in ColumnDef" {
    // Verify that codec field exists and defaults to uncompressed
    const col1 = parquet.ColumnDef{
        .name = "test",
        .type_ = .int64,
    };
    try std.testing.expectEqual(parquet.format.CompressionCodec.uncompressed, col1.codec);

    // Verify codec can be set explicitly
    const col2 = parquet.ColumnDef{
        .name = "test",
        .type_ = .int64,
        .codec = .zstd,
    };
    try std.testing.expectEqual(parquet.format.CompressionCodec.zstd, col2.codec);

    // Verify convenience constructors default to uncompressed
    const string_col = parquet.ColumnDef.string("name", false);
    try std.testing.expectEqual(parquet.format.CompressionCodec.uncompressed, string_col.codec);
}

/// Writes `data` to `columns`, expects each column chunk to name the codec of its column, and
/// reads the data back.
fn expectRoundTrip(columns: []const parquet.ColumnDef, data: anytype) !void {
    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();
    try tmp.writeColumns(columns, data);

    var reader = try tmp.openReader();
    defer reader.deinit();
    try std.testing.expectEqual(@as(i64, @intCast(data[0].len)), reader.metadata.num_rows);
    for (columns, reader.metadata.row_groups[0].columns) |column, chunk| {
        try std.testing.expectEqual(column.codec, chunk.meta_data.?.codec);
    }
    try helpers.expectColumns(&reader, data);
}

fn expectInt64RoundTrip(codec: parquet.format.CompressionCodec) !void {
    try expectRoundTrip(
        &.{.{ .name = "id", .type_ = .int64, .optional = false, .codec = codec }},
        .{&[_]i64{ 1, 2, 3, 4, 5, 100, -50, 0, 999999, -123456 }},
    );
}

fn expectStringRoundTrip(codec: parquet.format.CompressionCodec) !void {
    var column = parquet.ColumnDef.string("name", false);
    column.codec = codec;
    try expectRoundTrip(&.{column}, .{&[_][]const u8{ "hello", "world", "test", "compression", "parquet" }});
}

test "round-trip with zstd compression" {
    if (!build_options.supports_zstd) return;
    try expectInt64RoundTrip(.zstd);
}

test "round-trip zstd compression with byte arrays" {
    if (!build_options.supports_zstd) return;
    try expectStringRoundTrip(.zstd);
}

test "round-trip mixed compression (zstd and uncompressed)" {
    if (!build_options.supports_zstd) return;
    try expectRoundTrip(&.{
        .{ .name = "compressed_col", .type_ = .int64, .optional = false, .codec = .zstd },
        .{ .name = "uncompressed_col", .type_ = .int32, .optional = false, .codec = .uncompressed },
    }, .{ &[_]i64{ 100, 200, 300 }, &[_]i32{ 1, 2, 3 } });
}

test "round-trip with gzip compression" {
    if (!build_options.supports_gzip) return;
    try expectInt64RoundTrip(.gzip);
}

test "round-trip gzip compression with byte arrays" {
    if (!build_options.supports_gzip) return;
    try expectStringRoundTrip(.gzip);
}

test "round-trip with snappy compression" {
    if (!build_options.supports_snappy) return;
    try expectInt64RoundTrip(.snappy);
}

test "round-trip snappy compression with byte arrays" {
    if (!build_options.supports_snappy) return;
    try expectStringRoundTrip(.snappy);
}

test "round-trip with lz4_raw compression" {
    if (!build_options.supports_lz4) return;
    try expectInt64RoundTrip(.lz4_raw);
}

test "round-trip lz4_raw compression with byte arrays" {
    if (!build_options.supports_lz4) return;
    try expectStringRoundTrip(.lz4_raw);
}

test "round-trip with brotli compression" {
    if (!build_options.supports_brotli) return;
    try expectInt64RoundTrip(.brotli);
}

test "round-trip brotli compression with byte arrays" {
    if (!build_options.supports_brotli) return;
    try expectStringRoundTrip(.brotli);
}
