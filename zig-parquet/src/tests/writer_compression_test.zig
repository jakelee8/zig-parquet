//! Compression round-trip tests for the Parquet writer
//!
//! The round trip of every codec is in roundtrip_test.zig.

const std = @import("std");
const parquet = @import("../lib.zig");
const helpers = @import("write_helpers.zig");
const build_options = @import("build_options");

test "round-trip mixed compression (zstd and uncompressed)" {
    if (!build_options.supports_zstd) return;
    const columns = [_]parquet.ColumnDef{
        .{ .name = "compressed_col", .type_ = .int64, .optional = false, .codec = .zstd },
        .{ .name = "uncompressed_col", .type_ = .int32, .optional = false, .codec = .uncompressed },
    };
    const data = .{ &[_]i64{ 100, 200, 300 }, &[_]i32{ 1, 2, 3 } };

    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();
    try tmp.writeColumns(&columns, data);

    var reader = try tmp.openReader();
    defer reader.deinit();
    try std.testing.expectEqual(@as(i64, 3), reader.metadata.num_rows);
    for (columns, reader.metadata.row_groups[0].columns) |column, chunk| {
        try std.testing.expectEqual(column.codec, chunk.meta_data.?.codec);
    }
    try helpers.expectColumns(&reader, data);
}
