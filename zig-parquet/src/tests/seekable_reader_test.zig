//! Tests for SeekableReader interface and backends
//!
//! Verifies that FileReader returns what BufferReader returns.

const std = @import("std");
const io = std.testing.io;
const parquet = @import("../lib.zig");
const BufferReader = parquet.io.BufferReader;
const FileReader = parquet.io.FileReader;

test "BufferReader empty buffer" {
    const data: []const u8 = "";
    var buf_reader = BufferReader.init(data);
    const reader = buf_reader.reader();

    try std.testing.expectEqual(@as(u64, 0), reader.size());

    var buf: [10]u8 = undefined;
    const n = try reader.readAt(0, &buf);
    try std.testing.expectEqual(@as(usize, 0), n);
}

test "FileReader matches BufferReader" {
    // Write some data to a temp file, then verify FileReader and BufferReader
    // produce the same results for the same data
    var tmp_dir = std.testing.tmpDir(.{});
    defer tmp_dir.cleanup();

    const test_data = "The quick brown fox jumps over the lazy dog.";

    // Create file with data
    const file = try tmp_dir.dir.createFile(io, "match_test.bin", .{ .read = true });
    try file.writePositionalAll(io, test_data, 0);

    var file_reader = try FileReader.init(file, io);
    const freader = file_reader.reader();
    defer file.close(io);

    var buf_reader = BufferReader.init(test_data);
    const breader = buf_reader.reader();

    // Size should match
    try std.testing.expectEqual(breader.size(), freader.size());

    // Reads inside the data, up to its end and past it should match
    const offsets = [_]u64{ 0, 4, 10, 20, 40, 44, 100 };
    for (offsets) |offset| {
        var fbuf: [10]u8 = undefined;
        var bbuf: [10]u8 = undefined;

        const fn_read = try freader.readAt(offset, &fbuf);
        const bn_read = try breader.readAt(offset, &bbuf);

        try std.testing.expectEqual(bn_read, fn_read);
        try std.testing.expectEqualSlices(u8, bbuf[0..bn_read], fbuf[0..fn_read]);
        try std.testing.expectEqualSlices(u8, test_data[@min(offset, test_data.len)..][0..bn_read], bbuf[0..bn_read]);
    }
}
