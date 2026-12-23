//! Codec inputs that need more than a round trip of small text: streams whose Huffman trees
//! exceed the format's depth limit, windows smaller than the output, large pages, and streams
//! that hold more bytes than the page declares.

const std = @import("std");
const build_options = @import("build_options");
const format = @import("../core/format.zig");
const test_util = @import("../core/test_util.zig");
const compress = @import("../core/compress/mod.zig");
const c_brotli = if (build_options.enable_brotli) @import("c_brotli") else struct {};

const allocator = std.testing.allocator;
const codecs = [_]format.CompressionCodec{ .zstd, .gzip, .snappy, .lz4_raw, .brotli };

fn expectRoundTrip(codec: format.CompressionCodec, data: []const u8) !void {
    const packed_data = try compress.compress(allocator, data, codec);
    defer allocator.free(packed_data);
    const out = try compress.decompress(allocator, packed_data, codec, data.len);
    defer allocator.free(out);
    try std.testing.expectEqualSlices(u8, data, out);
    if (codec != .gzip or !build_options.enable_gzip) return;
    // The C decoder also checks that the Zig encoder's codes are complete.
    const c_gzip = @import("../core/compress/c_gzip.zig");
    const from_c = try c_gzip.decompress(allocator, packed_data, data.len);
    defer allocator.free(from_c);
    try std.testing.expectEqualSlices(u8, data, from_c);
}

test "codecs round-trip symbol counts that grow like the Fibonacci numbers" {
    // An unlimited Huffman code for these counts is 23 bits deep; deflate allows 15.
    var data: std.ArrayList(u8) = .empty;
    defer data.deinit(allocator);
    var a: usize = 1;
    var b: usize = 1;
    for (0..24) |symbol| {
        try data.appendNTimes(allocator, @intCast(symbol * 7), a);
        const next = a + b;
        a = b;
        b = next;
    }
    var prng = std.Random.DefaultPrng.init(1);
    prng.random().shuffle(u8, data.items);
    for (codecs) |codec| if (test_util.codecBuilt(codec)) try expectRoundTrip(codec, data.items);
}

test "codecs round-trip skewed random data" {
    var prng = std.Random.DefaultPrng.init(2);
    const random = prng.random();
    const buf = try allocator.alloc(u8, 6000);
    defer allocator.free(buf);
    for (0..300) |_| {
        const data = buf[0..random.uintLessThan(usize, buf.len)];
        const skew = random.uintLessThan(u4, 9);
        for (data) |*byte| byte.* = random.int(u8) >> @intCast(@min(7, random.uintAtMost(u4, skew)));
        for (codecs) |codec| if (test_util.codecBuilt(codec)) try expectRoundTrip(codec, data);
    }
}

test "codecs round-trip a page larger than 8 MiB" {
    const data = try allocator.alloc(u8, 9 * 1024 * 1024);
    defer allocator.free(data);
    for (data, 0..) |*byte, i| byte.* = @truncate(i / 1000);
    for (codecs) |codec| if (test_util.codecBuilt(codec)) try expectRoundTrip(codec, data);
}

test "codecs round-trip a page of zeros" {
    const data = try allocator.alloc(u8, 16 * 1024 * 1024);
    defer allocator.free(data);
    @memset(data, 0);
    for (codecs) |codec| if (test_util.codecBuilt(codec)) try expectRoundTrip(codec, data);
}

test "decompress refuses data that holds more bytes than declared" {
    const data = "The declared size of a page is the size of its data.";
    for (codecs) |codec| {
        if (!test_util.codecBuilt(codec)) continue;
        const packed_data = try compress.compress(allocator, data, codec);
        defer allocator.free(packed_data);
        try std.testing.expectError(error.DecompressionError, compress.decompress(allocator, packed_data, codec, data.len - 1));
    }
}

test "gzip refuses data that does not match its checksum" {
    if (!build_options.supports_gzip) return;
    const data = "gzip stores a CRC-32 of the data after it";
    const packed_data = try compress.compress(allocator, data, .gzip);
    defer allocator.free(packed_data);
    packed_data[packed_data.len - 8] ^= 1;
    try std.testing.expectError(error.DecompressionError, compress.decompress(allocator, packed_data, .gzip, data.len));
}

test "zstd refuses data that does not match its checksum" {
    if (!build_options.supports_zstd) return;
    // Two frames made with `zstd --check`, which ends each with a checksum, and between them a
    // skippable frame of 3 bytes.
    const first = "\x28\xb5\x2f\xfd\x04\x58\x59\x00\x00first frame\xcc\x22\x69\x2b";
    const skipped = "\x50\x2a\x4d\x18\x03\x00\x00\x00abc";
    const second = "\x28\xb5\x2f\xfd\x04\x58\x31\x00\x00second\x37\x00\x5e\x4d";
    const plain = "first framesecond";
    var frames = (first ++ skipped ++ second).*;
    const out = try compress.decompress(allocator, &frames, .zstd, plain.len);
    defer allocator.free(out);
    try std.testing.expectEqualStrings(plain, out);
    for ([_]usize{ first.len - 1, frames.len - 1 }) |checksum_byte| {
        frames[checksum_byte] ^= 1;
        defer frames[checksum_byte] ^= 1;
        try std.testing.expectError(error.DecompressionError, compress.decompress(allocator, &frames, .zstd, plain.len));
    }
}

test "brotli reads every window size and quality of the C encoder" {
    if (!build_options.enable_brotli or !build_options.enable_zig_brotli) return;
    // Words of brotli's static dictionary, some with letters outside ASCII, after more bytes
    // than the smallest windows hold.
    const words = [_][]const u8{
        " the ",       "government", "University",  "international", "Although", "background",
        "español",
        "Русский",
        "العربية",
        "Português",
        "information", "DOCUMENT",   "http://www.",
        "ИНФОРМАЦИИ",
        "информации",
        "description", "Copyright",
        "которые",
        "КОТОРЫЕ",
        "Которые",
        "Ünique",
    };
    var data: std.ArrayList(u8) = .empty;
    defer data.deinit(allocator);
    var prng = std.Random.DefaultPrng.init(3);
    const random = prng.random();
    while (data.items.len < 60_000) {
        try data.appendSlice(allocator, words[random.uintLessThan(usize, words.len)]);
        for (0..random.uintLessThan(usize, 6)) |_| try data.append(allocator, random.int(u8));
    }
    const buf = try allocator.alloc(u8, 200_000);
    defer allocator.free(buf);
    for (10..23) |window| for ([_]c_int{ 0, 1, 2, 5, 9, 11 }) |quality| for ([_]usize{ 100, 3000, data.items.len }) |len| {
        var size: usize = buf.len;
        try std.testing.expectEqual(c_brotli.BROTLI_TRUE, c_brotli.BrotliEncoderCompress(
            quality,
            @intCast(window),
            c_brotli.BROTLI_MODE_GENERIC,
            len,
            data.items.ptr,
            &size,
            buf.ptr,
        ));
        const out = compress.zig_brotli.decompress(allocator, buf[0..size], len) catch |e| {
            std.debug.print("window {d}, quality {d}, {d} bytes\n", .{ window, quality, len });
            return e;
        };
        defer allocator.free(out);
        try std.testing.expectEqualSlices(u8, data.items[0..len], out);
    };
}
