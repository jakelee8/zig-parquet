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
    for (codecs) |codec| if (compress.isSupported(codec)) try expectRoundTrip(codec, data.items);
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
        for (codecs) |codec| if (compress.isSupported(codec)) try expectRoundTrip(codec, data);
    }
}

test "codecs round-trip a page larger than 8 MiB" {
    const data = try allocator.alloc(u8, 9 * 1024 * 1024);
    defer allocator.free(data);
    for (data, 0..) |*byte, i| byte.* = @truncate(i / 1000);
    for (codecs) |codec| if (compress.isSupported(codec)) try expectRoundTrip(codec, data);
}

test "codecs round-trip a page of zeros" {
    // Zeros compress more than 1000 times, at any size from a few MiB.
    const data = try allocator.alloc(u8, 4 * 1024 * 1024);
    defer allocator.free(data);
    @memset(data, 0);
    for (codecs) |codec| if (compress.isSupported(codec)) try expectRoundTrip(codec, data);
}

test "decompress refuses data that holds more bytes than declared" {
    const sentence = "The declared size of a page is the size of its data.";
    // Text that compresses, in one block and in several, and too short to compress.
    for ([_][]const u8{ sentence, test_util.repeatString(100, sentence), test_util.repeatString(8000, sentence) }) |data| {
        for (codecs) |codec| {
            if (!compress.isSupported(codec)) continue;
            const packed_data = try compress.compress(allocator, data, codec);
            defer allocator.free(packed_data);
            for ([_]usize{ data.len - 1, data.len - 2, data.len - 8, data.len / 2, 0 }) |declared| {
                try std.testing.expectError(error.DecompressionError, compress.decompress(allocator, packed_data, codec, declared));
            }
        }
    }
}

test "a zstd block of long literal runs does not grow the output past one block" {
    if (!build_options.enable_zig_zstd) return;
    // A compressed block whose literals section repeats one byte 2^20-1 times.
    const frame = "\x28\xb5\x2f\xfd\x00\x38\x2d\x00\x00\xfd\xff\xff\x78\x00";
    var counting = std.testing.FailingAllocator.init(allocator, .{});
    try std.testing.expectError(error.DecompressionError, compress.decompress(counting.allocator(), frame, .zstd, 10));
    try std.testing.expect(counting.allocated_bytes <= 10 + 128 * 1024);
}

test "gzip counts the data of every member against the declared size" {
    if (!build_options.supports_gzip) return;
    const data = "a page of two members";
    const first = try compress.compress(allocator, data, .gzip);
    defer allocator.free(first);
    const empty = try compress.compress(allocator, "", .gzip);
    defer allocator.free(empty);

    const two = try std.mem.concat(allocator, u8, &.{ first, first });
    defer allocator.free(two);
    try std.testing.expectError(error.DecompressionError, compress.decompress(allocator, two, .gzip, data.len));

    for ([_][]const []const u8{ &.{ first, empty }, &.{ empty, first } }) |members| {
        const joined = try std.mem.concat(allocator, u8, members);
        defer allocator.free(joined);
        const out = try compress.decompress(allocator, joined, .gzip, data.len);
        defer allocator.free(out);
        try std.testing.expectEqualStrings(data, out);
    }
}

fn roundTripOnce(a: std.mem.Allocator, codec: format.CompressionCodec, data: []const u8) !void {
    const packed_data = try compress.compress(a, data, codec);
    defer a.free(packed_data);
    const out = try compress.decompress(a, packed_data, codec, data.len);
    defer a.free(out);
}

test "an allocation failure in a codec leaks nothing" {
    const data = test_util.repeatString(200, "columns of one page, again and again; ");
    for (codecs) |codec| {
        if (!compress.isSupported(codec)) continue;
        try std.testing.checkAllAllocationFailures(allocator, roundTripOnce, .{ codec, data });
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
    // skippable frame of 5 bytes. Its size, where a frame has its header descriptor, has the bit
    // of the checksum flag.
    const first = "\x28\xb5\x2f\xfd\x04\x58\x59\x00\x00first frame\xcc\x22\x69\x2b";
    const skipped = "\x50\x2a\x4d\x18\x05\x00\x00\x00abcde";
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

/// The bits of a brotli stream, filled from the lowest bit of each byte (RFC 7932).
const Bits = struct {
    buf: [64]u8 = @splat(0),
    len: usize = 0,

    fn put(self: *Bits, value: usize, count: usize) void {
        for (0..count) |i| {
            self.buf[self.len / 8] |= @as(u8, @intCast((value >> @intCast(i)) & 1)) << @intCast(self.len % 8);
            self.len += 1;
        }
    }

    /// The start of a stream with a 64 KiB window and one meta-block, of `size` bytes.
    fn header(self: *Bits, size: usize) void {
        self.put(0, 1); // window
        self.put(1, 1); // last meta-block
        self.put(0, 1); // not empty
        self.put(0, 2); // 4 nibbles of size
        self.put(size - 1, 16);
    }

    /// A simple prefix code of one or two symbols.
    fn code(self: *Bits, symbol_bits: usize, symbols: []const usize) void {
        self.put(1, 2);
        self.put(symbols.len - 1, 2);
        for (symbols) |symbol| self.put(symbol, symbol_bits);
    }

    fn bytes(self: *const Bits) []const u8 {
        return self.buf[0 .. (self.len + 7) / 8];
    }
};

fn brotliC(stream: []const u8, out: []u8) ?[]u8 {
    var size: usize = out.len;
    const result = c_brotli.BrotliDecoderDecompress(stream.len, stream.ptr, &size, out.ptr);
    return if (result == c_brotli.BROTLI_DECODER_RESULT_SUCCESS) out[0..size] else null;
}

/// The bits of a word's index in brotli's dictionary, by word length (RFC 7932 section 8).
const dictionary_index_bits = [_]u5{ 0, 0, 0, 0, 10, 10, 11, 11, 10, 10, 10, 10, 10, 9, 9, 8, 7, 7, 8, 7, 7, 6, 6, 5, 5 };

/// A meta-block of `size` bytes whose one command copies the dictionary word of `word_len`
/// bytes at `index` through `transform`: a distance past the start of the output.
fn dictionaryStream(size: usize, word_len: usize, index: usize, transform: usize) Bits {
    const copy_base = [_]usize{ 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 14, 18, 22, 30 };
    const copy_extra = [_]u5{ 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 2, 2, 3, 3 };
    var copy_code: usize = copy_base.len - 1;
    while (copy_base[copy_code] > word_len) copy_code -= 1;

    // Distance code `d` of the codes after the 16 that reuse earlier distances.
    const distance = 1 + ((transform << dictionary_index_bits[word_len]) | index);
    var d: usize = 0;
    var extra_bits: usize = 1;
    var base: usize = 0;
    while (distance - 1 - base >= @as(usize, 1) << @intCast(extra_bits)) {
        d += 1;
        extra_bits = 1 + d / 2;
        base = ((2 + d % 2) << @intCast(extra_bits)) - 4;
    }

    var bits: Bits = .{};
    bits.header(size);
    bits.put(0, 3); // one block type of literals, commands and distances
    bits.put(0, 6); // no postfix bits, no direct distances
    bits.put(0, 2); // context mode
    bits.put(0, 2); // one literal tree, one distance tree
    bits.code(8, &.{0});
    // Commands with no literals and an explicit distance.
    bits.code(10, &.{if (copy_code < 8) 128 + copy_code else 192 + copy_code - 8});
    bits.code(6, &.{16 + d});
    bits.put(word_len - copy_base[copy_code], copy_extra[copy_code]);
    bits.put(distance - 1 - base, extra_bits);
    return bits;
}

test "brotli transforms each dictionary word as the C decoder does" {
    if (!build_options.enable_brotli or !build_options.enable_zig_brotli) return;
    var prng = std.Random.DefaultPrng.init(7932);
    const random = prng.random();
    for (0..121) |transform| {
        var compared: usize = 0;
        for (4..25) |word_len| for (0..8) |_| {
            const index = random.uintLessThan(usize, @as(usize, 1) << dictionary_index_bits[word_len]);
            // The word's transformed size is the smallest meta-block the C decoder accepts.
            for (1..48) |size| {
                const bits = dictionaryStream(size, word_len, index, transform);
                var expected_buf: [64]u8 = undefined;
                const expected = brotliC(bits.bytes(), &expected_buf) orelse continue;
                const out = compress.zig_brotli.decompress(allocator, bits.bytes(), expected.len) catch |e| {
                    std.debug.print("transform {d}, word length {d}\n", .{ transform, word_len });
                    return e;
                };
                defer allocator.free(out);
                try std.testing.expectEqualStrings(expected, out);
                compared += 1;
                break;
            }
        };
        try std.testing.expect(compared > 100);
    }
}

test "brotli takes the second block type at a first switch to the previous one" {
    if (!build_options.enable_zig_brotli) return;
    // Two block types of literals, commands and distances, each with its own code and a first
    // block of one item. Every switch names the previous type, which starts as type 1.
    var bits: Bits = .{};
    bits.header(8);
    for (0..3) |_| {
        bits.put(1, 1); // two block types
        bits.put(0, 3);
        bits.code(2, &.{0}); // block type code: the previous type
        bits.code(5, &.{0}); // block count code: 1 to 4
        bits.put(0, 2); // first block count 1
    }
    bits.put(0, 6); // no postfix bits, no direct distances
    bits.put(0, 4); // context modes
    // Context maps: the context of each block type selects its own code.
    for ([_]usize{ 64, 4 }) |contexts| {
        bits.put(1, 1); // two codes
        bits.put(0, 3);
        bits.put(0, 1); // no run lengths
        bits.code(1, &.{ 0, 1 });
        for (0..2) |block_type| for (0..contexts) |_| bits.put(block_type, 1);
        bits.put(0, 1); // no move-to-front
    }
    for ([_]usize{ 'a', 'b' }) |literal| bits.code(8, &.{literal});
    // Insert 2 and copy 2; insert 0 and copy 4.
    for ([_]usize{ 144, 130 }) |command| bits.code(10, &.{command});
    // Distances 1 or 2, and 3 or 4, by one extra bit.
    for ([_]usize{ 16, 17 }) |distance| bits.code(6, &.{distance});
    bits.put(0, 2); // second literal block count
    bits.put(1, 1); // distance 2
    bits.put(0, 2); // second command block count
    bits.put(0, 2); // second distance block count
    bits.put(0, 1); // distance 3

    const expected = "ababbabb";
    if (build_options.enable_brotli) {
        var buf: [16]u8 = undefined;
        try std.testing.expectEqualStrings(expected, brotliC(bits.bytes(), &buf).?);
    }
    const out = try compress.zig_brotli.decompress(allocator, bits.bytes(), expected.len);
    defer allocator.free(out);
    try std.testing.expectEqualStrings(expected, out);
}
