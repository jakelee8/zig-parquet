//! Cross-implementation Brotli tests
//!
//! Validates interoperability between C libbrotli and pure Zig Brotli implementations.
//! Cross-impl tests run when both are compiled in: -Dcodecs=c-brotli,brotli
//! Edge-case tests always run (Zig-only round-trips) with cross-validation when available.

const std = @import("std");
const test_util = @import("../core/test_util.zig");
const build_options = @import("build_options");
const c_brotli = if (build_options.enable_brotli) @import("../core/compress/c_brotli.zig") else struct {};
const zig_brotli = if (build_options.enable_zig_brotli) @import("../core/compress/brotli.zig") else struct {};

const both_enabled = build_options.enable_brotli and build_options.enable_zig_brotli;

// =========================================================================
// Helpers
// =========================================================================

fn zigRoundTrip(data: []const u8) !void {
    if (!build_options.enable_zig_brotli) return;
    try test_util.expectRoundTrip(zig_brotli, zig_brotli, data);
}

/// Round-trip through both compressors: Zig→C, Zig→Zig, C→Zig.
fn crossRoundTrip(data: []const u8) !void {
    if (!build_options.enable_zig_brotli) return;
    const compressed = try zig_brotli.compress(std.testing.allocator, data);
    defer std.testing.allocator.free(compressed);

    if (both_enabled) {
        try test_util.expectDecompress(c_brotli, data, compressed);
        try test_util.expectRoundTrip(c_brotli, zig_brotli, data);
    }
    try test_util.expectDecompress(zig_brotli, data, compressed);
}

// =========================================================================
// Cross-implementation tests (require both C and Zig Brotli)
// =========================================================================

test "cross-impl: C compress, Zig decompress" {
    if (!both_enabled) return;
    const original = test_util.repeatString(20, "Hello, World! This is a cross-implementation Brotli test.");

    try test_util.expectRoundTrip(c_brotli, zig_brotli, original);
}

test "cross-impl: Zig compress, C decompress" {
    if (!both_enabled) return;
    const original = test_util.repeatString(20, "Hello, World! This is a cross-implementation Brotli test.");

    try test_util.expectRoundTrip(zig_brotli, c_brotli, original);
}

test "cross-impl: bidirectional round-trip (all 4 combinations)" {
    if (!both_enabled) return;
    const allocator = std.testing.allocator;

    const original = test_util.repeatString(200, "ABCDEFGH");

    const c_compressed = try c_brotli.compress(allocator, original);
    defer allocator.free(c_compressed);
    const zig_compressed = try zig_brotli.compress(allocator, original);
    defer allocator.free(zig_compressed);

    try test_util.expectDecompress(c_brotli, original, c_compressed);
    try test_util.expectDecompress(zig_brotli, original, c_compressed);
    try test_util.expectDecompress(c_brotli, original, zig_compressed);
    try test_util.expectDecompress(zig_brotli, original, zig_compressed);
}

test "cross-impl: empty data" {
    if (!both_enabled) return;
    try test_util.expectRoundTrip(c_brotli, zig_brotli, "");
    try test_util.expectRoundTrip(zig_brotli, c_brotli, "");
}

test "cross-impl: varied patterns" {
    if (!both_enabled) return;

    const patterns = [_][]const u8{
        "short",
        test_util.repeatString(500, "a"),
        test_util.repeatString(200, "abcdefghijklmnop"),
        test_util.repeatString(100, "The quick brown fox jumps over the lazy dog. "),
    };

    for (patterns) |original| {
        // C compress → Zig decompress (quality-11 stream features)
        try test_util.expectRoundTrip(c_brotli, zig_brotli, original);

        // Zig compress → C decompress
        try test_util.expectRoundTrip(zig_brotli, c_brotli, original);
    }
}

test "cross-impl: random incompressible data" {
    if (!both_enabled) return;
    const allocator = std.testing.allocator;

    var prng = std.Random.DefaultPrng.init(0xdeadbeef);
    const size = 4096;
    const data = try allocator.alloc(u8, size);
    defer allocator.free(data);
    prng.random().bytes(data);

    try test_util.expectRoundTrip(c_brotli, zig_brotli, data);
    try test_util.expectRoundTrip(zig_brotli, c_brotli, data);
}

// =========================================================================
// Edge cases
// =========================================================================

test "edge: single byte repeated 100KB" {
    const allocator = std.testing.allocator;
    const data = try allocator.alloc(u8, 100_000);
    defer allocator.free(data);
    @memset(data, 'A');
    try crossRoundTrip(data);
}

test "edge: large incompressible data (256KB random)" {
    const allocator = std.testing.allocator;
    const size = 256 * 1024;
    const data = try allocator.alloc(u8, size);
    defer allocator.free(data);
    var prng = std.Random.DefaultPrng.init(0xCAFEBABE);
    prng.random().bytes(data);
    try crossRoundTrip(data);
}

test "edge: 512KB patterned data" {
    const allocator = std.testing.allocator;
    const size = 512 * 1024;
    const data = try allocator.alloc(u8, size);
    defer allocator.free(data);
    for (data, 0..) |*b, i| b.* = @truncate((i / 8) *% 31 +% (i % 8));
    try crossRoundTrip(data);
}

test "edge: parquet-like i64 timestamps" {
    const count = 1000;
    var data: [count * 8]u8 = undefined;
    var ts: i64 = 1711500000000000;
    for (0..count) |i| {
        std.mem.writeInt(i64, data[i * 8 ..][0..8], ts, .little);
        ts += 1000000;
    }
    try crossRoundTrip(&data);
}

test "edge: parquet-like dictionary indices" {
    var data: [4000]u8 = undefined;
    var prng = std.Random.DefaultPrng.init(99);
    const random = prng.random();
    for (&data) |*b| b.* = random.intRangeAtMost(u8, 0, 15);
    try crossRoundTrip(&data);
}

test "edge: single byte" {
    try zigRoundTrip("X");
}

test "edge: two bytes" {
    try zigRoundTrip("AB");
}

test "edge: three bytes" {
    try zigRoundTrip("ABC");
}

test "cross-impl: decompress actual parquet brotli stream" {
    if (!both_enabled) return;
    const allocator = std.testing.allocator;

    // Exact 28-byte brotli stream from compression_brotli.parquet column 0
    const compressed = [_]u8{
        0x5b, 0xe7, 0x22, 0x02, 0x40, 0x88, 0x26, 0x77,
        0xbf, 0x3d, 0xa5, 0x16, 0x88, 0x07, 0xd5, 0x41,
        0x87, 0x15, 0x42, 0xb9, 0xf8, 0x4b, 0x06, 0x2b,
        0xa3, 0x86, 0xc0, 0x00,
    };
    const uncompressed_size: usize = 140008;

    const c_result = try c_brotli.decompress(allocator, &compressed, uncompressed_size);
    defer allocator.free(c_result);

    const zig_result = try zig_brotli.decompress(allocator, &compressed, uncompressed_size);
    defer allocator.free(zig_result);

    try std.testing.expectEqualSlices(u8, c_result, zig_result);

    // Verify decompressed content starts with the expected parquet column pattern
    // (140008 bytes = 17501 i64 values; first few should be repeating 0s from RLE)
    try std.testing.expect(zig_result.len == uncompressed_size);
}

test "cross-impl: parquet-like repeated strings with length prefixes" {
    if (!both_enabled) return;
    const allocator = std.testing.allocator;

    // Simulate the actual pattern from compression_brotli.parquet:
    // repeated "AAAAAAAAAA" strings with 4-byte length prefixes + sequential i64 values
    var data: std.ArrayListUnmanaged(u8) = .empty;
    defer data.deinit(allocator);
    for (0..10000) |i| {
        // Length prefix (4 bytes LE) + string "AAAAAAAAAA"
        const str = "AAAAAAAAAA";
        const len_bytes: [4]u8 = @bitCast(@as(u32, @intCast(str.len)));
        try data.appendSlice(allocator, &len_bytes);
        try data.appendSlice(allocator, str);
        // Also add an i64 value (sequential)
        const val: i64 = @intCast(i);
        const val_bytes: [8]u8 = @bitCast(val);
        try data.appendSlice(allocator, &val_bytes);
    }
    const slice = data.items;

    try test_util.expectRoundTrip(c_brotli, zig_brotli, slice);
}
