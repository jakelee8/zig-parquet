//! Cross-implementation LZ4 tests
//!
//! Validates interoperability between C libLZ4 and pure Zig LZ4 implementations.
//! Cross-impl tests run when both are compiled in: -Dcodecs=c-lz4,lz4
//! Edge-case tests always run (Zig-only round-trips) with cross-validation when available.

const std = @import("std");
const test_util = @import("../core/test_util.zig");
const build_options = @import("build_options");
const c_lz4 = @import("../core/compress/c_lz4.zig");
const zig_lz4 = @import("../core/compress/lz4.zig");

const both_enabled = build_options.enable_lz4 and build_options.enable_zig_lz4;

// =========================================================================
// Helpers
// =========================================================================

fn zigRoundTrip(data: []const u8) !void {
    if (!build_options.enable_zig_lz4) return;
    try test_util.expectRoundTrip(zig_lz4, zig_lz4, data);
}

/// Round-trip through both compressors: Zig→C, Zig→Zig, C→Zig.
fn crossRoundTrip(data: []const u8) !void {
    if (!build_options.enable_zig_lz4) return;
    const compressed = try zig_lz4.compress(std.testing.allocator, data);
    defer std.testing.allocator.free(compressed);

    if (both_enabled) {
        try test_util.expectDecompress(c_lz4, data, compressed);
        try test_util.expectRoundTrip(c_lz4, zig_lz4, data);
    }
    try test_util.expectDecompress(zig_lz4, data, compressed);
}

// =========================================================================
// Cross-implementation tests (require both C and Zig LZ4)
// =========================================================================

test "cross-impl: C compress, Zig decompress" {
    if (!both_enabled) return;
    const original = test_util.repeatString(20, "Hello, World! This is a cross-implementation LZ4 test.");

    try test_util.expectRoundTrip(c_lz4, zig_lz4, original);
}

test "cross-impl: Zig compress, C decompress" {
    if (!both_enabled) return;
    const original = test_util.repeatString(20, "Hello, World! This is a cross-implementation LZ4 test.");

    try test_util.expectRoundTrip(zig_lz4, c_lz4, original);
}

test "cross-impl: bidirectional round-trip (all 4 combinations)" {
    if (!both_enabled) return;
    const allocator = std.testing.allocator;

    const original = test_util.repeatString(200, "ABCDEFGH");

    const c_compressed = try c_lz4.compress(allocator, original);
    defer allocator.free(c_compressed);
    const zig_compressed = try zig_lz4.compress(allocator, original);
    defer allocator.free(zig_compressed);

    try test_util.expectDecompress(c_lz4, original, c_compressed);
    try test_util.expectDecompress(zig_lz4, original, c_compressed);
    try test_util.expectDecompress(c_lz4, original, zig_compressed);
    try test_util.expectDecompress(zig_lz4, original, zig_compressed);
}

test "cross-impl: empty data" {
    if (!both_enabled) return;
    try test_util.expectRoundTrip(c_lz4, zig_lz4, "");
    try test_util.expectRoundTrip(zig_lz4, c_lz4, "");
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
        try test_util.expectRoundTrip(zig_lz4, c_lz4, original);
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

    try test_util.expectRoundTrip(c_lz4, zig_lz4, data);
    try test_util.expectRoundTrip(zig_lz4, c_lz4, data);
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

test "edge: minimum-length matches only (4 bytes each)" {
    var data: [4000]u8 = undefined;
    var prng = std.Random.DefaultPrng.init(42);
    const random = prng.random();
    var i: usize = 0;
    while (i + 8 <= data.len) {
        @memcpy(data[i..][0..4], "XYZW");
        random.bytes(data[i + 4 ..][0..4]);
        i += 8;
    }
    try crossRoundTrip(&data);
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
