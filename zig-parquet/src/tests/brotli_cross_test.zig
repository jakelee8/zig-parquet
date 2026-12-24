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

test "cross-impl: text and repeated patterns" {
    for ([_][]const u8{
        test_util.repeatString(20, "Hello, World! This is a cross-implementation Brotli test."),
        test_util.repeatString(200, "ABCDEFGH"),
        "short",
        test_util.repeatString(500, "a"),
        test_util.repeatString(200, "abcdefghijklmnop"),
        test_util.repeatString(100, "The quick brown fox jumps over the lazy dog. "),
    }) |data| try crossRoundTrip(data);
}

test "cross-impl: empty data" {
    if (!both_enabled) return;
    try test_util.expectRoundTrip(c_brotli, zig_brotli, "");
    try test_util.expectRoundTrip(zig_brotli, c_brotli, "");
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

test "edge: one to three bytes" {
    for ([_][]const u8{ "X", "AB", "ABC" }) |data| try zigRoundTrip(data);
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
