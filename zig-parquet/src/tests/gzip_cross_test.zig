//! Cross-implementation gzip tests
//!
//! Validates interoperability between C gzip and pure Zig gzip implementations.
//! Cross-impl tests run when both are compiled in: -Dcodecs=c-gzip,gzip
//! Edge-case tests always run (Zig-only round-trips) with cross-validation when available.

const std = @import("std");
const test_util = @import("../core/test_util.zig");
const build_options = @import("build_options");
const c_gzip = @import("../core/compress/c_gzip.zig");
const zig_gzip = @import("../core/compress/gzip.zig");

const both_enabled = build_options.enable_gzip and build_options.enable_zig_gzip;

// =========================================================================
// Helpers
// =========================================================================

fn zigRoundTrip(data: []const u8) !void {
    if (!build_options.enable_zig_gzip) return;
    try test_util.expectRoundTrip(zig_gzip, zig_gzip, data);
}

/// Round-trip through both compressors: Zig→C, Zig→Zig, C→Zig.
fn crossRoundTrip(data: []const u8) !void {
    if (!build_options.enable_zig_gzip) return;
    const compressed = try zig_gzip.compress(std.testing.allocator, data);
    defer std.testing.allocator.free(compressed);

    if (both_enabled) {
        try test_util.expectDecompress(c_gzip, data, compressed);
        try test_util.expectRoundTrip(c_gzip, zig_gzip, data);
    }
    try test_util.expectDecompress(zig_gzip, data, compressed);
}

// =========================================================================
// Cross-implementation tests (require both C and Zig gzip)
// =========================================================================

test "cross-impl: text and repeated patterns" {
    for ([_][]const u8{
        test_util.repeatString(20, "Hello, World! This is a cross-implementation gzip test."),
        test_util.repeatString(200, "ABCDEFGH"),
        "This data should compress and decompress correctly",
        test_util.repeatString(1000, "AAAA"),
    }) |data| try crossRoundTrip(data);
}

test "cross-impl: empty data" {
    if (!both_enabled) return;
    try test_util.expectRoundTrip(c_gzip, c_gzip, "");
    try test_util.expectRoundTrip(zig_gzip, zig_gzip, "");
}

test "cross-impl: magic bytes (0x1f 0x8b)" {
    if (!both_enabled) return;
    const allocator = std.testing.allocator;

    const original = "test data";

    const c_compressed = try c_gzip.compress(allocator, original);
    defer allocator.free(c_compressed);
    const zig_compressed = try zig_gzip.compress(allocator, original);
    defer allocator.free(zig_compressed);

    try std.testing.expect(std.mem.startsWith(u8, c_compressed, "\x1f\x8b"));
    try std.testing.expect(std.mem.startsWith(u8, zig_compressed, "\x1f\x8b"));
}

test "cross-impl: concatenated gzip streams" {
    if (!both_enabled) return;
    const allocator = std.testing.allocator;

    const part1 = test_util.repeatString(50, "First gzip member data. ");
    const part2 = test_util.repeatString(50, "Second gzip member data. ");

    inline for (.{ c_gzip, zig_gzip }) |compressor| {
        // Concatenate two independently compressed streams
        const first = try compressor.compress(allocator, part1);
        defer allocator.free(first);
        const second = try compressor.compress(allocator, part2);
        defer allocator.free(second);
        const concatenated = try std.mem.concat(allocator, u8, &.{ first, second });
        defer allocator.free(concatenated);

        // Zig decompressor must handle concatenated members, as the C one does
        try test_util.expectDecompress(zig_gzip, part1 ++ part2, concatenated);
        try test_util.expectDecompress(c_gzip, part1 ++ part2, concatenated);
    }
}

// =========================================================================
// Edge-case tests (Zig implementation, cross-validate if C available)
// =========================================================================

test "edge: one to three bytes" {
    for ([_][]const u8{ "a", "ab", "abc" }) |data| try zigRoundTrip(data);
}

// =========================================================================
// Write-path tests (Zig compression round-trip)
// =========================================================================

test "write-path: large dataset" {
    var buf: [10000]u8 = undefined;
    for (0..buf.len) |i| {
        buf[i] = @intCast((i * 7) % 256);
    }

    try crossRoundTrip(&buf);
}

// Exercises the sliding-window path: inputs past 32 KiB used to be silently truncated,
// and inputs past 64 KiB overran a fixed stack buffer.
test "sliding-window: 48 KiB incompressible" {
    const allocator = std.testing.allocator;
    const buf = try allocator.alloc(u8, 48 * 1024);
    defer allocator.free(buf);
    var seed: u64 = 0x9e3779b97f4a7c15;
    for (buf) |*b| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        b.* = @intCast(seed >> 56);
    }
    try crossRoundTrip(buf);
}

test "sliding-window: 128 KiB structured" {
    const allocator = std.testing.allocator;
    const buf = try allocator.alloc(u8, 128 * 1024);
    defer allocator.free(buf);
    for (buf, 0..) |*b, i| b.* = @intCast((i * 31 + 17) % 251);
    try crossRoundTrip(buf);
}

test "sliding-window: 1 MiB with cross-chunk back-references" {
    const allocator = std.testing.allocator;
    const buf = try allocator.alloc(u8, 1024 * 1024);
    defer allocator.free(buf);
    // Repeating 37-byte pattern: matches span every slide boundary.
    const pat = "The quick brown fox jumps over lazy dog";
    for (buf, 0..) |*b, i| b.* = pat[i % pat.len];
    try crossRoundTrip(buf);
}

test "sliding-window: 200 KiB random-like" {
    const allocator = std.testing.allocator;
    const buf = try allocator.alloc(u8, 200 * 1024);
    defer allocator.free(buf);
    var seed: u64 = 0x243f6a8885a308d3;
    for (buf) |*b| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        b.* = @intCast(seed >> 56);
    }
    try crossRoundTrip(buf);
}
