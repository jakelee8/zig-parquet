//! RLE/Bit-Packed Hybrid Encoder
//!
//! This encoding is used for:
//! - Definition levels
//! - Repetition levels
//! - Dictionary indices
//!
//! The encoding uses RLE for runs of repeated values and bit-packing for mixed values.
//! This is the inverse of rle.zig's decode function.
//!
//! Reference: https://parquet.apache.org/docs/file-format/data-pages/encodings/#rle

const std = @import("std");
const safe = @import("../safe.zig");
const computeBitWidth = @import("../format/schema_utils.zig").computeBitWidth;

/// Encode values using RLE/bit-packed hybrid encoding
/// For simplicity, we primarily use RLE runs since definition levels often repeat.
/// With `bit_width` 0 every value is 0; the runs then are their headers alone, which readers
/// need to count the values.
pub fn encode(allocator: std.mem.Allocator, values: []const u32, bit_width: u5) ![]u8 {
    if (values.len == 0) {
        return try allocator.alloc(u8, 0);
    }

    var buffer: std.ArrayList(u8) = .empty;
    errdefer buffer.deinit(allocator);

    var i: usize = 0;
    while (i < values.len) {
        // Count consecutive equal values (RLE run)
        const run_len = runLength(values[i..]);

        // Use RLE if we have at least 8 values (threshold for efficiency)
        // or if it's the last run
        if (run_len >= 8 or i + run_len == values.len) {
            // Encode as RLE run
            try encodeRleRun(&buffer, allocator, values[i], run_len, bit_width);
            i += run_len;
        } else {
            // Encode as bit-packed run (groups of 8)
            // Find how many values until the next good RLE opportunity
            var pack_count: usize = 0;
            while (i + pack_count < values.len) {
                const next_run = runLength(values[i + pack_count ..]);
                if (next_run >= 8) break;
                pack_count += next_run;
            }

            // Round up to multiple of 8, as far as the values go
            const count = @min(std.mem.alignForward(usize, pack_count, 8), values.len - i);
            try encodeBitPackedRun(&buffer, allocator, values[i..][0..count], bit_width);
            i += count;
        }
    }

    return buffer.toOwnedSlice(allocator);
}

/// The number of values at the start of `values`, which is not empty, that equal the first, at
/// most 0x7FFFFFFF.
fn runLength(values: []const u32) usize {
    var len: usize = 1;
    while (len < values.len and values[len] == values[0] and len < 0x7FFFFFFF) len += 1;
    return len;
}

/// Encode an RLE run: (count << 1 | 0) followed by value bytes
fn encodeRleRun(buffer: *std.ArrayList(u8), allocator: std.mem.Allocator, value: u32, count: usize, bit_width: u5) !void {
    // Write indicator: count << 1 (RLE flag is 0)
    const indicator = count << 1;
    try writeVarInt(buffer, allocator, indicator);

    // Write value using ceil(bit_width / 8) bytes
    const value_bytes = (@as(usize, bit_width) + 7) / 8;
    var v = value;
    for (0..value_bytes) |_| {
        try buffer.append(allocator, @truncate(v));
        v >>= 8;
    }
}

/// Encode a bit-packed run: (num_groups << 1 | 1) followed by packed bytes
fn encodeBitPackedRun(buffer: *std.ArrayList(u8), allocator: std.mem.Allocator, values: []const u32, bit_width: u5) !void {
    // Number of groups of 8 values
    const num_groups = (values.len + 7) / 8;

    // Write indicator: num_groups << 1 | 1 (bit-packed flag)
    const indicator = (num_groups << 1) | 1;
    try writeVarInt(buffer, allocator, indicator);

    // Pack values into bytes. The values that the last group lacks stay 0.
    const total_bits = num_groups * 8 * @as(usize, bit_width);
    const total_bytes = (total_bits + 7) / 8;

    const start_pos = buffer.items.len;
    try buffer.appendNTimes(allocator, 0, total_bytes);

    var bit_pos: usize = 0;
    for (values) |value| {
        try writeBits(buffer.items[start_pos..], bit_pos, value, bit_width);
        bit_pos += bit_width;
    }
}

/// Write a value using bit_width bits starting at bit_pos
fn writeBits(bytes: []u8, bit_pos: usize, value: u32, bit_width: u5) !void {
    if (bit_width == 0) return;

    var remaining_bits: u5 = bit_width;
    var current_bit = bit_pos;
    var v = value;

    while (remaining_bits > 0) {
        const byte_idx = current_bit / 8;
        const bit_offset: u3 = safe.castTo(u3, current_bit % 8) catch unreachable; // % 8 guarantees it fits in u3
        const bits_in_byte: u4 = safe.castTo(u4, @min(8 - @as(u4, bit_offset), remaining_bits)) catch unreachable; // @min of values <= 8 fits in u4 (max 15)

        if (byte_idx >= bytes.len) return;

        // bits_in_byte is <= 8, so the shift and mask are well within u16/u8 limits
        const mask: u8 = safe.castTo(u8, (@as(u16, 1) << bits_in_byte) - 1) catch unreachable; // bits_in_byte <= 8, so (1 << bits_in_byte) - 1 <= 255
        bytes[byte_idx] |= @as(u8, @truncate(v & mask)) << bit_offset;

        v >>= safe.castTo(u5, bits_in_byte) catch unreachable; // bits_in_byte is <= 8
        current_bit += bits_in_byte;
        remaining_bits -= safe.castTo(u5, bits_in_byte) catch unreachable; // bits_in_byte is <= 8, fits in u5
    }
}

/// Write a varint to the buffer
fn writeVarInt(buffer: *std.ArrayList(u8), allocator: std.mem.Allocator, value: usize) !void {
    var v = value;
    while (v >= 0x80) {
        try buffer.append(allocator, @as(u8, @truncate(v)) | 0x80);
        v >>= 7;
    }
    try buffer.append(allocator, @truncate(v));
}

/// Encode definition levels from a bool array (true = present, false = null)
/// This is a convenience wrapper for flat schemas where max_def_level = 1.
fn encodeDefLevels(allocator: std.mem.Allocator, is_defined: []const bool) ![]u8 {
    // Convert bools to u32s (0 or 1)
    const values = try allocator.alloc(u32, is_defined.len);
    defer allocator.free(values);

    for (is_defined, 0..) |defined, i| {
        values[i] = if (defined) 1 else 0;
    }

    // Encode with bit_width 1
    return encode(allocator, values, 1);
}

/// Encode levels (definition or repetition) with a specified max level.
/// For nested types, max_level can be > 1.
/// The bit width is computed from max_level.
fn encodeLevels(allocator: std.mem.Allocator, levels: []const u32, max_level: u8) ![]u8 {
    const bit_width = computeBitWidth(max_level);
    return encode(allocator, levels, bit_width);
}

/// Encode levels with a 4-byte length prefix (for V1 data pages)
pub fn encodeLevelsWithLength(allocator: std.mem.Allocator, levels: []const u32, max_level: u8) ![]u8 {
    const encoded = try encodeLevels(allocator, levels, max_level);
    defer allocator.free(encoded);
    return prependLength(allocator, encoded);
}

/// Encode definition levels with a 4-byte length prefix (for V1 data pages)
pub fn encodeDefLevelsWithLength(allocator: std.mem.Allocator, is_defined: []const bool) ![]u8 {
    const encoded = try encodeDefLevels(allocator, is_defined);
    defer allocator.free(encoded);
    return prependLength(allocator, encoded);
}

/// A copy of `encoded` behind its length in 4 bytes.
fn prependLength(allocator: std.mem.Allocator, encoded: []const u8) ![]u8 {
    const total = std.math.add(usize, 4, encoded.len) catch return error.OutOfMemory;
    const result = try allocator.alloc(u8, total);
    errdefer allocator.free(result);
    std.mem.writeInt(u32, result[0..4], try safe.castTo(u32, encoded.len), .little);
    @memcpy(result[4..], encoded);

    return result;
}

/// The RLE encoding of BOOLEAN values in a data page: the length of the hybrid runs in
/// 4 bytes, then the runs.
pub fn encodeBooleans(allocator: std.mem.Allocator, values: []const bool) ![]u8 {
    return encodeDefLevelsWithLength(allocator, values);
}

// Tests
test "hybrid runs round-trip" {
    const allocator = std.testing.allocator;
    const rle = @import("rle.zig");

    const cases = [_]struct { values: []const u32, width: u5 }{
        .{ .values = &.{ 3, 3, 3, 3, 3 }, .width = 8 },
        .{ .values = &.{ 1, 1, 1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2, 2 }, .width = 8 },
        // Too short for repeated runs: bit-packed.
        .{ .values = &.{ 0, 1, 0, 1, 0, 1, 0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1 }, .width = 1 },
    };
    for (cases) |case| {
        const encoded = try encode(allocator, case.values, case.width);
        defer allocator.free(encoded);
        const decoded = try rle.decode(allocator, encoded, case.width, case.values.len);
        defer allocator.free(decoded);
        try std.testing.expectEqualSlices(u32, case.values, decoded);
    }
}

test "levels and booleans with a length prefix" {
    const allocator = std.testing.allocator;
    const rle = @import("rle.zig");

    // Definition levels of a nested type, with max_level > 1
    const levels = [_]u32{ 3, 3, 2, 1, 0, 3 };
    const encoded = try encodeLevelsWithLength(allocator, &levels, 3);
    defer allocator.free(encoded);
    try std.testing.expectEqual(encoded.len - 4, std.mem.readInt(u32, encoded[0..4], .little));
    const decoded = try rle.decode(allocator, encoded[4..], computeBitWidth(3), levels.len);
    defer allocator.free(decoded);
    try std.testing.expectEqualSlices(u32, &levels, decoded);

    // Runs of trues and falses, then mixed values
    var values: [26]bool = undefined;
    for (&values, 0..) |*v, i| v.* = i < 10 or (i >= 20 and i % 2 == 0);
    const booleans = try encodeBooleans(allocator, &values);
    defer allocator.free(booleans);
    try std.testing.expectEqual(booleans.len - 4, std.mem.readInt(u32, booleans[0..4], .little));
    const defined = try rle.decodeDefLevels(allocator, booleans[4..], 1, values.len);
    defer allocator.free(defined);
    try std.testing.expectEqualSlices(bool, &values, defined);
}

test "runs of width 0 keep their headers" {
    const allocator = std.testing.allocator;
    // The indices into a dictionary of one value: a reader counts them by the run.
    const encoded = try encode(allocator, &.{ 0, 0, 0 }, 0);
    defer allocator.free(encoded);
    try std.testing.expectEqualSlices(u8, &.{3 << 1}, encoded);
}
