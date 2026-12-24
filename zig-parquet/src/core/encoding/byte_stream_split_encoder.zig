//! BYTE_STREAM_SPLIT Encoder
//!
//! This encoding splits each value's bytes and groups them by byte position.
//! For example, for 32-bit floats with N values:
//! - All first bytes together (N bytes)
//! - All second bytes together (N bytes)
//! - All third bytes together (N bytes)
//! - All fourth bytes together (N bytes)
//!
//! This is effective for floating-point data because similar values often share
//! byte patterns, making the grouped bytes more compressible.
//!
//! Reference: https://parquet.apache.org/docs/file-format/data-pages/encodings/#byte-stream-split

const std = @import("std");

/// Encode 32-bit floats using BYTE_STREAM_SPLIT encoding
pub fn encodeFloat32(allocator: std.mem.Allocator, values: []const f32) ![]u8 {
    return encodeGeneric(f32, allocator, values);
}

/// Encode 64-bit doubles using BYTE_STREAM_SPLIT encoding
pub fn encodeFloat64(allocator: std.mem.Allocator, values: []const f64) ![]u8 {
    return encodeGeneric(f64, allocator, values);
}

/// Encode 32-bit integers using BYTE_STREAM_SPLIT encoding
pub fn encodeInt32(allocator: std.mem.Allocator, values: []const i32) ![]u8 {
    return encodeGeneric(i32, allocator, values);
}

/// Encode 64-bit integers using BYTE_STREAM_SPLIT encoding
pub fn encodeInt64(allocator: std.mem.Allocator, values: []const i64) ![]u8 {
    return encodeGeneric(i64, allocator, values);
}

/// Encode 16-bit floats using BYTE_STREAM_SPLIT encoding
pub fn encodeFloat16(allocator: std.mem.Allocator, values: []const f16) ![]u8 {
    return encodeGeneric(f16, allocator, values);
}

/// Encode fixed-length byte arrays using BYTE_STREAM_SPLIT encoding
/// Each value must have exactly type_length bytes.
pub fn encodeFixedByteArray(allocator: std.mem.Allocator, values: []const []const u8, type_length: usize) ![]u8 {
    const num_values = values.len;
    const total = std.math.mul(usize, num_values, type_length) catch return error.OutOfMemory;
    const result = try allocator.alloc(u8, total);
    errdefer allocator.free(result);

    // For each value, split its bytes into separate streams
    // Stream 0 gets byte 0 of each value, Stream 1 gets byte 1, etc.
    for (values, 0..) |value, value_idx| {
        if (value.len != type_length) {
            return error.InvalidArgument;
        }
        for (0..type_length) |byte_idx| {
            // Stream byte_idx starts at offset byte_idx * num_values
            result[byte_idx * num_values + value_idx] = value[byte_idx];
        }
    }

    return result;
}

/// Generic encoder for any fixed-size type
fn encodeGeneric(comptime T: type, allocator: std.mem.Allocator, values: []const T) ![]u8 {
    const byte_width = @sizeOf(T);
    const num_values = values.len;
    const total = std.math.mul(usize, num_values, byte_width) catch return error.OutOfMemory;
    const result = try allocator.alloc(u8, total);
    errdefer allocator.free(result);

    // For each value, split its bytes into separate streams
    // Stream 0 gets byte 0 of each value, Stream 1 gets byte 1, etc.
    for (values, 0..) |value, value_idx| {
        const value_bytes: [byte_width]u8 = @bitCast(value);
        for (0..byte_width) |byte_idx| {
            // Stream byte_idx starts at offset byte_idx * num_values
            result[byte_idx * num_values + value_idx] = value_bytes[byte_idx];
        }
    }

    return result;
}

// =============================================================================
// Tests
// =============================================================================

fn expectStreams(comptime encode: anytype, values: anytype, expected: []const u8) !void {
    const encoded = try encode(std.testing.allocator, values);
    defer std.testing.allocator.free(encoded);
    try std.testing.expectEqualSlices(u8, expected, encoded);
}

test "byte stream split puts each value's bytes into streams" {
    try expectStreams(encodeFloat32, &.{ 1.0, 2.0 }, &.{ 0, 0, 0, 0, 0x80, 0x00, 0x3F, 0x40 });
    try expectStreams(encodeFloat64, &.{1.5}, &.{ 0, 0, 0, 0, 0, 0, 0xF8, 0x3F });
    try expectStreams(encodeInt32, &.{ 1, 256 }, &.{ 0x01, 0x00, 0x00, 0x01, 0, 0, 0, 0 });
    try expectStreams(encodeInt64, &.{0x0102030405060708}, &.{ 0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01 });
    try expectStreams(encodeFloat16, &.{ 1.0, 2.0 }, &.{ 0x00, 0x00, 0x3C, 0x40 });
    try expectStreams(encodeFloat32, &.{}, &.{});
}

test "byte stream split encodes fixed byte arrays of one length only" {
    const allocator = std.testing.allocator;
    const encoded = try encodeFixedByteArray(allocator, &.{ &.{ 1, 2, 3 }, &.{ 4, 5, 6 } }, 3);
    defer allocator.free(encoded);
    try std.testing.expectEqualSlices(u8, &.{ 1, 4, 2, 5, 3, 6 }, encoded);

    try std.testing.expectError(error.InvalidArgument, encodeFixedByteArray(allocator, &.{ &.{ 1, 2, 3 }, &.{ 4, 5 } }, 3));
}
