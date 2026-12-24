//! BYTE_STREAM_SPLIT Encoding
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


/// Decode BYTE_STREAM_SPLIT encoded floats into pre-allocated buffer
pub fn decodeFloat32Into(data: []const u8, result: []f32) !void {
    return decodeGenericInto(f32, data, result);
}

/// Decode BYTE_STREAM_SPLIT encoded doubles into pre-allocated buffer
pub fn decodeFloat64Into(data: []const u8, result: []f64) !void {
    return decodeGenericInto(f64, data, result);
}

/// Decode BYTE_STREAM_SPLIT encoded 32-bit integers into pre-allocated buffer
pub fn decodeInt32Into(data: []const u8, result: []i32) !void {
    return decodeGenericInto(i32, data, result);
}

/// Decode BYTE_STREAM_SPLIT encoded 64-bit integers into pre-allocated buffer
pub fn decodeInt64Into(data: []const u8, result: []i64) !void {
    return decodeGenericInto(i64, data, result);
}

/// Decode BYTE_STREAM_SPLIT encoded 16-bit floats into pre-allocated buffer
pub fn decodeFloat16Into(data: []const u8, result: []f16) !void {
    return decodeGenericInto(f16, data, result);
}

/// Generic decoder that writes into pre-allocated buffer
fn decodeGenericInto(comptime T: type, data: []const u8, result: []T) !void {
    const byte_width = @sizeOf(T);
    const num_values = result.len;
    
    const required_generic = std.math.mul(usize, num_values, byte_width) catch return error.InsufficientData;
    if (data.len < required_generic) {
        return error.InsufficientData;
    }
    
    // Each stream contains one byte from each value
    // Stream 0: all byte 0s, Stream 1: all byte 1s, etc.
    const streams: [byte_width][]const u8 = blk: {
        var s: [byte_width][]const u8 = undefined;
        for (0..byte_width) |i| {
            const start = i * num_values;
            const end = (i + 1) * num_values;
            s[i] = data[start..end];
        }
        break :blk s;
    };
    
    // Reconstruct each value from its bytes
    for (0..num_values) |i| {
        var bytes: [@sizeOf(T)]u8 = undefined;
        inline for (0..byte_width) |j| {
            bytes[j] = streams[j][i];
        }
        result[i] = @bitCast(bytes);
    }
}

/// Decode BYTE_STREAM_SPLIT for fixed-length byte arrays
fn decodeFixedLenInto(data: []const u8, result: [][]u8, type_length: usize) !void {
    const num_values = result.len;
    const required = std.math.mul(usize, num_values, type_length) catch return error.InsufficientData;
    
    if (data.len < required) {
        return error.InsufficientData;
    }
    
    // For fixed-length byte arrays, streams are organized similarly
    for (0..num_values) |i| {
        for (0..type_length) |j| {
            const stream_offset = j * num_values;
            result[i][j] = data[stream_offset + i];
        }
    }
}

// =============================================================================
// Allocating versions
// =============================================================================

/// Decode BYTE_STREAM_SPLIT encoded f32 values with allocation
pub fn decodeFloat32Alloc(allocator: std.mem.Allocator, data: []const u8, num_values: usize) ![]f32 {
    return decodeGenericAlloc(f32, allocator, data, num_values);
}

/// Decode BYTE_STREAM_SPLIT encoded f64 values with allocation
pub fn decodeFloat64Alloc(allocator: std.mem.Allocator, data: []const u8, num_values: usize) ![]f64 {
    return decodeGenericAlloc(f64, allocator, data, num_values);
}

/// Decode BYTE_STREAM_SPLIT encoded i32 values with allocation
pub fn decodeInt32Alloc(allocator: std.mem.Allocator, data: []const u8, num_values: usize) ![]i32 {
    return decodeGenericAlloc(i32, allocator, data, num_values);
}

/// Decode BYTE_STREAM_SPLIT encoded i64 values with allocation
pub fn decodeInt64Alloc(allocator: std.mem.Allocator, data: []const u8, num_values: usize) ![]i64 {
    return decodeGenericAlloc(i64, allocator, data, num_values);
}

fn decodeGenericAlloc(comptime T: type, allocator: std.mem.Allocator, data: []const u8, num_values: usize) ![]T {
    const result = try allocator.alloc(T, num_values);
    errdefer allocator.free(result);
    try decodeGenericInto(T, data, result);
    return result;
}

/// Decode BYTE_STREAM_SPLIT encoded fixed-length byte arrays with allocation
pub fn decodeFixedLenAlloc(allocator: std.mem.Allocator, data: []const u8, num_values: usize, type_length: usize) ![][]u8 {
    const required = std.math.mul(usize, num_values, type_length) catch return error.InsufficientData;
    if (data.len < required) {
        return error.InsufficientData;
    }

    // Allocate the outer slice
    const result = try allocator.alloc([]u8, num_values);
    errdefer allocator.free(result);

    // Allocate each inner slice
    var allocated: usize = 0;
    errdefer {
        for (result[0..allocated]) |slice| {
            allocator.free(slice);
        }
    }

    for (0..num_values) |i| {
        result[i] = try allocator.alloc(u8, type_length);
        allocated += 1;
    }

    // Decode into the allocated buffers
    try decodeFixedLenInto(data, result, type_length);
    return result;
}

// =============================================================================
// Tests
// =============================================================================

test "byte stream split decodes each width" {
    const allocator = std.testing.allocator;

    const f32s = try decodeFloat32Alloc(allocator, &.{ 0, 0, 0, 0, 0, 0, 0x80, 0x00, 0x40, 0x3F, 0x40, 0x40 }, 3);
    defer allocator.free(f32s);
    try std.testing.expectEqualSlices(f32, &.{ 1.0, 2.0, 3.0 }, f32s);

    const f64s = try decodeFloat64Alloc(allocator, &.{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xF0, 0x00, 0x3F, 0x40 }, 2);
    defer allocator.free(f64s);
    try std.testing.expectEqualSlices(f64, &.{ 1.0, 2.0 }, f64s);

    const i32s = try decodeInt32Alloc(allocator, &.{ 0x01, 0xFF, 0x00, 0xFF, 0x00, 0xFF, 0x00, 0xFF }, 2);
    defer allocator.free(i32s);
    try std.testing.expectEqualSlices(i32, &.{ 1, -1 }, i32s);

    const i64s = try decodeInt64Alloc(allocator, &.{ 0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01 }, 1);
    defer allocator.free(i64s);
    try std.testing.expectEqualSlices(i64, &.{0x0102030405060708}, i64s);

    var f16s: [2]f16 = undefined;
    try decodeFloat16Into(&.{ 0x00, 0x00, 0x3C, 0x40 }, &f16s);
    try std.testing.expectEqualSlices(f16, &.{ 1.0, 2.0 }, &f16s);
}

test "byte stream split decode fixed len" {
    const allocator = std.testing.allocator;

    const data = [_]u8{
        0x01, 0x04, // stream 0
        0x02, 0x05, // stream 1
        0x03, 0x06, // stream 2
    };

    const result = try decodeFixedLenAlloc(allocator, &data, 2, 3);
    defer {
        for (result) |slice| allocator.free(slice);
        allocator.free(result);
    }

    try std.testing.expectEqualSlices(u8, &[_]u8{ 0x01, 0x02, 0x03 }, result[0]);
    try std.testing.expectEqualSlices(u8, &[_]u8{ 0x04, 0x05, 0x06 }, result[1]);
}

test "byte stream split insufficient data" {
    var result: [3]f32 = undefined;
    try std.testing.expectError(error.InsufficientData, decodeFloat32Into(&@as([8]u8, @splat(0)), &result));
    try std.testing.expectError(error.InsufficientData, decodeFixedLenAlloc(std.testing.allocator, &.{ 1, 2, 3, 4 }, 2, 3));
}
