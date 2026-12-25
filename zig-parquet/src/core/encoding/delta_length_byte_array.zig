//! DELTA_LENGTH_BYTE_ARRAY Encoding
//!
//! This encoding is for variable-length byte arrays (strings, binary).
//! It stores the lengths using DELTA_BINARY_PACKED encoding, followed by
//! the concatenated raw bytes of all values.
//!
//! Structure:
//! - Lengths: encoded using DELTA_BINARY_PACKED (as i32 values)
//! - Values: concatenated raw bytes
//!
//! Reference: https://parquet.apache.org/docs/file-format/data-pages/encodings/#delta-length-byte-array-delta_length_byte_array--6

const std = @import("std");
const safe = @import("../safe.zig");
const delta_binary_packed = @import("delta_binary_packed.zig");

pub const Error = error{
    InvalidLength,
    InsufficientData,
    OutOfMemory,
} || delta_binary_packed.Error;

/// Decode DELTA_LENGTH_BYTE_ARRAY encoded byte arrays
/// Returns a slice of slices pointing into the decoded data buffer
/// Returns `error.InvalidValueCount` when the data declares more than `max_values` values.
pub fn decode(allocator: std.mem.Allocator, data: []const u8, max_values: usize) Error!DecodeResult {
    // First, decode the lengths using DELTA_BINARY_PACKED
    var lengths_decoder = delta_binary_packed.Decoder(i32).init(data, max_values);
    const lengths = try lengths_decoder.decode(allocator);
    defer allocator.free(lengths);
    
    const values_start = lengths_decoder.pos;
    const values_data = data[values_start..];
    
    // Validate lengths and calculate total size
    var total_size: usize = 0;
    for (lengths) |len| {
        if (len < 0) {
            return error.InvalidLength;
        }
        const ulen = safe.castTo(usize, len) catch return error.InvalidLength;
        total_size = std.math.add(usize, total_size, ulen) catch return error.InsufficientData;
    }
    
    if (values_data.len < total_size) {
        return error.InsufficientData;
    }
    
    // Build result - copy each value
    const result = allocator.alloc([]const u8, lengths.len) catch return error.OutOfMemory;
    var initialized: usize = 0;
    errdefer {
        for (result[0..initialized]) |slice| allocator.free(slice);
        allocator.free(result);
    }
    
    var offset: usize = 0;
    for (lengths, 0..) |len, i| {
        const length: usize = safe.castTo(usize, len) catch return error.InvalidLength;
        const value = safe.slice(values_data, offset, length) catch return error.InsufficientData;
        result[i] = allocator.dupe(u8, value) catch return error.OutOfMemory;
        initialized += 1;
        offset += length;
    }
    
    return .{
        .values = result,
        .allocator = allocator,
    };
}

/// Result of decoding DELTA_LENGTH_BYTE_ARRAY
pub const DecodeResult = struct {
    values: [][]const u8,
    allocator: std.mem.Allocator,
    
    pub fn deinit(self: *DecodeResult) void {
        for (self.values) |slice| self.allocator.free(slice);
        self.allocator.free(self.values);
    }
};

// =============================================================================
// Tests
// =============================================================================

test "delta length byte array decodes lengths and bytes" {
    const allocator = std.testing.allocator;
    // The lengths as DELTA_BINARY_PACKED: block size 128, 4 mini-blocks, the count, the first
    // value and, with values, a block of minimum delta 0 and bit widths of 0.
    const cases = [_]struct { data: []const u8, expected: []const []const u8 }{
        .{
            .data = &.{ 0x80, 0x01, 0x04, 0x03, 0x06, 0x00, 0, 0, 0, 0, 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i' },
            .expected = &.{ "abc", "def", "ghi" },
        },
        .{ .data = &.{ 0x80, 0x01, 0x04, 0x03, 0x00, 0x00, 0, 0, 0, 0 }, .expected = &.{ "", "", "" } },
        .{ .data = &.{ 0x80, 0x01, 0x04, 0x00, 0x00 }, .expected = &.{} },
    };
    for (cases) |case| {
        var result = try decode(allocator, case.data, 1 << 20);
        defer result.deinit();
        try std.testing.expectEqual(case.expected.len, result.values.len);
        for (case.expected, result.values) |expected, actual| try std.testing.expectEqualStrings(expected, actual);
    }
}
