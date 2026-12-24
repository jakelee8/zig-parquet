//! DELTA_BYTE_ARRAY Encoding (Incremental Encoding)
//!
//! This encoding is optimized for sorted strings or strings with common prefixes.
//! It stores each value as:
//! - Prefix length: how many bytes to copy from the previous value
//! - Suffix: the new bytes after the prefix
//!
//! Structure:
//! - Prefix lengths: encoded using DELTA_BINARY_PACKED (as i32)
//! - Suffix lengths: encoded using DELTA_BINARY_PACKED (as i32)
//! - Suffixes: concatenated raw suffix bytes
//!
//! Example: ["apple", "application", "apply"]
//! - "apple": prefix=0, suffix="apple"
//! - "application": prefix=4, suffix="ication"
//! - "apply": prefix=4, suffix="y"
//!
//! Reference: https://parquet.apache.org/docs/file-format/data-pages/encodings/#delta-strings-delta_byte_array--7

const std = @import("std");
const safe = @import("../safe.zig");
const delta_binary_packed = @import("delta_binary_packed.zig");

pub const Error = error{
    InvalidPrefixLength,
    InvalidSuffixLength,
    PrefixLengthTooLarge,
    InsufficientData,
    OutputTooLarge,
    OutOfMemory,
} || delta_binary_packed.Error;

/// Upper bound on the bytes of the values decoded from one page, unless a read accepts larger
/// pages (`AllocationLimits.max_page_size`). Each value can repeat all of
/// the previous one as its prefix, so N values of a few encoded bytes each can decode to about
/// N^2 / 2 bytes.
pub const max_decoded_bytes: usize = 256 * 1024 * 1024;

/// `decodeLimited` with `max_decoded_bytes`.
pub fn decode(allocator: std.mem.Allocator, data: []const u8, max_values: usize) Error!DecodeResult {
    return decodeLimited(allocator, data, max_values, max_decoded_bytes);
}

/// Decode DELTA_BYTE_ARRAY encoded strings
/// Returns `error.InvalidValueCount` when the data declares more than `max_values` values, and
/// `error.OutputTooLarge` when the values take more than `max_bytes` bytes.
pub fn decodeLimited(allocator: std.mem.Allocator, data: []const u8, max_values: usize, max_bytes: usize) Error!DecodeResult {
    if (data.len == 0) {
        return .{
            .values = &[_][]const u8{},
            .allocator = allocator,
        };
    }
    
    // Decode prefix lengths
    var prefix_decoder = delta_binary_packed.Decoder(i32).init(data, max_values);
    const prefix_lengths = try prefix_decoder.decode(allocator);
    defer allocator.free(prefix_lengths);
    
    const num_values = prefix_lengths.len;
    if (num_values == 0) {
        return .{
            .values = allocator.alloc([]const u8, 0) catch return error.OutOfMemory,
            .allocator = allocator,
        };
    }
    
    // Decode suffix lengths from remaining data
    var suffix_decoder = delta_binary_packed.Decoder(i32).init(data[prefix_decoder.pos..], max_values);
    const suffix_lengths = try suffix_decoder.decode(allocator);
    defer allocator.free(suffix_lengths);
    
    if (suffix_lengths.len != num_values) {
        return error.InsufficientData;
    }
    
    // Calculate total suffix bytes and validate
    var total_suffix_bytes: usize = 0;
    for (suffix_lengths) |len| {
        if (len < 0) {
            return error.InvalidSuffixLength;
        }
        const bytes = safe.castTo(usize, len) catch return error.InvalidSuffixLength;
        total_suffix_bytes = std.math.add(usize, total_suffix_bytes, bytes) catch return error.InsufficientData;
    }
    
    const suffix_data_start = std.math.add(usize, prefix_decoder.pos, suffix_decoder.pos) catch return error.InsufficientData;
    const suffix_data = data[suffix_data_start..];
    
    if (suffix_data.len < total_suffix_bytes) {
        return error.InsufficientData;
    }
    
    // Build result values
    const result = allocator.alloc([]const u8, num_values) catch return error.OutOfMemory;
    var initialized: usize = 0;
    errdefer {
        for (result[0..initialized]) |slice| allocator.free(slice);
        allocator.free(result);
    }
    
    var suffix_offset: usize = 0;
    var last_value: []const u8 = "";
    var decoded_bytes: usize = 0;
    
    for (0..num_values) |i| {
        const prefix_len = prefix_lengths[i];
        const suffix_len = suffix_lengths[i];
        
        if (prefix_len < 0) {
            return error.InvalidPrefixLength;
        }
        
        const prefix_length: usize = safe.castTo(usize, prefix_len) catch return error.InvalidPrefixLength;
        const suffix_length: usize = safe.castTo(usize, suffix_len) catch return error.InvalidSuffixLength;
        
        if (prefix_length > last_value.len) {
            return error.PrefixLengthTooLarge;
        }
        
        // Allocate space for this value
        const value_len = std.math.add(usize, prefix_length, suffix_length) catch return error.OutputTooLarge;
        if (value_len > max_bytes - decoded_bytes) return error.OutputTooLarge;
        decoded_bytes += value_len;
        const value = allocator.alloc(u8, value_len) catch return error.OutOfMemory;
        errdefer allocator.free(value);
        
        // Copy prefix from previous value
        @memcpy(value[0..prefix_length], last_value[0..prefix_length]);
        
        // Copy suffix from data
        @memcpy(value[prefix_length..], safe.slice(suffix_data, suffix_offset, suffix_length) catch return error.InsufficientData);
        
        result[i] = value;
        initialized += 1;
        last_value = value;
        suffix_offset += suffix_length;
    }
    
    return .{
        .values = result,
        .allocator = allocator,
    };
}

/// Result of decoding DELTA_BYTE_ARRAY
pub const DecodeResult = struct {
    values: [][]const u8,
    allocator: std.mem.Allocator,
    
    pub fn deinit(self: *DecodeResult) void {
        for (self.values) |slice| {
            const mutable: []u8 = @constCast(slice);
            self.allocator.free(mutable);
        }
        self.allocator.free(self.values);
    }
};

// =============================================================================
// Tests
// =============================================================================

test "delta byte array decodes prefixes and suffixes" {
    const allocator = std.testing.allocator;
    // Each DELTA_BINARY_PACKED run of lengths: block size 128, 4 mini-blocks, the count, the
    // first value and, with values, a block of one delta and bit widths of 0.
    const cases = [_]struct { data: []const u8, expected: []const []const u8 }{
        .{
            // Prefix lengths 0, 1, 2 and suffix lengths 1, 1, 1.
            .data = &.{ 0x80, 0x01, 0x04, 0x03, 0x00, 0x02, 0, 0, 0, 0, 0x80, 0x01, 0x04, 0x03, 0x02, 0x00, 0, 0, 0, 0, 'a', 'b', 'c' },
            .expected = &.{ "a", "ab", "abc" },
        },
        .{
            .data = &.{ 0x80, 0x01, 0x04, 0x03, 0x00, 0x00, 0, 0, 0, 0, 0x80, 0x01, 0x04, 0x03, 0x00, 0x00, 0, 0, 0, 0 },
            .expected = &.{ "", "", "" },
        },
        .{ .data = &.{ 0x80, 0x01, 0x04, 0x00, 0x00 }, .expected = &.{} },
    };
    for (cases) |case| {
        var result = try decode(allocator, case.data, 1 << 20);
        defer result.deinit();
        try std.testing.expectEqual(case.expected.len, result.values.len);
        for (case.expected, result.values) |expected, actual| try std.testing.expectEqualStrings(expected, actual);
    }
}
