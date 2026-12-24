//! DELTA_BYTE_ARRAY Encoder (Incremental Encoding)
//!
//! This encoding is used for byte arrays with common prefixes (sorted strings).
//! Each value is compared to the previous value to find the common prefix,
//! then only the suffix is stored.
//!
//! Structure:
//! - Prefix lengths encoded with DELTA_BINARY_PACKED (as i32)
//! - Suffix lengths encoded with DELTA_BINARY_PACKED (as i32)
//! - Suffix bytes concatenated
//!
//! For the first value, prefix_length is 0 and suffix is the entire value.
//!
//! Reference: https://parquet.apache.org/docs/file-format/data-pages/encodings/#delta-strings-delta_byte_array--7

const std = @import("std");
const safe = @import("../safe.zig");
const delta_binary_packed_encoder = @import("delta_binary_packed_encoder.zig");

pub const Error = error{
    OutOfMemory,
    ValueTooLarge,
};

/// Encode byte arrays using DELTA_BYTE_ARRAY (incremental) encoding
pub fn encode(allocator: std.mem.Allocator, values: []const []const u8) Error![]u8 {
    // Compute prefix lengths and suffixes
    const prefix_lengths = allocator.alloc(i32, values.len) catch return error.OutOfMemory;
    defer allocator.free(prefix_lengths);

    const suffix_lengths = allocator.alloc(i32, values.len) catch return error.OutOfMemory;
    defer allocator.free(suffix_lengths);

    // Collect suffixes
    var suffixes: std.ArrayList(u8) = .empty;
    defer suffixes.deinit(allocator);

    var prev_value: []const u8 = "";
    for (values, 0..) |value, i| {
        if (value.len > std.math.maxInt(i32)) return error.ValueTooLarge;
        const prefix_len = commonPrefixLength(prev_value, value);
    prefix_lengths[i] = safe.castTo(i32, prefix_len) catch unreachable; // prefix_len <= value.len <= maxInt(i32), checked above
    suffix_lengths[i] = safe.castTo(i32, value.len - prefix_len) catch unreachable; // value.len <= maxInt(i32) checked above, prefix_len <= value.len

        // Append suffix
        suffixes.appendSlice(allocator, value[prefix_len..]) catch return error.OutOfMemory;

        prev_value = value;
    }

    // Encode prefix lengths
    const encoded_prefixes = delta_binary_packed_encoder.encodeInt32(allocator, prefix_lengths) catch return error.OutOfMemory;
    defer allocator.free(encoded_prefixes);

    // Encode suffix lengths
    const encoded_suffixes = delta_binary_packed_encoder.encodeInt32(allocator, suffix_lengths) catch return error.OutOfMemory;
    defer allocator.free(encoded_suffixes);

    // Combine: prefix_lengths | suffix_lengths | suffix_bytes
    return std.mem.concat(allocator, u8, &.{ encoded_prefixes, encoded_suffixes, suffixes.items });
}

/// Find the length of the common prefix between two byte slices
fn commonPrefixLength(a: []const u8, b: []const u8) usize {
    const min_len = @min(a.len, b.len);
    var i: usize = 0;
    while (i < min_len and a[i] == b[i]) : (i += 1) {}
    return i;
}

// =============================================================================
// Tests
// =============================================================================

test "delta byte array round-trips" {
    const allocator = std.testing.allocator;
    const decoder = @import("delta_byte_array.zig");
    for ([_][]const []const u8{
        &.{},
        &.{"hello"},
        &.{ "apple", "application", "apply" },
        &.{ "abc", "xyz", "123" },
    }) |values| {
        const encoded = try encode(allocator, values);
        defer allocator.free(encoded);
        // No values still have the two headers of the lengths.
        try std.testing.expect(encoded.len > 0);
        var result = try decoder.decode(allocator, encoded, values.len);
        defer result.deinit();
        try std.testing.expectEqual(values.len, result.values.len);
        for (values, result.values) |expected, actual| try std.testing.expectEqualStrings(expected, actual);
    }
}

test "common prefix length" {
    try std.testing.expectEqual(@as(usize, 0), commonPrefixLength("", ""));
    try std.testing.expectEqual(@as(usize, 0), commonPrefixLength("abc", ""));
    try std.testing.expectEqual(@as(usize, 0), commonPrefixLength("", "abc"));
    try std.testing.expectEqual(@as(usize, 0), commonPrefixLength("abc", "xyz"));
    try std.testing.expectEqual(@as(usize, 3), commonPrefixLength("abc", "abcd"));
    try std.testing.expectEqual(@as(usize, 4), commonPrefixLength("abcd", "abcd"));
    try std.testing.expectEqual(@as(usize, 4), commonPrefixLength("apple", "application")); // "appl" is common
    try std.testing.expectEqual(@as(usize, 5), commonPrefixLength("apple", "apple"));
}
