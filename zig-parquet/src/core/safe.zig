//! Safe operations for hardening against malformed data.
//!
//! All operations return errors instead of causing undefined behavior.
//! This module enables the library's safety guarantee: no UB from malformed input.

const std = @import("std");

/// Safe cast to usize. Uses anytype to infer source type.
/// Returns error.IntegerOverflow when value is negative or would overflow.
pub fn cast(val: anytype) error{IntegerOverflow}!usize {
    return castTo(usize, val);
}

/// Safe cast to a specific target type (when target is not usize).
pub fn castTo(comptime Target: type, val: anytype) error{IntegerOverflow}!Target {
    return std.math.cast(Target, val) orelse error.IntegerOverflow;
}

/// Safe slice with bounds checking.
pub fn slice(data: []const u8, offset: usize, len: usize) error{EndOfData}![]const u8 {
    return sliceOf(u8, data, offset, len);
}

/// Generic safe slice for any element type.
pub fn sliceOf(comptime T: type, data: []const T, offset: usize, len: usize) error{EndOfData}![]const T {
    if (offset > data.len) return error.EndOfData;
    if (len > data.len - offset) return error.EndOfData;
    return data[offset..][0..len];
}

/// Generic safe mutable slice for any element type.
pub fn sliceMutOf(comptime T: type, data: []T, offset: usize, len: usize) error{EndOfData}![]T {
    if (offset > data.len) return error.EndOfData;
    if (len > data.len - offset) return error.EndOfData;
    return data[offset..][0..len];
}

/// Safe mutable slice with bounds checking.
pub fn sliceMut(data: []u8, offset: usize, len: usize) error{EndOfData}![]u8 {
    return sliceMutOf(u8, data, offset, len);
}

/// Safe array indexing.
pub fn get(comptime T: type, data: []const T, index: usize) error{EndOfData}!T {
    if (index >= data.len) return error.EndOfData;
    return data[index];
}

// Tests
test "cast rejects values that the target cannot hold" {
    try std.testing.expectEqual(@as(usize, 42), try cast(@as(i32, 42)));
    try std.testing.expectError(error.IntegerOverflow, cast(@as(i32, -1)));
    try std.testing.expectEqual(@as(u8, 200), try castTo(u8, @as(i32, 200)));
    try std.testing.expectError(error.IntegerOverflow, castTo(u8, @as(i32, 300)));
}

test "slice rejects a range past the end" {
    try std.testing.expectEqualStrings("ell", try slice("hello", 1, 3));
    try std.testing.expectError(error.EndOfData, slice("hello", 10, 1));
    try std.testing.expectError(error.EndOfData, slice("hello", 3, 5));
}

test "get rejects an index past the end" {
    const data = [_]u32{ 1, 2, 3 };
    try std.testing.expectEqual(@as(u32, 3), try get(u32, &data, 2));
    try std.testing.expectError(error.EndOfData, get(u32, &data, 3));
}
