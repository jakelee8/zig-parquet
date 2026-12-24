//! DICTIONARY encoding support
//!
//! Dictionary encoding stores unique values in a dictionary page, then
//! references them by index in data pages. This is efficient for columns
//! with low cardinality (few unique values).
//!
//! The dictionary page contains PLAIN-encoded values.
//! Data pages contain RLE/bit-packed encoded indices.

const std = @import("std");
const plain = @import("plain.zig");
const rle = @import("rle.zig");
const safe = @import("../safe.zig");

/// Dictionary for string/binary values
pub const StringDictionary = struct {
    allocator: std.mem.Allocator,
    values: [][]const u8,
    owns_memory: bool,

    const Self = @This();

    /// Create a dictionary from PLAIN-encoded byte arrays
    pub fn fromPlain(allocator: std.mem.Allocator, data: []const u8, num_values: usize) !Self {
        // Each value has a 4-byte length; the count is checked before it sizes an allocation.
        if (num_values > data.len / 4) return error.EndOfData;
        var values = try allocator.alloc([]const u8, num_values);
        var initialized: usize = 0;
        errdefer {
            for (values[0..initialized]) |v| allocator.free(v);
            allocator.free(values);
        }

        var pos: usize = 0;
        for (0..num_values) |i| {
            const ba = try plain.decodeByteArray(data[pos..]);
            values[i] = try allocator.dupe(u8, ba.value);
            initialized += 1;
            pos += ba.bytes_read;
        }

        return .{
            .allocator = allocator,
            .values = values,
            .owns_memory = true,
        };
    }

    /// Look up a value by index
    pub fn get(self: *const Self, index: u32) ?[]const u8 {
        if (index >= self.values.len) return null;
        return self.values[index];
    }

    pub fn deinit(self: *Self) void {
        if (self.owns_memory) {
            for (self.values) |v| {
                self.allocator.free(v);
            }
        }
        self.allocator.free(self.values);
    }
};

/// Dictionary of values of one size, which `decodeValue` reads from their PLAIN encoding.
fn PlainDictionary(comptime T: type, comptime decodeValue: fn ([]const u8) error{EndOfData}!T) type {
    return struct {
        allocator: std.mem.Allocator,
        values: []T,

        const Self = @This();

        /// Create a dictionary from PLAIN-encoded values
        pub fn fromPlain(allocator: std.mem.Allocator, data: []const u8, num_values: usize) !Self {
            const required = std.math.mul(usize, num_values, @sizeOf(T)) catch return error.EndOfData;
            if (data.len < required) return error.EndOfData;

            const values = try allocator.alloc(T, num_values);
            errdefer allocator.free(values);

            for (values, 0..) |*value, i| {
                value.* = try decodeValue(data[i * @sizeOf(T) ..]);
            }

            return .{
                .allocator = allocator,
                .values = values,
            };
        }

        /// Look up a value by index
        pub fn get(self: *const Self, index: u32) ?T {
            if (index >= self.values.len) return null;
            return self.values[index];
        }

        pub fn deinit(self: *Self) void {
            self.allocator.free(self.values);
        }
    };
}

fn decodeInt96(data: []const u8) error{EndOfData}![12]u8 {
    return (try safe.slice(data, 0, 12))[0..12].*;
}

/// Dictionary for i32 values
pub const Int32Dictionary = PlainDictionary(i32, plain.decodeI32);
/// Dictionary for i64 values
pub const Int64Dictionary = PlainDictionary(i64, plain.decodeI64);
/// Dictionary for f32 (float) values
pub const Float32Dictionary = PlainDictionary(f32, plain.decodeFloat);
/// Dictionary for f64 (double) values
pub const Float64Dictionary = PlainDictionary(f64, plain.decodeDouble);
/// Dictionary for Int96 (legacy timestamp) values, raw 12-byte arrays
pub const Int96Dictionary = PlainDictionary([12]u8, decodeInt96);

/// Dictionary for fixed-length byte array values (e.g., float16, UUID)
pub const FixedByteArrayDictionary = struct {
    allocator: std.mem.Allocator,
    values: [][]const u8,
    fixed_len: usize,

    const Self = @This();

    /// Create a dictionary from PLAIN-encoded fixed-length byte arrays
    pub fn fromPlain(allocator: std.mem.Allocator, data: []const u8, num_values: usize, fixed_len: usize) !Self {
        const required = std.math.mul(usize, num_values, fixed_len) catch return error.EndOfData;
        if (data.len < required) return error.EndOfData;

        var values = try allocator.alloc([]const u8, num_values);
        var initialized: usize = 0;
        errdefer {
            for (values[0..initialized]) |v| allocator.free(v);
            allocator.free(values);
        }

        for (0..num_values) |i| {
            const start = i * fixed_len;
            values[i] = try allocator.dupe(u8, try safe.slice(data, start, fixed_len));
            initialized += 1;
        }

        return .{
            .allocator = allocator,
            .values = values,
            .fixed_len = fixed_len,
        };
    }

    /// Look up a value by index
    pub fn get(self: *const Self, index: u32) ?[]const u8 {
        if (index >= self.values.len) return null;
        return self.values[index];
    }

    pub fn deinit(self: *Self) void {
        for (self.values) |v| {
            self.allocator.free(v);
        }
        self.allocator.free(self.values);
    }
};

// Tests
test "StringDictionary basic" {
    const allocator = std.testing.allocator;

    // Create PLAIN-encoded dictionary data
    // Value 0: "hello" (5 bytes)
    // Value 1: "world" (5 bytes)
    const dict_data = [_]u8{
        5, 0, 0, 0, 'h', 'e', 'l', 'l', 'o',
        5, 0, 0, 0, 'w', 'o', 'r', 'l', 'd',
    };

    var dict = try StringDictionary.fromPlain(allocator, &dict_data, 2);
    defer dict.deinit();

    try std.testing.expectEqualStrings("hello", dict.get(0).?);
    try std.testing.expectEqualStrings("world", dict.get(1).?);
    try std.testing.expectEqual(@as(?[]const u8, null), dict.get(2));
}

test "Int32Dictionary basic" {
    const allocator = std.testing.allocator;

    // Create PLAIN-encoded dictionary data: [1, 2, 3]
    const dict_data = [_]u8{
        1, 0, 0, 0, // 1
        2, 0, 0, 0, // 2
        3, 0, 0, 0, // 3
    };

    var dict = try Int32Dictionary.fromPlain(allocator, &dict_data, 3);
    defer dict.deinit();

    try std.testing.expectEqual(@as(i32, 1), dict.get(0).?);
    try std.testing.expectEqual(@as(i32, 2), dict.get(1).?);
    try std.testing.expectEqual(@as(i32, 3), dict.get(2).?);
    try std.testing.expectEqual(@as(?i32, null), dict.get(3));
}

test "FixedByteArrayDictionary basic" {
    const allocator = std.testing.allocator;

    // 3 values of fixed_len=4: [0x01020304, 0x05060708, 0x090A0B0C]
    const dict_data = [_]u8{
        0x01, 0x02, 0x03, 0x04,
        0x05, 0x06, 0x07, 0x08,
        0x09, 0x0A, 0x0B, 0x0C,
    };

    var dict = try FixedByteArrayDictionary.fromPlain(allocator, &dict_data, 3, 4);
    defer dict.deinit();

    try std.testing.expectEqualSlices(u8, &.{ 0x01, 0x02, 0x03, 0x04 }, dict.get(0).?);
    try std.testing.expectEqualSlices(u8, &.{ 0x05, 0x06, 0x07, 0x08 }, dict.get(1).?);
    try std.testing.expectEqualSlices(u8, &.{ 0x09, 0x0A, 0x0B, 0x0C }, dict.get(2).?);
    try std.testing.expectEqual(@as(?[]const u8, null), dict.get(3));
}

test "Dictionary truncated data returns EndOfData" {
    const allocator = std.testing.allocator;

    const short_data = [_]u8{ 0x01, 0x02 };

    try std.testing.expectError(error.EndOfData, Int32Dictionary.fromPlain(allocator, &short_data, 100));
    try std.testing.expectError(error.EndOfData, Int64Dictionary.fromPlain(allocator, &short_data, 100));
    try std.testing.expectError(error.EndOfData, Float32Dictionary.fromPlain(allocator, &short_data, 100));
    try std.testing.expectError(error.EndOfData, Float64Dictionary.fromPlain(allocator, &short_data, 100));
    try std.testing.expectError(error.EndOfData, Int96Dictionary.fromPlain(allocator, &short_data, 100));
    try std.testing.expectError(error.EndOfData, FixedByteArrayDictionary.fromPlain(allocator, &short_data, 100, 8));

    // Overflow case: num_values so large that num_values * N overflows usize
    const max = std.math.maxInt(usize);
    try std.testing.expectError(error.EndOfData, Int32Dictionary.fromPlain(allocator, &short_data, max));
    try std.testing.expectError(error.EndOfData, FixedByteArrayDictionary.fromPlain(allocator, &short_data, max, 8));
}
