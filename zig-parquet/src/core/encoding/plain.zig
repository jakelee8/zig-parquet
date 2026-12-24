//! PLAIN encoding decoder
//!
//! PLAIN is the simplest encoding in Parquet:
//! - Boolean: 1 bit per value, packed into bytes
//! - Int32/Int64: 4/8 bytes little-endian
//! - Float/Double: 4/8 bytes IEEE 754 little-endian
//! - ByteArray: 4-byte length prefix + bytes
//! - FixedLenByteArray: just the bytes (length known from schema)
//! - Int96: 12 bytes (legacy timestamp format)

const std = @import("std");
const safe = @import("../safe.zig");
const types = @import("../types.zig");
const Int96 = types.Int96;

/// Decode a boolean at the given index (booleans are bit-packed)
/// Returns error if index is out of bounds.
pub fn decodeBool(data: []const u8, index: usize) error{EndOfData}!bool {
    const byte_idx = index / 8;
    if (byte_idx >= data.len) return error.EndOfData;
    const bit_idx: u3 = @truncate(index); // index % 8
    return (data[byte_idx] >> bit_idx) & 1 == 1;
}

/// Reads the little-endian integer or IEEE 754 float at the start of `data`.
fn decodeNumber(comptime T: type, data: []const u8) !T {
    if (data.len < @sizeOf(T)) return error.EndOfData;
    return @bitCast(std.mem.readInt(@Int(.unsigned, @bitSizeOf(T)), data[0..@sizeOf(T)], .little));
}

/// Decode an i32 from the current position
pub fn decodeI32(data: []const u8) !i32 {
    return decodeNumber(i32, data);
}

/// Decode a u32 from the current position
pub fn decodeU32(data: []const u8) !u32 {
    return decodeNumber(u32, data);
}

/// Decode an i64 from the current position
pub fn decodeI64(data: []const u8) !i64 {
    return decodeNumber(i64, data);
}

/// Decode an f32 from the current position
pub fn decodeFloat(data: []const u8) !f32 {
    return decodeNumber(f32, data);
}

/// Decode an f64 from the current position
pub fn decodeDouble(data: []const u8) !f64 {
    return decodeNumber(f64, data);
}

/// Decode a byte array (returns slice and bytes consumed)
pub const ByteArrayResult = struct {
    value: []const u8,
    bytes_read: usize,
};

pub fn decodeByteArray(data: []const u8) !ByteArrayResult {
    const len: usize = try decodeU32(data);
    // decodeU32 checked data.len >= 4. Comparing with the bytes after the prefix, since
    // 4 + len overflows u32 for a length prefix of 0xfffffffc or more.
    if (data.len - 4 < len) return error.EndOfData;
    return .{
        .value = data[4..][0..len],
        .bytes_read = 4 + len,
    };
}

/// A streaming decoder for PLAIN-encoded values
pub fn PlainDecoder(comptime T: type) type {
    return struct {
        data: []const u8,
        pos: usize = 0,
        count: usize,
        current_index: usize = 0,

        const Self = @This();

        pub fn init(data: []const u8, count: usize) Self {
            return .{ .data = data, .count = count };
        }

        pub fn next(self: *Self) ?T {
            if (self.current_index >= self.count) return null;
            self.current_index += 1;

            if (T == bool) {
                return decodeBool(self.data, self.current_index - 1) catch null;
            } else if (T == i32 or T == i64 or T == f32 or T == f64) {
                const result = decodeNumber(T, self.data[self.pos..]) catch return null;
                self.pos += @sizeOf(T);
                return result;
            } else if (T == []const u8) {
                const result = decodeByteArray(self.data[self.pos..]) catch return null;
                self.pos += result.bytes_read;
                return result.value;
            } else if (T == f16) {
                // Float16: 2 bytes, IEEE 754 half-precision
                if (self.pos + 2 > self.data.len) return null;
                const bytes: [2]u8 = .{ self.data[self.pos], self.data[self.pos + 1] };
                const result: f16 = @bitCast(bytes);
                self.pos += 2;
                return result;
            } else if (T == Int96) {
                // Int96: 12 bytes (legacy timestamp format)
                const slice_12 = safe.slice(self.data, self.pos, 12) catch return null;
                const result = Int96.fromBytes(slice_12[0..12].*);
                self.pos += 12;
                return result;
            } else {
                @compileError("Unsupported type for PlainDecoder");
            }
        }

        pub fn remaining(self: *const Self) usize {
            return self.count - self.current_index;
        }
    };
}

// Tests
test "decode bool" {
    // Byte 0xB5 = 0b10110101 = bits 0,2,4,5,7 are set
    const data = [_]u8{0xB5};
    try std.testing.expect(try decodeBool(&data, 0) == true);
    try std.testing.expect(try decodeBool(&data, 1) == false);
    try std.testing.expect(try decodeBool(&data, 2) == true);
    try std.testing.expect(try decodeBool(&data, 3) == false);
    try std.testing.expect(try decodeBool(&data, 4) == true);
    try std.testing.expect(try decodeBool(&data, 5) == true);
    try std.testing.expect(try decodeBool(&data, 6) == false);
    try std.testing.expect(try decodeBool(&data, 7) == true);
    // Test out of bounds returns error
    try std.testing.expectError(error.EndOfData, decodeBool(&data, 8));
}

test "decode i32" {
    // 0x01020304 little-endian
    const data = [_]u8{ 0x04, 0x03, 0x02, 0x01 };
    try std.testing.expectEqual(@as(i32, 0x01020304), try decodeI32(&data));
}

test "decode f64" {
    // 1.5 in IEEE 754 double
    const data = [_]u8{ 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xF8, 0x3F };
    try std.testing.expectEqual(@as(f64, 1.5), try decodeDouble(&data));
}

test "decode byte array" {
    // Length 5, then "hello", and length 2, then "hi"
    const data = [_]u8{ 0x05, 0x00, 0x00, 0x00, 'h', 'e', 'l', 'l', 'o', 0x02, 0x00, 0x00, 0x00, 'h', 'i' };
    const result = try decodeByteArray(&data);
    try std.testing.expectEqualStrings("hello", result.value);
    try std.testing.expectEqual(@as(usize, 9), result.bytes_read);

    var decoder = PlainDecoder([]const u8).init(&data, 2);
    try std.testing.expectEqualStrings("hello", decoder.next().?);
    try std.testing.expectEqualStrings("hi", decoder.next().?);
}

test "PlainDecoder i32" {
    const data = [_]u8{
        0x01, 0x00, 0x00, 0x00, // 1
        0xFE, 0xFF, 0xFF, 0xFF, // -2
        0xFF, 0xFF, 0xFF, 0x7F, // 2147483647
    };
    var decoder = PlainDecoder(i32).init(&data, 3);
    try std.testing.expectEqual(@as(?i32, 1), decoder.next());
    try std.testing.expectEqual(@as(?i32, -2), decoder.next());
    try std.testing.expectEqual(@as(?i32, 2147483647), decoder.next());
    try std.testing.expectEqual(@as(?i32, null), decoder.next());
}

test "decodeByteArray with a length prefix of 0xffffffff is an error" {
    const data = [_]u8{ 0xff, 0xff, 0xff, 0xff, 'a', 'b' };
    try std.testing.expectError(error.EndOfData, decodeByteArray(&data));
}
