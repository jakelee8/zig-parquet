//! Arrow C Data Interface and Zig-friendly Arrow types
//!
//! This module provides:
//! - Arrow C Data Interface structs (ArrowSchema, ArrowArray) for zero-copy interop
//! - Zig-friendly ArrowColumn(T) wrapper for internal use
//! - The Arrow format strings of Zig types
//!
//! See: https://arrow.apache.org/docs/format/CDataInterface.html

const std = @import("std");
const builtin = @import("builtin");
const safe = @import("safe.zig");

// =============================================================================
// Arrow C Data Interface (ABI-compatible structs)
// =============================================================================

/// Arrow schema - describes the type of an array
/// See: https://arrow.apache.org/docs/format/CDataInterface.html#the-arrowschema-structure
pub const ArrowSchema = extern struct {
    /// Format string describing the data type
    format: [*:0]const u8,

    /// Optional name of the field
    name: ?[*:0]const u8,

    /// Optional metadata as Arrow-formatted key-value pairs
    metadata: ?[*:0]const u8,

    /// Flags (ARROW_FLAG_*)
    flags: i64,

    /// Number of children (for nested types)
    n_children: i64,

    /// Array of child schemas
    children: ?[*]*ArrowSchema,

    /// Dictionary schema (for dictionary-encoded arrays)
    dictionary: ?*ArrowSchema,

    /// Release callback - called when the consumer is done with the schema
    release: ?*const fn (*ArrowSchema) callconv(.c) void,

    /// Producer's private data
    private_data: ?*anyopaque,

    /// Check if this schema has been released
    pub fn isReleased(self: *const ArrowSchema) bool {
        return self.release == null;
    }

    /// Release the schema (call the release callback)
    pub fn doRelease(self: *ArrowSchema) void {
        if (self.release) |rel| {
            rel(self);
        }
    }
};

/// Arrow array - contains the actual data
/// See: https://arrow.apache.org/docs/format/CDataInterface.html#the-arrowarray-structure
pub const ArrowArray = extern struct {
    /// Number of elements in the array
    length: i64,

    /// Number of null values
    null_count: i64,

    /// Offset into buffers (for slicing)
    offset: i64,

    /// Number of buffers
    n_buffers: i64,

    /// Number of children (for nested types)
    n_children: i64,

    /// Array of buffer pointers
    /// Buffer 0 is always validity bitmap (or null if no nulls)
    buffers: [*]?*anyopaque,

    /// Array of child arrays
    children: ?[*]*ArrowArray,

    /// Dictionary values (for dictionary-encoded arrays)
    dictionary: ?*ArrowArray,

    /// Release callback - called when the consumer is done with the array
    release: ?*const fn (*ArrowArray) callconv(.c) void,

    /// Producer's private data
    private_data: ?*anyopaque,

    /// Check if this array has been released
    pub fn isReleased(self: *const ArrowArray) bool {
        return self.release == null;
    }

    /// Release the array (call the release callback)
    pub fn doRelease(self: *ArrowArray) void {
        if (self.release) |rel| {
            rel(self);
        }
    }
};

/// Arrow C Stream Interface -- an iterator that yields batches.
/// See: https://arrow.apache.org/docs/format/CStreamInterface.html
pub const ArrowArrayStream = extern struct {
    get_schema: ?*const fn (*ArrowArrayStream, *ArrowSchema) callconv(.c) c_int,
    get_next: ?*const fn (*ArrowArrayStream, *ArrowArray) callconv(.c) c_int,
    get_last_error: ?*const fn (*ArrowArrayStream) callconv(.c) ?[*:0]const u8,
    release: ?*const fn (*ArrowArrayStream) callconv(.c) void,
    private_data: ?*anyopaque,
};

// Arrow flags
pub const ARROW_FLAG_DICTIONARY_ORDERED: i64 = 1;
pub const ARROW_FLAG_NULLABLE: i64 = 2;
pub const ARROW_FLAG_MAP_KEYS_SORTED: i64 = 4;

/// The canonical extension type of UUIDs, whose storage is 16 bytes ("w:16").
pub const uuid_extension = "arrow.uuid";

const extension_name_key = "ARROW:extension:name";

/// `ArrowSchema.metadata` of `uuid_extension`: the number of pairs, then the length and the
/// bytes of each key and value, with the numbers as native-endian `i32`.
pub const uuid_metadata: [*:0]const u8 = @ptrCast(&(std.mem.toBytes(@as(i32, 1)) ++
    std.mem.toBytes(@as(i32, extension_name_key.len)) ++ extension_name_key.* ++
    std.mem.toBytes(@as(i32, uuid_extension.len)) ++ uuid_extension.* ++ [1]u8{0}));

/// The extension type that `metadata` names, or null. The metadata does not say how long it
/// is, so the caller answers for its lengths; a negative one is an error.
pub fn extensionName(metadata: ?[*]const u8) error{InvalidSchema}!?[]const u8 {
    var rest = metadata orelse return null;
    for (0..try takeMetadataInt(&rest)) |_| {
        const key = try takeMetadataBytes(&rest);
        const value = try takeMetadataBytes(&rest);
        if (std.mem.eql(u8, key, extension_name_key)) return value;
    }
    return null;
}

fn takeMetadataBytes(rest: *[*]const u8) error{InvalidSchema}![]const u8 {
    const len = try takeMetadataInt(rest);
    const bytes = rest.*[0..len];
    rest.* += len;
    return bytes;
}

fn takeMetadataInt(rest: *[*]const u8) error{InvalidSchema}!usize {
    const value = std.mem.readInt(i32, rest.*[0..4], builtin.cpu.arch.endian());
    rest.* += 4;
    return safe.cast(value) catch error.InvalidSchema;
}

// =============================================================================
// Zig-friendly Arrow Column
// =============================================================================

/// A Zig-friendly wrapper around Arrow's columnar memory layout.
/// Uses separate validity bitmap and dense value storage for memory efficiency.
///
/// Memory layout:
/// - validity: 1 bit per value, packed into bytes (LSB first)
/// - values: dense array of T, null positions contain undefined values
///
/// This uses ~50% less memory than Optional(T) for primitive types.
pub fn ArrowColumn(comptime T: type) type {
    return struct {
        /// Validity bitmap - 1 bit per value, packed (LSB first within each byte)
        /// null if there are no nulls in the column
        validity: ?[]u8,

        /// Dense values array - null positions have undefined values
        values: []T,

        /// Number of null values
        null_count: usize,

        /// Allocator used for memory
        allocator: std.mem.Allocator,

        const Self = @This();

        /// Initialize a new ArrowColumn with the given length.
        /// If has_nulls is true, allocates a validity bitmap.
        pub fn init(allocator: std.mem.Allocator, length: usize, has_nulls: bool) !Self {
            const validity = if (has_nulls) blk: {
                const bitmap_len = (std.math.add(usize, length, 7) catch return error.OutOfMemory) / 8;
                const bitmap = try allocator.alloc(u8, bitmap_len);
                // Default: all values are valid (bits set to 1)
                @memset(bitmap, 0xFF);
                break :blk bitmap;
            } else null;
            errdefer if (validity) |v| allocator.free(v);

            const values = try allocator.alloc(T, length);

            return .{
                .validity = validity,
                .values = values,
                .null_count = 0,
                .allocator = allocator,
            };
        }

        /// Free all memory associated with this column
        pub fn deinit(self: *Self) void {
            if (self.validity) |v| self.allocator.free(v);
            self.allocator.free(self.values);
            self.* = undefined;
        }

        /// Get the length of the column
        pub fn len(self: Self) usize {
            return self.values.len;
        }

        /// Check if the value at index i is null.
        /// Returns false for out-of-bounds indices.
        pub fn isNull(self: Self, i: usize) bool {
            if (i >= self.values.len) return false;
            const v = self.validity orelse return false;
            // A bit beyond the bitmap is no null.
            return i / 8 < v.len and !getBit(v, i);
        }

        /// Check if the value at index i is valid (not null).
        /// Returns true for out-of-bounds indices.
        pub fn isValid(self: Self, i: usize) bool {
            return !self.isNull(i);
        }

        /// Set the value at index i to null. No-op for out-of-bounds.
        pub fn setNull(self: *Self, i: usize) void {
            if (i >= self.values.len) return;
            const v = self.validity orelse return;
            if (getBit(v, i)) self.null_count += 1;
            clearBit(v, i);
        }

        /// Set the value at index i to valid (clear null bit). No-op for out-of-bounds.
        pub fn setValid(self: *Self, i: usize) void {
            if (i >= self.values.len) return;
            const v = self.validity orelse return;
            if (i / 8 >= v.len) return;
            if (!getBit(v, i) and self.null_count > 0) self.null_count -= 1;
            setBit(v, i);
        }

        /// Get the value at index i, returning null if the value is null or out-of-bounds.
        pub fn get(self: Self, i: usize) ?T {
            if (i >= self.values.len) return null;
            if (self.isNull(i)) return null;
            return self.values[i];
        }

        /// Set the value at index i. No-op for out-of-bounds.
        pub fn set(self: *Self, i: usize, value: ?T) void {
            if (i >= self.values.len) return;
            if (value) |v| {
                self.values[i] = v;
                self.setValid(i);
            } else {
                self.setNull(i);
            }
        }

        /// Get the Arrow format string for this type
        pub fn arrowFormat() [*:0]const u8 {
            return arrowFormatString(T);
        }
    };
}

// =============================================================================
// Validity Bitmap Utilities
// =============================================================================

/// The bit of entry `i` in its byte of a validity bitmap.
fn bitMask(i: usize) u8 {
    return @as(u8, 1) << @truncate(i); // the low 3 bits of `i`
}

/// Set a bit in a validity bitmap. No-op if i is out of bounds.
pub fn setBit(bitmap: []u8, i: usize) void {
    if (i / 8 >= bitmap.len) return;
    bitmap[i / 8] |= bitMask(i);
}

/// Clear a bit in a validity bitmap (mark as null). No-op if i is out of bounds.
pub fn clearBit(bitmap: []u8, i: usize) void {
    if (i / 8 >= bitmap.len) return;
    bitmap[i / 8] &= ~bitMask(i);
}

/// Get a bit from a validity bitmap (true = valid, false = null).
/// Returns false if i is out of bounds.
pub fn getBit(bitmap: []const u8, i: usize) bool {
    if (i / 8 >= bitmap.len) return false;
    return bitmap[i / 8] & bitMask(i) != 0;
}

/// Count the number of set bits (valid values) in a bitmap.
/// Clamps len to the bitmap capacity (bitmap.len * 8).
pub fn countValidBits(bitmap: []const u8, len: usize) usize {
    const clamped_len = @min(len, bitmap.len * 8);
    var count: usize = 0;
    for (0..clamped_len) |i| {
        if (getBit(bitmap, i)) count += 1;
    }
    return count;
}

/// Count the number of null values in a bitmap.
/// Clamps len to the bitmap capacity (bitmap.len * 8).
pub fn countNullBits(bitmap: []const u8, len: usize) usize {
    const clamped_len = @min(len, bitmap.len * 8);
    return clamped_len - countValidBits(bitmap, clamped_len);
}

// =============================================================================
// Arrow Format Strings
// =============================================================================

/// Get the Arrow format string for a Zig type
pub fn arrowFormatString(comptime T: type) [*:0]const u8 {
    return switch (T) {
        bool => "b",
        i8 => "c",
        u8 => "C",
        i16 => "s",
        u16 => "S",
        i32 => "i",
        u32 => "I",
        i64 => "l",
        u64 => "L",
        f32 => "f",
        f64 => "g",
        []const u8 => "u", // UTF-8 string
        else => @compileError("Unsupported type for Arrow format: " ++ @typeName(T)),
    };
}

test "ArrowColumn sets, clears and reads values, and ignores indices out of bounds" {
    const allocator = std.testing.allocator;

    var col = try ArrowColumn(i64).init(allocator, 3, true);
    defer col.deinit();
    col.set(0, 100);
    col.set(1, null);
    col.set(1, null);
    col.set(2, 300);
    try std.testing.expectEqual(@as(?i64, 100), col.get(0));
    try std.testing.expectEqual(@as(?i64, null), col.get(1));
    try std.testing.expectEqual(@as(usize, 1), col.null_count);
    col.setValid(1);
    col.setValid(1);
    try std.testing.expectEqual(@as(usize, 0), col.null_count);

    try std.testing.expectEqual(@as(?i64, null), col.get(10));
    try std.testing.expect(!col.isNull(10));
    col.set(10, 42);
    col.setNull(10);
    col.setValid(10);
    try std.testing.expectEqual(@as(usize, 0), col.null_count);

    // Without a bitmap every value is valid and none can be null.
    var dense = try ArrowColumn(i32).init(allocator, 1, false);
    defer dense.deinit();
    dense.set(0, 10);
    dense.setNull(0);
    try std.testing.expectEqual(@as(?i32, 10), dense.get(0));
}

test "validity bitmap utilities" {
    var bitmap = [_]u8{ 0xFF, 0xFF };

    clearBit(&bitmap, 5);
    clearBit(&bitmap, 8);
    try std.testing.expectEqualSlices(u8, &.{ 0xDF, 0xFE }, &bitmap);
    try std.testing.expect(!getBit(&bitmap, 5));
    try std.testing.expect(getBit(&bitmap, 4));
    setBit(&bitmap, 5);
    try std.testing.expect(getBit(&bitmap, 5));

    // Out of bounds: no bit is read or written, and the counts stop at the bitmap.
    try std.testing.expect(!getBit(&bitmap, 100));
    setBit(&bitmap, 100);
    clearBit(&bitmap, 100);
    try std.testing.expectEqual(@as(usize, 15), countValidBits(&bitmap, 1000));
    try std.testing.expectEqual(@as(usize, 1), countNullBits(&bitmap, 1000));
}
