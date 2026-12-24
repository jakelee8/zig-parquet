//! Map Encoder
//!
//! Flattens nested map structures into flat keys, values, and definition/repetition levels.
//!
//! For a standard map schema (map_col -> key_value -> key/value):
//!   Key column (REQUIRED):
//!     - def=0: map is null
//!     - def=1: map is empty
//!     - def=2: key is present (entry exists)
//!
//!   Value column (OPTIONAL):
//!     - def=0: map is null
//!     - def=1: map is empty
//!     - def=2: entry exists but value is null
//!     - def=3: value is present
//!
//!   Repetition levels (same for both):
//!     - rep=0: new map (new row)
//!     - rep=1: additional entry in same map

const std = @import("std");
const types = @import("types.zig");

pub const Optional = types.Optional;

/// A single map entry with key and optional value
pub fn MapEntry(comptime K: type, comptime V: type) type {
    return struct {
        key: K,
        value: Optional(V),
    };
}

/// Result of flattening a map column
pub fn FlattenedMap(comptime K: type, comptime V: type) type {
    return struct {
        /// Flat array of keys
        keys: []K,
        /// Flat array of non-null values
        values: []V,
        /// Definition levels for key column
        key_def_levels: []u32,
        /// Definition levels for value column
        value_def_levels: []u32,
        /// Repetition levels (same for both columns)
        rep_levels: []u32,
        /// Total number of slots
        num_slots: usize,

        allocator: std.mem.Allocator,

        const Self = @This();

        pub fn deinit(self: *Self) void {
            if (K == []const u8) {
                for (self.keys) |k| self.allocator.free(k);
            }
            if (V == []const u8) {
                for (self.values) |v| self.allocator.free(v);
            }
            self.allocator.free(self.keys);
            self.allocator.free(self.values);
            self.allocator.free(self.key_def_levels);
            self.allocator.free(self.value_def_levels);
            self.allocator.free(self.rep_levels);
        }
    };
}

/// Flatten a map column into keys, values, and levels.
///
/// Takes nested slices []Optional([]MapEntry(K, V)) and produces:
/// - Flat array of keys
/// - Flat array of non-null values
/// - Definition levels for key and value columns
/// - Repetition levels for both
///
/// For key column (max_def=2):
///   - def=0: map is null
///   - def=1: map is empty
///   - def=2: key present (entry exists)
///
/// For value column (max_def=3 if value_optional):
///   - def=0: map is null
///   - def=1: map is empty
///   - def=2: value is null
///   - def=3: value present
pub fn flattenMap(
    comptime K: type,
    comptime V: type,
    allocator: std.mem.Allocator,
    maps: []const Optional([]const MapEntry(K, V)),
    value_max_def: u8,
) !FlattenedMap(K, V) {

    std.debug.assert(value_max_def >= 2);

    // First pass: count total slots, keys, and values (checked arithmetic)
    var num_slots: usize = 0;
    var num_keys: usize = 0;
    var num_values: usize = 0;

    for (maps) |map_opt| {
        switch (map_opt) {
            .null_value => {
                num_slots = std.math.add(usize, num_slots, 1) catch return error.OutOfMemory;
            },
            .value => |entries| {
                // An empty map has one slot.
                num_slots = std.math.add(usize, num_slots, @max(entries.len, 1)) catch return error.OutOfMemory;
                // No more keys and values than slots, so their counts cannot overflow.
                num_keys += entries.len;
                for (entries) |entry| num_values += @intFromBool(entry.value == .value);
            },
        }
    }

    // Allocate result arrays
    var key_def_levels = try allocator.alloc(u32, num_slots);
    errdefer allocator.free(key_def_levels);

    var value_def_levels = try allocator.alloc(u32, num_slots);
    errdefer allocator.free(value_def_levels);

    var rep_levels = try allocator.alloc(u32, num_slots);
    errdefer allocator.free(rep_levels);

    var keys = try allocator.alloc(K, num_keys);
    var key_idx: usize = 0;
    errdefer {
        if (K == []const u8) {
            for (keys[0..key_idx]) |k| allocator.free(k);
        }
        allocator.free(keys);
    }

    var values = try allocator.alloc(V, num_values);
    var value_idx: usize = 0;
    errdefer {
        if (V == []const u8) {
            for (values[0..value_idx]) |v| allocator.free(v);
        }
        allocator.free(values);
    }

    // Second pass: fill in levels and values
    var slot_idx: usize = 0;

    for (maps) |map_opt| {
        switch (map_opt) {
            .null_value => {
                // Null map: key_def=0, value_def=0, rep=0
                key_def_levels[slot_idx] = 0;
                value_def_levels[slot_idx] = 0;
                rep_levels[slot_idx] = 0;
                slot_idx += 1;
            },
            .value => |entries| {
                if (entries.len == 0) {
                    // Empty map: key_def=1, value_def=1, rep=0
                    key_def_levels[slot_idx] = 1;
                    value_def_levels[slot_idx] = 1;
                    rep_levels[slot_idx] = 0;
                    slot_idx += 1;
                } else {
                    // Map with entries
                    for (entries, 0..) |entry, i| {
                        // rep=0 for first entry, rep=1 for subsequent
                        rep_levels[slot_idx] = if (i == 0) 0 else 1;

                        // Key is always present (REQUIRED)
                        key_def_levels[slot_idx] = 2;
                        keys[key_idx] = if (K == []const u8) try allocator.dupe(u8, entry.key) else entry.key;
                        key_idx += 1;

                        // Value may be null
                        switch (entry.value) {
                            .null_value => {
                                value_def_levels[slot_idx] = 2;
                            },
                            .value => |v| {
                                value_def_levels[slot_idx] = value_max_def;
                                values[value_idx] = if (V == []const u8) try allocator.dupe(u8, v) else v;
                                value_idx += 1;
                            },
                        }
                        slot_idx += 1;
                    }
                }
            },
        }
    }

    return FlattenedMap(K, V){
        .keys = keys,
        .values = values,
        .key_def_levels = key_def_levels,
        .value_def_levels = value_def_levels,
        .rep_levels = rep_levels,
        .num_slots = num_slots,
        .allocator = allocator,
    };
}

// =============================================================================
// Tests
// =============================================================================

test "flattenMap gives a slot to each entry, null map and empty map" {
    // [{a: x, b: null}, null, {}, {c: y}]
    const maps = [_]Optional([]const MapEntry([]const u8, []const u8)){
        .{ .value = &.{ .{ .key = "a", .value = .{ .value = "x" } }, .{ .key = "b", .value = .null_value } } },
        .null_value,
        .{ .value = &.{} },
        .{ .value = &.{.{ .key = "c", .value = .{ .value = "y" } }} },
    };
    // Every allocation in turn fails, and nothing leaks.
    try std.testing.checkAllAllocationFailures(std.testing.allocator, expectFlattened, .{&maps});
}

fn expectFlattened(allocator: std.mem.Allocator, maps: []const Optional([]const MapEntry([]const u8, []const u8))) !void {
    var result = try flattenMap([]const u8, []const u8, allocator, maps, 3);
    defer result.deinit();

    try std.testing.expectEqual(5, result.num_slots);
    try std.testing.expectEqualSlices(u32, &.{ 2, 2, 0, 1, 2 }, result.key_def_levels);
    try std.testing.expectEqualSlices(u32, &.{ 3, 2, 0, 1, 3 }, result.value_def_levels);
    try std.testing.expectEqualSlices(u32, &.{ 0, 1, 0, 0, 0 }, result.rep_levels);
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "a", "b", "c" }), result.keys);
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "x", "y" }), result.values);
}
