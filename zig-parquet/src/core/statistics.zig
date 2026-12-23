//! Statistics Builder
//!
//! Computes column statistics (min/max/null_count) during column writing. Min and max are
//! computed in the order that the format defines for the column's type (`ColumnOrder`), and
//! are PLAIN encoded.

const std = @import("std");
const format = @import("format.zig");
const Optional = @import("types.zig").Optional;
const geo = @import("geo/mod.zig");

const ColumnOrder = format.ColumnOrder;

/// PLAIN-encoded min and max.
pub const Bounds = struct { min: []const u8, max: []const u8 };

/// Holds the PLAIN encoding of the min and max of a numeric or boolean column.
pub const BoundsBuffer = [2][8]u8;

/// Statistics of the values of a column of the element type `T` in `order`. The min and max of
/// byte arrays are slices of the input, which must live until `build` or `bounds` is done.
pub fn StatisticsBuilder(comptime T: type) type {
    return struct {
        order: ColumnOrder,
        range: union(enum) {
            empty,
            range: struct { min: T, max: T },
            /// A value without an order was among the values, so no bounds hold.
            unknown,
        } = .empty,
        null_count: i64 = 0,
        value_count: i64 = 0,

        const Self = @This();

        /// How values are compared, chosen once per call from `T` and the order.
        const Comparison = enum {
            /// `<` of `T`; false is below true.
            natural,
            /// INT32 and INT64 as unsigned integers.
            unsigned,
            /// Unsigned bytes, first to last.
            lexical,
            /// Big-endian two's complement bytes.
            signed_bytes,
            /// Half-precision floats in two bytes.
            half,
            /// `T` and the order do not belong together.
            none,
        };

        pub fn init(order: ColumnOrder) Self {
            return .{ .order = order };
        }

        /// Update statistics with a slice of non-null values.
        pub fn update(self: *Self, values: []const T) void {
            self.value_count += @intCast(values.len);
            switch (self.comparison()) {
                inline else => |how| for (values) |v| self.take(how, v),
            }
        }

        /// Update statistics with a slice of Optional values.
        pub fn updateOptional(self: *Self, values: []const Optional(T)) void {
            switch (self.comparison()) {
                inline else => |how| for (values) |value| switch (value) {
                    .value => |v| {
                        self.value_count += 1;
                        self.take(how, v);
                    },
                    .null_value => self.null_count += 1,
                },
            }
        }

        /// Add to null count (for cases where nulls are tracked separately).
        pub fn addNulls(self: *Self, count: i64) void {
            self.null_count += count;
        }

        /// Takes in the bounds and counts of `other`, which has the same order.
        pub fn merge(self: *Self, other: Self) void {
            std.debug.assert(self.order == other.order);
            self.null_count += other.null_count;
            self.value_count += other.value_count;
            switch (other.range) {
                .empty => {},
                .unknown => self.range = .unknown,
                .range => |r| switch (self.comparison()) {
                    inline else => |how| {
                        self.take(how, r.min);
                        self.take(how, r.max);
                    },
                },
            }
        }

        fn comparison(self: *const Self) Comparison {
            return switch (T) {
                bool => if (self.order == .boolean) .natural else .none,
                i32 => switch (self.order) {
                    .int32 => .natural,
                    .uint32 => .unsigned,
                    else => .none,
                },
                i64 => switch (self.order) {
                    .int64 => .natural,
                    .uint64 => .unsigned,
                    else => .none,
                },
                f32 => if (self.order == .float) .natural else .none,
                f64 => if (self.order == .double) .natural else .none,
                []const u8 => switch (self.order) {
                    .bytes => .lexical,
                    .signed_bytes => .signed_bytes,
                    .float16 => .half,
                    else => .none,
                },
                else => @compileError("Unsupported type for statistics: " ++ @typeName(T)),
            };
        }

        /// Widens the range to `value`. NaN is left out, as the format asks.
        fn take(self: *Self, comptime how: Comparison, value: T) void {
            if (T == f32 or T == f64) if (std.math.isNan(value)) return;
            if (T == []const u8 and how == .half) {
                if (value.len != 2) {
                    self.range = .unknown;
                    return;
                }
                const half: f16 = @bitCast(std.mem.readInt(u16, value[0..2], .little));
                if (std.math.isNan(half)) return;
            }
            if (how == .none) {
                self.range = .unknown;
                return;
            }
            switch (self.range) {
                .empty => self.range = .{ .range = .{ .min = value, .max = value } },
                .range => |*r| {
                    if (less(how, value, r.min)) r.min = value;
                    if (less(how, r.max, value)) r.max = value;
                },
                .unknown => {},
            }
        }

        fn less(comptime how: Comparison, a: T, b: T) bool {
            if (T == bool) return @intFromBool(a) < @intFromBool(b);
            if (T == []const u8) return switch (how) {
                .lexical => std.mem.lessThan(u8, a, b),
                .signed_bytes => ColumnOrder.signed_bytes.compare(a, b) == .lt,
                // `take` passes only two-byte values that are not NaN.
                .half => ColumnOrder.float16.compare(a, b) == .lt,
                else => unreachable, // byte arrays have no other comparison
            };
            if (T == i32 or T == i64) if (how == .unsigned) {
                const Unsigned = @Int(.unsigned, @bitSizeOf(T));
                return @as(Unsigned, @bitCast(a)) < @as(Unsigned, @bitCast(b));
            };
            return a < b;
        }

        /// The bounds in their normal form, or null when there are none: a float zero is -0.0
        /// as min and +0.0 as max, and an empty decimal is the byte 0x00. The result points
        /// into `buffer`, the input values or static memory.
        pub fn bounds(self: *const Self, buffer: *BoundsBuffer) ?Bounds {
            const r = switch (self.range) {
                .range => |r| r,
                .empty, .unknown => return null,
            };
            if (T == []const u8) return .{
                .min = self.normalBytes(r.min, "\x00\x80"),
                .max = self.normalBytes(r.max, "\x00\x00"),
            };
            const is_float = T == f32 or T == f64;
            // A zero bound stands for both zeros, which compare equal here but not in every
            // reader.
            const min = if (is_float and r.min == 0) -0.0 else r.min;
            const max = if (is_float and r.max == 0) 0.0 else r.max;
            return .{ .min = plain(&buffer[0], min), .max = plain(&buffer[1], max) };
        }

        /// `zero` is the float16 zero of the sign that this bound takes.
        fn normalBytes(self: *const Self, value: []const u8, zero: []const u8) []const u8 {
            return switch (self.order) {
                .float16 => if (std.mem.readInt(u16, value[0..2], .little) & 0x7fff == 0) zero else value,
                .signed_bytes => if (value.len == 0) "\x00" else value,
                else => value,
            };
        }

        fn plain(buffer: *[8]u8, value: T) []const u8 {
            if (T == bool) {
                buffer[0] = @intFromBool(value);
                return buffer[0..1];
            }
            if (T == []const u8) unreachable; // byte arrays are their own encoding
            const Bits = @Int(.unsigned, @bitSizeOf(T));
            std.mem.writeInt(Bits, buffer[0..@sizeOf(T)], @bitCast(value), .little);
            return buffer[0..@sizeOf(T)];
        }

        /// The statistics, or null when no value and no null was seen. A min or max of a byte
        /// array longer than `max_bound_len` is omitted. The deprecated `min` and `max` are
        /// set only when the order is signed.
        pub fn build(self: *const Self, allocator: std.mem.Allocator, max_bound_len: ?usize) !?format.Statistics {
            if (self.value_count == 0 and self.null_count == 0) return null;
            var stats: format.Statistics = .{ .null_count = self.null_count };
            errdefer stats.deinit(allocator);

            var buffer: BoundsBuffer = undefined;
            const found = self.bounds(&buffer) orelse return stats;
            const limit = if (T == []const u8) max_bound_len orelse std.math.maxInt(usize) else std.math.maxInt(usize);
            if (found.min.len <= limit) {
                stats.min_value = try allocator.dupe(u8, found.min);
                if (self.order.isSigned()) stats.min = try allocator.dupe(u8, found.min);
            }
            if (found.max.len <= limit) {
                stats.max_value = try allocator.dupe(u8, found.max);
                if (self.order.isSigned()) stats.max = try allocator.dupe(u8, found.max);
            }
            return stats;
        }
    };
}

/// Geospatial statistics builder for GEOMETRY and GEOGRAPHY columns.
/// Computes bounding box and geometry types from WKB values.
/// Note: Min/max statistics are NOT written for geospatial types (undefined sort order).
pub const GeospatialStatisticsBuilder = struct {
    bbox_builder: geo.BoundingBoxBuilder,
    null_count: i64 = 0,
    allocator: std.mem.Allocator,

    const Self = @This();

    pub fn init(allocator: std.mem.Allocator) Self {
        return .{
            .bbox_builder = geo.BoundingBoxBuilder.init(allocator),
            .allocator = allocator,
        };
    }

    pub fn deinit(self: *Self) void {
        self.bbox_builder.deinit();
    }

    /// Update with a slice of WKB values.
    pub fn update(self: *Self, values: []const []const u8) void {
        for (values) |v| {
            self.bbox_builder.update(v);
        }
    }

    /// Update with a single WKB value.
    fn updateValue(self: *Self, value: []const u8) void {
        self.bbox_builder.update(value);
    }

    /// Update with a slice of nullable WKB values.
    fn updateNullable(self: *Self, values: []const ?[]const u8) void {
        for (values) |v| {
            if (v) |val| {
                self.bbox_builder.update(val);
            } else {
                self.null_count += 1;
            }
        }
    }

    /// Update with a slice of Optional WKB values (unified API).
    pub fn updateOptional(self: *Self, values: []const Optional([]const u8)) void {
        for (values) |v| {
            switch (v) {
                .value => |val| self.bbox_builder.update(val),
                .null_value => self.null_count += 1,
            }
        }
    }

    /// Add to null count.
    pub fn addNulls(self: *Self, count: i64) void {
        self.null_count += count;
    }

    /// Build regular Statistics (only null_count, no min/max for geospatial).
    pub fn buildStatistics(self: *const Self) ?format.Statistics {
        if (self.null_count > 0) {
            return format.Statistics{
                .null_count = self.null_count,
            };
        }
        return null;
    }

    /// Reset to initial state.
    pub fn reset(self: *Self) void {
        self.bbox_builder.reset();
        self.null_count = 0;
    }
};

// =============================================================================
// Tests
// =============================================================================

const testing = std.testing;

/// Expects the statistics of `values` in `order` to have the bounds `min` and `max`, or none
/// when they are null.
fn expectBounds(comptime T: type, order: ColumnOrder, values: []const T, min: ?[]const u8, max: ?[]const u8) !void {
    var builder = StatisticsBuilder(T).init(order);
    builder.update(values);
    var stats = (try builder.build(testing.allocator, null)).?;
    defer stats.deinit(testing.allocator);
    try testing.expectEqualDeep(min, stats.min_value);
    try testing.expectEqualDeep(max, stats.max_value);
    // The deprecated fields are set only in a signed order.
    try testing.expectEqualDeep(if (order.isSigned()) min else null, stats.min);
    try testing.expectEqualDeep(if (order.isSigned()) max else null, stats.max);
    try testing.expectEqual(0, stats.null_count);
}

test "bounds are computed in the column's order" {
    try expectBounds(i32, .int32, &.{ 5, -1, 3 }, "\xff\xff\xff\xff", "\x05\x00\x00\x00");
    try expectBounds(i32, .uint32, &.{ 5, -1, 3 }, "\x03\x00\x00\x00", "\xff\xff\xff\xff");
    try expectBounds(i64, .int64, &.{ -2, 1 }, "\xfe\xff\xff\xff\xff\xff\xff\xff", "\x01\x00\x00\x00\x00\x00\x00\x00");
    try expectBounds(i64, .uint64, &.{ -2, 1 }, "\x01\x00\x00\x00\x00\x00\x00\x00", "\xfe\xff\xff\xff\xff\xff\xff\xff");
    try expectBounds(bool, .boolean, &.{ true, false, true }, "\x00", "\x01");
    try expectBounds([]const u8, .bytes, &.{ "b", "\x80", "a" }, "a", "\x80");
    try expectBounds([]const u8, .signed_bytes, &.{ "\x00\x05", "\xfb", "\x01\x00" }, "\xfb", "\x01\x00");
    // float16: 1.0, -2.0, NaN, 0.5
    try expectBounds([]const u8, .float16, &.{ "\x00\x3c", "\x00\xc0", "\x00\x7e", "\x00\x38" }, "\x00\xc0", "\x00\x3c");
}

test "bounds are in their normal form" {
    const zero_f32 = "\x00\x00\x00\x00";
    const negative_zero_f32 = "\x00\x00\x00\x80";
    try expectBounds(f32, .float, &.{ 0.0, 0.0 }, negative_zero_f32, zero_f32);
    try expectBounds(f32, .float, &.{ -0.0, -0.0 }, negative_zero_f32, zero_f32);
    try expectBounds([]const u8, .float16, &.{"\x00\x00"}, "\x00\x80", "\x00\x00");
    try expectBounds([]const u8, .float16, &.{"\x00\x80"}, "\x00\x80", "\x00\x00");
    try expectBounds([]const u8, .signed_bytes, &.{""}, "\x00", "\x00");
    try expectBounds([]const u8, .signed_bytes, &.{ "", "\x05" }, "\x00", "\x05");
    try expectBounds([]const u8, .bytes, &.{""}, "", "");
}

test "NaN is left out of bounds, and only NaN gives none" {
    const nan = std.math.nan(f64);
    try expectBounds(f64, .double, &.{ nan, 3.0, nan, 1.0 }, "\x00\x00\x00\x00\x00\x00\xf0\x3f", "\x00\x00\x00\x00\x00\x00\x08\x40");
    try expectBounds(f64, .double, &.{ nan, nan }, null, null);
}

test "a value without an order makes the bounds unknown, before, after and through merge" {
    // A float16 value of a wrong length.
    try expectBounds([]const u8, .float16, &.{ "\x00\x3c", "x" }, null, null);
    try expectBounds([]const u8, .float16, &.{ "x", "\x00\x3c" }, null, null);
    // An element type that does not belong to the order, and no order.
    try expectBounds(i32, .none, &.{1}, null, null);
    try expectBounds(i32, .double, &.{1}, null, null);
    try expectBounds([]const u8, .none, &.{"a"}, null, null);

    const Builder = StatisticsBuilder([]const u8);
    var known: Builder = .init(.float16);
    known.update(&.{"\x00\x3c"});
    var unknown: Builder = .init(.float16);
    unknown.update(&.{"x"});
    var forward = known;
    forward.merge(unknown);
    var backward = unknown;
    backward.merge(known);
    var buffer: BoundsBuffer = undefined;
    try testing.expectEqual(null, forward.bounds(&buffer));
    try testing.expectEqual(null, backward.bounds(&buffer));
}

test "merge takes in the bounds and counts" {
    var first: StatisticsBuilder(i32) = .init(.uint32);
    first.updateOptional(&.{ .{ .value = 5 }, .null_value });
    var second: StatisticsBuilder(i32) = .init(.uint32);
    second.updateOptional(&.{ .{ .value = -1 }, .null_value, .{ .value = 2 } });
    var empty: StatisticsBuilder(i32) = .init(.uint32);
    empty.merge(first);
    empty.merge(second);
    var buffer: BoundsBuffer = undefined;
    try testing.expectEqualDeep(Bounds{ .min = "\x02\x00\x00\x00", .max = "\xff\xff\xff\xff" }, empty.bounds(&buffer));
    try testing.expectEqual(2, empty.null_count);
    try testing.expectEqual(3, empty.value_count);
}

test "build gives nothing without an entry, the null count without values, and bounds up to the limit" {
    var builder: StatisticsBuilder([]const u8) = .init(.bytes);
    try testing.expectEqual(null, try builder.build(testing.allocator, null));
    builder.addNulls(2);
    const nulls = (try builder.build(testing.allocator, null)).?;
    try testing.expectEqual(2, nulls.null_count);
    try testing.expectEqual(null, nulls.min_value);

    builder.update(&.{ "a", "bbbbb" });
    var stats = (try builder.build(testing.allocator, 4)).?;
    defer stats.deinit(testing.allocator);
    try testing.expectEqualStrings("a", stats.min_value.?);
    try testing.expectEqual(null, stats.max_value);
}
