//! Well-Known Binary (WKB) parser for geospatial data
//!
//! Parses ISO WKB to extract geometry types and coordinates for bounding box computation.
//! Based on OGC Simple Feature Access Part 1 (ISO 19125-1).
//!
//! Reference: Arrow C++ implementation in parquet/geospatial/util_internal.cc

const std = @import("std");
const safe = @import("../safe.zig");

/// Dimension variants from WKB type code (type / 1000)
pub const Dimensions = enum(u2) {
    xy = 0, // 2D
    xyz = 1, // 3D with Z
    xym = 2, // 3D with M
    xyzm = 3, // 4D

    fn coordCount(self: Dimensions) usize {
        return switch (self) {
            .xy => 2,
            .xyz, .xym => 3,
            .xyzm => 4,
        };
    }
};

/// Base geometry type (type % 1000)
pub const GeometryType = enum(u8) {
    point = 1,
    line_string = 2,
    polygon = 3,
    multi_point = 4,
    multi_line_string = 5,
    multi_polygon = 6,
    geometry_collection = 7,
};

pub const WkbError = error{
    UnexpectedEndOfData,
    InvalidGeometryType,
    InvalidDimensions,
    InvalidEndianByte,
    TrailingData,
    NestingTooDeep,
};

/// Geometries nested deeper than this are an error, so a malformed value cannot exhaust the
/// stack: each level of a geometry collection takes only 9 bytes.
const max_nesting_depth = 32;

/// Low-level WKB buffer reader
/// Mirrors Arrow's WKBBuffer class
pub const WkbBuffer = struct {
    data: []const u8,
    pos: usize = 0,

    const Self = @This();

    pub fn init(data: []const u8) Self {
        return .{ .data = data, .pos = 0 };
    }

    pub fn remaining(self: *const Self) usize {
        return self.data.len - self.pos;
    }

    fn take(self: *Self, comptime n: usize) WkbError!*const [n]u8 {
        if (self.remaining() < n) return error.UnexpectedEndOfData;
        const bytes = self.data[self.pos..][0..n];
        self.pos += n;
        return bytes;
    }

    fn readU8(self: *Self) WkbError!u8 {
        return (try self.take(1))[0];
    }

    fn readU32(self: *Self, swap: bool) WkbError!u32 {
        return std.mem.readInt(u32, try self.take(4), if (swap) .big else .little);
    }

    fn readF64(self: *Self, swap: bool) WkbError!f64 {
        return @bitCast(std.mem.readInt(u64, try self.take(8), if (swap) .big else .little));
    }
};

/// Accumulates bounding box and geometry types from WKB
/// Mirrors Arrow's WKBGeometryBounder class
pub const WkbGeometryBounder = struct {
    /// Bounding box in XYZM order
    /// Empty bounds: [+Inf, -Inf] per dimension
    min: [4]f64,
    max: [4]f64,

    /// The geometry types encountered: bit `dimensions * 7 + type - 1` for the type code
    /// `dimensions * 1000 + type`, of 7 types in 4 dimensions.
    geometry_types: u32,

    const Self = @This();
    const inf = std.math.inf(f64);

    pub fn init() Self {
        return .{
            .min = .{ inf, inf, inf, inf },
            .max = .{ -inf, -inf, -inf, -inf },
            .geometry_types = 0,
        };
    }

    pub fn reset(self: *Self) void {
        self.* = .init();
    }

    /// Parse WKB and accumulate bounds and geometry types
    /// Returns error for invalid WKB (caller should mark stats as invalid)
    pub fn mergeGeometry(self: *Self, wkb_bytes: []const u8) !void {
        var buf = WkbBuffer.init(wkb_bytes);
        try self.mergeGeometryInternal(&buf, 0);

        // Verify all bytes consumed
        if (buf.remaining() != 0) {
            return error.TrailingData;
        }
    }

    /// `depth` is the number of geometries around this one.
    fn mergeGeometryInternal(self: *Self, buf: *WkbBuffer, depth: usize) !void {
        if (depth > max_nesting_depth) return error.NestingTooDeep;
        // Read endian byte
        const endian_byte = try buf.readU8();
        const swap = switch (endian_byte) {
            0x01 => false, // Little endian (native on most systems)
            0x00 => true, // Big endian
            else => return error.InvalidEndianByte,
        };

        // Read geometry type
        const wkb_type = try buf.readU32(swap);
        const base_type = wkb_type % 1000;
        const dim_code = wkb_type / 1000;

        if (base_type < 1 or base_type > 7) return error.InvalidGeometryType;
        if (dim_code > 3) return error.InvalidDimensions;

        const geometry_type: GeometryType = @enumFromInt(safe.castTo(u8, base_type) catch return error.InvalidGeometryType);
        const dims: Dimensions = @enumFromInt(safe.castTo(u2, dim_code) catch return error.InvalidGeometryType);

        // Record geometry type at top level only (per Arrow convention)
        if (depth == 0) {
            // At most 3 * 7 + 6, with the two ranges checked above.
            const bit: u5 = safe.castTo(u5, dim_code * 7 + base_type - 1) catch unreachable;
            self.geometry_types |= @as(u32, 1) << bit;
        }

        // Parse geometry based on type
        switch (geometry_type) {
            .point => {
                // Point: single coordinate
                try self.mergeCoords(buf, 1, dims, swap);
            },
            .line_string => {
                // LineString: n coordinates
                const n_coords = try buf.readU32(swap);
                try self.mergeCoords(buf, n_coords, dims, swap);
            },
            .polygon => {
                // Polygon: n rings, each with m coordinates
                const n_rings = try buf.readU32(swap);
                for (0..n_rings) |_| {
                    const n_coords = try buf.readU32(swap);
                    try self.mergeCoords(buf, n_coords, dims, swap);
                }
            },
            .multi_point, .multi_line_string, .multi_polygon, .geometry_collection => {
                // Multi* and GeometryCollection: n child geometries
                const n_geoms = try buf.readU32(swap);
                for (0..n_geoms) |_| {
                    try self.mergeGeometryInternal(buf, depth + 1);
                }
            },
        }
    }

    /// Reads `n_coords` coordinates and widens the bounds by them.
    fn mergeCoords(self: *Self, buf: *WkbBuffer, n_coords: u32, dims: Dimensions, swap: bool) WkbError!void {
        // Checked before the loop, so that a count beyond the data changes no bound.
        if (n_coords > buf.remaining() / (dims.coordCount() * 8)) return error.UnexpectedEndOfData;

        for (0..n_coords) |_| {
            self.widen(0, try buf.readF64(swap));
            self.widen(1, try buf.readF64(swap));
            if (dims == .xyz or dims == .xyzm) self.widen(2, try buf.readF64(swap));
            if (dims == .xym or dims == .xyzm) self.widen(3, try buf.readF64(swap));
        }
    }

    /// NaN is no coordinate, by Arrow's convention: an empty point has all NaN.
    fn widen(self: *Self, dim: usize, value: f64) void {
        if (std.math.isNan(value)) return;
        self.min[dim] = @min(self.min[dim], value);
        self.max[dim] = @max(self.max[dim], value);
    }

    /// Check if a dimension is empty (min > max means no values seen)
    pub fn isEmpty(self: *const Self, dim: usize) bool {
        return std.math.isInf(self.min[dim] - self.max[dim]);
    }

    /// Get sorted list of geometry type codes
    pub fn getGeometryTypes(self: *const Self, allocator: std.mem.Allocator) ![]i32 {
        const count = @popCount(self.geometry_types);
        if (count == 0) return &.{};

        const types = try allocator.alloc(i32, count);
        var rest = self.geometry_types;
        // The lowest bit first gives the codes in ascending order.
        for (types) |*code| {
            const bit: i32 = @ctz(rest);
            code.* = @divTrunc(bit, 7) * 1000 + @rem(bit, 7) + 1;
            rest &= rest - 1;
        }
        return types;
    }
};

// =============================================================================
// Tests
// =============================================================================

test "WkbBuffer read primitives" {
    // Little-endian u32 (42) + f64 (1.5)
    const data = [_]u8{
        42, 0, 0, 0, // u32 = 42
        0, 0, 0, 0, 0, 0, 248, 63, // f64 = 1.5
    };
    var buf = WkbBuffer.init(&data);

    try std.testing.expectEqual(@as(u32, 42), try buf.readU32(false));
    try std.testing.expectApproxEqAbs(@as(f64, 1.5), try buf.readF64(false), 0.0001);
}

test "WkbGeometryBounder parse Point XY" {
    const allocator = std.testing.allocator;

    // WKB Point(1.0, 2.0)
    // Endian (1) + Type (1 = Point XY) + X + Y
    const wkb = [_]u8{
        0x01, // Little endian
        0x01, 0x00, 0x00, 0x00, // Type = 1 (Point XY)
    } ++ @as([8]u8, @bitCast(@as(f64, 1.0))) ++ @as([8]u8, @bitCast(@as(f64, 2.0)));

    var bounder = WkbGeometryBounder.init();

    try bounder.mergeGeometry(&wkb);

    try std.testing.expectApproxEqAbs(@as(f64, 1.0), bounder.min[0], 0.0001);
    try std.testing.expectApproxEqAbs(@as(f64, 1.0), bounder.max[0], 0.0001);
    try std.testing.expectApproxEqAbs(@as(f64, 2.0), bounder.min[1], 0.0001);
    try std.testing.expectApproxEqAbs(@as(f64, 2.0), bounder.max[1], 0.0001);

    // Check geometry types
    const types = try bounder.getGeometryTypes(allocator);
    defer allocator.free(types);
    try std.testing.expectEqual(@as(usize, 1), types.len);
    try std.testing.expectEqual(@as(i32, 1), types[0]); // Point = 1
}

test "WkbGeometryBounder parse LineString XY" {
    const allocator = std.testing.allocator;

    // WKB LineString with 3 points: (0,0), (10,5), (20,10)
    var wkb_data: [1 + 4 + 4 + 3 * 16]u8 = undefined;
    var pos: usize = 0;

    // Endian
    wkb_data[pos] = 0x01;
    pos += 1;

    // Type = 2 (LineString XY)
    std.mem.writeInt(u32, wkb_data[pos..][0..4], 2, .little);
    pos += 4;

    // Num points = 3
    std.mem.writeInt(u32, wkb_data[pos..][0..4], 3, .little);
    pos += 4;

    // Points
    const coords = [_][2]f64{ .{ 0, 0 }, .{ 10, 5 }, .{ 20, 10 } };
    for (coords) |c| {
        @memcpy(wkb_data[pos..][0..8], &@as([8]u8, @bitCast(c[0])));
        pos += 8;
        @memcpy(wkb_data[pos..][0..8], &@as([8]u8, @bitCast(c[1])));
        pos += 8;
    }

    var bounder = WkbGeometryBounder.init();

    try bounder.mergeGeometry(&wkb_data);

    try std.testing.expectApproxEqAbs(@as(f64, 0.0), bounder.min[0], 0.0001);
    try std.testing.expectApproxEqAbs(@as(f64, 20.0), bounder.max[0], 0.0001);
    try std.testing.expectApproxEqAbs(@as(f64, 0.0), bounder.min[1], 0.0001);
    try std.testing.expectApproxEqAbs(@as(f64, 10.0), bounder.max[1], 0.0001);

    const types = try bounder.getGeometryTypes(allocator);
    defer allocator.free(types);
    try std.testing.expectEqual(@as(i32, 2), types[0]); // LineString = 2
}

test "WkbGeometryBounder parse Point XYZ" {
    const allocator = std.testing.allocator;

    // WKB Point Z (1001) with coords (1, 2, 3)
    var wkb_data: [1 + 4 + 24]u8 = undefined;
    wkb_data[0] = 0x01; // Little endian
    std.mem.writeInt(u32, wkb_data[1..][0..4], 1001, .little); // Point Z
    @memcpy(wkb_data[5..][0..8], &@as([8]u8, @bitCast(@as(f64, 1.0))));
    @memcpy(wkb_data[13..][0..8], &@as([8]u8, @bitCast(@as(f64, 2.0))));
    @memcpy(wkb_data[21..][0..8], &@as([8]u8, @bitCast(@as(f64, 3.0))));

    var bounder = WkbGeometryBounder.init();

    try bounder.mergeGeometry(&wkb_data);

    try std.testing.expectApproxEqAbs(@as(f64, 1.0), bounder.min[0], 0.0001);
    try std.testing.expectApproxEqAbs(@as(f64, 2.0), bounder.min[1], 0.0001);
    try std.testing.expectApproxEqAbs(@as(f64, 3.0), bounder.min[2], 0.0001);
    try std.testing.expect(bounder.isEmpty(3)); // M dimension empty

    const types = try bounder.getGeometryTypes(allocator);
    defer allocator.free(types);
    try std.testing.expectEqual(@as(i32, 1001), types[0]); // Point Z = 1001
}

test "WkbGeometryBounder gives the geometry types in ascending order" {
    var bounder = WkbGeometryBounder.init();
    // Empty multi geometries and collections of the highest and lowest codes, one twice.
    for ([_]u32{ 3007, 1004, 4, 3007, 2005 }) |code| {
        var value = [_]u8{1} ++ @as([8]u8, @splat(0));
        std.mem.writeInt(u32, value[1..5], code, .little);
        try bounder.mergeGeometry(&value);
    }
    const types = try bounder.getGeometryTypes(std.testing.allocator);
    defer std.testing.allocator.free(types);
    try std.testing.expectEqualSlices(i32, &.{ 4, 1004, 2005, 3007 }, types);
}

test "WkbGeometryBounder empty after reset" {
    var bounder = WkbGeometryBounder.init();

    // All dimensions should be empty initially
    try std.testing.expect(bounder.isEmpty(0));
    try std.testing.expect(bounder.isEmpty(1));
    try std.testing.expect(bounder.isEmpty(2));
    try std.testing.expect(bounder.isEmpty(3));
}
