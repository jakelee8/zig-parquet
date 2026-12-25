//! Geospatial type tests
//!
//! Tests for GEOMETRY/GEOGRAPHY logical types and for the bounding box that the writer puts
//! into the GeoParquet metadata. The tests of WKB, bounding boxes and that metadata are in
//! core/geo.

const std = @import("std");
const format = @import("../core/format.zig");
const schema = @import("../core/schema.zig");
const column_def = @import("../core/column_def.zig");
const parquet = @import("../lib.zig");

// =============================================================================
// Format Type Tests
// =============================================================================

test "EdgeInterpolationAlgorithm fromInt" {
    try std.testing.expectEqual(format.EdgeInterpolationAlgorithm.spherical, try format.EdgeInterpolationAlgorithm.fromInt(0));
    try std.testing.expectEqual(format.EdgeInterpolationAlgorithm.vincenty, try format.EdgeInterpolationAlgorithm.fromInt(1));
    try std.testing.expectEqual(format.EdgeInterpolationAlgorithm.karney, try format.EdgeInterpolationAlgorithm.fromInt(4));
    try std.testing.expectError(error.InvalidEdgeInterpolationAlgorithm, format.EdgeInterpolationAlgorithm.fromInt(5));
}

// =============================================================================
// ColumnDef Tests
// =============================================================================

test "ColumnDef geometry factory" {
    const col = column_def.ColumnDef.geometry("geom", true, "EPSG:4326");

    try std.testing.expectEqualStrings("geom", col.name);
    try std.testing.expectEqual(format.PhysicalType.byte_array, col.type_);
    try std.testing.expect(col.optional);

    const lt = col.logical_type.?;
    switch (lt) {
        .geometry => |g| {
            try std.testing.expectEqualStrings("EPSG:4326", g.crs.?);
        },
        else => return error.UnexpectedLogicalType,
    }
}

test "ColumnDef geography factory" {
    const col = column_def.ColumnDef.geography("geog", false, null, .karney);

    try std.testing.expectEqualStrings("geog", col.name);
    try std.testing.expectEqual(format.PhysicalType.byte_array, col.type_);
    try std.testing.expect(!col.optional);

    const lt = col.logical_type.?;
    switch (lt) {
        .geography => |g| {
            try std.testing.expect(g.crs == null);
            try std.testing.expectEqual(format.EdgeInterpolationAlgorithm.karney, g.algorithm.?);
        },
        else => return error.UnexpectedLogicalType,
    }
}

// =============================================================================
// SchemaNode Tests
// =============================================================================

test "SchemaNode geometry" {
    const node = schema.SchemaNode.geometry(null);

    const lt = node.getLogicalType();
    try std.testing.expect(lt != null);
    try std.testing.expectEqualStrings("GEOMETRY", lt.?.toString());
}

test "SchemaNode geography with CRS" {
    const node = schema.SchemaNode.geography("OGC:CRS84", .spherical);

    const lt = node.getLogicalType();
    try std.testing.expect(lt != null);
    try std.testing.expectEqualStrings("GEOGRAPHY", lt.?.toString());
}

// =============================================================================
// Writer Bbox Tracking Tests
// =============================================================================

/// WKB of the little-endian XY Point (x, y).
fn wkbPoint(x: f64, y: f64) [21]u8 {
    return [_]u8{ 0x01, 0x01, 0x00, 0x00, 0x00 } ++ @as([8]u8, @bitCast(x)) ++ @as([8]u8, @bitCast(y));
}

test "Writer tracks bbox for geometry column" {
    const allocator = std.testing.allocator;

    // Create a geometry column
    const columns = [_]column_def.ColumnDef{
        column_def.ColumnDef.geometry("geom", true, "EPSG:4326"),
    };

    // Initialize writer to buffer
    var writer = try parquet.writeToBuffer(allocator, &columns);
    defer writer.deinit();

    const wkb_point1 = wkbPoint(10.0, 20.0);
    const wkb_point2 = wkbPoint(100.0, 50.0);

    // Write geometry column with Optional values
    const values = [_]parquet.Optional([]const u8){
        .{ .value = &wkb_point1 },
        .{ .value = &wkb_point2 },
        .null_value,
    };
    try writer.writeColumnOptional([]const u8, 0, &values);

    // Close writer (this generates the GeoParquet metadata)
    try writer.close();

    // Get the output buffer
    const data = try writer.toOwnedSlice();
    defer allocator.free(data);

    // The GeoParquet metadata should include bbox
    // Check that the output contains "bbox" in the key-value metadata
    const has_bbox = std.mem.indexOf(u8, data, "bbox") != null;
    try std.testing.expect(has_bbox);
}
