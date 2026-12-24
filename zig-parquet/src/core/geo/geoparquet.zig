//! GeoParquet metadata generation
//!
//! Generates the "geo" key-value metadata per GeoParquet 1.1 specification.
//! Reference: https://geoparquet.org/releases/v1.1.0/

const std = @import("std");
const format = @import("../format.zig");

/// Information about a geometry column for GeoParquet metadata
pub const GeoColumnInfo = struct {
    /// Column name
    name: []const u8,
    /// Coordinate Reference System (null = OGC:CRS84)
    crs: ?[]const u8 = null,
    /// Whether this is GEOGRAPHY (spherical edges) vs GEOMETRY (planar edges)
    is_geography: bool = false,
    /// Edge interpolation algorithm for GEOGRAPHY
    algorithm: ?format.EdgeInterpolationAlgorithm = null,
    /// Bounding box (null if not computed)
    bbox: ?format.BoundingBox = null,
    /// WKB geometry type codes encountered
    geometry_types: ?[]const i32 = null,
};

// ============================================================================
// JSON Metadata Structures (for serialization)
// ============================================================================

/// GeoParquet metadata root structure
const GeoMetadata = struct {
    version: []const u8 = "1.1.0",
    primary_column: []const u8,
    columns: std.json.ArrayHashMap(ColumnMetadata),
};

/// Per-column metadata
const ColumnMetadata = struct {
    encoding: []const u8 = "WKB",
    edges: ?[]const u8 = null,
    crs: []const u8 = "OGC:CRS84",
    geometry_types: ?[]const []const u8 = null,
    bbox: ?[]const f64 = null,
};

/// Generate GeoParquet "geo" metadata JSON
/// Caller owns returned memory.
pub fn generateMetadata(
    allocator: std.mem.Allocator,
    columns: []const GeoColumnInfo,
    primary_column: ?[]const u8,
) ![]u8 {
    // Holds what the JSON is made from.
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var col_map: std.StringArrayHashMapUnmanaged(ColumnMetadata) = .empty;
    for (columns) |col| {
        var col_meta = ColumnMetadata{
            .crs = col.crs orelse "OGC:CRS84",
        };

        // Edges (only for geography)
        if (col.is_geography) col_meta.edges = @tagName(col.algorithm orelse .spherical);

        // Geometry types - convert WKB codes to strings
        if (col.geometry_types) |types| {
            const names = try a.alloc([]const u8, types.len);
            for (names, types) |*name, t| name.* = wkbTypeToString(t);
            col_meta.geometry_types = names;
        }

        // Bbox
        if (col.bbox) |bbox| {
            col_meta.bbox = try a.dupe(f64, &.{ bbox.xmin, bbox.ymin, bbox.xmax, bbox.ymax });
        }

        try col_map.put(a, col.name, col_meta);
    }

    const metadata = GeoMetadata{
        .primary_column = primary_column orelse if (columns.len > 0) columns[0].name else "",
        .columns = .{ .map = col_map },
    };

    // Serialize to JSON
    var out: std.Io.Writer.Allocating = .init(allocator);
    errdefer out.deinit();

    try std.json.Stringify.value(metadata, .{}, &out.writer);

    return out.toOwnedSlice();
}

/// The GeoParquet names of each base type, without and with the Z, M and ZM suffixes.
const type_names = blk: {
    var names: [8][4][]const u8 = undefined;
    for (&names, [_][]const u8{ "Unknown", "Point", "LineString", "Polygon", "MultiPoint", "MultiLineString", "MultiPolygon", "GeometryCollection" }) |*row, base| {
        row.* = .{ base, base ++ " Z", base ++ " M", base ++ " ZM" };
    }
    break :blk names;
};

/// Convert WKB geometry type code to GeoParquet type name string
fn wkbTypeToString(wkb_type: i32) []const u8 {
    const base_type = @mod(wkb_type, 1000);
    const dim_code = @divTrunc(wkb_type, 1000);
    if (dim_code < 0 or dim_code > 3) return "Unknown";
    const base: usize = if (base_type >= 1 and base_type <= 7) @intCast(base_type) else 0;
    return type_names[base][@intCast(dim_code)];
}

// =============================================================================
// Tests
// =============================================================================

/// Parse generated metadata for testing
fn parseTestMetadata(allocator: std.mem.Allocator, json_bytes: []const u8) !std.json.Parsed(GeoMetadata) {
    return std.json.parseFromSlice(GeoMetadata, allocator, json_bytes, .{});
}

test "generateMetadata single column" {
    const allocator = std.testing.allocator;

    const columns = [_]GeoColumnInfo{
        .{
            .name = "geometry",
            .geometry_types = &.{ 1, 3 },
        },
    };

    const json = try generateMetadata(allocator, &columns, null);
    defer allocator.free(json);

    var parsed = try parseTestMetadata(allocator, json);
    defer parsed.deinit();

    const meta = parsed.value;
    try std.testing.expectEqualStrings("1.1.0", meta.version);
    try std.testing.expectEqualStrings("geometry", meta.primary_column);

    const col = meta.columns.map.get("geometry") orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("WKB", col.encoding);
    try std.testing.expectEqualStrings("OGC:CRS84", col.crs);

    const types = col.geometry_types orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(usize, 2), types.len);
    try std.testing.expectEqualStrings("Point", types[0]);
    try std.testing.expectEqualStrings("Polygon", types[1]);
}

test "generateMetadata with bbox" {
    const allocator = std.testing.allocator;

    const columns = [_]GeoColumnInfo{
        .{
            .name = "geom",
            .bbox = .{
                .xmin = -180,
                .xmax = 180,
                .ymin = -90,
                .ymax = 90,
            },
        },
    };

    const json = try generateMetadata(allocator, &columns, null);
    defer allocator.free(json);

    var parsed = try parseTestMetadata(allocator, json);
    defer parsed.deinit();

    const col = parsed.value.columns.map.get("geom") orelse return error.TestUnexpectedResult;
    const bbox = col.bbox orelse return error.TestUnexpectedResult;

    try std.testing.expectEqual(@as(usize, 4), bbox.len);
    try std.testing.expectEqual(@as(f64, -180), bbox[0]);
    try std.testing.expectEqual(@as(f64, -90), bbox[1]);
    try std.testing.expectEqual(@as(f64, 180), bbox[2]);
    try std.testing.expectEqual(@as(f64, 90), bbox[3]);
}

test "generateMetadata geography" {
    const allocator = std.testing.allocator;

    const columns = [_]GeoColumnInfo{
        .{
            .name = "geo",
            .is_geography = true,
            .algorithm = .vincenty,
        },
    };

    const json = try generateMetadata(allocator, &columns, null);
    defer allocator.free(json);

    var parsed = try parseTestMetadata(allocator, json);
    defer parsed.deinit();

    const col = parsed.value.columns.map.get("geo") orelse return error.TestUnexpectedResult;
    const edges = col.edges orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("vincenty", edges);
}
