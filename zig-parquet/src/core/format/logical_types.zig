//! Logical Types for Parquet
//!
//! Logical types provide semantic meaning to physical types.
//! For example, a TIMESTAMP is an INT64 with time semantics.

const std = @import("std");
const safe = @import("../safe.zig");
const thrift = @import("../thrift/mod.zig");

/// Edge interpolation algorithm for Geography logical type
/// Thrift enum EdgeInterpolationAlgorithm
pub const EdgeInterpolationAlgorithm = enum(u8) {
    spherical = 0,
    vincenty = 1,
    thomas = 2,
    andoyer = 3,
    karney = 4,

    pub fn fromInt(value: i32) !EdgeInterpolationAlgorithm {
        return std.enums.fromInt(EdgeInterpolationAlgorithm, value) orelse error.InvalidEdgeInterpolationAlgorithm;
    }
};

/// Geometry logical type annotation (Thrift field 17 in LogicalType)
/// Geospatial features in WKB format with linear/planar edge interpolation
pub const GeometryType = struct {
    /// Coordinate Reference System identifier. Default is "OGC:CRS84"
    crs: ?[]const u8 = null,
};

/// Geography logical type annotation (Thrift field 18 in LogicalType)
/// Geospatial features in WKB format with explicit edge interpolation algorithm
pub const GeographyType = struct {
    /// Coordinate Reference System identifier. Default is "OGC:CRS84"
    crs: ?[]const u8 = null,
    /// Edge interpolation algorithm. Default is spherical
    algorithm: ?EdgeInterpolationAlgorithm = null,
};

/// Time units for TIMESTAMP and TIME logical types
pub const TimeUnit = enum {
    millis,
    micros,
    nanos,

    pub fn thriftFieldId(self: TimeUnit) u8 {
        return switch (self) {
            .millis => 1,
            .micros => 2,
            .nanos => 3,
        };
    }
};

/// Timestamp logical type - INT64 with time semantics
pub const TimestampType = struct {
    is_adjusted_to_utc: bool,
    unit: TimeUnit,
};

/// Time logical type - INT32 (millis) or INT64 (micros/nanos)
pub const TimeType = struct {
    is_adjusted_to_utc: bool,
    unit: TimeUnit,
};

/// Decimal logical type - requires precision and scale
/// Physical type: INT32 (precision <= 9), INT64 (precision <= 18), or FIXED_LEN_BYTE_ARRAY
pub const DecimalType = struct {
    precision: i32, // Total digits
    scale: i32, // Digits after decimal point
};

/// Integer logical type - signed/unsigned with bit width
/// Physical type: INT32 (8/16/32 bit) or INT64 (64 bit)
pub const IntType = struct {
    bit_width: i8, // 8, 16, 32, or 64
    is_signed: bool,
};

/// Logical type union - field 10 in SchemaElement
/// Per Parquet spec, this is a Thrift union with specific field IDs
pub const LogicalType = union(enum) {
    /// Frees the CRS string of a GEOMETRY or GEOGRAPHY type read from a file (`parse`
    /// allocates it). Types built in code with a CRS they own must not be freed this way.
    pub fn deinit(self: LogicalType, allocator: std.mem.Allocator) void {
        switch (self) {
            .geometry => |g| if (g.crs) |c| allocator.free(c),
            .geography => |g| if (g.crs) |c| allocator.free(c),
            else => {},
        }
    }

    string, // Field 1: UTF8 string (empty struct)
    enum_, // Field 4: Enum (empty struct)
    decimal: DecimalType, // Field 5: Decimal with precision/scale
    date, // Field 6: Days since epoch (empty struct)
    time: TimeType, // Field 7
    timestamp: TimestampType, // Field 8
    // Field 9 is reserved for Interval
    int: IntType, // Field 10: Integer with bit width and signedness
    json, // Field 12: JSON (empty struct)
    bson, // Field 13: BSON (empty struct)
    uuid, // Field 14: UUID (empty struct)
    float16, // Field 15: IEEE 754 half-precision float (empty struct)
    // Field 16: VARIANT (not implemented)
    geometry: GeometryType, // Field 17: Geometry with WKB encoding
    geography: GeographyType, // Field 18: Geography with WKB encoding

    const Self = @This();

    /// Parse LogicalType from Thrift Compact Protocol
    pub fn parse(allocator: std.mem.Allocator, reader: *thrift.CompactReader) !?Self {
        const saved_field_id = reader.last_field_id;
        reader.resetFieldTracking();

        var result: ?Self = null;
        errdefer if (result) |r| r.deinit(allocator);

        while (try reader.readFieldHeader()) |field| {
            const member: Self = switch (field.field_id) {
                1 => try emptyMember(reader, .string),
                4 => try emptyMember(reader, .enum_),
                5 => .{ .decimal = try parseDecimalType(reader) },
                6 => try emptyMember(reader, .date),
                7 => .{ .time = try parseTimeType(TimeType, reader) },
                8 => .{ .timestamp = try parseTimeType(TimestampType, reader) },
                // Field 9 is reserved for Interval
                10 => .{ .int = try parseIntType(reader) },
                12 => try emptyMember(reader, .json),
                13 => try emptyMember(reader, .bson),
                14 => try emptyMember(reader, .uuid),
                15 => try emptyMember(reader, .float16),
                17 => .{ .geometry = try parseGeoType(GeometryType, allocator, reader) },
                18 => .{ .geography = try parseGeoType(GeographyType, allocator, reader) },
                else => {
                    try reader.skip(field.field_type);
                    continue;
                },
            };
            if (result) |prev| prev.deinit(allocator);
            result = member;
        }

        reader.last_field_id = saved_field_id;
        return result;
    }

    /// Serialize LogicalType to Thrift Compact Protocol
    pub fn serialize(self: *const Self, writer: *thrift.CompactWriter) !void {
        const saved = writer.saveFieldId();
        writer.resetFieldTracking();

        switch (self.*) {
            .string => try writeEmptyStruct(writer, 1),
            .enum_ => try writeEmptyStruct(writer, 4),
            .decimal => |d| {
                try writer.writeFieldHeader(5, .struct_);
                try serializeDecimalType(&d, writer);
            },
            .date => try writeEmptyStruct(writer, 6),
            .time => |t| {
                try writer.writeFieldHeader(7, .struct_);
                try serializeTimeType(t, writer);
            },
            .timestamp => |ts| {
                try writer.writeFieldHeader(8, .struct_);
                try serializeTimeType(ts, writer);
            },
            .int => |i| {
                try writer.writeFieldHeader(10, .struct_);
                try serializeIntType(&i, writer);
            },
            .json => try writeEmptyStruct(writer, 12),
            .bson => try writeEmptyStruct(writer, 13),
            .uuid => try writeEmptyStruct(writer, 14),
            .float16 => try writeEmptyStruct(writer, 15),
            .geometry => |g| {
                try writer.writeFieldHeader(17, .struct_);
                try serializeGeoType(g, writer);
            },
            .geography => |g| {
                try writer.writeFieldHeader(18, .struct_);
                try serializeGeoType(g, writer);
            },
        }

        try writer.writeStructEnd();
        writer.restoreFieldId(saved);
    }

    /// Get a human-readable string representation
    pub fn toString(self: Self) []const u8 {
        return switch (self) {
            .string => "STRING",
            .enum_ => "ENUM",
            .decimal => "DECIMAL",
            .date => "DATE",
            .time => "TIME",
            .timestamp => "TIMESTAMP",
            .int => "INT",
            .json => "JSON",
            .bson => "BSON",
            .uuid => "UUID",
            .float16 => "FLOAT16",
            .geometry => "GEOMETRY",
            .geography => "GEOGRAPHY",
        };
    }

    /// Get detailed string with parameters
    pub fn toDetailedString(self: Self, buf: []u8) []const u8 {
        return switch (self) {
            .string, .enum_, .date, .json, .bson, .uuid, .float16 => self.toString(),
            .decimal => |d| std.fmt.bufPrint(buf, "DECIMAL({},{})", .{ d.precision, d.scale }) catch "DECIMAL(?)",
            .time => |t| std.fmt.bufPrint(buf, "TIME({s}, {s})", .{ utcName(t.is_adjusted_to_utc), unitName(t.unit) }) catch "TIME(?)",
            .timestamp => |ts| std.fmt.bufPrint(buf, "TIMESTAMP({s}, {s})", .{ utcName(ts.is_adjusted_to_utc), unitName(ts.unit) }) catch "TIMESTAMP(?)",
            .int => |i| blk: {
                const signed_str = if (i.is_signed) "signed" else "unsigned";
                break :blk std.fmt.bufPrint(buf, "INT({},{s})", .{ i.bit_width, signed_str }) catch "INT(?)";
            },
            .geometry => |g| if (g.crs) |crs|
                std.fmt.bufPrint(buf, "GEOMETRY({s})", .{crs}) catch "GEOMETRY(?)"
            else
                "GEOMETRY",
            .geography => |g| blk: {
                const algo_str = @tagName(g.algorithm orelse .spherical);
                break :blk if (g.crs) |crs|
                    std.fmt.bufPrint(buf, "GEOGRAPHY({s}, {s})", .{ crs, algo_str }) catch "GEOGRAPHY(?)"
                else
                    std.fmt.bufPrint(buf, "GEOGRAPHY({s})", .{algo_str}) catch "GEOGRAPHY(?)";
            },
        };
    }

    fn utcName(is_adjusted_to_utc: bool) []const u8 {
        return if (is_adjusted_to_utc) "UTC" else "LOCAL";
    }

    fn unitName(unit: TimeUnit) []const u8 {
        return switch (unit) {
            .millis => "MILLIS",
            .micros => "MICROS",
            .nanos => "NANOS",
        };
    }
};

// Helper functions for parsing nested types

/// Reads a member of the union that is an empty struct.
fn emptyMember(reader: *thrift.CompactReader, member: LogicalType) !LogicalType {
    try reader.skip(.struct_);
    return member;
}

fn parseTimeUnit(reader: *thrift.CompactReader) !TimeUnit {
    const saved = reader.last_field_id;
    reader.resetFieldTracking();

    var unit: TimeUnit = .millis; // default

    while (try reader.readFieldHeader()) |field| {
        switch (field.field_id) {
            1 => {
                try reader.skip(.struct_); // MILLIS empty struct
                unit = .millis;
            },
            2 => {
                try reader.skip(.struct_); // MICROS empty struct
                unit = .micros;
            },
            3 => {
                try reader.skip(.struct_); // NANOS empty struct
                unit = .nanos;
            },
            else => try reader.skip(field.field_type),
        }
    }

    reader.last_field_id = saved;
    return unit;
}

/// TIME and TIMESTAMP have the same fields.
fn parseTimeType(comptime T: type, reader: *thrift.CompactReader) !T {
    const saved = reader.last_field_id;
    reader.resetFieldTracking();

    var t = T{
        .is_adjusted_to_utc = false,
        .unit = .millis,
    };

    while (try reader.readFieldHeader()) |field| {
        switch (field.field_id) {
            1 => t.is_adjusted_to_utc = field.field_type == .bool_true,
            2 => t.unit = try parseTimeUnit(reader),
            else => try reader.skip(field.field_type),
        }
    }

    reader.last_field_id = saved;
    return t;
}

fn parseDecimalType(reader: *thrift.CompactReader) !DecimalType {
    const saved = reader.last_field_id;
    reader.resetFieldTracking();

    var d = DecimalType{
        .precision = 0,
        .scale = 0,
    };

    while (try reader.readFieldHeader()) |field| {
        switch (field.field_id) {
            1 => d.scale = try reader.readI32(),
            2 => d.precision = try reader.readI32(),
            else => try reader.skip(field.field_type),
        }
    }

    reader.last_field_id = saved;
    return d;
}

fn parseIntType(reader: *thrift.CompactReader) !IntType {
    const saved = reader.last_field_id;
    reader.resetFieldTracking();

    var i = IntType{
        .bit_width = 32,
        .is_signed = true,
    };

    while (try reader.readFieldHeader()) |field| {
        switch (field.field_id) {
            1 => i.bit_width = safe.castTo(i8, try reader.readByte()) catch return error.IntegerOverflow,
            2 => i.is_signed = field.field_type == .bool_true,
            else => try reader.skip(field.field_type),
        }
    }

    reader.last_field_id = saved;
    return i;
}

/// GEOMETRY and GEOGRAPHY have a CRS; only GEOGRAPHY has an algorithm.
fn parseGeoType(comptime T: type, allocator: std.mem.Allocator, reader: *thrift.CompactReader) !T {
    const saved = reader.last_field_id;
    reader.resetFieldTracking();

    var g = T{};
    errdefer if (g.crs) |c| allocator.free(c);

    while (try reader.readFieldHeader()) |field| {
        switch (field.field_id) {
            1 => {
                const crs = try allocator.dupe(u8, try reader.readString());
                if (g.crs) |prev| allocator.free(prev);
                g.crs = crs;
            },
            2 => if (@hasField(T, "algorithm")) {
                g.algorithm = try EdgeInterpolationAlgorithm.fromInt(try reader.readI32());
            } else try reader.skip(field.field_type),
            else => try reader.skip(field.field_type),
        }
    }

    reader.last_field_id = saved;
    return g;
}

// Helper functions for serializing nested types

/// Writes a field that holds an empty struct.
fn writeEmptyStruct(writer: *thrift.CompactWriter, field_id: i16) !void {
    try writer.writeFieldHeader(field_id, .struct_);
    try writer.writeStructEnd();
}

fn serializeTimeUnit(unit: TimeUnit, writer: *thrift.CompactWriter) !void {
    const saved = writer.saveFieldId();
    writer.resetFieldTracking();
    try writeEmptyStruct(writer, unit.thriftFieldId());
    try writer.writeStructEnd();
    writer.restoreFieldId(saved);
}

/// TIME and TIMESTAMP have the same fields: `isAdjustedToUTC` and `unit`, both required.
fn serializeTimeType(t: anytype, writer: *thrift.CompactWriter) !void {
    const saved = writer.saveFieldId();
    writer.resetFieldTracking();

    try writer.writeBoolField(1, t.is_adjusted_to_utc);
    try writer.writeFieldHeader(2, .struct_);
    try serializeTimeUnit(t.unit, writer);

    try writer.writeStructEnd();
    writer.restoreFieldId(saved);
}

fn serializeDecimalType(d: *const DecimalType, writer: *thrift.CompactWriter) !void {
    const saved = writer.saveFieldId();
    writer.resetFieldTracking();

    try writer.writeI32Field(1, d.scale);

    try writer.writeI32Field(2, d.precision);

    try writer.writeStructEnd();
    writer.restoreFieldId(saved);
}

fn serializeIntType(i: *const IntType, writer: *thrift.CompactWriter) !void {
    const saved = writer.saveFieldId();
    writer.resetFieldTracking();

    // Field 1: bitWidth (required i8)
    try writer.writeFieldHeader(1, .i8);
    try writer.writeByte(safe.castTo(u8, i.bit_width) catch return error.IntegerOverflow);

    // Field 2: isSigned (required bool)
    try writer.writeBoolField(2, i.is_signed);

    try writer.writeStructEnd();
    writer.restoreFieldId(saved);
}

fn serializeGeoType(g: anytype, writer: *thrift.CompactWriter) !void {
    const saved = writer.saveFieldId();
    writer.resetFieldTracking();

    // Field 1: crs (optional string)
    if (g.crs) |crs| try writer.writeBinaryField(1, crs);
    // Field 2: algorithm (optional enum), of GEOGRAPHY
    if (@hasField(@TypeOf(g), "algorithm")) {
        if (g.algorithm) |algo| try writer.writeI32Field(2, @intFromEnum(algo));
    }

    try writer.writeStructEnd();
    writer.restoreFieldId(saved);
}

// Convenience constructors

/// Create a STRING logical type
pub fn string() LogicalType {
    return .string;
}

/// Create a DATE logical type
pub fn date() LogicalType {
    return .date;
}

/// Create a TIMESTAMP logical type
pub fn timestamp(unit: TimeUnit, is_utc: bool) LogicalType {
    return .{ .timestamp = .{
        .is_adjusted_to_utc = is_utc,
        .unit = unit,
    } };
}

/// Create a TIME logical type
pub fn time(unit: TimeUnit, is_utc: bool) LogicalType {
    return .{ .time = .{
        .is_adjusted_to_utc = is_utc,
        .unit = unit,
    } };
}

/// Create a DECIMAL logical type
pub fn decimal(precision: i32, scale: i32) LogicalType {
    return .{ .decimal = .{
        .precision = precision,
        .scale = scale,
    } };
}

/// Create an INT logical type (for INT8, INT16, INT32, INT64, UINT8, etc.)
pub fn int(bit_width: i8, is_signed: bool) LogicalType {
    return .{ .int = .{
        .bit_width = bit_width,
        .is_signed = is_signed,
    } };
}

/// Create a UUID logical type
pub fn uuid_type() LogicalType {
    return .uuid;
}

/// Create a FLOAT16 logical type
pub fn float16() LogicalType {
    return .float16;
}

/// Create an ENUM logical type
pub fn enum_type() LogicalType {
    return .enum_;
}

/// Create a JSON logical type
pub fn json() LogicalType {
    return .json;
}

/// Create a BSON logical type
pub fn bson() LogicalType {
    return .bson;
}

/// Create a GEOMETRY logical type
pub fn geometry(crs: ?[]const u8) LogicalType {
    return .{ .geometry = .{ .crs = crs } };
}

/// Create a GEOGRAPHY logical type
pub fn geography(crs: ?[]const u8, algorithm: ?EdgeInterpolationAlgorithm) LogicalType {
    return .{ .geography = .{ .crs = crs, .algorithm = algorithm } };
}
