//! What the annotation of a Parquet schema element says, whether it is a logical type or a
//! converted type.

const format = @import("../format.zig");

/// The logical type that says what a converted type says, or null for one that has none.
pub fn logicalOfConverted(converted: i32) ?format.LogicalType {
    const Converted = format.ConvertedType;
    return switch (converted) {
        Converted.UTF8 => .string,
        Converted.ENUM => .enum_,
        Converted.JSON => .json,
        Converted.BSON => .bson,
        Converted.DATE => .date,
        // The converted types of times and timestamps are adjusted to UTC, as the logical
        // types that replace them say.
        Converted.TIME_MILLIS => .{ .time = .{ .is_adjusted_to_utc = true, .unit = .millis } },
        Converted.TIME_MICROS => .{ .time = .{ .is_adjusted_to_utc = true, .unit = .micros } },
        Converted.TIMESTAMP_MILLIS => .{ .timestamp = .{ .is_adjusted_to_utc = true, .unit = .millis } },
        Converted.TIMESTAMP_MICROS => .{ .timestamp = .{ .is_adjusted_to_utc = true, .unit = .micros } },
        Converted.INT_8 => .{ .int = .{ .bit_width = 8, .is_signed = true } },
        Converted.INT_16 => .{ .int = .{ .bit_width = 16, .is_signed = true } },
        Converted.INT_32 => .{ .int = .{ .bit_width = 32, .is_signed = true } },
        Converted.INT_64 => .{ .int = .{ .bit_width = 64, .is_signed = true } },
        Converted.UINT_8 => .{ .int = .{ .bit_width = 8, .is_signed = false } },
        Converted.UINT_16 => .{ .int = .{ .bit_width = 16, .is_signed = false } },
        Converted.UINT_32 => .{ .int = .{ .bit_width = 32, .is_signed = false } },
        Converted.UINT_64 => .{ .int = .{ .bit_width = 64, .is_signed = false } },
        else => null,
    };
}

/// The logical type of a schema element: its own, or else what its converted type says. A
/// DECIMAL converted type takes precision and scale from the element. INTERVAL has no logical
/// type.
pub fn annotationOf(elem: format.SchemaElement) ?format.LogicalType {
    if (elem.logical_type) |lt| return lt;
    const converted = elem.converted_type orelse return null;
    if (converted == format.ConvertedType.DECIMAL) {
        return .{ .decimal = .{ .precision = elem.precision orelse 0, .scale = elem.scale orelse 0 } };
    }
    return logicalOfConverted(converted);
}
