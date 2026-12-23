//! The order of a leaf column's values, in which the writers compute min and max values and the
//! page filter reads them.

const std = @import("std");
const types = @import("types.zig");
const schema_mod = @import("schema.zig");

const SchemaElement = schema_mod.SchemaElement;
const PhysicalType = types.PhysicalType;

/// A leaf's entry in the footer's `column_orders`.
pub const DeclaredOrder = enum {
    /// The footer has no entry for the leaf, so its min and max values have no defined meaning.
    undeclared,
    /// TYPE_ORDER
    type_defined,
    /// IEEE_754_TOTAL_ORDER
    ieee754_total,
    /// A member of the union that this library does not know.
    other,
};

/// The order that the format defines for a leaf column's values (TYPE_ORDER).
pub const ColumnOrder = enum {
    boolean,
    int32,
    int64,
    uint32,
    uint64,
    float,
    double,
    float16,
    /// Unsigned bytes, first to last.
    bytes,
    /// Big-endian two's complement of any length.
    signed_bytes,
    /// The format defines no order, or the annotation does not fit the physical type.
    none,

    /// `declared` is the leaf's entry in the footer's `column_orders`.
    pub fn of(leaf: SchemaElement, declared: DeclaredOrder) ColumnOrder {
        return switch (declared) {
            .type_defined => typeOrder(leaf),
            // The two orders differ only for NaN, which has no order here, and for the zeros,
            // which compare equal here.
            .ieee754_total => switch (typeOrder(leaf)) {
                .float, .double, .float16 => |order| order,
                else => .none,
            },
            .undeclared, .other => .none,
        };
    }

    fn typeOrder(leaf: SchemaElement) ColumnOrder {
        const physical = leaf.type_ orelse return .none;
        if (leaf.unknown_annotation) return .none;
        if (leaf.logical_type) |logical| return switch (logical) {
            .int => |int| integer(physical, int.is_signed),
            .date, .time, .timestamp => integer(physical, true),
            .decimal => decimal(physical),
            .float16 => if (physical == .fixed_len_byte_array and leaf.type_length == 2) .float16 else .none,
            .string, .enum_, .json, .bson => switch (physical) {
                .byte_array, .fixed_len_byte_array => .bytes,
                else => .none,
            },
            .uuid => if (physical == .fixed_len_byte_array) .bytes else .none,
            .geometry, .geography => .none,
        };
        const Converted = @import("../format.zig").ConvertedType;
        const converted = leaf.converted_type orelse return switch (physical) {
            .boolean => .boolean,
            .int32 => .int32,
            .int64 => .int64,
            .int96 => .none,
            .float => .float,
            .double => .double,
            .byte_array, .fixed_len_byte_array => .bytes,
        };
        return switch (converted) {
            Converted.UINT_8, Converted.UINT_16, Converted.UINT_32, Converted.UINT_64 => integer(physical, false),
            Converted.INT_8, Converted.INT_16, Converted.INT_32, Converted.INT_64, Converted.DATE, Converted.TIME_MILLIS, Converted.TIME_MICROS, Converted.TIMESTAMP_MILLIS, Converted.TIMESTAMP_MICROS => integer(physical, true),
            Converted.DECIMAL => decimal(physical),
            Converted.UTF8, Converted.ENUM, Converted.JSON, Converted.BSON => switch (physical) {
                .byte_array, .fixed_len_byte_array => .bytes,
                else => .none,
            },
            else => .none,
        };
    }

    fn integer(physical: PhysicalType, signed: bool) ColumnOrder {
        return switch (physical) {
            .int32 => if (signed) .int32 else .uint32,
            .int64 => if (signed) .int64 else .uint64,
            else => .none,
        };
    }

    fn decimal(physical: PhysicalType) ColumnOrder {
        return switch (physical) {
            .int32 => .int32,
            .int64 => .int64,
            .byte_array, .fixed_len_byte_array => .signed_bytes,
            else => .none,
        };
    }

    /// Order of two PLAIN values (byte arrays without a length prefix). Null when they have
    /// no order: `none`, a wrong length, or NaN.
    pub fn compare(self: ColumnOrder, a: []const u8, b: []const u8) ?std.math.Order {
        return switch (self) {
            .boolean => if (a.len == 1 and b.len == 1) std.math.order(@intFromBool(a[0] != 0), @intFromBool(b[0] != 0)) else null,
            .int32 => compareInts(i32, a, b),
            .int64 => compareInts(i64, a, b),
            .uint32 => compareInts(u32, a, b),
            .uint64 => compareInts(u64, a, b),
            .float => compareFloats(f32, a, b),
            .double => compareFloats(f64, a, b),
            .float16 => compareFloats(f16, a, b),
            .bytes => std.mem.order(u8, a, b),
            .signed_bytes => compareSigned(a, b),
            .none => null,
        };
    }

    /// Whether the deprecated `min` and `max` may be set.
    pub fn isSigned(self: ColumnOrder) bool {
        return switch (self) {
            .uint32, .uint64, .bytes, .none => false,
            .boolean, .int32, .int64, .float, .double, .float16, .signed_bytes => true,
        };
    }

    fn compareInts(comptime T: type, a: []const u8, b: []const u8) ?std.math.Order {
        const size = @sizeOf(T);
        if (a.len != size or b.len != size) return null;
        return std.math.order(std.mem.readInt(T, a[0..size], .little), std.mem.readInt(T, b[0..size], .little));
    }

    fn compareFloats(comptime T: type, a: []const u8, b: []const u8) ?std.math.Order {
        const size = @sizeOf(T);
        if (a.len != size or b.len != size) return null;
        const Bits = @Int(.unsigned, @bitSizeOf(T));
        const x: T = @bitCast(std.mem.readInt(Bits, a[0..size], .little));
        const y: T = @bitCast(std.mem.readInt(Bits, b[0..size], .little));
        // `std.math.order` must not see NaN.
        if (std.math.isNan(x) or std.math.isNan(y)) return null;
        return std.math.order(x, y);
    }

    /// An empty value is zero.
    fn compareSigned(a: []const u8, b: []const u8) std.math.Order {
        const a_negative = a.len > 0 and a[0] >= 0x80;
        const b_negative = b.len > 0 and b[0] >= 0x80;
        if (a_negative != b_negative) return if (a_negative) .lt else .gt;
        // The shorter value is sign-extended.
        const pad: u8 = if (a_negative) 0xff else 0;
        const len = @max(a.len, b.len);
        for (0..len) |i| {
            const x = if (i < len - a.len) pad else a[i - (len - a.len)];
            const y = if (i < len - b.len) pad else b[i - (len - b.len)];
            if (x != y) return std.math.order(x, y);
        }
        return .eq;
    }
};

test "compare orders values as their decoded values order, and not without an order" {
    const Case = struct { order: ColumnOrder, a: []const u8, b: []const u8, want: ?std.math.Order };
    const int = struct {
        fn bytes(comptime T: type, comptime v: T) []const u8 {
            const Bits = @Int(.unsigned, @bitSizeOf(T));
            const little: [@sizeOf(T)]u8 = comptime blk: {
                var out: [@sizeOf(T)]u8 = undefined;
                std.mem.writeInt(Bits, &out, @bitCast(v), .little);
                break :blk out;
            };
            return &little;
        }
    }.bytes;
    const nan32 = std.math.nan(f32);
    const cases = [_]Case{
        .{ .order = .boolean, .a = "\x00", .b = "\x01", .want = .lt },
        .{ .order = .int32, .a = int(i32, -1), .b = int(i32, 1), .want = .lt },
        .{ .order = .int64, .a = int(i64, std.math.minInt(i64)), .b = int(i64, 0), .want = .lt },
        .{ .order = .uint32, .a = int(i32, -1), .b = int(i32, 1), .want = .gt },
        .{ .order = .uint64, .a = int(i64, -1), .b = int(i64, 1), .want = .gt },
        .{ .order = .float, .a = int(f32, -2.5), .b = int(f32, 1.0), .want = .lt },
        .{ .order = .float, .a = int(f32, -0.0), .b = int(f32, 0.0), .want = .eq },
        .{ .order = .float, .a = int(f32, nan32), .b = int(f32, 0.0), .want = null },
        .{ .order = .double, .a = int(f64, 1.0), .b = int(f64, std.math.nan(f64)), .want = null },
        .{ .order = .float16, .a = int(f16, -1.0), .b = int(f16, -2.0), .want = .gt },
        .{ .order = .float16, .a = int(f16, -0.0), .b = int(f16, 0.0), .want = .eq },
        .{ .order = .float16, .a = int(f16, std.math.nan(f16)), .b = int(f16, 0.0), .want = null },
        .{ .order = .bytes, .a = "\x80", .b = "\x7f", .want = .gt },
        .{ .order = .bytes, .a = "a", .b = "ab", .want = .lt },
        .{ .order = .signed_bytes, .a = "\x80", .b = "\x7f", .want = .lt },
        .{ .order = .signed_bytes, .a = "\x01\x00", .b = "\x02", .want = .gt },
        .{ .order = .signed_bytes, .a = "\xff\x00", .b = "\xff", .want = .lt },
        .{ .order = .signed_bytes, .a = "\x00\x05", .b = "\x05", .want = .eq },
        .{ .order = .signed_bytes, .a = "\xff\xfb", .b = "\xfb", .want = .eq },
        .{ .order = .signed_bytes, .a = "", .b = "\x00", .want = .eq },
        .{ .order = .signed_bytes, .a = "", .b = "\x05", .want = .lt },
        .{ .order = .signed_bytes, .a = "", .b = "\xfb", .want = .gt },
        .{ .order = .none, .a = "a", .b = "a", .want = null },
        // Wrong lengths.
        .{ .order = .int32, .a = int(i64, 1), .b = int(i32, 1), .want = null },
        .{ .order = .int64, .a = int(i64, 1), .b = int(i32, 1), .want = null },
        .{ .order = .uint32, .a = "", .b = int(i32, 1), .want = null },
        .{ .order = .float, .a = "", .b = "", .want = null },
        .{ .order = .float16, .a = "\x00", .b = "\x00\x00", .want = null },
        .{ .order = .boolean, .a = "", .b = "\x00", .want = null },
    };
    for (cases) |case| {
        try std.testing.expectEqual(case.want, case.order.compare(case.a, case.b));
        const mirrored: ?std.math.Order = if (case.want) |want| want.invert() else null;
        try std.testing.expectEqual(mirrored, case.order.compare(case.b, case.a));
    }
}

test "the order of a leaf follows its annotation" {
    const Converted = @import("../format.zig").ConvertedType;
    const Case = struct { leaf: SchemaElement, want: ColumnOrder };
    const flba2: SchemaElement = .{ .type_ = .fixed_len_byte_array, .type_length = 2 };
    const cases = [_]Case{
        .{ .leaf = .{ .type_ = .boolean }, .want = .boolean },
        .{ .leaf = .{ .type_ = .int32 }, .want = .int32 },
        .{ .leaf = .{ .type_ = .int64 }, .want = .int64 },
        .{ .leaf = .{ .type_ = .int96 }, .want = .none },
        .{ .leaf = .{ .type_ = .float }, .want = .float },
        .{ .leaf = .{ .type_ = .double }, .want = .double },
        .{ .leaf = .{ .type_ = .byte_array }, .want = .bytes },
        .{ .leaf = flba2, .want = .bytes },
        .{ .leaf = .{ .type_ = .int32, .logical_type = .{ .int = .{ .bit_width = 8, .is_signed = false } } }, .want = .uint32 },
        .{ .leaf = .{ .type_ = .int64, .logical_type = .{ .int = .{ .bit_width = 64, .is_signed = false } } }, .want = .uint64 },
        .{ .leaf = .{ .type_ = .int32, .logical_type = .{ .int = .{ .bit_width = 16, .is_signed = true } } }, .want = .int32 },
        .{ .leaf = .{ .type_ = .int32, .logical_type = .date }, .want = .int32 },
        .{ .leaf = .{ .type_ = .int64, .logical_type = .{ .time = .{ .is_adjusted_to_utc = true, .unit = .nanos } } }, .want = .int64 },
        .{ .leaf = .{ .type_ = .int64, .logical_type = .{ .timestamp = .{ .is_adjusted_to_utc = true, .unit = .micros } } }, .want = .int64 },
        .{ .leaf = .{ .type_ = .int32, .logical_type = .{ .decimal = .{ .precision = 9, .scale = 0 } } }, .want = .int32 },
        .{ .leaf = .{ .type_ = .int64, .logical_type = .{ .decimal = .{ .precision = 18, .scale = 0 } } }, .want = .int64 },
        .{ .leaf = .{ .type_ = .byte_array, .logical_type = .{ .decimal = .{ .precision = 30, .scale = 0 } } }, .want = .signed_bytes },
        .{ .leaf = .{ .type_ = .fixed_len_byte_array, .type_length = 16, .logical_type = .{ .decimal = .{ .precision = 30, .scale = 0 } } }, .want = .signed_bytes },
        .{ .leaf = .{ .type_ = .fixed_len_byte_array, .type_length = 2, .logical_type = .float16 }, .want = .float16 },
        .{ .leaf = .{ .type_ = .byte_array, .logical_type = .string }, .want = .bytes },
        .{ .leaf = .{ .type_ = .byte_array, .logical_type = .enum_ }, .want = .bytes },
        .{ .leaf = .{ .type_ = .byte_array, .logical_type = .json }, .want = .bytes },
        .{ .leaf = .{ .type_ = .byte_array, .logical_type = .bson }, .want = .bytes },
        .{ .leaf = .{ .type_ = .fixed_len_byte_array, .type_length = 16, .logical_type = .uuid }, .want = .bytes },
        .{ .leaf = .{ .type_ = .byte_array, .logical_type = .{ .geometry = .{} } }, .want = .none },
        .{ .leaf = .{ .type_ = .byte_array, .logical_type = .{ .geography = .{} } }, .want = .none },
        // The converted type, without a logical type.
        .{ .leaf = .{ .type_ = .int32, .converted_type = Converted.UINT_32 }, .want = .uint32 },
        .{ .leaf = .{ .type_ = .int64, .converted_type = Converted.UINT_64 }, .want = .uint64 },
        .{ .leaf = .{ .type_ = .int32, .converted_type = Converted.INT_8 }, .want = .int32 },
        .{ .leaf = .{ .type_ = .int32, .converted_type = Converted.DATE }, .want = .int32 },
        .{ .leaf = .{ .type_ = .int64, .converted_type = Converted.TIMESTAMP_MILLIS }, .want = .int64 },
        .{ .leaf = .{ .type_ = .int32, .converted_type = Converted.DECIMAL }, .want = .int32 },
        .{ .leaf = .{ .type_ = .byte_array, .converted_type = Converted.DECIMAL }, .want = .signed_bytes },
        .{ .leaf = .{ .type_ = .byte_array, .converted_type = Converted.UTF8 }, .want = .bytes },
        .{ .leaf = .{ .type_ = .fixed_len_byte_array, .type_length = 12, .converted_type = Converted.INTERVAL }, .want = .none },
        // Annotations that do not fit, or are unknown.
        .{ .leaf = .{ .type_ = .byte_array, .converted_type = 99 }, .want = .none },
        .{ .leaf = .{ .type_ = .int32, .converted_type = Converted.UTF8 }, .want = .none },
        .{ .leaf = .{ .type_ = .byte_array, .logical_type = .date }, .want = .none },
        .{ .leaf = .{ .type_ = .int32, .logical_type = .string }, .want = .none },
        .{ .leaf = .{ .type_ = .float, .logical_type = .{ .decimal = .{ .precision = 5, .scale = 0 } } }, .want = .none },
        .{ .leaf = .{ .type_ = .fixed_len_byte_array, .type_length = 4, .logical_type = .float16 }, .want = .none },
        .{ .leaf = .{ .type_ = .byte_array, .logical_type = .uuid }, .want = .none },
        .{ .leaf = .{ .type_ = .byte_array, .unknown_annotation = true }, .want = .none },
        .{ .leaf = .{ .type_ = .byte_array, .unknown_annotation = true, .converted_type = Converted.UTF8 }, .want = .none },
    };
    for (cases) |case| {
        try std.testing.expectEqual(case.want, ColumnOrder.of(case.leaf, .type_defined));
        try std.testing.expectEqual(ColumnOrder.none, ColumnOrder.of(case.leaf, .undeclared));
        try std.testing.expectEqual(ColumnOrder.none, ColumnOrder.of(case.leaf, .other));
        const total: ColumnOrder = switch (case.want) {
            .float, .double, .float16 => case.want,
            else => .none,
        };
        try std.testing.expectEqual(total, ColumnOrder.of(case.leaf, .ieee754_total));
    }
}
