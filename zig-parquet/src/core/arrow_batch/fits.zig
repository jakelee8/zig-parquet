//! Which Arrow arrays a column takes: the names, the nesting and the leaf formats.

const std = @import("std");
const format = @import("../format.zig");
const arrow = @import("../arrow.zig");
const column_def = @import("../column_def.zig");
const schema_mod = @import("../schema.zig");
const import = @import("import.zig");
const logicalOfConverted = @import("../annotation.zig").logicalOfConverted;

const ArrowSchema = arrow.ArrowSchema;
const ColumnDef = column_def.ColumnDef;
const SchemaNode = schema_mod.SchemaNode;
const ArrowFormatInfo = import.ArrowFormatInfo;

fn hasName(sch: *const ArrowSchema, name: []const u8) bool {
    return std.mem.eql(u8, import.nameOf(sch), name);
}

/// Whether `fmt` is a list of offsets of either width.
pub fn isList(fmt: []const u8) bool {
    return std.mem.eql(u8, fmt, "+l") or std.mem.eql(u8, fmt, "+L");
}

/// Whether a batch column of `sch`, whose tree `checkedArray` has read, is `column`: it has
/// its name, its lists, maps and structs, each struct field's name in its order, and leaf
/// formats whose values the leaves of the column take.
pub fn columnFits(sch: *const ArrowSchema, column: ColumnDef) bool {
    if (!hasName(sch, column.name)) return false;
    if (column.schema_node) |node| return nodeFits(sch, node);
    const leaf: LeafType = .{ .physical = column.type_, .logical = column.logical_type, .converted = column.converted_type, .type_length = column.type_length };
    const fmt = std.mem.sliceTo(sch.format, 0);
    if (column.is_list) return isList(fmt) and leafFits(sch.children.?[0], leaf);
    if (column.is_struct) {
        const fields = column.struct_fields orelse return false;
        if (!std.mem.eql(u8, fmt, "+s") or sch.n_children != fields.len) return false;
        return for (fields, sch.children.?) |field, child| {
            if (!hasName(child, field.name) or !leafFits(child, .{ .physical = field.type_, .logical = field.logical_type })) break false;
        } else true;
    }
    if (column.is_map) {
        if (!std.mem.eql(u8, fmt, "+m")) return false;
        const entry = sch.children.?[0].children.?; // the key and the value
        const value_type = column.map_value_type orelse return false;
        return leafFits(entry[0], .{ .physical = column.type_, .logical = column.logical_type }) and
            leafFits(entry[1], .{ .physical = value_type, .logical = column.map_value_logical_type });
    }
    return leafFits(sch, leaf);
}

/// `columnFits` for a schema node, without the name.
fn nodeFits(sch: *const ArrowSchema, node: *const SchemaNode) bool {
    const fmt = std.mem.sliceTo(sch.format, 0);
    return switch (node.*) {
        .optional => |child| nodeFits(sch, child),
        .list => |element| isList(fmt) and nodeFits(sch.children.?[0], element),
        .map => |map| {
            if (!std.mem.eql(u8, fmt, "+m")) return false;
            const entry = sch.children.?[0].children.?; // the key and the value
            return nodeFits(entry[0], map.key) and nodeFits(entry[1], map.value);
        },
        .struct_ => |s| {
            if (!std.mem.eql(u8, fmt, "+s") or sch.n_children != s.fields.len) return false;
            return for (s.fields, sch.children.?) |field, child| {
                if (!hasName(child, field.name) or !nodeFits(child, field.node)) break false;
            } else true;
        },
        .boolean, .int32, .int64, .float, .double, .byte_array, .fixed_len_byte_array => leafFits(sch, leafTypeOf(node)),
    };
}

/// What the leaf node `node`, without its optional wrapper, stores.
pub fn leafTypeOf(node: *const SchemaNode) LeafType {
    return switch (node.*) {
        inline .boolean, .int32, .int64, .float, .double, .byte_array => |leaf, tag| .{ .physical = @field(format.PhysicalType, @tagName(tag)), .logical = leaf.logical },
        .fixed_len_byte_array => |leaf| .{ .physical = .fixed_len_byte_array, .logical = leaf.logical, .converted = leaf.converted_type, .type_length = std.math.cast(i32, leaf.len) },
        .optional, .list, .map, .struct_ => unreachable,
    };
}

/// What a leaf of a column stores.
const LeafType = struct {
    physical: format.PhysicalType,
    logical: ?format.LogicalType,
    converted: ?i32 = null,
    type_length: ?i32 = null,
};

/// The bits and the sign of an integer leaf, or null for a leaf that holds no integers.
fn integerOf(physical: format.PhysicalType, logical: ?format.LogicalType) ?format.IntType {
    const bits: i8 = switch (physical) {
        .int32 => 32,
        .int64 => 64,
        else => return null,
    };
    const annotation = logical orelse return .{ .bit_width = bits, .is_signed = true };
    return if (annotation == .int) annotation.int else null;
}

/// Whether a leaf column that stores `to` takes the values of an array of `sch`: the format
/// means what the column means, or converts to it. The conversions are:
/// - integers into a column of the same physical type whose range holds them, and unsigned
///   32-bit and 64-bit ones also into the signed column of their width, where a value that
///   the column cannot hold is an error when it is written;
/// - uint32 into INT64;
/// - seconds into milliseconds, date64 into days, and offsets of either width;
/// - a timestamp with any time zone into one adjusted to UTC;
/// - a decimal of the column's scale, of a precision not above the column's;
/// - strings and binary into a column without annotation.
fn leafFits(sch: *const ArrowSchema, to: LeafType) bool {
    const from = ArrowFormatInfo.parse(std.mem.sliceTo(sch.format, 0)) catch return false;
    const logical = to.logical orelse if (to.converted) |c| logicalOfConverted(c) else null;

    if (integerOf(from.physical_type, from.logical_type)) |src| {
        const dst = integerOf(to.physical, logical) orelse return false;
        if (from.physical_type != to.physical and (src.is_signed or src.bit_width != 32 or to.physical != .int64)) return false;
        if (src.is_signed) return dst.is_signed and dst.bit_width >= src.bit_width;
        if (!dst.is_signed) return dst.bit_width >= src.bit_width;
        return dst.bit_width > src.bit_width or (src.bit_width >= 32 and dst.bit_width == src.bit_width);
    }

    const annotation = from.logical_type orelse return from.physical_type == to.physical and switch (to.physical) {
        .byte_array => logical == null or switch (logical.?) {
            .bson, .geometry, .geography => true,
            else => false,
        },
        .fixed_len_byte_array => from.type_length == to.type_length and (logical == null or logical.? == .uuid),
        else => logical == null,
    };
    switch (annotation) {
        .string => return to.physical == .byte_array and (logical == null or switch (logical.?) {
            .string, .enum_, .json => true,
            else => false,
        }),
        else => {},
    }
    const want = logical orelse return false;
    return switch (annotation) {
        .float16 => want == .float16 and to.physical == .fixed_len_byte_array and to.type_length == 2,
        .date => want == .date and to.physical == .int32,
        .time => |t| want == .time and want.time.unit == t.unit and to.physical == from.physical_type,
        .timestamp => |t| want == .timestamp and want.timestamp.unit == t.unit and
            want.timestamp.is_adjusted_to_utc == t.is_adjusted_to_utc and to.physical == .int64,
        .decimal => |d| want == .decimal and want.decimal.scale == d.scale and want.decimal.precision >= d.precision,
        else => false,
    };
}
