//! Parquet schema to ArrowSchema.

const std = @import("std");
const safe = @import("../safe.zig");
const format = @import("../format.zig");
const arrow = @import("../arrow.zig");
const schema_tree = @import("../schema_tree.zig");
const annotationOf = @import("../annotation.zig").annotationOf;

const Allocator = std.mem.Allocator;
const ArrowSchema = arrow.ArrowSchema;
const Node = schema_tree.Node;

const SchemaConvError = error{
    OutOfMemory,
    InvalidSchema,
    UnsupportedType,
};

const SchemaPrivateData = struct {
    allocator: Allocator,
    format_alloc: [:0]u8,
    name_alloc: [:0]u8,
    children_alloc: ?[]ArrowSchema,
    children_ptrs_alloc: ?[]*ArrowSchema,
};

fn schemaRelease(schema_ptr: *ArrowSchema) callconv(.c) void {
    const pd: *SchemaPrivateData = @ptrCast(@alignCast(schema_ptr.private_data));
    const allocator = pd.allocator;

    if (pd.children_alloc) |children| freeChildren(allocator, children);
    if (pd.children_ptrs_alloc) |ptrs| allocator.free(ptrs);

    allocator.free(pd.format_alloc);
    allocator.free(pd.name_alloc);

    allocator.destroy(pd);
    schema_ptr.release = null;
}

/// Releases the schemas of `children` and frees the slice.
fn freeChildren(allocator: Allocator, children: []ArrowSchema) void {
    for (children) |*child| child.doRelease();
    allocator.free(children);
}

/// An ArrowSchema that owns copies of `format_str` and `name`. It takes over `children`,
/// which stay the caller's on error; null makes a leaf.
fn createSchemaNode(
    allocator: Allocator,
    format_str: []const u8,
    name: []const u8,
    nullable: bool,
    children: ?[]ArrowSchema,
) error{OutOfMemory}!ArrowSchema {
    var ptrs: ?[]*ArrowSchema = null;
    if (children) |c| {
        const p = try allocator.alloc(*ArrowSchema, c.len);
        for (p, c) |*ptr, *child| ptr.* = child;
        ptrs = p;
    }
    errdefer if (ptrs) |p| allocator.free(p);

    const pd = try allocator.create(SchemaPrivateData);
    errdefer allocator.destroy(pd);

    const fmt = try allocator.dupeSentinel(u8, format_str, 0);
    errdefer allocator.free(fmt);

    const name_z = try allocator.dupeSentinel(u8, name, 0);

    pd.* = .{
        .allocator = allocator,
        .format_alloc = fmt,
        .name_alloc = name_z,
        .children_alloc = children,
        .children_ptrs_alloc = ptrs,
    };

    return .{
        .format = fmt.ptr,
        .name = name_z.ptr,
        .metadata = null,
        .flags = if (nullable) arrow.ARROW_FLAG_NULLABLE else 0,
        .n_children = if (children) |c| (safe.castTo(i64, c.len) catch unreachable) else 0, // usize fits in i64
        .children = if (ptrs) |p| p.ptr else null,
        .dictionary = null,
        .release = &schemaRelease,
        .private_data = @ptrCast(pd),
    };
}

/// Convert a Parquet file schema to an ArrowSchema (struct type with column children).
/// Caller must call `schema.doRelease()` when done.
pub fn exportSchemaAsArrow(allocator: Allocator, metadata: format.FileMetaData) !ArrowSchema {
    return exportProjectedSchemaAsArrow(allocator, metadata, null);
}

/// Like `exportSchemaAsArrow`, with only the top-level columns `col_indices`, in that order.
/// If `col_indices` is null, all columns are included.
pub fn exportProjectedSchemaAsArrow(allocator: Allocator, metadata: format.FileMetaData, col_indices: ?[]const usize) !ArrowSchema {
    const schema = metadata.schema;
    if (schema.len == 0) return error.InvalidSchema;

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const columns = try schema_tree.buildSchemaTree(arena.allocator(), schema);
    return treeSchema(allocator, schema, columns, col_indices, false);
}

/// The ArrowSchema of the top-level columns `col_indices` of a schema tree, or of all of them.
/// With `large_offsets`, BYTE_ARRAY leaves are large_string ("U") or large_binary ("Z").
pub fn treeSchema(allocator: Allocator, schema: []const format.SchemaElement, columns: []const Node, col_indices: ?[]const usize, large_offsets: bool) !ArrowSchema {
    const children = try allocator.alloc(ArrowSchema, if (col_indices) |ci| ci.len else columns.len);
    // A schema that is all zero is released: `freeChildren` skips the ones not built.
    @memset(children, std.mem.zeroes(ArrowSchema));
    errdefer freeChildren(allocator, children);

    for (children, 0..) |*child, i| {
        const col_idx = if (col_indices) |ci| ci[i] else i;
        if (col_idx >= columns.len) return error.InvalidArgument;
        child.* = try nodeSchema(allocator, schema, &columns[col_idx], null, large_offsets);
    }

    return createSchemaNode(allocator, "+s", schema[0].name, false, children);
}

/// ArrowSchema of a schema tree node. `name_override` replaces the schema element's name.
fn nodeSchema(allocator: Allocator, schema: []const format.SchemaElement, node: *const Node, name_override: ?[]const u8, large_offsets: bool) SchemaConvError!ArrowSchema {
    const elem = schema[node.schema_idx];
    const name = name_override orelse elem.name;
    const fmt: []const u8 = switch (node.kind) {
        .leaf => {
            var buf: FormatBuffer = undefined;
            var fmt = try parquetTypeToArrowFormat(&buf, elem);
            // BYTE_ARRAY leaves read with i64 offsets: "u" -> "U", "z" -> "Z".
            if (large_offsets and elem.type_ == .byte_array) {
                if (std.mem.eql(u8, fmt, "u")) fmt = "U";
                if (std.mem.eql(u8, fmt, "z")) fmt = "Z";
            }
            var leaf = try createSchemaNode(allocator, fmt, name, node.nullable, null);
            // `ArrowFormatInfo.ofLeaf` reads it back, and PyArrow exports it too.
            if (elem.logical_type) |lt| if (lt == .uuid and logicalTypeFits(lt, elem)) {
                leaf.metadata = arrow.uuid_metadata;
            };
            return leaf;
        },
        .struct_ => "+s",
        .list => "+l",
        .map => "+m",
    };

    const children = try allocator.alloc(ArrowSchema, node.children.len);
    @memset(children, std.mem.zeroes(ArrowSchema));
    errdefer freeChildren(allocator, children);

    for (children, node.children) |*child, *child_node| {
        // An Arrow map's child is the struct "entries" (key, value).
        child.* = try nodeSchema(allocator, schema, child_node, if (node.kind == .map) "entries" else null, large_offsets);
    }

    return createSchemaNode(allocator, fmt, name, node.nullable, children);
}

/// Holds the longest format that is written here, a decimal256 with any scale.
pub const FormatBuffer = [32]u8;

/// Map a Parquet SchemaElement to an Arrow format string. An annotation that does not go with
/// the physical type is ignored: the buffers are laid out by the physical type, and a format
/// of another width would have consumers read past them.
/// The result is a literal or is in `buf`.
pub fn parquetTypeToArrowFormat(buf: *FormatBuffer, elem: format.SchemaElement) SchemaConvError![]const u8 {
    if (annotationOf(elem)) |lt| {
        if (logicalTypeFits(lt, elem)) return logicalTypeToArrowFormat(buf, lt);
    } else if (elem.converted_type == format.ConvertedType.INTERVAL) {
        if (isFixedBytes(elem, 12)) return "w:12";
    }
    return physicalTypeToArrowFormat(buf, elem);
}

/// Whether the format specification allows logical type `lt` on the element's physical type.
/// `decimalToArrow` checks the physical type of decimals.
fn logicalTypeFits(lt: format.LogicalType, elem: format.SchemaElement) bool {
    return switch (lt) {
        .string, .enum_, .json, .bson, .geometry, .geography => elem.type_ == .byte_array,
        .date => elem.type_ == .int32,
        .uuid => isFixedBytes(elem, 16),
        .float16 => isFixedBytes(elem, 2),
        .int => |i| if (i.bit_width == 64) elem.type_ == .int64 else elem.type_ == .int32,
        .timestamp => elem.type_ == .int64,
        .time => |t| if (t.unit == .millis) elem.type_ == .int32 else elem.type_ == .int64,
        .decimal => true,
    };
}

fn isFixedBytes(elem: format.SchemaElement, len: i32) bool {
    return elem.type_ == .fixed_len_byte_array and elem.type_length == len;
}

fn logicalTypeToArrowFormat(buf: *FormatBuffer, lt: format.LogicalType) SchemaConvError![]const u8 {
    return switch (lt) {
        .string, .enum_, .json => "u",
        .bson, .geometry, .geography => "z",
        .date => "tdD",
        .uuid => "w:16",
        .float16 => "e",
        .int => |i| switch (i.bit_width) {
            8 => if (i.is_signed) "c" else "C",
            16 => if (i.is_signed) "s" else "S",
            32 => if (i.is_signed) "i" else "I",
            64 => if (i.is_signed) "l" else "L",
            else => error.UnsupportedType,
        },
        .timestamp => |ts| switch (ts.unit) {
            .millis => if (ts.is_adjusted_to_utc) "tsm:UTC" else "tsm:",
            .micros => if (ts.is_adjusted_to_utc) "tsu:UTC" else "tsu:",
            .nanos => if (ts.is_adjusted_to_utc) "tsn:UTC" else "tsn:",
        },
        .time => |t| switch (t.unit) {
            .millis => "ttm",
            .micros => "ttu",
            .nanos => "ttn",
        },
        .decimal => |d| decimalFormat(buf, d.precision, d.scale),
    };
}

/// Arrow format of a decimal read from Parquet: decimal128 ("d:p,s", 16 bytes per entry) up
/// to precision 38, decimal256 ("d:p,s,256", 32 bytes) up to 76, as PyArrow reads them.
fn decimalFormat(buf: *FormatBuffer, precision: i32, scale: i32) SchemaConvError![]const u8 {
    if (precision < 1 or precision > 76) return error.UnsupportedType;
    const width: []const u8 = if (precision <= 38) "" else ",256";
    return std.fmt.bufPrint(buf, "d:{d},{d}{s}", .{ precision, scale, width }) catch unreachable; // at most 20 bytes
}

fn physicalTypeToArrowFormat(buf: *FormatBuffer, elem: format.SchemaElement) SchemaConvError![]const u8 {
    const pt = elem.type_ orelse return error.InvalidSchema;
    return switch (pt) {
        .boolean => "b",
        .int32 => "i",
        .int64 => "l",
        .int96 => "tsn:",
        .float => "f",
        .double => "g",
        .byte_array => "z",
        .fixed_len_byte_array => blk: {
            const tl = elem.type_length orelse return error.InvalidSchema;
            break :blk std.fmt.bufPrint(buf, "w:{d}", .{tl}) catch unreachable; // at most 13 bytes
        },
    };
}
