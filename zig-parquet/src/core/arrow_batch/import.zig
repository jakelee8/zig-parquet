//! ArrowSchema to Parquet ColumnDef, and what an Arrow format string says.

const std = @import("std");
const safe = @import("../safe.zig");
const format = @import("../format.zig");
const arrow = @import("../arrow.zig");
const types = @import("../types.zig");
const column_def = @import("../column_def.zig");
const schema_mod = @import("../schema.zig");

const Allocator = std.mem.Allocator;
const ArrowSchema = arrow.ArrowSchema;
const ColumnDef = column_def.ColumnDef;
const StructField = column_def.StructField;
const SchemaNode = schema_mod.SchemaNode;

/// Convert an ArrowSchema (root struct) to Parquet ColumnDef[].
/// The caller owns the returned slice and must call `freeImportedColumnDefs` to free it.
/// Names are copied, so `schema` can be released once this returns.
/// A "w:16" column is a UUID only when its metadata names the extension type `arrow.uuid`; the
/// metadata has no total length, so its lengths must be right.
pub fn importSchemaFromArrow(allocator: Allocator, schema: *const ArrowSchema) ![]ColumnDef {
    const fmt = try formatOf(schema);
    if (!std.mem.eql(u8, fmt, "+s")) return error.InvalidSchema;

    const nc = safe.castTo(usize, schema.n_children) catch return error.InvalidSchema;
    const col_defs = try allocator.alloc(ColumnDef, nc);
    var built: usize = 0;
    errdefer {
        for (col_defs[0..built]) |*cd| freeImportedColumnDef(allocator, cd);
        allocator.free(col_defs);
    }

    const children: [*]*ArrowSchema = schema.children orelse return error.InvalidSchema;
    for (0..nc) |i| {
        const child = children[i];
        col_defs[i] = try arrowSchemaToColumnDef(allocator, child);
        built = i + 1;
    }

    return col_defs;
}

/// Free ColumnDef[] returned by importSchemaFromArrow, including any
/// heap-allocated struct_fields within individual column definitions.
pub fn freeImportedColumnDefs(allocator: Allocator, col_defs: []ColumnDef) void {
    for (col_defs) |*cd| freeImportedColumnDef(allocator, cd);
    allocator.free(col_defs);
}

/// Frees the names, struct fields and schema nodes of a ColumnDef made by
/// `arrowSchemaToColumnDef`.
fn freeImportedColumnDef(allocator: Allocator, cd: *ColumnDef) void {
    if (cd.struct_fields_owned) {
        if (cd.struct_fields) |fields| for (fields) |f| allocator.free(f.name);
    }
    cd.freeStructFields(allocator);
    if (cd.schema_node) |node| freeSchemaNode(allocator, node);
    cd.schema_node = null;
    allocator.free(cd.name);
}

/// Frees a schema node tree allocated by `arrowSchemaToSchemaNode`.
fn freeSchemaNode(allocator: Allocator, node: *const SchemaNode) void {
    switch (node.*) {
        .optional => |inner| freeSchemaNode(allocator, inner),
        .list => |element| freeSchemaNode(allocator, element),
        .map => |m| {
            freeSchemaNode(allocator, m.key);
            freeSchemaNode(allocator, m.value);
        },
        .struct_ => |st| {
            freeFields(allocator, st.fields);
            allocator.free(st.fields);
        },
        else => {},
    }
    allocator.destroy(node);
}

/// Frees the schema nodes and the names of struct fields.
fn freeFields(allocator: Allocator, fields: []const SchemaNode.Field) void {
    for (fields) |field| {
        freeSchemaNode(allocator, field.node);
        allocator.free(field.name);
    }
}

/// The format of a schema that a caller passed in. A dictionary-encoded array holds indices
/// into its dictionary, which the writers do not decode, so its schema is refused.
pub fn formatOf(schema: *const ArrowSchema) error{UnsupportedType}![]const u8 {
    if (schema.dictionary != null) return error.UnsupportedType;
    return std.mem.sliceTo(schema.format, 0);
}

/// The name of a schema; one without a name has the empty name.
pub fn nameOf(schema: *const ArrowSchema) []const u8 {
    return if (schema.name) |n| std.mem.sliceTo(n, 0) else "";
}

fn isNullable(schema: *const ArrowSchema) bool {
    return (schema.flags & arrow.ARROW_FLAG_NULLABLE) != 0;
}

/// A ColumnDef of a top-level Arrow column; it owns a copy of every name it holds.
fn arrowSchemaToColumnDef(allocator: Allocator, schema: *const ArrowSchema) !ColumnDef {
    const fmt = try formatOf(schema);
    const name = try allocator.dupe(u8, nameOf(schema));
    errdefer allocator.free(name);
    const nullable = isNullable(schema);

    if (std.mem.eql(u8, fmt, "+l")) {
        return arrowListToColumnDef(allocator, schema, name, nullable);
    }
    if (std.mem.eql(u8, fmt, "+m")) {
        return arrowMapToColumnDef(allocator, schema, name, nullable);
    }
    if (std.mem.eql(u8, fmt, "+s")) {
        return arrowStructToColumnDef(allocator, schema, name, nullable);
    }

    return arrowLeafToColumnDef(schema, name, nullable);
}

/// Whether a list or a struct with a child of this format is written from a schema node: the
/// writers of flat lists and flat struct fields take neither nested nor FIXED_LEN_BYTE_ARRAY
/// children.
fn needsSchemaNode(child_fmt: []const u8) bool {
    if (child_fmt.len >= 2 and child_fmt[0] == '+') return true; // nested
    const info = ArrowFormatInfo.parse(child_fmt) catch return false;
    return info.physical_type == .fixed_len_byte_array;
}

/// Allocates the schema node tree of an Arrow schema; free it with `freeSchemaNode`.
fn arrowSchemaToSchemaNode(allocator: Allocator, schema: *const ArrowSchema, nullable: bool, depth: usize) !*const SchemaNode {
    // The schema comes from the caller and recursion is per level, so the depth is bounded.
    if (depth > max_arrow_depth) return error.InvalidSchema;
    const fmt = try formatOf(schema);

    // The optional wrapper is allocated first, so nothing can fail after the children exist.
    const opt_node: ?*SchemaNode = if (nullable) allocator.create(SchemaNode) catch return error.OutOfMemory else null;
    errdefer if (opt_node) |o| allocator.destroy(o);
    const node = allocator.create(SchemaNode) catch return error.OutOfMemory;
    errdefer allocator.destroy(node);

    if (std.mem.eql(u8, fmt, "+l") or std.mem.eql(u8, fmt, "+L")) {
        if (schema.n_children != 1) return error.InvalidSchema;
        const children: [*]*ArrowSchema = schema.children orelse return error.InvalidSchema;
        const elem = children[0];
        const elem_node = try arrowSchemaToSchemaNode(allocator, elem, isNullable(elem), depth + 1);
        node.* = .{ .list = elem_node };
    } else if (std.mem.eql(u8, fmt, "+s")) {
        const nc = safe.castTo(usize, schema.n_children) catch return error.InvalidSchema;
        const children: [*]*ArrowSchema = schema.children orelse return error.InvalidSchema;
        const fields = allocator.alloc(SchemaNode.Field, nc) catch return error.OutOfMemory;
        var built: usize = 0;
        errdefer {
            freeFields(allocator, fields[0..built]);
            allocator.free(fields);
        }
        for (0..nc) |i| {
            const child = children[i];
            const child_name = try allocator.dupe(u8, nameOf(child));
            errdefer allocator.free(child_name);
            fields[i] = .{
                .name = child_name,
                .node = try arrowSchemaToSchemaNode(allocator, child, isNullable(child), depth + 1),
            };
            built = i + 1;
        }
        node.* = .{ .struct_ = .{ .fields = fields } };
    } else if (std.mem.eql(u8, fmt, "+m")) {
        if (schema.n_children != 1) return error.InvalidSchema;
        const entries: [*]*ArrowSchema = schema.children orelse return error.InvalidSchema;
        const entries_sch = entries[0];
        _ = try formatOf(entries_sch);
        if (entries_sch.n_children != 2) return error.InvalidSchema;
        const kv_children: [*]*ArrowSchema = entries_sch.children orelse return error.InvalidSchema;
        const key_node = try arrowSchemaToSchemaNode(allocator, kv_children[0], false, depth + 1);
        errdefer freeSchemaNode(allocator, key_node);
        const val_node = try arrowSchemaToSchemaNode(allocator, kv_children[1], isNullable(kv_children[1]), depth + 1);
        node.* = .{ .map = .{ .key = key_node, .value = val_node } };
    } else {
        node.* = (try ArrowFormatInfo.ofLeaf(schema)).toSchemaNode();
    }

    if (opt_node) |o| {
        o.* = .{ .optional = node };
        return o;
    }
    return node;
}

/// The Parquet type of an Arrow leaf: `parse` takes it from the format, and `ofLeaf` also from
/// the extension type.
pub const ArrowFormatInfo = struct {
    physical_type: format.PhysicalType,
    logical_type: ?format.LogicalType = null,
    type_length: ?i32 = null,

    /// The type of a leaf's schema: a format, and for 16 bytes the extension type that makes
    /// them a UUID.
    fn ofLeaf(schema: *const ArrowSchema) !ArrowFormatInfo {
        const fmt = try formatOf(schema);
        var info = try parse(fmt);
        if (std.mem.eql(u8, fmt, "w:16")) {
            const extension = try arrow.extensionName(schema.metadata) orelse return info;
            if (std.mem.eql(u8, extension, arrow.uuid_extension)) info.logical_type = .uuid;
        }
        return info;
    }

    pub fn parse(fmt: []const u8) !ArrowFormatInfo {
        if (fmt.len == 1) {
            return switch (fmt[0]) {
                'b' => .{ .physical_type = .boolean },
                'c' => .{ .physical_type = .int32, .logical_type = .{ .int = .{ .bit_width = 8, .is_signed = true } } },
                'C' => .{ .physical_type = .int32, .logical_type = .{ .int = .{ .bit_width = 8, .is_signed = false } } },
                's' => .{ .physical_type = .int32, .logical_type = .{ .int = .{ .bit_width = 16, .is_signed = true } } },
                'S' => .{ .physical_type = .int32, .logical_type = .{ .int = .{ .bit_width = 16, .is_signed = false } } },
                'i' => .{ .physical_type = .int32 },
                'I' => .{ .physical_type = .int32, .logical_type = .{ .int = .{ .bit_width = 32, .is_signed = false } } },
                'l' => .{ .physical_type = .int64 },
                'L' => .{ .physical_type = .int64, .logical_type = .{ .int = .{ .bit_width = 64, .is_signed = false } } },
                'e' => .{ .physical_type = .fixed_len_byte_array, .type_length = 2, .logical_type = .float16 },
                'f' => .{ .physical_type = .float },
                'g' => .{ .physical_type = .double },
                'u', 'U' => .{ .physical_type = .byte_array, .logical_type = .string },
                'z', 'Z' => .{ .physical_type = .byte_array },
                else => return error.UnsupportedType,
            };
        }
        if (std.mem.eql(u8, fmt, "tdD") or std.mem.eql(u8, fmt, "tdm")) {
            return .{ .physical_type = .int32, .logical_type = .date };
        }
        if (std.mem.eql(u8, fmt, "ttm") or std.mem.eql(u8, fmt, "tts")) {
            return .{ .physical_type = .int32, .logical_type = .{ .time = .{ .is_adjusted_to_utc = false, .unit = .millis } } };
        }
        if (std.mem.eql(u8, fmt, "ttu")) {
            return .{ .physical_type = .int64, .logical_type = .{ .time = .{ .is_adjusted_to_utc = false, .unit = .micros } } };
        }
        if (std.mem.eql(u8, fmt, "ttn")) {
            return .{ .physical_type = .int64, .logical_type = .{ .time = .{ .is_adjusted_to_utc = false, .unit = .nanos } } };
        }
        if (fmt.len >= 4 and std.mem.eql(u8, fmt[0..2], "ts")) {
            const unit: format.TimeUnit = switch (fmt[2]) {
                's', 'm' => .millis,
                'u' => .micros,
                'n' => .nanos,
                else => return error.UnsupportedType,
            };
            // Arrow stores values with any time zone as UTC; the zone is for display.
            const is_utc = fmt.len > 4;
            return .{ .physical_type = .int64, .logical_type = .{ .timestamp = .{ .is_adjusted_to_utc = is_utc, .unit = unit } } };
        }
        if (fmt.len >= 2 and fmt[0] == 'w' and fmt[1] == ':') {
            const type_length = std.fmt.parseInt(i32, fmt[2..], 10) catch return error.InvalidSchema;
            // toSchemaNode casts it to u32.
            if (type_length <= 0) return error.InvalidSchema;
            return .{ .physical_type = .fixed_len_byte_array, .type_length = type_length };
        }
        if (fmt.len >= 4 and fmt[0] == 'd' and fmt[1] == ':') {
            const params = fmt[2..];
            var parts = std.mem.splitScalar(u8, params, ',');
            const prec_str = parts.next() orelse return error.InvalidSchema;
            const scale_str = parts.next() orelse return error.InvalidSchema;
            const precision = std.fmt.parseInt(i32, prec_str, 10) catch return error.InvalidSchema;
            const scale = std.fmt.parseInt(i32, scale_str, 10) catch return error.InvalidSchema;
            // The bit width (32, 64, 128, 256) is the Arrow layout; the Parquet storage follows
            // from the precision.
            _ = arrowDecimalWidth(fmt) catch return error.InvalidSchema;
            if (precision < 1 or precision > 76 or scale < 0 or scale > precision) return error.InvalidSchema;
            const decimal: format.LogicalType = .{ .decimal = .{ .precision = precision, .scale = scale } };
            if (precision <= 9) return .{ .physical_type = .int32, .logical_type = decimal };
            if (precision <= 18) return .{ .physical_type = .int64, .logical_type = decimal };
            const len = safe.castTo(i32, decimalStorageBytes(precision)) catch unreachable; // at most 32
            return .{ .physical_type = .fixed_len_byte_array, .type_length = len, .logical_type = decimal };
        }
        return error.UnsupportedType;
    }

    fn toSchemaNode(self: ArrowFormatInfo) SchemaNode {
        return switch (self.physical_type) {
            .boolean => .{ .boolean = .{} },
            .int32 => .{ .int32 = .{ .logical = self.logical_type } },
            .int64 => .{ .int64 = .{ .logical = self.logical_type } },
            .float => .{ .float = .{} },
            .double => .{ .double = .{} },
            .byte_array => .{ .byte_array = .{ .logical = self.logical_type } },
            .fixed_len_byte_array => .{
                .fixed_len_byte_array = .{
                    .len = safe.castTo(u32, self.type_length orelse 0) catch unreachable, // type_length from parsed format
                    .logical = self.logical_type,
                },
            },
            .int96 => .{ .int64 = .{} },
        };
    }
};

fn arrowLeafToColumnDef(schema: *const ArrowSchema, name: []const u8, nullable: bool) !ColumnDef {
    const info = try ArrowFormatInfo.ofLeaf(schema);
    return .{
        .name = name,
        .type_ = info.physical_type,
        .optional = nullable,
        .logical_type = info.logical_type,
        .type_length = info.type_length,
    };
}

fn arrowListToColumnDef(allocator: Allocator, schema: *const ArrowSchema, name: []const u8, nullable: bool) !ColumnDef {
    if (schema.n_children != 1) return error.InvalidSchema;
    const children: [*]*ArrowSchema = schema.children orelse return error.InvalidSchema;
    const element = children[0];
    const elem_fmt = try formatOf(element);

    if (needsSchemaNode(elem_fmt)) {
        const node = try arrowSchemaToSchemaNode(allocator, schema, nullable, 0);
        return ColumnDef.fromNode(name, node);
    }

    var def = try arrowLeafToColumnDef(element, name, nullable);
    def.is_list = true;
    def.element_optional = isNullable(element);
    return def;
}

/// Maps are written from a schema node, which keeps the key's and value's logical types and
/// supports every key and value format.
fn arrowMapToColumnDef(allocator: Allocator, schema: *const ArrowSchema, name: []const u8, nullable: bool) !ColumnDef {
    if (schema.n_children != 1) return error.InvalidSchema;
    const entries: [*]*ArrowSchema = schema.children orelse return error.InvalidSchema;
    if (entries[0].n_children != 2) return error.InvalidSchema;
    const node = try arrowSchemaToSchemaNode(allocator, schema, nullable, 0);
    return ColumnDef.fromNode(name, node);
}

fn arrowStructToColumnDef(allocator: Allocator, schema: *const ArrowSchema, name: []const u8, nullable: bool) !ColumnDef {
    const nc = safe.castTo(usize, schema.n_children) catch return error.InvalidSchema;
    const children: [*]*ArrowSchema = schema.children orelse return error.InvalidSchema;

    for (children[0..nc]) |child| if (needsSchemaNode(try formatOf(child))) {
        const node = try arrowSchemaToSchemaNode(allocator, schema, nullable, 0);
        return ColumnDef.fromNode(name, node);
    };

    const struct_fields = try allocator.alloc(StructField, nc);
    var built: usize = 0;
    errdefer {
        for (struct_fields[0..built]) |f| allocator.free(f.name);
        allocator.free(struct_fields);
    }

    for (0..nc) |i| {
        const child = children[i];
        const child_nullable = isNullable(child);

        const child_def = try arrowLeafToColumnDef(child, "", child_nullable);
        const child_name = try allocator.dupe(u8, nameOf(child));
        built = i + 1;
        struct_fields[i] = .{
            .name = child_name,
            .type_ = child_def.type_,
            .optional = child_nullable,
            .logical_type = child_def.logical_type,
        };
    }

    return .{
        .name = name,
        .type_ = .int32,
        .optional = nullable,
        .is_struct = true,
        .struct_fields = struct_fields,
        .struct_fields_owned = true,
    };
}

/// Arrow arrays nested deeper than this are rejected by `checkedArray`.
pub const max_arrow_depth = 64;

/// Bytes per entry of an Arrow decimal format "d:p,s[,bit width]": 16 (decimal128) without a
/// bit width; 4, 8, 16 or 32 for a bit width of 32, 64, 128 or 256.
pub fn arrowDecimalWidth(fmt: []const u8) error{InvalidSchema}!usize {
    var parts = std.mem.splitScalar(u8, fmt[2..], ',');
    _ = parts.next();
    _ = parts.next();
    const bits = parts.next() orelse return 16;
    return switch (std.fmt.parseInt(u16, bits, 10) catch return error.InvalidSchema) {
        32 => 4,
        64 => 8,
        128 => 16,
        256 => 32,
        else => error.InvalidSchema,
    };
}

/// Bytes of the FIXED_LEN_BYTE_ARRAY storage of a decimal of `precision` (1 to 76): the
/// fewest that hold every value of that many digits.
fn decimalStorageBytes(precision: i32) usize {
    if (precision <= 38) return types.decimalByteLengthRuntime(precision);
    // ceil((precision * log2(10) + 1) / 8)
    const bits = @as(f64, @floatFromInt(precision)) * std.math.log2(10.0) + 1.0;
    return @intFromFloat(@ceil(bits / 8.0));
}
