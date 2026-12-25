//! The row writer and schema builder entry points of the three surfaces, after the handle is
//! found.

const std = @import("std");
const err = @import("../c/error.zig");
const metadata = @import("metadata.zig");
const format = @import("../../core/format.zig");
const safe = @import("../../core/safe.zig");
const schema_mod = @import("../../core/schema.zig");
const handles = @import("handles.zig");

const RowWriterHandle = handles.RowWriterHandle;
const DynamicWriter = handles.DynamicWriter;
const TypeInfo = handles.TypeInfo;
const SchemaNode = schema_mod.SchemaNode;
const Value = @import("../../core/value.zig").Value;
const ZP_OK = err.ZP_OK;

const unknown_type_msg = "unknown column type";

/// An index that the caller passed, or null when it is negative.
fn toUsize(v: c_int) ?usize {
    if (v < 0) return null;
    return safe.castTo(usize, v) catch unreachable; // guarded by v < 0 check above
}

// ============================================================================
// Columns and options
// ============================================================================

fn addTypedColumn(handle: *RowWriterHandle, name: [*:0]const u8, info: TypeInfo) c_int {
    handle.addColumn(name, info) catch |e| return handle.err_ctx.failIn("addColumn", e);
    return ZP_OK;
}

pub fn addColumn(handle: *RowWriterHandle, name: ?[*:0]const u8, col_type: c_int) c_int {
    const n = name orelse return handle.err_ctx.failNull();
    const info = handles.typeInfoFromZpType(col_type) orelse
        return handle.err_ctx.fail(err.ZP_ERROR_INVALID_ARGUMENT, unknown_type_msg);
    return addTypedColumn(handle, n, info);
}

/// Why there is no DECIMAL of this precision and scale, or null when there is.
fn decimalError(precision: c_int, scale: c_int) ?[]const u8 {
    if (precision < 1 or precision > 38) return "decimal precision must be 1-38";
    if (scale < 0 or scale > precision) return "decimal scale must be 0..precision";
    return null;
}

pub fn addColumnDecimal(handle: *RowWriterHandle, name: ?[*:0]const u8, precision: c_int, scale: c_int) c_int {
    const n = name orelse return handle.err_ctx.failNull();
    if (decimalError(precision, scale)) |message| return handle.err_ctx.fail(err.ZP_ERROR_INVALID_ARGUMENT, message);
    return addTypedColumn(handle, n, TypeInfo.forDecimal(precision, scale));
}

/// The CRS a caller passed: none for a null pointer or a length of 0 or less.
fn crsSlice(crs_ptr: ?[*]const u8, crs_len: c_int) ?[]const u8 {
    const ptr = crs_ptr orelse return null;
    const len = toUsize(crs_len) orelse return null;
    return if (len > 0) ptr[0..len] else null;
}

pub fn addColumnGeometry(handle: *RowWriterHandle, name: ?[*:0]const u8, crs_ptr: ?[*]const u8, crs_len: c_int) c_int {
    const n = name orelse return handle.err_ctx.failNull();
    return addTypedColumn(handle, n, .{
        .physical = .bytes,
        .logical = .{ .geometry = .{ .crs = crsSlice(crs_ptr, crs_len) } },
        .type_length = null,
    });
}

pub fn addColumnGeography(handle: *RowWriterHandle, name: ?[*:0]const u8, crs_ptr: ?[*]const u8, crs_len: c_int, algorithm: c_int) c_int {
    const n = name orelse return handle.err_ctx.failNull();
    const algo: ?format.EdgeInterpolationAlgorithm = switch (algorithm) {
        0 => .spherical,
        1 => .vincenty,
        2 => .thomas,
        3 => .andoyer,
        4 => .karney,
        else => null,
    };
    return addTypedColumn(handle, n, .{
        .physical = .bytes,
        .logical = .{ .geography = .{ .crs = crsSlice(crs_ptr, crs_len), .algorithm = algo } },
        .type_length = null,
    });
}

pub fn addColumnNested(handle: *RowWriterHandle, name: ?[*:0]const u8, schema: ?*const anyopaque) c_int {
    const n = name orelse return handle.err_ctx.failNull();
    const node = requireNode(handle, schema) orelse return handle.err_ctx.code;
    handle.addColumnNested(n, node) catch |e| return handle.err_ctx.failIn("addColumnNested", e);
    return ZP_OK;
}

pub fn setCompression(handle: *RowWriterHandle, codec: c_int) c_int {
    if (handle.writer.hasBegun()) return handle.err_ctx.fail(err.ZP_ERROR_INVALID_STATE, "cannot set compression after begin");
    const cc = format.CompressionCodec.fromInt(codec) catch
        return handle.err_ctx.fail(err.ZP_ERROR_INVALID_ARGUMENT, "unknown compression codec");
    handle.writer.setCompression(cc);
    return ZP_OK;
}

pub fn setColumnCodec(handle: *RowWriterHandle, col_index: c_int, codec: c_int) c_int {
    if (handle.writer.hasBegun()) return handle.err_ctx.fail(err.ZP_ERROR_INVALID_STATE, "cannot set column codec after begin");
    const idx = metadata.toIndex(&handle.err_ctx, col_index, "negative column index", "column index out of range") orelse
        return handle.err_ctx.code;
    const cc = format.CompressionCodec.fromInt(codec) catch
        return handle.err_ctx.fail(err.ZP_ERROR_INVALID_ARGUMENT, "unknown compression codec");
    handle.writer.setColumnCompression(idx, cc) catch |e| return handle.err_ctx.failIn("setColumnCodec", e);
    return ZP_OK;
}

pub fn setRowGroupSize(handle: *RowWriterHandle, max_rows: i64) c_int {
    if (max_rows <= 0) return handle.err_ctx.fail(err.ZP_ERROR_INVALID_ARGUMENT, "row group size must be positive");
    const limit = safe.castTo(usize, max_rows) catch
        return handle.err_ctx.fail(err.ZP_ERROR_INVALID_ARGUMENT, "row group size out of range");
    handle.writer.setRowGroupSize(limit);
    return ZP_OK;
}

pub fn setKvMetadata(handle: *RowWriterHandle, key: ?[*]const u8, key_len: usize, value: ?[*]const u8, value_len: usize) c_int {
    const k = key orelse return handle.err_ctx.failNull();
    const v: ?[]const u8 = if (value) |vp| vp[0..value_len] else null;
    handle.writer.setKvMetadata(k[0..key_len], v) catch |e| return handle.err_ctx.failIn("setKvMetadata", e);
    return ZP_OK;
}

// ============================================================================
// Rows
// ============================================================================

pub fn begin(handle: *RowWriterHandle) c_int {
    handle.begin() catch |e| return handle.err_ctx.failIn("begin", e);
    return ZP_OK;
}

/// Calls the `DynamicWriter` method `method` for the column `col_index`.
pub fn columnOp(handle: *RowWriterHandle, comptime method: []const u8, col_index: c_int, args: anytype) c_int {
    const col = toUsize(col_index) orelse return handle.err_ctx.fail(err.ZP_ERROR_INVALID_ARGUMENT, "invalid column index");
    @call(.auto, @field(DynamicWriter, method), .{ &handle.writer, col } ++ args) catch |e|
        return handle.err_ctx.failIn(method, e);
    return ZP_OK;
}

/// `columnOp` for a method that takes bytes.
pub fn columnBytes(handle: *RowWriterHandle, comptime method: []const u8, col_index: c_int, data: ?[*]const u8, len: usize) c_int {
    const ptr = data orelse return handle.err_ctx.failNull();
    return columnOp(handle, method, col_index, .{ptr[0..len]});
}

pub fn setField(handle: *RowWriterHandle, col_index: c_int, field_index: c_int, value: Value) c_int {
    return fieldOp(handle, "setStructField", col_index, field_index, value);
}

pub fn setFieldBytes(handle: *RowWriterHandle, col_index: c_int, field_index: c_int, data: ?[*]const u8, len: usize) c_int {
    const ptr = data orelse return handle.err_ctx.failNull();
    return fieldOp(handle, "setStructFieldBytes", col_index, field_index, ptr[0..len]);
}

fn fieldOp(handle: *RowWriterHandle, comptime method: []const u8, col_index: c_int, field_index: c_int, value: anytype) c_int {
    const field = toUsize(field_index) orelse return handle.err_ctx.fail(err.ZP_ERROR_INVALID_ARGUMENT, "invalid field index");
    return columnOp(handle, method, col_index, .{ field, value });
}

pub fn addRow(handle: *RowWriterHandle) c_int {
    handle.addRow() catch |e| return handle.err_ctx.failIn("addRow", e);
    return ZP_OK;
}

pub fn flush(handle: *RowWriterHandle) c_int {
    handle.flush() catch |e| return handle.err_ctx.failIn("flush", e);
    return ZP_OK;
}

pub fn close(handle: *RowWriterHandle) c_int {
    handle.writerClose() catch |e| return handle.err_ctx.failIn("close", e);
    return ZP_OK;
}

/// `len_out` points to the surface's length type.
pub fn getBuffer(handle: *RowWriterHandle, data_out: ?*[*]const u8, len_out: anytype) c_int {
    const d_out = data_out orelse return handle.err_ctx.failNull();
    const l_out = len_out orelse return handle.err_ctx.failNull();

    switch (handle.backend) {
        .buffer => |bt| {
            const w = bt.written();
            d_out.* = w.ptr;
            l_out.* = safe.castTo(@TypeOf(l_out.*), w.len) catch
                return handle.err_ctx.fail(err.ZP_ERROR_INVALID_DATA, "buffer too large for u32");
            return ZP_OK;
        },
        .external => return handle.err_ctx.fail(err.ZP_ERROR_INVALID_STATE, err.not_memory_msg),
    }
}

// ============================================================================
// Schema builder (nested types)
// ============================================================================

/// The node that the caller passed, or null after recording that it is null.
fn requireNode(handle: *RowWriterHandle, ptr: ?*const anyopaque) ?*const SchemaNode {
    const given = ptr orelse refuseNull(handle);
    return @ptrCast(@alignCast(given));
}

// A schema constructor returns null when it refuses its input. These record why.

fn refuseNull(handle: *RowWriterHandle) ?*const anyopaque {
    _ = handle.err_ctx.failNull();
    return null;
}

fn refuseError(handle: *RowWriterHandle, e: anyerror) ?*const anyopaque {
    _ = handle.err_ctx.failWith(e);
    return null;
}

fn refuseNode(handle: *RowWriterHandle, message: []const u8) ?*const anyopaque {
    _ = handle.err_ctx.fail(err.ZP_ERROR_INVALID_ARGUMENT, message);
    return null;
}

/// A node that the handle's writer owns, or null after recording why not.
fn allocNode(handle: *RowWriterHandle, node: SchemaNode) ?*const anyopaque {
    return @ptrCast(handle.writer.allocSchemaNode(node) catch |e| return refuseError(handle, e));
}

fn leafNode(handle: *RowWriterHandle, info: TypeInfo) ?*const anyopaque {
    return allocNode(handle, switch (info.physical) {
        .bool_ => .{ .boolean = .{ .logical = info.logical } },
        .int32 => .{ .int32 = .{ .logical = info.logical } },
        .int64 => .{ .int64 = .{ .logical = info.logical } },
        .float_ => .{ .float = .{ .logical = info.logical } },
        .double_ => .{ .double = .{ .logical = info.logical } },
        .bytes => .{ .byte_array = .{ .logical = info.logical } },
        .fixed_bytes => .{
            .fixed_len_byte_array = .{
                .len = safe.castTo(u32, info.type_length orelse 0) catch unreachable, // type_length is at most 16
                .logical = info.logical,
                .converted_type = info.converted_type,
            },
        },
        .nested => return refuseNode(handle, unknown_type_msg),
    });
}

pub fn schemaPrimitive(handle: *RowWriterHandle, zp_type: c_int) ?*const anyopaque {
    return leafNode(handle, handles.typeInfoFromZpType(zp_type) orelse return refuseNode(handle, unknown_type_msg));
}

pub fn schemaDecimal(handle: *RowWriterHandle, precision: c_int, scale: c_int) ?*const anyopaque {
    if (decimalError(precision, scale)) |message| return refuseNode(handle, message);
    return leafNode(handle, TypeInfo.forDecimal(precision, scale));
}

pub fn schemaOptional(handle: *RowWriterHandle, inner: ?*const anyopaque) ?*const anyopaque {
    return allocNode(handle, .{ .optional = requireNode(handle, inner) orelse return null });
}

pub fn schemaList(handle: *RowWriterHandle, element: ?*const anyopaque) ?*const anyopaque {
    return allocNode(handle, .{ .list = requireNode(handle, element) orelse return null });
}

pub fn schemaMap(handle: *RowWriterHandle, key_schema: ?*const anyopaque, value_schema: ?*const anyopaque) ?*const anyopaque {
    const k = requireNode(handle, key_schema) orelse return null;
    const v = requireNode(handle, value_schema) orelse return null;
    return allocNode(handle, .{ .map = .{ .key = k, .value = v } });
}

pub fn schemaStruct(
    handle: *RowWriterHandle,
    field_names: ?[*]const ?[*:0]const u8,
    field_schemas: ?[*]const ?*const anyopaque,
    field_count: c_int,
) ?*const anyopaque {
    const names = field_names orelse return refuseNull(handle);
    const schemas = field_schemas orelse return refuseNull(handle);
    const count = toUsize(field_count) orelse 0;
    if (count == 0) return refuseNode(handle, "a struct needs at least one field");

    const fields = handle.writer.allocSchemaFields(count) catch |e| return refuseError(handle, e);
    for (fields, 0..) |*field, i| {
        const name = names[i] orelse return refuseNull(handle);
        const node = requireNode(handle, schemas[i]) orelse return null;
        field.* = .{
            .name = handle.writer.dupeSchemaName(std.mem.sliceTo(name, 0)) catch |e| return refuseError(handle, e),
            .node = node,
        };
    }

    return allocNode(handle, .{ .struct_ = .{ .fields = fields } });
}
