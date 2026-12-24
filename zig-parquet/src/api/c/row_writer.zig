//! C ABI row writer entry points.
//!
//! Cursor-based row-oriented API for writing Parquet files without Arrow
//! knowledge. Backed by column_writer directly for multi-row-group support.
//!
//! Workflow:
//!   1. Open with zp_row_writer_open_*
//!   2. Define schema with zp_row_writer_add_column (before begin)
//!   3. Optionally set compression with zp_row_writer_set_compression
//!   4. Call zp_row_writer_begin to finalize schema
//!   5. Build rows: set_int32/set_bytes/... then add_row
//!   6. Optionally flush to write a row group boundary
//!   7. Close with zp_row_writer_close (writes remaining rows + footer)
//!   8. For memory backend: get_buffer to retrieve output
//!   9. Free with zp_row_writer_free

const builtin = @import("builtin");
const err = @import("error.zig");
const handles = @import("handles.zig");
const row_write = @import("../shared/row_write.zig");
const shared_handles = @import("../shared/handles.zig");

const Value = @import("../../core/value.zig").Value;

const castHandle = shared_handles.castHandle;
const DynamicWriter = shared_handles.DynamicWriter;
const toUsize = row_write.toUsize;
const RowWriterHandle = handles.RowWriterHandle;

const ZP_OK = err.ZP_OK;
const is_wasm = builtin.cpu.arch == .wasm32 or builtin.cpu.arch == .wasm64;

// ============================================================================
// Open
// ============================================================================

pub export fn zp_row_writer_open_memory(
    handle_out: ?*?*anyopaque,
) callconv(.c) c_int {
    const out = handle_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = null;

    const handle = RowWriterHandle.openMemory() catch |e| return err.mapError(e);
    out.* = @ptrCast(handle);
    return ZP_OK;
}

pub export fn zp_row_writer_open_callbacks(
    ctx: ?*anyopaque,
    write_fn: ?*const fn (?*anyopaque, [*]const u8, usize) callconv(.c) c_int,
    close_fn: ?*const fn (?*anyopaque) callconv(.c) c_int,
    handle_out: ?*?*anyopaque,
) callconv(.c) c_int {
    const out = handle_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = null;
    const w_fn = write_fn orelse return err.ZP_ERROR_INVALID_ARGUMENT;

    const handle = handles.openCallbackRowWriter(ctx, w_fn, close_fn) catch |e| return err.mapError(e);
    out.* = @ptrCast(handle);
    return ZP_OK;
}

pub export fn zp_row_writer_open_file(
    path: ?[*:0]const u8,
    handle_out: ?*?*anyopaque,
) callconv(.c) c_int {
    if (is_wasm) return err.ZP_ERROR_UNSUPPORTED;
    const out = handle_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = null;
    const p = path orelse return err.ZP_ERROR_INVALID_ARGUMENT;

    const handle = handles.openFileRowWriter(p) catch |e| return err.mapError(e);
    out.* = @ptrCast(handle);
    return ZP_OK;
}

// ============================================================================
// Schema
// ============================================================================

pub export fn zp_row_writer_add_column(
    handle_ptr: ?*anyopaque,
    name: ?[*:0]const u8,
    col_type: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.addColumn(handle, name, col_type);
}

pub export fn zp_row_writer_add_column_decimal(
    handle_ptr: ?*anyopaque,
    name: ?[*:0]const u8,
    precision: c_int,
    scale: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.addColumnDecimal(handle, name, precision, scale);
}

pub export fn zp_row_writer_add_column_geometry(
    handle_ptr: ?*anyopaque,
    name: ?[*:0]const u8,
    crs_ptr: ?[*]const u8,
    crs_len: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.addColumnGeometry(handle, name, crs_ptr, crs_len);
}

pub export fn zp_row_writer_add_column_geography(
    handle_ptr: ?*anyopaque,
    name: ?[*:0]const u8,
    crs_ptr: ?[*]const u8,
    crs_len: c_int,
    algorithm: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.addColumnGeography(handle, name, crs_ptr, crs_len, algorithm);
}

pub export fn zp_row_writer_set_compression(
    handle_ptr: ?*anyopaque,
    codec: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.setCompression(handle, codec);
}

/// Set per-column compression codec (must be called after add_column, before begin).
pub export fn zp_row_writer_set_column_codec(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    codec: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.setColumnCodec(handle, col_index, codec);
}

/// Set the maximum number of rows per row group (auto-flush when reached).
pub export fn zp_row_writer_set_row_group_size(
    handle_ptr: ?*anyopaque,
    max_rows: i64,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.setRowGroupSize(handle, max_rows);
}

/// Set a key-value metadata entry (can be called at any time before close).
pub export fn zp_row_writer_set_kv_metadata(
    handle_ptr: ?*anyopaque,
    key: ?[*]const u8,
    key_len: usize,
    value: ?[*]const u8,
    value_len: usize,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.setKvMetadata(handle, key, key_len, value, value_len);
}

pub export fn zp_row_writer_begin(
    handle_ptr: ?*anyopaque,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.begin(handle);
}

// ============================================================================
// Setters
// ============================================================================

pub export fn zp_row_writer_set_null(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return setColumn(handle, "setNull", col_index, .{});
}

pub export fn zp_row_writer_set_bool(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    value: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return setColumn(handle, "setBool", col_index, .{value != 0});
}

pub export fn zp_row_writer_set_int32(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    value: i32,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return setColumn(handle, "setInt32", col_index, .{value});
}

pub export fn zp_row_writer_set_int64(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    value: i64,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return setColumn(handle, "setInt64", col_index, .{value});
}

pub export fn zp_row_writer_set_float(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    value: f32,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return setColumn(handle, "setFloat", col_index, .{value});
}

pub export fn zp_row_writer_set_double(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    value: f64,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return setColumn(handle, "setDouble", col_index, .{value});
}

pub export fn zp_row_writer_set_bytes(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    data: ?[*]const u8,
    len: usize,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const col = toUsize(col_index) orelse return handle.err_ctx.fail(err.ZP_ERROR_INVALID_ARGUMENT, "invalid column index");
    const ptr = data orelse return handle.err_ctx.fail(err.ZP_ERROR_INVALID_ARGUMENT, "null data pointer");
    handle.writer.setBytes(col, ptr[0..len]) catch |e| return handle.err_ctx.failIn("setBytes", e);
    return ZP_OK;
}

// ============================================================================
// Schema builder (nested types)
// ============================================================================

pub export fn zp_schema_primitive(
    handle_ptr: ?*anyopaque,
    zp_type: c_int,
) callconv(.c) ?*const anyopaque {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return null;
    return row_write.schemaPrimitive(handle, zp_type);
}

pub export fn zp_schema_decimal(
    handle_ptr: ?*anyopaque,
    precision: c_int,
    scale: c_int,
) callconv(.c) ?*const anyopaque {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return null;
    return row_write.schemaDecimal(handle, precision, scale);
}

pub export fn zp_schema_optional(
    handle_ptr: ?*anyopaque,
    inner: ?*const anyopaque,
) callconv(.c) ?*const anyopaque {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return null;
    return row_write.schemaOptional(handle, inner);
}

pub export fn zp_schema_list(
    handle_ptr: ?*anyopaque,
    element: ?*const anyopaque,
) callconv(.c) ?*const anyopaque {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return null;
    return row_write.schemaList(handle, element);
}

pub export fn zp_schema_map(
    handle_ptr: ?*anyopaque,
    key_schema: ?*const anyopaque,
    value_schema: ?*const anyopaque,
) callconv(.c) ?*const anyopaque {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return null;
    return row_write.schemaMap(handle, key_schema, value_schema);
}

pub export fn zp_schema_struct(
    handle_ptr: ?*anyopaque,
    field_names: ?[*]const ?[*:0]const u8,
    field_schemas: ?[*]const ?*const anyopaque,
    field_count: c_int,
) callconv(.c) ?*const anyopaque {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return null;
    return row_write.schemaStruct(handle, field_names, field_schemas, field_count);
}

pub export fn zp_row_writer_add_column_nested(
    handle_ptr: ?*anyopaque,
    name: ?[*:0]const u8,
    schema: ?*const anyopaque,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.addColumnNested(handle, name, schema);
}

// ============================================================================
// Nested value builders
// ============================================================================

pub export fn zp_row_writer_begin_list(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "beginList", col_index, .{});
}

pub export fn zp_row_writer_end_list(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "endList", col_index, .{});
}

pub export fn zp_row_writer_append_null(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "appendNestedValue", col_index, .{@as(Value, .null_val)});
}

pub export fn zp_row_writer_append_bool(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    value: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "appendNestedValue", col_index, .{Value{ .bool_val = value != 0 }});
}

pub export fn zp_row_writer_append_int32(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    value: i32,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "appendNestedValue", col_index, .{Value{ .int32_val = value }});
}

pub export fn zp_row_writer_append_int64(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    value: i64,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "appendNestedValue", col_index, .{Value{ .int64_val = value }});
}

pub export fn zp_row_writer_append_float(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    value: f32,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "appendNestedValue", col_index, .{Value{ .float_val = value }});
}

pub export fn zp_row_writer_append_double(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    value: f64,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "appendNestedValue", col_index, .{Value{ .double_val = value }});
}

pub export fn zp_row_writer_append_bytes(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    data: ?[*]const u8,
    len: usize,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const ptr = data orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "appendNestedBytes", col_index, .{ptr[0..len]});
}

pub export fn zp_row_writer_begin_struct(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "beginStruct", col_index, .{});
}

pub export fn zp_row_writer_set_field_null(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    field_index: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const fi = toUsize(field_index) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setStructField", col_index, .{ fi, @as(Value, .null_val) });
}

pub export fn zp_row_writer_set_field_int32(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    field_index: c_int,
    value: i32,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const fi = toUsize(field_index) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setStructField", col_index, .{ fi, Value{ .int32_val = value } });
}

pub export fn zp_row_writer_set_field_int64(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    field_index: c_int,
    value: i64,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const fi = toUsize(field_index) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setStructField", col_index, .{ fi, Value{ .int64_val = value } });
}

pub export fn zp_row_writer_set_field_float(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    field_index: c_int,
    value: f32,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const fi = toUsize(field_index) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setStructField", col_index, .{ fi, Value{ .float_val = value } });
}

pub export fn zp_row_writer_set_field_double(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    field_index: c_int,
    value: f64,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const fi = toUsize(field_index) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setStructField", col_index, .{ fi, Value{ .double_val = value } });
}

pub export fn zp_row_writer_set_field_bool(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    field_index: c_int,
    value: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const fi = toUsize(field_index) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setStructField", col_index, .{ fi, Value{ .bool_val = value != 0 } });
}

pub export fn zp_row_writer_set_field_bytes(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    field_index: c_int,
    data: ?[*]const u8,
    len: usize,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const fi = toUsize(field_index) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const ptr = data orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setStructFieldBytes", col_index, .{ fi, ptr[0..len] });
}

pub export fn zp_row_writer_end_struct(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "endStruct", col_index, .{});
}

pub export fn zp_row_writer_begin_map(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "beginMap", col_index, .{});
}

pub export fn zp_row_writer_begin_map_entry(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "beginMapEntry", col_index, .{});
}

pub export fn zp_row_writer_end_map_entry(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "endMapEntry", col_index, .{});
}

pub export fn zp_row_writer_end_map(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "endMap", col_index, .{});
}

// ============================================================================
// Commit / Flush / Close
// ============================================================================

pub export fn zp_row_writer_add_row(
    handle_ptr: ?*anyopaque,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    handle.addRow() catch |e| return handle.err_ctx.failIn("addRow", e);
    return ZP_OK;
}

pub export fn zp_row_writer_flush(
    handle_ptr: ?*anyopaque,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.flush(handle);
}

pub export fn zp_row_writer_close(
    handle_ptr: ?*anyopaque,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.close(handle);
}

// ============================================================================
// Buffer access (memory backend)
// ============================================================================

pub export fn zp_row_writer_get_buffer(
    handle_ptr: ?*anyopaque,
    data_out: ?*[*]const u8,
    len_out: ?*usize,
) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.getBuffer(handle, data_out, len_out);
}

// ============================================================================
// Error and free
// ============================================================================

pub export fn zp_row_writer_error_code(handle_ptr: ?*anyopaque) callconv(.c) c_int {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return handle.err_ctx.code;
}

pub export fn zp_row_writer_error_message(handle_ptr: ?*anyopaque) callconv(.c) [*:0]const u8 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return "";
    return handle.err_ctx.message();
}

pub export fn zp_row_writer_free(handle_ptr: ?*anyopaque) callconv(.c) void {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return;
    handle.deinit();
}

// ============================================================================
// Internal helpers
// ============================================================================

/// `row_write.columnOp` for the setters of the current row, which record a message on the
/// handle in the C ABI.
fn setColumn(handle: *RowWriterHandle, comptime method: []const u8, col_index: c_int, args: anytype) c_int {
    const col = toUsize(col_index) orelse return handle.err_ctx.fail(err.ZP_ERROR_INVALID_ARGUMENT, "invalid column index");
    @call(.auto, @field(DynamicWriter, method), .{ &handle.writer, col } ++ args) catch |e|
        return handle.err_ctx.failIn(method, e);
    return ZP_OK;
}
