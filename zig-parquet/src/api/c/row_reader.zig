//! C ABI row reader entry points.
//!
//! Cursor-based row-oriented API for reading Parquet files without Arrow
//! knowledge. Backed by DynamicReader internally.
//!
//! Workflow:
//!   1. Open with zp_row_reader_open_*
//!   2. Inspect schema with get_column_count / get_column_name
//!   3. Load a row group with zp_row_reader_read_row_group
//!   4. Iterate with zp_row_reader_next
//!   5. Access values with get_int32 / get_bytes / etc.
//!   6. Close with zp_row_reader_close

const builtin = @import("builtin");
const err = @import("error.zig");
const handles = @import("handles.zig");
const metadata = @import("../shared/metadata.zig");
const row_read = @import("../shared/row_read.zig");
const value_ops = @import("../shared/value.zig");
const castHandle = @import("../shared/handles.zig").castHandle;
const Value = @import("../../core/value.zig").Value;

const castValue = value_ops.castValue;
const RowReaderHandle = handles.RowReaderHandle;

const ZP_OK = err.ZP_OK;
const is_wasm = builtin.cpu.arch == .wasm32 or builtin.cpu.arch == .wasm64;

// ============================================================================
// Open
// ============================================================================

pub export fn zp_row_reader_open_memory(
    data: ?[*]const u8,
    len: usize,
    handle_out: ?*?*anyopaque,
) callconv(.c) c_int {
    const out = handle_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = null;
    const ptr = data orelse return err.ZP_ERROR_INVALID_ARGUMENT;

    const handle = RowReaderHandle.openMemory(ptr, len) catch |e| return err.mapError(e);
    out.* = @ptrCast(handle);
    return ZP_OK;
}

pub export fn zp_row_reader_open_callbacks(
    ctx: ?*anyopaque,
    read_at_fn: ?*const fn (?*anyopaque, u64, [*]u8, usize, *usize) callconv(.c) c_int,
    size_fn: ?*const fn (?*anyopaque) callconv(.c) u64,
    handle_out: ?*?*anyopaque,
) callconv(.c) c_int {
    const out = handle_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = null;
    const read_fn = read_at_fn orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const sz_fn = size_fn orelse return err.ZP_ERROR_INVALID_ARGUMENT;

    const handle = handles.openCallbackRowReader(ctx, read_fn, sz_fn) catch |e| return err.mapError(e);
    out.* = @ptrCast(handle);
    return ZP_OK;
}

pub export fn zp_row_reader_open_file(
    path: ?[*:0]const u8,
    handle_out: ?*?*anyopaque,
) callconv(.c) c_int {
    if (is_wasm) return err.ZP_ERROR_UNSUPPORTED;
    const out = handle_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = null;
    const p = path orelse return err.ZP_ERROR_INVALID_ARGUMENT;

    const handle = handles.openFileRowReader(p) catch |e| return err.mapError(e);
    out.* = @ptrCast(handle);
    return ZP_OK;
}

// ============================================================================
// Metadata
// ============================================================================

pub export fn zp_row_reader_get_num_row_groups(
    handle_ptr: ?*anyopaque,
    count_out: ?*c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.numRowGroups(&handle.err_ctx, &handle.reader.metadata, count_out);
}

pub export fn zp_row_reader_get_num_rows(
    handle_ptr: ?*anyopaque,
    count_out: ?*i64,
) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.numRows(&handle.err_ctx, &handle.reader.metadata, count_out);
}

pub export fn zp_row_reader_get_column_count(
    handle_ptr: ?*anyopaque,
    count_out: ?*c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_read.columnCount(handle, count_out);
}

/// Get the name of a top-level column. Returns NULL for invalid index.
/// The returned string is valid for the lifetime of the handle.
pub export fn zp_row_reader_get_column_name(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) ?[*:0]const u8 {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return null;
    return row_read.columnName(handle, col_index);
}

// ============================================================================
// Row group loading and iteration
// ============================================================================

/// Load a row group for row-by-row iteration.
/// Any previously loaded rows are freed. Cursor resets to before the first row.
pub export fn zp_row_reader_read_row_group(
    handle_ptr: ?*anyopaque,
    rg_index: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_read.readRowGroup(handle, rg_index);
}

/// Load a row group with column projection.
/// Only the specified top-level columns are read. If col_indices is null, all columns are read.
pub export fn zp_row_reader_read_row_group_projected(
    handle_ptr: ?*anyopaque,
    rg_index: c_int,
    col_indices: ?[*]const c_int,
    num_cols: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_read.readRowGroupProjected(handle, rg_index, col_indices, num_cols);
}

/// Advance to the next row. Returns ZP_OK if a row is available,
/// ZP_ROW_END when all rows have been consumed.
pub export fn zp_row_reader_next(handle_ptr: ?*anyopaque) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_read.next(handle);
}

/// Advance to the next row, automatically loading subsequent row groups.
/// On the first call (or after opening), begins from row group 0.
/// Returns ZP_OK if a row is available, ZP_ROW_END when all row groups are exhausted.
pub export fn zp_row_reader_next_all(handle_ptr: ?*anyopaque) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_read.nextAll(handle);
}

// ============================================================================
// Current row value access
// ============================================================================

/// Get the value type at a column in the current row.
/// Returns logical type (ZP_TYPE_STRING, ZP_TYPE_DATE, etc.) when available,
/// otherwise the physical type. Returns ZP_TYPE_NULL for null values.
pub export fn zp_row_reader_get_type(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_TYPE_NULL;
    return row_read.currentType(handle, col_index);
}

/// Returns 1 if the value is null, 0 otherwise.
pub export fn zp_row_reader_is_null(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) c_int {
    return value_ops.isNull(currentValue(handle_ptr, col_index));
}

pub export fn zp_row_reader_get_int32(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) i32 {
    return value_ops.int32(currentValue(handle_ptr, col_index));
}

pub export fn zp_row_reader_get_int64(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) i64 {
    return value_ops.int64(currentValue(handle_ptr, col_index));
}

pub export fn zp_row_reader_get_float(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) f32 {
    return value_ops.float(currentValue(handle_ptr, col_index));
}

pub export fn zp_row_reader_get_double(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) f64 {
    return value_ops.double(currentValue(handle_ptr, col_index));
}

/// Returns 1 if true, 0 if false or if the value is not boolean.
pub export fn zp_row_reader_get_bool(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) c_int {
    return value_ops.boolean(currentValue(handle_ptr, col_index));
}

/// Get byte/string data from the current row.
/// On success, *data_out and *len_out are set. The data pointer is valid
/// until the next read_row_group or close call.
/// Returns ZP_OK on success. On type mismatch, outputs are set to empty.
pub export fn zp_row_reader_get_bytes(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    data_out: ?*[*]const u8,
    len_out: ?*usize,
) callconv(.c) c_int {
    return value_ops.bytes(currentValue(handle_ptr, col_index), data_out, len_out, err.ZP_ERROR_INVALID_STATE);
}

// ============================================================================
// Schema-level column type accessors
// ============================================================================

/// Get the schema-level type for a column (available before iterating rows).
pub export fn zp_row_reader_get_column_type(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_TYPE_NULL;
    return row_read.columnType(handle, col_index);
}

/// Get decimal precision for a DECIMAL column. Returns 0 for non-decimal.
pub export fn zp_row_reader_get_decimal_precision(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return 0;
    return row_read.decimalPrecision(handle, col_index);
}

/// Get decimal scale for a DECIMAL column. Returns 0 for non-decimal.
pub export fn zp_row_reader_get_decimal_scale(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return 0;
    return row_read.decimalScale(handle, col_index);
}

/// Get the number of key-value metadata entries.
pub export fn zp_row_reader_get_kv_metadata_count(
    handle_ptr: ?*anyopaque,
    count_out: ?*c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.kvCount(&handle.err_ctx, &handle.reader.metadata, count_out);
}

/// Get a key-value metadata key by index.
pub export fn zp_row_reader_get_kv_metadata_key(
    handle_ptr: ?*anyopaque,
    index: c_int,
    key_out: ?*[*]const u8,
    len_out: ?*usize,
) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.kvKey(&handle.err_ctx, &handle.reader.metadata, index, key_out, len_out);
}

/// Get a key-value metadata value by index.
pub export fn zp_row_reader_get_kv_metadata_value(
    handle_ptr: ?*anyopaque,
    index: c_int,
    val_out: ?*[*]const u8,
    len_out: ?*usize,
) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.kvValue(&handle.err_ctx, &handle.reader.metadata, index, val_out, len_out);
}

/// Set checksum validation options for the row reader.
pub export fn zp_row_reader_set_checksum_validation(
    handle_ptr: ?*anyopaque,
    validate: c_int,
    strict: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_read.setChecksumValidation(handle, validate, strict);
}

/// Set the read limits of the row reader; 0 sets a limit to its default.
pub export fn zp_row_reader_set_limits(
    handle_ptr: ?*anyopaque,
    max_page_size: i64,
    max_dictionary_size: i64,
    max_decoded_size: i64,
    max_row_values: i64,
) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_read.setLimits(handle, max_page_size, max_dictionary_size, max_decoded_size, max_row_values);
}

// ============================================================================
// Column Statistics
// ============================================================================

pub export fn zp_row_reader_has_statistics(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    rg_index: c_int,
) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return 0;
    return metadata.hasStatistics(&handle.reader.metadata, col_index, rg_index);
}

pub export fn zp_row_reader_get_null_count(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    rg_index: c_int,
    count_out: ?*i64,
) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.nullCount(&handle.err_ctx, &handle.reader.metadata, col_index, rg_index, count_out);
}

pub export fn zp_row_reader_get_distinct_count(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    rg_index: c_int,
    count_out: ?*i64,
) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.distinctCount(&handle.err_ctx, &handle.reader.metadata, col_index, rg_index, count_out);
}

pub export fn zp_row_reader_get_min_value(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    rg_index: c_int,
    data_out: ?*[*]const u8,
    len_out: ?*usize,
) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.boundValue(&handle.err_ctx, &handle.reader.metadata, .min, col_index, rg_index, data_out, len_out);
}

pub export fn zp_row_reader_get_max_value(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    rg_index: c_int,
    data_out: ?*[*]const u8,
    len_out: ?*usize,
) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.boundValue(&handle.err_ctx, &handle.reader.metadata, .max, col_index, rg_index, data_out, len_out);
}

// ============================================================================
// Error and close
// ============================================================================

pub export fn zp_row_reader_error_code(handle_ptr: ?*anyopaque) callconv(.c) c_int {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return handle.err_ctx.code;
}

pub export fn zp_row_reader_error_message(handle_ptr: ?*anyopaque) callconv(.c) [*:0]const u8 {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return "";
    return handle.err_ctx.message();
}

pub export fn zp_row_reader_close(handle_ptr: ?*anyopaque) callconv(.c) void {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return;
    handle.close();
}

// ============================================================================
// Value handle API (nested type traversal)
// ============================================================================

/// Get an opaque value handle from the current row at the given column.
/// The returned handle is valid until the next read_row_group or close call.
pub export fn zp_row_reader_get_value(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
) callconv(.c) ?*const anyopaque {
    return @ptrCast(currentValue(handle_ptr, col_index));
}

pub export fn zp_value_get_type(value_ptr: ?*const anyopaque) callconv(.c) c_int {
    return value_ops.getType(castValue(value_ptr));
}

pub export fn zp_value_is_null(value_ptr: ?*const anyopaque) callconv(.c) c_int {
    return value_ops.isNull(castValue(value_ptr));
}

pub export fn zp_value_get_int32(value_ptr: ?*const anyopaque) callconv(.c) i32 {
    return value_ops.int32(castValue(value_ptr));
}

pub export fn zp_value_get_int64(value_ptr: ?*const anyopaque) callconv(.c) i64 {
    return value_ops.int64(castValue(value_ptr));
}

pub export fn zp_value_get_float(value_ptr: ?*const anyopaque) callconv(.c) f32 {
    return value_ops.float(castValue(value_ptr));
}

pub export fn zp_value_get_double(value_ptr: ?*const anyopaque) callconv(.c) f64 {
    return value_ops.double(castValue(value_ptr));
}

pub export fn zp_value_get_bool(value_ptr: ?*const anyopaque) callconv(.c) c_int {
    return value_ops.boolean(castValue(value_ptr));
}

pub export fn zp_value_get_bytes(
    value_ptr: ?*const anyopaque,
    data_out: ?*[*]const u8,
    len_out: ?*usize,
) callconv(.c) c_int {
    return value_ops.bytes(castValue(value_ptr), data_out, len_out, err.ZP_ERROR_INVALID_ARGUMENT);
}

pub export fn zp_value_get_list_len(value_ptr: ?*const anyopaque) callconv(.c) c_int {
    return value_ops.listLen(castValue(value_ptr));
}

pub export fn zp_value_get_list_element(
    value_ptr: ?*const anyopaque,
    index: c_int,
) callconv(.c) ?*const anyopaque {
    return value_ops.listElement(castValue(value_ptr), index);
}

pub export fn zp_value_get_map_len(value_ptr: ?*const anyopaque) callconv(.c) c_int {
    return value_ops.mapLen(castValue(value_ptr));
}

pub export fn zp_value_get_map_key(
    value_ptr: ?*const anyopaque,
    entry_index: c_int,
) callconv(.c) ?*const anyopaque {
    return value_ops.mapKey(castValue(value_ptr), entry_index);
}

pub export fn zp_value_get_map_value(
    value_ptr: ?*const anyopaque,
    entry_index: c_int,
) callconv(.c) ?*const anyopaque {
    return value_ops.mapValue(castValue(value_ptr), entry_index);
}

pub export fn zp_value_get_struct_field_count(value_ptr: ?*const anyopaque) callconv(.c) c_int {
    return value_ops.structFieldCount(castValue(value_ptr));
}

pub export fn zp_value_get_struct_field_name(
    value_ptr: ?*const anyopaque,
    field_index: c_int,
    name_out: ?*[*]const u8,
    len_out: ?*usize,
) callconv(.c) c_int {
    return value_ops.structFieldName(castValue(value_ptr), field_index, name_out, len_out);
}

pub export fn zp_value_get_struct_field_value(
    value_ptr: ?*const anyopaque,
    field_index: c_int,
) callconv(.c) ?*const anyopaque {
    return value_ops.structFieldValue(castValue(value_ptr), field_index);
}

// ============================================================================
// Internal helpers
// ============================================================================

fn currentValue(handle_ptr: ?*anyopaque, col_index: c_int) ?*const Value {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return null;
    return handle.currentValue(col_index);
}
