//! C ABI reader entry points.
//!
//! All functions return `c_int` status codes (ZP_OK on success).
//! Error details are available via `zp_reader_error_message` / `zp_reader_error_code`.

const builtin = @import("builtin");
const err = @import("error.zig");
const handles = @import("handles.zig");
const metadata = @import("../shared/metadata.zig");
const arrow_read = @import("../shared/arrow_read.zig");
const stream_options = @import("../stream_options.zig");
const castHandle = @import("../shared/handles.zig").castHandle;
const arrow = @import("../../core/arrow.zig");

const ArrowSchema = arrow.ArrowSchema;
const ArrowArray = arrow.ArrowArray;
const ArrowArrayStream = arrow.ArrowArrayStream;
const ReaderHandle = handles.ReaderHandle;

const ZP_OK = err.ZP_OK;
const is_wasm = builtin.cpu.arch == .wasm32 or builtin.cpu.arch == .wasm64;

/// Open a Parquet reader from an in-memory buffer.
///
/// The buffer must remain valid for the lifetime of the reader handle.
/// On success, `*handle_out` is set to a valid opaque handle.
/// On failure, `*handle_out` is null and the return code indicates the error.
pub export fn zp_reader_open_memory(
    data: ?[*]const u8,
    len: usize,
    handle_out: ?*?*anyopaque,
) callconv(.c) c_int {
    const out = handle_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = null;
    const ptr = data orelse return err.ZP_ERROR_INVALID_ARGUMENT;

    const handle = handles.openMemoryReader(ptr, len) catch |e| return err.mapError(e);
    out.* = @ptrCast(handle);
    return ZP_OK;
}

/// Open a Parquet reader using caller-provided random-access callbacks.
///
/// The callback context and function pointers must remain valid for the
/// lifetime of the reader handle. The library invokes callbacks synchronously; a stream
/// with `threads` of 2 or more invokes `read_at` from several threads at once.
pub export fn zp_reader_open_callbacks(
    ctx: ?*anyopaque,
    read_at_fn: ?*const fn (?*anyopaque, u64, [*]u8, usize, *usize) callconv(.c) c_int,
    size_fn: ?*const fn (?*anyopaque) callconv(.c) u64,
    handle_out: ?*?*anyopaque,
) callconv(.c) c_int {
    const out = handle_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = null;
    const read_fn = read_at_fn orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const sz_fn = size_fn orelse return err.ZP_ERROR_INVALID_ARGUMENT;

    const handle = handles.openCallbackReader(ctx, read_fn, sz_fn) catch |e| return err.mapError(e);
    out.* = @ptrCast(handle);
    return ZP_OK;
}

/// Open a Parquet reader from a file path (non-WASM only).
pub export fn zp_reader_open_file(
    path: ?[*:0]const u8,
    handle_out: ?*?*anyopaque,
) callconv(.c) c_int {
    if (is_wasm) return err.ZP_ERROR_UNSUPPORTED;
    const out = handle_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = null;
    const p = path orelse return err.ZP_ERROR_INVALID_ARGUMENT;

    const handle = handles.openFileReader(p) catch |e| return err.mapError(e);
    out.* = @ptrCast(handle);
    return ZP_OK;
}

/// Get the number of row groups in the file.
pub export fn zp_reader_get_num_row_groups(
    handle_ptr: ?*anyopaque,
    count_out: ?*c_int,
) callconv(.c) c_int {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.numRowGroups(&handle.err_ctx, &handle.metadata, count_out);
}

/// Get the total number of rows across all row groups.
pub export fn zp_reader_get_num_rows(
    handle_ptr: ?*anyopaque,
    count_out: ?*i64,
) callconv(.c) c_int {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.numRows(&handle.err_ctx, &handle.metadata, count_out);
}

/// Get the number of rows in a specific row group.
pub export fn zp_reader_get_row_group_num_rows(
    handle_ptr: ?*anyopaque,
    rg_index: c_int,
    count_out: ?*i64,
) callconv(.c) c_int {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.rowGroupNumRows(&handle.err_ctx, &handle.metadata, rg_index, count_out);
}

/// Get the number of leaf (physical) columns.
pub export fn zp_reader_get_column_count(
    handle_ptr: ?*anyopaque,
    count_out: ?*c_int,
) callconv(.c) c_int {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.leafColumnCount(&handle.err_ctx, &handle.metadata, count_out);
}

/// Export the file schema as an ArrowSchema.
///
/// The caller owns the returned schema and must call its `release` callback
/// when done. The schema is valid independently of the reader handle.
pub export fn zp_reader_get_schema(
    handle_ptr: ?*anyopaque,
    schema_out: ?*ArrowSchema,
) callconv(.c) c_int {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_read.schema(handle, schema_out);
}

/// Enable or disable page checksum validation for later row group reads and streams.
pub export fn zp_reader_set_checksum_validation(
    handle_ptr: ?*anyopaque,
    validate: c_int,
    strict: c_int,
) callconv(.c) c_int {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_read.setChecksumValidation(handle, validate, strict);
}

/// Read a row group as Arrow arrays.
///
/// Decodes the specified columns from row group `rg_index` into Arrow arrays.
/// If `col_indices` is null, all columns are read. `num_cols` is ignored when
/// `col_indices` is null.
///
/// On success, `arrays_out` receives a struct-of-arrays ArrowArray (children
/// are the individual column arrays), and `schema_out` receives the
/// corresponding schema. Both must be released by the caller.
pub export fn zp_reader_read_row_group(
    handle_ptr: ?*anyopaque,
    rg_index: c_int,
    col_indices: ?[*]const c_int,
    num_cols: c_int,
    arrays_out: ?*ArrowArray,
    schema_out: ?*ArrowSchema,
) callconv(.c) c_int {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_read.readRowGroup(handle, rg_index, col_indices, num_cols, arrays_out, schema_out);
}

/// Get the most recent error code for this handle.
pub export fn zp_reader_error_code(handle_ptr: ?*anyopaque) callconv(.c) c_int {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return handle.err_ctx.code;
}

/// Get the most recent error message for this handle.
/// The returned string is valid until the next API call on this handle.
pub export fn zp_reader_error_message(handle_ptr: ?*anyopaque) callconv(.c) [*:0]const u8 {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return "";
    return handle.err_ctx.message();
}

/// Get an Arrow C Stream Interface over all columns, one batch per row group.
pub export fn zp_reader_get_stream(
    handle_ptr: ?*anyopaque,
    stream_out: ?*ArrowArrayStream,
) callconv(.c) c_int {
    return zp_reader_get_stream_with_options(handle_ptr, null, stream_out);
}

/// Get an Arrow C Stream Interface configured by `options` (`zp_stream_options`; null for
/// the defaults of `zp_reader_get_stream`): the top-level columns and row groups to read,
/// in the given order, rows per batch (0: one batch per row group; otherwise batches take
/// rows from as many row groups as needed and only the last can have fewer), flags, and the
/// threads and read-ahead of the decoding. The stream copies what it needs from `options`.
pub export fn zp_reader_get_stream_with_options(
    handle_ptr: ?*anyopaque,
    options: ?*const stream_options.StreamOptions,
    stream_out: ?*ArrowArrayStream,
) callconv(.c) c_int {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_read.getStream(handle, options, stream_out);
}

/// Check if statistics exist for a column in a row group.
/// Returns 1 if statistics exist, 0 if not, or a negative error code.
pub export fn zp_reader_has_statistics(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    rg_index: c_int,
) callconv(.c) c_int {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return 0;
    return metadata.hasStatistics(&handle.metadata, col_index, rg_index);
}

/// Get the null count from column statistics.
pub export fn zp_reader_get_null_count(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    rg_index: c_int,
    count_out: ?*i64,
) callconv(.c) c_int {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.nullCount(&handle.err_ctx, &handle.metadata, col_index, rg_index, count_out);
}

/// Get the distinct count from column statistics.
pub export fn zp_reader_get_distinct_count(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    rg_index: c_int,
    count_out: ?*i64,
) callconv(.c) c_int {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.distinctCount(&handle.err_ctx, &handle.metadata, col_index, rg_index, count_out);
}

/// Get the minimum value from column statistics (raw bytes).
pub export fn zp_reader_get_min_value(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    rg_index: c_int,
    data_out: ?*[*]const u8,
    len_out: ?*usize,
) callconv(.c) c_int {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.boundValue(&handle.err_ctx, &handle.metadata, .min, col_index, rg_index, data_out, len_out);
}

/// Get the maximum value from column statistics (raw bytes).
pub export fn zp_reader_get_max_value(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    rg_index: c_int,
    data_out: ?*[*]const u8,
    len_out: ?*usize,
) callconv(.c) c_int {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.boundValue(&handle.err_ctx, &handle.metadata, .max, col_index, rg_index, data_out, len_out);
}

/// Get the number of key-value metadata entries.
pub export fn zp_reader_get_kv_metadata_count(
    handle_ptr: ?*anyopaque,
    count_out: ?*c_int,
) callconv(.c) c_int {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.kvCount(&handle.err_ctx, &handle.metadata, count_out);
}

/// Get a key-value metadata key by index.
pub export fn zp_reader_get_kv_metadata_key(
    handle_ptr: ?*anyopaque,
    index: c_int,
    key_out: ?*[*]const u8,
    len_out: ?*usize,
) callconv(.c) c_int {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.kvKey(&handle.err_ctx, &handle.metadata, index, key_out, len_out);
}

/// Get a key-value metadata value by index.
pub export fn zp_reader_get_kv_metadata_value(
    handle_ptr: ?*anyopaque,
    index: c_int,
    val_out: ?*[*]const u8,
    len_out: ?*usize,
) callconv(.c) c_int {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.kvValue(&handle.err_ctx, &handle.metadata, index, val_out, len_out);
}

/// Close the reader handle and release all associated resources.
pub export fn zp_reader_close(handle_ptr: ?*anyopaque) callconv(.c) void {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return;
    handle.requestClose();
}

/// Flag of `zp_stream_options.flags`.
pub const ZP_STREAM_LARGE_OFFSETS = stream_options.ZP_STREAM_LARGE_OFFSETS;
