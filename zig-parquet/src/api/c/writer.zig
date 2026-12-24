//! C ABI writer entry points.
//!
//! All functions return `c_int` status codes (ZP_OK on success).
//! Error details are available via `zp_writer_error_message` / `zp_writer_error_code`.

const builtin = @import("builtin");
const err = @import("error.zig");
const handles = @import("handles.zig");
const arrow_write = @import("../shared/arrow_write.zig");
const castHandle = @import("../shared/handles.zig").castHandle;
const arrow = @import("../../core/arrow.zig");

const is_wasm = builtin.cpu.arch == .wasm32 or builtin.cpu.arch == .wasm64;

const ArrowSchema = arrow.ArrowSchema;
const ArrowArray = arrow.ArrowArray;
const WriterHandle = handles.WriterHandle;

const ZP_OK = err.ZP_OK;

/// Open a Parquet writer that writes to an in-memory buffer.
///
/// After writing, use `zp_writer_get_buffer` to retrieve the buffer contents.
pub export fn zp_writer_open_memory(
    handle_out: ?*?*anyopaque,
) callconv(.c) c_int {
    const out = handle_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = null;

    const handle = WriterHandle.openMemory() catch |e| return err.mapError(e);
    out.* = @ptrCast(handle);
    return ZP_OK;
}

/// Open a Parquet writer using caller-provided write callbacks.
///
/// The callback context and function pointers must remain valid for the
/// lifetime of the writer handle.
pub export fn zp_writer_open_callbacks(
    ctx: ?*anyopaque,
    write_fn: ?*const fn (?*anyopaque, [*]const u8, usize) callconv(.c) c_int,
    close_fn: ?*const fn (?*anyopaque) callconv(.c) c_int,
    handle_out: ?*?*anyopaque,
) callconv(.c) c_int {
    const out = handle_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = null;
    const w_fn = write_fn orelse return err.ZP_ERROR_INVALID_ARGUMENT;

    const handle = handles.openCallbackWriter(ctx, w_fn, close_fn) catch |e| return err.mapError(e);
    out.* = @ptrCast(handle);
    return ZP_OK;
}

/// Open a Parquet writer to a file path (non-WASM only).
pub export fn zp_writer_open_file(
    path: ?[*:0]const u8,
    handle_out: ?*?*anyopaque,
) callconv(.c) c_int {
    if (is_wasm) return err.ZP_ERROR_UNSUPPORTED;
    const out = handle_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = null;
    const p = path orelse return err.ZP_ERROR_INVALID_ARGUMENT;

    const handle = handles.openFileWriter(p) catch |e| return err.mapError(e);
    out.* = @ptrCast(handle);
    return ZP_OK;
}

/// Set the output schema from an ArrowSchema.
///
/// Must be called exactly once, before any `zp_writer_write_row_group` calls.
/// The ArrowSchema is consumed (read) but not retained -- the caller may
/// release it after this call returns.
pub export fn zp_writer_set_schema(
    handle_ptr: ?*anyopaque,
    schema: ?*const ArrowSchema,
) callconv(.c) c_int {
    const handle = castHandle(WriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_write.setSchema(handle, schema);
}

/// Set the compression codec for a specific column.
///
/// Must be called after `zp_writer_set_schema` and before writing any data.
/// `codec` values match Parquet's CompressionCodec enum:
///   0=UNCOMPRESSED, 1=SNAPPY, 2=GZIP, 4=BROTLI, 6=ZSTD, 7=LZ4_RAW
pub export fn zp_writer_set_column_codec(
    handle_ptr: ?*anyopaque,
    col_index: c_int,
    codec: c_int,
) callconv(.c) c_int {
    const handle = castHandle(WriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_write.setColumnCodec(handle, col_index, codec);
}

/// Accepted for compatibility and without effect: each `zp_writer_write_row_group`
/// writes one row group, and a writer takes one.
pub export fn zp_writer_set_row_group_size(
    handle_ptr: ?*anyopaque,
    size_bytes: i64,
) callconv(.c) c_int {
    const handle = castHandle(WriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_write.setRowGroupSize(handle, size_bytes);
}

/// Write a row group from Arrow arrays.
///
/// The `batch` ArrowArray must be a struct array whose children are the
/// column arrays, one for each column. `schema` describes the batch
/// structure and must match the schema set via `zp_writer_set_schema`.
/// See `arrow_batch.writeRowGroupFromBatch`.
///
/// This is all-or-nothing: after a data error the file holds nothing of
/// the batch, and the call can be repeated. Transport errors may leave the
/// output stream corrupted.
pub export fn zp_writer_write_row_group(
    handle_ptr: ?*anyopaque,
    batch: ?*const ArrowArray,
    schema: ?*const ArrowSchema,
) callconv(.c) c_int {
    const handle = castHandle(WriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_write.writeRowGroup(handle, batch, schema);
}

/// Retrieve the in-memory buffer contents after writing (memory backend only).
///
/// The returned pointer is valid until the writer handle is closed.
/// Returns ZP_ERROR_INVALID_STATE for callback-backed writers.
pub export fn zp_writer_get_buffer(
    handle_ptr: ?*anyopaque,
    data_out: ?*[*]const u8,
    len_out: ?*usize,
) callconv(.c) c_int {
    const handle = castHandle(WriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_write.getBuffer(handle, data_out, len_out, "get_buffer only available for memory writers");
}

/// Get the most recent error code for this handle.
pub export fn zp_writer_error_code(handle_ptr: ?*anyopaque) callconv(.c) c_int {
    const handle = castHandle(WriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return handle.err_ctx.code;
}

/// Get the most recent error message for this handle.
pub export fn zp_writer_error_message(handle_ptr: ?*anyopaque) callconv(.c) [*:0]const u8 {
    const handle = castHandle(WriterHandle, handle_ptr) orelse return "";
    return handle.err_ctx.message();
}

/// Finalize the Parquet footer and close the internal writer.
///
/// After this call, `zp_writer_get_buffer` returns the complete Parquet file
/// for memory-backed writers. The handle must still be freed with
/// `zp_writer_free`.
pub export fn zp_writer_close(handle_ptr: ?*anyopaque) callconv(.c) c_int {
    const handle = castHandle(WriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_write.close(handle);
}

/// Free all resources associated with the writer handle.
///
/// Must be called after `zp_writer_close`. For memory-backed writers,
/// retrieve the buffer with `zp_writer_get_buffer` before calling this.
pub export fn zp_writer_free(handle_ptr: ?*anyopaque) callconv(.c) void {
    const handle = castHandle(WriterHandle, handle_ptr) orelse return;
    handle.deinit();
}
