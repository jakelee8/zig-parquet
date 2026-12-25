//! WASM/WASI API entry points.
//!
//! Export functions mirroring the C ABI but without callconv(.c),
//! suitable for wasm32-wasi targets where the C calling convention
//! is not supported on export functions.
//!
//! All functions return i32 status codes (ZP_OK on success).
//! Error details are available via zp_reader_error_message / zp_reader_error_code.

const handles = @import("handles.zig");

// WASI libc startup references `main`; satisfy it with a no-op for reactor
// (library) modules that set entry = .disabled but link libc for compression.
export fn main() i32 {
    return 0;
}
const err = @import("../../api/c/error.zig");
const introspect = @import("../../api/c/introspect.zig");
const metadata = @import("../shared/metadata.zig");
const arrow_read = @import("../shared/arrow_read.zig");
const arrow_write = @import("../shared/arrow_write.zig");
const row_read = @import("../shared/row_read.zig");
const row_write = @import("../shared/row_write.zig");
const value_ops = @import("../shared/value.zig");
const stream_options = @import("../stream_options.zig");
const castHandle = @import("../shared/handles.zig").castHandle;
const arrow = @import("../../core/arrow.zig");
const seekable_reader_mod = @import("../../core/seekable_reader.zig");
const write_target_mod = @import("../../core/write_target.zig");
const Value = @import("../../core/value.zig").Value;

const castValue = value_ops.castValue;
const ArrowSchema = arrow.ArrowSchema;
const ArrowArray = arrow.ArrowArray;
const ArrowArrayStream = arrow.ArrowArrayStream;
const ReaderHandle = handles.ReaderHandle;
const WriterHandle = handles.WriterHandle;
const RowReaderHandle = handles.RowReaderHandle;
const RowWriterHandle = handles.RowWriterHandle;
const SeekableReader = seekable_reader_mod.SeekableReader;
const WriteError = write_target_mod.WriteError;

const ZP_OK = err.ZP_OK;

// ============================================================================
// Reader exports
// ============================================================================

export fn zp_reader_open_memory(
    data: ?[*]const u8,
    len: usize,
    handle_out: ?*?*anyopaque,
) i32 {
    const out = handle_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = null;
    const ptr = data orelse return err.ZP_ERROR_INVALID_ARGUMENT;

    const handle = handles.openMemoryReader(ptr, len) catch |e| return err.mapError(e);
    out.* = @ptrCast(handle);
    return ZP_OK;
}

/// WASI callback adapter for reader.
const WasiReaderAdapter = struct {
    user_ctx: ?*anyopaque,
    read_at_fn: *const fn (?*anyopaque, u64, [*]u8, usize, *usize) i32,
    size_fn: *const fn (?*anyopaque) u64,

    pub fn readAt(ptr: *anyopaque, offset: u64, buf: []u8) SeekableReader.Error!usize {
        const self: *WasiReaderAdapter = @ptrCast(@alignCast(ptr));
        var bytes_read: usize = 0;
        const rc = self.read_at_fn(self.user_ctx, offset, buf.ptr, buf.len, &bytes_read);
        if (rc != 0 or bytes_read > buf.len) return error.InputOutput;
        return bytes_read;
    }

    pub fn size(ptr: *anyopaque) u64 {
        const self: *WasiReaderAdapter = @ptrCast(@alignCast(ptr));
        return self.size_fn(self.user_ctx);
    }
};

export fn zp_reader_open_callbacks(
    ctx: ?*anyopaque,
    read_at_fn: ?*const fn (?*anyopaque, u64, [*]u8, usize, *usize) i32,
    size_fn: ?*const fn (?*anyopaque) u64,
    handle_out: ?*?*anyopaque,
) i32 {
    const out = handle_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = null;
    const r_fn = read_at_fn orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const s_fn = size_fn orelse return err.ZP_ERROR_INVALID_ARGUMENT;

    const handle = handles.openCallbackReader(WasiReaderAdapter{ .user_ctx = ctx, .read_at_fn = r_fn, .size_fn = s_fn }) catch |e| return err.mapError(e);
    out.* = @ptrCast(handle);
    return ZP_OK;
}

export fn zp_reader_get_num_row_groups(
    handle_ptr: ?*anyopaque,
    count_out: ?*i32,
) i32 {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.numRowGroups(&handle.err_ctx, &handle.metadata, count_out);
}

export fn zp_reader_get_num_rows(
    handle_ptr: ?*anyopaque,
    count_out: ?*i64,
) i32 {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.numRows(&handle.err_ctx, &handle.metadata, count_out);
}

export fn zp_reader_get_row_group_num_rows(
    handle_ptr: ?*anyopaque,
    rg_index: i32,
    count_out: ?*i64,
) i32 {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.rowGroupNumRows(&handle.err_ctx, &handle.metadata, rg_index, count_out);
}

export fn zp_reader_get_column_count(
    handle_ptr: ?*anyopaque,
    count_out: ?*i32,
) i32 {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.leafColumnCount(&handle.err_ctx, &handle.metadata, count_out);
}

export fn zp_reader_get_schema(
    handle_ptr: ?*anyopaque,
    schema_out: ?*ArrowSchema,
) i32 {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_read.schema(handle, schema_out);
}

export fn zp_reader_read_row_group(
    handle_ptr: ?*anyopaque,
    rg_index: i32,
    col_indices: ?[*]const i32,
    num_cols: i32,
    arrays_out: ?*ArrowArray,
    schema_out: ?*ArrowSchema,
) i32 {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_read.readRowGroup(handle, rg_index, col_indices, num_cols, arrays_out, schema_out, "num_cols must be positive when col_indices is provided");
}

export fn zp_reader_error_code(handle_ptr: ?*anyopaque) i32 {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return handle.err_ctx.code;
}

export fn zp_reader_error_message(handle_ptr: ?*anyopaque) [*:0]const u8 {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return "";
    return handle.err_ctx.message();
}

export fn zp_reader_has_statistics(
    handle_ptr: ?*anyopaque,
    col_index: i32,
    rg_index: i32,
) i32 {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return 0;
    return metadata.hasStatistics(&handle.metadata, col_index, rg_index);
}

export fn zp_reader_get_null_count(
    handle_ptr: ?*anyopaque,
    col_index: i32,
    rg_index: i32,
    count_out: ?*i64,
) i32 {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.nullCount(&handle.err_ctx, &handle.metadata, col_index, rg_index, count_out);
}

export fn zp_reader_get_distinct_count(
    handle_ptr: ?*anyopaque,
    col_index: i32,
    rg_index: i32,
    count_out: ?*i64,
) i32 {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.distinctCount(&handle.err_ctx, &handle.metadata, col_index, rg_index, count_out);
}

export fn zp_reader_get_min_value(
    handle_ptr: ?*anyopaque,
    col_index: i32,
    rg_index: i32,
    data_out: ?*[*]const u8,
    len_out: ?*usize,
) i32 {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.boundValue(&handle.err_ctx, &handle.metadata, .min, col_index, rg_index, data_out, len_out);
}

export fn zp_reader_get_max_value(
    handle_ptr: ?*anyopaque,
    col_index: i32,
    rg_index: i32,
    data_out: ?*[*]const u8,
    len_out: ?*usize,
) i32 {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.boundValue(&handle.err_ctx, &handle.metadata, .max, col_index, rg_index, data_out, len_out);
}

export fn zp_reader_get_kv_metadata_count(handle_ptr: ?*anyopaque, count_out: ?*i32) i32 {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.kvCount(&handle.err_ctx, &handle.metadata, count_out);
}

export fn zp_reader_get_kv_metadata_key(handle_ptr: ?*anyopaque, index: i32, key_out: ?*[*]const u8, len_out: ?*usize) i32 {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.kvKey(&handle.err_ctx, &handle.metadata, index, key_out, len_out);
}

export fn zp_reader_get_kv_metadata_value(handle_ptr: ?*anyopaque, index: i32, val_out: ?*[*]const u8, len_out: ?*usize) i32 {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.kvValue(&handle.err_ctx, &handle.metadata, index, val_out, len_out);
}

/// Get an Arrow C Stream Interface over all columns, one batch per row group.
export fn zp_reader_get_stream(
    handle_ptr: ?*anyopaque,
    stream_out: ?*ArrowArrayStream,
) i32 {
    return zp_reader_get_stream_with_options(handle_ptr, null, stream_out);
}

/// Get an Arrow C Stream Interface configured by `options` (`zp_stream_options`; null for
/// the defaults of `zp_reader_get_stream`): the top-level columns and row groups to read,
/// in the given order, rows per batch (0: one batch per row group; otherwise batches take
/// rows from as many row groups as needed and only the last can have fewer), and flags. The
/// stream copies what it needs from `options`.
export fn zp_reader_get_stream_with_options(
    handle_ptr: ?*anyopaque,
    options: ?*const stream_options.StreamOptions,
    stream_out: ?*ArrowArrayStream,
) i32 {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_read.getStream(handle, options, stream_out);
}

export fn zp_reader_close(handle_ptr: ?*anyopaque) void {
    const handle = castHandle(ReaderHandle, handle_ptr) orelse return;
    handle.requestClose();
}

// ============================================================================
// Writer exports
// ============================================================================

export fn zp_writer_open_memory(
    handle_out: ?*?*anyopaque,
) i32 {
    const out = handle_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = null;

    const handle = WriterHandle.openMemory() catch |e| return err.mapError(e);
    out.* = @ptrCast(handle);
    return ZP_OK;
}

/// WASI callback adapter for writer.
const WasiWriterAdapter = struct {
    user_ctx: ?*anyopaque,
    write_fn: *const fn (?*anyopaque, [*]const u8, usize) i32,
    close_fn: ?*const fn (?*anyopaque) i32,

    pub fn write(ptr: *anyopaque, data: []const u8) WriteError!void {
        const self: *WasiWriterAdapter = @ptrCast(@alignCast(ptr));
        const rc = self.write_fn(self.user_ctx, data.ptr, data.len);
        if (rc != 0) return error.WriteError;
    }

    pub fn close(ptr: *anyopaque) WriteError!void {
        const self: *WasiWriterAdapter = @ptrCast(@alignCast(ptr));
        if (self.close_fn) |cf| {
            const rc = cf(self.user_ctx);
            if (rc != 0) return error.WriteError;
        }
    }
};

export fn zp_writer_open_callbacks(
    ctx: ?*anyopaque,
    write_fn: ?*const fn (?*anyopaque, [*]const u8, usize) i32,
    close_fn: ?*const fn (?*anyopaque) i32,
    handle_out: ?*?*anyopaque,
) i32 {
    const out = handle_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = null;
    const w_fn = write_fn orelse return err.ZP_ERROR_INVALID_ARGUMENT;

    const handle = handles.openCallbackWriter(WasiWriterAdapter{ .user_ctx = ctx, .write_fn = w_fn, .close_fn = close_fn }) catch |e| return err.mapError(e);
    out.* = @ptrCast(handle);
    return ZP_OK;
}

export fn zp_writer_set_schema(
    handle_ptr: ?*anyopaque,
    schema: ?*const ArrowSchema,
) i32 {
    const handle = castHandle(WriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_write.setSchema(handle, schema);
}

export fn zp_writer_set_column_codec(
    handle_ptr: ?*anyopaque,
    col_index: i32,
    codec: i32,
) i32 {
    const handle = castHandle(WriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_write.setColumnCodec(handle, col_index, codec);
}

export fn zp_writer_set_row_group_size(
    handle_ptr: ?*anyopaque,
    size_bytes: i64,
) i32 {
    const handle = castHandle(WriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_write.setRowGroupSize(handle, size_bytes);
}

export fn zp_writer_write_row_group(
    handle_ptr: ?*anyopaque,
    batch: ?*const ArrowArray,
    schema: ?*const ArrowSchema,
) i32 {
    const handle = castHandle(WriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_write.writeRowGroup(handle, batch, schema);
}

export fn zp_writer_get_buffer(
    handle_ptr: ?*anyopaque,
    data_out: ?*[*]const u8,
    len_out: ?*usize,
) i32 {
    const handle = castHandle(WriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_write.getBuffer(handle, data_out, len_out, "get_buffer not available for callback writers");
}

export fn zp_writer_error_code(handle_ptr: ?*anyopaque) i32 {
    const handle = castHandle(WriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return handle.err_ctx.code;
}

export fn zp_writer_error_message(handle_ptr: ?*anyopaque) [*:0]const u8 {
    const handle = castHandle(WriterHandle, handle_ptr) orelse return "";
    return handle.err_ctx.message();
}

export fn zp_writer_close(handle_ptr: ?*anyopaque) i32 {
    const handle = castHandle(WriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_write.close(handle);
}

export fn zp_writer_free(handle_ptr: ?*anyopaque) void {
    const handle = castHandle(WriterHandle, handle_ptr) orelse return;
    handle.deinit();
}

// ============================================================================
// Row Reader exports (cursor-based, non-Arrow)
// ============================================================================

export fn zp_row_reader_open_memory(
    data: ?[*]const u8,
    len: usize,
    handle_out: ?*?*anyopaque,
) i32 {
    const out = handle_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = null;
    const ptr = data orelse return err.ZP_ERROR_INVALID_ARGUMENT;

    const handle = RowReaderHandle.openMemory(ptr, len) catch |e| return err.mapError(e);
    out.* = @ptrCast(handle);
    return ZP_OK;
}

export fn zp_row_reader_open_callbacks(
    ctx: ?*anyopaque,
    read_at_fn: ?*const fn (?*anyopaque, u64, [*]u8, usize, *usize) i32,
    size_fn: ?*const fn (?*anyopaque) u64,
    handle_out: ?*?*anyopaque,
) i32 {
    const out = handle_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = null;
    const r_fn = read_at_fn orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const s_fn = size_fn orelse return err.ZP_ERROR_INVALID_ARGUMENT;

    const handle = handles.openCallbackRowReader(WasiReaderAdapter{ .user_ctx = ctx, .read_at_fn = r_fn, .size_fn = s_fn }) catch |e| return err.mapError(e);
    out.* = @ptrCast(handle);
    return ZP_OK;
}

export fn zp_row_reader_get_num_row_groups(handle_ptr: ?*anyopaque, count_out: ?*i32) i32 {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.numRowGroups(&handle.err_ctx, &handle.reader.metadata, count_out);
}

export fn zp_row_reader_get_num_rows(handle_ptr: ?*anyopaque, count_out: ?*i64) i32 {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.numRows(&handle.err_ctx, &handle.reader.metadata, count_out);
}

export fn zp_row_reader_get_column_count(handle_ptr: ?*anyopaque, count_out: ?*i32) i32 {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_read.columnCount(handle, count_out);
}

export fn zp_row_reader_get_column_name(handle_ptr: ?*anyopaque, col_index: i32) ?[*:0]const u8 {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return null;
    return row_read.columnName(handle, col_index);
}

export fn zp_row_reader_read_row_group(handle_ptr: ?*anyopaque, rg_index: i32) i32 {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_read.readRowGroup(handle, rg_index);
}

export fn zp_row_reader_next(handle_ptr: ?*anyopaque) i32 {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_read.next(handle);
}

export fn zp_row_reader_next_all(handle_ptr: ?*anyopaque) i32 {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_read.nextAll(handle);
}

export fn zp_row_reader_read_row_group_projected(
    handle_ptr: ?*anyopaque,
    rg_index: i32,
    col_indices: ?[*]const i32,
    num_cols: i32,
) i32 {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_read.readRowGroupProjected(handle, rg_index, col_indices, num_cols);
}

export fn zp_row_reader_get_type(handle_ptr: ?*anyopaque, col_index: i32) i32 {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_TYPE_NULL;
    return row_read.currentType(handle, col_index);
}

export fn zp_row_reader_get_column_type(handle_ptr: ?*anyopaque, col_index: i32) i32 {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_TYPE_NULL;
    return row_read.columnType(handle, col_index);
}

export fn zp_row_reader_get_decimal_precision(handle_ptr: ?*anyopaque, col_index: i32) i32 {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return 0;
    return row_read.decimalPrecision(handle, col_index);
}

export fn zp_row_reader_get_decimal_scale(handle_ptr: ?*anyopaque, col_index: i32) i32 {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return 0;
    return row_read.decimalScale(handle, col_index);
}

export fn zp_row_reader_is_null(handle_ptr: ?*anyopaque, col_index: i32) i32 {
    return value_ops.isNull(currentValue(handle_ptr, col_index));
}

export fn zp_row_reader_get_int32(handle_ptr: ?*anyopaque, col_index: i32) i32 {
    return value_ops.int32(currentValue(handle_ptr, col_index));
}

export fn zp_row_reader_get_int64(handle_ptr: ?*anyopaque, col_index: i32) i64 {
    return value_ops.int64(currentValue(handle_ptr, col_index));
}

export fn zp_row_reader_get_float(handle_ptr: ?*anyopaque, col_index: i32) f32 {
    return value_ops.float(currentValue(handle_ptr, col_index));
}

export fn zp_row_reader_get_double(handle_ptr: ?*anyopaque, col_index: i32) f64 {
    return value_ops.double(currentValue(handle_ptr, col_index));
}

export fn zp_row_reader_get_bool(handle_ptr: ?*anyopaque, col_index: i32) i32 {
    return value_ops.boolean(currentValue(handle_ptr, col_index));
}

export fn zp_row_reader_get_bytes(
    handle_ptr: ?*anyopaque,
    col_index: i32,
    data_out: ?*[*]const u8,
    len_out: ?*usize,
) i32 {
    return value_ops.bytes(currentValue(handle_ptr, col_index), data_out, len_out, err.ZP_ERROR_INVALID_STATE);
}

export fn zp_row_reader_get_kv_metadata_count(handle_ptr: ?*anyopaque, count_out: ?*i32) i32 {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.kvCount(&handle.err_ctx, &handle.reader.metadata, count_out);
}

export fn zp_row_reader_get_kv_metadata_key(handle_ptr: ?*anyopaque, index: i32, key_out: ?*[*]const u8, len_out: ?*usize) i32 {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.kvKey(&handle.err_ctx, &handle.reader.metadata, index, key_out, len_out);
}

export fn zp_row_reader_get_kv_metadata_value(handle_ptr: ?*anyopaque, index: i32, val_out: ?*[*]const u8, len_out: ?*usize) i32 {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.kvValue(&handle.err_ctx, &handle.reader.metadata, index, val_out, len_out);
}

export fn zp_row_reader_set_checksum_validation(handle_ptr: ?*anyopaque, validate: i32, strict: i32) i32 {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_read.setChecksumValidation(handle, validate, strict);
}

export fn zp_row_reader_set_limits(handle_ptr: ?*anyopaque, max_page_size: i64, max_dictionary_size: i64, max_decoded_size: i64, max_row_values: i64) i32 {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_read.setLimits(handle, max_page_size, max_dictionary_size, max_decoded_size, max_row_values);
}

export fn zp_row_reader_error_code(handle_ptr: ?*anyopaque) i32 {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return handle.err_ctx.code;
}

export fn zp_row_reader_error_message(handle_ptr: ?*anyopaque) [*:0]const u8 {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return "";
    return handle.err_ctx.message();
}

export fn zp_row_reader_get_value(
    handle_ptr: ?*anyopaque,
    col_index: i32,
) ?*const anyopaque {
    return @ptrCast(currentValue(handle_ptr, col_index));
}

export fn zp_value_get_type(value_ptr: ?*const anyopaque) i32 {
    return value_ops.getType(castValue(value_ptr));
}

export fn zp_value_is_null(value_ptr: ?*const anyopaque) i32 {
    return value_ops.isNull(castValue(value_ptr));
}

export fn zp_value_get_int32(value_ptr: ?*const anyopaque) i32 {
    return value_ops.int32(castValue(value_ptr));
}

export fn zp_value_get_int64(value_ptr: ?*const anyopaque) i64 {
    return value_ops.int64(castValue(value_ptr));
}

export fn zp_value_get_float(value_ptr: ?*const anyopaque) f32 {
    return value_ops.float(castValue(value_ptr));
}

export fn zp_value_get_double(value_ptr: ?*const anyopaque) f64 {
    return value_ops.double(castValue(value_ptr));
}

export fn zp_value_get_bool(value_ptr: ?*const anyopaque) i32 {
    return value_ops.boolean(castValue(value_ptr));
}

export fn zp_value_get_bytes(
    value_ptr: ?*const anyopaque,
    data_out: ?*[*]const u8,
    len_out: ?*usize,
) i32 {
    return value_ops.bytes(castValue(value_ptr), data_out, len_out, err.ZP_ERROR_INVALID_ARGUMENT);
}

export fn zp_value_get_list_len(value_ptr: ?*const anyopaque) i32 {
    return value_ops.listLen(castValue(value_ptr));
}

export fn zp_value_get_list_element(
    value_ptr: ?*const anyopaque,
    index: i32,
) ?*const anyopaque {
    return value_ops.listElement(castValue(value_ptr), index);
}

export fn zp_value_get_map_len(value_ptr: ?*const anyopaque) i32 {
    return value_ops.mapLen(castValue(value_ptr));
}

export fn zp_value_get_map_key(
    value_ptr: ?*const anyopaque,
    entry_index: i32,
) ?*const anyopaque {
    return value_ops.mapKey(castValue(value_ptr), entry_index);
}

export fn zp_value_get_map_value(
    value_ptr: ?*const anyopaque,
    entry_index: i32,
) ?*const anyopaque {
    return value_ops.mapValue(castValue(value_ptr), entry_index);
}

export fn zp_value_get_struct_field_count(value_ptr: ?*const anyopaque) i32 {
    return value_ops.structFieldCount(castValue(value_ptr));
}

export fn zp_value_get_struct_field_name(
    value_ptr: ?*const anyopaque,
    field_index: i32,
    name_out: ?*[*]const u8,
    len_out: ?*usize,
) i32 {
    return value_ops.structFieldName(castValue(value_ptr), field_index, name_out, len_out);
}

export fn zp_value_get_struct_field_value(
    value_ptr: ?*const anyopaque,
    field_index: i32,
) ?*const anyopaque {
    return value_ops.structFieldValue(castValue(value_ptr), field_index);
}

export fn zp_row_reader_close(handle_ptr: ?*anyopaque) void {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return;
    handle.close();
}

fn currentValue(handle_ptr: ?*anyopaque, col_index: i32) ?*const Value {
    const handle = castHandle(RowReaderHandle, handle_ptr) orelse return null;
    return handle.currentValue(col_index);
}

// ============================================================================
// Row Writer exports (cursor-based, non-Arrow, multi-row-group)
// ============================================================================

export fn zp_row_writer_open_memory(handle_out: ?*?*anyopaque) i32 {
    const out = handle_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = null;

    const handle = RowWriterHandle.openMemory() catch |e| return err.mapError(e);
    out.* = @ptrCast(handle);
    return ZP_OK;
}

export fn zp_row_writer_open_callbacks(
    ctx: ?*anyopaque,
    write_fn: ?*const fn (?*anyopaque, [*]const u8, usize) i32,
    close_fn: ?*const fn (?*anyopaque) i32,
    handle_out: ?*?*anyopaque,
) i32 {
    const out = handle_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = null;
    const w_fn = write_fn orelse return err.ZP_ERROR_INVALID_ARGUMENT;

    const handle = handles.openCallbackRowWriter(WasiWriterAdapter{ .user_ctx = ctx, .write_fn = w_fn, .close_fn = close_fn }) catch |e| return err.mapError(e);
    out.* = @ptrCast(handle);
    return ZP_OK;
}

export fn zp_row_writer_add_column(handle_ptr: ?*anyopaque, name: ?[*:0]const u8, col_type: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.addColumn(handle, name, col_type);
}

export fn zp_row_writer_add_column_decimal(handle_ptr: ?*anyopaque, name: ?[*:0]const u8, precision: i32, scale: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.addColumnDecimal(handle, name, precision, scale);
}

export fn zp_row_writer_add_column_geometry(handle_ptr: ?*anyopaque, name: ?[*:0]const u8, crs_ptr: ?[*]const u8, crs_len: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.addColumnGeometry(handle, name, crs_ptr, crs_len);
}

export fn zp_row_writer_add_column_geography(handle_ptr: ?*anyopaque, name: ?[*:0]const u8, crs_ptr: ?[*]const u8, crs_len: i32, algorithm: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.addColumnGeography(handle, name, crs_ptr, crs_len, algorithm);
}

export fn zp_row_writer_set_compression(handle_ptr: ?*anyopaque, codec: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.setCompression(handle, codec);
}

export fn zp_row_writer_set_column_codec(handle_ptr: ?*anyopaque, col_index: i32, codec: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.setColumnCodec(handle, col_index, codec);
}

export fn zp_row_writer_set_row_group_size(handle_ptr: ?*anyopaque, max_rows: i64) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.setRowGroupSize(handle, max_rows);
}

export fn zp_row_writer_set_kv_metadata(handle_ptr: ?*anyopaque, key: ?[*]const u8, key_len: usize, value: ?[*]const u8, value_len: usize) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.setKvMetadata(handle, key, key_len, value, value_len);
}

// ============================================================================
// Schema builder (nested types)
// ============================================================================

export fn zp_schema_primitive(handle_ptr: ?*anyopaque, zp_type: i32) ?*const anyopaque {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return null;
    return row_write.schemaPrimitive(handle, zp_type);
}

export fn zp_schema_decimal(handle_ptr: ?*anyopaque, precision: i32, scale: i32) ?*const anyopaque {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return null;
    return row_write.schemaDecimal(handle, precision, scale);
}

export fn zp_schema_optional(handle_ptr: ?*anyopaque, inner: ?*const anyopaque) ?*const anyopaque {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return null;
    return row_write.schemaOptional(handle, inner);
}

export fn zp_schema_list(handle_ptr: ?*anyopaque, element: ?*const anyopaque) ?*const anyopaque {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return null;
    return row_write.schemaList(handle, element);
}

export fn zp_schema_map(handle_ptr: ?*anyopaque, key_schema: ?*const anyopaque, value_schema: ?*const anyopaque) ?*const anyopaque {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return null;
    return row_write.schemaMap(handle, key_schema, value_schema);
}

export fn zp_schema_struct(
    handle_ptr: ?*anyopaque,
    field_names: ?[*]const ?[*:0]const u8,
    field_schemas: ?[*]const ?*const anyopaque,
    field_count: i32,
) ?*const anyopaque {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return null;
    return row_write.schemaStruct(handle, field_names, field_schemas, field_count);
}

export fn zp_row_writer_add_column_nested(handle_ptr: ?*anyopaque, name: ?[*:0]const u8, schema: ?*const anyopaque) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.addColumnNested(handle, name, schema);
}

// ============================================================================
// Nested value builders
// ============================================================================

export fn zp_row_writer_begin_list(handle_ptr: ?*anyopaque, col_index: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "beginList", col_index, .{});
}

export fn zp_row_writer_end_list(handle_ptr: ?*anyopaque, col_index: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "endList", col_index, .{});
}

export fn zp_row_writer_append_null(handle_ptr: ?*anyopaque, col_index: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "appendNestedValue", col_index, .{@as(Value, .null_val)});
}

export fn zp_row_writer_append_bool(handle_ptr: ?*anyopaque, col_index: i32, value: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "appendNestedValue", col_index, .{Value{ .bool_val = value != 0 }});
}

export fn zp_row_writer_append_int32(handle_ptr: ?*anyopaque, col_index: i32, value: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "appendNestedValue", col_index, .{Value{ .int32_val = value }});
}

export fn zp_row_writer_append_int64(handle_ptr: ?*anyopaque, col_index: i32, value: i64) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "appendNestedValue", col_index, .{Value{ .int64_val = value }});
}

export fn zp_row_writer_append_float(handle_ptr: ?*anyopaque, col_index: i32, value: f32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "appendNestedValue", col_index, .{Value{ .float_val = value }});
}

export fn zp_row_writer_append_double(handle_ptr: ?*anyopaque, col_index: i32, value: f64) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "appendNestedValue", col_index, .{Value{ .double_val = value }});
}

export fn zp_row_writer_append_bytes(handle_ptr: ?*anyopaque, col_index: i32, data: ?[*]const u8, len: usize) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const ptr = data orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "appendNestedBytes", col_index, .{ptr[0..len]});
}

export fn zp_row_writer_begin_struct(handle_ptr: ?*anyopaque, col_index: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "beginStruct", col_index, .{});
}

export fn zp_row_writer_set_field_null(handle_ptr: ?*anyopaque, col_index: i32, field_index: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const fi = row_write.toUsize(field_index) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setStructField", col_index, .{ fi, @as(Value, .null_val) });
}

export fn zp_row_writer_set_field_int32(handle_ptr: ?*anyopaque, col_index: i32, field_index: i32, value: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const fi = row_write.toUsize(field_index) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setStructField", col_index, .{ fi, Value{ .int32_val = value } });
}

export fn zp_row_writer_set_field_int64(handle_ptr: ?*anyopaque, col_index: i32, field_index: i32, value: i64) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const fi = row_write.toUsize(field_index) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setStructField", col_index, .{ fi, Value{ .int64_val = value } });
}

export fn zp_row_writer_set_field_float(handle_ptr: ?*anyopaque, col_index: i32, field_index: i32, value: f32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const fi = row_write.toUsize(field_index) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setStructField", col_index, .{ fi, Value{ .float_val = value } });
}

export fn zp_row_writer_set_field_double(handle_ptr: ?*anyopaque, col_index: i32, field_index: i32, value: f64) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const fi = row_write.toUsize(field_index) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setStructField", col_index, .{ fi, Value{ .double_val = value } });
}

export fn zp_row_writer_set_field_bool(handle_ptr: ?*anyopaque, col_index: i32, field_index: i32, value: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const fi = row_write.toUsize(field_index) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setStructField", col_index, .{ fi, Value{ .bool_val = value != 0 } });
}

export fn zp_row_writer_set_field_bytes(handle_ptr: ?*anyopaque, col_index: i32, field_index: i32, data: ?[*]const u8, len: usize) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const fi = row_write.toUsize(field_index) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const ptr = data orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setStructFieldBytes", col_index, .{ fi, ptr[0..len] });
}

export fn zp_row_writer_end_struct(handle_ptr: ?*anyopaque, col_index: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "endStruct", col_index, .{});
}

export fn zp_row_writer_begin_map(handle_ptr: ?*anyopaque, col_index: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "beginMap", col_index, .{});
}

export fn zp_row_writer_begin_map_entry(handle_ptr: ?*anyopaque, col_index: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "beginMapEntry", col_index, .{});
}

export fn zp_row_writer_end_map_entry(handle_ptr: ?*anyopaque, col_index: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "endMapEntry", col_index, .{});
}

export fn zp_row_writer_end_map(handle_ptr: ?*anyopaque, col_index: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "endMap", col_index, .{});
}

export fn zp_row_writer_begin(handle_ptr: ?*anyopaque) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.begin(handle);
}

export fn zp_row_writer_set_null(handle_ptr: ?*anyopaque, col_index: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setNull", col_index, .{});
}

export fn zp_row_writer_set_bool(handle_ptr: ?*anyopaque, col_index: i32, value: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setBool", col_index, .{value != 0});
}

export fn zp_row_writer_set_int32(handle_ptr: ?*anyopaque, col_index: i32, value: i32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setInt32", col_index, .{value});
}

export fn zp_row_writer_set_int64(handle_ptr: ?*anyopaque, col_index: i32, value: i64) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setInt64", col_index, .{value});
}

export fn zp_row_writer_set_float(handle_ptr: ?*anyopaque, col_index: i32, value: f32) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setFloat", col_index, .{value});
}

export fn zp_row_writer_set_double(handle_ptr: ?*anyopaque, col_index: i32, value: f64) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setDouble", col_index, .{value});
}

export fn zp_row_writer_set_bytes(handle_ptr: ?*anyopaque, col_index: i32, data: ?[*]const u8, len: usize) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const ptr = data orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setBytes", col_index, .{ptr[0..len]});
}

export fn zp_row_writer_add_row(handle_ptr: ?*anyopaque) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    handle.addRow() catch |e| return err.mapError(e);
    return ZP_OK;
}

export fn zp_row_writer_flush(handle_ptr: ?*anyopaque) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.flush(handle);
}

export fn zp_row_writer_close(handle_ptr: ?*anyopaque) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.close(handle);
}

export fn zp_row_writer_get_buffer(handle_ptr: ?*anyopaque, data_out: ?*[*]const u8, len_out: ?*usize) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.getBuffer(handle, data_out, len_out);
}

export fn zp_row_writer_error_code(handle_ptr: ?*anyopaque) i32 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return handle.err_ctx.code;
}

export fn zp_row_writer_error_message(handle_ptr: ?*anyopaque) [*:0]const u8 {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return "";
    return handle.err_ctx.message();
}

export fn zp_row_writer_free(handle_ptr: ?*anyopaque) void {
    const handle = castHandle(RowWriterHandle, handle_ptr) orelse return;
    handle.deinit();
}

// ============================================================================
// Introspection exports
// ============================================================================

export fn zp_version() [*:0]const u8 {
    return introspect.getVersion();
}

export fn zp_codec_supported(codec: i32) i32 {
    return introspect.isCodecSupported(codec);
}

/// Flag of `zp_stream_options.flags`.
pub const ZP_STREAM_LARGE_OFFSETS = stream_options.ZP_STREAM_LARGE_OFFSETS;
