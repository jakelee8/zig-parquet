//! WASM freestanding API entry points.
//!
//! Export functions for wasm32-freestanding targets. Uses imported host
//! functions for IO and exports memory management functions so the host
//! can allocate buffers in WASM linear memory.
//!
//! The host provides IO through imported functions (extern fn). The library
//! exports reader/writer functions and memory management helpers.
//!
//! Handle IDs are simple integers (indices into an internal handle table)
//! rather than opaque pointers, which simplifies the host-side interface.

const std = @import("std");
const handles = @import("handles.zig");
const err = @import("../../api/c/error.zig");
const introspect = @import("../../api/c/introspect.zig");
const metadata = @import("../shared/metadata.zig");
const arrow_read = @import("../shared/arrow_read.zig");
const arrow_write = @import("../shared/arrow_write.zig");
const row_read = @import("../shared/row_read.zig");
const row_write = @import("../shared/row_write.zig");
const value_ops = @import("../shared/value.zig");
const stream_options = @import("../stream_options.zig");
const safe = @import("../../core/safe.zig");
const arrow = @import("../../core/arrow.zig");
const arrow_batch = @import("../../core/arrow_batch.zig");
const seekable_reader_mod = @import("../../core/seekable_reader.zig");
const write_target_mod = @import("../../core/write_target.zig");
const Value = @import("../../core/value.zig").Value;

const castValue = value_ops.castValue;
const ArrowSchema = arrow.ArrowSchema;
const ArrowArray = arrow.ArrowArray;
const ReaderHandle = handles.ReaderHandle;
const WriterHandle = handles.WriterHandle;
const RowReaderHandle = handles.RowReaderHandle;
const RowWriterHandle = handles.RowWriterHandle;
const SeekableReader = seekable_reader_mod.SeekableReader;
const WriteError = write_target_mod.WriteError;

const ZP_OK = err.ZP_OK;
const backing_allocator = std.heap.page_allocator;

// ============================================================================
// Host-imported IO functions
// ============================================================================

/// Read bytes from position `offset` into `buf_ptr[0..buf_len]`.
/// Returns number of bytes read, or negative on error.
extern "env" fn host_read_at(ctx: u32, offset_lo: u32, offset_hi: u32, buf_ptr: [*]u8, buf_len: u32) i32;

/// Return the total size of the data source in bytes.
extern "env" fn host_size(ctx: u32) u64;

/// Write `data_ptr[0..data_len]` to the output sink.
/// Returns 0 on success, non-zero on error.
extern "env" fn host_write(ctx: u32, data_ptr: [*]const u8, data_len: u32) i32;

/// Close the output sink. Returns 0 on success, non-zero on error.
extern "env" fn host_close(ctx: u32) i32;

// ============================================================================
// Host callback adapter
// ============================================================================

const HostReaderCtx = struct {
    host_ctx: u32,

    pub fn readAt(ptr: *anyopaque, offset: u64, buf: []u8) SeekableReader.Error!usize {
        const self: *HostReaderCtx = @ptrCast(@alignCast(ptr));
        const off_lo: u32 = @truncate(offset);
        const off_hi: u32 = @truncate(offset >> 32);
        const len: u32 = safe.castTo(u32, buf.len) catch return error.InputOutput;
        const result = host_read_at(self.host_ctx, off_lo, off_hi, buf.ptr, len);
        const got = safe.castTo(usize, result) catch return error.InputOutput; // negative: an error
        return if (got > buf.len) error.InputOutput else got;
    }

    pub fn size(ptr: *anyopaque) u64 {
        const self: *HostReaderCtx = @ptrCast(@alignCast(ptr));
        return host_size(self.host_ctx);
    }
};

const HostWriterCtx = struct {
    host_ctx: u32,

    pub fn write(ptr: *anyopaque, data: []const u8) WriteError!void {
        const self: *HostWriterCtx = @ptrCast(@alignCast(ptr));
        const len: u32 = safe.castTo(u32, data.len) catch return error.WriteError;
        const rc = host_write(self.host_ctx, data.ptr, len);
        if (rc != 0) return error.WriteError;
    }

    pub fn close(ptr: *anyopaque) WriteError!void {
        const self: *HostWriterCtx = @ptrCast(@alignCast(ptr));
        const rc = host_close(self.host_ctx);
        if (rc != 0) return error.WriteError;
    }
};

// ============================================================================
// Handle table (integer IDs instead of opaque pointers)
// ============================================================================

/// Maximum number of simultaneous reader/writer handles.
/// Returns ZP_ERROR_HANDLE_LIMIT when exhausted.
const MAX_HANDLES = 64;

const HandleSlot = union(enum) {
    empty: void,
    reader: *ReaderHandle,
    writer: *WriterHandle,
    row_reader: *RowReaderHandle,
    row_writer: *RowWriterHandle,
    stream: *StreamHandle,
};

const StreamHandle = struct {
    reader: *ReaderHandle,
    batches: arrow_batch.ArrowBatchReader,
};

var handle_table: [MAX_HANDLES]HandleSlot = @splat(.{ .empty = {} });

fn allocHandleSlot() i32 {
    for (&handle_table, 0..) |*slot, i| {
        if (slot.* == .empty) return safe.castTo(i32, i) catch -1;
    }
    return -@as(i32, err.ZP_ERROR_HANDLE_LIMIT);
}

/// The index of a slot that `allocHandleSlot` returned.
fn slotIndex(slot: i32) usize {
    return safe.castTo(usize, slot) catch unreachable; // allocHandleSlot returns valid index
}

fn freeHandleSlot(id: i32) void {
    const idx = safe.castTo(usize, id) catch return;
    if (idx >= MAX_HANDLES) return;
    handle_table[idx] = .{ .empty = {} };
}

/// The handle of kind `kind` in the slot `id`, or null.
fn getHandle(comptime kind: std.meta.Tag(HandleSlot), id: i32) ?@FieldType(HandleSlot, @tagName(kind)) {
    const idx = safe.castTo(usize, id) catch return null;
    if (idx >= MAX_HANDLES) return null;
    return switch (handle_table[idx]) {
        kind => |h| h,
        else => null,
    };
}

/// Puts the handle that `open` returns into a free slot. Returns the slot ID, or a negative
/// error code.
fn openInSlot(comptime kind: std.meta.Tag(HandleSlot), open: anytype, args: anytype) i32 {
    const slot = allocHandleSlot();
    if (slot < 0) return slot;

    const handle = @call(.auto, open, args) catch |e| return -err.mapError(e);
    handle_table[slotIndex(slot)] = @unionInit(HandleSlot, @tagName(kind), handle);
    return slot;
}

// ============================================================================
// Memory management exports
// ============================================================================

export fn zp_alloc(len: u32) ?[*]u8 {
    const size = safe.castTo(usize, len) catch return null;
    const slice = backing_allocator.alloc(u8, size) catch return null;
    return slice.ptr;
}

export fn zp_free(ptr: [*]u8, len: u32) void {
    const size = safe.castTo(usize, len) catch return;
    backing_allocator.free(ptr[0..size]);
}

// ============================================================================
// Reader exports
// ============================================================================

/// Open a reader from a buffer in WASM linear memory.
/// Returns a handle ID (>= 0) on success, or a negative error code.
export fn zp_reader_open_buffer(data: ?[*]const u8, len: u32) i32 {
    const ptr = data orelse return -err.ZP_ERROR_INVALID_ARGUMENT;
    const size = safe.castTo(usize, len) catch return -err.ZP_ERROR_INVALID_ARGUMENT;
    return openInSlot(.reader, handles.openMemoryReader, .{ ptr, size });
}

/// Open a reader using host-provided IO callbacks.
/// `ctx` is an opaque context ID passed to host_read_at and host_size.
/// Returns a handle ID (>= 0) on success, or a negative error code.
export fn zp_reader_open_host(ctx: u32) i32 {
    return openInSlot(.reader, handles.openCallbackReader, .{HostReaderCtx{ .host_ctx = ctx }});
}

export fn zp_reader_get_num_row_groups(handle_id: i32) i32 {
    const handle = getHandle(.reader, handle_id) orelse return -err.ZP_ERROR_INVALID_ARGUMENT;
    return safe.castTo(i32, handle.metadata.row_groups.len) catch -1;
}

export fn zp_reader_get_num_rows(handle_id: i32, count_out: ?*i64) i32 {
    const handle = getHandle(.reader, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.numRows(&handle.err_ctx, &handle.metadata, count_out);
}

export fn zp_reader_get_row_group_num_rows(handle_id: i32, rg_index: i32, count_out: ?*i64) i32 {
    const handle = getHandle(.reader, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.rowGroupNumRows(&handle.err_ctx, &handle.metadata, rg_index, count_out);
}

export fn zp_reader_get_column_count(handle_id: i32, count_out: ?*i32) i32 {
    const handle = getHandle(.reader, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.leafColumnCount(&handle.err_ctx, &handle.metadata, count_out);
}

export fn zp_reader_get_schema(handle_id: i32, schema_out: ?*ArrowSchema) i32 {
    const handle = getHandle(.reader, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_read.schema(handle, schema_out);
}

export fn zp_reader_read_row_group(
    handle_id: i32,
    rg_index: i32,
    col_indices: ?[*]const i32,
    num_cols: i32,
    arrays_out: ?*ArrowArray,
    schema_out: ?*ArrowSchema,
) i32 {
    const handle = getHandle(.reader, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_read.readRowGroup(handle, rg_index, col_indices, num_cols, arrays_out, schema_out, "num_cols must be positive");
}

export fn zp_reader_error_code(handle_id: i32) i32 {
    const handle = getHandle(.reader, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return handle.err_ctx.code;
}

export fn zp_reader_error_message(handle_id: i32) [*:0]const u8 {
    const handle = getHandle(.reader, handle_id) orelse return "";
    return handle.err_ctx.message();
}

export fn zp_reader_has_statistics(handle_id: i32, col_index: i32, rg_index: i32) i32 {
    const handle = getHandle(.reader, handle_id) orelse return 0;
    return metadata.hasStatistics(&handle.metadata, col_index, rg_index);
}

export fn zp_reader_get_null_count(handle_id: i32, col_index: i32, rg_index: i32, count_out: ?*i64) i32 {
    const handle = getHandle(.reader, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.nullCount(&handle.err_ctx, &handle.metadata, col_index, rg_index, count_out);
}

export fn zp_reader_get_distinct_count(handle_id: i32, col_index: i32, rg_index: i32, count_out: ?*i64) i32 {
    const handle = getHandle(.reader, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.distinctCount(&handle.err_ctx, &handle.metadata, col_index, rg_index, count_out);
}

export fn zp_reader_get_min_value(handle_id: i32, col_index: i32, rg_index: i32, data_out: ?*[*]const u8, len_out: ?*u32) i32 {
    const handle = getHandle(.reader, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.boundValue(&handle.err_ctx, &handle.metadata, .min, col_index, rg_index, data_out, len_out);
}

export fn zp_reader_get_max_value(handle_id: i32, col_index: i32, rg_index: i32, data_out: ?*[*]const u8, len_out: ?*u32) i32 {
    const handle = getHandle(.reader, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.boundValue(&handle.err_ctx, &handle.metadata, .max, col_index, rg_index, data_out, len_out);
}

export fn zp_reader_get_kv_metadata_count(handle_id: i32, count_out: ?*i32) i32 {
    const handle = getHandle(.reader, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.kvCount(&handle.err_ctx, &handle.metadata, count_out);
}

export fn zp_reader_get_kv_metadata_key(handle_id: i32, index: i32) ?[*]const u8 {
    const handle = getHandle(.reader, handle_id) orelse return null;
    const kv = metadata.kvEntry(&handle.metadata, index) orelse return null;
    return kv.key.ptr;
}

export fn zp_reader_get_kv_metadata_key_len(handle_id: i32, index: i32) u32 {
    const handle = getHandle(.reader, handle_id) orelse return 0;
    const kv = metadata.kvEntry(&handle.metadata, index) orelse return 0;
    return safe.castTo(u32, kv.key.len) catch 0;
}

export fn zp_reader_get_kv_metadata_value(handle_id: i32, index: i32) ?[*]const u8 {
    const handle = getHandle(.reader, handle_id) orelse return null;
    const kv = metadata.kvEntry(&handle.metadata, index) orelse return null;
    return (kv.value orelse return null).ptr;
}

export fn zp_reader_get_kv_metadata_value_len(handle_id: i32, index: i32) u32 {
    const handle = getHandle(.reader, handle_id) orelse return 0;
    const kv = metadata.kvEntry(&handle.metadata, index) orelse return 0;
    return safe.castTo(u32, (kv.value orelse return 0).len) catch 0;
}

export fn zp_reader_close(handle_id: i32) void {
    const handle = getHandle(.reader, handle_id) orelse return;
    // Streams opened on the reader keep it until they are closed.
    handle.requestClose();
    freeHandleSlot(handle_id);
}

// ============================================================================
// Writer exports
// ============================================================================

/// Open a writer to an in-memory buffer.
/// Returns a handle ID (>= 0) on success, or a negative error code.
export fn zp_writer_open_buffer() i32 {
    return openInSlot(.writer, WriterHandle.openMemory, .{});
}

/// Open a writer using host-provided IO callbacks.
/// `ctx` is an opaque context ID passed to host_write and host_close.
/// Returns a handle ID (>= 0) on success, or a negative error code.
export fn zp_writer_open_host(ctx: u32) i32 {
    return openInSlot(.writer, handles.openCallbackWriter, .{HostWriterCtx{ .host_ctx = ctx }});
}

export fn zp_writer_set_schema(handle_id: i32, schema: ?*const ArrowSchema) i32 {
    const handle = getHandle(.writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_write.setSchema(handle, schema);
}

export fn zp_writer_set_column_codec(
    handle_id: i32,
    col_index: i32,
    codec: i32,
) i32 {
    const handle = getHandle(.writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_write.setColumnCodec(handle, col_index, codec);
}

export fn zp_writer_set_row_group_size(
    handle_id: i32,
    size_bytes: i64,
) i32 {
    const handle = getHandle(.writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_write.setRowGroupSize(handle, size_bytes);
}

export fn zp_writer_write_row_group(
    handle_id: i32,
    batch: ?*const ArrowArray,
    schema: ?*const ArrowSchema,
) i32 {
    const handle = getHandle(.writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_write.writeRowGroup(handle, batch, schema);
}

export fn zp_writer_get_buffer(
    handle_id: i32,
    data_out: ?*[*]const u8,
    len_out: ?*u32,
) i32 {
    const handle = getHandle(.writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_write.getBuffer(handle, data_out, len_out, "get_buffer not available for callback writers");
}

export fn zp_writer_error_code(handle_id: i32) i32 {
    const handle = getHandle(.writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return handle.err_ctx.code;
}

export fn zp_writer_error_message(handle_id: i32) [*:0]const u8 {
    const handle = getHandle(.writer, handle_id) orelse return "";
    return handle.err_ctx.message();
}

export fn zp_writer_close(handle_id: i32) i32 {
    const handle = getHandle(.writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_write.close(handle);
}

export fn zp_writer_free(handle_id: i32) void {
    const handle = getHandle(.writer, handle_id) orelse return;
    handle.deinit();
    freeHandleSlot(handle_id);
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

// ============================================================================
// Row Reader exports (cursor-based, non-Arrow)
// ============================================================================

export fn zp_row_reader_open_buffer(data: ?[*]const u8, len: u32) i32 {
    const ptr = data orelse return -err.ZP_ERROR_INVALID_ARGUMENT;
    const size = safe.castTo(usize, len) catch return -err.ZP_ERROR_INVALID_ARGUMENT;
    return openInSlot(.row_reader, RowReaderHandle.openMemory, .{ ptr, size });
}

export fn zp_row_reader_open_host(ctx: u32) i32 {
    return openInSlot(.row_reader, handles.openCallbackRowReader, .{HostReaderCtx{ .host_ctx = ctx }});
}

export fn zp_row_reader_get_num_row_groups(handle_id: i32) i32 {
    const handle = getHandle(.row_reader, handle_id) orelse return -err.ZP_ERROR_INVALID_ARGUMENT;
    return safe.castTo(i32, handle.reader.metadata.row_groups.len) catch -1;
}

export fn zp_row_reader_get_num_rows(handle_id: i32, count_out: ?*i64) i32 {
    const handle = getHandle(.row_reader, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.numRows(&handle.err_ctx, &handle.reader.metadata, count_out);
}

export fn zp_row_reader_get_column_count(handle_id: i32, count_out: ?*i32) i32 {
    const handle = getHandle(.row_reader, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_read.columnCount(handle, count_out);
}

export fn zp_row_reader_get_column_name(handle_id: i32, col_index: i32) ?[*:0]const u8 {
    const handle = getHandle(.row_reader, handle_id) orelse return null;
    return row_read.columnName(handle, col_index);
}

export fn zp_row_reader_read_row_group(handle_id: i32, rg_index: i32) i32 {
    const handle = getHandle(.row_reader, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_read.readRowGroup(handle, rg_index);
}

export fn zp_row_reader_next(handle_id: i32) i32 {
    const handle = getHandle(.row_reader, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_read.next(handle);
}

export fn zp_row_reader_next_all(handle_id: i32) i32 {
    const handle = getHandle(.row_reader, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_read.nextAll(handle);
}

export fn zp_row_reader_read_row_group_projected(
    handle_id: i32,
    rg_index: i32,
    col_indices: ?[*]const i32,
    num_cols: i32,
) i32 {
    const handle = getHandle(.row_reader, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_read.readRowGroupProjected(handle, rg_index, col_indices, num_cols);
}

export fn zp_row_reader_get_type(handle_id: i32, col_index: i32) i32 {
    const handle = getHandle(.row_reader, handle_id) orelse return err.ZP_TYPE_NULL;
    return row_read.currentType(handle, col_index);
}

export fn zp_row_reader_get_column_type(handle_id: i32, col_index: i32) i32 {
    const handle = getHandle(.row_reader, handle_id) orelse return err.ZP_TYPE_NULL;
    return row_read.columnType(handle, col_index);
}

export fn zp_row_reader_get_decimal_precision(handle_id: i32, col_index: i32) i32 {
    const handle = getHandle(.row_reader, handle_id) orelse return 0;
    return row_read.decimalPrecision(handle, col_index);
}

export fn zp_row_reader_get_decimal_scale(handle_id: i32, col_index: i32) i32 {
    const handle = getHandle(.row_reader, handle_id) orelse return 0;
    return row_read.decimalScale(handle, col_index);
}

export fn zp_row_reader_is_null(handle_id: i32, col_index: i32) i32 {
    return value_ops.isNull(currentValue(handle_id, col_index));
}

export fn zp_row_reader_get_int32(handle_id: i32, col_index: i32) i32 {
    return value_ops.int32(currentValue(handle_id, col_index));
}

export fn zp_row_reader_get_int64(handle_id: i32, col_index: i32) i64 {
    return value_ops.int64(currentValue(handle_id, col_index));
}

export fn zp_row_reader_get_float(handle_id: i32, col_index: i32) f32 {
    return value_ops.float(currentValue(handle_id, col_index));
}

export fn zp_row_reader_get_double(handle_id: i32, col_index: i32) f64 {
    return value_ops.double(currentValue(handle_id, col_index));
}

export fn zp_row_reader_get_bool(handle_id: i32, col_index: i32) i32 {
    return value_ops.boolean(currentValue(handle_id, col_index));
}

export fn zp_row_reader_get_bytes_ptr(handle_id: i32, col_index: i32) ?[*]const u8 {
    return value_ops.bytesPtr(currentValue(handle_id, col_index));
}

export fn zp_row_reader_get_bytes_len(handle_id: i32, col_index: i32) u32 {
    return value_ops.bytesLen(currentValue(handle_id, col_index));
}

export fn zp_row_reader_get_kv_metadata_count(handle_id: i32, count_out: ?*i32) i32 {
    const handle = getHandle(.row_reader, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return metadata.kvCount(&handle.err_ctx, &handle.reader.metadata, count_out);
}

export fn zp_row_reader_get_kv_metadata_key(handle_id: i32, index: i32) ?[*]const u8 {
    const handle = getHandle(.row_reader, handle_id) orelse return null;
    const kv = metadata.kvEntry(&handle.reader.metadata, index) orelse return null;
    return kv.key.ptr;
}

export fn zp_row_reader_get_kv_metadata_key_len(handle_id: i32, index: i32) u32 {
    const handle = getHandle(.row_reader, handle_id) orelse return 0;
    const kv = metadata.kvEntry(&handle.reader.metadata, index) orelse return 0;
    return safe.castTo(u32, kv.key.len) catch 0;
}

export fn zp_row_reader_get_kv_metadata_value(handle_id: i32, index: i32) ?[*]const u8 {
    const handle = getHandle(.row_reader, handle_id) orelse return null;
    const kv = metadata.kvEntry(&handle.reader.metadata, index) orelse return null;
    return (kv.value orelse return null).ptr;
}

export fn zp_row_reader_get_kv_metadata_value_len(handle_id: i32, index: i32) u32 {
    const handle = getHandle(.row_reader, handle_id) orelse return 0;
    const kv = metadata.kvEntry(&handle.reader.metadata, index) orelse return 0;
    return safe.castTo(u32, (kv.value orelse return 0).len) catch 0;
}

export fn zp_row_reader_set_checksum_validation(handle_id: i32, validate: i32, strict: i32) i32 {
    const handle = getHandle(.row_reader, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_read.setChecksumValidation(handle, validate, strict);
}

export fn zp_row_reader_set_limits(handle_id: i32, max_page_size: i64, max_dictionary_size: i64, max_decoded_size: i64, max_row_values: i64) i32 {
    const handle = getHandle(.row_reader, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_read.setLimits(handle, max_page_size, max_dictionary_size, max_decoded_size, max_row_values);
}

export fn zp_row_reader_error_code(handle_id: i32) i32 {
    const handle = getHandle(.row_reader, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return handle.err_ctx.code;
}

export fn zp_row_reader_error_message(handle_id: i32) [*:0]const u8 {
    const handle = getHandle(.row_reader, handle_id) orelse return "";
    return handle.err_ctx.message();
}

export fn zp_row_reader_get_value(handle_id: i32, col_index: i32) ?*const anyopaque {
    return @ptrCast(currentValue(handle_id, col_index));
}

// ============================================================================
// Value API exports (pointer-based, not handle-based)
// ============================================================================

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

export fn zp_value_get_bytes_ptr(value_ptr: ?*const anyopaque) ?[*]const u8 {
    return value_ops.bytesPtr(castValue(value_ptr));
}

export fn zp_value_get_bytes_len(value_ptr: ?*const anyopaque) u32 {
    return value_ops.bytesLen(castValue(value_ptr));
}

export fn zp_value_get_list_len(value_ptr: ?*const anyopaque) i32 {
    return value_ops.listLen(castValue(value_ptr));
}

export fn zp_value_get_list_element(value_ptr: ?*const anyopaque, index: i32) ?*const anyopaque {
    return value_ops.listElement(castValue(value_ptr), index);
}

export fn zp_value_get_map_len(value_ptr: ?*const anyopaque) i32 {
    return value_ops.mapLen(castValue(value_ptr));
}

export fn zp_value_get_map_key(value_ptr: ?*const anyopaque, entry_index: i32) ?*const anyopaque {
    return value_ops.mapKey(castValue(value_ptr), entry_index);
}

export fn zp_value_get_map_value(value_ptr: ?*const anyopaque, entry_index: i32) ?*const anyopaque {
    return value_ops.mapValue(castValue(value_ptr), entry_index);
}

export fn zp_value_get_struct_field_count(value_ptr: ?*const anyopaque) i32 {
    return value_ops.structFieldCount(castValue(value_ptr));
}

export fn zp_value_get_struct_field_name_ptr(value_ptr: ?*const anyopaque, field_index: i32) ?[*]const u8 {
    return value_ops.structFieldNamePtr(castValue(value_ptr), field_index);
}

export fn zp_value_get_struct_field_name_len(value_ptr: ?*const anyopaque, field_index: i32) u32 {
    return value_ops.structFieldNameLen(castValue(value_ptr), field_index);
}

export fn zp_value_get_struct_field_value(value_ptr: ?*const anyopaque, field_index: i32) ?*const anyopaque {
    return value_ops.structFieldValue(castValue(value_ptr), field_index);
}

export fn zp_row_reader_close(handle_id: i32) void {
    const handle = getHandle(.row_reader, handle_id) orelse return;
    handle.close();
    freeHandleSlot(handle_id);
}

fn currentValue(handle_id: i32, col_index: i32) ?*const Value {
    const handle = getHandle(.row_reader, handle_id) orelse return null;
    return handle.currentValue(col_index);
}

// ============================================================================
// Row Writer exports (cursor-based, non-Arrow, multi-row-group)
// ============================================================================

export fn zp_row_writer_open_buffer() i32 {
    return openInSlot(.row_writer, RowWriterHandle.openMemory, .{});
}

export fn zp_row_writer_open_host(ctx: u32) i32 {
    return openInSlot(.row_writer, handles.openCallbackRowWriter, .{HostWriterCtx{ .host_ctx = ctx }});
}

export fn zp_row_writer_add_column(handle_id: i32, name: ?[*:0]const u8, col_type: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.addColumn(handle, name, col_type);
}

export fn zp_row_writer_add_column_decimal(handle_id: i32, name: ?[*:0]const u8, precision: i32, scale: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.addColumnDecimal(handle, name, precision, scale);
}

export fn zp_row_writer_add_column_geometry(handle_id: i32, name: ?[*:0]const u8, crs_ptr: ?[*]const u8, crs_len: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.addColumnGeometry(handle, name, crs_ptr, crs_len);
}

export fn zp_row_writer_add_column_geography(handle_id: i32, name: ?[*:0]const u8, crs_ptr: ?[*]const u8, crs_len: i32, algorithm: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.addColumnGeography(handle, name, crs_ptr, crs_len, algorithm);
}

export fn zp_row_writer_set_compression(handle_id: i32, codec: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.setCompression(handle, codec);
}

export fn zp_row_writer_set_column_codec(handle_id: i32, col_index: i32, codec: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.setColumnCodec(handle, col_index, codec);
}

export fn zp_row_writer_set_row_group_size(handle_id: i32, max_rows: i64) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.setRowGroupSize(handle, max_rows);
}

export fn zp_row_writer_set_kv_metadata(handle_id: i32, key: ?[*]const u8, key_len: u32, value: ?[*]const u8, value_len: u32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.setKvMetadata(handle, key, key_len, value, value_len);
}

// ============================================================================
// Schema builder (nested types)
// ============================================================================

export fn zp_schema_primitive(handle_id: i32, zp_type: i32) ?*const anyopaque {
    const handle = getHandle(.row_writer, handle_id) orelse return null;
    return row_write.schemaPrimitive(handle, zp_type);
}

export fn zp_schema_decimal(handle_id: i32, precision: i32, scale: i32) ?*const anyopaque {
    const handle = getHandle(.row_writer, handle_id) orelse return null;
    return row_write.schemaDecimal(handle, precision, scale);
}

export fn zp_schema_optional(handle_id: i32, inner: ?*const anyopaque) ?*const anyopaque {
    const handle = getHandle(.row_writer, handle_id) orelse return null;
    return row_write.schemaOptional(handle, inner);
}

export fn zp_schema_list(handle_id: i32, element: ?*const anyopaque) ?*const anyopaque {
    const handle = getHandle(.row_writer, handle_id) orelse return null;
    return row_write.schemaList(handle, element);
}

export fn zp_schema_map(handle_id: i32, key_schema: ?*const anyopaque, value_schema: ?*const anyopaque) ?*const anyopaque {
    const handle = getHandle(.row_writer, handle_id) orelse return null;
    return row_write.schemaMap(handle, key_schema, value_schema);
}

export fn zp_schema_struct(
    handle_id: i32,
    field_names: ?[*]const ?[*:0]const u8,
    field_schemas: ?[*]const ?*const anyopaque,
    field_count: i32,
) ?*const anyopaque {
    const handle = getHandle(.row_writer, handle_id) orelse return null;
    return row_write.schemaStruct(handle, field_names, field_schemas, field_count);
}

export fn zp_row_writer_add_column_nested(handle_id: i32, name: ?[*:0]const u8, schema: ?*const anyopaque) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.addColumnNested(handle, name, schema);
}

// ============================================================================
// Nested value builders
// ============================================================================

export fn zp_row_writer_begin_list(handle_id: i32, col_index: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "beginList", col_index, .{});
}

export fn zp_row_writer_end_list(handle_id: i32, col_index: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "endList", col_index, .{});
}

export fn zp_row_writer_append_null(handle_id: i32, col_index: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "appendNestedValue", col_index, .{@as(Value, .null_val)});
}

export fn zp_row_writer_append_bool(handle_id: i32, col_index: i32, value: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "appendNestedValue", col_index, .{Value{ .bool_val = value != 0 }});
}

export fn zp_row_writer_append_int32(handle_id: i32, col_index: i32, value: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "appendNestedValue", col_index, .{Value{ .int32_val = value }});
}

export fn zp_row_writer_append_int64(handle_id: i32, col_index: i32, value: i64) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "appendNestedValue", col_index, .{Value{ .int64_val = value }});
}

export fn zp_row_writer_append_float(handle_id: i32, col_index: i32, value: f32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "appendNestedValue", col_index, .{Value{ .float_val = value }});
}

export fn zp_row_writer_append_double(handle_id: i32, col_index: i32, value: f64) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "appendNestedValue", col_index, .{Value{ .double_val = value }});
}

export fn zp_row_writer_append_bytes(handle_id: i32, col_index: i32, data: ?[*]const u8, len: u32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const ptr = data orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "appendNestedBytes", col_index, .{ptr[0..len]});
}

export fn zp_row_writer_begin_struct(handle_id: i32, col_index: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "beginStruct", col_index, .{});
}

export fn zp_row_writer_set_field_null(handle_id: i32, col_index: i32, field_index: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const fi = row_write.toUsize(field_index) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setStructField", col_index, .{ fi, @as(Value, .null_val) });
}

export fn zp_row_writer_set_field_int32(handle_id: i32, col_index: i32, field_index: i32, value: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const fi = row_write.toUsize(field_index) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setStructField", col_index, .{ fi, Value{ .int32_val = value } });
}

export fn zp_row_writer_set_field_int64(handle_id: i32, col_index: i32, field_index: i32, value: i64) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const fi = row_write.toUsize(field_index) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setStructField", col_index, .{ fi, Value{ .int64_val = value } });
}

export fn zp_row_writer_set_field_float(handle_id: i32, col_index: i32, field_index: i32, value: f32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const fi = row_write.toUsize(field_index) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setStructField", col_index, .{ fi, Value{ .float_val = value } });
}

export fn zp_row_writer_set_field_double(handle_id: i32, col_index: i32, field_index: i32, value: f64) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const fi = row_write.toUsize(field_index) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setStructField", col_index, .{ fi, Value{ .double_val = value } });
}

export fn zp_row_writer_set_field_bool(handle_id: i32, col_index: i32, field_index: i32, value: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const fi = row_write.toUsize(field_index) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setStructField", col_index, .{ fi, Value{ .bool_val = value != 0 } });
}

export fn zp_row_writer_set_field_bytes(handle_id: i32, col_index: i32, field_index: i32, data: ?[*]const u8, len: u32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const fi = row_write.toUsize(field_index) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const ptr = data orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setStructFieldBytes", col_index, .{ fi, ptr[0..len] });
}

export fn zp_row_writer_end_struct(handle_id: i32, col_index: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "endStruct", col_index, .{});
}

export fn zp_row_writer_begin_map(handle_id: i32, col_index: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "beginMap", col_index, .{});
}

export fn zp_row_writer_begin_map_entry(handle_id: i32, col_index: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "beginMapEntry", col_index, .{});
}

export fn zp_row_writer_end_map_entry(handle_id: i32, col_index: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "endMapEntry", col_index, .{});
}

export fn zp_row_writer_end_map(handle_id: i32, col_index: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "endMap", col_index, .{});
}

export fn zp_row_writer_begin(handle_id: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.begin(handle);
}

export fn zp_row_writer_set_null(handle_id: i32, col_index: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setNull", col_index, .{});
}

export fn zp_row_writer_set_bool(handle_id: i32, col_index: i32, value: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setBool", col_index, .{value != 0});
}

export fn zp_row_writer_set_int32(handle_id: i32, col_index: i32, value: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setInt32", col_index, .{value});
}

export fn zp_row_writer_set_int64(handle_id: i32, col_index: i32, value: i64) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setInt64", col_index, .{value});
}

export fn zp_row_writer_set_float(handle_id: i32, col_index: i32, value: f32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setFloat", col_index, .{value});
}

export fn zp_row_writer_set_double(handle_id: i32, col_index: i32, value: f64) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setDouble", col_index, .{value});
}

export fn zp_row_writer_set_bytes(handle_id: i32, col_index: i32, data: ?[*]const u8, len: u32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const ptr = data orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.columnOp(handle, "setBytes", col_index, .{ptr[0..len]});
}

export fn zp_row_writer_add_row(handle_id: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    handle.addRow() catch |e| return err.mapError(e);
    return ZP_OK;
}

export fn zp_row_writer_flush(handle_id: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.flush(handle);
}

export fn zp_row_writer_close(handle_id: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.close(handle);
}

export fn zp_row_writer_get_buffer(handle_id: i32, data_out: ?*[*]const u8, len_out: ?*u32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return row_write.getBuffer(handle, data_out, len_out);
}

export fn zp_row_writer_error_code(handle_id: i32) i32 {
    const handle = getHandle(.row_writer, handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return handle.err_ctx.code;
}

export fn zp_row_writer_error_message(handle_id: i32) [*:0]const u8 {
    const handle = getHandle(.row_writer, handle_id) orelse return "";
    return handle.err_ctx.message();
}

export fn zp_row_writer_free(handle_id: i32) void {
    const handle = getHandle(.row_writer, handle_id) orelse return;
    handle.deinit();
    freeHandleSlot(handle_id);
}

// ============================================================================
// Arrow Stream exports (handle-based iteration for freestanding)
// ============================================================================

/// Opens a stream over all columns, one batch per row group. Returns a stream handle ID
/// (>= 0) or a negative error code. Closing the reader with the stream open frees it when
/// the stream is closed.
export fn zp_reader_stream_init(reader_handle_id: i32) i32 {
    return zp_reader_stream_init_with_options(reader_handle_id, null);
}

/// Opens a stream configured by `options` (`zp_stream_options`, see libparquet.h; null for
/// the defaults of `zp_reader_stream_init`): columns and row groups to read, rows per batch
/// and flags. Returns a stream handle ID (>= 0) or a negative error code; the reader
/// handle's error message says which option is invalid.
export fn zp_reader_stream_init_with_options(reader_handle_id: i32, options: ?*const stream_options.StreamOptions) i32 {
    const reader = getHandle(.reader, reader_handle_id) orelse return -err.ZP_ERROR_INVALID_ARGUMENT;
    reader.err_ctx.setOk();

    var parsed = arrow_read.parseStreamOptions(reader, options) orelse return -reader.err_ctx.code;
    // The batch reader keeps its own copies of the index lists.
    defer parsed.deinit(reader.allocator);

    const slot = allocHandleSlot();
    if (slot < 0) return slot;

    var batches = arrow_read.initBatches(reader, &parsed, null) orelse return -reader.err_ctx.code;
    const sh = backing_allocator.create(StreamHandle) catch {
        batches.deinit();
        return -err.ZP_ERROR_OUT_OF_MEMORY;
    };
    sh.* = .{ .reader = reader, .batches = batches };
    reader.streamOpened();

    handle_table[slotIndex(slot)] = .{ .stream = sh };
    return slot;
}

/// The schema of the stream's batches: a struct whose children are the selected columns.
export fn zp_reader_stream_get_schema(stream_handle_id: i32, schema_out: ?*ArrowSchema) i32 {
    const sh = getHandle(.stream, stream_handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const out = schema_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    return arrow_read.batchSchema(sh.reader, &sh.batches, out);
}

/// The next batch as a struct array and its schema, or ZP_ROW_END after the last batch. Both
/// outputs must be released by the caller.
export fn zp_reader_stream_get_next(stream_handle_id: i32, array_out: ?*ArrowArray, schema_out: ?*ArrowSchema) i32 {
    const sh = getHandle(.stream, stream_handle_id) orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const a_out = array_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const s_out = schema_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const handle = sh.reader;

    const batch = arrow_read.nextBatch(handle, &sh.batches) catch return handle.err_ctx.code;
    var result = batch orelse return err.ZP_ROW_END;

    a_out.* = arrow_read.wrapResult(handle, &result) orelse return handle.err_ctx.code;
    s_out.* = result.schema;
    // The wrapper owns the column arrays; only the slice is freed.
    handle.allocator.free(result.arrays);
    return ZP_OK;
}

export fn zp_reader_stream_close(stream_handle_id: i32) void {
    const sh = getHandle(.stream, stream_handle_id) orelse return;
    const reader = sh.reader;
    sh.batches.deinit();
    backing_allocator.destroy(sh);
    freeHandleSlot(stream_handle_id);
    reader.streamReleased();
}

// ============================================================================
// Arrow struct accessors
//
// These let the host read Arrow C Data Interface structs without knowing
// the exact byte layout, which may vary across compiler versions.
// ============================================================================

/// Releases an ArrowArray returned by this module (its `release` callback), so a host that
/// cannot call WASM function pointers can free batches. Does nothing when already released.
export fn zp_arrow_array_release(arr: ?*ArrowArray) void {
    const a = arr orelse return;
    if (a.release) |release| release(a);
}

/// Releases an ArrowSchema returned by this module. Does nothing when already released.
export fn zp_arrow_schema_release(sch: ?*ArrowSchema) void {
    const s = sch orelse return;
    if (s.release) |release| release(s);
}

export fn zp_arrow_array_get_length(arr: ?*const ArrowArray) i64 {
    return if (arr) |a| a.length else 0;
}

export fn zp_arrow_array_get_null_count(arr: ?*const ArrowArray) i64 {
    return if (arr) |a| a.null_count else 0;
}

export fn zp_arrow_array_get_n_children(arr: ?*const ArrowArray) i64 {
    return if (arr) |a| a.n_children else 0;
}

export fn zp_arrow_array_get_n_buffers(arr: ?*const ArrowArray) i64 {
    return if (arr) |a| a.n_buffers else 0;
}

export fn zp_arrow_array_get_child(arr: ?*const ArrowArray, index: i32) ?*ArrowArray {
    const a = arr orelse return null;
    const i = safe.castTo(usize, index) catch return null;
    const nc = safe.castTo(usize, a.n_children) catch return null;
    if (i >= nc) return null;
    const children = a.children orelse return null;
    return children[i];
}

export fn zp_arrow_array_get_buffer(arr: ?*const ArrowArray, index: i32) ?*const anyopaque {
    const a = arr orelse return null;
    const i = safe.castTo(usize, index) catch return null;
    const nb = safe.castTo(usize, a.n_buffers) catch return null;
    if (i >= nb) return null;
    return a.buffers[i];
}

export fn zp_arrow_schema_get_format(sch: ?*const ArrowSchema) ?[*:0]const u8 {
    const s = sch orelse return null;
    return s.format;
}

export fn zp_arrow_schema_get_name(sch: ?*const ArrowSchema) ?[*:0]const u8 {
    const s = sch orelse return null;
    return s.name;
}

export fn zp_arrow_schema_get_n_children(sch: ?*const ArrowSchema) i64 {
    return if (sch) |s| s.n_children else 0;
}

export fn zp_arrow_schema_get_child(sch: ?*const ArrowSchema, index: i32) ?*ArrowSchema {
    const s = sch orelse return null;
    const i = safe.castTo(usize, index) catch return null;
    const nc = safe.castTo(usize, s.n_children) catch return null;
    if (i >= nc) return null;
    const children = s.children orelse return null;
    return children[i];
}
