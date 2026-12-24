//! Arrow reads of the three surfaces: the schema, one row group, and batch streams.

const std = @import("std");
const builtin = @import("builtin");
const err = @import("../c/error.zig");
const metadata = @import("metadata.zig");
const handle_helpers = @import("../handle_helpers.zig");
const stream_options = @import("../stream_options.zig");
const arrow = @import("../../core/arrow.zig");
const arrow_batch = @import("../../core/arrow_batch.zig");
const safe = @import("../../core/safe.zig");
const ReaderHandle = @import("handles.zig").ReaderHandle;

const ArrowSchema = arrow.ArrowSchema;
const ArrowArray = arrow.ArrowArray;
const ArrowArrayStream = arrow.ArrowArrayStream;
const ZP_OK = err.ZP_OK;

pub fn schema(handle: *ReaderHandle, schema_out: ?*ArrowSchema) c_int {
    const out = schema_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    handle.err_ctx.setOk();
    out.* = arrow_batch.exportSchemaAsArrow(handle.allocator, handle.metadata) catch |e|
        return handle.err_ctx.failWith(e);
    return ZP_OK;
}

/// Copies `num_cols` column indices into a slice from the handle's allocator. On invalid
/// input or allocation failure, sets the handle's error and returns null.
fn columnIndices(handle: *ReaderHandle, col_indices: [*]const c_int, num_cols: c_int, comptime not_positive_msg: []const u8) ?[]usize {
    if (num_cols <= 0) {
        handle.err_ctx.setError(err.ZP_ERROR_INVALID_ARGUMENT, not_positive_msg);
        return null;
    }
    const nc = safe.castTo(usize, num_cols) catch unreachable; // positive c_int fits in usize
    const indices = handle.allocator.alloc(usize, nc) catch {
        handle.err_ctx.setError(err.ZP_ERROR_OUT_OF_MEMORY, "OutOfMemory");
        return null;
    };
    for (indices, 0..) |*idx, i| {
        idx.* = safe.castTo(usize, col_indices[i]) catch {
            handle.allocator.free(indices);
            handle.err_ctx.setErrorFmt(err.ZP_ERROR_INVALID_ARGUMENT, "invalid column index at position {d}", .{i});
            return null;
        };
    }
    return indices;
}

/// Wraps a read's column arrays in one struct array, which takes them: its children are the
/// columns. The caller frees the slice and owns the read's schema. On failure, frees `result`,
/// sets the handle's error and returns null.
pub fn wrapResult(handle: *ReaderHandle, result: *arrow_batch.ReadResult) ?ArrowArray {
    return handle_helpers.wrapColumns(handle.allocator, result.arrays) catch |e| {
        result.deinit();
        _ = handle.err_ctx.failWith(e);
        return null;
    };
}

pub fn readRowGroup(
    handle: *ReaderHandle,
    rg_index: c_int,
    col_indices: ?[*]const c_int,
    num_cols: c_int,
    arrays_out: ?*ArrowArray,
    schema_out: ?*ArrowSchema,
    comptime num_cols_not_positive_msg: []const u8,
) c_int {
    const a_out = arrays_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const s_out = schema_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    handle.err_ctx.setOk();

    const rg_idx = metadata.toIndex(&handle.err_ctx, rg_index, "negative row group index", "row group index out of range") orelse
        return handle.err_ctx.code;

    var columns: ?[]const usize = null;
    defer if (columns) |c| handle.allocator.free(c);
    if (col_indices) |ci| columns = columnIndices(handle, ci, num_cols, num_cols_not_positive_msg) orelse return handle.err_ctx.code;

    var result = arrow_batch.readColumns(handle.allocator, handle.source, handle.metadata, rg_idx, .{ .columns = columns }) catch |e|
        return handle.err_ctx.failIn("reading the row group", e);

    a_out.* = wrapResult(handle, &result) orelse return handle.err_ctx.code;
    s_out.* = result.schema;
    handle.allocator.free(result.arrays);
    return ZP_OK;
}

// ============================================================================
// Batches
// ============================================================================

/// The converted `options`, or null after recording why not.
pub fn parseStreamOptions(handle: *ReaderHandle, options: ?*const stream_options.StreamOptions) ?stream_options.Parsed {
    var message: []const u8 = "";
    return stream_options.parse(handle.allocator, options, &message) catch |e| {
        handle.err_ctx.setError(err.mapError(e), if (e == error.InvalidArgument) message else err.errorMessage(e));
        return null;
    };
}

/// The batch reader of a stream, or null after recording why not.
pub fn initBatches(handle: *ReaderHandle, parsed: *const stream_options.Parsed, io: ?std.Io) ?arrow_batch.ArrowBatchReader {
    return arrow_batch.ArrowBatchReader.init(handle.allocator, handle.source, handle.metadata, parsed.batchOptions(io)) catch |e| {
        if (e == error.InvalidArgument) {
            handle.err_ctx.setError(err.ZP_ERROR_INVALID_ARGUMENT, "column or row group index out of range");
        } else {
            _ = handle.err_ctx.failWith(e);
        }
        return null;
    };
}

pub fn batchSchema(handle: *ReaderHandle, batches: *arrow_batch.ArrowBatchReader, out: *ArrowSchema) c_int {
    out.* = batches.schema() catch |e| return handle.err_ctx.failWith(e);
    return ZP_OK;
}

/// The next batch, or null after the last one. `error.Failed`: the handle holds the error.
pub fn nextBatch(handle: *ReaderHandle, batches: *arrow_batch.ArrowBatchReader) error{Failed}!?arrow_batch.ReadResult {
    return batches.next() catch |e| {
        _ = handle.err_ctx.failIn("reading the next batch", e);
        return error.Failed;
    };
}

// ============================================================================
// Arrow C Stream Interface (C ABI and WASI)
// ============================================================================

const StreamData = struct {
    handle: *ReaderHandle,
    threads: stream_options.Threads,
    batches: arrow_batch.ArrowBatchReader,
};

/// The data of a new stream, or null after recording why not.
fn createStreamData(handle: *ReaderHandle, parsed: *const stream_options.Parsed) ?*StreamData {
    // WASM has no threads, and reports a bad option before a failed allocation.
    if (builtin.cpu.arch.isWasm()) {
        var batches = initBatches(handle, parsed, null) orelse return null;
        const data = handle.allocator.create(StreamData) catch {
            batches.deinit();
            handle.err_ctx.setError(err.ZP_ERROR_OUT_OF_MEMORY, "OutOfMemory");
            return null;
        };
        data.* = .{ .handle = handle, .threads = .{}, .batches = batches };
        return data;
    }

    // The batch reader refers to the threads, so they are started in their final place.
    const data = handle.allocator.create(StreamData) catch {
        handle.err_ctx.setError(err.ZP_ERROR_OUT_OF_MEMORY, "OutOfMemory");
        return null;
    };
    data.* = .{ .handle = handle, .threads = .{}, .batches = undefined };
    data.threads.start(parsed.threads);
    data.batches = initBatches(handle, parsed, data.threads.io()) orelse {
        data.threads.deinit();
        handle.allocator.destroy(data);
        return null;
    };
    return data;
}

pub fn getStream(handle: *ReaderHandle, options: ?*const stream_options.StreamOptions, stream_out: ?*ArrowArrayStream) c_int {
    const out = stream_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    handle.err_ctx.setOk();

    var parsed = parseStreamOptions(handle, options) orelse return handle.err_ctx.code;
    // The batch reader keeps its own copies of the index lists.
    defer parsed.deinit(handle.allocator);

    const data = createStreamData(handle, &parsed) orelse return handle.err_ctx.code;
    handle.streamOpened();

    out.* = .{
        .get_schema = &streamGetSchema,
        .get_next = &streamGetNext,
        .get_last_error = &streamGetLastError,
        .release = &streamRelease,
        .private_data = @ptrCast(data),
    };
    return ZP_OK;
}

fn streamGetSchema(stream: *ArrowArrayStream, schema_out: *ArrowSchema) callconv(.c) c_int {
    const data: *StreamData = @ptrCast(@alignCast(stream.private_data));
    return batchSchema(data.handle, &data.batches, schema_out);
}

/// A released array, which `get_next` returns at the end of the stream.
const end_of_stream: ArrowArray = .{
    .length = 0,
    .null_count = 0,
    .offset = 0,
    .n_buffers = 0,
    .n_children = 0,
    .buffers = undefined,
    .children = null,
    .dictionary = null,
    .release = null,
    .private_data = null,
};

fn streamGetNext(stream: *ArrowArrayStream, array_out: *ArrowArray) callconv(.c) c_int {
    const data: *StreamData = @ptrCast(@alignCast(stream.private_data));
    const handle = data.handle;
    const batch = nextBatch(handle, &data.batches) catch return handle.err_ctx.code;
    var result = batch orelse {
        array_out.* = end_of_stream;
        return ZP_OK;
    };
    array_out.* = wrapResult(handle, &result) orelse return handle.err_ctx.code;
    // The caller gets the schema from `get_schema`; only the slice of the arrays is freed.
    result.schema.doRelease();
    handle.allocator.free(result.arrays);
    return ZP_OK;
}

fn streamGetLastError(stream: *ArrowArrayStream) callconv(.c) ?[*:0]const u8 {
    const data: *StreamData = @ptrCast(@alignCast(stream.private_data));
    const msg = data.handle.err_ctx.message();
    if (msg[0] == 0) return null;
    return msg;
}

fn streamRelease(stream: *ArrowArrayStream) callconv(.c) void {
    const data: *StreamData = @ptrCast(@alignCast(stream.private_data));
    const handle = data.handle;
    data.batches.deinit();
    data.threads.deinit();
    handle.allocator.destroy(data);
    stream.release = null;
    handle.streamReleased();
}
