//! The Arrow writer entry points of the three surfaces, after the handle is found.

const err = @import("../c/error.zig");
const metadata = @import("metadata.zig");
const arrow = @import("../../core/arrow.zig");
const arrow_batch = @import("../../core/arrow_batch.zig");
const format = @import("../../core/format.zig");
const safe = @import("../../core/safe.zig");
const WriterHandle = @import("handles.zig").WriterHandle;

const ArrowSchema = arrow.ArrowSchema;
const ArrowArray = arrow.ArrowArray;
const ZP_OK = err.ZP_OK;

const refused_msg = "the output refused an earlier write";

pub fn setSchema(handle: *WriterHandle, schema: ?*const ArrowSchema) c_int {
    const s = schema orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    handle.err_ctx.setOk();
    if (handle.outputRefused()) return handle.err_ctx.fail(err.ZP_ERROR_INVALID_STATE, refused_msg);
    handle.setSchema(s) catch |e| return handle.err_ctx.failWith(e);
    return ZP_OK;
}

pub fn setColumnCodec(handle: *WriterHandle, col_index: c_int, codec: c_int) c_int {
    handle.err_ctx.setOk();

    const defs = handle.column_defs orelse return handle.err_ctx.fail(err.ZP_ERROR_INVALID_STATE, "schema not set");
    const idx = metadata.toIndex(&handle.err_ctx, col_index, "negative column index", "column index out of range") orelse
        return handle.err_ctx.code;
    if (idx >= defs.len) {
        return handle.err_ctx.failFmt(err.ZP_ERROR_INVALID_ARGUMENT, "column index {d} >= {d}", .{ idx, defs.len });
    }
    defs[idx].codec = format.CompressionCodec.fromInt(codec) catch
        return handle.err_ctx.failFmt(err.ZP_ERROR_INVALID_ARGUMENT, "invalid codec value {d}", .{codec});
    return ZP_OK;
}

pub fn setRowGroupSize(handle: *WriterHandle, size_bytes: i64) c_int {
    handle.err_ctx.setOk();
    if (size_bytes <= 0) return handle.err_ctx.fail(err.ZP_ERROR_INVALID_ARGUMENT, "row group size must be positive");
    return ZP_OK;
}

pub fn writeRowGroup(handle: *WriterHandle, batch: ?*const ArrowArray, schema: ?*const ArrowSchema) c_int {
    const b = batch orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const s = schema orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    handle.err_ctx.setOk();

    if (handle.outputRefused()) return handle.err_ctx.fail(err.ZP_ERROR_INVALID_STATE, refused_msg);
    const w = handle.writer() orelse return handle.err_ctx.fail(err.ZP_ERROR_INVALID_STATE, "schema not set");

    arrow_batch.writeRowGroupFromBatch(w, handle.allocator, b, s) catch |e|
        return handle.err_ctx.failIn("writing the row group", e);
    return ZP_OK;
}

/// `len_out` points to the surface's length type.
pub fn getBuffer(handle: *WriterHandle, data_out: ?*[*]const u8, len_out: anytype, comptime not_memory_msg: []const u8) c_int {
    const d_out = data_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const l_out = len_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    handle.err_ctx.setOk();

    switch (handle.backend) {
        .buffer => |bt| {
            const w = bt.written();
            d_out.* = w.ptr;
            l_out.* = safe.castTo(@TypeOf(l_out.*), w.len) catch
                return handle.err_ctx.fail(err.ZP_ERROR_INVALID_DATA, "buffer too large for u32");
            return ZP_OK;
        },
        .external => return handle.err_ctx.fail(err.ZP_ERROR_INVALID_STATE, not_memory_msg),
    }
}

pub fn close(handle: *WriterHandle) c_int {
    handle.err_ctx.setOk();
    if (handle.outputRefused()) return handle.err_ctx.fail(err.ZP_ERROR_INVALID_STATE, refused_msg);
    handle.close() catch |e| return handle.err_ctx.failWith(e);
    return ZP_OK;
}
