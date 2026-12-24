//! The WASM APIs' handles: the shared handle types (`api/shared/handles.zig`) and how the WASM
//! APIs open them over their callbacks.
//!
//! Uses io/ adapters directly (CallbackReader/CallbackWriter) instead of C-specific callback
//! adapters that require callconv(.c). All function pointer types use the default calling
//! convention, which is WASM-compatible.

const std = @import("std");
const shared = @import("../shared/handles.zig");
const parquet_reader = @import("../../core/parquet_reader.zig");

const CallbackReader = @import("../../io/callback_reader.zig").CallbackReader;
const CallbackWriter = @import("../../io/callback_writer.zig").CallbackWriter;

const Source = shared.Source;
const Backend = shared.Backend;

pub const ReaderHandle = shared.ReaderHandle;
pub const WriterHandle = shared.WriterHandle;
pub const RowReaderHandle = shared.RowReaderHandle;
pub const RowWriterHandle = shared.RowWriterHandle;

const backing_allocator = shared.backing_allocator;

// ============================================================================
// Callback readers and writers with their context
// ============================================================================

/// A callback reader that owns the context its callbacks take.
const OwnedReader = struct {
    callback: CallbackReader,
    destroy_ctx: *const fn (*anyopaque) void,

    /// `ctx` is a struct with `readAt` and `size`.
    fn create(ctx: anytype) error{OutOfMemory}!*OwnedReader {
        const Ctx = @TypeOf(ctx);
        const owned_ctx = try createCopy(ctx);
        errdefer backing_allocator.destroy(owned_ctx);
        return createCopy(OwnedReader{
            .callback = .{ .ctx = owned_ctx, .read_at_fn = Ctx.readAt, .size_fn = Ctx.size },
            .destroy_ctx = destroyFn(Ctx),
        });
    }

    fn cleanup(ptr: *anyopaque, _: std.mem.Allocator) void {
        const self: *OwnedReader = @ptrCast(@alignCast(ptr));
        self.destroy_ctx(self.callback.ctx);
        backing_allocator.destroy(self);
    }
};

/// A callback writer that owns the context its callbacks take.
const OwnedWriter = struct {
    callback: CallbackWriter,
    destroy_ctx: *const fn (*anyopaque) void,

    /// `ctx` is a struct with `write` and `close`.
    fn create(ctx: anytype) error{OutOfMemory}!*OwnedWriter {
        const Ctx = @TypeOf(ctx);
        const owned_ctx = try createCopy(ctx);
        errdefer backing_allocator.destroy(owned_ctx);
        return createCopy(OwnedWriter{
            .callback = .{ .ctx = owned_ctx, .write_fn = Ctx.write, .close_fn = Ctx.close },
            .destroy_ctx = destroyFn(Ctx),
        });
    }

    fn cleanup(ptr: *anyopaque, _: std.mem.Allocator) void {
        const self: *OwnedWriter = @ptrCast(@alignCast(ptr));
        self.destroy_ctx(self.callback.ctx);
        backing_allocator.destroy(self);
    }
};

fn createCopy(value: anytype) error{OutOfMemory}!*@TypeOf(value) {
    const ptr = try backing_allocator.create(@TypeOf(value));
    ptr.* = value;
    return ptr;
}

fn destroyFn(comptime T: type) *const fn (*anyopaque) void {
    return struct {
        fn destroy(ptr: *anyopaque) void {
            backing_allocator.destroy(@as(*T, @ptrCast(@alignCast(ptr))));
        }
    }.destroy;
}

/// Reads through a copy of `ctx`, a struct with `readAt` and `size`.
fn callbackSource(ctx: anytype) error{OutOfMemory}!Source {
    const owned = try OwnedReader.create(ctx);
    return .{ .reader = owned.callback.reader(), .cleanup = .{ .ptr = @ptrCast(owned), .deinit_fn = &OwnedReader.cleanup } };
}

/// Writes through a copy of `ctx`, a struct with `write` and `close`.
fn callbackBackend(ctx: anytype) error{OutOfMemory}!Backend {
    const owned = try OwnedWriter.create(ctx);
    return .{ .external = .{
        .target = owned.callback.target(),
        .cleanup = .{ .ptr = @ptrCast(owned), .deinit_fn = &OwnedWriter.cleanup },
    } };
}

// ============================================================================
// Open
// ============================================================================

pub fn openMemoryReader(data: [*]const u8, len: usize) !*ReaderHandle {
    return openReader(try shared.memorySource(data, len));
}

pub fn openCallbackReader(ctx: anytype) !*ReaderHandle {
    return openReader(try callbackSource(ctx));
}

/// Takes `source`, and frees it on failure. The handle is allocated after the footer is read, so
/// a bad footer is reported before a failed allocation of the handle.
fn openReader(source: Source) !*ReaderHandle {
    errdefer source.deinit();
    const info = try parquet_reader.parseFooter(backing_allocator, source.reader);
    errdefer info.arena.deinit();
    const handle = try backing_allocator.create(ReaderHandle);
    handle.* = .init(source, info);
    return handle;
}

pub fn openCallbackRowReader(ctx: anytype) !*RowReaderHandle {
    return RowReaderHandle.open(try callbackSource(ctx));
}

pub fn openCallbackWriter(ctx: anytype) !*WriterHandle {
    return WriterHandle.create(try callbackBackend(ctx));
}

pub fn openCallbackRowWriter(ctx: anytype) !*RowWriterHandle {
    return RowWriterHandle.create(try callbackBackend(ctx));
}
