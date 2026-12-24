//! The C ABI's handles: the shared handle types (`api/shared/handles.zig`) and how the C ABI
//! opens them over its callbacks and over files.

const std = @import("std");
const shared = @import("../shared/handles.zig");

const seekable_reader = @import("../../core/seekable_reader.zig");
const parquet_reader = @import("../../core/parquet_reader.zig");
const write_target = @import("../../core/write_target.zig");

const FileReader = @import("../../io/file_reader.zig").FileReader;
const FileTarget = @import("../../io/file_target.zig").FileTarget;

const SeekableReader = seekable_reader.SeekableReader;
const WriteTarget = write_target.WriteTarget;
const Source = shared.Source;
const Backend = shared.Backend;

pub const ReaderHandle = shared.ReaderHandle;
pub const WriterHandle = shared.WriterHandle;
pub const RowReaderHandle = shared.RowReaderHandle;
pub const RowWriterHandle = shared.RowWriterHandle;
pub const TypeInfo = shared.TypeInfo;

const Allocator = std.mem.Allocator;
const backing_allocator = shared.backing_allocator;

/// Lazily-initialized blocking I/O backend for file operations.
var c_io_threaded: ?std.Io.Threaded = null;
/// Guards the initialization of `c_io_threaded`: separate handles may be opened from
/// several threads at once.
var c_io_lock: std.atomic.Mutex = .unlocked;
fn cIo() std.Io {
    while (!c_io_lock.tryLock()) std.atomic.spinLoopHint();
    defer c_io_lock.unlock();
    if (c_io_threaded == null) {
        c_io_threaded = .init(backing_allocator, .{});
    }
    return c_io_threaded.?.io();
}

/// Thunk adapter bridging C callback signatures to Zig's SeekableReader interface.
///
/// C callbacks use `int` return for error codes and out-params for results.
/// Zig's SeekableReader expects `Error!usize` returns. This struct wraps
/// the C function pointers and translates at the boundary.
pub const CCallbackAdapter = struct {
    user_ctx: ?*anyopaque,
    c_read_at: *const fn (?*anyopaque, u64, [*]u8, usize, *usize) callconv(.c) c_int,
    c_size: *const fn (?*anyopaque) callconv(.c) u64,

    const vtable = SeekableReader.VTable{
        .readAt = thunkReadAt,
        .size = thunkSize,
    };

    fn thunkReadAt(ptr: *anyopaque, offset: u64, buf: []u8) SeekableReader.Error!usize {
        const self: *CCallbackAdapter = @ptrCast(@alignCast(ptr));
        var bytes_read: usize = 0;
        const rc = self.c_read_at(self.user_ctx, offset, buf.ptr, buf.len, &bytes_read);
        // A callback that says more than `buf` holds would have the reader read past it.
        if (rc != 0 or bytes_read > buf.len) return error.InputOutput;
        return bytes_read;
    }

    fn thunkSize(ptr: *anyopaque) u64 {
        const self: *CCallbackAdapter = @ptrCast(@alignCast(ptr));
        return self.c_size(self.user_ctx);
    }

    pub fn reader(self: *CCallbackAdapter) SeekableReader {
        return .{ .ptr = @ptrCast(self), .vtable = &vtable };
    }
};

/// Thunk adapter bridging C write callback signatures to Zig's WriteTarget interface.
pub const CWriteCallbackAdapter = struct {
    user_ctx: ?*anyopaque,
    c_write: *const fn (?*anyopaque, [*]const u8, usize) callconv(.c) c_int,
    c_close: ?*const fn (?*anyopaque) callconv(.c) c_int,

    const vtable = WriteTarget.VTable{
        .write = thunkWrite,
        .close = thunkClose,
    };

    fn thunkWrite(ptr: *anyopaque, data: []const u8) write_target.WriteError!void {
        const self: *CWriteCallbackAdapter = @ptrCast(@alignCast(ptr));
        const rc = self.c_write(self.user_ctx, data.ptr, data.len);
        if (rc != 0) return error.WriteError;
    }

    fn thunkClose(ptr: *anyopaque) write_target.WriteError!void {
        const self: *CWriteCallbackAdapter = @ptrCast(@alignCast(ptr));
        if (self.c_close) |close_fn| {
            const rc = close_fn(self.user_ctx);
            if (rc != 0) return error.WriteError;
        }
    }

    pub fn target(self: *CWriteCallbackAdapter) WriteTarget {
        return .{ .ptr = @ptrCast(self), .vtable = &vtable };
    }
};

// ============================================================================
// Inputs and outputs
// ============================================================================

fn callbackSource(
    ctx: ?*anyopaque,
    read_at_fn: *const fn (?*anyopaque, u64, [*]u8, usize, *usize) callconv(.c) c_int,
    size_fn: *const fn (?*anyopaque) callconv(.c) u64,
) error{OutOfMemory}!Source {
    const adapter = try backing_allocator.create(CCallbackAdapter);
    adapter.* = .{ .user_ctx = ctx, .c_read_at = read_at_fn, .c_size = size_fn };
    return .{ .reader = adapter.reader(), .cleanup = shared.destroyOnly(adapter) };
}

fn callbackBackend(
    ctx: ?*anyopaque,
    write_fn: *const fn (?*anyopaque, [*]const u8, usize) callconv(.c) c_int,
    close_fn: ?*const fn (?*anyopaque) callconv(.c) c_int,
) error{OutOfMemory}!Backend {
    const adapter = try backing_allocator.create(CWriteCallbackAdapter);
    adapter.* = .{ .user_ctx = ctx, .c_write = write_fn, .c_close = close_fn };
    return .{ .external = .{ .target = adapter.target(), .cleanup = shared.destroyOnly(adapter) } };
}

/// Opens `path` into `fr`, which the returned source frees. On failure the caller still owns
/// `fr`.
fn openFileSource(fr: *FileReader, path: [*:0]const u8) !Source {
    const io = cIo();
    const file = std.Io.Dir.cwd().openFile(io, std.mem.span(path), .{}) catch return error.InputOutput;
    errdefer file.close(io);
    fr.* = try FileReader.init(file, io);
    return .{ .reader = fr.reader(), .cleanup = .{ .ptr = @ptrCast(fr), .deinit_fn = &closeFileReader } };
}

fn closeFileReader(ptr: *anyopaque, allocator: Allocator) void {
    const fr: *FileReader = @ptrCast(@alignCast(ptr));
    fr.file.close(fr.io);
    allocator.destroy(fr);
}

/// Creates or truncates `path` into `ft`, which the returned backend frees. On failure the
/// caller still owns `ft`.
fn createFileBackend(ft: *FileTarget, path: [*:0]const u8) error{InputOutput}!Backend {
    const io = cIo();
    const file = std.Io.Dir.cwd().createFile(io, std.mem.span(path), .{}) catch return error.InputOutput;
    ft.* = FileTarget.init(file, io);
    return .{ .external = .{ .target = ft.target(), .cleanup = .{ .ptr = @ptrCast(ft), .deinit_fn = &closeFileTarget } } };
}

fn closeFileTarget(ptr: *anyopaque, allocator: Allocator) void {
    const ft: *FileTarget = @ptrCast(@alignCast(ptr));
    ft.file.close(ft.io);
    allocator.destroy(ft);
}

// ============================================================================
// Readers
// ============================================================================

pub fn openMemoryReader(data: [*]const u8, len: usize) !*ReaderHandle {
    return openReader(try shared.memorySource(data, len));
}

pub fn openCallbackReader(
    ctx: ?*anyopaque,
    read_at_fn: *const fn (?*anyopaque, u64, [*]u8, usize, *usize) callconv(.c) c_int,
    size_fn: *const fn (?*anyopaque) callconv(.c) u64,
) !*ReaderHandle {
    return openReader(try callbackSource(ctx, read_at_fn, size_fn));
}

/// Takes `source`, and frees it on failure. The handle is allocated before the footer is read,
/// so a failed allocation of the handle is reported before a bad footer.
fn openReader(source: Source) !*ReaderHandle {
    errdefer source.deinit();
    const handle = try backing_allocator.create(ReaderHandle);
    errdefer backing_allocator.destroy(handle);
    // The footer is the last thing an open does, so its arena cannot leak.
    handle.* = .init(source, try parquet_reader.parseFooter(backing_allocator, source.reader));
    return handle;
}

pub fn openFileReader(path: [*:0]const u8) !*ReaderHandle {
    const fr = try backing_allocator.create(FileReader);
    errdefer backing_allocator.destroy(fr);

    const handle = try backing_allocator.create(ReaderHandle);
    errdefer backing_allocator.destroy(handle);

    const source = try openFileSource(fr, path);
    errdefer fr.file.close(fr.io);
    handle.* = .init(source, try parquet_reader.parseFooter(backing_allocator, source.reader));
    return handle;
}

pub fn openCallbackRowReader(
    ctx: ?*anyopaque,
    read_at_fn: *const fn (?*anyopaque, u64, [*]u8, usize, *usize) callconv(.c) c_int,
    size_fn: *const fn (?*anyopaque) callconv(.c) u64,
) !*RowReaderHandle {
    return RowReaderHandle.open(try callbackSource(ctx, read_at_fn, size_fn));
}

pub fn openFileRowReader(path: [*:0]const u8) !*RowReaderHandle {
    const fr = try backing_allocator.create(FileReader);
    const source = openFileSource(fr, path) catch |e| {
        backing_allocator.destroy(fr);
        return e;
    };
    return RowReaderHandle.open(source);
}

// ============================================================================
// Writers
// ============================================================================

pub fn openCallbackWriter(
    ctx: ?*anyopaque,
    write_fn: *const fn (?*anyopaque, [*]const u8, usize) callconv(.c) c_int,
    close_fn: ?*const fn (?*anyopaque) callconv(.c) c_int,
) !*WriterHandle {
    return WriterHandle.create(try callbackBackend(ctx, write_fn, close_fn));
}

pub fn openCallbackRowWriter(
    ctx: ?*anyopaque,
    write_fn: *const fn (?*anyopaque, [*]const u8, usize) callconv(.c) c_int,
    close_fn: ?*const fn (?*anyopaque) callconv(.c) c_int,
) !*RowWriterHandle {
    return RowWriterHandle.create(try callbackBackend(ctx, write_fn, close_fn));
}

pub fn openFileWriter(path: [*:0]const u8) !*WriterHandle {
    const ft = try backing_allocator.create(FileTarget);
    errdefer backing_allocator.destroy(ft);

    const handle = try backing_allocator.create(WriterHandle);
    errdefer backing_allocator.destroy(handle);

    // Last, so that a failed open leaves no descriptor behind and the file as it was.
    handle.* = .{ .allocator = backing_allocator, .backend = try createFileBackend(ft, path) };
    return handle;
}

pub fn openFileRowWriter(path: [*:0]const u8) !*RowWriterHandle {
    const ft = try backing_allocator.create(FileTarget);
    errdefer backing_allocator.destroy(ft);

    const handle = try backing_allocator.create(RowWriterHandle);
    errdefer backing_allocator.destroy(handle);

    handle.* = .init(try createFileBackend(ft, path));
    return handle;
}
