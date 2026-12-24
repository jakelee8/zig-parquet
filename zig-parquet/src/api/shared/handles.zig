//! The handles behind the C ABI, WASI and freestanding WASM APIs. A handle owns all that its
//! reads or writes need, and frees it on close. Each surface makes the inputs and outputs of
//! its own transport (`api/c/handles.zig`, `api/wasm/handles.zig`).

const std = @import("std");
const builtin = @import("builtin");
const ErrorContext = @import("../c/error.zig").ErrorContext;
const err = @import("../c/error.zig");

const handle_helpers = @import("handle_helpers.zig");
const safe = @import("../../core/safe.zig");
const format = @import("../../core/format.zig");
const arrow = @import("../../core/arrow.zig");
const arrow_batch = @import("../../core/arrow_batch.zig");
const seekable_reader = @import("../../core/seekable_reader.zig");
const parquet_reader = @import("../../core/parquet_reader.zig");
const write_target = @import("../../core/write_target.zig");
const core_writer = @import("../../core/writer.zig");
const column_def_mod = @import("../../core/column_def.zig");
const core_dynamic = @import("../../core/dynamic_reader.zig");
const dynamic_writer_mod = @import("../../core/dynamic_writer.zig");
const schema_mod = @import("../../core/schema.zig");
const value_mod = @import("../../core/value.zig");

const BufferReader = @import("../../io/buffer_reader.zig").BufferReader;
const BufferTarget = @import("../../io/buffer_target.zig").BufferTarget;

const SeekableReader = seekable_reader.SeekableReader;
const WriteTarget = write_target.WriteTarget;
const BackendCleanup = parquet_reader.BackendCleanup;
const ArrowSchema = arrow.ArrowSchema;
const Writer = core_writer.Writer;
const ColumnDef = column_def_mod.ColumnDef;
const Value = value_mod.Value;
const SchemaNode = schema_mod.SchemaNode;
pub const DynamicWriter = dynamic_writer_mod.DynamicWriter;
pub const TypeInfo = dynamic_writer_mod.TypeInfo;

const Allocator = std.mem.Allocator;

/// Backing allocator of the handles (readers, writers, row readers and row writers) and of the
/// data they hold and return. `page_allocator` maps memory from the OS for each allocation:
/// reading all columns of a 10-million-row file makes 17,000 to 25,000 allocations, and with it
/// the C stream took 194-197 ms against 150-159 ms through the Zig API with `smp_allocator`.
/// `smp_allocator` needs a multi-threaded build, and WASM builds use `page_allocator`.
pub const backing_allocator = if (builtin.cpu.arch.isWasm() or builtin.single_threaded)
    std.heap.page_allocator
else
    std.heap.smp_allocator;

/// The handle behind an opaque pointer of the C ABI or WASI API.
pub fn castHandle(comptime T: type, ptr: ?*anyopaque) ?*T {
    return if (ptr) |p| @ptrCast(@alignCast(p)) else null;
}

// ============================================================================
// Inputs and outputs
// ============================================================================

/// The cleanup of a backend that holds nothing but its own allocation.
pub fn destroyOnly(ptr: anytype) BackendCleanup {
    const Ptr = @TypeOf(ptr);
    return .{
        .ptr = @ptrCast(ptr),
        .deinit_fn = &struct {
            fn deinit(p: *anyopaque, allocator: Allocator) void {
                allocator.destroy(@as(Ptr, @ptrCast(@alignCast(p))));
            }
        }.deinit,
    };
}

/// A random-access input and the cleanup of what backs it.
pub const Source = struct {
    reader: SeekableReader,
    cleanup: BackendCleanup,

    pub fn deinit(self: Source) void {
        self.cleanup.deinit_fn(self.cleanup.ptr, backing_allocator);
    }
};

/// Reads `data`, which must outlive the source.
pub fn memorySource(data: [*]const u8, len: usize) error{OutOfMemory}!Source {
    const br = try backing_allocator.create(BufferReader);
    br.* = BufferReader.init(data[0..len]);
    return .{ .reader = br.reader(), .cleanup = destroyOnly(br) };
}

/// The output of a writer. `zp_writer_get_buffer` reads `buffer`.
pub const Backend = union(enum) {
    buffer: *BufferTarget,
    /// A callback or file target.
    external: struct {
        target: WriteTarget,
        cleanup: BackendCleanup,
    },

    pub fn memory() error{OutOfMemory}!Backend {
        const bt = try backing_allocator.create(BufferTarget);
        bt.* = BufferTarget.init(backing_allocator);
        return .{ .buffer = bt };
    }

    pub fn target(self: Backend) WriteTarget {
        return switch (self) {
            .buffer => |bt| bt.target(),
            .external => |e| e.target,
        };
    }

    pub fn deinit(self: Backend) void {
        switch (self) {
            .buffer => |bt| {
                bt.deinit();
                backing_allocator.destroy(bt);
            },
            .external => |e| e.cleanup.deinit_fn(e.cleanup.ptr, backing_allocator),
        }
    }
};

// ============================================================================
// Reader Handle
// ============================================================================

pub const ReaderHandle = struct {
    allocator: Allocator,
    source: SeekableReader,
    metadata: format.FileMetaData,
    /// Holds the footer and `metadata` (`parquet_reader.FooterInfo.arena`).
    footer_arena: std.heap.ArenaAllocator,
    cleanup: BackendCleanup,
    err_ctx: ErrorContext = .{},

    /// Streams open on this reader. They hold a pointer to it, so `requestClose` with streams
    /// open frees the handle when the last one is released instead of at once.
    open_streams: usize = 0,
    close_requested: bool = false,

    /// The handle of the file whose footer `info` was read from `source`. It takes both.
    pub fn init(source: Source, info: parquet_reader.FooterInfo) ReaderHandle {
        return .{
            .allocator = backing_allocator,
            .source = source.reader,
            .metadata = info.metadata,
            .footer_arena = info.arena,
            .cleanup = source.cleanup,
        };
    }

    /// Frees the handle now, or, while streams are open, when the last is released.
    pub fn requestClose(self: *ReaderHandle) void {
        if (self.open_streams > 0) {
            self.close_requested = true;
            return;
        }
        self.close();
    }

    pub fn streamOpened(self: *ReaderHandle) void {
        self.open_streams += 1;
    }

    /// Called after a stream's own memory is freed; may free the handle.
    pub fn streamReleased(self: *ReaderHandle) void {
        self.open_streams -= 1;
        if (self.open_streams == 0 and self.close_requested) self.close();
    }

    pub fn close(self: *ReaderHandle) void {
        const allocator = self.allocator;
        self.footer_arena.deinit();
        self.cleanup.deinit_fn(self.cleanup.ptr, allocator);
        allocator.destroy(self);
    }
};

// ============================================================================
// Writer Handle
// ============================================================================

pub const WriterHandle = struct {
    allocator: Allocator,
    state: union(enum) {
        no_schema,
        /// The output refused the magic. Another Writer would count its offsets from 0, so the
        /// handle takes none.
        refused,
        open: *Writer,
    } = .no_schema,
    backend: Backend,
    column_defs: ?[]ColumnDef = null,
    err_ctx: ErrorContext = .{},

    pub fn openMemory() !*WriterHandle {
        return create(try .memory());
    }

    /// Takes `backend`, and frees it on failure.
    pub fn create(backend: Backend) error{OutOfMemory}!*WriterHandle {
        errdefer backend.deinit();
        const handle = try backing_allocator.create(WriterHandle);
        handle.* = .{ .allocator = backing_allocator, .backend = backend };
        return handle;
    }

    /// The Arrow writer, once a schema is set.
    pub fn writer(self: *const WriterHandle) ?*Writer {
        return switch (self.state) {
            .open => |w| w,
            .no_schema, .refused => null,
        };
    }

    /// Whether the output refused a write, which ends the handle. The writer holds that
    /// failure.
    pub fn outputRefused(self: *const WriterHandle) bool {
        return switch (self.state) {
            .no_schema => false,
            .refused => true,
            .open => |w| w.target_writer.failure != null,
        };
    }

    /// Set schema from Arrow and create the internal Writer.
    pub fn setSchema(self: *WriterHandle, schema: *const ArrowSchema) !void {
        if (self.state != .no_schema) return error.InvalidState;

        const allocator = self.allocator;
        const col_defs = try arrow_batch.importSchemaFromArrow(allocator, schema);
        errdefer arrow_batch.freeImportedColumnDefs(allocator, col_defs);
        // importSchemaFromArrow copies the names, so `schema` can be released after this.

        const w = try allocator.create(Writer);
        errdefer allocator.destroy(w);
        w.* = Writer.initWithTarget(allocator, self.backend.target(), col_defs) catch |e| {
            // A file or a callback refuses a write with this error only. A memory buffer that
            // could not grow has taken nothing of the magic, so another Writer can start in it.
            if (e == error.WriteError) self.state = .refused;
            return e;
        };

        self.state = .{ .open = w };
        self.column_defs = col_defs;
    }

    /// Without a schema there is no file to finalize: `error.InvalidState`.
    pub fn close(self: *WriterHandle) !void {
        const w = self.writer() orelse return error.InvalidState;
        try w.close();
    }

    pub fn deinit(self: *WriterHandle) void {
        const allocator = self.allocator;

        if (self.writer()) |w| {
            w.deinit();
            allocator.destroy(w);
        }

        if (self.column_defs) |defs| arrow_batch.freeImportedColumnDefs(allocator, defs);

        self.backend.deinit();
        allocator.destroy(self);
    }
};

// ============================================================================
// Row Reader Handle (cursor-based, non-Arrow)
// ============================================================================

pub const RowReaderHandle = struct {
    allocator: Allocator,
    reader: core_dynamic.DynamicReader,
    current_rows: ?[]value_mod.Row = null,
    cursor: usize = 0,
    col_names: [][:0]u8,
    auto_rg_index: usize = 0,
    err_ctx: ErrorContext = .{},

    pub fn openMemory(data: [*]const u8, len: usize) !*RowReaderHandle {
        return open(try memorySource(data, len));
    }

    /// Takes `source`, and frees it on failure.
    pub fn open(source: Source) !*RowReaderHandle {
        var dr = core_dynamic.DynamicReader.initFromSeekable(backing_allocator, source.reader, .{}) catch |e| {
            source.deinit();
            return e;
        };
        dr._backend_cleanup = source.cleanup;
        errdefer dr.deinit();
        const col_names = try handle_helpers.columnNames(backing_allocator, dr.metadata.schema);
        errdefer handle_helpers.freeColumnNames(backing_allocator, col_names);
        const handle = try backing_allocator.create(RowReaderHandle);
        handle.* = .{ .allocator = backing_allocator, .reader = dr, .col_names = col_names };
        return handle;
    }

    pub fn freeCurrentRows(self: *RowReaderHandle) void {
        if (self.current_rows) |rows| {
            for (rows) |row| row.deinit();
            self.allocator.free(rows);
            self.current_rows = null;
        }
        self.cursor = 0;
    }

    pub fn readRowGroup(self: *RowReaderHandle, rg_index: usize) !void {
        self.freeCurrentRows();
        self.current_rows = try self.reader.readAllRows(rg_index);
        self.cursor = 0;
    }

    pub fn readRowGroupProjected(self: *RowReaderHandle, rg_index: usize, col_indices: []const usize) !void {
        self.freeCurrentRows();
        self.current_rows = try self.reader.readRowsProjected(rg_index, col_indices);
        self.cursor = 0;
    }

    /// Advance cursor. Returns true if a row is available.
    pub fn next(self: *RowReaderHandle) bool {
        const rows = self.current_rows orelse return false;
        if (self.cursor >= rows.len) return false;
        self.cursor += 1;
        return true;
    }

    /// The value of a column in the current row (after a successful next()), or null without
    /// one.
    pub fn currentValue(self: *const RowReaderHandle, col_index: c_int) ?*const Value {
        const rows = self.current_rows orelse return null;
        if (self.cursor == 0 or self.cursor > rows.len) return null;
        const values = rows[self.cursor - 1].values;
        const idx = safe.castTo(usize, col_index) catch return null;
        if (idx >= values.len) return null;
        return &values[idx];
    }

    /// Advance cursor, auto-loading the next row group when needed.
    /// Returns true if a row is available, false when all row groups are exhausted.
    pub fn nextAll(self: *RowReaderHandle) !bool {
        if (self.next()) return true;

        while (self.auto_rg_index < self.reader.metadata.row_groups.len) {
            const rg = self.auto_rg_index;
            self.auto_rg_index += 1;
            try self.readRowGroup(rg);
            if (self.next()) return true;
        }
        return false;
    }

    pub fn close(self: *RowReaderHandle) void {
        self.freeCurrentRows();
        handle_helpers.freeColumnNames(self.allocator, self.col_names);
        self.reader.deinit();
        self.allocator.destroy(self);
    }
};

// ============================================================================
// Row Writer Handle (cursor-based, non-Arrow, multi-row-group)
// Thin wrapper around DynamicWriter.
// ============================================================================

pub fn typeInfoFromZpType(t: c_int) ?TypeInfo {
    return switch (t) {
        err.ZP_TYPE_BOOL => TypeInfo.bool_,
        err.ZP_TYPE_INT32 => TypeInfo.int32,
        err.ZP_TYPE_INT64 => TypeInfo.int64,
        err.ZP_TYPE_FLOAT => TypeInfo.float_,
        err.ZP_TYPE_DOUBLE => TypeInfo.double_,
        err.ZP_TYPE_BYTES => TypeInfo.bytes,
        err.ZP_TYPE_STRING => TypeInfo.string,
        err.ZP_TYPE_DATE => TypeInfo.date,
        err.ZP_TYPE_TIMESTAMP_MILLIS => TypeInfo.timestamp_millis,
        err.ZP_TYPE_TIMESTAMP_MICROS => TypeInfo.timestamp_micros,
        err.ZP_TYPE_TIMESTAMP_NANOS => TypeInfo.timestamp_nanos,
        err.ZP_TYPE_TIME_MILLIS => TypeInfo.time_millis,
        err.ZP_TYPE_TIME_MICROS => TypeInfo.time_micros,
        err.ZP_TYPE_TIME_NANOS => TypeInfo.time_nanos,
        err.ZP_TYPE_INT8 => TypeInfo.int8,
        err.ZP_TYPE_INT16 => TypeInfo.int16,
        err.ZP_TYPE_UINT8 => TypeInfo.uint8,
        err.ZP_TYPE_UINT16 => TypeInfo.uint16,
        err.ZP_TYPE_UINT32 => TypeInfo.uint32,
        err.ZP_TYPE_UINT64 => TypeInfo.uint64,
        err.ZP_TYPE_UUID => TypeInfo.uuid,
        err.ZP_TYPE_JSON => TypeInfo.json,
        err.ZP_TYPE_ENUM => TypeInfo.enum_,
        err.ZP_TYPE_FLOAT16 => TypeInfo.float16,
        err.ZP_TYPE_BSON => TypeInfo.bson,
        err.ZP_TYPE_INTERVAL => TypeInfo.interval,
        err.ZP_TYPE_GEOMETRY => TypeInfo.geometry,
        err.ZP_TYPE_GEOGRAPHY => TypeInfo.geography,
        else => null,
    };
}

pub const RowWriterHandle = struct {
    allocator: Allocator,
    backend: Backend,
    writer: DynamicWriter,
    err_ctx: ErrorContext = .{},

    pub fn openMemory() !*RowWriterHandle {
        return create(try .memory());
    }

    /// Takes `backend`, and frees it on failure.
    pub fn create(backend: Backend) error{OutOfMemory}!*RowWriterHandle {
        errdefer backend.deinit();
        const handle = try backing_allocator.create(RowWriterHandle);
        handle.* = .init(backend);
        return handle;
    }

    pub fn init(backend: Backend) RowWriterHandle {
        return .{
            .allocator = backing_allocator,
            .backend = backend,
            .writer = DynamicWriter.init(backing_allocator, backend.target()),
        };
    }

    // -- Delegated methods --
    // Only the tests of the C ABI use `setInt32`, `beginList`, `endList`, `beginStruct`,
    // `setStructField`, `endStruct` and `appendNestedValue`: the entry points call `writer`.

    pub fn addColumn(self: *RowWriterHandle, name: [*:0]const u8, info: TypeInfo) !void {
        try self.writer.addColumn(std.mem.sliceTo(name, 0), info, .{});
    }

    pub fn addColumnNested(self: *RowWriterHandle, name: [*:0]const u8, node: *const SchemaNode) !void {
        try self.writer.addColumnNested(std.mem.sliceTo(name, 0), node, .{});
    }

    pub fn begin(self: *RowWriterHandle) !void {
        try self.writer.begin();
    }

    pub fn setInt32(self: *RowWriterHandle, col: usize, val: i32) !void {
        try self.writer.setInt32(col, val);
    }

    pub fn beginList(self: *RowWriterHandle, col: usize) !void {
        try self.writer.beginList(col);
    }

    pub fn endList(self: *RowWriterHandle, col: usize) !void {
        try self.writer.endList(col);
    }

    pub fn beginStruct(self: *RowWriterHandle, col: usize) !void {
        try self.writer.beginStruct(col);
    }

    pub fn setStructField(self: *RowWriterHandle, col: usize, field_idx: usize, val: Value) !void {
        try self.writer.setStructField(col, field_idx, val);
    }

    pub fn endStruct(self: *RowWriterHandle, col: usize) !void {
        try self.writer.endStruct(col);
    }

    pub fn appendNestedValue(self: *RowWriterHandle, col: usize, val: Value) !void {
        try self.writer.appendNestedValue(col, val);
    }

    pub fn addRow(self: *RowWriterHandle) !void {
        try self.writer.addRow();
    }

    pub fn flush(self: *RowWriterHandle) !void {
        try self.writer.flush();
    }

    pub fn writerClose(self: *RowWriterHandle) !void {
        try self.writer.close();
    }

    pub fn deinit(self: *RowWriterHandle) void {
        const allocator = self.allocator;
        self.writer.deinit();
        self.backend.deinit();
        allocator.destroy(self);
    }
};
