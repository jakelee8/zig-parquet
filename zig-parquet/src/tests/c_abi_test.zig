//! C ABI integration tests.
//!
//! Exercises the C ABI reader/writer functions from Zig, verifying:
//! - Open from memory, read schema, read row groups, close
//! - Write round-trip (write via C ABI, read back, verify)
//! - Error codes for invalid input
//! - Handle-state-after-error semantics

const std = @import("std");
const build_options = @import("build_options");
const parquet = @import("../lib.zig");

const c_err = parquet.c_api.err;
const c_reader = parquet.c_api.reader;
const c_writer = parquet.c_api.writer;
const c_handles = parquet.c_api.handles;

const ArrowSchema = parquet.ArrowSchema;
const ArrowArray = parquet.ArrowArray;

// ============================================================================
// Helpers
// ============================================================================

fn expectOk(rc: c_int) !void {
    try std.testing.expectEqual(c_err.ZP_OK, rc);
}

/// A reader handle over `data`, for `zp_reader_close`.
fn openReader(data: []const u8) !?*anyopaque {
    var handle: ?*anyopaque = null;
    try expectOk(c_reader.zp_reader_open_memory(data.ptr, data.len, &handle));
    return handle;
}

/// A row reader handle over `data`, for `zp_row_reader_close`.
fn openRowReader(data: []const u8) !?*anyopaque {
    var handle: ?*anyopaque = null;
    try expectOk(parquet.c_api.row_reader.zp_row_reader_open_memory(data.ptr, data.len, &handle));
    return handle;
}

/// Flushes and closes a row writer over memory, frees it, and returns a copy of its file,
/// which `std.testing.allocator` owns.
fn finishRowWriter(handle: ?*anyopaque) ![]u8 {
    const row_writer = parquet.c_api.row_writer;
    try expectOk(row_writer.zp_row_writer_flush(handle));
    try expectOk(row_writer.zp_row_writer_close(handle));
    var data: [*]const u8 = undefined;
    var len: usize = 0;
    try expectOk(row_writer.zp_row_writer_get_buffer(handle, &data, &len));
    try std.testing.expect(len > 0);
    const written = try std.testing.allocator.dupe(u8, data[0..len]);
    row_writer.zp_row_writer_free(handle);
    return written;
}

fn expectValueBytes(expected: []const u8, value: ?*const anyopaque) !void {
    var data: [*]const u8 = undefined;
    var len: usize = 0;
    try expectOk(parquet.c_api.row_reader.zp_value_get_bytes(value, &data, &len));
    try std.testing.expectEqualStrings(expected, data[0..len]);
}

/// Create a simple 2-column Parquet buffer using the Zig API.
/// Columns: "id" (int32), "name" (byte_array/string).
fn createTestParquetBuffer(allocator: std.mem.Allocator) ![]u8 {
    const columns = [_]parquet.ColumnDef{
        .{ .name = "id", .type_ = .int32, .optional = false },
        parquet.ColumnDef.string("name", true),
    };

    var writer = try parquet.writeToBuffer(allocator, &columns);
    defer writer.deinit();

    const ids = [_]i32{ 1, 2, 3, 4, 5 };
    try writer.writeColumn(i32, 0, &ids);

    const names = [_]parquet.Optional([]const u8){
        .{ .value = "alice" },
        .{ .value = "bob" },
        .{ .value = "charlie" },
        .null_value,
        .{ .value = "eve" },
    };
    try writer.writeColumnOptional([]const u8, 1, &names);
    try writer.close();
    return try writer.toOwnedSlice();
}

// ============================================================================
// Reader tests
// ============================================================================

test "C ABI: open from memory and get schema" {
    const allocator = std.testing.allocator;
    const buf = try createTestParquetBuffer(allocator);
    defer allocator.free(buf);

    var handle: ?*anyopaque = null;
    const rc = c_reader.zp_reader_open_memory(buf.ptr, buf.len, &handle);
    try expectOk(rc);
    try std.testing.expect(handle != null);
    defer c_reader.zp_reader_close(handle);

    // Row group count (output-parameter pattern)
    var num_rg: c_int = 0;
    try expectOk(c_reader.zp_reader_get_num_row_groups(handle, &num_rg));
    try std.testing.expectEqual(@as(c_int, 1), num_rg);

    // Schema
    var schema: ArrowSchema = undefined;
    const src = c_reader.zp_reader_get_schema(handle, &schema);
    try expectOk(src);
    defer schema.doRelease();

    try std.testing.expectEqual(@as(i64, 2), schema.n_children);
    const fmt = std.mem.sliceTo(schema.format, 0);
    try std.testing.expectEqualStrings("+s", fmt);

    // Check child names
    const children: [*]*ArrowSchema = schema.children.?;
    const name0 = std.mem.sliceTo(children[0].name.?, 0);
    try std.testing.expectEqualStrings("id", name0);
    const name1 = std.mem.sliceTo(children[1].name.?, 0);
    try std.testing.expectEqualStrings("name", name1);
}

test "C ABI: read row group as arrow" {
    const allocator = std.testing.allocator;
    const buf = try createTestParquetBuffer(allocator);
    defer allocator.free(buf);

    const handle = try openReader(buf);
    defer c_reader.zp_reader_close(handle);

    var arr: ArrowArray = undefined;
    var schema: ArrowSchema = undefined;
    const rc = c_reader.zp_reader_read_row_group(handle, 0, null, 0, &arr, &schema);
    try expectOk(rc);
    defer arr.doRelease();
    defer schema.doRelease();

    // Top-level struct has 2 children (one per column)
    try std.testing.expectEqual(@as(i64, 2), arr.n_children);
    try std.testing.expectEqual(@as(i64, 5), arr.length);

    // Verify int32 column values
    const id_arr: *ArrowArray = arr.children.?[0];
    try std.testing.expectEqual(@as(i64, 5), id_arr.length);
    const id_data: [*]const i32 = @ptrCast(@alignCast(id_arr.buffers[1].?));
    try std.testing.expectEqual(@as(i32, 1), id_data[0]);
    try std.testing.expectEqual(@as(i32, 5), id_data[4]);
}

test "C ABI: read specific columns" {
    const allocator = std.testing.allocator;
    const buf = try createTestParquetBuffer(allocator);
    defer allocator.free(buf);

    const handle = try openReader(buf);
    defer c_reader.zp_reader_close(handle);

    // Read only column 0 (id)
    const cols = [_]c_int{0};
    var arr: ArrowArray = undefined;
    var schema: ArrowSchema = undefined;
    const rc = c_reader.zp_reader_read_row_group(handle, 0, &cols, 1, &arr, &schema);
    try expectOk(rc);
    defer arr.doRelease();
    defer schema.doRelease();

    try std.testing.expectEqual(@as(i64, 1), arr.n_children);
    try std.testing.expectEqual(@as(i64, 1), schema.n_children);
    try std.testing.expectEqualStrings("id", std.mem.span(schema.children.?[0].name.?));
}

// ============================================================================
// Writer tests
// ============================================================================

test "C ABI: write and read round-trip" {
    const allocator = std.testing.allocator;

    // 1. Create source data using the Zig API
    const src_buf = try createTestParquetBuffer(allocator);
    defer allocator.free(src_buf);

    // 2. Read source data as Arrow using the Zig batch API
    var src_reader = try parquet.openBufferDynamic(allocator, src_buf, .{});
    defer src_reader.deinit();
    var read_result = try src_reader.readColumns(0, .{});
    defer read_result.deinit();

    // 3. Write via C ABI writer
    var w_handle: ?*anyopaque = null;
    try expectOk(c_writer.zp_writer_open_memory(&w_handle));

    // Set schema
    const set_rc = c_writer.zp_writer_set_schema(w_handle, &read_result.schema);
    try expectOk(set_rc);

    // Build a struct batch from the column arrays
    // We need to create a wrapper struct ArrowArray for the batch
    const num_cols = read_result.arrays.len;
    var child_ptrs = try allocator.alloc(*ArrowArray, num_cols);
    defer allocator.free(child_ptrs);
    for (read_result.arrays, 0..) |*a, i| {
        child_ptrs[i] = a;
    }
    var null_buf: [1]?*anyopaque = .{null};
    var batch_arr = ArrowArray{
        .length = read_result.arrays[0].length,
        .null_count = 0,
        .offset = 0,
        .n_buffers = 1,
        .n_children = @intCast(num_cols),
        .buffers = &null_buf,
        .children = @ptrCast(child_ptrs.ptr),
        .dictionary = null,
        .release = null,
        .private_data = null,
    };

    const write_rc = c_writer.zp_writer_write_row_group(w_handle, &batch_arr, &read_result.schema);
    try expectOk(write_rc);

    // Close finalizes footer
    try expectOk(c_writer.zp_writer_close(w_handle));

    // Get buffer after close (data is complete now)
    var out_data: [*]const u8 = undefined;
    var out_len: usize = 0;
    try expectOk(c_writer.zp_writer_get_buffer(w_handle, &out_data, &out_len));
    try std.testing.expect(out_len > 0);

    // Copy buffer before free
    const written = try allocator.dupe(u8, out_data[0..out_len]);
    defer allocator.free(written);

    // Free handle resources
    c_writer.zp_writer_free(w_handle);

    // 4. Read back via C ABI reader and verify
    const r_handle = try openReader(written);
    defer c_reader.zp_reader_close(r_handle);

    var rg_count: c_int = 0;
    try expectOk(c_reader.zp_reader_get_num_row_groups(r_handle, &rg_count));
    try std.testing.expectEqual(@as(c_int, 1), rg_count);

    var result_arr: ArrowArray = undefined;
    var result_schema: ArrowSchema = undefined;
    try expectOk(c_reader.zp_reader_read_row_group(r_handle, 0, null, 0, &result_arr, &result_schema));
    defer result_arr.doRelease();
    defer result_schema.doRelease();

    try std.testing.expectEqual(@as(i64, 5), result_arr.length);
    try std.testing.expectEqual(@as(i64, 2), result_arr.n_children);

    // Verify int32 values survived round-trip
    const id_arr: *ArrowArray = result_arr.children.?[0];
    const id_data: [*]const i32 = @ptrCast(@alignCast(id_arr.buffers[1].?));
    try std.testing.expectEqual(@as(i32, 1), id_data[0]);
    try std.testing.expectEqual(@as(i32, 2), id_data[1]);
    try std.testing.expectEqual(@as(i32, 3), id_data[2]);
    try std.testing.expectEqual(@as(i32, 4), id_data[3]);
    try std.testing.expectEqual(@as(i32, 5), id_data[4]);
}

// ============================================================================
// Error handling tests
// ============================================================================

test "C ABI: open memory refuses bad magic and null pointers" {
    const bad_data = "This is not a parquet file at all!";
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(c_err.ZP_ERROR_NOT_PARQUET, c_reader.zp_reader_open_memory(bad_data.ptr, bad_data.len, &handle));
    try std.testing.expect(handle == null);

    try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_ARGUMENT, c_reader.zp_reader_open_memory(null, 0, &handle));

    const data = "PAR1";
    try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_ARGUMENT, c_reader.zp_reader_open_memory(data.ptr, data.len, null));
}

test "C ABI: read_row_group with bad index returns error" {
    const allocator = std.testing.allocator;
    const buf = try createTestParquetBuffer(allocator);
    defer allocator.free(buf);

    const handle = try openReader(buf);
    defer c_reader.zp_reader_close(handle);

    var arr: ArrowArray = undefined;
    var schema: ArrowSchema = undefined;
    const rc = c_reader.zp_reader_read_row_group(handle, 99, null, 0, &arr, &schema);
    try std.testing.expect(rc != c_err.ZP_OK);

    // Reader handle should still be usable after the error
    const msg = c_reader.zp_reader_error_message(handle);
    try std.testing.expect(std.mem.sliceTo(msg, 0).len > 0);

    // Can still read valid row group
    var arr2: ArrowArray = undefined;
    var schema2: ArrowSchema = undefined;
    const rc2 = c_reader.zp_reader_read_row_group(handle, 0, null, 0, &arr2, &schema2);
    try expectOk(rc2);
    defer arr2.doRelease();
    defer schema2.doRelease();

    try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_ARGUMENT, c_reader.zp_reader_read_row_group(handle, -1, null, 0, &arr, &schema));
}

test "C ABI: writer set_schema twice returns INVALID_STATE" {
    var handle: ?*anyopaque = null;
    try expectOk(c_writer.zp_writer_open_memory(&handle));

    // Build a minimal schema
    const child_fmt: [:0]const u8 = "i";
    const child_name: [:0]const u8 = "x";
    var child_schema = ArrowSchema{
        .format = child_fmt.ptr,
        .name = child_name.ptr,
        .metadata = null,
        .flags = 0,
        .n_children = 0,
        .children = null,
        .dictionary = null,
        .release = null,
        .private_data = null,
    };
    var children_arr = [_]*ArrowSchema{&child_schema};
    const root_fmt: [:0]const u8 = "+s";
    var root_schema = ArrowSchema{
        .format = root_fmt.ptr,
        .name = null,
        .metadata = null,
        .flags = 0,
        .n_children = 1,
        .children = @ptrCast(&children_arr),
        .dictionary = null,
        .release = null,
        .private_data = null,
    };

    try expectOk(c_writer.zp_writer_set_schema(handle, &root_schema));

    // Second set_schema should fail
    const rc2 = c_writer.zp_writer_set_schema(handle, &root_schema);
    try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_STATE, rc2);

    // No data was written so close would fail (all columns must be written).
    // Just free the handle directly.
    c_writer.zp_writer_free(handle);
}

test "C ABI: writer write_row_group before set_schema returns INVALID_STATE" {
    var handle: ?*anyopaque = null;
    try expectOk(c_writer.zp_writer_open_memory(&handle));

    var null_buf: [1]?*anyopaque = .{null};
    var batch = ArrowArray{
        .length = 0,
        .null_count = 0,
        .offset = 0,
        .n_buffers = 1,
        .n_children = 0,
        .buffers = &null_buf,
        .children = null,
        .dictionary = null,
        .release = null,
        .private_data = null,
    };
    const fmt: [:0]const u8 = "+s";
    var schema = ArrowSchema{
        .format = fmt.ptr,
        .name = null,
        .metadata = null,
        .flags = 0,
        .n_children = 0,
        .children = null,
        .dictionary = null,
        .release = null,
        .private_data = null,
    };

    const rc = c_writer.zp_writer_write_row_group(handle, &batch, &schema);
    try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_STATE, rc);

    // No close needed since schema was never set (no writer to finalize)
    c_writer.zp_writer_free(handle);
}

test "C ABI: error code mapping" {
    try std.testing.expectEqual(c_err.ZP_ERROR_NOT_PARQUET, c_err.mapError(error.InvalidMagic));
    try std.testing.expectEqual(c_err.ZP_ERROR_NOT_PARQUET, c_err.mapError(error.FileTooSmall));
    try std.testing.expectEqual(c_err.ZP_ERROR_IO, c_err.mapError(error.InputOutput));
    try std.testing.expectEqual(c_err.ZP_ERROR_IO, c_err.mapError(error.WriteError));
    try std.testing.expectEqual(c_err.ZP_ERROR_OUT_OF_MEMORY, c_err.mapError(error.OutOfMemory));
    try std.testing.expectEqual(c_err.ZP_ERROR_UNSUPPORTED, c_err.mapError(error.UnsupportedCompression));
    try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_ARGUMENT, c_err.mapError(error.InvalidColumnIndex));
    try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_ARGUMENT, c_err.mapError(error.NullInRequiredColumn));
    try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_STATE, c_err.mapError(error.InvalidState));
    try std.testing.expectEqual(c_err.ZP_ERROR_CHECKSUM, c_err.mapError(error.PageChecksumMismatch));
    try std.testing.expectEqual(c_err.ZP_ERROR_SCHEMA, c_err.mapError(error.InvalidSchema));
    try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_DATA, c_err.mapError(error.InvalidPageData));
}

// ============================================================================
// Callback transport tests
// ============================================================================

const CMemorySource = struct {
    data: []const u8,

    fn readAt(ctx: ?*anyopaque, offset: u64, buf: [*]u8, buf_len: usize, bytes_read: *usize) callconv(.c) c_int {
        const self: *CMemorySource = @ptrCast(@alignCast(ctx));
        if (offset >= self.data.len) {
            bytes_read.* = 0;
            return 0;
        }
        const start: usize = @intCast(offset);
        const len = @min(buf_len, self.data.len - start);
        @memcpy(buf[0..len], self.data[start..][0..len]);
        bytes_read.* = len;
        return 0;
    }

    fn size(ctx: ?*anyopaque) callconv(.c) u64 {
        const self: *CMemorySource = @ptrCast(@alignCast(ctx));
        return self.data.len;
    }
};

const CFailingWriter = struct {
    calls: usize = 0,
    fail_after: usize,

    fn write(ctx: ?*anyopaque, _: [*]const u8, _: usize) callconv(.c) c_int {
        const self: *CFailingWriter = @ptrCast(@alignCast(ctx));
        self.calls += 1;
        if (self.calls > self.fail_after) return -1;
        return 0;
    }

    fn close(_: ?*anyopaque) callconv(.c) c_int {
        return 0;
    }
};

test "C ABI: a read_at that reports more bytes than its buffer holds fails the read" {
    const allocator = std.testing.allocator;
    const buf = try createTestParquetBuffer(allocator);
    defer allocator.free(buf);

    const Source = struct {
        memory: CMemorySource,
        over_report: bool = false,

        fn readAt(ctx: ?*anyopaque, offset: u64, out: [*]u8, out_len: usize, bytes_read: *usize) callconv(.c) c_int {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            const rc = CMemorySource.readAt(&self.memory, offset, out, out_len, bytes_read);
            if (self.over_report) bytes_read.* = out_len + 1;
            return rc;
        }

        fn size(ctx: ?*anyopaque) callconv(.c) u64 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            return CMemorySource.size(&self.memory);
        }
    };
    var source: Source = .{ .memory = .{ .data = buf } };
    var handle: ?*anyopaque = null;
    try expectOk(c_reader.zp_reader_open_callbacks(&source, Source.readAt, Source.size, &handle));
    defer c_reader.zp_reader_close(handle);
    var stream: ArrowArrayStream = undefined;
    try expectOk(c_reader.zp_reader_get_stream(handle, &stream));
    defer stream.release.?(&stream);

    source.over_report = true;
    var batch: ArrowArray = undefined;
    try std.testing.expectEqual(c_err.ZP_ERROR_IO, stream.get_next.?(&stream, &batch));
}

test "C ABI: a writer whose output refused a write takes no new schema" {
    var child = ArrowSchema{ .format = "i", .name = "x", .metadata = null, .flags = 0, .n_children = 0, .children = null, .dictionary = null, .release = null, .private_data = null };
    var children = [_]*ArrowSchema{&child};
    var root = child;
    root.format = "+s";
    root.n_children = 1;
    root.children = &children;

    var failing = CFailingWriter{ .fail_after = 0 };
    var handle: ?*anyopaque = null;
    try expectOk(c_writer.zp_writer_open_callbacks(&failing, CFailingWriter.write, CFailingWriter.close, &handle));
    defer c_writer.zp_writer_free(handle);
    try std.testing.expectEqual(c_err.ZP_ERROR_IO, c_writer.zp_writer_set_schema(handle, &root));
    failing.fail_after = 100;
    try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_STATE, c_writer.zp_writer_set_schema(handle, &root));
    try std.testing.expectEqual(1, failing.calls);
}

test "C ABI: a writer whose output ran out of memory takes no more calls" {
    var child = ArrowSchema{ .format = "i", .name = "x", .metadata = null, .flags = 0, .n_children = 0, .children = null, .dictionary = null, .release = null, .private_data = null };
    var children = [_]*ArrowSchema{&child};
    var root = child;
    root.format = "+s";
    root.n_children = 1;
    root.children = &children;

    var handle: ?*anyopaque = null;
    try expectOk(c_writer.zp_writer_open_memory(&handle));
    defer c_writer.zp_writer_free(handle);
    try expectOk(c_writer.zp_writer_set_schema(handle, &root));
    // What the writer records when its target refuses a write with this error.
    const writer_handle: *c_handles.WriterHandle = @ptrCast(@alignCast(handle));
    writer_handle.writer().?.target_writer.failure = error.OutOfMemory;

    var no_validity = [_]?*anyopaque{null};
    var batch = ArrowArray{ .length = 0, .null_count = 0, .offset = 0, .n_buffers = 1, .n_children = 0, .buffers = &no_validity, .children = null, .dictionary = null, .release = null, .private_data = null };
    try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_STATE, c_writer.zp_writer_write_row_group(handle, &batch, &root));
    try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_STATE, c_writer.zp_writer_close(handle));
}

test "C ABI: a writer without a schema has no file to close" {
    var handle: ?*anyopaque = null;
    try expectOk(c_writer.zp_writer_open_memory(&handle));
    defer c_writer.zp_writer_free(handle);
    try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_STATE, c_writer.zp_writer_close(handle));
}

test "C ABI: writer handle unusable after a write that the output refused" {
    const allocator = std.testing.allocator;

    // Read source data to get Arrow arrays for writing
    const src_buf = try createTestParquetBuffer(allocator);
    defer allocator.free(src_buf);

    var src_reader = try parquet.openBufferDynamic(allocator, src_buf, .{});
    defer src_reader.deinit();
    var read_result = try src_reader.readColumns(0, .{});
    defer read_result.deinit();

    // Open writer with a callback that fails after a few writes
    var failing = CFailingWriter{ .fail_after = 2 };
    var handle: ?*anyopaque = null;
    try expectOk(c_writer.zp_writer_open_callbacks(
        @ptrCast(&failing),
        CFailingWriter.write,
        CFailingWriter.close,
        &handle,
    ));

    // Set schema (succeeds — initial magic write uses first call)
    try expectOk(c_writer.zp_writer_set_schema(handle, &read_result.schema));

    // Build batch from column arrays
    const num_cols = read_result.arrays.len;
    var child_ptrs = try allocator.alloc(*ArrowArray, num_cols);
    defer allocator.free(child_ptrs);
    for (read_result.arrays, 0..) |*a, i| {
        child_ptrs[i] = a;
    }
    var null_buf: [1]?*anyopaque = .{null};
    var batch_arr = ArrowArray{
        .length = read_result.arrays[0].length,
        .null_count = 0,
        .offset = 0,
        .n_buffers = 1,
        .n_children = @intCast(num_cols),
        .buffers = &null_buf,
        .children = @ptrCast(child_ptrs.ptr),
        .dictionary = null,
        .release = null,
        .private_data = null,
    };

    // Write row group — should fail due to transport error
    const write_rc = c_writer.zp_writer_write_row_group(handle, &batch_arr, &read_result.schema);
    try std.testing.expectEqual(c_err.ZP_ERROR_IO, write_rc);

    // Subsequent operations should fail with INVALID_STATE (handle poisoned)
    const write_rc2 = c_writer.zp_writer_write_row_group(handle, &batch_arr, &read_result.schema);
    try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_STATE, write_rc2);

    const close_rc = c_writer.zp_writer_close(handle);
    try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_STATE, close_rc);

    // The message names the cause
    const msg = c_writer.zp_writer_error_message(handle);
    try std.testing.expect(std.mem.indexOf(u8, std.mem.sliceTo(msg, 0), "refused") != null);

    c_writer.zp_writer_free(handle);
}

test "C ABI: open from callbacks" {
    const allocator = std.testing.allocator;
    const buf = try createTestParquetBuffer(allocator);
    defer allocator.free(buf);

    var source = CMemorySource{ .data = buf };
    var handle: ?*anyopaque = null;
    const rc = c_reader.zp_reader_open_callbacks(
        @ptrCast(&source),
        CMemorySource.readAt,
        CMemorySource.size,
        &handle,
    );
    try expectOk(rc);
    defer c_reader.zp_reader_close(handle);

    var cb_rg_count: c_int = 0;
    try expectOk(c_reader.zp_reader_get_num_row_groups(handle, &cb_rg_count));
    try std.testing.expectEqual(@as(c_int, 1), cb_rg_count);

    var arr: ArrowArray = undefined;
    var schema: ArrowSchema = undefined;
    try expectOk(c_reader.zp_reader_read_row_group(handle, 0, null, 0, &arr, &schema));
    defer arr.doRelease();
    defer schema.doRelease();

    try std.testing.expectEqual(@as(i64, 5), arr.length);
}

// ============================================================================
// Metadata query tests
// ============================================================================

test "C ABI: metadata queries" {
    const allocator = std.testing.allocator;
    const buf = try createTestParquetBuffer(allocator);
    defer allocator.free(buf);

    const handle = try openReader(buf);
    defer c_reader.zp_reader_close(handle);

    // Total row count
    var total_rows: i64 = 0;
    try expectOk(c_reader.zp_reader_get_num_rows(handle, &total_rows));
    try std.testing.expectEqual(@as(i64, 5), total_rows);

    // Row group row count
    var rg_rows: i64 = 0;
    try expectOk(c_reader.zp_reader_get_row_group_num_rows(handle, 0, &rg_rows));
    try std.testing.expectEqual(@as(i64, 5), rg_rows);

    // Invalid row group index
    try std.testing.expect(c_reader.zp_reader_get_row_group_num_rows(handle, 99, &rg_rows) != c_err.ZP_OK);
    try std.testing.expect(c_reader.zp_reader_get_row_group_num_rows(handle, -1, &rg_rows) != c_err.ZP_OK);

    // Column count
    var col_count: c_int = 0;
    try expectOk(c_reader.zp_reader_get_column_count(handle, &col_count));
    try std.testing.expectEqual(@as(c_int, 2), col_count);
}

// ============================================================================
// Introspection tests
// ============================================================================

test "C ABI: version and codec support" {
    const c_introspect = parquet.c_api.introspect;

    // Version returns a non-empty string
    const version = std.mem.sliceTo(c_introspect.getVersion(), 0);
    try std.testing.expect(version.len > 0);

    // A codec is reported as supported exactly when data can be written with it
    for (std.enums.values(parquet.format.CompressionCodec)) |codec| {
        const supported: c_int = if (parquet.internals.compress.compress(std.testing.allocator, "data", codec)) |data| blk: {
            std.testing.allocator.free(data);
            break :blk 1;
        } else |err| switch (err) {
            error.UnsupportedCompression => 0,
            else => return err,
        };
        try std.testing.expectEqual(supported, c_introspect.isCodecSupported(@backingInt(codec)));
    }

    // Invalid codec is not supported
    try std.testing.expectEqual(@as(c_int, 0), c_introspect.isCodecSupported(99));
}

// ============================================================================
// Writer options tests
// ============================================================================

test "C ABI: writer set_row_group_size" {
    var handle: ?*anyopaque = null;
    try expectOk(c_writer.zp_writer_open_memory(&handle));

    // Valid size
    try expectOk(c_writer.zp_writer_set_row_group_size(handle, 1024 * 1024));

    // Invalid size (zero)
    try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_ARGUMENT, c_writer.zp_writer_set_row_group_size(handle, 0));

    // Invalid size (negative)
    try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_ARGUMENT, c_writer.zp_writer_set_row_group_size(handle, -1));

    c_writer.zp_writer_free(handle);
}

// ============================================================================
// Arrow C Stream Interface tests
// ============================================================================

const ArrowArrayStream = parquet.ArrowArrayStream;

test "C ABI: reader get_stream iterates row groups" {
    const allocator = std.testing.allocator;
    const buf = try createTestParquetBuffer(allocator);
    defer allocator.free(buf);

    const handle = try openReader(buf);
    defer c_reader.zp_reader_close(handle);

    var stream: ArrowArrayStream = undefined;
    try expectOk(c_reader.zp_reader_get_stream(handle, &stream));
    defer stream.release.?(&stream);
    try std.testing.expectEqual(@as(?[*:0]const u8, null), stream.get_last_error.?(&stream));

    // get_schema should succeed
    var schema: ArrowSchema = undefined;
    try std.testing.expectEqual(@as(c_int, 0), stream.get_schema.?(&stream, &schema));
    defer schema.doRelease();
    try std.testing.expectEqual(@as(i64, 2), schema.n_children);

    // get_next should return one batch (one row group)
    var batch: ArrowArray = undefined;
    try std.testing.expectEqual(@as(c_int, 0), stream.get_next.?(&stream, &batch));
    try std.testing.expect(batch.release != null);
    try std.testing.expectEqual(@as(i64, 5), batch.length);
    batch.doRelease();

    // Second get_next should signal end-of-stream (release == null)
    var end: ArrowArray = undefined;
    try std.testing.expectEqual(@as(c_int, 0), stream.get_next.?(&stream, &end));
    try std.testing.expect(end.release == null);
}

const StreamOptions = @import("../api/stream_options.zig").StreamOptions;

/// Stream options with the given fields; the others keep their defaults.
fn streamOptions(fields: struct { cols: ?[]const c_int = null, row_groups: ?[]const c_int = null, batch_rows: i64 = 0, flags: u32 = 0, threads: c_int = 0, read_ahead: c_int = 0, max_page_size: i64 = 0, max_decoded_size: i64 = 0 }) StreamOptions {
    return .{
        .size = @sizeOf(StreamOptions),
        .flags = fields.flags,
        .col_indices = if (fields.cols) |c| c.ptr else null,
        .num_cols = if (fields.cols) |c| @intCast(c.len) else 0,
        .row_groups = if (fields.row_groups) |r| r.ptr else null,
        .num_row_groups = if (fields.row_groups) |r| @intCast(r.len) else 0,
        .batch_rows = fields.batch_rows,
        .threads = fields.threads,
        .read_ahead = fields.read_ahead,
        .max_page_size = fields.max_page_size,
        .max_decoded_size = fields.max_decoded_size,
    };
}

test "C ABI: stream with options reads the selected columns" {
    const allocator = std.testing.allocator;
    const buf = try createTestParquetBuffer(allocator);
    defer allocator.free(buf);

    const handle = try openReader(buf);
    defer c_reader.zp_reader_close(handle);

    var cols = [_]c_int{1};
    const options = streamOptions(.{ .cols = &cols });
    var stream: ArrowArrayStream = undefined;
    try expectOk(c_reader.zp_reader_get_stream_with_options(handle, &options, &stream));
    defer stream.release.?(&stream);
    // The stream keeps its own copy of the indices.
    cols[0] = 0;

    var schema: ArrowSchema = undefined;
    try std.testing.expectEqual(@as(c_int, 0), stream.get_schema.?(&stream, &schema));
    defer schema.doRelease();
    try std.testing.expectEqual(@as(i64, 1), schema.n_children);
    try std.testing.expectEqualStrings("name", std.mem.span(schema.children.?[0].name.?));

    var batch: ArrowArray = undefined;
    try std.testing.expectEqual(@as(c_int, 0), stream.get_next.?(&stream, &batch));
    defer batch.doRelease();
    try std.testing.expectEqual(@as(i64, 5), batch.length);
    try std.testing.expectEqual(@as(i64, 1), batch.n_children);
    // The name column has one null; the id column has none.
    try std.testing.expectEqual(@as(i64, 1), batch.children.?[0].null_count);

    var end: ArrowArray = undefined;
    try std.testing.expectEqual(@as(c_int, 0), stream.get_next.?(&stream, &end));
    try std.testing.expect(end.release == null);
}

test "C ABI: stream with options rejects invalid options" {
    const allocator = std.testing.allocator;
    const buf = try createTestParquetBuffer(allocator);
    defer allocator.free(buf);

    const handle = try openReader(buf);
    defer c_reader.zp_reader_close(handle);

    const too_high = [_]c_int{ 0, 2 };
    const negative = [_]c_int{-1};
    const no_such_row_group = [_]c_int{1};
    var small = streamOptions(.{});
    small.size = 8;
    const cases = [_]StreamOptions{
        streamOptions(.{ .cols = &too_high }),
        streamOptions(.{ .cols = &negative }),
        streamOptions(.{ .row_groups = &no_such_row_group }),
        streamOptions(.{ .batch_rows = -1 }),
        streamOptions(.{ .flags = 2 }),
        streamOptions(.{ .threads = -1 }),
        streamOptions(.{ .threads = 1, .read_ahead = 1 }),
        small,
    };
    for (cases) |options| {
        var stream: ArrowArrayStream = undefined;
        try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_ARGUMENT, c_reader.zp_reader_get_stream_with_options(handle, &options, &stream));
        try std.testing.expect(c_reader.zp_reader_error_message(handle)[0] != 0);
    }
}

test "C ABI: stream with ZP_STREAM_LARGE_OFFSETS returns large_string" {
    const allocator = std.testing.allocator;
    const buf = try createTestParquetBuffer(allocator);
    defer allocator.free(buf);

    const handle = try openReader(buf);
    defer c_reader.zp_reader_close(handle);

    const options = streamOptions(.{ .cols = &.{1}, .flags = c_reader.ZP_STREAM_LARGE_OFFSETS });
    var stream: ArrowArrayStream = undefined;
    try expectOk(c_reader.zp_reader_get_stream_with_options(handle, &options, &stream));
    defer stream.release.?(&stream);

    var schema: ArrowSchema = undefined;
    try std.testing.expectEqual(@as(c_int, 0), stream.get_schema.?(&stream, &schema));
    defer schema.doRelease();
    try std.testing.expectEqualStrings("U", std.mem.span(schema.children.?[0].format));

    var batch: ArrowArray = undefined;
    try std.testing.expectEqual(@as(c_int, 0), stream.get_next.?(&stream, &batch));
    defer batch.doRelease();
    const names = batch.children.?[0];
    try std.testing.expectEqual(@as(i64, 5), names.length);
    const offsets: [*]const i64 = @ptrCast(@alignCast(names.buffers[1].?));
    const data: [*]const u8 = @ptrCast(names.buffers[2].?);
    try std.testing.expectEqualStrings("charlie", data[@intCast(offsets[2])..@intCast(offsets[3])]);
}

test "C ABI: stream with options returns batches of batch_rows rows" {
    const allocator = std.testing.allocator;
    const buf = try createTestParquetBuffer(allocator);
    defer allocator.free(buf);

    const handle = try openReader(buf);
    defer c_reader.zp_reader_close(handle);

    const options = streamOptions(.{ .cols = &.{ 1, 0 }, .batch_rows = 2 });
    var stream: ArrowArrayStream = undefined;
    try expectOk(c_reader.zp_reader_get_stream_with_options(handle, &options, &stream));
    defer stream.release.?(&stream);

    var schema: ArrowSchema = undefined;
    try std.testing.expectEqual(@as(c_int, 0), stream.get_schema.?(&stream, &schema));
    defer schema.doRelease();
    try std.testing.expectEqual(@as(i64, 2), schema.n_children);
    try std.testing.expectEqualStrings("name", std.mem.span(schema.children.?[0].name.?));

    // 5 rows in batches of 2: 2, 2, 1. Row 3's name is null; ids are 1..5.
    const lengths = [_]i64{ 2, 2, 1 };
    const name_nulls = [_]i64{ 0, 1, 0 };
    var next_id: i32 = 1;
    for (lengths, name_nulls) |len, nulls| {
        var batch: ArrowArray = undefined;
        try std.testing.expectEqual(@as(c_int, 0), stream.get_next.?(&stream, &batch));
        defer batch.doRelease();
        try std.testing.expectEqual(len, batch.length);
        try std.testing.expectEqual(@as(i64, 2), batch.n_children);
        try std.testing.expectEqual(nulls, batch.children.?[0].null_count);
        const ids_arr = batch.children.?[1];
        const ids: [*]const i32 = @ptrCast(@alignCast(ids_arr.buffers[1].?));
        for (0..@intCast(len)) |i| {
            try std.testing.expectEqual(next_id, ids[i]);
            next_id += 1;
        }
    }

    var end: ArrowArray = undefined;
    try std.testing.expectEqual(@as(c_int, 0), stream.get_next.?(&stream, &end));
    try std.testing.expect(end.release == null);
}

test "C ABI: stream with options reads the selected row groups in the given order" {
    const allocator = std.testing.allocator;

    // ids 1..5 in row groups of 2, 2 and 1.
    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();
    try writer.addColumn("id", parquet.TypeInfo.int32, .{});
    writer.setRowGroupSize(2);
    try writer.begin();
    for (1..6) |i| {
        try writer.setInt32(0, @intCast(i));
        try writer.addRow();
    }
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);

    const handle = try openReader(buf);
    defer c_reader.zp_reader_close(handle);

    // Row groups 2 then 0, in batches of 2: [5, 1], [2]. On the calling thread; on 4
    // threads; on 4 threads with 1 and 2 row groups decoded ahead; and with the size of the
    // first version of the options, which has no threads or read_ahead.
    const first_size = @offsetOf(StreamOptions, "threads");
    for ([_][2]c_int{ .{ 0, 0 }, .{ 4, 0 }, .{ 4, 1 }, .{ 4, 2 }, .{ -1, 0 } }) |config| {
        var options = streamOptions(.{ .row_groups = &.{ 2, 0 }, .batch_rows = 2, .threads = @max(config[0], 0), .read_ahead = config[1] });
        if (config[0] < 0) {
            options.size = first_size;
            options.threads = -1; // past the caller's size: not read
        }
        var stream: ArrowArrayStream = undefined;
        try expectOk(c_reader.zp_reader_get_stream_with_options(handle, &options, &stream));
        defer stream.release.?(&stream);

        const expected = [_][]const i32{ &.{ 5, 1 }, &.{2} };
        for (expected) |ids| {
            var batch: ArrowArray = undefined;
            try std.testing.expectEqual(@as(c_int, 0), stream.get_next.?(&stream, &batch));
            defer batch.doRelease();
            try std.testing.expectEqual(@as(i64, @intCast(ids.len)), batch.length);
            const values: [*]const i32 = @ptrCast(@alignCast(batch.children.?[0].buffers[1].?));
            try std.testing.expectEqualSlices(i32, ids, values[0..ids.len]);
        }
        var end: ArrowArray = undefined;
        try std.testing.expectEqual(@as(c_int, 0), stream.get_next.?(&stream, &end));
        try std.testing.expect(end.release == null);
    }
}

test "C ABI: a stream refuses columns above max_decoded_size" {
    const allocator = std.testing.allocator;
    const buf = try createTestParquetBuffer(allocator);
    defer allocator.free(buf);

    const handle = try openReader(buf);
    defer c_reader.zp_reader_close(handle);

    // The five INT32 ids take 20 bytes.
    for ([_]i64{ 0, 20, 19 }) |limit| {
        const options = streamOptions(.{ .cols = &.{0}, .max_decoded_size = limit });
        var stream: ArrowArrayStream = undefined;
        try expectOk(c_reader.zp_reader_get_stream_with_options(handle, &options, &stream));
        defer stream.release.?(&stream);
        var batch: ArrowArray = undefined;
        const rc = stream.get_next.?(&stream, &batch);
        try std.testing.expectEqual(if (limit == 19) c_err.ZP_ERROR_OUT_OF_MEMORY else c_err.ZP_OK, rc);
        if (rc == 0) batch.doRelease();
    }
    const negative = streamOptions(.{ .max_decoded_size = -1 });
    var stream: ArrowArrayStream = undefined;
    try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_ARGUMENT, c_reader.zp_reader_get_stream_with_options(handle, &negative, &stream));
}

// ============================================================================
// Nested type roundtrip tests (row writer -> row reader)
// ============================================================================

const c_row_reader = parquet.c_api.row_reader;
const c_row_writer = parquet.c_api.row_writer;

test "C ABI nested: list<int32> roundtrip" {
    // Schema: {id: int32, scores: list<int32>}
    var w_handle: ?*anyopaque = null;
    try expectOk(c_row_writer.zp_row_writer_open_memory(&w_handle));

    try expectOk(c_row_writer.zp_row_writer_add_column(w_handle, "id", c_err.ZP_TYPE_INT32));

    const int32_schema = c_row_writer.zp_schema_primitive(w_handle, c_err.ZP_TYPE_INT32);
    try std.testing.expect(int32_schema != null);
    const list_schema = c_row_writer.zp_schema_list(w_handle, int32_schema);
    try std.testing.expect(list_schema != null);
    try expectOk(c_row_writer.zp_row_writer_add_column_nested(w_handle, "scores", list_schema));

    // begin() is called once to initialize the writer
    try expectOk(c_row_writer.zp_row_writer_begin(w_handle));

    // Row 1: id=1, scores=[10, 20, 30]
    try expectOk(c_row_writer.zp_row_writer_set_int32(w_handle, 0, 1));
    try expectOk(c_row_writer.zp_row_writer_begin_list(w_handle, 1));
    try expectOk(c_row_writer.zp_row_writer_append_int32(w_handle, 1, 10));
    try expectOk(c_row_writer.zp_row_writer_append_int32(w_handle, 1, 20));
    try expectOk(c_row_writer.zp_row_writer_append_int32(w_handle, 1, 30));
    try expectOk(c_row_writer.zp_row_writer_end_list(w_handle, 1));
    try expectOk(c_row_writer.zp_row_writer_add_row(w_handle));

    // Row 2: id=2, scores=[40]
    try expectOk(c_row_writer.zp_row_writer_set_int32(w_handle, 0, 2));
    try expectOk(c_row_writer.zp_row_writer_begin_list(w_handle, 1));
    try expectOk(c_row_writer.zp_row_writer_append_int32(w_handle, 1, 40));
    try expectOk(c_row_writer.zp_row_writer_end_list(w_handle, 1));
    try expectOk(c_row_writer.zp_row_writer_add_row(w_handle));

    // Row 3: id=3, scores=[] (empty list)
    try expectOk(c_row_writer.zp_row_writer_set_int32(w_handle, 0, 3));
    try expectOk(c_row_writer.zp_row_writer_begin_list(w_handle, 1));
    try expectOk(c_row_writer.zp_row_writer_end_list(w_handle, 1));
    try expectOk(c_row_writer.zp_row_writer_add_row(w_handle));

    const written = try finishRowWriter(w_handle);
    defer std.testing.allocator.free(written);

    // Read back
    const r_handle = try openRowReader(written);
    defer c_row_reader.zp_row_reader_close(r_handle);

    var col_count: c_int = 0;
    try expectOk(c_row_reader.zp_row_reader_get_column_count(r_handle, &col_count));
    try std.testing.expectEqual(@as(c_int, 2), col_count);

    try expectOk(c_row_reader.zp_row_reader_read_row_group(r_handle, 0));

    // Row 1
    try expectOk(c_row_reader.zp_row_reader_next(r_handle));
    try std.testing.expectEqual(@as(i32, 1), c_row_reader.zp_row_reader_get_int32(r_handle, 0));

    const scores_val = c_row_reader.zp_row_reader_get_value(r_handle, 1);
    try std.testing.expect(scores_val != null);
    try std.testing.expectEqual(c_err.ZP_TYPE_LIST, c_row_reader.zp_value_get_type(scores_val));
    try std.testing.expectEqual(@as(c_int, 3), c_row_reader.zp_value_get_list_len(scores_val));

    const elem0 = c_row_reader.zp_value_get_list_element(scores_val, 0);
    try std.testing.expect(elem0 != null);
    try std.testing.expectEqual(@as(i32, 10), c_row_reader.zp_value_get_int32(elem0));

    const elem1 = c_row_reader.zp_value_get_list_element(scores_val, 1);
    try std.testing.expectEqual(@as(i32, 20), c_row_reader.zp_value_get_int32(elem1));

    const elem2 = c_row_reader.zp_value_get_list_element(scores_val, 2);
    try std.testing.expectEqual(@as(i32, 30), c_row_reader.zp_value_get_int32(elem2));

    // Row 2
    try expectOk(c_row_reader.zp_row_reader_next(r_handle));
    try std.testing.expectEqual(@as(i32, 2), c_row_reader.zp_row_reader_get_int32(r_handle, 0));

    const scores2 = c_row_reader.zp_row_reader_get_value(r_handle, 1);
    try std.testing.expectEqual(@as(c_int, 1), c_row_reader.zp_value_get_list_len(scores2));
    const e2_0 = c_row_reader.zp_value_get_list_element(scores2, 0);
    try std.testing.expectEqual(@as(i32, 40), c_row_reader.zp_value_get_int32(e2_0));

    // Row 3 (empty list)
    try expectOk(c_row_reader.zp_row_reader_next(r_handle));
    try std.testing.expectEqual(@as(i32, 3), c_row_reader.zp_row_reader_get_int32(r_handle, 0));
    const scores3 = c_row_reader.zp_row_reader_get_value(r_handle, 1);
    try std.testing.expectEqual(@as(c_int, 0), c_row_reader.zp_value_get_list_len(scores3));

    // No more rows
    try std.testing.expectEqual(c_err.ZP_ROW_END, c_row_reader.zp_row_reader_next(r_handle));
}

test "C ABI: a row writer reports a codec that it cannot write" {
    var handle: ?*anyopaque = null;
    try expectOk(c_row_writer.zp_row_writer_open_memory(&handle));
    defer c_row_writer.zp_row_writer_free(handle);
    try expectOk(c_row_writer.zp_row_writer_add_column(handle, "id", c_err.ZP_TYPE_INT32));
    const lzo = 3;
    try expectOk(c_row_writer.zp_row_writer_set_compression(handle, lzo));
    try expectOk(c_row_writer.zp_row_writer_begin(handle));
    try expectOk(c_row_writer.zp_row_writer_set_int32(handle, 0, 7));
    try expectOk(c_row_writer.zp_row_writer_add_row(handle));
    try std.testing.expectEqual(c_err.ZP_ERROR_UNSUPPORTED, c_row_writer.zp_row_writer_flush(handle));
    try std.testing.expectEqual(c_err.ZP_ERROR_UNSUPPORTED, c_row_writer.zp_row_writer_close(handle));
}

test "C ABI nested: struct roundtrip" {
    // Schema: {id: int32, point: struct{x: int32, y: int32}}
    var w_handle: ?*anyopaque = null;
    try expectOk(c_row_writer.zp_row_writer_open_memory(&w_handle));

    try expectOk(c_row_writer.zp_row_writer_add_column(w_handle, "id", c_err.ZP_TYPE_INT32));

    const int32_schema = c_row_writer.zp_schema_primitive(w_handle, c_err.ZP_TYPE_INT32);
    const field_names = [_][*:0]const u8{ "x", "y" };
    const field_schemas = [_]?*const anyopaque{ int32_schema, int32_schema };
    const struct_schema = c_row_writer.zp_schema_struct(w_handle, &field_names, &field_schemas, 2);
    try std.testing.expect(struct_schema != null);
    try expectOk(c_row_writer.zp_row_writer_add_column_nested(w_handle, "point", struct_schema));

    try expectOk(c_row_writer.zp_row_writer_begin(w_handle));

    // Row 1: id=1, point={x:10, y:20}
    try expectOk(c_row_writer.zp_row_writer_set_int32(w_handle, 0, 1));
    try expectOk(c_row_writer.zp_row_writer_begin_struct(w_handle, 1));
    try expectOk(c_row_writer.zp_row_writer_set_field_int32(w_handle, 1, 0, 10));
    try expectOk(c_row_writer.zp_row_writer_set_field_int32(w_handle, 1, 1, 20));
    try expectOk(c_row_writer.zp_row_writer_end_struct(w_handle, 1));
    try expectOk(c_row_writer.zp_row_writer_add_row(w_handle));

    // Row 2: id=2, point={x:30, y:40}
    try expectOk(c_row_writer.zp_row_writer_set_int32(w_handle, 0, 2));
    try expectOk(c_row_writer.zp_row_writer_begin_struct(w_handle, 1));
    try expectOk(c_row_writer.zp_row_writer_set_field_int32(w_handle, 1, 0, 30));
    try expectOk(c_row_writer.zp_row_writer_set_field_int32(w_handle, 1, 1, 40));
    try expectOk(c_row_writer.zp_row_writer_end_struct(w_handle, 1));
    try expectOk(c_row_writer.zp_row_writer_add_row(w_handle));

    const written = try finishRowWriter(w_handle);
    defer std.testing.allocator.free(written);

    // Read back
    const r_handle = try openRowReader(written);
    defer c_row_reader.zp_row_reader_close(r_handle);

    var col_count: c_int = 0;
    try expectOk(c_row_reader.zp_row_reader_get_column_count(r_handle, &col_count));
    try std.testing.expectEqual(@as(c_int, 2), col_count);

    try expectOk(c_row_reader.zp_row_reader_read_row_group(r_handle, 0));

    // Row 1
    try expectOk(c_row_reader.zp_row_reader_next(r_handle));
    try std.testing.expectEqual(@as(i32, 1), c_row_reader.zp_row_reader_get_int32(r_handle, 0));

    const point_val = c_row_reader.zp_row_reader_get_value(r_handle, 1);
    try std.testing.expect(point_val != null);
    try std.testing.expectEqual(c_err.ZP_TYPE_STRUCT, c_row_reader.zp_value_get_type(point_val));
    try std.testing.expectEqual(@as(c_int, 2), c_row_reader.zp_value_get_struct_field_count(point_val));

    const fx = c_row_reader.zp_value_get_struct_field_value(point_val, 0);
    try std.testing.expect(fx != null);
    try std.testing.expectEqual(@as(i32, 10), c_row_reader.zp_value_get_int32(fx));

    const fy = c_row_reader.zp_value_get_struct_field_value(point_val, 1);
    try std.testing.expectEqual(@as(i32, 20), c_row_reader.zp_value_get_int32(fy));

    // Row 2
    try expectOk(c_row_reader.zp_row_reader_next(r_handle));
    try std.testing.expectEqual(@as(i32, 2), c_row_reader.zp_row_reader_get_int32(r_handle, 0));

    const point2 = c_row_reader.zp_row_reader_get_value(r_handle, 1);
    const fx2 = c_row_reader.zp_value_get_struct_field_value(point2, 0);
    try std.testing.expectEqual(@as(i32, 30), c_row_reader.zp_value_get_int32(fx2));
    const fy2 = c_row_reader.zp_value_get_struct_field_value(point2, 1);
    try std.testing.expectEqual(@as(i32, 40), c_row_reader.zp_value_get_int32(fy2));

    try std.testing.expectEqual(c_err.ZP_ROW_END, c_row_reader.zp_row_reader_next(r_handle));
}

test "C ABI nested: map<bytes, int32> roundtrip" {
    // Schema: {id: int32, props: map<bytes, int32>}
    var w_handle: ?*anyopaque = null;
    try expectOk(c_row_writer.zp_row_writer_open_memory(&w_handle));

    try expectOk(c_row_writer.zp_row_writer_add_column(w_handle, "id", c_err.ZP_TYPE_INT32));

    const key_schema = c_row_writer.zp_schema_primitive(w_handle, c_err.ZP_TYPE_BYTES);
    const val_schema = c_row_writer.zp_schema_primitive(w_handle, c_err.ZP_TYPE_INT32);
    const map_schema = c_row_writer.zp_schema_map(w_handle, key_schema, val_schema);
    try std.testing.expect(map_schema != null);
    try expectOk(c_row_writer.zp_row_writer_add_column_nested(w_handle, "props", map_schema));

    try expectOk(c_row_writer.zp_row_writer_begin(w_handle));

    // Row 1: id=1, props={"a":100, "b":200}
    try expectOk(c_row_writer.zp_row_writer_set_int32(w_handle, 0, 1));
    try expectOk(c_row_writer.zp_row_writer_begin_map(w_handle, 1));

    try expectOk(c_row_writer.zp_row_writer_begin_map_entry(w_handle, 1));
    try expectOk(c_row_writer.zp_row_writer_append_bytes(w_handle, 1, "a", 1));
    try expectOk(c_row_writer.zp_row_writer_append_int32(w_handle, 1, 100));
    try expectOk(c_row_writer.zp_row_writer_end_map_entry(w_handle, 1));

    try expectOk(c_row_writer.zp_row_writer_begin_map_entry(w_handle, 1));
    try expectOk(c_row_writer.zp_row_writer_append_bytes(w_handle, 1, "b", 1));
    try expectOk(c_row_writer.zp_row_writer_append_int32(w_handle, 1, 200));
    try expectOk(c_row_writer.zp_row_writer_end_map_entry(w_handle, 1));

    try expectOk(c_row_writer.zp_row_writer_end_map(w_handle, 1));
    try expectOk(c_row_writer.zp_row_writer_add_row(w_handle));

    // Row 2: id=2, props={"c":300}
    try expectOk(c_row_writer.zp_row_writer_set_int32(w_handle, 0, 2));
    try expectOk(c_row_writer.zp_row_writer_begin_map(w_handle, 1));

    try expectOk(c_row_writer.zp_row_writer_begin_map_entry(w_handle, 1));
    try expectOk(c_row_writer.zp_row_writer_append_bytes(w_handle, 1, "c", 1));
    try expectOk(c_row_writer.zp_row_writer_append_int32(w_handle, 1, 300));
    try expectOk(c_row_writer.zp_row_writer_end_map_entry(w_handle, 1));

    try expectOk(c_row_writer.zp_row_writer_end_map(w_handle, 1));
    try expectOk(c_row_writer.zp_row_writer_add_row(w_handle));

    const written = try finishRowWriter(w_handle);
    defer std.testing.allocator.free(written);

    // Read back
    const r_handle = try openRowReader(written);
    defer c_row_reader.zp_row_reader_close(r_handle);

    try expectOk(c_row_reader.zp_row_reader_read_row_group(r_handle, 0));

    // Row 1
    try expectOk(c_row_reader.zp_row_reader_next(r_handle));
    try std.testing.expectEqual(@as(i32, 1), c_row_reader.zp_row_reader_get_int32(r_handle, 0));

    const map_val = c_row_reader.zp_row_reader_get_value(r_handle, 1);
    try std.testing.expect(map_val != null);
    try std.testing.expectEqual(c_err.ZP_TYPE_MAP, c_row_reader.zp_value_get_type(map_val));
    try std.testing.expectEqual(@as(c_int, 2), c_row_reader.zp_value_get_map_len(map_val));

    const key0 = c_row_reader.zp_value_get_map_key(map_val, 0);
    try std.testing.expect(key0 != null);
    try expectValueBytes("a", key0);

    const val0 = c_row_reader.zp_value_get_map_value(map_val, 0);
    try std.testing.expectEqual(@as(i32, 100), c_row_reader.zp_value_get_int32(val0));

    const key1 = c_row_reader.zp_value_get_map_key(map_val, 1);
    try expectValueBytes("b", key1);

    const val1 = c_row_reader.zp_value_get_map_value(map_val, 1);
    try std.testing.expectEqual(@as(i32, 200), c_row_reader.zp_value_get_int32(val1));

    // Row 2
    try expectOk(c_row_reader.zp_row_reader_next(r_handle));
    const map2 = c_row_reader.zp_row_reader_get_value(r_handle, 1);
    try std.testing.expectEqual(@as(c_int, 1), c_row_reader.zp_value_get_map_len(map2));

    try std.testing.expectEqual(c_err.ZP_ROW_END, c_row_reader.zp_row_reader_next(r_handle));
}

test "C ABI flat: all primitive types roundtrip" {
    var w_handle: ?*anyopaque = null;
    try expectOk(c_row_writer.zp_row_writer_open_memory(&w_handle));

    try expectOk(c_row_writer.zp_row_writer_add_column(w_handle, "col_bool", c_err.ZP_TYPE_BOOL));
    try expectOk(c_row_writer.zp_row_writer_add_column(w_handle, "col_int32", c_err.ZP_TYPE_INT32));
    try expectOk(c_row_writer.zp_row_writer_add_column(w_handle, "col_int64", c_err.ZP_TYPE_INT64));
    try expectOk(c_row_writer.zp_row_writer_add_column(w_handle, "col_float", c_err.ZP_TYPE_FLOAT));
    try expectOk(c_row_writer.zp_row_writer_add_column(w_handle, "col_double", c_err.ZP_TYPE_DOUBLE));
    try expectOk(c_row_writer.zp_row_writer_add_column(w_handle, "col_bytes", c_err.ZP_TYPE_BYTES));

    try expectOk(c_row_writer.zp_row_writer_begin(w_handle));

    // Row 1: all values set
    try expectOk(c_row_writer.zp_row_writer_set_bool(w_handle, 0, 1));
    try expectOk(c_row_writer.zp_row_writer_set_int32(w_handle, 1, 42));
    try expectOk(c_row_writer.zp_row_writer_set_int64(w_handle, 2, 1234567890123));
    try expectOk(c_row_writer.zp_row_writer_set_float(w_handle, 3, 3.14));
    try expectOk(c_row_writer.zp_row_writer_set_double(w_handle, 4, 2.718281828));
    try expectOk(c_row_writer.zp_row_writer_set_bytes(w_handle, 5, "hello", 5));
    try expectOk(c_row_writer.zp_row_writer_add_row(w_handle));

    // Row 2: different values
    try expectOk(c_row_writer.zp_row_writer_set_bool(w_handle, 0, 0));
    try expectOk(c_row_writer.zp_row_writer_set_int32(w_handle, 1, -99));
    try expectOk(c_row_writer.zp_row_writer_set_int64(w_handle, 2, -1));
    try expectOk(c_row_writer.zp_row_writer_set_float(w_handle, 3, 0.0));
    try expectOk(c_row_writer.zp_row_writer_set_double(w_handle, 4, -1.0e10));
    try expectOk(c_row_writer.zp_row_writer_set_bytes(w_handle, 5, "", 0));
    try expectOk(c_row_writer.zp_row_writer_add_row(w_handle));

    // Row 3: null for all columns
    try expectOk(c_row_writer.zp_row_writer_set_null(w_handle, 0));
    try expectOk(c_row_writer.zp_row_writer_set_null(w_handle, 1));
    try expectOk(c_row_writer.zp_row_writer_set_null(w_handle, 2));
    try expectOk(c_row_writer.zp_row_writer_set_null(w_handle, 3));
    try expectOk(c_row_writer.zp_row_writer_set_null(w_handle, 4));
    try expectOk(c_row_writer.zp_row_writer_set_null(w_handle, 5));
    try expectOk(c_row_writer.zp_row_writer_add_row(w_handle));

    const written = try finishRowWriter(w_handle);
    defer std.testing.allocator.free(written);

    // Read back
    const r_handle = try openRowReader(written);
    defer c_row_reader.zp_row_reader_close(r_handle);

    var col_count: c_int = 0;
    try expectOk(c_row_reader.zp_row_reader_get_column_count(r_handle, &col_count));
    try std.testing.expectEqual(@as(c_int, 6), col_count);

    try expectOk(c_row_reader.zp_row_reader_read_row_group(r_handle, 0));

    // Row 1
    try expectOk(c_row_reader.zp_row_reader_next(r_handle));
    try std.testing.expectEqual(@as(c_int, 1), c_row_reader.zp_row_reader_get_bool(r_handle, 0));
    try std.testing.expectEqual(@as(i32, 42), c_row_reader.zp_row_reader_get_int32(r_handle, 1));
    try std.testing.expectEqual(@as(i64, 1234567890123), c_row_reader.zp_row_reader_get_int64(r_handle, 2));
    try std.testing.expectApproxEqAbs(@as(f32, 3.14), c_row_reader.zp_row_reader_get_float(r_handle, 3), 0.001);
    try std.testing.expectApproxEqAbs(@as(f64, 2.718281828), c_row_reader.zp_row_reader_get_double(r_handle, 4), 0.0001);
    {
        var data: [*]const u8 = undefined;
        var len: usize = 0;
        try expectOk(c_row_reader.zp_row_reader_get_bytes(r_handle, 5, &data, &len));
        try std.testing.expectEqualStrings("hello", data[0..len]);
    }

    // Row 2
    try expectOk(c_row_reader.zp_row_reader_next(r_handle));
    try std.testing.expectEqual(@as(c_int, 0), c_row_reader.zp_row_reader_get_bool(r_handle, 0));
    try std.testing.expectEqual(@as(i32, -99), c_row_reader.zp_row_reader_get_int32(r_handle, 1));
    try std.testing.expectEqual(@as(i64, -1), c_row_reader.zp_row_reader_get_int64(r_handle, 2));
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), c_row_reader.zp_row_reader_get_float(r_handle, 3), 0.001);
    try std.testing.expectApproxEqAbs(@as(f64, -1.0e10), c_row_reader.zp_row_reader_get_double(r_handle, 4), 0.0001);
    {
        var data: [*]const u8 = undefined;
        var len: usize = 0;
        try expectOk(c_row_reader.zp_row_reader_get_bytes(r_handle, 5, &data, &len));
        try std.testing.expectEqual(@as(usize, 0), len);
    }

    // Row 3: all nulls
    try expectOk(c_row_reader.zp_row_reader_next(r_handle));
    try std.testing.expectEqual(@as(c_int, 1), c_row_reader.zp_row_reader_is_null(r_handle, 0));
    try std.testing.expectEqual(@as(c_int, 1), c_row_reader.zp_row_reader_is_null(r_handle, 1));
    try std.testing.expectEqual(@as(c_int, 1), c_row_reader.zp_row_reader_is_null(r_handle, 2));
    try std.testing.expectEqual(@as(c_int, 1), c_row_reader.zp_row_reader_is_null(r_handle, 3));
    try std.testing.expectEqual(@as(c_int, 1), c_row_reader.zp_row_reader_is_null(r_handle, 4));
    try std.testing.expectEqual(@as(c_int, 1), c_row_reader.zp_row_reader_is_null(r_handle, 5));

    try std.testing.expectEqual(c_err.ZP_ROW_END, c_row_reader.zp_row_reader_next(r_handle));
}

test "C ABI struct with bool field roundtrip" {
    var w_handle: ?*anyopaque = null;
    try expectOk(c_row_writer.zp_row_writer_open_memory(&w_handle));

    const bool_schema = c_row_writer.zp_schema_primitive(w_handle, c_err.ZP_TYPE_BOOL);
    const int_schema = c_row_writer.zp_schema_primitive(w_handle, c_err.ZP_TYPE_INT32);
    const field_names = [_][*:0]const u8{ "flag", "val" };
    const field_schemas = [_]?*const anyopaque{ bool_schema, int_schema };
    const struct_schema = c_row_writer.zp_schema_struct(w_handle, &field_names, &field_schemas, 2);
    try std.testing.expect(struct_schema != null);
    try expectOk(c_row_writer.zp_row_writer_add_column_nested(w_handle, "data", struct_schema));

    try expectOk(c_row_writer.zp_row_writer_begin(w_handle));

    // Row 1: {flag: true, val: 10}
    try expectOk(c_row_writer.zp_row_writer_begin_struct(w_handle, 0));
    try expectOk(c_row_writer.zp_row_writer_set_field_bool(w_handle, 0, 0, 1));
    try expectOk(c_row_writer.zp_row_writer_set_field_int32(w_handle, 0, 1, 10));
    try expectOk(c_row_writer.zp_row_writer_end_struct(w_handle, 0));
    try expectOk(c_row_writer.zp_row_writer_add_row(w_handle));

    // Row 2: {flag: false, val: 20}
    try expectOk(c_row_writer.zp_row_writer_begin_struct(w_handle, 0));
    try expectOk(c_row_writer.zp_row_writer_set_field_bool(w_handle, 0, 0, 0));
    try expectOk(c_row_writer.zp_row_writer_set_field_int32(w_handle, 0, 1, 20));
    try expectOk(c_row_writer.zp_row_writer_end_struct(w_handle, 0));
    try expectOk(c_row_writer.zp_row_writer_add_row(w_handle));

    const written = try finishRowWriter(w_handle);
    defer std.testing.allocator.free(written);

    const r_handle = try openRowReader(written);
    defer c_row_reader.zp_row_reader_close(r_handle);

    try expectOk(c_row_reader.zp_row_reader_read_row_group(r_handle, 0));

    // Row 1
    try expectOk(c_row_reader.zp_row_reader_next(r_handle));
    const val1 = c_row_reader.zp_row_reader_get_value(r_handle, 0);
    try std.testing.expect(val1 != null);
    try std.testing.expectEqual(c_err.ZP_TYPE_STRUCT, c_row_reader.zp_value_get_type(val1));
    const f1_flag = c_row_reader.zp_value_get_struct_field_value(val1, 0);
    try std.testing.expectEqual(@as(c_int, 1), c_row_reader.zp_value_get_bool(f1_flag));
    const f1_val = c_row_reader.zp_value_get_struct_field_value(val1, 1);
    try std.testing.expectEqual(@as(i32, 10), c_row_reader.zp_value_get_int32(f1_val));

    // Row 2
    try expectOk(c_row_reader.zp_row_reader_next(r_handle));
    const val2 = c_row_reader.zp_row_reader_get_value(r_handle, 0);
    const f2_flag = c_row_reader.zp_value_get_struct_field_value(val2, 0);
    try std.testing.expectEqual(@as(c_int, 0), c_row_reader.zp_value_get_bool(f2_flag));
    const f2_val = c_row_reader.zp_value_get_struct_field_value(val2, 1);
    try std.testing.expectEqual(@as(i32, 20), c_row_reader.zp_value_get_int32(f2_val));

    try std.testing.expectEqual(c_err.ZP_ROW_END, c_row_reader.zp_row_reader_next(r_handle));
}

test "C ABI row writer options: compression, kv metadata" {
    if (!build_options.supports_snappy) return;
    var w_handle: ?*anyopaque = null;
    try expectOk(c_row_writer.zp_row_writer_open_memory(&w_handle));

    try expectOk(c_row_writer.zp_row_writer_add_column(w_handle, "x", c_err.ZP_TYPE_INT32));

    // Set compression (SNAPPY = 1)
    try expectOk(c_row_writer.zp_row_writer_set_compression(w_handle, 1));
    // Set row group size
    try expectOk(c_row_writer.zp_row_writer_set_row_group_size(w_handle, 100));
    // Set kv metadata
    try expectOk(c_row_writer.zp_row_writer_set_kv_metadata(w_handle, "author", 6, "test", 4));

    try expectOk(c_row_writer.zp_row_writer_begin(w_handle));

    try expectOk(c_row_writer.zp_row_writer_set_int32(w_handle, 0, 42));
    try expectOk(c_row_writer.zp_row_writer_add_row(w_handle));

    const written = try finishRowWriter(w_handle);
    defer std.testing.allocator.free(written);

    // Read back and verify data + metadata
    const r_handle = try openRowReader(written);
    defer c_row_reader.zp_row_reader_close(r_handle);

    // Verify kv metadata
    var kv_count: c_int = 0;
    try expectOk(c_row_reader.zp_row_reader_get_kv_metadata_count(r_handle, &kv_count));
    try std.testing.expect(kv_count >= 1);

    // Find our "author" key
    var found_author = false;
    var i: c_int = 0;
    while (i < kv_count) : (i += 1) {
        var key_data: [*]const u8 = undefined;
        var key_len: usize = 0;
        if (c_row_reader.zp_row_reader_get_kv_metadata_key(r_handle, i, &key_data, &key_len) == c_err.ZP_OK) {
            if (std.mem.eql(u8, key_data[0..key_len], "author")) {
                var val_data: [*]const u8 = undefined;
                var val_len: usize = 0;
                try expectOk(c_row_reader.zp_row_reader_get_kv_metadata_value(r_handle, i, &val_data, &val_len));
                try std.testing.expectEqualStrings("test", val_data[0..val_len]);
                found_author = true;
            }
        }
    }
    try std.testing.expect(found_author);

    // Verify data
    try expectOk(c_row_reader.zp_row_reader_read_row_group(r_handle, 0));
    try expectOk(c_row_reader.zp_row_reader_next(r_handle));
    try std.testing.expectEqual(@as(i32, 42), c_row_reader.zp_row_reader_get_int32(r_handle, 0));
    try std.testing.expectEqual(c_err.ZP_ROW_END, c_row_reader.zp_row_reader_next(r_handle));
}

// ============================================================================
// C ABI writer round-trip tests for nested types
// ============================================================================

test "C ABI writer: nested list (list<list<int32>>) roundtrip" {
    var w_handle: ?*anyopaque = null;
    try expectOk(c_row_writer.zp_row_writer_open_memory(&w_handle));

    const int32_schema = c_row_writer.zp_schema_primitive(w_handle, c_err.ZP_TYPE_INT32);
    const inner_list = c_row_writer.zp_schema_list(w_handle, int32_schema);
    const outer_list = c_row_writer.zp_schema_list(w_handle, inner_list);
    try expectOk(c_row_writer.zp_row_writer_add_column_nested(w_handle, "matrix", outer_list));

    try expectOk(c_row_writer.zp_row_writer_begin(w_handle));

    // Row 1: [[1,2],[3]]
    try expectOk(c_row_writer.zp_row_writer_begin_list(w_handle, 0)); // outer list
    try expectOk(c_row_writer.zp_row_writer_begin_list(w_handle, 0)); // inner list [1,2]
    try expectOk(c_row_writer.zp_row_writer_append_int32(w_handle, 0, 1));
    try expectOk(c_row_writer.zp_row_writer_append_int32(w_handle, 0, 2));
    try expectOk(c_row_writer.zp_row_writer_end_list(w_handle, 0)); // end inner
    try expectOk(c_row_writer.zp_row_writer_begin_list(w_handle, 0)); // inner list [3]
    try expectOk(c_row_writer.zp_row_writer_append_int32(w_handle, 0, 3));
    try expectOk(c_row_writer.zp_row_writer_end_list(w_handle, 0)); // end inner
    try expectOk(c_row_writer.zp_row_writer_end_list(w_handle, 0)); // end outer
    try expectOk(c_row_writer.zp_row_writer_add_row(w_handle));

    // Row 2: [[10,20,30]]
    try expectOk(c_row_writer.zp_row_writer_begin_list(w_handle, 0));
    try expectOk(c_row_writer.zp_row_writer_begin_list(w_handle, 0));
    try expectOk(c_row_writer.zp_row_writer_append_int32(w_handle, 0, 10));
    try expectOk(c_row_writer.zp_row_writer_append_int32(w_handle, 0, 20));
    try expectOk(c_row_writer.zp_row_writer_append_int32(w_handle, 0, 30));
    try expectOk(c_row_writer.zp_row_writer_end_list(w_handle, 0));
    try expectOk(c_row_writer.zp_row_writer_end_list(w_handle, 0));
    try expectOk(c_row_writer.zp_row_writer_add_row(w_handle));

    const written = try finishRowWriter(w_handle);
    defer std.testing.allocator.free(written);

    // Read back with C ABI reader
    const r_handle = try openRowReader(written);
    defer c_row_reader.zp_row_reader_close(r_handle);

    try expectOk(c_row_reader.zp_row_reader_read_row_group(r_handle, 0));

    // Row 1: [[1,2],[3]]
    try expectOk(c_row_reader.zp_row_reader_next(r_handle));
    const rv0 = c_row_reader.zp_row_reader_get_value(r_handle, 0);
    try std.testing.expectEqual(c_err.ZP_TYPE_LIST, c_row_reader.zp_value_get_type(rv0));
    try std.testing.expectEqual(@as(c_int, 2), c_row_reader.zp_value_get_list_len(rv0));

    const ri0 = c_row_reader.zp_value_get_list_element(rv0, 0);
    try std.testing.expectEqual(c_err.ZP_TYPE_LIST, c_row_reader.zp_value_get_type(ri0));
    try std.testing.expectEqual(@as(c_int, 2), c_row_reader.zp_value_get_list_len(ri0));
    try std.testing.expectEqual(@as(i32, 1), c_row_reader.zp_value_get_int32(c_row_reader.zp_value_get_list_element(ri0, 0)));
    try std.testing.expectEqual(@as(i32, 2), c_row_reader.zp_value_get_int32(c_row_reader.zp_value_get_list_element(ri0, 1)));

    const ri1 = c_row_reader.zp_value_get_list_element(rv0, 1);
    try std.testing.expectEqual(@as(c_int, 1), c_row_reader.zp_value_get_list_len(ri1));
    try std.testing.expectEqual(@as(i32, 3), c_row_reader.zp_value_get_int32(c_row_reader.zp_value_get_list_element(ri1, 0)));

    // Row 2: [[10,20,30]]
    try expectOk(c_row_reader.zp_row_reader_next(r_handle));
    const rv1 = c_row_reader.zp_row_reader_get_value(r_handle, 0);
    try std.testing.expectEqual(@as(c_int, 1), c_row_reader.zp_value_get_list_len(rv1));

    const ri2 = c_row_reader.zp_value_get_list_element(rv1, 0);
    try std.testing.expectEqual(@as(c_int, 3), c_row_reader.zp_value_get_list_len(ri2));
    try std.testing.expectEqual(@as(i32, 10), c_row_reader.zp_value_get_int32(c_row_reader.zp_value_get_list_element(ri2, 0)));
    try std.testing.expectEqual(@as(i32, 30), c_row_reader.zp_value_get_int32(c_row_reader.zp_value_get_list_element(ri2, 2)));
}

test "C ABI writer: list<struct> roundtrip" {
    var w_handle: ?*anyopaque = null;
    try expectOk(c_row_writer.zp_row_writer_open_memory(&w_handle));

    const name_schema = c_row_writer.zp_schema_primitive(w_handle, c_err.ZP_TYPE_BYTES);
    const qty_schema = c_row_writer.zp_schema_primitive(w_handle, c_err.ZP_TYPE_INT32);

    const field_names = [_]?[*:0]const u8{ "name", "qty" };
    const field_schemas = [_]?*const anyopaque{ @ptrCast(name_schema), @ptrCast(qty_schema) };
    const struct_schema = c_row_writer.zp_schema_struct(w_handle, &field_names, &field_schemas, 2);
    const list_schema = c_row_writer.zp_schema_list(w_handle, struct_schema);
    try expectOk(c_row_writer.zp_row_writer_add_column_nested(w_handle, "items", list_schema));

    try expectOk(c_row_writer.zp_row_writer_begin(w_handle));

    // Row 1: [{name:"apple",qty:3},{name:"banana",qty:5}]
    try expectOk(c_row_writer.zp_row_writer_begin_list(w_handle, 0));
    try expectOk(c_row_writer.zp_row_writer_begin_struct(w_handle, 0));
    try expectOk(c_row_writer.zp_row_writer_set_field_bytes(w_handle, 0, 0, "apple", 5));
    try expectOk(c_row_writer.zp_row_writer_set_field_int32(w_handle, 0, 1, 3));
    try expectOk(c_row_writer.zp_row_writer_end_struct(w_handle, 0));
    try expectOk(c_row_writer.zp_row_writer_begin_struct(w_handle, 0));
    try expectOk(c_row_writer.zp_row_writer_set_field_bytes(w_handle, 0, 0, "banana", 6));
    try expectOk(c_row_writer.zp_row_writer_set_field_int32(w_handle, 0, 1, 5));
    try expectOk(c_row_writer.zp_row_writer_end_struct(w_handle, 0));
    try expectOk(c_row_writer.zp_row_writer_end_list(w_handle, 0));
    try expectOk(c_row_writer.zp_row_writer_add_row(w_handle));

    // Row 2: [{name:"cherry",qty:1}]
    try expectOk(c_row_writer.zp_row_writer_begin_list(w_handle, 0));
    try expectOk(c_row_writer.zp_row_writer_begin_struct(w_handle, 0));
    try expectOk(c_row_writer.zp_row_writer_set_field_bytes(w_handle, 0, 0, "cherry", 6));
    try expectOk(c_row_writer.zp_row_writer_set_field_int32(w_handle, 0, 1, 1));
    try expectOk(c_row_writer.zp_row_writer_end_struct(w_handle, 0));
    try expectOk(c_row_writer.zp_row_writer_end_list(w_handle, 0));
    try expectOk(c_row_writer.zp_row_writer_add_row(w_handle));

    const written = try finishRowWriter(w_handle);
    defer std.testing.allocator.free(written);

    // Read back with C ABI reader
    const r_handle = try openRowReader(written);
    defer c_row_reader.zp_row_reader_close(r_handle);

    try expectOk(c_row_reader.zp_row_reader_read_row_group(r_handle, 0));

    // Row 1
    try expectOk(c_row_reader.zp_row_reader_next(r_handle));
    const lv0 = c_row_reader.zp_row_reader_get_value(r_handle, 0);
    try std.testing.expectEqual(c_err.ZP_TYPE_LIST, c_row_reader.zp_value_get_type(lv0));
    try std.testing.expectEqual(@as(c_int, 2), c_row_reader.zp_value_get_list_len(lv0));

    const sv0 = c_row_reader.zp_value_get_list_element(lv0, 0);
    try std.testing.expectEqual(c_err.ZP_TYPE_STRUCT, c_row_reader.zp_value_get_type(sv0));
    const nv0 = c_row_reader.zp_value_get_struct_field_value(sv0, 0);
    try expectValueBytes("apple", nv0);
    try std.testing.expectEqual(@as(i32, 3), c_row_reader.zp_value_get_int32(c_row_reader.zp_value_get_struct_field_value(sv0, 1)));

    const sv1 = c_row_reader.zp_value_get_list_element(lv0, 1);
    const nv1 = c_row_reader.zp_value_get_struct_field_value(sv1, 0);
    try expectValueBytes("banana", nv1);
    try std.testing.expectEqual(@as(i32, 5), c_row_reader.zp_value_get_int32(c_row_reader.zp_value_get_struct_field_value(sv1, 1)));

    // Row 2
    try expectOk(c_row_reader.zp_row_reader_next(r_handle));
    const lv1 = c_row_reader.zp_row_reader_get_value(r_handle, 0);
    try std.testing.expectEqual(@as(c_int, 1), c_row_reader.zp_value_get_list_len(lv1));
    const sv2 = c_row_reader.zp_value_get_list_element(lv1, 0);
    try expectValueBytes("cherry", c_row_reader.zp_value_get_struct_field_value(sv2, 0));
    try std.testing.expectEqual(@as(i32, 1), c_row_reader.zp_value_get_int32(c_row_reader.zp_value_get_struct_field_value(sv2, 1)));
}

test "C ABI: a stream outlives zp_reader_close until it is released" {
    const allocator = std.testing.allocator;
    const buf = try createTestParquetBuffer(allocator);
    defer allocator.free(buf);

    const handle = try openReader(buf);
    var stream: ArrowArrayStream = undefined;
    try expectOk(c_reader.zp_reader_get_stream(handle, &stream));

    // Closed while the stream is open: the stream still reads from the reader, and releasing
    // the stream frees it. Before, the stream read freed memory.
    c_reader.zp_reader_close(handle);
    var batch: ArrowArray = undefined;
    try std.testing.expectEqual(@as(c_int, 0), stream.get_next.?(&stream, &batch));
    try std.testing.expectEqual(@as(i64, 5), batch.length);
    batch.doRelease();
    stream.release.?(&stream);
}

test "page size limit: readColumns and the C stream refuse pages above max_page_size" {
    if (!build_options.supports_zstd) return;
    const allocator = std.testing.allocator;

    // 1000 int64 values in one zstd PLAIN page of 8,000 uncompressed bytes (no dictionary,
    // whose page has its own limit).
    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();
    writer.use_dictionary = false;
    try writer.addColumn("x", parquet.TypeInfo.int64, .{});
    writer.setCompression(.zstd);
    try writer.begin();
    for (0..1000) |i| {
        try writer.setInt64(0, @intCast(i));
        try writer.addRow();
    }
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);

    var reader = try parquet.openBufferDynamic(allocator, buf, .{});
    defer reader.deinit();
    try std.testing.expectError(error.AllocationLimitExceeded, reader.readColumns(0, .{ .limits = .{ .max_page_size = 4096 } }));
    var result = try reader.readColumns(0, .{});
    result.deinit();

    const handle = try openReader(buf);
    defer c_reader.zp_reader_close(handle);
    const options = streamOptions(.{ .max_page_size = 4096 });
    var stream: ArrowArrayStream = undefined;
    try expectOk(c_reader.zp_reader_get_stream_with_options(handle, &options, &stream));
    defer stream.release.?(&stream);
    var batch: ArrowArray = undefined;
    try std.testing.expect(stream.get_next.?(&stream, &batch) != 0);
}

test "zp_row_reader_set_limits sets each limit of the row reads" {
    const allocator = std.testing.allocator;
    const row_reader = parquet.c_api.row_reader;
    // Per column, a page of 8,000 bytes of values: data in `x`, a dictionary in `y`.
    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();
    try writer.addColumn("x", parquet.TypeInfo.int64, .{ .use_dictionary = false });
    try writer.addColumn("y", parquet.TypeInfo.int64, .{ .use_dictionary = true });
    try writer.begin();
    for (0..1000) |i| {
        try writer.setInt64(0, @intCast(i));
        try writer.setInt64(1, @intCast(i));
        try writer.addRow();
    }
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);

    const handle = try openRowReader(buf);
    defer row_reader.zp_row_reader_close(handle);
    for ([_][4]i64{ .{ 4096, 0, 0, 0 }, .{ 0, 4096, 0, 0 }, .{ 0, 0, 4096, 0 }, .{ 0, 0, 0, 1999 } }) |limits| {
        try expectOk(row_reader.zp_row_reader_set_limits(handle, limits[0], limits[1], limits[2], limits[3]));
        try std.testing.expectEqual(c_err.ZP_ERROR_OUT_OF_MEMORY, row_reader.zp_row_reader_read_row_group(handle, 0));
        // A negative limit changes none.
        try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_ARGUMENT, row_reader.zp_row_reader_set_limits(handle, 0, 0, 0, -1));
        try std.testing.expectEqual(c_err.ZP_ERROR_OUT_OF_MEMORY, row_reader.zp_row_reader_read_row_group(handle, 0));
    }
    for ([_][4]i64{ .{ 0, 0, 0, 0 }, .{ 9000, 9000, 1 << 20, 2000 }, @splat(std.math.maxInt(i64)) }) |limits| {
        try expectOk(row_reader.zp_row_reader_set_limits(handle, limits[0], limits[1], limits[2], limits[3]));
        try expectOk(row_reader.zp_row_reader_read_row_group(handle, 0));
    }
}

test "C ABI: each refused call of the row writer records its own message" {
    var handle: ?*anyopaque = null;
    try expectOk(c_row_writer.zp_row_writer_open_memory(&handle));
    defer c_row_writer.zp_row_writer_free(handle);
    const int = c_row_writer.zp_schema_primitive(handle, c_err.ZP_TYPE_INT32);
    try expectOk(c_row_writer.zp_row_writer_add_column_nested(handle, "l", c_row_writer.zp_schema_list(handle, int)));
    try expectOk(c_row_writer.zp_row_writer_begin(handle));

    const invalid_argument = c_err.ZP_ERROR_INVALID_ARGUMENT;
    const invalid_state = c_err.ZP_ERROR_INVALID_STATE;
    try expectRowWriterError(handle, c_row_writer.zp_row_writer_begin_struct(handle, 0), invalid_state, "beginStruct failed: InvalidState");
    try expectRowWriterError(handle, c_row_writer.zp_row_writer_begin_list(handle, -1), invalid_argument, "invalid column index");
    try expectRowWriterError(handle, c_row_writer.zp_row_writer_set_bytes(handle, 0, null, 1), invalid_argument, "null pointer argument");
    try expectRowWriterError(handle, c_row_writer.zp_row_writer_set_field_int32(handle, 0, -1, 1), invalid_argument, "invalid field index");
    try expectRowWriterError(handle, c_row_writer.zp_row_writer_end_struct(handle, 0), invalid_state, "endStruct failed: InvalidState");
    try std.testing.expectEqual(null, c_row_writer.zp_schema_list(handle, null));
    try expectRowWriterError(handle, invalid_argument, invalid_argument, "null pointer argument");
    try std.testing.expectEqual(null, c_row_writer.zp_schema_primitive(handle, 999));
    try expectRowWriterError(handle, invalid_argument, invalid_argument, "unknown column type");
    try std.testing.expectEqual(null, c_row_writer.zp_schema_decimal(handle, 99, 0));
    try expectRowWriterError(handle, invalid_argument, invalid_argument, "decimal precision must be 1-38");
    try std.testing.expectEqual(null, c_row_writer.zp_schema_struct(handle, &.{"a"}, &.{int}, 0));
    try expectRowWriterError(handle, invalid_argument, invalid_argument, "a struct needs at least one field");
    try expectRowWriterError(handle, c_row_writer.zp_row_writer_add_column(handle, null, c_err.ZP_TYPE_INT32), invalid_argument, "null pointer argument");
    try expectOk(c_row_writer.zp_row_writer_begin_list(handle, 0));
    try expectRowWriterError(handle, c_row_writer.zp_row_writer_add_row(handle), invalid_state, "addRow failed: InvalidState");
}

fn expectRowWriterError(handle: ?*anyopaque, rc: c_int, code: c_int, message: []const u8) !void {
    try std.testing.expectEqual(code, rc);
    try std.testing.expectEqual(code, c_row_writer.zp_row_writer_error_code(handle));
    try std.testing.expectEqualStrings(message, std.mem.span(c_row_writer.zp_row_writer_error_message(handle)));
}

test "C ABI: files, column types, statistics, projection and next_all of the row reader" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [128]u8 = undefined;
    const path = try std.fmt.bufPrintSentinel(&path_buf, ".zig-cache/tmp/{s}/rows.parquet", .{tmp.sub_path}, 0);

    // Two row groups of the rows (1, 1.05, "b", [0.07, null]) and (2, null, "a", []).
    {
        var handle: ?*anyopaque = null;
        try expectOk(c_row_writer.zp_row_writer_open_file(path, &handle));
        defer c_row_writer.zp_row_writer_free(handle);
        try expectOk(c_row_writer.zp_row_writer_add_column(handle, "id", c_err.ZP_TYPE_INT64));
        try expectOk(c_row_writer.zp_row_writer_add_column_decimal(handle, "price", 9, 2));
        try expectOk(c_row_writer.zp_row_writer_add_column(handle, "name", c_err.ZP_TYPE_STRING));
        try expectOk(c_row_writer.zp_row_writer_add_column_nested(handle, "fees", c_row_writer.zp_schema_list(handle, c_row_writer.zp_schema_optional(handle, c_row_writer.zp_schema_decimal(handle, 18, 2)))));
        try expectOk(c_row_writer.zp_row_writer_add_column_geometry(handle, "shape", "EPSG:4326", 9));
        try expectOk(c_row_writer.zp_row_writer_add_column_geography(handle, "area", null, 0, 1));
        try expectOk(c_row_writer.zp_row_writer_set_kv_metadata(handle, "k", 1, "v", 1));
        try expectOk(c_row_writer.zp_row_writer_begin(handle));
        for (0..2) |_| {
            for ([_]i32{ 1, 2 }) |id| {
                try expectOk(c_row_writer.zp_row_writer_set_int64(handle, 0, id));
                if (id == 1) try expectOk(c_row_writer.zp_row_writer_set_int32(handle, 1, 105)) else try expectOk(c_row_writer.zp_row_writer_set_null(handle, 1));
                try expectOk(c_row_writer.zp_row_writer_set_bytes(handle, 2, if (id == 1) "b" else "a", 1));
                try expectOk(c_row_writer.zp_row_writer_begin_list(handle, 3));
                if (id == 1) {
                    try expectOk(c_row_writer.zp_row_writer_append_int64(handle, 3, 7));
                    try expectOk(c_row_writer.zp_row_writer_append_null(handle, 3));
                }
                try expectOk(c_row_writer.zp_row_writer_end_list(handle, 3));
                for ([_]c_int{ 4, 5 }) |column| try expectOk(c_row_writer.zp_row_writer_set_null(handle, column));
                try expectOk(c_row_writer.zp_row_writer_add_row(handle));
            }
            try expectOk(c_row_writer.zp_row_writer_flush(handle));
        }
        try expectOk(c_row_writer.zp_row_writer_close(handle));
        var data: [*]const u8 = undefined;
        var len: usize = 0;
        try expectRowWriterError(handle, c_row_writer.zp_row_writer_get_buffer(handle, &data, &len), c_err.ZP_ERROR_INVALID_STATE, "get_buffer is only available for memory writers");
    }

    var handle: ?*anyopaque = null;
    try expectOk(c_row_reader.zp_row_reader_open_file(path, &handle));
    defer c_row_reader.zp_row_reader_close(handle);
    const types = [_]c_int{ c_err.ZP_TYPE_INT64, c_err.ZP_TYPE_DECIMAL, c_err.ZP_TYPE_STRING, c_err.ZP_TYPE_DECIMAL, c_err.ZP_TYPE_GEOMETRY, c_err.ZP_TYPE_GEOGRAPHY };
    for (types, 0..) |want, i| try std.testing.expectEqual(want, c_row_reader.zp_row_reader_get_column_type(handle, @intCast(i)));
    try std.testing.expectEqualStrings("price", std.mem.span(c_row_reader.zp_row_reader_get_column_name(handle, 1).?));
    try std.testing.expectEqual(null, c_row_reader.zp_row_reader_get_column_name(handle, 6));
    try std.testing.expectEqual(9, c_row_reader.zp_row_reader_get_decimal_precision(handle, 1));
    try std.testing.expectEqual(2, c_row_reader.zp_row_reader_get_decimal_scale(handle, 1));
    try std.testing.expectEqual(0, c_row_reader.zp_row_reader_get_decimal_precision(handle, 0));

    // The statistics of row group 1, through both readers.
    var arrow_handle: ?*anyopaque = null;
    try expectOk(c_reader.zp_reader_open_file(path, &arrow_handle));
    defer c_reader.zp_reader_close(arrow_handle);
    inline for (.{ .{ c_reader, "zp_reader", arrow_handle }, .{ c_row_reader, "zp_row_reader", handle } }) |surface| {
        const api, const prefix, const h = surface;
        try std.testing.expectEqual(1, @field(api, prefix ++ "_has_statistics")(h, 1, 1));
        try std.testing.expectEqual(0, @field(api, prefix ++ "_has_statistics")(h, 1, 2));
        var count: i64 = -1;
        try expectOk(@field(api, prefix ++ "_get_null_count")(h, 1, 1, &count));
        try std.testing.expectEqual(1, count);
        try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_ARGUMENT, @field(api, prefix ++ "_get_distinct_count")(h, 1, 2, &count));
        var data: [*]const u8 = undefined;
        var len: usize = 0;
        try expectOk(@field(api, prefix ++ "_get_min_value")(h, 2, 1, &data, &len));
        try std.testing.expectEqualStrings("a", data[0..len]);
        try expectOk(@field(api, prefix ++ "_get_max_value")(h, 2, 1, &data, &len));
        try std.testing.expectEqualStrings("b", data[0..len]);
        var pairs: c_int = 0;
        try expectOk(@field(api, prefix ++ "_get_kv_metadata_count")(h, &pairs));
        const found = for (0..@intCast(pairs)) |i| {
            try expectOk(@field(api, prefix ++ "_get_kv_metadata_key")(h, @intCast(i), &data, &len));
            if (!std.mem.eql(u8, "k", data[0..len])) continue;
            try expectOk(@field(api, prefix ++ "_get_kv_metadata_value")(h, @intCast(i), &data, &len));
            break data[0..len];
        } else return error.TestExpectedPair;
        try std.testing.expectEqualStrings("v", found);
        try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_ARGUMENT, @field(api, prefix ++ "_get_kv_metadata_key")(h, pairs, &data, &len));
        try std.testing.expectEqualStrings("metadata index out of range", std.mem.span(@field(api, prefix ++ "_error_message")(h)));
        try std.testing.expectEqual(c_err.ZP_ERROR_INVALID_ARGUMENT, @field(api, prefix ++ "_error_code")(h));
    }

    // Columns in the order asked for.
    const columns = [_]c_int{ 2, 0 };
    try expectOk(c_row_reader.zp_row_reader_read_row_group_projected(handle, 1, &columns, columns.len));
    try expectOk(c_row_reader.zp_row_reader_next(handle));
    try expectValueBytes("b", c_row_reader.zp_row_reader_get_value(handle, 0));
    try std.testing.expectEqual(1, c_row_reader.zp_row_reader_get_int64(handle, 1));
    try expectOk(c_row_reader.zp_row_reader_read_row_group_projected(handle, 0, &.{3}, 1));
    try expectOk(c_row_reader.zp_row_reader_next(handle));
    const fees = c_row_reader.zp_row_reader_get_value(handle, 0);
    try std.testing.expectEqual(2, c_row_reader.zp_value_get_list_len(fees));
    try std.testing.expectEqual(7, c_row_reader.zp_value_get_int64(c_row_reader.zp_value_get_list_element(fees, 0)));
    try std.testing.expectEqual(1, c_row_reader.zp_value_is_null(c_row_reader.zp_value_get_list_element(fees, 1)));

    // `next_all` finishes the loaded row group, then reads every one.
    try expectOk(c_row_reader.zp_row_reader_set_checksum_validation(handle, 1, 0));
    var rows: usize = 0;
    while (c_row_reader.zp_row_reader_next_all(handle) == c_err.ZP_OK) rows += 1;
    try std.testing.expectEqual(1 + 4, rows);
}

test "C ABI: zp_reader_set_checksum_validation applies to row group reads and to streams opened later" {
    const buf = try createTestParquetBuffer(std.testing.allocator);
    defer std.testing.allocator.free(buf);
    // The id 3, which is stored as it is.
    const at = std.mem.indexOf(u8, buf, &.{ 3, 0, 0, 0, 4, 0, 0, 0, 5, 0, 0, 0 }) orelse return error.TestExpectedValue;
    buf[at] ^= 1;
    const handle = try openReader(buf);
    defer c_reader.zp_reader_close(handle);

    for ([_]c_int{ 0, 1, 0 }) |on| {
        try expectOk(c_reader.zp_reader_set_checksum_validation(handle, on, 0));
        const want = if (on == 0) c_err.ZP_OK else c_err.ZP_ERROR_CHECKSUM;
        var array: ArrowArray = undefined;
        var schema: ArrowSchema = undefined;
        const read = c_reader.zp_reader_read_row_group(handle, 0, null, 0, &array, &schema);
        if (read == c_err.ZP_OK) {
            array.doRelease();
            schema.doRelease();
        }
        try std.testing.expectEqual(want, read);
        var stream: parquet.ArrowArrayStream = undefined;
        try expectOk(c_reader.zp_reader_get_stream(handle, &stream));
        defer stream.release.?(&stream);
        const next = stream.get_next.?(&stream, &array);
        if (next == c_err.ZP_OK) array.doRelease();
        try std.testing.expectEqual(want, next);
    }
}

test "C ABI: strict checksum validation refuses pages without a checksum in both readers" {
    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();
    writer.setWritePageChecksum(false);
    try writer.addColumn("id", .int32, .{});
    try writer.begin();
    try writer.setInt32(0, 7);
    try writer.addRow();
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer std.testing.allocator.free(buf);
    const handle = try openReader(buf);
    defer c_reader.zp_reader_close(handle);
    const rows = try openRowReader(buf);
    defer c_row_reader.zp_row_reader_close(rows);

    const checksum = c_err.ZP_ERROR_CHECKSUM;
    for ([_]struct { validate: c_int, strict: c_int, want: c_int }{
        .{ .validate = 1, .strict = 0, .want = c_err.ZP_OK },
        .{ .validate = 1, .strict = 1, .want = checksum },
        .{ .validate = 0, .strict = 1, .want = c_err.ZP_OK },
    }) |case| {
        try expectOk(c_reader.zp_reader_set_checksum_validation(handle, case.validate, case.strict));
        var array: ArrowArray = undefined;
        var schema: ArrowSchema = undefined;
        const read = c_reader.zp_reader_read_row_group(handle, 0, null, 0, &array, &schema);
        if (read == c_err.ZP_OK) {
            array.doRelease();
            schema.doRelease();
        }
        try std.testing.expectEqual(case.want, read);
        try expectOk(c_row_reader.zp_row_reader_set_checksum_validation(rows, case.validate, case.strict));
        try std.testing.expectEqual(case.want, c_row_reader.zp_row_reader_read_row_group(rows, 0));
    }
}

test "C ABI: an INTERVAL schema node carries its type" {
    var handle: ?*anyopaque = null;
    try expectOk(c_row_writer.zp_row_writer_open_memory(&handle));
    defer c_row_writer.zp_row_writer_free(handle);
    const node: *const parquet.SchemaNode = @ptrCast(@alignCast(c_row_writer.zp_schema_primitive(handle, c_err.ZP_TYPE_INTERVAL).?));
    try std.testing.expectEqualDeep(parquet.SchemaNode.interval(), node.*);
}
