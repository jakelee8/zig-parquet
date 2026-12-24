//! Arrow reads of the test files, against PyArrow and between row group and batch reads.

const std = @import("std");
const format = @import("../format.zig");
const arrow = @import("../arrow.zig");
const compress = @import("../compress/mod.zig");
const test_util = @import("../test_util.zig");
const parquet_reader = @import("../parquet_reader.zig");
const schema_tree = @import("../schema_tree.zig");
const arrow_batch = @import("../arrow_batch.zig");

const readColumns = arrow_batch.readColumns;
const ArrowBatchReader = arrow_batch.ArrowBatchReader;
const Allocator = std.mem.Allocator;
const ArrowArray = arrow.ArrowArray;
const Node = schema_tree.Node;
const buildSchemaTree = schema_tree.buildSchemaTree;
const SeekableReader = parquet_reader.SeekableReader;
const parquetTypeToArrowFormat = @import("export.zig").parquetTypeToArrowFormat;
const FormatBuffer = @import("export.zig").FormatBuffer;
const api_writer_mod = @import("../../api/zig/writer.zig");
const api_reader_mod = @import("../../api/zig/reader.zig");
const decimalOf = @import("arrays.zig").decimalOf;
const arrowDecimalAt = @import("write_values.zig").arrowDecimalAt;

const NestedTotals = struct {
    files: usize = 0,
    pyarrow_errors: usize = 0,
    columns: usize = 0,
    equal: usize = 0,
    differ: usize = 0,
    read_errors: usize = 0,
};

// test-files-arrow/nested_reference.json holds PyArrow's reading of every column of the test
// files that have a list, map or struct column (first 2,000 rows per row group), as canonical
// text; see test-files-arrow/nested_reference.py. generate.py writes it.
test "Arrow arrays match PyArrow on the test files with nested columns" {
    const io = std.testing.io;
    var arena_state = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const json_text = std.Io.Dir.cwd().readFileAlloc(io, "../test-files-arrow/nested_reference.json", arena, .limited(1 << 30)) catch |err| {
        std.debug.print("cannot read ../test-files-arrow/nested_reference.json ({s}); regenerate the test files: cd test-files-arrow && uv run python generate.py\n", .{@errorName(err)});
        return err;
    };
    const reference = try std.json.parseFromSliceLeaky(std.json.Value, arena, json_text, .{});

    const totals = try compareAllFiles(reference.object, null, false, null, 0);
    std.debug.print("\nPyArrow comparison: {d} files ({d} more unreadable by PyArrow), {d} columns: {d} equal, {d} differ, {d} read errors\n", .{
        totals.files, totals.pyarrow_errors, totals.columns, totals.equal, totals.differ, totals.read_errors,
    });
    try std.testing.expectEqual(@as(usize, 0), totals.differ);
    try std.testing.expectEqual(@as(usize, 0), totals.read_errors);
}

test "Arrow batches match PyArrow on the test files with nested columns" {
    const io = std.testing.io;
    var arena_state = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const json_text = try std.Io.Dir.cwd().readFileAlloc(io, "../test-files-arrow/nested_reference.json", arena, .limited(1 << 30));
    const reference = try std.json.parseFromSliceLeaky(std.json.Value, arena, json_text, .{});

    // 7 rows per batch cuts inside pages; 1000 cuts mostly at or near page ends. The second
    // pass reads byte arrays with i64 offsets.
    for ([_]usize{ 7, 1000 }, [_]bool{ false, true }) |batch_rows, large| {
        const totals = try compareAllFiles(reference.object, batch_rows, large, null, 0);
        std.debug.print("\nPyArrow comparison, {d} rows per batch{s}: {d} files, {d} columns: {d} equal, {d} differ, {d} read errors\n", .{
            batch_rows, if (large) ", i64 offsets" else "", totals.files, totals.columns, totals.equal, totals.differ, totals.read_errors,
        });
        try std.testing.expectEqual(@as(usize, 0), totals.differ);
        try std.testing.expectEqual(@as(usize, 0), totals.read_errors);
    }
}

test "Arrow arrays and batches match PyArrow when leaves are decoded on 4 threads" {
    const io = std.testing.io;
    var arena_state = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const json_text = try std.Io.Dir.cwd().readFileAlloc(io, "../test-files-arrow/nested_reference.json", arena, .limited(1 << 30));
    const reference = try std.json.parseFromSliceLeaky(std.json.Value, arena, json_text, .{});

    var threaded: std.Io.Threaded = .init(std.testing.allocator, .{ .async_limit = .limited(3) });
    defer threaded.deinit();

    // Whole row groups, then batches of 7 rows; each without and with read-ahead (one row
    // group per read here, so the batches take rows from the one decoded row group).
    for ([_]?usize{ null, 7 }) |batch_rows| for ([_]usize{ 0, 1 }) |read_ahead| {
        const totals = try compareAllFiles(reference.object, batch_rows, false, threaded.io(), read_ahead);
        std.debug.print("\nPyArrow comparison, 4 threads, {s}{s}: {d} files, {d} columns: {d} equal, {d} differ, {d} read errors\n", .{
            if (batch_rows == null) "row groups" else "7 rows per batch", if (read_ahead > 0) ", read-ahead" else "", totals.files, totals.columns, totals.equal, totals.differ, totals.read_errors,
        });
        try std.testing.expectEqual(@as(usize, 0), totals.differ);
        try std.testing.expectEqual(@as(usize, 0), totals.read_errors);
    };
}

test "Arrow batches spanning row groups equal row group reads on the test files" {
    const io = std.testing.io;
    const allocator = std.testing.allocator;
    var threaded: std.Io.Threaded = .init(allocator, .{ .async_limit = .limited(3) });
    defer threaded.deinit();
    var totals: SpanTotals = .{};
    for ([_][]const u8{ "../test-files-arrow", "../test-files-wild" }) |root| {
        var dir = std.Io.Dir.cwd().openDir(io, root, .{ .iterate = true }) catch continue;
        defer dir.close(io);
        var walker = try dir.walk(allocator);
        defer walker.deinit();
        while (try walker.next(io)) |entry| {
            if (entry.kind != .file or !std.mem.endsWith(u8, entry.basename, ".parquet")) continue;
            if (std.mem.indexOf(u8, entry.path, ".venv") != null) continue;
            try compareSpanningBatches(entry.dir, entry.basename, &totals, threaded.io());
        }
    }
    std.debug.print("\nbatches spanning row groups: {d} files with several row groups, {d} columns equal to row group reads ({d} columns with row group read errors skipped)\n", .{ totals.files, totals.columns, totals.skipped });
    try std.testing.expect(totals.columns > 0);
}

const SpanTotals = struct {
    files: usize = 0,
    columns: usize = 0,
    skipped: usize = 0,
};

/// Reads each column of a file with several row groups row group by row group and in batches
/// of 7 and 1000 rows, which span row groups, without and with read-ahead on `ahead_io`, and
/// checks that the first rows agree. Only columns whose row groups all read without error are
/// compared.
fn compareSpanningBatches(dir: std.Io.Dir, basename: []const u8, totals: *SpanTotals, ahead_io: std.Io) !void {
    const io = std.testing.io;
    // Rows compared per column, from the start of the file.
    const max_rows = 3000;
    var arena_state = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const file = dir.openFile(io, basename, .{}) catch return;
    defer file.close(io);
    var reader = @import("../../lib.zig").openFileDynamic(arena, file, io, .{}) catch return;
    defer reader.deinit();
    const md = reader.metadata;
    if (md.row_groups.len < 2) return;
    const tree = buildSchemaTree(arena, md.schema) catch return;
    totals.files += 1;

    for (tree, 0..) |*node, c| {
        const compared = expectSpanningBatchesMatch(reader.getSource(), md, node, c, max_rows, &.{ 7, 1000 }, ahead_io) catch |err| {
            std.debug.print("spanning batches: {s} column {d}: {s}\n", .{ basename, c, @errorName(err) });
            return err;
        };
        if (compared) totals.columns += 1 else totals.skipped += 1;
    }
}

/// Reads the first `max_rows` rows of column `c` row group by row group, and in batches of
/// each size in `batch_sizes` (which span row groups), and checks that they agree. Returns
/// false, comparing nothing, when a row group read fails.
fn expectSpanningBatchesMatch(source: SeekableReader, md: format.FileMetaData, node: *const Node, c: usize, max_rows: usize, batch_sizes: []const usize, ahead_io: ?std.Io) !bool {
    const allocator = std.testing.allocator;
    var expected: std.Io.Writer.Allocating = .init(allocator);
    defer expected.deinit();
    var written: usize = 0;
    for (0..md.row_groups.len) |rg| {
        if (written == max_rows) break;
        var result = readColumns(allocator, source, md, rg, .{ .columns = &.{c} }) catch return false;
        defer result.deinit();
        const arr = &result.arrays[0];
        const rows = @min(@as(usize, @intCast(arr.length)), max_rows - written);
        for (0..rows) |i| {
            try canonEntry(&expected.writer, md.schema, node, arr, i, false);
            try expected.writer.writeByte('\n');
        }
        written += rows;
    }

    // Each batch size without read-ahead, then, with `ahead_io`, with 1 and 3 row groups
    // decoded ahead; and with `ahead_io`, one batch per row group with 2 decoded ahead.
    const reads_per_size: usize = if (ahead_io == null) 1 else 3;
    const reads = batch_sizes.len * reads_per_size + @intFromBool(ahead_io != null);
    for (0..reads) |r| {
        const batch_rows: ?usize = if (r < batch_sizes.len * reads_per_size) batch_sizes[r / reads_per_size] else null;
        const read_ahead: usize = if (batch_rows == null) 2 else ([_]usize{ 0, 1, 3 })[r % reads_per_size];
        var got: std.Io.Writer.Allocating = .init(allocator);
        defer got.deinit();
        var batches = try ArrowBatchReader.init(allocator, source, md, .{
            .columns = &.{c},
            .batch_rows = batch_rows,
            .io = if (read_ahead > 0) ahead_io else null,
            .read_ahead = read_ahead,
        });
        defer batches.deinit();
        var got_rows: usize = 0;
        while (got_rows < written) {
            var result = (try batches.next()) orelse break;
            defer result.deinit();
            const arr = &result.arrays[0];
            const len: usize = @intCast(arr.length);
            // Every batch but the last has batch_rows rows.
            if (batch_rows) |b| if (got_rows + len < written) try std.testing.expectEqual(b, len);
            const rows = @min(len, written - got_rows);
            for (0..rows) |i| {
                try canonEntry(&got.writer, md.schema, node, arr, i, false);
                try got.writer.writeByte('\n');
            }
            got_rows += rows;
        }
        std.testing.expectEqualStrings(expected.written(), got.written()) catch |err| {
            std.debug.print("{?d} rows per batch, {d} row groups ahead, differ from row group reads\n", .{ batch_rows, read_ahead });
            return err;
        };
    }
    return true;
}

test "with read-ahead, an error in a row group is returned by the first batch that takes rows from it" {
    const allocator = std.testing.allocator;

    // 30 rows in row groups of 10; the page header of row group 1 is overwritten.
    var writer = try api_writer_mod.createBufferDynamic(allocator);
    defer writer.deinit();
    try writer.addColumn("x", @import("../dynamic_writer.zig").TypeInfo.int64, .{});
    writer.setRowGroupSize(10);
    try writer.begin();
    for (0..30) |i| {
        try writer.setInt64(0, @intCast(i));
        try writer.addRow();
    }
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    {
        var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
        defer dr.deinit();
        try std.testing.expectEqual(@as(usize, 3), dr.metadata.row_groups.len);
        const offset: usize = @intCast(dr.metadata.row_groups[1].columns[0].meta_data.?.data_page_offset);
        @memset(buf[offset..][0..16], 0xff);
    }
    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();

    var threaded: std.Io.Threaded = .init(allocator, .{ .async_limit = .limited(3) });
    defer threaded.deinit();

    // Batches of 4: rows 0-3 and 4-7, then rows 8-11 need row group 1. One batch per row
    // group: row group 0, then row group 1. The same holds without read-ahead. Row group 2
    // may still be decoding when `deinit` runs.
    for ([_]?usize{ 4, null }) |batch_rows| for ([_]usize{ 0, 1, 2 }) |read_ahead| {
        var batches = try ArrowBatchReader.init(allocator, dr.getSource(), dr.metadata, .{
            .batch_rows = batch_rows,
            .io = threaded.io(),
            .read_ahead = read_ahead,
        });
        defer batches.deinit();
        var first: i64 = 0;
        const ok_batches: usize = if (batch_rows == null) 1 else 2;
        for (0..ok_batches) |_| {
            var result = (try batches.next()).?;
            defer result.deinit();
            const values: [*]const i64 = @ptrCast(@alignCast(result.arrays[0].buffers[1].?));
            try std.testing.expectEqual(first, values[0]);
            first += result.arrays[0].length;
        }
        if (batches.next()) |result| {
            var r = result;
            if (r) |*b| b.deinit();
            return error.TestUnexpectedResult;
        } else |_| {}
    };

    try std.testing.expectError(error.InvalidArgument, ArrowBatchReader.init(allocator, dr.getSource(), dr.metadata, .{ .read_ahead = 1 }));
}

test "after an error a batch reader returns no more batches" {
    const allocator = std.testing.allocator;

    var writer = try api_writer_mod.createBufferDynamic(allocator);
    defer writer.deinit();
    try writer.addColumn("x", @import("../dynamic_writer.zig").TypeInfo.int64, .{});
    try writer.begin();
    for (0..4) |i| {
        try writer.setInt64(0, @intCast(i));
        try writer.addRow();
    }
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();

    var failing: std.testing.FailingAllocator = .init(allocator, .{});
    var batches = try ArrowBatchReader.init(failing.allocator(), dr.getSource(), dr.metadata, .{ .batch_rows = 2 });
    defer batches.deinit();
    failing.fail_index = failing.alloc_index;
    try std.testing.expectError(error.OutOfMemory, batches.next());
    failing.fail_index = std.math.maxInt(usize);
    try std.testing.expectError(error.InvalidState, batches.next());
}

test "with read-ahead, a row count that the column data does not have is refused" {
    const allocator = std.testing.allocator;

    var writer = try api_writer_mod.createBufferDynamic(allocator);
    defer writer.deinit();
    try writer.addColumn("x", @import("../dynamic_writer.zig").TypeInfo.int64, .{});
    try writer.begin();
    try writer.setInt64(0, 1);
    try writer.addRow();
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();
    dr.metadata.row_groups[0].num_rows = std.math.maxInt(i64);

    var batches = try ArrowBatchReader.init(allocator, dr.getSource(), dr.metadata, .{
        .batch_rows = null,
        .io = std.testing.io,
        .read_ahead = 1,
    });
    defer batches.deinit();
    try std.testing.expectError(error.InvalidRowCount, batches.next());
}

test "batches of list and map columns span row groups" {
    const allocator = std.testing.allocator;

    // 50 rows in row groups of 10. scores: optional list<int32>, null every 7th row and
    // empty every 5th; attrs: map<string, int32> with 0 to 3 entries.
    var writer = try api_writer_mod.createBufferDynamic(allocator);
    defer writer.deinit();
    const element = try writer.allocSchemaNode(.{ .int32 = .{} });
    const list = try writer.allocSchemaNode(.{ .list = element });
    const scores = try writer.allocSchemaNode(.{ .optional = list });
    try writer.addColumnNested("scores", scores, .{});
    const key = try writer.allocSchemaNode(.{ .byte_array = .{ .logical = .string } });
    const value = try writer.allocSchemaNode(.{ .int32 = .{} });
    const map = try writer.allocSchemaNode(.{ .map = .{ .key = key, .value = value } });
    try writer.addColumnNested("attrs", map, .{});
    writer.setRowGroupSize(10);
    try writer.begin();
    var key_buf: [16]u8 = undefined;
    for (0..50) |i| {
        if (i % 7 == 3) {
            try writer.setNull(0);
        } else {
            try writer.beginList(0);
            if (i % 5 != 0) for (0..i % 4 + 1) |j| try writer.appendNestedValue(0, .{ .int32_val = @intCast(i * 10 + j) });
            try writer.endList(0);
        }
        try writer.beginMap(1);
        for (0..i % 4) |j| {
            try writer.beginMapEntry(1);
            try writer.appendNestedBytes(1, try std.fmt.bufPrint(&key_buf, "k{d}_{d}", .{ i, j }));
            try writer.appendNestedValue(1, .{ .int32_val = @intCast(j) });
            try writer.endMapEntry(1);
        }
        try writer.endMap(1);
        try writer.addRow();
    }
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);

    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();
    try std.testing.expectEqual(@as(usize, 5), dr.metadata.row_groups.len);
    var threaded: std.Io.Threaded = .init(allocator, .{ .async_limit = .limited(3) });
    defer threaded.deinit();
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const tree = try buildSchemaTree(arena.allocator(), dr.metadata.schema);
    for (tree, 0..) |*node, c| {
        try std.testing.expect(try expectSpanningBatchesMatch(dr.getSource(), dr.metadata, node, c, 50, &.{ 1, 3, 7, 13, 50 }, threaded.io()));
    }
}

/// Writes the first `max_rows` rows of column `c` of row group `rg`, one per line, read
/// whole (`batch_rows` null) or through an `ArrowBatchReader`.
fn canonColumn(
    allocator: Allocator,
    w: *std.Io.Writer,
    source: SeekableReader,
    md: format.FileMetaData,
    node: *const Node,
    rg: usize,
    c: usize,
    batch_rows: ?usize,
    large: bool,
    max_rows: usize,
    decode_io: ?std.Io,
    read_ahead: usize,
) !void {
    if (batch_rows == null and read_ahead == 0) {
        var result = try readColumns(allocator, source, md, rg, .{ .columns = &.{c}, .io = decode_io });
        defer result.deinit();
        const arr = &result.arrays[0];
        const rows = @min(@as(usize, @intCast(arr.length)), max_rows);
        for (0..rows) |i| {
            if (i > 0) try w.writeByte('\n');
            try canonEntry(w, md.schema, node, arr, i, false);
        }
        return;
    }
    var batches = try ArrowBatchReader.init(allocator, source, md, .{ .columns = &.{c}, .row_groups = &.{rg}, .batch_rows = batch_rows, .large_offsets = large, .io = decode_io, .read_ahead = read_ahead });
    defer batches.deinit();
    var written: usize = 0;
    while (written < max_rows) {
        var result = (try batches.next()) orelse break;
        defer result.deinit();
        const arr = &result.arrays[0];
        if (batch_rows) |b| if (arr.length > b) return error.TestUnexpectedResult;
        const rows = @min(@as(usize, @intCast(arr.length)), max_rows - written);
        for (0..rows) |i| {
            if (written > 0) try w.writeByte('\n');
            try canonEntry(w, md.schema, node, arr, i, large);
            written += 1;
        }
    }
}

/// Compares every file of `reference` with PyArrow's reading of it (`compareFileWithReference`).
/// The files are compared as tasks of `std.testing.io`, so several at a time; leaks fail the
/// comparison of the file that leaked.
fn compareAllFiles(reference: std.json.ObjectMap, batch_rows: ?usize, large: bool, decode_io: ?std.Io, read_ahead: usize) !NestedTotals {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const FileJob = struct {
        path: []const u8,
        columns: std.json.ObjectMap,
        totals: NestedTotals = .{},
        err: ?anyerror = null,

        /// Uses an allocator of its own, so that jobs on different threads do not wait on
        /// one allocator's lock; it fails the job when memory leaks. The allocator records
        /// no stack traces: on macOS, capturing one per allocation made the 7-row batch pass
        /// take about 90 s for each of the largest files.
        fn run(job: *@This(), rows: ?usize, large_offsets: bool, dio: ?std.Io, ahead: usize) void {
            var gpa: test_util.LeakCheckAllocator = .init;
            compareFileWithReference(gpa.allocator(), job.path, job.columns, &job.totals, rows, large_offsets, dio, ahead) catch |e| {
                job.err = e;
            };
            if (gpa.deinit() == .leak and job.err == null) job.err = error.MemoryLeak;
        }
    };

    var totals: NestedTotals = .{};
    var jobs: std.ArrayList(FileJob) = .empty;
    defer jobs.deinit(allocator);
    var it = reference.iterator();
    while (it.next()) |entry| {
        const columns = entry.value_ptr.*.object;
        if (columns.get("error") != null) {
            totals.pyarrow_errors += 1;
            continue;
        }
        try jobs.append(allocator, .{ .path = entry.key_ptr.*, .columns = columns });
    }
    var group: std.Io.Group = .init;
    for (jobs.items) |*job| group.async(io, FileJob.run, .{ job, batch_rows, large, decode_io, read_ahead });
    try group.await(io);

    totals.files = jobs.items.len;
    for (jobs.items) |job| {
        if (job.err) |e| return e;
        totals.columns += job.totals.columns;
        totals.equal += job.totals.equal;
        totals.differ += job.totals.differ;
        totals.read_errors += job.totals.read_errors;
    }
    return totals;
}

fn compareFileWithReference(allocator: Allocator, path: []const u8, reference: std.json.ObjectMap, totals: *NestedTotals, batch_rows: ?usize, large: bool, decode_io: ?std.Io, read_ahead: usize) !void {
    const io = std.testing.io;
    // The reader and the Arrow read use `allocator`, which fails the file's job on a leak; the
    // arena holds the test's own text.
    var arena_state = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const file = try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    var reader = @import("../../lib.zig").openFileDynamic(allocator, file, io, .{}) catch |err| {
        totals.read_errors += 1;
        std.debug.print("READ ERROR {s}: {s}\n", .{ path, @errorName(err) });
        return;
    };
    defer reader.deinit();
    const md = reader.metadata;
    const tree = buildSchemaTree(arena, md.schema) catch |err| {
        totals.read_errors += 1;
        std.debug.print("READ ERROR {s}: schema: {s}\n", .{ path, @errorName(err) });
        return;
    };

    for (0..md.row_groups.len) |rg| {
        for (tree, 0..) |*node, c| {
            var key_buf: [32]u8 = undefined;
            const key = try std.fmt.bufPrint(&key_buf, "{d}:{d}", .{ rg, c });
            const expected = (reference.get(key) orelse continue).string;
            const chunks = md.row_groups[rg].columns[node.physical_start..][0..node.physical_count];
            const readable = for (chunks) |chunk| {
                if (!compress.isSupported(chunk.meta_data.?.codec)) break false;
            } else true;
            if (!readable) continue;
            totals.columns += 1;

            var out: std.Io.Writer.Allocating = .init(allocator);
            defer out.deinit();
            canonColumn(allocator, &out.writer, reader.getSource(), md, node, rg, c, batch_rows, large, 2000, decode_io, read_ahead) catch |err| {
                totals.read_errors += 1;
                std.debug.print("READ ERROR {s} {s} ({s}): {s}\n", .{ path, key, md.schema[node.schema_idx].name, @errorName(err) });
                continue;
            };
            const got = out.written();
            if (std.mem.eql(u8, got, expected)) {
                totals.equal += 1;
            } else {
                totals.differ += 1;
                var gl = std.mem.splitScalar(u8, got, '\n');
                var el = std.mem.splitScalar(u8, expected, '\n');
                var row: usize = 0;
                while (true) : (row += 1) {
                    const g = gl.next();
                    const e = el.next();
                    if (g == null and e == null) break;
                    if (g == null or e == null or !std.mem.eql(u8, g.?, e.?)) {
                        const gs = g orelse "<none>";
                        const es = e orelse "<none>";
                        const at = std.mem.indexOfDiff(u8, gs, es) orelse 0;
                        std.debug.print("DIFF {s} {s} ({s}) row {d}, from character {d}:\n  zig     {s}\n  pyarrow {s}\n", .{
                            path, key, md.schema[node.schema_idx].name, row, at, window(gs, at), window(es, at),
                        });
                        break;
                    }
                }
            }
        }
    }
}

/// Up to 80 characters before and 120 from `at`.
fn window(s: []const u8, at: usize) []const u8 {
    const start = at -| 80;
    return s[@min(start, s.len)..@min(at + 120, s.len)];
}

/// Writes entry `i` of `arr` (the Arrow array of `node`) in the canonical text of
/// test-files-arrow/nested_reference.py.
/// `large`: BYTE_ARRAY leaves have i64 offsets.
pub fn canonEntry(w: *std.Io.Writer, schema: []const format.SchemaElement, node: *const Node, arr: *const ArrowArray, i: usize, large: bool) !void {
    if (arr.buffers[0]) |v| {
        const bits: [*]const u8 = @ptrCast(v);
        if ((bits[i / 8] >> @intCast(i % 8)) & 1 == 0) return w.writeAll("n");
    }
    switch (node.kind) {
        .leaf => try canonLeaf(w, schema[node.schema_idx], arr, i, large),
        .struct_ => {
            try w.writeByte('{');
            for (node.children, 0..) |*child, k| {
                if (k > 0) try w.writeByte(',');
                try canonEntry(w, schema, child, arr.children.?[k], i, large);
            }
            try w.writeByte('}');
        },
        .list, .map => {
            const offsets: [*]const i32 = @ptrCast(@alignCast(arr.buffers[1].?));
            const child = arr.children.?[0];
            try w.writeByte('[');
            const start: usize = @intCast(offsets[i]);
            const end: usize = @intCast(offsets[i + 1]);
            for (start..end) |j| {
                if (j > start) try w.writeByte(',');
                if (node.kind == .list) {
                    try canonEntry(w, schema, &node.children[0], child, j, large);
                } else {
                    const entries = &node.children[0];
                    try w.writeByte('(');
                    try canonEntry(w, schema, &entries.children[0], child.children.?[0], j, large);
                    try w.writeByte(':');
                    try canonEntry(w, schema, &entries.children[1], child.children.?[1], j, large);
                    try w.writeByte(')');
                }
            }
            try w.writeByte(']');
        },
    }
}

/// How nested_reference.py writes a leaf of this schema element (from PyArrow's type for it).
const LeafCategory = enum { boolean, int, float, double, bytes, decimal, other };

fn leafCategory(elem: format.SchemaElement) LeafCategory {
    if (decimalOf(elem) != null) return .decimal;
    const physical = elem.type_ orelse return .other;
    return switch (physical) {
        .boolean => .boolean,
        .int32, .int64 => blk: {
            if (elem.logical_type) |lt| break :blk if (lt == .int) .int else .other;
            if (elem.converted_type) |ct| break :blk if (ct >= format.ConvertedType.UINT_8 and ct <= format.ConvertedType.INT_64) .int else .other;
            break :blk .int;
        },
        .float => .float,
        .double => .double,
        .byte_array => blk: {
            if (elem.logical_type) |lt| if (lt == .decimal) break :blk .other;
            if (elem.converted_type) |ct| if (ct == format.ConvertedType.DECIMAL) break :blk .other;
            break :blk .bytes;
        },
        .fixed_len_byte_array => blk: {
            if (elem.logical_type) |lt| break :blk if (lt == .uuid) .bytes else .other;
            if (elem.converted_type != null) break :blk .other;
            break :blk .bytes;
        },
        .int96 => .other,
    };
}

fn canonLeaf(w: *std.Io.Writer, elem: format.SchemaElement, arr: *const ArrowArray, i: usize, large: bool) !void {
    const data: [*]const u8 = @ptrCast(arr.buffers[1].?);
    switch (leafCategory(elem)) {
        .boolean => try w.writeAll(if ((data[i / 8] >> @intCast(i % 8)) & 1 == 1) "t" else "f"),
        // Read in the width of the exported format, as a consumer does. nested_reference.py
        // writes unsigned values of 32 and 64 bits as signed ones.
        .int => {
            var buf: FormatBuffer = undefined;
            const fmt = try parquetTypeToArrowFormat(&buf, elem);
            const v: i64 = switch (fmt[0]) {
                'c' => std.mem.bytesToValue(i8, data[i..][0..1]),
                'C' => data[i],
                's' => std.mem.bytesToValue(i16, data[i * 2 ..][0..2]),
                'S' => std.mem.bytesToValue(u16, data[i * 2 ..][0..2]),
                'i', 'I' => std.mem.bytesToValue(i32, data[i * 4 ..][0..4]),
                'l', 'L' => std.mem.bytesToValue(i64, data[i * 8 ..][0..8]),
                else => return error.UnsupportedType,
            };
            try w.print("i{d}", .{v});
        },
        .float => try writeDouble(w, std.mem.bytesToValue(f32, data[i * 4 ..][0..4])),
        .double => try writeDouble(w, std.mem.bytesToValue(f64, data[i * 8 ..][0..8])),
        .decimal => try w.print("e{d}", .{arrowDecimalAt(data, if (decimalOf(elem).?.precision <= 38) 16 else 32, i)}),
        .bytes => {
            try w.writeByte('x');
            const bytes = if (elem.type_.? == .byte_array) blk: {
                const values: [*]const u8 = @ptrCast(arr.buffers[2].?);
                if (large) {
                    const offsets: [*]const i64 = @ptrCast(@alignCast(data));
                    break :blk values[@intCast(offsets[i])..@intCast(offsets[i + 1])];
                }
                const offsets: [*]const i32 = @ptrCast(@alignCast(data));
                break :blk values[@intCast(offsets[i])..@intCast(offsets[i + 1])];
            } else blk: {
                const width: usize = @intCast(elem.type_length.?);
                break :blk data[i * width ..][0..width];
            };
            for (bytes) |b| try w.print("{x:0>2}", .{b});
        },
        .other => try w.writeByte('v'),
    }
}

fn writeDouble(w: *std.Io.Writer, v: f64) !void {
    try w.writeByte('d');
    for (std.mem.toBytes(std.mem.nativeToLittle(u64, @bitCast(v)))) |b| try w.print("{x:0>2}", .{b});
}
