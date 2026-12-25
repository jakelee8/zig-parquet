//! Helpers of tests that write files and read files back.
//!
//! Columnar `data` is a tuple with one slice (or pointer to an array) per column, in column
//! order. Its elements are `bool`, `i32`, `i64`, `f32`, `f64`, bytes or a `Value`, or an
//! optional of one of the plain types for a column with nulls.

const std = @import("std");
const parquet = @import("../lib.zig");
const RowRange = @import("../core/row_ranges.zig").RowRange;

const format = parquet.format;
const io = std.testing.io;
const page_filter = parquet.page_filter;
const Value = parquet.Value;

pub fn int(v: i32) Value {
    return .{ .int32_val = v };
}

pub fn text(v: []const u8) Value {
    return .{ .bytes_val = v };
}

/// A `DynamicReader` with `std.testing.allocator` over a file at a path, open until `deinit`.
pub const TestFile = struct {
    file: std.Io.File,
    reader: parquet.DynamicReader,

    pub fn open(path: []const u8) !TestFile {
        const file = std.Io.Dir.cwd().openFile(io, path, .{}) catch |err| {
            std.debug.print("Could not open {s} (run from the zig-parquet dir): {}\n", .{ path, err });
            return err;
        };
        errdefer file.close(io);
        return .{ .file = file, .reader = try parquet.openFileDynamic(std.testing.allocator, file, io, .{}) };
    }

    pub fn deinit(self: *TestFile) void {
        self.reader.deinit();
        self.file.close(io);
    }
};

/// Frees the rows of a read and the slice that holds them.
pub fn freeRows(allocator: std.mem.Allocator, rows: []parquet.Row) void {
    for (rows) |row| row.deinit();
    allocator.free(rows);
}

/// A file in a temporary directory of its own.
pub const TmpFile = struct {
    dir: std.testing.TmpDir,
    file: std.Io.File,

    pub fn create() !TmpFile {
        var dir = std.testing.tmpDir(.{});
        errdefer dir.cleanup();
        const file = try dir.dir.createFile(io, "test.parquet", .{ .read = true });
        return .{ .dir = dir, .file = file };
    }

    pub fn deinit(self: *TmpFile) void {
        self.file.close(io);
        self.dir.cleanup();
    }

    pub fn openReader(self: TmpFile) !parquet.DynamicReader {
        return parquet.openFileDynamic(std.testing.allocator, self.file, io, .{});
    }

    /// Writes `data` with a typed `Writer` of `columns` and closes the writer.
    pub fn writeColumns(self: TmpFile, columns: []const parquet.ColumnDef, data: anytype) !void {
        var writer = try parquet.writeToFile(std.testing.allocator, self.file, io, columns);
        defer writer.deinit();
        inline for (data, 0..) |values, column| {
            const T = std.meta.Elem(@TypeOf(values));
            if (@typeInfo(T) == .optional) {
                try writer.writeColumnNullable(@typeInfo(T).optional.child, column, values);
            } else if (T == []const u8 and columns[column].type_ == .fixed_len_byte_array) {
                try writer.writeColumnFixedByteArray(column, values);
            } else {
                try writer.writeColumn(T, column, values);
            }
        }
        try writer.close();
    }
};

/// What a writer to a buffer wrote, and a reader of it.
pub const Written = struct {
    bytes: []u8,
    reader: parquet.DynamicReader,

    pub fn deinit(self: *Written) void {
        self.reader.deinit();
        std.testing.allocator.free(self.bytes);
    }
};

/// Closes `writer`, a `Writer` or `DynamicWriter` to a buffer that allocates with
/// `std.testing.allocator`, and opens what it wrote.
pub fn closeAndOpen(writer: anytype) !Written {
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    errdefer std.testing.allocator.free(bytes);
    return .{ .bytes = bytes, .reader = try parquet.openBufferDynamic(std.testing.allocator, bytes, .{}) };
}

/// What a writer to a buffer wrote, and rows read from it.
pub const ReadBack = struct {
    written: Written,
    rows: []parquet.Row,

    pub fn deinit(self: *ReadBack) void {
        freeRows(std.testing.allocator, self.rows);
        self.written.deinit();
    }
};

/// Closes `writer` as `closeAndOpen` does, and reads row group 0 of its file.
pub fn closeAndRead(writer: anytype) !ReadBack {
    var written = try closeAndOpen(writer);
    errdefer written.deinit();
    const rows = try written.reader.readAllRows(0);
    return .{ .written = written, .rows = rows };
}

fn setValue(writer: *parquet.DynamicWriter, column: usize, value: anytype) !void {
    switch (@TypeOf(value)) {
        bool => try writer.setBool(column, value),
        i32 => try writer.setInt32(column, value),
        i64 => try writer.setInt64(column, value),
        f32 => try writer.setFloat(column, value),
        f64 => try writer.setDouble(column, value),
        else => if (@typeInfo(@TypeOf(value)) == .optional) {
            if (value) |present| try setValue(writer, column, present) else try writer.setNull(column);
        } else try writer.setBytes(column, value),
    }
}

/// Adds one row to `writer` for each index of the columns in `data`.
pub fn addRows(writer: *parquet.DynamicWriter, data: anytype) !void {
    for (0..data[0].len) |row| {
        inline for (data, 0..) |values, column| try setValue(writer, column, values[row]);
        try writer.addRow();
    }
}

/// Expects `actual` to hold `expected`: a `Value`, or a plain value or optional of the types of
/// columnar data. A struct is checked for the fields that `expected` names.
pub fn expectValue(expected: anytype, actual: Value) anyerror!void {
    const T = @TypeOf(expected);
    if (T == Value) {
        switch (expected) {
            .null_val => try std.testing.expect(actual.isNull()),
            .list_val => |items| {
                const got = actual.asList() orelse return error.TestExpectedList;
                try std.testing.expectEqual(items.len, got.len);
                for (items, got) |item, got_item| try expectValue(item, got_item);
            },
            .map_val => |entries| {
                const got = actual.asMap() orelse return error.TestExpectedMap;
                try std.testing.expectEqual(entries.len, got.len);
                for (entries, got) |entry, got_entry| {
                    try expectValue(entry.key, got_entry.key);
                    try expectValue(entry.value, got_entry.value);
                }
            },
            .struct_val => |fields| for (fields) |field| {
                try expectValue(field.value, actual.getField(field.name) orelse return error.TestExpectedField);
            },
            .bytes_val, .fixed_bytes_val => |bytes| try expectValue(bytes, actual),
            inline .bool_val, .int32_val, .int64_val, .float_val, .double_val => |v| try expectValue(v, actual),
        }
    } else switch (T) {
        bool => try std.testing.expectEqual(@as(?bool, expected), actual.asBool()),
        i32 => try std.testing.expectEqual(@as(?i32, expected), actual.asInt32()),
        i64 => try std.testing.expectEqual(@as(?i64, expected), actual.asInt64()),
        f32 => try std.testing.expectEqual(@as(?f32, expected), actual.asFloat()),
        f64 => try std.testing.expectEqual(@as(?f64, expected), actual.asDouble()),
        else => if (@typeInfo(T) == .optional) {
            if (expected) |present| try expectValue(present, actual) else try std.testing.expect(actual.isNull());
        } else {
            try std.testing.expectEqualStrings(expected, actual.asBytes() orelse return error.TestExpectedBytes);
        },
    }
}

/// Expects column `column` of `rows` to hold `expected`, one element per row.
pub fn expectColumn(rows: []const parquet.Row, column: usize, expected: anytype) !void {
    try std.testing.expectEqual(expected.len, rows.len);
    for (expected, rows, 0..) |want, row, i| {
        errdefer std.debug.print("row {d}, column {d}\n", .{ i, column });
        try expectValue(want, row.getColumn(column) orelse return error.TestExpectedColumn);
    }
}

/// Expects row group 0 of `reader` to hold the columns in `data`.
pub fn expectColumns(reader: *parquet.DynamicReader, data: anytype) !void {
    const rows = try reader.readAllRows(0);
    defer freeRows(std.testing.allocator, rows);
    inline for (data, 0..) |values, column| try expectColumn(rows, column, values);
}

/// Expects row group 0 of the file at `path` to hold the columns in `data`.
pub fn expectFile(path: []const u8, data: anytype) !void {
    var file = try TestFile.open(path);
    defer file.deinit();
    try expectColumns(&file.reader, data);
}

/// Expects two values of the same type with the same content. Floats compare by bit pattern,
/// so NaN equals NaN.
pub fn expectValueEqual(expected: Value, actual: Value) !void {
    try std.testing.expectEqual(std.meta.activeTag(expected), std.meta.activeTag(actual));
    switch (expected) {
        .float_val => |x| try std.testing.expectEqual(@as(u32, @bitCast(x)), @as(u32, @bitCast(actual.float_val))),
        .double_val => |x| try std.testing.expectEqual(@as(u64, @bitCast(x)), @as(u64, @bitCast(actual.double_val))),
        .bytes_val => |x| try std.testing.expectEqualStrings(x, actual.bytes_val),
        .fixed_bytes_val => |x| try std.testing.expectEqualStrings(x, actual.fixed_bytes_val),
        .list_val => |x| {
            try std.testing.expectEqual(x.len, actual.list_val.len);
            for (x, actual.list_val) |e, v| try expectValueEqual(e, v);
        },
        .map_val => |x| {
            try std.testing.expectEqual(x.len, actual.map_val.len);
            for (x, actual.map_val) |e, v| {
                try expectValueEqual(e.key, v.key);
                try expectValueEqual(e.value, v.value);
            }
        },
        .struct_val => |x| {
            try std.testing.expectEqual(x.len, actual.struct_val.len);
            for (x, actual.struct_val) |e, v| {
                try std.testing.expectEqualStrings(e.name, v.name);
                try expectValueEqual(e.value, v.value);
            }
        },
        else => try std.testing.expectEqual(expected, actual),
    }
}

/// Expects the same values in the same rows, as `expectValueEqual` compares them.
pub fn expectRowsEqual(want: []const parquet.Row, got: []const parquet.Row) !void {
    try std.testing.expectEqual(want.len, got.len);
    for (want, got) |w, g| {
        try std.testing.expectEqual(w.values.len, g.values.len);
        for (w.values, g.values) |e, v| try expectValueEqual(e, v);
    }
}

/// A `raw` filter producer that returns the ranges in `ctx` (a `*const []const RowRange`).
fn fixedRanges(ctx: *anyopaque, _: ?*const format.ColumnIndex, _: *const format.OffsetIndex, _: u64, allocator: std.mem.Allocator) anyerror!page_filter.RowRanges {
    const ranges: *const []const RowRange = @ptrCast(@alignCast(ctx));
    return page_filter.RowRanges.fromUnsorted(allocator, ranges.*);
}

/// A filter of leaf `column` that selects the rows of `ranges`.
pub fn rangesFilter(column: usize, ranges: *const []const RowRange) parquet.ColumnFilter {
    return page_filter.raw(column, fixedRanges, @ptrCast(@constCast(ranges)));
}

/// Expects `readRowsFiltered(0, filters)` to return the rows of `readAllRows(0)` in `expected`
/// (row ranges, ascending). `reader` allocates with `std.testing.allocator`.
pub fn expectFilteredRows(reader: *parquet.DynamicReader, filters: []const parquet.ColumnFilter, expected: []const RowRange) !void {
    const all = try reader.readAllRows(0);
    defer freeRows(std.testing.allocator, all);
    const rows = try reader.readRowsFiltered(0, filters);
    defer freeRows(std.testing.allocator, rows);

    var at: usize = 0;
    for (expected) |range| {
        const want = all[@intCast(range.first)..@intCast(range.last)];
        try std.testing.expect(rows.len - at >= want.len);
        try expectRowsEqual(want, rows[at..][0..want.len]);
        at += want.len;
    }
    try std.testing.expectEqual(at, rows.len);
}

/// Expects every leaf column of row group 0 to have an offset index of two or more pages whose
/// first rows start at 0 and increase, and a column index with one entry per page.
pub fn expectWriterPages(reader: *parquet.DynamicReader) !void {
    const allocator = std.testing.allocator;
    const rg = &reader.metadata.row_groups[0];
    var pir = parquet.PageIndexReader.init(allocator, reader.getSource());
    for (rg.columns) |*chunk| {
        var oi = (try pir.readOffsetIndex(chunk)) orelse return error.TestExpectedOffsetIndex;
        defer oi.deinit(allocator);
        var ci = (try pir.readColumnIndex(chunk)) orelse return error.TestExpectedColumnIndex;
        defer ci.deinit(allocator);
        const pages = oi.page_locations;
        try std.testing.expect(pages.len >= 2);
        try std.testing.expectEqual(pages.len, ci.null_pages.len);
        try std.testing.expectEqual(@as(i64, 0), pages[0].first_row_index);
        for (pages[1..], pages[0 .. pages.len - 1]) |p, prev| {
            try std.testing.expect(p.first_row_index > prev.first_row_index);
            try std.testing.expectEqual(prev.offset + prev.compressed_page_size, p.offset);
        }
        try std.testing.expect(pages[pages.len - 1].first_row_index < rg.num_rows);
    }
}
