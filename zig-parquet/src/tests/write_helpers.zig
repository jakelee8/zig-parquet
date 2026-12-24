//! Helpers of tests that write a file and read it back.
//!
//! Columnar `data` is a tuple with one slice (or pointer to an array) per column, in column
//! order. Its elements are `bool`, `i32`, `i64`, `f32`, `f64` or bytes, or an optional of one of
//! these for a column with nulls.

const std = @import("std");
const parquet = @import("../lib.zig");

const io = std.testing.io;
const Value = parquet.Value;

/// Frees rows that a reader opened with `std.testing.allocator` returned.
pub fn freeRows(rows: []parquet.Row) void {
    for (rows) |row| row.deinit();
    std.testing.allocator.free(rows);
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
    defer freeRows(rows);
    inline for (data, 0..) |values, column| try expectColumn(rows, column, values);
}

/// Expects `actual` to be null or to hold `expected`: what an empty list or map in a required
/// place may be read as.
pub fn expectNullOr(expected: Value, actual: Value) !void {
    if (!actual.isNull()) try expectValue(expected, actual);
}
