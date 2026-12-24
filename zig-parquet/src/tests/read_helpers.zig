//! Helpers of tests that read files back.

const std = @import("std");
const io = std.testing.io;
const parquet = @import("../lib.zig");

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

/// Closes a writer to a buffer of `std.testing.allocator`, and reads row group 0 of its file.
pub const Written = struct {
    bytes: []u8,
    reader: parquet.DynamicReader,
    rows: []parquet.Row,

    pub fn close(writer: anytype) !Written {
        const allocator = std.testing.allocator;
        try writer.close();
        const bytes = try writer.toOwnedSlice();
        errdefer allocator.free(bytes);
        var reader = try parquet.openBufferDynamic(allocator, bytes, .{});
        errdefer reader.deinit();
        return .{ .bytes = bytes, .reader = reader, .rows = try reader.readAllRows(0) };
    }

    pub fn deinit(self: *Written) void {
        freeRows(std.testing.allocator, self.rows);
        self.reader.deinit();
        std.testing.allocator.free(self.bytes);
    }
};
