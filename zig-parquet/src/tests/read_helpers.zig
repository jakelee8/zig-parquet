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
