//! Head command - displays first N rows of a parquet file

const std = @import("std");
const parquet = @import("parquet");
const cat = @import("cat.zig");
const helpers = @import("../helpers.zig");

pub fn run(allocator: std.mem.Allocator, io: std.Io, file_path: []const u8, num_rows: usize) !void {
    var stdout_buf: [16384]u8 = undefined;
    var stdout_writer = std.Io.File.stdout().writerStreaming(io, &stdout_buf);
    const stdout = &stdout_writer.interface;

    const file = try helpers.openFile(io, file_path);
    defer file.close(io);

    var reader = try helpers.openReader(allocator, io, file, .{});
    defer reader.deinit();

    var columns = try cat.Columns.init(allocator, &reader);
    defer columns.deinit(allocator);

    cat.printTable(allocator, &reader, columns, num_rows, stdout) catch |err| switch (err) {
        error.AllocationLimitExceeded => try helpers.exitAtLimit(io),
        else => return err,
    };
    try stdout.flush();
}
