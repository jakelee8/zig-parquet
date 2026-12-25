//! Count command - prints total row count

const std = @import("std");
const parquet = @import("parquet");
const helpers = @import("../helpers.zig");

pub fn run(allocator: std.mem.Allocator, io: std.Io, file_path: []const u8) !void {
    const file = try helpers.openFile(io, file_path);
    defer file.close(io);

    var reader = try helpers.openReader(allocator, io, file, .{});
    defer reader.deinit();

    var stdout_buf: [256]u8 = undefined;
    var stdout_writer = std.Io.File.stdout().writerStreaming(io, &stdout_buf);
    const stdout = &stdout_writer.interface;

    try stdout.print("{}\n", .{try helpers.rowCount(reader.metadata.row_groups)});
    try stdout.flush();
}
