//! Head command - displays first N rows of a parquet file

const std = @import("std");
const parquet = @import("parquet");
const cat = @import("cat.zig");

pub fn run(allocator: std.mem.Allocator, io: std.Io, file_path: []const u8, num_rows: usize) !void {
    var stdout_buf: [16384]u8 = undefined;
    var stdout_writer = std.Io.File.stdout().writerStreaming(io, &stdout_buf);
    const stdout = &stdout_writer.interface;

    var stderr_buf: [4096]u8 = undefined;
    var stderr_writer = std.Io.File.stderr().writerStreaming(io, &stderr_buf);
    const stderr = &stderr_writer.interface;

    const file = std.Io.Dir.cwd().openFile(io, file_path, .{}) catch |err| {
        try stderr.print("Error: Cannot open file '{s}': {}\n", .{ file_path, err });
        try stderr.flush();
        std.process.exit(1);
    };
    defer file.close(io);

    var reader = parquet.openFileDynamic(allocator, file, io, .{}) catch |err| {
        try stderr.print("Error: Cannot read parquet file: {}\n", .{err});
        try stderr.flush();
        std.process.exit(1);
    };
    defer reader.deinit();

    const column_names = try cat.getTopLevelColumnNames(allocator, reader.getSchema());
    defer allocator.free(column_names);

    cat.printTable(allocator, &reader, column_names, num_rows, stdout) catch |err| switch (err) {
        error.AllocationLimitExceeded => {
            try stderr.writeAll("Error: a row group is larger than pqi reads at once\n");
            try stderr.flush();
            std.process.exit(1);
        },
        else => return err,
    };
    try stdout.flush();
}
