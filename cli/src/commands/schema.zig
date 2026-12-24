//! Schema command - displays parquet file schema in tree format

const std = @import("std");
const parquet = @import("parquet");
const helpers = @import("../helpers.zig");

pub fn run(allocator: std.mem.Allocator, io: std.Io, file_path: []const u8) !void {
    var stdout_buf: [8192]u8 = undefined;
    var stdout_writer = std.Io.File.stdout().writerStreaming(io, &stdout_buf);
    const stdout = &stdout_writer.interface;

    var stderr_buf: [4096]u8 = undefined;
    var stderr_writer = std.Io.File.stderr().writerStreaming(io, &stderr_buf);
    const stderr = &stderr_writer.interface;

    // Open the file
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

    const schema = reader.getSchema();
    if (schema.len == 0) {
        try stderr.writeAll("Error: The file has an empty schema\n");
        try stderr.flush();
        std.process.exit(1);
    }

    // Print root
    const root = schema[0];
    try stdout.print("{f} ({} columns)\n", .{ helpers.text(root.name), root.num_children orelse 0 });

    // Print the leaf columns
    var leaves = try helpers.Leaves.init(allocator, schema);
    defer leaves.deinit();
    var logical_type_buf: [64]u8 = undefined;
    for (leaves.columns, leaves.paths, 0..) |leaf, path, i| {
        const elem = leaf.element;
        const prefix = if (i + 1 == leaves.columns.len) "└── " else "├── ";

        const type_name = helpers.physicalTypeToString(leaf.physicalType());
        const repetition = helpers.repetitionToString(elem.repetition_type);

        try stdout.print("{s}{f}: {s}", .{ prefix, helpers.text(path), type_name });

        if (elem.logical_type) |lt| {
            const lt_str = lt.toDetailedString(&logical_type_buf);
            try stdout.print("/{f}", .{helpers.text(lt_str)});
        }

        try stdout.print(" ({s})", .{repetition});

        if (elem.type_ == .fixed_len_byte_array) {
            if (elem.type_length) |len| {
                try stdout.print(" [len={}]", .{len});
            }
        }

        try stdout.writeAll("\n");
    }
    try stdout.flush();
}
