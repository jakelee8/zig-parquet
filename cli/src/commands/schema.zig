//! Schema command - displays parquet file schema in tree format

const std = @import("std");
const parquet = @import("parquet");
const helpers = @import("../helpers.zig");

pub fn run(allocator: std.mem.Allocator, io: std.Io, file_path: []const u8) !void {
    var stdout_buf: [8192]u8 = undefined;
    var stdout_writer = std.Io.File.stdout().writerStreaming(io, &stdout_buf);
    const stdout = &stdout_writer.interface;

    const file = try helpers.openFile(io, file_path);
    defer file.close(io);

    var reader = try helpers.openReader(allocator, io, file, .{});
    defer reader.deinit();

    const schema = reader.getSchema();
    if (schema.len == 0) try helpers.fail(io, "Error: The file has an empty schema\n", .{});

    // Print root
    const root = schema[0];
    try stdout.print("{f} ({} columns)\n", .{ helpers.text(root.name), root.num_children orelse 0 });

    // Print the leaf columns
    var leaves = try helpers.Leaves.init(allocator, schema, &.{});
    defer leaves.deinit();
    for (leaves.columns, 0..) |leaf, i| {
        const elem = leaf.element;
        const prefix = if (i + 1 == leaves.columns.len) "└── " else "├── ";

        try stdout.print("{s}{f}: ", .{ prefix, leaves.path(i) });
        try helpers.printColumnType(stdout, leaf);

        if (elem.type_ == .fixed_len_byte_array) {
            if (elem.type_length) |len| {
                try stdout.print(" [len={}]", .{len});
            }
        }

        try stdout.writeAll("\n");
    }
    try stdout.flush();
}
