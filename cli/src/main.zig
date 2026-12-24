//! pqi - Parquet file inspection CLI
//!
//! Commands:
//!   pqi schema <file>                   Show schema
//!   pqi head <file> [-n NUM]            Show first N rows (default 5)
//!   pqi cat <file> [--json] [--max-values NUM]  Output all rows
//!   pqi stats <file>                    Show file statistics
//!   pqi count <file>                    Print row count
//!   pqi rowgroups <file>                Show row group details
//!   pqi size <file>                     Show file size breakdown
//!   pqi column <file> [columns...]      Column detail across row groups
//!   pqi validate <file>                 Validate file integrity

const std = @import("std");
const parquet = @import("parquet");
const build_options = @import("build_options");
const helpers = @import("helpers.zig");

const version = build_options.version;

pub fn main(init: std.process.Init) !void {
    // init.gpa is DebugAllocator in Debug mode. Its per-allocation stack
    // trace capture uses DWARF unwinding as of Zig 0.16 (previously
    // frame-pointer walking), which is ~1000× slower per frame. On files
    // with hot allocation paths (e.g. ~440k dupes in the FLBA column
    // decoder for covid.snappy.parquet), Debug-mode pqi appears to hang.
    // pqi is a short-lived CLI; process-exit cleanup makes leak tracking
    // here low-value. Pick a fast general-purpose allocator for all modes.
    const allocator = std.heap.smp_allocator;
    const io = init.io;

    const args = try init.minimal.args.toSlice(allocator);

    if (args.len < 2) {
        try printUsage(io);
        std.process.exit(1);
    }

    const name = args[1];

    if (std.meta.stringToEnum(Command, name)) |command| {
        if (args.len < 3) try helpers.fail(io, "Error: {s} command requires a file path\n", .{name});
        try runCommand(allocator, io, command, args[2..]);
    } else if (std.mem.eql(u8, name, "version") or std.mem.eql(u8, name, "--version")) {
        try printVersion(io);
    } else if (std.mem.eql(u8, name, "--help") or std.mem.eql(u8, name, "-h")) {
        try printUsage(io);
    } else {
        var buf: [4096]u8 = undefined;
        var file_writer = std.Io.File.stderr().writerStreaming(io, &buf);
        try file_writer.interface.print("Unknown command: {s}\n\n", .{name});
        try file_writer.interface.flush();
        try printUsage(io);
        std.process.exit(1);
    }
}

/// The commands that read a file.
const Command = enum { schema, head, cat, stats, count, rowgroups, size, column, validate, @"page-index" };

/// Runs `command` on `args`, the arguments after it, of which there is at least one.
fn runCommand(allocator: std.mem.Allocator, io: std.Io, command: Command, args: []const [:0]const u8) !void {
    const file_path = args[0];
    const options = args[1..];
    switch (command) {
        .schema => try @import("commands/schema.zig").run(allocator, io, file_path),
        .head => {
            const num_rows = try numberOption(io, options, "-n") orelse 5;
            try @import("commands/head.zig").run(allocator, io, file_path, num_rows);
        },
        .cat => {
            var json_mode = false;
            for (options) |arg| {
                if (std.mem.eql(u8, arg, "--json")) json_mode = true;
            }
            const cat_cmd = @import("commands/cat.zig");
            const max_values = try numberOption(io, options, "--max-values") orelse cat_cmd.default_max_values;
            try cat_cmd.run(allocator, io, file_path, json_mode, max_values);
        },
        .stats => try @import("commands/stats.zig").run(allocator, io, file_path),
        .count => try @import("commands/count.zig").run(allocator, io, file_path),
        .rowgroups => try @import("commands/rowgroups.zig").run(allocator, io, file_path),
        .size => try @import("commands/size.zig").run(allocator, io, file_path),
        .column => try @import("commands/column.zig").run(allocator, io, file_path, options),
        .validate => {
            // The file is the last argument that is no option, wherever it stands.
            var path: []const u8 = "";
            var validate_checksum = true;
            for (args) |arg| {
                if (std.mem.eql(u8, arg, "--no-checksum")) {
                    validate_checksum = false;
                } else if (!std.mem.startsWith(u8, arg, "-")) {
                    path = arg;
                }
            }
            if (path.len == 0) try helpers.fail(io, "Error: validate command requires a file path\n", .{});
            try @import("commands/validate.zig").run(allocator, io, path, .{ .validate_checksum = validate_checksum });
        },
        .@"page-index" => try @import("commands/page_index.zig").run(allocator, io, file_path),
    }
}

/// The number after option `name`, or null when the option is absent or ends the arguments.
/// Exits with an error when it is not a number.
fn numberOption(io: std.Io, args: []const [:0]const u8, name: []const u8) !?usize {
    var number: ?usize = null;
    var i: usize = 0;
    while (i + 1 < args.len) : (i += 1) {
        if (!std.mem.eql(u8, args[i], name)) continue;
        i += 1;
        number = std.fmt.parseInt(usize, args[i], 10) catch
            try helpers.fail(io, "Error: invalid number '{s}'\n", .{args[i]});
    }
    return number;
}

fn printUsage(io: std.Io) !void {
    var buf: [4096]u8 = undefined;
    var file_writer = std.Io.File.stdout().writerStreaming(io, &buf);
    const w = &file_writer.interface;
    try w.writeAll(
        \\pqi - Parquet file inspection tool
        \\
        \\Usage: pqi <command> <file> [options]
        \\
        \\Commands:
        \\  schema <file>              Show the file schema
        \\  head <file> [-n NUM]       Show first N rows (default: 5)
        \\  cat <file> [--json]        Output all rows (table or JSON format)
        \\  stats <file>               Show file statistics
        \\  count <file>               Print row count
        \\  rowgroups <file>           Show per-row-group details
        \\  size <file>                Show file size breakdown with percentages
        \\  column <file> [cols...]    Column detail across row groups; name a nested column
        \\                             by its dotted path, such as address.city,
        \\                             or by its number in rowgroups, such as '[2]'
        \\  validate <file>            Validate file integrity (incl. CRC checksums)
        \\  page-index <file>          Show OffsetIndex + ColumnIndex (pages per chunk)
        \\
        \\Cat options:
        \\  --max-values NUM           Values (rows times columns) held at once: those of a
        \\                             row group with --json, else of the file
        \\                             (default: 268435456, about 6 GiB)
        \\
        \\Validate options:
        \\  --no-checksum              Skip CRC32 page checksum validation
        \\
        \\Options:
        \\  -h, --help                 Show this help message
        \\  --version                  Show version
        \\
        \\Examples:
        \\  pqi schema data.parquet
        \\  pqi head data.parquet -n 10
        \\  pqi cat data.parquet --json
        \\  pqi stats data.parquet
        \\  pqi count data.parquet
        \\  pqi column data.parquet price quantity
        \\  pqi validate data.parquet
        \\
    );
    try w.flush();
}

fn printVersion(io: std.Io) !void {
    var buf: [256]u8 = undefined;
    var file_writer = std.Io.File.stdout().writerStreaming(io, &buf);
    try file_writer.interface.print("pqi {s}\n", .{version});
    try file_writer.interface.flush();
}

