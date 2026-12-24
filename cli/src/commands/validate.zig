//! Validate command - validates parquet file integrity
//!
//! Checks:
//! - File can be opened
//! - Magic bytes (PAR1) at start and end
//! - Metadata can be parsed
//! - All columns in all row groups can be decoded
//! - CRC32 page checksums (if present)

const std = @import("std");
const parquet = @import("parquet");
const helpers = @import("../helpers.zig");
const cat = @import("cat.zig");

/// Options for the validate command
pub const ValidateOptions = struct {
    /// Whether to validate page CRC32 checksums (default: true)
    validate_checksum: bool = true,
};

pub fn run(allocator: std.mem.Allocator, io: std.Io, file_path: []const u8) !void {
    return runWithOptions(allocator, io, file_path, .{});
}

pub fn runWithOptions(allocator: std.mem.Allocator, io: std.Io, file_path: []const u8, options: ValidateOptions) !void {
    var stdout_buf: [8192]u8 = undefined;
    var stdout_writer = std.Io.File.stdout().writerStreaming(io, &stdout_buf);
    const stdout = &stdout_writer.interface;

    var stderr_buf: [4096]u8 = undefined;
    var stderr_writer = std.Io.File.stderr().writerStreaming(io, &stderr_buf);
    const stderr = &stderr_writer.interface;
    _ = stderr;

    try stdout.print("Validating: {s}\n", .{file_path});

    // Step 1: Open the file
    const file = std.Io.Dir.cwd().openFile(io, file_path, .{}) catch |err| {
        try stdout.print("  File access: FAILED ({s})\n", .{@errorName(err)});
        try stdout.writeAll("Invalid\n");
        try stdout.flush();
        std.process.exit(1);
    };
    defer file.close(io);

    // Step 2: Check magic bytes
    const magic_ok = checkMagicBytes(file, io) catch false;
    if (!magic_ok) {
        try stdout.writeAll("  Magic bytes: FAILED (not a valid parquet file)\n");
        try stdout.writeAll("Invalid\n");
        try stdout.flush();
        std.process.exit(1);
    }
    try stdout.writeAll("  Magic bytes: OK\n");

    // Step 3: Initialize DynamicReader (parses metadata)
    // Enable CRC checksum validation by default for validation command
    var reader = parquet.openFileDynamic(allocator, file, io, .{
        .checksum = .{
            .validate_page_checksum = options.validate_checksum,
            .strict_checksum = false, // Missing CRC is OK
        },
    }) catch |err| {
        try stdout.print("  Metadata: FAILED ({s})\n", .{@errorName(err)});
        try stdout.writeAll("Invalid\n");
        try stdout.flush();
        std.process.exit(1);
    };
    defer reader.deinit();

    const num_columns = reader.getNumColumns();
    const num_row_groups = reader.getNumRowGroups();

    try stdout.print("  Metadata: OK ({} columns, {} rows, {} row groups)\n", .{
        num_columns,
        reader.getTotalNumRows(),
        num_row_groups,
    });

    if (options.validate_checksum) {
        try stdout.writeAll("  Checksums: enabled\n");
    } else {
        try stdout.writeAll("  Checksums: disabled\n");
    }

    // Reading needs the schema to be a tree with a root group.
    var columns = cat.Columns.init(allocator, &reader) catch |err| {
        try stdout.print("  Schema: FAILED ({s})\n", .{@errorName(err)});
        try stdout.writeAll("Invalid\n");
        try stdout.flush();
        std.process.exit(1);
    };
    defer columns.deinit(allocator);

    // Step 4: Validate each row group by reading all data
    var all_valid = true;
    var all_read = true;

    // The row groups are what a read takes its rows from; the footer's total has to agree.
    if (helpers.rowCount(reader.metadata.row_groups)) |rows| {
        if (reader.getTotalNumRows() != std.math.cast(i64, rows)) {
            try stdout.print("  Row count: FAILED (the footer says {}, the row groups hold {})\n", .{ reader.getTotalNumRows(), rows });
            all_valid = false;
        }
    } else |err| {
        try stdout.print("  Row count: FAILED ({s})\n", .{@errorName(err)});
        all_valid = false;
    }

    for (0..num_row_groups) |rg_idx| {
        const num_rows = readRowGroup(allocator, &reader, rg_idx, columns.names.len) catch |err| {
            if (err == error.AllocationLimitExceeded) {
                try stdout.print("  Row group {}: NOT CHECKED (", .{rg_idx});
                try helpers.writeLimitMet(stdout, allocator, &reader, reader.metadata.row_groups[rg_idx..][0..1]);
                try stdout.writeAll(")\n");
                all_read = false;
                continue;
            }
            try stdout.print("  Row group {}: FAILED ({s})\n", .{ rg_idx, @errorName(err) });
            all_valid = false;
            continue;
        };
        try stdout.print("  Row group {}: OK ({} rows, {} columns)\n", .{ rg_idx, num_rows, num_columns });
    }

    const verdict = if (!all_valid) "Invalid\n" else if (!all_read) "Incomplete: some row groups were not checked\n" else "Valid\n";
    try stdout.writeAll(verdict);
    try stdout.flush();
    if (!all_valid or !all_read) std.process.exit(1);
}

/// Decodes every column of a row group and returns its number of rows. A column with another
/// number of rows is an error of the read.
fn readRowGroup(allocator: std.mem.Allocator, reader: *parquet.DynamicReader, rg_idx: usize, num_columns: usize) !usize {
    var num_rows: usize = 0;
    var reads: helpers.ColumnReads = .{ .allocator = allocator, .reader = reader, .row_group = rg_idx, .num_columns = num_columns };
    while (try reads.next()) |part| {
        defer part.deinit();
        num_rows = part.rows.len;
    }
    if (num_rows != try parquet.safe.cast(reader.getRowGroupNumRows(rg_idx))) return error.InvalidRowCount;
    return num_rows;
}

fn checkMagicBytes(file: std.Io.File, io: std.Io) !bool {
    const MAGIC = "PAR1";

    // Check start magic using positional reads
    var start_buf: [4]u8 = undefined;
    const start_read = file.readPositionalAll(io, &start_buf, 0) catch return false;
    if (start_read != 4) return false;
    if (!std.mem.eql(u8, &start_buf, MAGIC)) return false;

    // Check end magic
    const end_pos = file.length(io) catch return false;
    if (end_pos < 8) return false;
    var end_buf: [4]u8 = undefined;
    const end_read = file.readPositionalAll(io, &end_buf, end_pos - 4) catch return false;
    if (end_read != 4) return false;
    if (!std.mem.eql(u8, &end_buf, MAGIC)) return false;

    return true;
}
