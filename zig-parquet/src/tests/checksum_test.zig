//! Page Checksum Tests
//!
//! Tests for CRC32 checksum functionality in Parquet pages.

const std = @import("std");
const build_options = @import("build_options");
const parquet = @import("../lib.zig");
const helpers = @import("helpers.zig");
const arrow_batch = @import("../core/arrow_batch.zig");
const parquet_reader = @import("../core/parquet_reader.zig");
const column_writer = @import("../core/column_writer.zig");
const format = @import("../core/format.zig");
const thrift = @import("../core/thrift/mod.zig");

const PageIterator = parquet_reader.PageIterator;

const page_body = "test page data";

/// A data page of one value with the body `page_body` and the CRC `crc`.
fn pageWithCrc(allocator: std.mem.Allocator, crc: ?i32) ![]u8 {
    const header = format.PageHeader{
        .type_ = .data_page,
        .uncompressed_page_size = page_body.len,
        .compressed_page_size = page_body.len,
        .crc = crc,
        .data_page_header = .{
            .num_values = 1,
            .encoding = .plain,
            .definition_level_encoding = .rle,
            .repetition_level_encoding = .rle,
            .statistics = null,
        },
        .dictionary_page_header = null,
    };
    var thrift_writer = thrift.CompactWriter.init(allocator);
    defer thrift_writer.deinit();
    try header.serialize(&thrift_writer);
    return std.mem.concat(allocator, u8, &.{ thrift_writer.getWritten(), page_body });
}

test "CRC32 matches expected value" {
    // CRC32 IEEE polynomial: "123456789" -> 0xCBF43926, stored as i32
    const signed_checksum = column_writer.computePageCrc("123456789");
    try std.testing.expectEqual(@as(i32, @bitCast(@as(u32, 0xCBF43926))), signed_checksum);
}

test "PageIterator validates checksum - success case" {
    const allocator = std.testing.allocator;

    const expected_crc = column_writer.computePageCrc(page_body);

    const page_data = try pageWithCrc(allocator, expected_crc);
    defer allocator.free(page_data);

    // Read with checksum validation
    var page_iter = PageIterator.initWithOptions(allocator, page_data, .{
        .validate_page_checksum = true,
        .strict_checksum = false,
    });

    const page_info = try page_iter.next();
    try std.testing.expect(page_info != null);

    const page = page_info.?;
    defer parquet_reader.freePageHeaderContents(allocator, &page.header);

    try std.testing.expect(page.header.crc != null);
    try std.testing.expectEqual(expected_crc, page.header.crc.?);
}

test "PageIterator validates checksum - corruption detected" {
    const allocator = std.testing.allocator;

    const wrong_crc: i32 = @bitCast(@as(u32, 0xDEADBEEF)); // Wrong CRC

    const page_data = try pageWithCrc(allocator, wrong_crc);
    defer allocator.free(page_data);

    // Read with checksum validation - should fail
    var page_iter = PageIterator.initWithOptions(allocator, page_data, .{
        .validate_page_checksum = true,
        .strict_checksum = false,
    });

    const result_or_error = page_iter.next();
    try std.testing.expectError(error.PageChecksumMismatch, result_or_error);
}

test "PageIterator strict mode rejects missing CRC" {
    const allocator = std.testing.allocator;

    const page_data = try pageWithCrc(allocator, null);
    defer allocator.free(page_data);

    // Read with strict checksum mode - should fail
    var page_iter = PageIterator.initWithOptions(allocator, page_data, .{
        .validate_page_checksum = true,
        .strict_checksum = true, // Strict mode
    });

    const result_or_error = page_iter.next();
    try std.testing.expectError(error.MissingPageChecksum, result_or_error);
}

test "PageIterator non-strict mode allows missing CRC" {
    const allocator = std.testing.allocator;

    const page_data = try pageWithCrc(allocator, null);
    defer allocator.free(page_data);

    // Read with validation enabled but NOT strict - should succeed
    var page_iter = PageIterator.initWithOptions(allocator, page_data, .{
        .validate_page_checksum = true,
        .strict_checksum = false, // Non-strict
    });

    const page_info = try page_iter.next();
    try std.testing.expect(page_info != null);

    const page = page_info.?;
    defer parquet_reader.freePageHeaderContents(allocator, &page.header);

    // CRC should still be null
    try std.testing.expectEqual(@as(?i32, null), page.header.crc);
}

test "PageIterator validation disabled ignores CRC" {
    const allocator = std.testing.allocator;

    const wrong_crc: i32 = 0x0BADCAFE; // Wrong CRC (fits in i32)

    const page_data = try pageWithCrc(allocator, wrong_crc);
    defer allocator.free(page_data);

    // Read with validation DISABLED - should succeed even with wrong CRC
    var page_iter = PageIterator.init(allocator, page_data);

    const page_info = try page_iter.next();
    try std.testing.expect(page_info != null);

    const page = page_info.?;
    defer parquet_reader.freePageHeaderContents(allocator, &page.header);

    // CRC should still be present (but not validated)
    try std.testing.expect(page.header.crc != null);
}

// =============================================================================
// Column reads
// =============================================================================

const ChecksumOptions = parquet.ChecksumOptions;
const validate: ChecksumOptions = .{ .validate_page_checksum = true };
const strict: ChecksumOptions = .{ .validate_page_checksum = true, .strict_checksum = true };

/// The ways to read columns, each with its own path to the page decoder.
const ColumnRead = enum { row_group, whole_batches, small_batches, read_ahead };

/// Reads row group 0 with the option `checksum` of the call. Appends the values of column 0,
/// an INT32 column, to `numbers` when it is not null.
fn readColumnsWith(reader: *parquet.DynamicReader, read: ColumnRead, checksum: ?ChecksumOptions, numbers: ?*std.ArrayList(i32)) !void {
    if (read == .row_group) {
        var result = try reader.readColumns(0, .{ .checksum = checksum });
        defer result.deinit();
        return appendNumbers(&result, numbers);
    }
    var threaded: std.Io.Threaded = .init(std.testing.allocator, .{ .async_limit = .limited(1) });
    defer threaded.deinit();
    var batches = try reader.columnBatches(.{
        .checksum = checksum,
        .row_groups = &.{0},
        .batch_rows = if (read == .whole_batches) null else 2,
        .io = if (read == .read_ahead) threaded.io() else null,
        .read_ahead = if (read == .read_ahead) 1 else 0,
    });
    defer batches.deinit();
    while (try batches.next()) |batch| {
        var result = batch;
        defer result.deinit();
        try appendNumbers(&result, numbers);
    }
}

fn appendNumbers(result: *const arrow_batch.ReadResult, numbers: ?*std.ArrayList(i32)) !void {
    const out = numbers orelse return;
    const array = result.arrays[0];
    const values: [*]const i32 = @ptrCast(@alignCast(array.buffers[1].?));
    try out.appendSlice(std.testing.allocator, values[0..@intCast(array.length)]);
}

fn expectColumnReadError(expected: anyerror, reader: *parquet.DynamicReader, checksum: ?ChecksumOptions) !void {
    for (std.enums.values(ColumnRead)) |read| {
        errdefer std.debug.print("{t}\n", .{read});
        try std.testing.expectError(expected, readColumnsWith(reader, read, checksum, null));
    }
}

fn expectColumnReadNumbers(expected: []const i32, reader: *parquet.DynamicReader, checksum: ?ChecksumOptions) !void {
    for (std.enums.values(ColumnRead)) |read| {
        errdefer std.debug.print("{t}\n", .{read});
        var numbers: std.ArrayList(i32) = .empty;
        defer numbers.deinit(std.testing.allocator);
        try readColumnsWith(reader, read, checksum, &numbers);
        try std.testing.expectEqualSlices(i32, expected, numbers.items);
    }
}

const row_numbers = [_]i32{ 10, 11, 12, 13, 14, 15, 16, 17 };

/// A file of a PLAIN INT32 column that holds `row_numbers`, a string column with a dictionary
/// and a list column.
fn writeColumnsFile(page_checksums: bool) !helpers.Written {
    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();
    writer.setWritePageChecksum(page_checksums);
    try writer.addColumn("number", .int32, .{ .use_dictionary = false });
    try writer.addColumn("text", .string, .{ .use_dictionary = true });
    const int = try writer.allocSchemaNode(.{ .int32 = .{} });
    try writer.addColumnNested("list", try writer.allocSchemaNode(.{ .list = int }), .{});
    try writer.begin();
    for (row_numbers, 0..) |number, i| {
        try writer.setInt32(0, number);
        try writer.setBytes(1, if (i % 2 == 0) "even" else "odd");
        try writer.setValue(2, .{ .list_val = &.{ .{ .int32_val = number }, .{ .int32_val = 0 } } });
        try writer.addRow();
    }
    return helpers.closeAndOpen(&writer);
}

/// The bodies of the pages of leaf `column` in row group 0 of `file`.
fn pageBodies(file: *const helpers.Written, column: usize, out: *std.ArrayList([]u8)) !void {
    const allocator = std.testing.allocator;
    const range = try parquet_reader.columnChunkRange(&file.reader.metadata.row_groups[0].columns[column]);
    const chunk = file.bytes[@intCast(range.start)..][0..@intCast(range.size)];
    var pages = PageIterator.init(allocator, chunk);
    while (try pages.next()) |page| {
        parquet_reader.freePageHeaderContents(allocator, &page.header);
        try out.append(allocator, @constCast(page.body));
    }
}

test "column reads with the reader's checksum option refuse a change of any byte of a page body" {
    var file = try writeColumnsFile(true);
    defer file.deinit();
    file.reader.checksum_options = strict;
    try expectColumnReadNumbers(&row_numbers, &file.reader, null);

    var bodies: std.ArrayList([]u8) = .empty;
    defer bodies.deinit(std.testing.allocator);
    for (0..3) |column| try pageBodies(&file, column, &bodies);
    // The data pages, and at least the dictionary page of the strings.
    try std.testing.expect(bodies.items.len >= 4);
    for (bodies.items) |body| for (body) |*byte| {
        byte.* ^= 1;
        try expectColumnReadError(error.PageChecksumMismatch, &file.reader, null);
        byte.* ^= 1;
    };
}

test "the checksum option of a column read decides before that of the reader, and the default checks nothing" {
    var file = try writeColumnsFile(true);
    defer file.deinit();
    var bodies: std.ArrayList([]u8) = .empty;
    defer bodies.deinit(std.testing.allocator);
    try pageBodies(&file, 0, &bodies);
    // The low byte of the last value.
    const body = bodies.items[0];
    body[body.len - 4] ^= 1;
    var damaged = row_numbers;
    damaged[damaged.len - 1] ^= 1;

    try expectColumnReadNumbers(&damaged, &file.reader, null);
    try expectColumnReadError(error.PageChecksumMismatch, &file.reader, validate);
    file.reader.checksum_options = validate;
    try expectColumnReadError(error.PageChecksumMismatch, &file.reader, null);
    try expectColumnReadNumbers(&damaged, &file.reader, .{});
}

test "column reads refuse pages without a checksum under strict_checksum only" {
    var file = try writeColumnsFile(false);
    defer file.deinit();
    try expectColumnReadNumbers(&row_numbers, &file.reader, validate);
    try expectColumnReadError(error.MissingPageChecksum, &file.reader, strict);
}

test "column reads check the levels and the values of a V2 page" {
    const allocator = std.testing.allocator;
    // Two rows of an optional INT32 column: one RLE run of two definition levels 1, and 5, 6.
    const body = [_]u8{ 4, 1, 5, 0, 0, 0, 6, 0, 0, 0 };
    const header: format.PageHeader = .{
        .type_ = .data_page_v2,
        .uncompressed_page_size = body.len,
        .compressed_page_size = body.len,
        .crc = column_writer.computePageCrc(&body),
        .data_page_header_v2 = .{
            .num_values = 2,
            .num_nulls = 0,
            .num_rows = 2,
            .encoding = .plain,
            .definition_levels_byte_length = 2,
            .repetition_levels_byte_length = 0,
            .is_compressed = false,
        },
    };
    var header_writer = thrift.CompactWriter.init(allocator);
    defer header_writer.deinit();
    try header.serialize(&header_writer);
    const page = try std.mem.concat(allocator, u8, &.{ header_writer.getWritten(), &body });
    defer allocator.free(page);
    const body_start = page.len - body.len;

    var schema = [_]format.SchemaElement{ .{ .name = "schema", .num_children = 1 }, .{ .name = "i", .type_ = .int32, .repetition_type = .optional } };
    var path = [_][]const u8{"i"};
    var chunks = [_]format.ColumnChunk{.{ .file_offset = 0, .meta_data = .{
        .type_ = .int32,
        .encodings = &.{},
        .path_in_schema = &path,
        .codec = .uncompressed,
        .num_values = 2,
        .total_uncompressed_size = @intCast(page.len),
        .total_compressed_size = @intCast(page.len),
        .data_page_offset = 0,
    } }};
    var row_groups = [_]format.RowGroup{.{ .columns = &chunks, .num_rows = 2 }};
    const metadata: format.FileMetaData = .{ .version = 2, .schema = &schema, .num_rows = 2, .row_groups = &row_groups };
    var source = parquet.io.BufferReader.init(page);

    // The level byte, the first value, and the page as written.
    for ([_]?usize{ 1, 2, null }) |damaged| {
        if (damaged) |i| page[body_start + i] ^= 1;
        defer if (damaged) |i| {
            page[body_start + i] ^= 1;
        };
        const read = arrow_batch.readColumns(allocator, source.reader(), metadata, 0, .{ .checksum = strict });
        var batches = try arrow_batch.ArrowBatchReader.init(allocator, source.reader(), metadata, .{ .checksum = strict });
        defer batches.deinit();
        const batch = batches.next();
        if (damaged != null) {
            try std.testing.expectError(error.PageChecksumMismatch, read);
            try std.testing.expectError(error.PageChecksumMismatch, batch);
            continue;
        }
        var numbers: std.ArrayList(i32) = .empty;
        defer numbers.deinit(allocator);
        for ([_]arrow_batch.ReadResult{ try read, (try batch).? }) |given| {
            var result = given;
            defer result.deinit();
            try appendNumbers(&result, &numbers);
        }
        try std.testing.expectEqualSlices(i32, &.{ 5, 6, 5, 6 }, numbers.items);
    }
}

fn openWild(comptime name: []const u8) !helpers.TestFile {
    return helpers.TestFile.open("../test-files-wild/parquet-testing/data/" ++ name);
}

test "column reads check the checksums of other writers" {
    inline for (.{ "datapage_v1-corrupt-checksum.parquet", "rle-dict-uncompressed-corrupt-checksum.parquet" }) |name| {
        var file = try openWild(name);
        defer file.deinit();
        try expectColumnReadError(error.PageChecksumMismatch, &file.reader, validate);
    }
    inline for (.{ "datapage_v1-uncompressed-checksum.parquet", "plain-dict-uncompressed-checksum.parquet" }) |name| {
        var file = try openWild(name);
        defer file.deinit();
        for (std.enums.values(ColumnRead)) |read| try readColumnsWith(&file.reader, read, strict, null);
    }
}

test "a dictionary page with a checksum may stand before data pages without one, except under strict_checksum" {
    if (!build_options.supports_snappy) return;
    var file = try openWild("rle-dict-snappy-checksum.parquet");
    defer file.deinit();
    for (std.enums.values(ColumnRead)) |read| try readColumnsWith(&file.reader, read, validate, null);
    try expectColumnReadError(error.MissingPageChecksum, &file.reader, strict);
}
