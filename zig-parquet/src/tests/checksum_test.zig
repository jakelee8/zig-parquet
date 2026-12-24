//! Page Checksum Tests
//!
//! Tests for CRC32 checksum functionality in Parquet pages.

const std = @import("std");
const parquet_reader = @import("../core/parquet_reader.zig");
const column_writer = @import("../core/column_writer.zig");
const format = @import("../core/format.zig");
const types = @import("../core/types.zig");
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
