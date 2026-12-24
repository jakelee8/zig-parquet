//! INTERVAL Type Tests
//!
//! Tests for INTERVAL type support:
//! - Round-trip write/read with Writer/Reader API
//! - Round-trip write/read with DynamicWriter/DynamicReader API
//! - Nullable interval columns
//! - Statistics are NOT written (per Parquet spec, sort order is undefined)

const std = @import("std");
const io = std.testing.io;
const parquet = @import("../lib.zig");
const helpers = @import("write_helpers.zig");
const format = parquet.format;
const types = parquet.types;
const Interval = types.Interval;
const TypeInfo = parquet.TypeInfo;

test "Interval struct basic operations" {
    // Test fromComponents
    const interval1 = Interval.fromComponents(12, 30, 3600000);
    try std.testing.expectEqual(@as(u32, 12), interval1.months);
    try std.testing.expectEqual(@as(u32, 30), interval1.days);
    try std.testing.expectEqual(@as(u32, 3600000), interval1.millis);

    // Test toBytes/fromBytes round-trip
    const bytes = interval1.toBytes();
    const interval2 = Interval.fromBytes(bytes);
    try std.testing.expectEqual(interval1.months, interval2.months);
    try std.testing.expectEqual(interval1.days, interval2.days);
    try std.testing.expectEqual(interval1.millis, interval2.millis);

    // Test convenience constructors
    const from_months = Interval.fromMonths(6);
    try std.testing.expectEqual(@as(u32, 6), from_months.months);
    try std.testing.expectEqual(@as(u32, 0), from_months.days);

    const from_hours = Interval.fromHours(2);
    try std.testing.expectEqual(@as(u32, 7200000), from_hours.millis);
}

test "round-trip INTERVAL with Writer/Reader API" {
    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();

    const intervals = [_][12]u8{
        Interval.fromComponents(1, 15, 3600000).toBytes(), // 1 month, 15 days, 1 hour
        Interval.fromComponents(0, 0, 1000).toBytes(), // 1 second
        Interval.fromComponents(12, 0, 0).toBytes(), // 1 year
    };
    const values = [_][]const u8{ &intervals[0], &intervals[1], &intervals[2] };
    try tmp.writeColumns(&.{parquet.ColumnDef.interval("duration", false)}, .{&values});

    var reader = try tmp.openReader();
    defer reader.deinit();

    const col_schema = reader.getSchema()[1]; // First column (schema[0] is root)
    try std.testing.expectEqual(format.PhysicalType.fixed_len_byte_array, col_schema.type_.?);
    try std.testing.expectEqual(@as(i32, 12), col_schema.type_length.?);
    try std.testing.expect(col_schema.converted_type != null);
    try std.testing.expectEqual(@as(i32, format.ConvertedType.INTERVAL), col_schema.converted_type.?);
    // INTERVAL uses ConvertedType only
    try std.testing.expect(col_schema.logical_type == null);

    try helpers.expectColumns(&reader, .{&values});
}

/// Writes `values` with a DynamicWriter to one INTERVAL column of a file and reads them back.
fn expectDynamicRoundTrip(values: []const ?*const [12]u8) !void {
    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();
    {
        var writer = try parquet.createFileDynamic(std.testing.allocator, tmp.file, io);
        defer writer.deinit();
        try writer.addColumn("duration", TypeInfo.interval, .{});
        try writer.begin();
        try helpers.addRows(&writer, .{values});
        try writer.close();
    }

    var reader = try tmp.openReader();
    defer reader.deinit();
    try helpers.expectColumns(&reader, .{values});
}

test "round-trip INTERVAL with DynamicWriter/DynamicReader API" {
    try expectDynamicRoundTrip(&.{
        &Interval.fromComponents(1, 15, 3600000).toBytes(),
        &Interval.fromDays(30).toBytes(),
        &Interval.fromHours(24).toBytes(),
    });
}

test "round-trip nullable INTERVAL with DynamicWriter/DynamicReader API" {
    try expectDynamicRoundTrip(&.{
        &Interval.fromMonths(6).toBytes(),
        null,
        &Interval.fromSeconds(90).toBytes(),
    });
}

test "INTERVAL statistics are not written" {
    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();
    try tmp.writeColumns(&.{parquet.ColumnDef.interval("duration", false)}, .{&[_][]const u8{
        &Interval.fromMonths(1).toBytes(),
        &Interval.fromMonths(12).toBytes(),
    }});

    var reader = try tmp.openReader();
    defer reader.deinit();
    const stats = reader.getColumnStatistics(0, 0);

    // INTERVAL has no sort order, so it has no min and max.
    try std.testing.expectEqual(null, stats.?.getMinBytes());
    try std.testing.expectEqual(null, stats.?.getMaxBytes());
}

test "INTERVAL ColumnDef factory method" {
    const col = parquet.ColumnDef.interval("test_interval", true);

    try std.testing.expectEqual(format.PhysicalType.fixed_len_byte_array, col.type_);
    try std.testing.expectEqual(@as(?i32, 12), col.type_length);
    try std.testing.expect(col.optional);
    try std.testing.expect(col.logical_type == null);
    try std.testing.expectEqual(@as(?i32, format.ConvertedType.INTERVAL), col.converted_type);
}

test "INTERVAL byte layout is little-endian" {
    const interval = Interval.fromComponents(0x01020304, 0x05060708, 0x090A0B0C);
    try std.testing.expectEqualSlices(u8, &.{
        0x04, 0x03, 0x02, 0x01, // months
        0x08, 0x07, 0x06, 0x05, // days
        0x0C, 0x0B, 0x0A, 0x09, // millis
    }, &interval.toBytes());
}
