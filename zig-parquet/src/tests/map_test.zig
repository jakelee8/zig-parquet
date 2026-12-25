//! Tests for map column support
//!
//! Tests reading and writing Parquet files with map columns.

const std = @import("std");
const io = std.testing.io;
const parquet = @import("../lib.zig");
const helpers = @import("helpers.zig");
const freeRows = helpers.freeRows;

const Value = parquet.Value;
const int = helpers.int;
const text = helpers.text;
const ColumnDef = parquet.ColumnDef;
const Optional = parquet.Optional;
const WriterMapEntry = @import("../core/map_encoder.zig").MapEntry;

fn entry(comptime key: Value, comptime value: Value) Value.MapEntryValue {
    return .{ .key = key, .value = value };
}

// =============================================================================
// Read tests
// =============================================================================

test "read map_string_int.parquet" {
    try helpers.expectFile("../test-files-arrow/nested/map_string_int.parquet", .{&[_]Value{
        .{ .map_val = &.{ entry(text("a"), int(1)), entry(text("b"), int(2)) } },
        .{ .map_val = &.{entry(text("c"), int(3))} },
        .{ .map_val = &.{} },
        .null_val,
        .{ .map_val = &.{ entry(text("d"), int(4)), entry(text("e"), int(5)), entry(text("f"), int(6)) } },
    }});
}

// =============================================================================
// Round-trip tests
// =============================================================================

/// Writes `maps` to the one map column `column` and expects the rows `expected`.
fn expectMapRoundTrip(
    column: ColumnDef,
    comptime K: type,
    comptime V: type,
    maps: []const Optional([]const WriterMapEntry(K, V)),
    expected: []const Value,
) !void {
    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();
    {
        var writer = try parquet.writeToFile(std.testing.allocator, tmp.file, io, &.{column});
        defer writer.deinit();
        if (K == []const u8 and V == i32) {
            try writer.writeMapColumnStringInt32(0, maps);
        } else {
            try writer.writeMapColumn(K, V, 0, maps);
        }
        try writer.close();
    }

    var reader = try tmp.openReader();
    defer reader.deinit();
    try helpers.expectColumns(&reader, .{expected});
}

test "write and read simple map" {
    try expectMapRoundTrip(ColumnDef.mapStringInt32("attributes", true), []const u8, i32, &.{
        .{ .value = &.{ .{ .key = "a", .value = .{ .value = 1 } }, .{ .key = "b", .value = .{ .value = 2 } } } },
        .{ .value = &.{.{ .key = "c", .value = .{ .value = 3 } }} },
    }, &.{
        .{ .map_val = &.{ entry(text("a"), int(1)), entry(text("b"), int(2)) } },
        .{ .map_val = &.{entry(text("c"), int(3))} },
    });
}

test "write and read map with null values" {
    try expectMapRoundTrip(ColumnDef.mapStringInt32("data", true), []const u8, i32, &.{
        .{ .value = &.{
            .{ .key = "a", .value = .{ .value = 1 } },
            .{ .key = "b", .value = .null_value },
            .{ .key = "c", .value = .{ .value = 3 } },
        } },
    }, &.{
        .{ .map_val = &.{ entry(text("a"), int(1)), entry(text("b"), .null_val), entry(text("c"), int(3)) } },
    });
}

test "write and read map with null and empty maps" {
    try expectMapRoundTrip(ColumnDef.mapStringInt32("data", true), []const u8, i32, &.{
        .{ .value = &.{.{ .key = "a", .value = .{ .value = 1 } }} },
        .null_value,
        .{ .value = &.{} },
    }, &.{
        .{ .map_val = &.{entry(text("a"), int(1))} },
        .null_val,
        .{ .map_val = &.{} },
    });
}

test "write and read large map column" {
    // 0 to 10 entries in a row, about 500 in the column.
    const allocator = std.testing.allocator;

    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();

    // Write phase: create many rows with varying map sizes
    {
        const columns = [_]ColumnDef{
            ColumnDef.map("data", .byte_array, .int32, true),
        };

        var writer = try parquet.writeToFile(allocator, tmp.file, io, &columns);
        defer writer.deinit();

        // Generate 100 rows with varying map sizes (0-10 entries each)
        // Total ~500 key-value pairs to exercise accumulator logic
        var maps: [100]Optional([]const WriterMapEntry([]const u8, i32)) = undefined;
        var all_entries: [1000]WriterMapEntry([]const u8, i32) = undefined;
        var keys: [1000][7]u8 = undefined;
        var entry_idx: usize = 0;

        for (0..100) |row| {
            const start = entry_idx;
            for (0..row % 11) |j| {
                all_entries[entry_idx] = .{
                    .key = std.fmt.bufPrint(&keys[entry_idx], "key{d:04}", .{entry_idx}) catch unreachable, // entry_idx < 1000
                    .value = .{ .value = @intCast(row * 100 + j) },
                };
                entry_idx += 1;
            }
            // A row without entries is an empty map, not null.
            maps[row] = .{ .value = all_entries[start..entry_idx] };
        }

        try writer.writeMapColumnStringInt32(0, &maps);
        try writer.close();
    }

    // Read phase: verify the entry count of every row
    var reader = try tmp.openReader();
    defer reader.deinit();

    const rows = try reader.readAllRows(0);
    defer freeRows(std.testing.allocator, rows);

    try std.testing.expectEqual(@as(usize, 100), rows.len);
    for (rows, 0..) |row, row_idx| {
        const map = row.getColumn(0).?.asMap() orelse return error.TestExpectedMap;
        try std.testing.expectEqual(row_idx % 11, map.len);
    }
}

// =============================================================================
// New type combination round-trip tests
// =============================================================================

test "round-trip map string-to-f64" {
    try expectMapRoundTrip(ColumnDef.mapStringFloat64("scores", true), []const u8, f64, &.{
        .{ .value = &.{ .{ .key = "math", .value = .{ .value = 95.5 } }, .{ .key = "science", .value = .{ .value = 88.25 } } } },
        .{ .value = &.{ .{ .key = "english", .value = .{ .value = 72.0 } }, .{ .key = "history", .value = .null_value } } },
        .null_value,
    }, &.{
        .{ .map_val = &.{ entry(text("math"), .{ .double_val = 95.5 }), entry(text("science"), .{ .double_val = 88.25 }) } },
        .{ .map_val = &.{ entry(text("english"), .{ .double_val = 72.0 }), entry(text("history"), .null_val) } },
        .null_val,
    });
}

test "round-trip map string-to-bool" {
    try expectMapRoundTrip(ColumnDef.mapStringBool("flags", true), []const u8, bool, &.{
        .{ .value = &.{ .{ .key = "active", .value = .{ .value = true } }, .{ .key = "verified", .value = .{ .value = false } } } },
        .{ .value = &.{ .{ .key = "admin", .value = .{ .value = true } }, .{ .key = "deleted", .value = .null_value } } },
    }, &.{
        .{ .map_val = &.{ entry(text("active"), .{ .bool_val = true }), entry(text("verified"), .{ .bool_val = false }) } },
        .{ .map_val = &.{ entry(text("admin"), .{ .bool_val = true }), entry(text("deleted"), .null_val) } },
    });
}

test "round-trip map i32-to-string" {
    try expectMapRoundTrip(ColumnDef.mapInt32String("labels", true), i32, []const u8, &.{
        .{ .value = &.{ .{ .key = 1, .value = .{ .value = "one" } }, .{ .key = 2, .value = .{ .value = "two" } } } },
        .{ .value = &.{ .{ .key = 100, .value = .{ .value = "hundred" } }, .{ .key = 200, .value = .null_value } } },
        .null_value,
    }, &.{
        .{ .map_val = &.{ entry(int(1), text("one")), entry(int(2), text("two")) } },
        .{ .map_val = &.{ entry(int(100), text("hundred")), entry(int(200), .null_val) } },
        .null_val,
    });
}

test "round-trip map string-to-i64" {
    try expectMapRoundTrip(ColumnDef.mapStringInt64("timestamps", true), []const u8, i64, &.{
        .{ .value = &.{ .{ .key = "created", .value = .{ .value = 1700000000000 } }, .{ .key = "updated", .value = .{ .value = 1700001000000 } } } },
        .{ .value = &.{.{ .key = "deleted", .value = .null_value }} },
    }, &.{
        .{ .map_val = &.{ entry(text("created"), .{ .int64_val = 1700000000000 }), entry(text("updated"), .{ .int64_val = 1700001000000 }) } },
        .{ .map_val = &.{entry(text("deleted"), .null_val)} },
    });
}

test "round-trip map string-to-f32" {
    try expectMapRoundTrip(ColumnDef.mapStringFloat32("weights", true), []const u8, f32, &.{
        .{ .value = &.{ .{ .key = "alpha", .value = .{ .value = 0.5 } }, .{ .key = "beta", .value = .{ .value = 1.25 } } } },
        .null_value,
    }, &.{
        .{ .map_val = &.{ entry(text("alpha"), .{ .float_val = 0.5 }), entry(text("beta"), .{ .float_val = 1.25 }) } },
        .null_val,
    });
}

test "ColumnDef.mapStringInt32 and mapStringString write STRING keys and values" {
    const allocator = std.testing.allocator;

    var writer = try parquet.writeToBuffer(allocator, &.{
        ColumnDef.mapStringInt32("ints", true),
        ColumnDef.mapStringString("strs", true),
    });
    defer writer.deinit();
    const int_entries = [_]WriterMapEntry([]const u8, i32){.{ .key = "a", .value = .{ .value = 1 } }};
    try writer.writeMapColumnStringInt32(0, &.{.{ .value = &int_entries }});
    const str_entries = [_]WriterMapEntry([]const u8, []const u8){.{ .key = "b", .value = .{ .value = "x" } }};
    try writer.writeMapColumn([]const u8, []const u8, 1, &.{.{ .value = &str_entries }});
    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();
    // Leaves in schema order: ints key, ints value, strs key, strs value.
    var strings: [4]bool = undefined;
    var k: usize = 0;
    for (written.reader.metadata.schema) |elem| {
        if (elem.num_children != null) continue;
        const is_string = elem.logical_type != null and elem.logical_type.? == .string;
        try std.testing.expectEqual(is_string, elem.converted_type == parquet.format.ConvertedType.UTF8);
        strings[k] = is_string;
        k += 1;
    }
    try std.testing.expectEqual(@as(usize, 4), k);
    try std.testing.expectEqualSlices(bool, &.{ true, false, true, true }, &strings);
}

test "dynamic writer keeps the physical type of a nested column whose values are all null" {
    const allocator = std.testing.allocator;

    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();
    const element = try writer.allocSchemaNode(.{ .int64 = .{} });
    const optional_element = try writer.allocSchemaNode(.{ .optional = element });
    const list = try writer.allocSchemaNode(.{ .list = optional_element });
    try writer.addColumnNested("values", list, .{});
    try writer.begin();
    for (0..3) |_| {
        try writer.beginList(0);
        try writer.appendNestedValue(0, .{ .null_val = {} });
        try writer.endList(0);
        try writer.addRow();
    }
    var written = try helpers.closeAndOpen(&writer);
    defer written.deinit();
    try std.testing.expectEqual(parquet.format.PhysicalType.int64, written.reader.metadata.row_groups[0].columns[0].meta_data.?.type_);
}
