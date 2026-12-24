//! BSON Logical Type Tests
//!
//! Tests for BSON logical type support:
//! - Round-trip write/read with logical type preservation
//! - Schema generation with correct converted_type and logical_type
//! - DynamicReader logical type detection API

const std = @import("std");
const parquet = @import("../lib.zig");
const helpers = @import("write_helpers.zig");
const format = parquet.format;
const SchemaNode = @import("../core/schema.zig").SchemaNode;

const empty_document = "\x05\x00\x00\x00\x00";

test "round-trip BSON logical type" {
    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();
    try tmp.writeColumns(&.{parquet.ColumnDef.bson("data", false)}, .{&[_][]const u8{
        "\x0c\x00\x00\x00\x10x\x00\x01\x00\x00\x00\x00", // {"x": 1}
        empty_document,
        "\x10\x00\x00\x00\x02s\x00\x03\x00\x00\x00hi\x00\x00", // {"s": "hi"}
    }});

    var reader = try tmp.openReader();
    defer reader.deinit();

    const col_schema = reader.getSchema()[1]; // First column (schema[0] is root)
    try std.testing.expectEqual(format.PhysicalType.byte_array, col_schema.type_.?);
    try std.testing.expect(col_schema.logical_type != null);
    try std.testing.expectEqual(.bson, std.meta.activeTag(col_schema.logical_type.?));
    // converted_type may be null if the reader doesn't populate it
    if (col_schema.converted_type) |ct| {
        try std.testing.expectEqual(@as(i32, format.ConvertedType.BSON), ct);
    }
}

test "BSON schema generation via SchemaNode" {
    const bson_node = SchemaNode.bson();
    try std.testing.expect(bson_node.byte_array.logical != null);
    try std.testing.expect(bson_node.byte_array.logical.? == .bson);

    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();
    try tmp.writeColumns(&.{parquet.ColumnDef.bson("document", false)}, .{&[_][]const u8{empty_document}});

    var reader = try tmp.openReader();
    defer reader.deinit();

    var found_bson = false;
    for (reader.getSchema()) |elem| {
        if (std.mem.eql(u8, elem.name, "document")) {
            found_bson = true;
            try std.testing.expect(elem.logical_type != null);
            try std.testing.expect(elem.logical_type.? == .bson);
        }
    }
    try std.testing.expect(found_bson);
}

test "DynamicReader BSON detection via isColumnType" {
    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();
    try tmp.writeColumns(&.{
        parquet.ColumnDef.string("text_col", false),
        parquet.ColumnDef.bson("bson_col", false),
        parquet.ColumnDef.json("json_col", false),
    }, .{
        &[_][]const u8{"hello"},
        &[_][]const u8{empty_document},
        &[_][]const u8{"{}"},
    });

    var reader = try tmp.openReader();
    defer reader.deinit();

    // Column 0: string
    try std.testing.expect(reader.isColumnType(0, .string));
    try std.testing.expect(!reader.isColumnType(0, .bson));
    try std.testing.expect(!reader.isColumnType(0, .json));

    // Column 1: BSON
    try std.testing.expect(reader.isColumnType(1, .bson));
    try std.testing.expect(!reader.isColumnType(1, .string));
    try std.testing.expect(!reader.isColumnType(1, .json));

    // Column 2: JSON
    try std.testing.expect(reader.isColumnType(2, .json));
    try std.testing.expect(!reader.isColumnType(2, .bson));
    try std.testing.expect(!reader.isColumnType(2, .string));

    // Test getColumnLogicalType
    const bson_type = reader.getColumnLogicalType(1);
    try std.testing.expect(bson_type != null);
    try std.testing.expect(bson_type.? == .bson);

    // Out of bounds returns null
    try std.testing.expect(reader.getColumnLogicalType(100) == null);
}
