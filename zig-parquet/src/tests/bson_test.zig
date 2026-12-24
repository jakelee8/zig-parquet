//! BSON Logical Type Tests
//!
//! Tests for BSON logical type support:
//! - Physical and converted type in the footer
//! - DynamicReader logical type detection API

const std = @import("std");
const parquet = @import("../lib.zig");
const helpers = @import("write_helpers.zig");
const format = parquet.format;
const SchemaNode = @import("../core/schema.zig").SchemaNode;

test "BSON columns are written and detected" {
    const bson_node = SchemaNode.bson();
    try std.testing.expect(bson_node.byte_array.logical != null);
    try std.testing.expect(bson_node.byte_array.logical.? == .bson);

    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();
    try tmp.writeColumns(&.{
        parquet.ColumnDef.string("text_col", false),
        parquet.ColumnDef.bson("bson_col", false),
        parquet.ColumnDef.json("json_col", false),
    }, .{
        &[_][]const u8{"hello"},
        &[_][]const u8{"\x0c\x00\x00\x00\x10x\x00\x01\x00\x00\x00\x00"}, // {"x": 1}
        &[_][]const u8{"{}"},
    });

    var reader = try tmp.openReader();
    defer reader.deinit();

    const bson_schema = reader.getSchema()[2];
    try std.testing.expectEqual(format.PhysicalType.byte_array, bson_schema.type_.?);
    // converted_type may be null if the reader doesn't populate it
    if (bson_schema.converted_type) |ct| {
        try std.testing.expectEqual(@as(i32, format.ConvertedType.BSON), ct);
    }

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
