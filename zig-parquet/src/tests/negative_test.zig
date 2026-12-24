//! Negative / error-path tests
//!
//! Verifies that invalid inputs, unsupported encoding/type combinations,
//! and incorrect API usage produce explicit errors rather than silent
//! data corruption or panics.

const std = @import("std");
const parquet = @import("../lib.zig");
const leaf_decoder = @import("../core/leaf_decoder.zig");
const format = @import("../core/format.zig");
const thrift = @import("../core/thrift/mod.zig");

const TypeInfo = parquet.TypeInfo;
const ColumnProperties = parquet.DynamicWriter.ColumnProperties;

// =========================================================================
// Decoder: unsupported encoding / physical type combinations (V1)
// =========================================================================

fn makeSchemaElem(physical_type: format.PhysicalType) format.SchemaElement {
    return .{
        .type_ = physical_type,
        .repetition_type = .required,
        .name = "col",
    };
}

/// Decodes a column chunk holding one uncompressed V1 data page with one value of
/// `physical_type` in `value_encoding`, and expects `error.UnsupportedEncoding`. V1 and V2
/// pages share the value decoding (`leaf_decoder` `decodeValues`), so this covers both.
fn expectDecoderUnsupportedEncoding(
    physical_type: format.PhysicalType,
    value_encoding: format.Encoding,
) !void {
    const allocator = std.testing.allocator;
    const body: [16]u8 = @splat(0);
    const header = format.PageHeader{
        .type_ = .data_page,
        .uncompressed_page_size = body.len,
        .compressed_page_size = body.len,
        .data_page_header = .{ .num_values = 1, .encoding = value_encoding },
    };
    var writer = thrift.CompactWriter.init(allocator);
    defer writer.deinit();
    try header.serialize(&writer);
    const page_data = try std.mem.concat(allocator, u8, &.{ writer.getWritten(), &body });
    defer allocator.free(page_data);

    const info = format.ColumnInfo{
        .element = makeSchemaElem(physical_type),
        .max_def_level = 0,
        .max_rep_level = 0,
        .column_index = 0,
    };
    const meta = format.ColumnMetaData{ .type_ = physical_type, .codec = .uncompressed, .num_values = 1 };
    try std.testing.expectError(error.UnsupportedEncoding, leaf_decoder.decodeLeaf(allocator, page_data, meta, info, .{}));
}

test "decoder: an encoding that does not fit the physical type returns UnsupportedEncoding" {
    const cases = [_]struct { format.PhysicalType, format.Encoding }{
        .{ .int32, .rle },
        .{ .byte_array, .rle },
        .{ .int64, .rle },
        .{ .float, .rle },
        .{ .double, .rle },
        .{ .int32, .bit_packed },
        .{ .byte_array, .delta_binary_packed },
        .{ .boolean, .byte_stream_split },
        .{ .int32, .delta_length_byte_array },
    };
    for (cases) |case| {
        const physical, const encoding = case;
        errdefer std.debug.print("{t} with {t}\n", .{ physical, encoding });
        try expectDecoderUnsupportedEncoding(physical, encoding);
    }
}

// =========================================================================
// DynamicWriter: encoding / type validation at addColumn
// =========================================================================

test "DynamicWriter: addColumn refuses an encoding that does not fit the type" {
    const cases = [_]struct { TypeInfo, format.Encoding }{
        .{ TypeInfo.string, .delta_binary_packed },
        .{ TypeInfo.bool_, .delta_binary_packed },
        .{ TypeInfo.float_, .delta_binary_packed },
        .{ TypeInfo.string, .byte_stream_split },
        .{ TypeInfo.bool_, .byte_stream_split },
        .{ TypeInfo.int32, .rle },
        .{ TypeInfo.string, .rle },
        .{ TypeInfo.int32, .bit_packed },
    };
    for (cases) |case| {
        const info, const encoding = case;
        errdefer std.debug.print("{t} with {t}\n", .{ info.physical, encoding });
        var writer = try parquet.createBufferDynamic(std.testing.allocator);
        defer writer.deinit();
        try std.testing.expectError(error.UnsupportedEncoding, writer.addColumn("bad", info, .{ .encoding = encoding }));
    }
}

// =========================================================================
// DynamicWriter: setIntEncoding / setFloatEncoding validation
// =========================================================================

test "DynamicWriter: setIntEncoding and setFloatEncoding refuse other encodings" {
    var writer = try parquet.createBufferDynamic(std.testing.allocator);
    defer writer.deinit();
    try std.testing.expectError(error.UnsupportedEncoding, writer.setIntEncoding(.rle));
    try std.testing.expectError(error.UnsupportedEncoding, writer.setFloatEncoding(.delta_binary_packed));
    try std.testing.expectError(error.UnsupportedEncoding, writer.setFloatEncoding(.rle));
}

// =========================================================================
// DynamicWriter: API misuse
// =========================================================================

test "DynamicWriter: duplicate column name returns DuplicateColumnName" {
    const allocator = std.testing.allocator;
    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    try writer.addColumn("x", TypeInfo.int32, .{});
    const result = writer.addColumn("x", TypeInfo.int64, .{});
    try std.testing.expectError(error.DuplicateColumnName, result);
}

test "DynamicWriter: addColumn after begin returns InvalidState" {
    const allocator = std.testing.allocator;
    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    try writer.addColumn("x", TypeInfo.int32, .{});
    try writer.begin();

    const result = writer.addColumn("y", TypeInfo.int32, .{});
    try std.testing.expectError(error.InvalidState, result);
}

test "DynamicWriter: addRow before begin returns InvalidState" {
    const allocator = std.testing.allocator;
    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    try writer.addColumn("x", TypeInfo.int32, .{});
    const result = writer.addRow();
    try std.testing.expectError(error.InvalidState, result);
}

test "DynamicWriter: close with no columns returns InvalidState" {
    const allocator = std.testing.allocator;
    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();

    const result = writer.close();
    try std.testing.expectError(error.InvalidState, result);
}

// =========================================================================
// Reader: malformed file detection
// =========================================================================

test "reader: a file without magic or footer returns an error" {
    var wrong_magic: [64]u8 = @splat(0);
    wrong_magic[0..4].* = "XXX1".*;
    var truncated_footer: [12]u8 = "PAR1\x00\x00\x00\x00PAR1".*;
    std.mem.writeInt(i32, truncated_footer[4..8], 100, .little);

    for ([_][]const u8{ "", "PAR", &wrong_magic, &truncated_footer }) |data| {
        errdefer std.debug.print("{d} bytes\n", .{data.len});
        try std.testing.expect(std.meta.isError(parquet.openBufferDynamic(std.testing.allocator, data, .{})));
    }
}
