//! Schema conversion, round trips and the refusals of the Arrow writes.

const std = @import("std");
const format = @import("../format.zig");
const arrow = @import("../arrow.zig");
const types = @import("../types.zig");
const schema_tree = @import("../schema_tree.zig");
const arrow_batch = @import("../arrow_batch.zig");

const exportSchemaAsArrow = arrow_batch.exportSchemaAsArrow;
const exportProjectedSchemaAsArrow = arrow_batch.exportProjectedSchemaAsArrow;
const importSchemaFromArrow = arrow_batch.importSchemaFromArrow;
const freeImportedColumnDefs = arrow_batch.freeImportedColumnDefs;
const readColumns = arrow_batch.readColumns;
const ArrowBatchReader = arrow_batch.ArrowBatchReader;
const writeRowGroupFromArrow = arrow_batch.writeRowGroupFromArrow;
const Allocator = std.mem.Allocator;
const ArrowSchema = arrow.ArrowSchema;
const ArrowArray = arrow.ArrowArray;
const buildSchemaTree = schema_tree.buildSchemaTree;
const ColumnDef = @import("../column_def.zig").ColumnDef;
const StructField = @import("../column_def.zig").StructField;
const native_endian = @import("builtin").cpu.arch.endian();
const checkedArray = @import("write.zig").checkedArray;
const max_arrow_depth = @import("import.zig").max_arrow_depth;
const ArrowFormatInfo = @import("import.zig").ArrowFormatInfo;
const arrowDecimalAt = @import("write_values.zig").arrowDecimalAt;
const canonEntry = @import("compare_test.zig").canonEntry;
const column_def_mod = @import("../column_def.zig");
const MapEntry = @import("../map_encoder.zig").MapEntry;

test "schema conversion - flat types" {
    const allocator = std.testing.allocator;

    // Build a simple Parquet schema: root → col1(int32), col2(string)
    const schema_elems = [_]format.SchemaElement{
        .{ .name = "root", .num_children = 2 },
        .{ .name = "id", .type_ = .int32, .repetition_type = .required },
        .{ .name = "name", .type_ = .byte_array, .repetition_type = .optional, .logical_type = .string },
    };

    const metadata = format.FileMetaData{
        .version = 2,
        .schema = @constCast(&schema_elems),
        .num_rows = 0,
        .row_groups = &.{},
    };

    var arrow_schema = try exportSchemaAsArrow(allocator, metadata);
    defer arrow_schema.doRelease();

    // Verify root is struct
    try std.testing.expectEqualStrings("+s", std.mem.sliceTo(arrow_schema.format, 0));
    try std.testing.expectEqual(@as(i64, 2), arrow_schema.n_children);

    // Verify children
    const children: [*]*ArrowSchema = arrow_schema.children.?;

    // col1: int32, required
    const col1 = children[0];
    try std.testing.expectEqualStrings("i", std.mem.sliceTo(col1.format, 0));
    try std.testing.expectEqualStrings("id", std.mem.sliceTo(col1.name.?, 0));
    try std.testing.expectEqual(@as(i64, 0), col1.flags & arrow.ARROW_FLAG_NULLABLE);

    // col2: string, optional
    const col2 = children[1];
    try std.testing.expectEqualStrings("u", std.mem.sliceTo(col2.format, 0));
    try std.testing.expectEqualStrings("name", std.mem.sliceTo(col2.name.?, 0));
    try std.testing.expect((col2.flags & arrow.ARROW_FLAG_NULLABLE) != 0);
}

test "schema conversion - temporal types" {
    const allocator = std.testing.allocator;

    const schema_elems = [_]format.SchemaElement{
        .{ .name = "root", .num_children = 2 },
        .{ .name = "created", .type_ = .int32, .repetition_type = .optional, .logical_type = .date },
        .{ .name = "ts", .type_ = .int64, .repetition_type = .optional, .logical_type = .{ .timestamp = .{ .is_adjusted_to_utc = true, .unit = .micros } } },
    };

    const metadata = format.FileMetaData{
        .version = 2,
        .schema = @constCast(&schema_elems),
        .num_rows = 0,
        .row_groups = &.{},
    };

    var arrow_schema = try exportSchemaAsArrow(allocator, metadata);
    defer arrow_schema.doRelease();

    const children: [*]*ArrowSchema = arrow_schema.children.?;
    try std.testing.expectEqualStrings("tdD", std.mem.sliceTo(children[0].format, 0));
    try std.testing.expectEqualStrings("tsu:UTC", std.mem.sliceTo(children[1].format, 0));
}

test "import schema from arrow - flat types" {
    const allocator = std.testing.allocator;

    // Build an Arrow schema manually
    const schema_elems = [_]format.SchemaElement{
        .{ .name = "root", .num_children = 2 },
        .{ .name = "id", .type_ = .int32, .repetition_type = .required },
        .{ .name = "name", .type_ = .byte_array, .repetition_type = .optional, .logical_type = .string },
    };

    const metadata = format.FileMetaData{
        .version = 2,
        .schema = @constCast(&schema_elems),
        .num_rows = 0,
        .row_groups = &.{},
    };

    var arrow_schema = try exportSchemaAsArrow(allocator, metadata);
    defer arrow_schema.doRelease();

    // Import back to ColumnDef
    const col_defs = try importSchemaFromArrow(allocator, &arrow_schema);
    defer freeImportedColumnDefs(allocator, col_defs);

    try std.testing.expectEqual(@as(usize, 2), col_defs.len);
    try std.testing.expectEqual(format.PhysicalType.int32, col_defs[0].type_);
    try std.testing.expectEqual(false, col_defs[0].optional);
    try std.testing.expectEqual(format.PhysicalType.byte_array, col_defs[1].type_);
    try std.testing.expectEqual(true, col_defs[1].optional);
}

// ============================================================================
// Round-trip integration tests
// ============================================================================

const api_writer_mod = @import("../../api/zig/writer.zig");
const api_reader_mod = @import("../../api/zig/reader.zig");

test "round-trip: write parquet, read as arrow - int32 + string" {
    const allocator = std.testing.allocator;

    // Write a Parquet file to buffer
    var writer = try api_writer_mod.writeToBuffer(allocator, &.{
        .{ .name = "id", .type_ = .int32, .optional = true },
        .{ .name = "name", .type_ = .byte_array, .optional = true, .logical_type = .string },
    });

    try writer.writeColumnOptional(i32, 0, &.{
        .{ .value = 1 }, .{ .value = 2 }, .null_value, .{ .value = 4 },
    });
    try writer.writeColumnOptional([]const u8, 1, &.{
        .{ .value = "alice" }, .null_value, .{ .value = "charlie" }, .{ .value = "diana" },
    });

    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();

    var result = try readColumns(allocator, dr.getSource(), dr.metadata, 0, .{});
    defer result.deinit();

    // Verify INT32 column
    try std.testing.expectEqual(@as(usize, 2), result.arrays.len);
    const int_arr = &result.arrays[0];
    try std.testing.expectEqual(@as(i64, 4), int_arr.length);
    try std.testing.expectEqual(@as(i64, 1), int_arr.null_count);

    const int_data: [*]const i32 = @ptrCast(@alignCast(int_arr.buffers[1].?));
    try std.testing.expectEqual(@as(i32, 1), int_data[0]);
    try std.testing.expectEqual(@as(i32, 2), int_data[1]);
    try std.testing.expectEqual(@as(i32, 4), int_data[3]);

    const int_validity: [*]const u8 = @ptrCast(@alignCast(int_arr.buffers[0].?));
    try std.testing.expect(arrow.getBit(int_validity[0..1], 0));
    try std.testing.expect(arrow.getBit(int_validity[0..1], 1));
    try std.testing.expect(!arrow.getBit(int_validity[0..1], 2));
    try std.testing.expect(arrow.getBit(int_validity[0..1], 3));

    // Verify string column
    const str_arr = &result.arrays[1];
    try std.testing.expectEqual(@as(i64, 4), str_arr.length);
    try std.testing.expectEqual(@as(i64, 1), str_arr.null_count);
    try std.testing.expectEqual(@as(i64, 3), str_arr.n_buffers);

    const str_offsets: [*]const i32 = @ptrCast(@alignCast(str_arr.buffers[1].?));
    const str_data: [*]const u8 = @ptrCast(@alignCast(str_arr.buffers[2].?));
    const s0_start: usize = @intCast(str_offsets[0]);
    const s0_end: usize = @intCast(str_offsets[1]);
    try std.testing.expectEqualStrings("alice", str_data[s0_start..s0_end]);

    const str_validity: [*]const u8 = @ptrCast(@alignCast(str_arr.buffers[0].?));
    try std.testing.expect(!arrow.getBit(str_validity[0..1], 1));
}

test "projected read returns a schema of the selected columns" {
    const allocator = std.testing.allocator;

    var writer = try api_writer_mod.writeToBuffer(allocator, &.{
        .{ .name = "id", .type_ = .int32, .optional = true },
        .{ .name = "name", .type_ = .byte_array, .optional = true, .logical_type = .string },
        .{ .name = "score", .type_ = .double, .optional = false },
    });
    try writer.writeColumnOptional(i32, 0, &.{ .{ .value = 1 }, .null_value });
    try writer.writeColumnOptional([]const u8, 1, &.{ .{ .value = "a" }, .{ .value = "b" } });
    try writer.writeColumn(f64, 2, &.{ 1.5, 2.5 });
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();

    var result = try readColumns(allocator, dr.getSource(), dr.metadata, 0, .{ .columns = &.{ 2, 0 } });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 2), result.arrays.len);
    try std.testing.expectEqual(@as(i64, 2), result.schema.n_children);
    const children = result.schema.children.?;
    try std.testing.expectEqualStrings("score", std.mem.span(children[0].name.?));
    try std.testing.expectEqualStrings("g", std.mem.span(children[0].format));
    try std.testing.expectEqualStrings("id", std.mem.span(children[1].name.?));
    try std.testing.expectEqualStrings("i", std.mem.span(children[1].format));

    var projected = try exportProjectedSchemaAsArrow(allocator, dr.metadata, &.{1});
    defer projected.doRelease();
    try std.testing.expectEqual(@as(i64, 1), projected.n_children);
    try std.testing.expectEqualStrings("name", std.mem.span(projected.children.?[0].name.?));

    try std.testing.expectError(error.InvalidArgument, exportProjectedSchemaAsArrow(allocator, dr.metadata, &.{3}));
}

test "batch reader with large_offsets returns large_string with i64 offsets" {
    const allocator = std.testing.allocator;

    const col_defs = [_]ColumnDef{
        .{ .name = "name", .type_ = .byte_array, .optional = true, .logical_type = .string },
        .{ .name = "tags", .type_ = .byte_array, .optional = true, .is_list = true, .element_optional = true, .logical_type = .string },
    };
    var writer = try api_writer_mod.writeToBuffer(allocator, &col_defs);
    try writer.writeColumnOptional([]const u8, 0, &.{ .{ .value = "alice" }, .null_value, .{ .value = "charlie" } });
    try writer.writeListColumn([]const u8, 1, &.{
        .{ .value = &.{ .{ .value = "a" }, .{ .value = "bc" } } },
        .null_value,
        .{ .value = &.{.{ .value = "def" }} },
    });
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();

    // Batches of 2 rows: [0, 1], [2].
    var batches = try ArrowBatchReader.init(allocator, dr.getSource(), dr.metadata, .{ .batch_rows = 2, .large_offsets = true });
    defer batches.deinit();

    var first = (try batches.next()).?;
    defer first.deinit();
    const children = first.schema.children.?;
    try std.testing.expectEqualStrings("U", std.mem.span(children[0].format));
    try std.testing.expectEqualStrings("+l", std.mem.span(children[1].format));
    try std.testing.expectEqualStrings("U", std.mem.span(children[1].children.?[0].format));

    const names = &first.arrays[0];
    try std.testing.expectEqual(@as(i64, 2), names.length);
    try std.testing.expectEqual(@as(i64, 1), names.null_count);
    const name_offsets: [*]const i64 = @ptrCast(@alignCast(names.buffers[1].?));
    const name_data: [*]const u8 = @ptrCast(names.buffers[2].?);
    try std.testing.expectEqualStrings("alice", name_data[@intCast(name_offsets[0])..@intCast(name_offsets[1])]);
    try std.testing.expectEqual(name_offsets[1], name_offsets[2]);

    var second = (try batches.next()).?;
    defer second.deinit();
    const tags = second.arrays[1].children.?[0];
    try std.testing.expectEqual(@as(i64, 1), tags.length);
    const tag_offsets: [*]const i64 = @ptrCast(@alignCast(tags.buffers[1].?));
    const tag_data: [*]const u8 = @ptrCast(tags.buffers[2].?);
    try std.testing.expectEqualStrings("def", tag_data[@intCast(tag_offsets[0])..@intCast(tag_offsets[1])]);

    try std.testing.expect((try batches.next()) == null);
}

test "batches span row groups" {
    const allocator = std.testing.allocator;

    // 5 rows in row groups of 2, 2 and 1; name is null in row 3.
    var writer = try api_writer_mod.createBufferDynamic(allocator);
    defer writer.deinit();
    try writer.addColumn("id", @import("../dynamic_writer.zig").TypeInfo.int32, .{});
    try writer.addColumn("name", @import("../dynamic_writer.zig").TypeInfo.string, .{});
    writer.setRowGroupSize(2);
    try writer.begin();
    const names = [_]?[]const u8{ "a", "bb", "ccc", null, "eeeee" };
    for (names, 0..) |name, i| {
        try writer.setInt32(0, @intCast(i));
        if (name) |n| try writer.setBytes(1, n) else try writer.setNull(1);
        try writer.addRow();
    }
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);

    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();
    try std.testing.expectEqual(@as(usize, 3), dr.metadata.row_groups.len);

    // Batches of 3: rows 0-2 (row groups 0 and 1), rows 3-4 (row groups 1 and 2).
    var batches = try ArrowBatchReader.init(allocator, dr.getSource(), dr.metadata, .{ .batch_rows = 3 });
    defer batches.deinit();
    var next_id: i32 = 0;
    for ([_]i64{ 3, 2 }, [_]i64{ 0, 1 }) |len, nulls| {
        var result = (try batches.next()).?;
        defer result.deinit();
        const ids = &result.arrays[0];
        const strs = &result.arrays[1];
        try std.testing.expectEqual(len, ids.length);
        try std.testing.expectEqual(len, strs.length);
        try std.testing.expectEqual(nulls, strs.null_count);
        const id_values: [*]const i32 = @ptrCast(@alignCast(ids.buffers[1].?));
        const offsets: [*]const i32 = @ptrCast(@alignCast(strs.buffers[1].?));
        const data: [*]const u8 = @ptrCast(strs.buffers[2].?);
        for (0..@intCast(len)) |i| {
            try std.testing.expectEqual(next_id, id_values[i]);
            const expected = names[@intCast(next_id)] orelse "";
            try std.testing.expectEqualStrings(expected, data[@intCast(offsets[i])..@intCast(offsets[i + 1])]);
            next_id += 1;
        }
    }
    try std.testing.expect((try batches.next()) == null);

    // Without batch_rows, one batch per row group.
    var whole = try ArrowBatchReader.init(allocator, dr.getSource(), dr.metadata, .{ .batch_rows = null });
    defer whole.deinit();
    for ([_]i64{ 2, 2, 1 }) |len| {
        var result = (try whole.next()).?;
        defer result.deinit();
        try std.testing.expectEqual(len, result.arrays[0].length);
    }
    try std.testing.expect((try whole.next()) == null);
}

test "round-trip: arrow write then arrow read - int64 + float64" {
    const allocator = std.testing.allocator;

    // Step 1: Build Arrow arrays manually
    const n: usize = 3;
    const bitmap_len = 1;

    // INT64 column
    const i64_validity = try allocator.alloc(u8, bitmap_len);
    defer allocator.free(i64_validity);
    @memset(i64_validity, 0xFF);

    const i64_data = try allocator.alloc(u8, n * 8);
    defer allocator.free(i64_data);
    const i64_typed: [*]i64 = @ptrCast(@alignCast(i64_data.ptr));
    i64_typed[0] = 100;
    i64_typed[1] = 200;
    i64_typed[2] = 300;

    var i64_buffers = [_]?*anyopaque{ @ptrCast(i64_validity.ptr), @ptrCast(i64_data.ptr) };
    const i64_arr = ArrowArray{
        .length = 3,
        .null_count = 0,
        .offset = 0,
        .n_buffers = 2,
        .n_children = 0,
        .buffers = &i64_buffers,
        .children = null,
        .dictionary = null,
        .release = null,
        .private_data = null,
    };

    // FLOAT64 column
    const f64_validity = try allocator.alloc(u8, bitmap_len);
    defer allocator.free(f64_validity);
    @memset(f64_validity, 0xFF);
    arrow.clearBit(f64_validity, 1);

    const f64_data = try allocator.alloc(u8, n * 8);
    defer allocator.free(f64_data);
    const f64_typed: [*]f64 = @ptrCast(@alignCast(f64_data.ptr));
    f64_typed[0] = 1.5;
    f64_typed[1] = 0;
    f64_typed[2] = 3.14;

    var f64_buffers = [_]?*anyopaque{ @ptrCast(f64_validity.ptr), @ptrCast(f64_data.ptr) };
    const f64_arr = ArrowArray{
        .length = 3,
        .null_count = 1,
        .offset = 0,
        .n_buffers = 2,
        .n_children = 0,
        .buffers = &f64_buffers,
        .children = null,
        .dictionary = null,
        .release = null,
        .private_data = null,
    };

    // Create matching schemas
    const i64_schema = ArrowSchema{
        .format = "l",
        .name = "amount",
        .metadata = null,
        .flags = 0,
        .n_children = 0,
        .children = null,
        .dictionary = null,
        .release = null,
        .private_data = null,
    };
    const f64_schema = ArrowSchema{
        .format = "g",
        .name = "score",
        .metadata = null,
        .flags = arrow.ARROW_FLAG_NULLABLE,
        .n_children = 0,
        .children = null,
        .dictionary = null,
        .release = null,
        .private_data = null,
    };

    // Step 2: Write to Parquet buffer
    const col_defs = [_]ColumnDef{
        .{ .name = "amount", .type_ = .int64, .optional = false },
        .{ .name = "score", .type_ = .double, .optional = true },
    };

    var writer = try api_writer_mod.writeToBuffer(allocator, &col_defs);
    const arrays = [_]ArrowArray{ i64_arr, f64_arr };
    const schemas = [_]ArrowSchema{ i64_schema, f64_schema };
    try writeRowGroupFromArrow(&writer, allocator, &arrays, &schemas);
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    // Step 3: Read back as Arrow
    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();

    var result = try readColumns(allocator, dr.getSource(), dr.metadata, 0, .{});
    defer result.deinit();

    // Verify INT64 column
    const read_i64: [*]const i64 = @ptrCast(@alignCast(result.arrays[0].buffers[1].?));
    try std.testing.expectEqual(@as(i64, 100), read_i64[0]);
    try std.testing.expectEqual(@as(i64, 200), read_i64[1]);
    try std.testing.expectEqual(@as(i64, 300), read_i64[2]);

    // Verify FLOAT64 column
    const read_f64: [*]const f64 = @ptrCast(@alignCast(result.arrays[1].buffers[1].?));
    try std.testing.expectApproxEqAbs(@as(f64, 1.5), read_f64[0], 0.001);
    try std.testing.expectApproxEqAbs(@as(f64, 3.14), read_f64[2], 0.001);

    // Check null in float64 column
    try std.testing.expectEqual(@as(i64, 1), result.arrays[1].null_count);
    const read_f64_validity: [*]const u8 = @ptrCast(@alignCast(result.arrays[1].buffers[0].?));
    try std.testing.expect(!arrow.getBit(read_f64_validity[0..1], 1));
}

test "schema round-trip: export then import" {
    const allocator = std.testing.allocator;

    const schema_elems = [_]format.SchemaElement{
        .{ .name = "root", .num_children = 3 },
        .{ .name = "id", .type_ = .int64, .repetition_type = .required },
        .{ .name = "name", .type_ = .byte_array, .repetition_type = .optional, .logical_type = .string },
        .{ .name = "score", .type_ = .double, .repetition_type = .optional },
    };

    const metadata = format.FileMetaData{
        .version = 2,
        .schema = @constCast(&schema_elems),
        .num_rows = 0,
        .row_groups = &.{},
    };

    var arrow_schema = try exportSchemaAsArrow(allocator, metadata);
    defer arrow_schema.doRelease();

    const col_defs = try importSchemaFromArrow(allocator, &arrow_schema);
    defer freeImportedColumnDefs(allocator, col_defs);

    try std.testing.expectEqual(@as(usize, 3), col_defs.len);

    try std.testing.expectEqual(format.PhysicalType.int64, col_defs[0].type_);
    try std.testing.expectEqual(false, col_defs[0].optional);

    try std.testing.expectEqual(format.PhysicalType.byte_array, col_defs[1].type_);
    try std.testing.expectEqual(true, col_defs[1].optional);

    try std.testing.expectEqual(format.PhysicalType.double, col_defs[2].type_);
    try std.testing.expectEqual(true, col_defs[2].optional);
}

// ============================================================================
// Nested Arrow Round-Trip Tests
// ============================================================================

test "round-trip: LIST of int32" {
    const allocator = std.testing.allocator;

    const col_defs = [_]ColumnDef{
        .{ .name = "tags", .type_ = .int32, .optional = true, .is_list = true, .element_optional = true },
    };

    var writer = try api_writer_mod.writeToBuffer(allocator, &col_defs);

    try writer.writeListColumn(i32, 0, &.{
        .{ .value = &.{ .{ .value = 1 }, .{ .value = 2 }, .{ .value = 3 } } },
        .null_value,
        .{ .value = &.{} },
        .{ .value = &.{ .{ .value = 10 }, .null_value, .{ .value = 30 } } },
    });

    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();

    var result = try readColumns(allocator, dr.getSource(), dr.metadata, 0, .{});
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.arrays.len);
    const list_arr = &result.arrays[0];
    try std.testing.expectEqual(@as(i64, 4), list_arr.length);
    try std.testing.expectEqual(@as(i64, 1), list_arr.null_count);

    // Check offsets
    const list_offsets: [*]const i32 = @ptrCast(@alignCast(list_arr.buffers[1].?));
    try std.testing.expectEqual(@as(i32, 0), list_offsets[0]);
    try std.testing.expectEqual(@as(i32, 3), list_offsets[1]);
    try std.testing.expectEqual(@as(i32, 3), list_offsets[2]); // null list
    try std.testing.expectEqual(@as(i32, 3), list_offsets[3]); // empty list

    // Check parent validity
    const list_validity: [*]const u8 = @ptrCast(@alignCast(list_arr.buffers[0].?));
    try std.testing.expect(arrow.getBit(list_validity[0..1], 0));
    try std.testing.expect(!arrow.getBit(list_validity[0..1], 1)); // null
    try std.testing.expect(arrow.getBit(list_validity[0..1], 2));
    try std.testing.expect(arrow.getBit(list_validity[0..1], 3));

    // Check child array
    try std.testing.expectEqual(@as(i64, 1), list_arr.n_children);
    const children: [*]*ArrowArray = list_arr.children.?;
    const child = children[0];
    try std.testing.expectEqual(@as(i64, 6), child.length);

    const child_data: [*]const i32 = @ptrCast(@alignCast(child.buffers[1].?));
    try std.testing.expectEqual(@as(i32, 1), child_data[0]);
    try std.testing.expectEqual(@as(i32, 2), child_data[1]);
    try std.testing.expectEqual(@as(i32, 3), child_data[2]);
    try std.testing.expectEqual(@as(i32, 10), child_data[3]);
    try std.testing.expectEqual(@as(i32, 30), child_data[5]);

    // Check child validity (element at index 4 should be null)
    try std.testing.expectEqual(@as(i64, 1), child.null_count);
    const child_validity: [*]const u8 = @ptrCast(@alignCast(child.buffers[0].?));
    try std.testing.expect(!arrow.getBit(child_validity[0..1], 4));
}

test "round-trip: LIST of strings" {
    const allocator = std.testing.allocator;

    const col_defs = [_]ColumnDef{
        .{ .name = "names", .type_ = .byte_array, .optional = true, .is_list = true, .element_optional = true, .logical_type = .string },
    };

    var writer = try api_writer_mod.writeToBuffer(allocator, &col_defs);

    try writer.writeListColumn([]const u8, 0, &.{
        .{ .value = &.{ .{ .value = "alice" }, .{ .value = "bob" } } },
        .null_value,
        .{ .value = &.{ .{ .value = "charlie" } } },
    });

    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();

    var result = try readColumns(allocator, dr.getSource(), dr.metadata, 0, .{});
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.arrays.len);
    const list_arr = &result.arrays[0];
    try std.testing.expectEqual(@as(i64, 3), list_arr.length);
    try std.testing.expectEqual(@as(i64, 1), list_arr.null_count);

    // Check child array contains string data
    const children: [*]*ArrowArray = list_arr.children.?;
    const child = children[0];
    try std.testing.expectEqual(@as(i64, 3), child.length);
    try std.testing.expectEqual(@as(i64, 3), child.n_buffers);

    // Verify string data
    const str_offsets: [*]const i32 = @ptrCast(@alignCast(child.buffers[1].?));
    const str_data: [*]const u8 = @ptrCast(@alignCast(child.buffers[2].?));
    const s0_start: usize = @intCast(str_offsets[0]);
    const s0_end: usize = @intCast(str_offsets[1]);
    try std.testing.expectEqualStrings("alice", str_data[s0_start..s0_end]);

    const s1_start: usize = @intCast(str_offsets[1]);
    const s1_end: usize = @intCast(str_offsets[2]);
    try std.testing.expectEqualStrings("bob", str_data[s1_start..s1_end]);

    const s2_start: usize = @intCast(str_offsets[2]);
    const s2_end: usize = @intCast(str_offsets[3]);
    try std.testing.expectEqualStrings("charlie", str_data[s2_start..s2_end]);
}

test "round-trip: STRUCT with mixed fields" {
    const allocator = std.testing.allocator;

    const struct_fields = [_]column_def_mod.StructField{
        .{ .name = "x", .type_ = .int32 },
        .{ .name = "label", .type_ = .byte_array },
    };

    const col_defs = [_]ColumnDef{
        .{ .name = "point", .type_ = .int32, .optional = true, .is_struct = true, .struct_fields = &struct_fields },
    };

    var writer = try api_writer_mod.writeToBuffer(allocator, &col_defs);

    try writer.writeStructField(i32, 0, 0, &.{ 10, 20, null }, &.{ false, false, true });
    try writer.writeStructField([]const u8, 0, 1, &.{ "hello", null, null }, &.{ false, false, true });

    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();

    var result = try readColumns(allocator, dr.getSource(), dr.metadata, 0, .{});
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.arrays.len);
    const struct_arr = &result.arrays[0];
    try std.testing.expectEqual(@as(i64, 3), struct_arr.length);
    try std.testing.expectEqual(@as(i64, 2), struct_arr.n_children);

    // Check int32 child
    const children: [*]*ArrowArray = struct_arr.children.?;
    const x_arr = children[0];
    try std.testing.expectEqual(@as(i64, 3), x_arr.length);
    const x_data: [*]const i32 = @ptrCast(@alignCast(x_arr.buffers[1].?));
    try std.testing.expectEqual(@as(i32, 10), x_data[0]);
    try std.testing.expectEqual(@as(i32, 20), x_data[1]);

    // Check string child
    const label_arr = children[1];
    try std.testing.expectEqual(@as(i64, 3), label_arr.length);
    const label_offsets: [*]const i32 = @ptrCast(@alignCast(label_arr.buffers[1].?));
    const label_data: [*]const u8 = @ptrCast(@alignCast(label_arr.buffers[2].?));
    const l0_s: usize = @intCast(label_offsets[0]);
    const l0_e: usize = @intCast(label_offsets[1]);
    try std.testing.expectEqualStrings("hello", label_data[l0_s..l0_e]);
}

test "round-trip: MAP(string->int32)" {
    const allocator = std.testing.allocator;

    const col_defs = [_]ColumnDef{
        .{ .name = "attrs", .type_ = .byte_array, .optional = true, .is_map = true, .map_value_type = .int32, .map_value_optional = true, .logical_type = .string },
    };

    var writer = try api_writer_mod.writeToBuffer(allocator, &col_defs);

    const MapEntryType = MapEntry([]const u8, i32);
    try writer.writeMapColumn([]const u8, i32, 0, &.{
        .{ .value = &.{
            MapEntryType{ .key = "a", .value = .{ .value = 1 } },
            MapEntryType{ .key = "b", .value = .{ .value = 2 } },
        } },
        .null_value,
        .{ .value = &.{
            MapEntryType{ .key = "c", .value = .{ .value = 3 } },
        } },
    });

    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();

    var result = try readColumns(allocator, dr.getSource(), dr.metadata, 0, .{});
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.arrays.len);
    const map_arr = &result.arrays[0];
    try std.testing.expectEqual(@as(i64, 3), map_arr.length);
    try std.testing.expectEqual(@as(i64, 1), map_arr.null_count);

    // Check map offsets
    const map_offsets: [*]const i32 = @ptrCast(@alignCast(map_arr.buffers[1].?));
    try std.testing.expectEqual(@as(i32, 0), map_offsets[0]);
    try std.testing.expectEqual(@as(i32, 2), map_offsets[1]); // 2 entries
    try std.testing.expectEqual(@as(i32, 2), map_offsets[2]); // null map
    try std.testing.expectEqual(@as(i32, 3), map_offsets[3]); // 1 entry

    // Check entries struct child
    const map_children: [*]*ArrowArray = map_arr.children.?;
    const entries = map_children[0];
    try std.testing.expectEqual(@as(i64, 3), entries.length); // total entries
    try std.testing.expectEqual(@as(i64, 2), entries.n_children); // key + value

    // Check key array (strings)
    const kv_children: [*]*ArrowArray = entries.children.?;
    const key_arr = kv_children[0];
    try std.testing.expectEqual(@as(i64, 3), key_arr.length);

    const key_offsets: [*]const i32 = @ptrCast(@alignCast(key_arr.buffers[1].?));
    const key_data: [*]const u8 = @ptrCast(@alignCast(key_arr.buffers[2].?));
    const k0_s: usize = @intCast(key_offsets[0]);
    const k0_e: usize = @intCast(key_offsets[1]);
    try std.testing.expectEqualStrings("a", key_data[k0_s..k0_e]);

    // Check value array (int32)
    const val_arr = kv_children[1];
    try std.testing.expectEqual(@as(i64, 3), val_arr.length);
    const val_data: [*]const i32 = @ptrCast(@alignCast(val_arr.buffers[1].?));
    try std.testing.expectEqual(@as(i32, 1), val_data[0]);
    try std.testing.expectEqual(@as(i32, 2), val_data[1]);
    try std.testing.expectEqual(@as(i32, 3), val_data[2]);
}

// ============================================================================
// Arrow write round-trip tests: temporal types
// ============================================================================

test "round-trip: arrow write then read - timestamps and date32" {
    const allocator = std.testing.allocator;
    const n: usize = 3;
    const bitmap_len = 1;

    // Timestamp seconds (tss:UTC)
    const tss_validity = try allocator.alloc(u8, bitmap_len);
    defer allocator.free(tss_validity);
    @memset(tss_validity, 0xFF);
    arrow.clearBit(tss_validity, 2);

    const tss_data = try allocator.alloc(u8, n * 8);
    defer allocator.free(tss_data);
    const tss_typed: [*]i64 = @ptrCast(@alignCast(tss_data.ptr));
    tss_typed[0] = 1705312200; // 2024-01-15 10:30:00 UTC
    tss_typed[1] = 0; // epoch
    tss_typed[2] = 0; // null

    var tss_buffers = [_]?*anyopaque{ @ptrCast(tss_validity.ptr), @ptrCast(tss_data.ptr) };
    const tss_arr = ArrowArray{
        .length = 3, .null_count = 1, .offset = 0, .n_buffers = 2,
        .n_children = 0, .buffers = &tss_buffers, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };
    const tss_sch = ArrowSchema{
        .format = "tss:UTC", .name = "ts_sec", .metadata = null,
        .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 0, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };

    // Timestamp millis (tsm:UTC)
    const tsm_validity = try allocator.alloc(u8, bitmap_len);
    defer allocator.free(tsm_validity);
    @memset(tsm_validity, 0xFF);

    const tsm_data = try allocator.alloc(u8, n * 8);
    defer allocator.free(tsm_data);
    const tsm_typed: [*]i64 = @ptrCast(@alignCast(tsm_data.ptr));
    tsm_typed[0] = 1705312200000;
    tsm_typed[1] = 0;
    tsm_typed[2] = 86400000;

    var tsm_buffers = [_]?*anyopaque{ @ptrCast(tsm_validity.ptr), @ptrCast(tsm_data.ptr) };
    const tsm_arr = ArrowArray{
        .length = 3, .null_count = 0, .offset = 0, .n_buffers = 2,
        .n_children = 0, .buffers = &tsm_buffers, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };
    const tsm_sch = ArrowSchema{
        .format = "tsm:UTC", .name = "ts_ms", .metadata = null,
        .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 0, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };

    // Timestamp micros (tsu:UTC)
    const tsu_validity = try allocator.alloc(u8, bitmap_len);
    defer allocator.free(tsu_validity);
    @memset(tsu_validity, 0xFF);

    const tsu_data = try allocator.alloc(u8, n * 8);
    defer allocator.free(tsu_data);
    const tsu_typed: [*]i64 = @ptrCast(@alignCast(tsu_data.ptr));
    tsu_typed[0] = 1705312200000000;
    tsu_typed[1] = 0;
    tsu_typed[2] = 86400000000;

    var tsu_buffers = [_]?*anyopaque{ @ptrCast(tsu_validity.ptr), @ptrCast(tsu_data.ptr) };
    const tsu_arr = ArrowArray{
        .length = 3, .null_count = 0, .offset = 0, .n_buffers = 2,
        .n_children = 0, .buffers = &tsu_buffers, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };
    const tsu_sch = ArrowSchema{
        .format = "tsu:UTC", .name = "ts_us", .metadata = null,
        .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 0, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };

    // Date32 (tdD)
    const d32_validity = try allocator.alloc(u8, bitmap_len);
    defer allocator.free(d32_validity);
    @memset(d32_validity, 0xFF);
    arrow.clearBit(d32_validity, 1);

    const d32_data = try allocator.alloc(u8, n * 4);
    defer allocator.free(d32_data);
    const d32_typed: [*]i32 = @ptrCast(@alignCast(d32_data.ptr));
    d32_typed[0] = 19738; // 2024-01-15
    d32_typed[1] = 0; // null
    d32_typed[2] = 0; // epoch

    var d32_buffers = [_]?*anyopaque{ @ptrCast(d32_validity.ptr), @ptrCast(d32_data.ptr) };
    const d32_arr = ArrowArray{
        .length = 3, .null_count = 1, .offset = 0, .n_buffers = 2,
        .n_children = 0, .buffers = &d32_buffers, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };
    const d32_sch = ArrowSchema{
        .format = "tdD", .name = "date_col", .metadata = null,
        .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 0, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };

    // Write to Parquet
    const col_defs = [_]ColumnDef{
        .{ .name = "ts_sec", .type_ = .int64, .optional = true, .logical_type = .{ .timestamp = .{ .is_adjusted_to_utc = true, .unit = .millis } } },
        .{ .name = "ts_ms", .type_ = .int64, .optional = true, .logical_type = .{ .timestamp = .{ .is_adjusted_to_utc = true, .unit = .millis } } },
        .{ .name = "ts_us", .type_ = .int64, .optional = true, .logical_type = .{ .timestamp = .{ .is_adjusted_to_utc = true, .unit = .micros } } },
        .{ .name = "date_col", .type_ = .int32, .optional = true, .logical_type = .date },
    };

    var writer = try api_writer_mod.writeToBuffer(allocator, &col_defs);
    const arrays = [_]ArrowArray{ tss_arr, tsm_arr, tsu_arr, d32_arr };
    const schemas = [_]ArrowSchema{ tss_sch, tsm_sch, tsu_sch, d32_sch };
    try writeRowGroupFromArrow(&writer, allocator, &arrays, &schemas);
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    // Read back
    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();
    var result = try readColumns(allocator, dr.getSource(), dr.metadata, 0, .{});
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 4), result.arrays.len);

    // Timestamp seconds should be converted to millis (* 1000)
    const read_tss: [*]const i64 = @ptrCast(@alignCast(result.arrays[0].buffers[1].?));
    try std.testing.expectEqual(@as(i64, 1705312200000), read_tss[0]);
    try std.testing.expectEqual(@as(i64, 0), read_tss[1]);
    try std.testing.expectEqual(@as(i64, 1), result.arrays[0].null_count);

    // Timestamp millis passthrough
    const read_tsm: [*]const i64 = @ptrCast(@alignCast(result.arrays[1].buffers[1].?));
    try std.testing.expectEqual(@as(i64, 1705312200000), read_tsm[0]);
    try std.testing.expectEqual(@as(i64, 0), read_tsm[1]);
    try std.testing.expectEqual(@as(i64, 86400000), read_tsm[2]);

    // Timestamp micros passthrough
    const read_tsu: [*]const i64 = @ptrCast(@alignCast(result.arrays[2].buffers[1].?));
    try std.testing.expectEqual(@as(i64, 1705312200000000), read_tsu[0]);
    try std.testing.expectEqual(@as(i64, 0), read_tsu[1]);

    // Date32 passthrough
    const read_d32: [*]const i32 = @ptrCast(@alignCast(result.arrays[3].buffers[1].?));
    try std.testing.expectEqual(@as(i32, 19738), read_d32[0]);
    try std.testing.expectEqual(@as(i32, 0), read_d32[2]);
    try std.testing.expectEqual(@as(i64, 1), result.arrays[3].null_count);
}

// ============================================================================
// Arrow write round-trip tests: temporal types in nested contexts
// ============================================================================

test "round-trip: arrow write LIST of timestamp seconds" {
    const allocator = std.testing.allocator;

    const col_defs = [_]ColumnDef{
        .{ .name = "ts_list", .type_ = .int64, .optional = true, .is_list = true, .element_optional = true, .logical_type = .{ .timestamp = .{ .is_adjusted_to_utc = true, .unit = .millis } } },
    };

    var writer = try api_writer_mod.writeToBuffer(allocator, &col_defs);

    // Build Arrow list array with tss: child
    const n: usize = 3;
    const bitmap_len: usize = 1;

    // Parent offsets
    const offsets_mem = try allocator.alloc(u8, (n + 1) * 4);
    defer allocator.free(offsets_mem);
    const offsets: [*]i32 = @ptrCast(@alignCast(offsets_mem.ptr));
    offsets[0] = 0;
    offsets[1] = 2; // first list has 2 elements
    offsets[2] = 2; // second list is null
    offsets[3] = 3; // third list has 1 element

    // Parent validity
    const parent_validity = try allocator.alloc(u8, bitmap_len);
    defer allocator.free(parent_validity);
    @memset(parent_validity, 0xFF);
    arrow.clearBit(parent_validity, 1);

    // Child data: 3 timestamp-second values
    const child_data_mem = try allocator.alloc(u8, 3 * 8);
    defer allocator.free(child_data_mem);
    const child_typed: [*]i64 = @ptrCast(@alignCast(child_data_mem.ptr));
    child_typed[0] = 1000; // 1000 seconds
    child_typed[1] = 2000; // 2000 seconds
    child_typed[2] = 3000; // 3000 seconds

    const child_validity = try allocator.alloc(u8, bitmap_len);
    defer allocator.free(child_validity);
    @memset(child_validity, 0xFF);

    var child_buffers = [_]?*anyopaque{ @ptrCast(child_validity.ptr), @ptrCast(child_data_mem.ptr) };
    var child_arr_val = ArrowArray{
        .length = 3, .null_count = 0, .offset = 0, .n_buffers = 2,
        .n_children = 0, .buffers = &child_buffers, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };

    var children_ptrs = [_]*ArrowArray{&child_arr_val};
    var parent_buffers = [_]?*anyopaque{ @ptrCast(parent_validity.ptr), @ptrCast(offsets_mem.ptr) };
    const list_arr = ArrowArray{
        .length = 3, .null_count = 1, .offset = 0, .n_buffers = 2,
        .n_children = 1, .buffers = &parent_buffers, .children = @ptrCast(&children_ptrs),
        .dictionary = null, .release = null, .private_data = null,
    };

    const child_sch = ArrowSchema{
        .format = "tss:UTC", .name = "item", .metadata = null,
        .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 0, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };
    var child_sch_ptrs = [_]*const ArrowSchema{&child_sch};
    const list_sch = ArrowSchema{
        .format = "+l", .name = "ts_list", .metadata = null,
        .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 1,
        .children = @constCast(@ptrCast(&child_sch_ptrs)),
        .dictionary = null, .release = null, .private_data = null,
    };

    const arrays = [_]ArrowArray{list_arr};
    const schemas = [_]ArrowSchema{list_sch};
    try writeRowGroupFromArrow(&writer, allocator, &arrays, &schemas);
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    // Read back
    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();
    var result = try readColumns(allocator, dr.getSource(), dr.metadata, 0, .{});
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.arrays.len);
    const read_list = &result.arrays[0];
    try std.testing.expectEqual(@as(i64, 3), read_list.length);

    // Check child values are scaled: 1000s -> 1000000ms, 2000s -> 2000000ms, 3000s -> 3000000ms
    const read_children: [*]*ArrowArray = read_list.children.?;
    const read_child = read_children[0];
    const read_child_data: [*]const i64 = @ptrCast(@alignCast(read_child.buffers[1].?));
    try std.testing.expectEqual(@as(i64, 1000000), read_child_data[0]);
    try std.testing.expectEqual(@as(i64, 2000000), read_child_data[1]);
    try std.testing.expectEqual(@as(i64, 3000000), read_child_data[2]);
}

test "round-trip: arrow write STRUCT with timestamp seconds field" {
    const allocator = std.testing.allocator;

    const struct_fields = [_]StructField{
        .{ .name = "label", .type_ = .byte_array },
        .{ .name = "ts", .type_ = .int64, .logical_type = .{ .timestamp = .{ .is_adjusted_to_utc = true, .unit = .millis } } },
    };

    const col_defs = [_]ColumnDef{
        .{ .name = "event", .type_ = .byte_array, .optional = true, .is_struct = true, .struct_fields = &struct_fields },
    };

    var writer = try api_writer_mod.writeToBuffer(allocator, &col_defs);
    const n: usize = 2;
    const bitmap_len: usize = 1;

    // Struct parent
    const struct_validity = try allocator.alloc(u8, bitmap_len);
    defer allocator.free(struct_validity);
    @memset(struct_validity, 0xFF);

    // Child 0: label (string)
    const str_offsets_mem = try allocator.alloc(u8, (n + 1) * 4);
    defer allocator.free(str_offsets_mem);
    const str_offsets: [*]i32 = @ptrCast(@alignCast(str_offsets_mem.ptr));
    str_offsets[0] = 0;
    str_offsets[1] = 5; // "hello"
    str_offsets[2] = 10; // "world"

    const str_data = "helloworld";
    const str_validity = try allocator.alloc(u8, bitmap_len);
    defer allocator.free(str_validity);
    @memset(str_validity, 0xFF);

    var str_buffers = [_]?*anyopaque{ @ptrCast(str_validity.ptr), @ptrCast(str_offsets_mem.ptr), @ptrCast(@constCast(str_data.ptr)) };
    var str_arr = ArrowArray{
        .length = 2, .null_count = 0, .offset = 0, .n_buffers = 3,
        .n_children = 0, .buffers = &str_buffers, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };

    // Child 1: ts (timestamp seconds)
    const ts_data_mem = try allocator.alloc(u8, n * 8);
    defer allocator.free(ts_data_mem);
    const ts_typed: [*]i64 = @ptrCast(@alignCast(ts_data_mem.ptr));
    ts_typed[0] = 5000; // 5000 seconds
    ts_typed[1] = 10000; // 10000 seconds

    const ts_validity = try allocator.alloc(u8, bitmap_len);
    defer allocator.free(ts_validity);
    @memset(ts_validity, 0xFF);

    var ts_buffers = [_]?*anyopaque{ @ptrCast(ts_validity.ptr), @ptrCast(ts_data_mem.ptr) };
    var ts_arr = ArrowArray{
        .length = 2, .null_count = 0, .offset = 0, .n_buffers = 2,
        .n_children = 0, .buffers = &ts_buffers, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };

    var struct_child_ptrs = [_]*ArrowArray{ &str_arr, &ts_arr };
    var struct_buffers = [_]?*anyopaque{ @ptrCast(struct_validity.ptr), null };
    const struct_arr = ArrowArray{
        .length = 2, .null_count = 0, .offset = 0, .n_buffers = 2,
        .n_children = 2, .buffers = &struct_buffers,
        .children = @ptrCast(&struct_child_ptrs),
        .dictionary = null, .release = null, .private_data = null,
    };

    const str_sch = ArrowSchema{
        .format = "u", .name = "label", .metadata = null,
        .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 0, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };
    const ts_sch = ArrowSchema{
        .format = "tss:UTC", .name = "ts", .metadata = null,
        .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 0, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };
    var struct_child_sch_ptrs = [_]*const ArrowSchema{ &str_sch, &ts_sch };
    const struct_sch = ArrowSchema{
        .format = "+s", .name = "event", .metadata = null,
        .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 2,
        .children = @constCast(@ptrCast(&struct_child_sch_ptrs)),
        .dictionary = null, .release = null, .private_data = null,
    };

    const arr_slice = [_]ArrowArray{struct_arr};
    const sch_slice = [_]ArrowSchema{struct_sch};
    try writeRowGroupFromArrow(&writer, allocator, &arr_slice, &sch_slice);
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    // Read back
    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();
    var result = try readColumns(allocator, dr.getSource(), dr.metadata, 0, .{});
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.arrays.len);
    const read_struct = &result.arrays[0];
    try std.testing.expectEqual(@as(i64, 2), read_struct.n_children);

    // Check timestamp field: 5000s -> 5000000ms, 10000s -> 10000000ms
    const children: [*]*ArrowArray = read_struct.children.?;
    const ts_child = children[1];
    const read_ts: [*]const i64 = @ptrCast(@alignCast(ts_child.buffers[1].?));
    try std.testing.expectEqual(@as(i64, 5000000), read_ts[0]);
    try std.testing.expectEqual(@as(i64, 10000000), read_ts[1]);
}

// ============================================================================
// Arrow write round-trip tests: type widening
// ============================================================================

test "round-trip: arrow write then read - widened integer types" {
    const allocator = std.testing.allocator;
    const n: usize = 3;
    const bitmap_len = 1;

    // i8 column (c -> i32)
    const i8_validity = try allocator.alloc(u8, bitmap_len);
    defer allocator.free(i8_validity);
    @memset(i8_validity, 0xFF);

    const i8_data = try allocator.alloc(u8, n);
    defer allocator.free(i8_data);
    const i8_typed: [*]i8 = @ptrCast(i8_data.ptr);
    i8_typed[0] = -128;
    i8_typed[1] = 0;
    i8_typed[2] = 127;

    var i8_buffers = [_]?*anyopaque{ @ptrCast(i8_validity.ptr), @ptrCast(i8_data.ptr) };
    const i8_arr = ArrowArray{
        .length = 3, .null_count = 0, .offset = 0, .n_buffers = 2,
        .n_children = 0, .buffers = &i8_buffers, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };
    const i8_sch = ArrowSchema{
        .format = "c", .name = "i8_col", .metadata = null,
        .flags = 0, .n_children = 0, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };

    // u8 column (C -> i32)
    const u8_validity = try allocator.alloc(u8, bitmap_len);
    defer allocator.free(u8_validity);
    @memset(u8_validity, 0xFF);

    const u8_data = try allocator.alloc(u8, n);
    defer allocator.free(u8_data);
    u8_data[0] = 0;
    u8_data[1] = 128;
    u8_data[2] = 255;

    var u8_buffers = [_]?*anyopaque{ @ptrCast(u8_validity.ptr), @ptrCast(u8_data.ptr) };
    const u8_arr = ArrowArray{
        .length = 3, .null_count = 0, .offset = 0, .n_buffers = 2,
        .n_children = 0, .buffers = &u8_buffers, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };
    const u8_sch = ArrowSchema{
        .format = "C", .name = "u8_col", .metadata = null,
        .flags = 0, .n_children = 0, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };

    // u32 column (I -> i64)
    const u32_validity = try allocator.alloc(u8, bitmap_len);
    defer allocator.free(u32_validity);
    @memset(u32_validity, 0xFF);

    const u32_data = try allocator.alloc(u8, n * 4);
    defer allocator.free(u32_data);
    const u32_typed: [*]u32 = @ptrCast(@alignCast(u32_data.ptr));
    u32_typed[0] = 0;
    u32_typed[1] = 2147483648; // exceeds i32 max
    u32_typed[2] = 4294967295; // u32 max

    var u32_buffers = [_]?*anyopaque{ @ptrCast(u32_validity.ptr), @ptrCast(u32_data.ptr) };
    const u32_arr = ArrowArray{
        .length = 3, .null_count = 0, .offset = 0, .n_buffers = 2,
        .n_children = 0, .buffers = &u32_buffers, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };
    const u32_sch = ArrowSchema{
        .format = "I", .name = "u32_col", .metadata = null,
        .flags = 0, .n_children = 0, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };

    // Write
    const col_defs = [_]ColumnDef{
        .{ .name = "i8_col", .type_ = .int32, .optional = false, .logical_type = .{ .int = .{ .bit_width = 8, .is_signed = true } } },
        .{ .name = "u8_col", .type_ = .int32, .optional = false, .logical_type = .{ .int = .{ .bit_width = 8, .is_signed = false } } },
        .{ .name = "u32_col", .type_ = .int64, .optional = false, .logical_type = .{ .int = .{ .bit_width = 32, .is_signed = false } } },
    };

    var writer = try api_writer_mod.writeToBuffer(allocator, &col_defs);
    const arrays = [_]ArrowArray{ i8_arr, u8_arr, u32_arr };
    const schemas = [_]ArrowSchema{ i8_sch, u8_sch, u32_sch };
    try writeRowGroupFromArrow(&writer, allocator, &arrays, &schemas);
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    // Read back
    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();
    var result = try readColumns(allocator, dr.getSource(), dr.metadata, 0, .{});
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 3), result.arrays.len);

    // i8 and u8 are stored as INT32 and read back in their own width
    const read_i8: [*]const i8 = @ptrCast(result.arrays[0].buffers[1].?);
    try std.testing.expectEqualSlices(i8, &.{ -128, 0, 127 }, read_i8[0..3]);
    const read_u8: [*]const u8 = @ptrCast(result.arrays[1].buffers[1].?);
    try std.testing.expectEqualSlices(u8, &.{ 0, 128, 255 }, read_u8[0..3]);

    // u32 -> stored as i64
    const read_u32: [*]const i64 = @ptrCast(@alignCast(result.arrays[2].buffers[1].?));
    try std.testing.expectEqual(@as(i64, 0), read_u32[0]);
    try std.testing.expectEqual(@as(i64, 2147483648), read_u32[1]);
    try std.testing.expectEqual(@as(i64, 4294967295), read_u32[2]);
}

test "8-bit and 16-bit integers are exported in the width of their format" {
    const allocator = std.testing.allocator;
    const values = [_]i32{ -128, 127, 0, 5, -1 };
    const wide = [_]i32{ 0, 65535, 300, 5, 1 };

    var writer = try api_writer_mod.createBufferDynamic(allocator);
    defer writer.deinit();
    const element = try writer.allocSchemaNode(.{ .int32 = .{ .logical = .{ .int = .{ .bit_width = 8, .is_signed = true } } } });
    try writer.addColumn("i8", .int8, .{});
    try writer.addColumn("u16", .uint16, .{});
    const list = try writer.allocSchemaNode(.{ .list = element });
    try writer.addColumnNested("list", try writer.allocSchemaNode(.{ .optional = list }), .{});
    try writer.begin();
    // Row 2 is null in every column, so the values after it are one entry further on.
    const row_of = [_]usize{ 0, 1, 3, 4, 5 };
    for (values, wide, 0..) |v, w, k| {
        if (k == 2) try writer.addRow();
        try writer.setInt32(0, v);
        try writer.setInt32(1, w);
        try writer.beginList(2);
        try writer.appendNestedValue(2, .{ .int32_val = v });
        try writer.appendNestedValue(2, .{ .int32_val = v });
        try writer.endList(2);
        try writer.addRow();
    }
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);

    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();
    // As row groups, and as batches that take 2 rows of the page at a time.
    var whole = try readColumns(allocator, dr.getSource(), dr.metadata, 0, .{});
    defer whole.deinit();
    try std.testing.expectEqualStrings("c", std.mem.sliceTo(whole.schema.children.?[0].format, 0));
    try std.testing.expectEqualStrings("S", std.mem.sliceTo(whole.schema.children.?[1].format, 0));
    const whole_i8: [*]const i8 = @ptrCast(whole.arrays[0].buffers[1].?);
    const whole_u16: [*]const u16 = @ptrCast(@alignCast(whole.arrays[1].buffers[1].?));
    const whole_list: [*]const i8 = @ptrCast(whole.arrays[2].children.?[0].buffers[1].?);
    for (values, wide, row_of, 0..) |v, w, r, k| {
        try std.testing.expectEqual(v, whole_i8[r]);
        try std.testing.expectEqual(w, whole_u16[r]);
        // The null list has no elements.
        try std.testing.expectEqual(v, whole_list[2 * k]);
        try std.testing.expectEqual(v, whole_list[2 * k + 1]);
    }

    var batches = try ArrowBatchReader.init(allocator, dr.getSource(), dr.metadata, .{ .batch_rows = 2 });
    defer batches.deinit();
    var row: usize = 0;
    while (try batches.next()) |b| {
        var batch = b;
        defer batch.deinit();
        const n: usize = @intCast(batch.arrays[1].length);
        const got: [*]const u16 = @ptrCast(@alignCast(batch.arrays[1].buffers[1].?));
        for (wide, row_of) |w, r| {
            if (r >= row and r < row + n) try std.testing.expectEqual(w, got[r - row]);
        }
        row += n;
    }
    try std.testing.expectEqual(6, row);

    // Written back from the exported arrays, the values are the same.
    const defs = try importSchemaFromArrow(allocator, &whole.schema);
    defer freeImportedColumnDefs(allocator, defs);
    var copy_writer = try api_writer_mod.writeToBuffer(allocator, defs);
    defer copy_writer.deinit();
    const schemas = [_]ArrowSchema{ whole.schema.children.?[0].*, whole.schema.children.?[1].*, whole.schema.children.?[2].* };
    try writeRowGroupFromArrow(&copy_writer, allocator, whole.arrays, &schemas);
    try copy_writer.close();
    const copy = try copy_writer.toOwnedSlice();
    defer allocator.free(copy);
    var copy_reader = try api_reader_mod.openBufferDynamic(allocator, copy, .{});
    defer copy_reader.deinit();
    const rows = try copy_reader.readAllRows(0);
    defer {
        for (rows) |r| r.deinit();
        allocator.free(rows);
    }
    for (values, wide, row_of) |v, w, r| {
        try std.testing.expectEqual(v, rows[r].values[0].int32_val);
        try std.testing.expectEqual(w, rows[r].values[1].int32_val);
        try std.testing.expectEqual(v, rows[r].values[2].list_val[1].int32_val);
    }
    for (rows[2].values) |v| try std.testing.expect(v.isNull());
}

// ============================================================================
// Arrow write round-trip tests: boolean
// ============================================================================

test "round-trip: arrow write then read - boolean" {
    const allocator = std.testing.allocator;
    const bitmap_len: usize = 1;

    const validity = try allocator.alloc(u8, bitmap_len);
    defer allocator.free(validity);
    @memset(validity, 0xFF);
    arrow.clearBit(validity, 2);

    const bool_data = try allocator.alloc(u8, bitmap_len);
    defer allocator.free(bool_data);
    @memset(bool_data, 0);
    arrow.setBit(bool_data, 0);
    // index 1 = false
    // index 2 = null
    arrow.setBit(bool_data, 3);

    var buffers = [_]?*anyopaque{ @ptrCast(validity.ptr), @ptrCast(bool_data.ptr) };
    const bool_arr = ArrowArray{
        .length = 4, .null_count = 1, .offset = 0, .n_buffers = 2,
        .n_children = 0, .buffers = &buffers, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };
    const bool_sch = ArrowSchema{
        .format = "b", .name = "flag", .metadata = null,
        .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 0, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };

    const col_defs = [_]ColumnDef{
        .{ .name = "flag", .type_ = .boolean, .optional = true },
    };

    var writer = try api_writer_mod.writeToBuffer(allocator, &col_defs);
    const arrays = [_]ArrowArray{bool_arr};
    const schemas = [_]ArrowSchema{bool_sch};
    try writeRowGroupFromArrow(&writer, allocator, &arrays, &schemas);
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();
    var result = try readColumns(allocator, dr.getSource(), dr.metadata, 0, .{});
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.arrays.len);
    const read_arr = &result.arrays[0];
    try std.testing.expectEqual(@as(i64, 4), read_arr.length);
    try std.testing.expectEqual(@as(i64, 1), read_arr.null_count);

    const read_data: [*]const u8 = @ptrCast(@alignCast(read_arr.buffers[1].?));
    try std.testing.expect(arrow.getBit(read_data[0..1], 0)); // true
    try std.testing.expect(!arrow.getBit(read_data[0..1], 1)); // false
    try std.testing.expect(arrow.getBit(read_data[0..1], 3)); // true

    const read_validity: [*]const u8 = @ptrCast(@alignCast(read_arr.buffers[0].?));
    try std.testing.expect(!arrow.getBit(read_validity[0..1], 2)); // null
}

// ============================================================================
// Arrow write round-trip tests: large string/binary
// ============================================================================

test "round-trip: arrow write then read - large utf8" {
    const allocator = std.testing.allocator;
    const n: usize = 3;
    const bitmap_len: usize = 1;

    const validity = try allocator.alloc(u8, bitmap_len);
    defer allocator.free(validity);
    @memset(validity, 0xFF);
    arrow.clearBit(validity, 1);

    // Large string uses i64 offsets
    const offsets_mem = try allocator.alloc(u8, (n + 1) * 8);
    defer allocator.free(offsets_mem);
    const offsets: [*]i64 = @ptrCast(@alignCast(offsets_mem.ptr));
    offsets[0] = 0;
    offsets[1] = 5; // "hello"
    offsets[2] = 5; // null
    offsets[3] = 10; // "world"

    const str_data = "helloworld";

    var buffers = [_]?*anyopaque{ @ptrCast(validity.ptr), @ptrCast(offsets_mem.ptr), @ptrCast(@constCast(str_data.ptr)) };
    const large_str_arr = ArrowArray{
        .length = 3, .null_count = 1, .offset = 0, .n_buffers = 3,
        .n_children = 0, .buffers = &buffers, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };
    const large_str_sch = ArrowSchema{
        .format = "U", .name = "text", .metadata = null,
        .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 0, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };

    const col_defs = [_]ColumnDef{
        .{ .name = "text", .type_ = .byte_array, .optional = true, .logical_type = .string },
    };

    var writer = try api_writer_mod.writeToBuffer(allocator, &col_defs);
    const arrays = [_]ArrowArray{large_str_arr};
    const schemas = [_]ArrowSchema{large_str_sch};
    try writeRowGroupFromArrow(&writer, allocator, &arrays, &schemas);
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();
    var result = try readColumns(allocator, dr.getSource(), dr.metadata, 0, .{});
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.arrays.len);
    const read_arr = &result.arrays[0];
    try std.testing.expectEqual(@as(i64, 3), read_arr.length);
    try std.testing.expectEqual(@as(i64, 1), read_arr.null_count);

    const read_offsets: [*]const i32 = @ptrCast(@alignCast(read_arr.buffers[1].?));
    const read_data: [*]const u8 = @ptrCast(@alignCast(read_arr.buffers[2].?));
    const s0 = @as(usize, @intCast(read_offsets[0]));
    const e0 = @as(usize, @intCast(read_offsets[1]));
    try std.testing.expectEqualStrings("hello", read_data[s0..e0]);

    const s2 = @as(usize, @intCast(read_offsets[2]));
    const e2 = @as(usize, @intCast(read_offsets[3]));
    try std.testing.expectEqualStrings("world", read_data[s2..e2]);

    const read_validity: [*]const u8 = @ptrCast(@alignCast(read_arr.buffers[0].?));
    try std.testing.expect(!arrow.getBit(read_validity[0..1], 1));
}

// ============================================================================
// Arrow write round-trip tests: decimal
// ============================================================================

/// A flat Arrow decimal array of `width` bytes per entry (4, 8, 16 or 32); null values are
/// nulls. Buffers are allocated with `arena`.
fn testDecimalArray(arena: Allocator, width: usize, values: []const ?i256) !ArrowArray {
    const n = values.len;
    const validity = try arena.alloc(u8, (n + 7) / 8 + 1);
    @memset(validity, 0xFF);
    const data = try arena.alignedAlloc(u8, .@"16", n * width + 1);
    @memset(data, 0);
    var nulls: i64 = 0;
    for (values, 0..) |v, i| {
        const value = v orelse {
            arrow.clearBit(validity, i);
            nulls += 1;
            continue;
        };
        const out = data[i * width ..];
        switch (width) {
            4 => std.mem.writeInt(i32, out[0..4], @intCast(value), .little),
            8 => std.mem.writeInt(i64, out[0..8], @intCast(value), .little),
            16 => std.mem.writeInt(i128, out[0..16], @intCast(value), .little),
            else => std.mem.writeInt(i256, out[0..32], value, .little),
        }
    }
    const buffers = try arena.alloc(?*anyopaque, 2);
    buffers[0] = @ptrCast(validity.ptr);
    buffers[1] = @ptrCast(data.ptr);
    return .{
        .length = @intCast(n), .null_count = nulls, .offset = 0, .n_buffers = 2,
        .n_children = 0, .buffers = buffers.ptr, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };
}

fn testLeafSchema(format_str: [*:0]const u8, name: [*:0]const u8) ArrowSchema {
    return .{
        .format = format_str, .name = name, .metadata = null,
        .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 0, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };
}

/// Checks a decimal array read back: `width` bytes per entry, null where `expected` is null.
fn expectDecimalArray(arr: *const ArrowArray, width: usize, expected: []const ?i256) !void {
    try std.testing.expectEqual(@as(i64, @intCast(expected.len)), arr.length);
    const data: [*]const u8 = @ptrCast(arr.buffers[1].?);
    const validity: ?[*]const u8 = if (arr.buffers[0]) |v| @ptrCast(v) else null;
    for (expected, 0..) |e, i| {
        const valid = if (validity) |v| (v[i / 8] >> @intCast(i % 8)) & 1 == 1 else true;
        try std.testing.expectEqual(e != null, valid);
        if (e) |value| try std.testing.expectEqual(value, arrowDecimalAt(data, width, i));
    }
}

test "imported schema keeps no references to the Arrow schema's names" {
    const allocator = std.testing.allocator;

    // Names in heap memory, as a C caller's schema would have them. Schema:
    // top: int32, point: struct<x: int32>, items: list<struct<y: int64>>.
    const name_list = [_][:0]const u8{ "top", "point", "x", "items", "element", "y" };
    var names: [name_list.len][:0]u8 = undefined;
    for (name_list, 0..) |n, i| names[i] = try allocator.dupeSentinel(u8, n, 0);
    var freed = false;
    defer if (!freed) for (names) |n| allocator.free(n);

    var top = testLeafSchema("i", names[0].ptr);
    var x = testLeafSchema("i", names[2].ptr);
    var point_children = [_]*ArrowSchema{&x};
    var point = ArrowSchema{ .format = "+s", .name = names[1].ptr, .metadata = null, .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 1, .children = &point_children, .dictionary = null, .release = null, .private_data = null };
    var y = testLeafSchema("l", names[5].ptr);
    var element_children = [_]*ArrowSchema{&y};
    var element = ArrowSchema{ .format = "+s", .name = names[4].ptr, .metadata = null, .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 1, .children = &element_children, .dictionary = null, .release = null, .private_data = null };
    var items_children = [_]*ArrowSchema{&element};
    var items = ArrowSchema{ .format = "+l", .name = names[3].ptr, .metadata = null, .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 1, .children = &items_children, .dictionary = null, .release = null, .private_data = null };
    var root_children = [_]*ArrowSchema{ &top, &point, &items };
    const root = ArrowSchema{ .format = "+s", .name = "", .metadata = null, .flags = 0, .n_children = 3, .children = &root_children, .dictionary = null, .release = null, .private_data = null };

    const col_defs = try importSchemaFromArrow(allocator, &root);
    defer freeImportedColumnDefs(allocator, col_defs);

    // The caller releases its schema.
    for (names) |n| {
        @memset(n, 'Z');
        allocator.free(n);
    }
    freed = true;
    // The schema of the batch has names of its own.
    for ([_]*ArrowSchema{ &top, &point, &x, &items, &element, &y }, name_list) |sch, name| sch.name = name.ptr;

    // One row group of 0 rows.
    var zero_offsets = [_]i32{0};
    var no_data: [8]u8 = @splat(0);
    var leaf_buffers = [_]?*anyopaque{ null, @ptrCast(&no_data) };
    var y_arr = ArrowArray{ .length = 0, .null_count = 0, .offset = 0, .n_buffers = 2, .n_children = 0, .buffers = &leaf_buffers, .children = null, .dictionary = null, .release = null, .private_data = null };
    var struct_buffers = [_]?*anyopaque{null};
    var element_arr_children = [_]*ArrowArray{&y_arr};
    var element_arr = ArrowArray{ .length = 0, .null_count = 0, .offset = 0, .n_buffers = 1, .n_children = 1, .buffers = &struct_buffers, .children = &element_arr_children, .dictionary = null, .release = null, .private_data = null };
    var list_buffers = [_]?*anyopaque{ null, @ptrCast(&zero_offsets) };
    var items_arr_children = [_]*ArrowArray{&element_arr};
    const items_arr = ArrowArray{ .length = 0, .null_count = 0, .offset = 0, .n_buffers = 2, .n_children = 1, .buffers = &list_buffers, .children = &items_arr_children, .dictionary = null, .release = null, .private_data = null };
    var x_arr = y_arr;
    var point_arr_children = [_]*ArrowArray{&x_arr};
    const point_arr = ArrowArray{ .length = 0, .null_count = 0, .offset = 0, .n_buffers = 1, .n_children = 1, .buffers = &struct_buffers, .children = &point_arr_children, .dictionary = null, .release = null, .private_data = null };
    const top_arr = y_arr;

    var writer = try api_writer_mod.writeToBuffer(allocator, col_defs);
    try writeRowGroupFromArrow(&writer, allocator, &.{ top_arr, point_arr, items_arr }, &.{ top, point, items });
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();
    var written: std.ArrayList(u8) = .empty;
    defer written.deinit(allocator);
    for (dr.metadata.schema[1..]) |elem| {
        try written.appendSlice(allocator, elem.name);
        try written.append(allocator, ' ');
    }
    try std.testing.expectEqualStrings("top point x items list element y ", written.items);
}

test "arrow write honours array offsets" {
    const allocator = std.testing.allocator;

    // Each column holds 12 entries and is written from entry 3 (offset 3, length 6), so the
    // validity bits start mid-byte. Entry i is null when i % 4 == 1.
    const len = 6;
    const off = 3;
    var validity = [_]u8{ 0b1101_1101, 0b1101 };

    var ints = [_]i32{ 0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 110 };
    var int_buffers = [_]?*anyopaque{ @ptrCast(&validity), @ptrCast(&ints) };
    const int_arr = ArrowArray{ .length = len, .null_count = -1, .offset = off, .n_buffers = 2, .n_children = 0, .buffers = &int_buffers, .children = null, .dictionary = null, .release = null, .private_data = null };

    var bools = [_]u8{ 0b0101_0101, 0b0101 };
    var bool_buffers = [_]?*anyopaque{ @ptrCast(&validity), @ptrCast(&bools) };
    const bool_arr = ArrowArray{ .length = len, .null_count = -1, .offset = off, .n_buffers = 2, .n_children = 0, .buffers = &bool_buffers, .children = null, .dictionary = null, .release = null, .private_data = null };

    // Strings "s0".."s11" (2 or 3 bytes each).
    var str_data: [64]u8 = undefined;
    var str_offsets: [13]i32 = undefined;
    var pos: usize = 0;
    for (0..12) |i| {
        str_offsets[i] = @intCast(pos);
        pos += (try std.fmt.bufPrint(str_data[pos..], "s{d}", .{i})).len;
    }
    str_offsets[12] = @intCast(pos);
    var str_buffers = [_]?*anyopaque{ @ptrCast(&validity), @ptrCast(&str_offsets), @ptrCast(&str_data) };
    const str_arr = ArrowArray{ .length = len, .null_count = -1, .offset = off, .n_buffers = 3, .n_children = 0, .buffers = &str_buffers, .children = null, .dictionary = null, .release = null, .private_data = null };

    // list<int32>: entry i holds i % 3 elements from a 30-element child that itself has
    // offset 2.
    var child_values: [32]i32 = undefined;
    for (&child_values, 0..) |*v, i| v.* = @intCast(i * 7);
    var child_buffers = [_]?*anyopaque{ null, @ptrCast(&child_values) };
    var child_arr = ArrowArray{ .length = 30, .null_count = 0, .offset = 2, .n_buffers = 2, .n_children = 0, .buffers = &child_buffers, .children = null, .dictionary = null, .release = null, .private_data = null };
    var list_offsets: [13]i32 = undefined;
    var total: i32 = 0;
    for (0..12) |i| {
        list_offsets[i] = total;
        total += @intCast(i % 3);
    }
    list_offsets[12] = total;
    var list_buffers = [_]?*anyopaque{ @ptrCast(&validity), @ptrCast(&list_offsets) };
    var list_children = [_]*ArrowArray{&child_arr};
    const list_arr = ArrowArray{ .length = len, .null_count = -1, .offset = off, .n_buffers = 2, .n_children = 1, .buffers = &list_buffers, .children = &list_children, .dictionary = null, .release = null, .private_data = null };

    // struct<a: int32>: the field is the ints array with its own offset 1, so struct entry i
    // holds ints[i + 1].
    var field_arr = ArrowArray{ .length = 11, .null_count = 0, .offset = 1, .n_buffers = 2, .n_children = 0, .buffers = &int_buffers, .children = null, .dictionary = null, .release = null, .private_data = null };
    var all_valid = [_]u8{ 0xFF, 0xFF };
    field_arr.buffers = @ptrCast(@constCast(&[_]?*anyopaque{ @ptrCast(&all_valid), @ptrCast(&ints) }));
    var struct_buffers = [_]?*anyopaque{@ptrCast(&validity)};
    var struct_children = [_]*ArrowArray{&field_arr};
    const struct_arr = ArrowArray{ .length = len, .null_count = -1, .offset = off, .n_buffers = 1, .n_children = 1, .buffers = &struct_buffers, .children = &struct_children, .dictionary = null, .release = null, .private_data = null };

    var element_sch = testLeafSchema("i", "element");
    var list_sch_children = [_]*ArrowSchema{&element_sch};
    var a_sch = testLeafSchema("i", "a");
    var struct_sch_children = [_]*ArrowSchema{&a_sch};
    var schemas = [_]ArrowSchema{
        testLeafSchema("i", "ints"),
        testLeafSchema("b", "bools"),
        testLeafSchema("u", "strs"),
        .{ .format = "+l", .name = "list", .metadata = null, .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 1, .children = &list_sch_children, .dictionary = null, .release = null, .private_data = null },
        .{ .format = "+s", .name = "st", .metadata = null, .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 1, .children = &struct_sch_children, .dictionary = null, .release = null, .private_data = null },
    };
    var schema_ptrs: [schemas.len]*ArrowSchema = undefined;
    for (&schema_ptrs, &schemas) |*ptr, *sch| ptr.* = sch;
    const root = ArrowSchema{ .format = "+s", .name = "", .metadata = null, .flags = 0, .n_children = schemas.len, .children = &schema_ptrs, .dictionary = null, .release = null, .private_data = null };
    const col_defs = try importSchemaFromArrow(allocator, &root);
    defer freeImportedColumnDefs(allocator, col_defs);

    var writer = try api_writer_mod.writeToBuffer(allocator, col_defs);
    try writeRowGroupFromArrow(&writer, allocator, &.{ int_arr, bool_arr, str_arr, list_arr, struct_arr }, &schemas);
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();
    var tree_arena = std.heap.ArenaAllocator.init(allocator);
    defer tree_arena.deinit();
    const tree = try buildSchemaTree(tree_arena.allocator(), dr.metadata.schema);
    var result = try readColumns(allocator, dr.getSource(), dr.metadata, 0, .{});
    defer result.deinit();

    var got: std.Io.Writer.Allocating = .init(allocator);
    defer got.deinit();
    for (0..len) |row| {
        for (tree, 0..) |*node, c| {
            try canonEntry(&got.writer, dr.metadata.schema, node, &result.arrays[c], row, false);
            try got.writer.writeByte(' ');
        }
        try got.writer.writeByte('\n');
    }
    // Entries 3 to 8; entry 5 is null. Bools: true for even i. Strings: hex of "s<i>".
    // Lists: element j of entry i is child entry 2 + list_offsets[i] + j, value 7 times that.
    // Struct field: ints[i + 1].
    try std.testing.expectEqualStrings(
        "i30 f x7333 [] {i40} \n" ++
            "i40 t x7334 [i35] {i50} \n" ++
            "n n n n n \n" ++
            "i60 t x7336 [] {i70} \n" ++
            "i70 f x7337 [i56] {i80} \n" ++
            "i80 t x7338 [i63,i70] {i90} \n",
        got.written(),
    );
}

test "arrow write of maps keeps key and value types, also when every value is null" {
    const allocator = std.testing.allocator;

    // Two map columns over the same keys: {a: null}, null, {}, {b: null, c: null} with int64
    // values (all null), and {a: 1.50}, null, {}, {b: null, c: -2.25} with decimal(9,2).
    var key_data = "abc".*;
    var key_offsets = [_]i32{ 0, 1, 2, 3 };
    var key_buffers = [_]?*anyopaque{ null, @ptrCast(&key_offsets), @ptrCast(&key_data) };
    var keys = ArrowArray{ .length = 3, .null_count = 0, .offset = 0, .n_buffers = 3, .n_children = 0, .buffers = &key_buffers, .children = null, .dictionary = null, .release = null, .private_data = null };
    var no_values = [_]u8{0b000};
    var int_values = [_]i64{ 0, 0, 0 };
    var int_buffers = [_]?*anyopaque{ @ptrCast(&no_values), @ptrCast(&int_values) };
    var ints = ArrowArray{ .length = 3, .null_count = 3, .offset = 0, .n_buffers = 2, .n_children = 0, .buffers = &int_buffers, .children = null, .dictionary = null, .release = null, .private_data = null };
    var arena_state = std.heap.ArenaAllocator.init(allocator);
    defer arena_state.deinit();
    var decimals = try testDecimalArray(arena_state.allocator(), 16, &.{ 150, null, -225 });

    var map_offsets = [_]i32{ 0, 1, 1, 1, 3 };
    var map_validity = [_]u8{0b1101};
    var struct_buffers = [_]?*anyopaque{null};
    var int_entry_children = [_]*ArrowArray{ &keys, &ints };
    var int_entries = ArrowArray{ .length = 3, .null_count = 0, .offset = 0, .n_buffers = 1, .n_children = 2, .buffers = &struct_buffers, .children = &int_entry_children, .dictionary = null, .release = null, .private_data = null };
    var dec_entry_children = [_]*ArrowArray{ &keys, &decimals };
    var dec_entries = ArrowArray{ .length = 3, .null_count = 0, .offset = 0, .n_buffers = 1, .n_children = 2, .buffers = &struct_buffers, .children = &dec_entry_children, .dictionary = null, .release = null, .private_data = null };
    var map_buffers = [_]?*anyopaque{ @ptrCast(&map_validity), @ptrCast(&map_offsets) };
    var int_map_children = [_]*ArrowArray{&int_entries};
    const int_map = ArrowArray{ .length = 4, .null_count = 1, .offset = 0, .n_buffers = 2, .n_children = 1, .buffers = &map_buffers, .children = &int_map_children, .dictionary = null, .release = null, .private_data = null };
    var dec_map_children = [_]*ArrowArray{&dec_entries};
    const dec_map = ArrowArray{ .length = 4, .null_count = 1, .offset = 0, .n_buffers = 2, .n_children = 1, .buffers = &map_buffers, .children = &dec_map_children, .dictionary = null, .release = null, .private_data = null };

    var key_sch = ArrowSchema{ .format = "u", .name = "key", .metadata = null, .flags = 0, .n_children = 0, .children = null, .dictionary = null, .release = null, .private_data = null };
    var int_sch = testLeafSchema("l", "value");
    var dec_sch = testLeafSchema("d:9,2", "value");
    var int_entry_sch_children = [_]*ArrowSchema{ &key_sch, &int_sch };
    var int_entry_sch = ArrowSchema{ .format = "+s", .name = "entries", .metadata = null, .flags = 0, .n_children = 2, .children = &int_entry_sch_children, .dictionary = null, .release = null, .private_data = null };
    var dec_entry_sch_children = [_]*ArrowSchema{ &key_sch, &dec_sch };
    var dec_entry_sch = ArrowSchema{ .format = "+s", .name = "entries", .metadata = null, .flags = 0, .n_children = 2, .children = &dec_entry_sch_children, .dictionary = null, .release = null, .private_data = null };
    var int_map_sch_children = [_]*ArrowSchema{&int_entry_sch};
    var dec_map_sch_children = [_]*ArrowSchema{&dec_entry_sch};
    var schemas = [_]ArrowSchema{
        .{ .format = "+m", .name = "ints", .metadata = null, .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 1, .children = &int_map_sch_children, .dictionary = null, .release = null, .private_data = null },
        .{ .format = "+m", .name = "decs", .metadata = null, .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 1, .children = &dec_map_sch_children, .dictionary = null, .release = null, .private_data = null },
    };
    var schema_ptrs = [_]*ArrowSchema{ &schemas[0], &schemas[1] };
    const root = ArrowSchema{ .format = "+s", .name = "", .metadata = null, .flags = 0, .n_children = 2, .children = &schema_ptrs, .dictionary = null, .release = null, .private_data = null };
    const col_defs = try importSchemaFromArrow(allocator, &root);
    defer freeImportedColumnDefs(allocator, col_defs);

    var writer = try api_writer_mod.writeToBuffer(allocator, col_defs);
    try writeRowGroupFromArrow(&writer, allocator, &.{ int_map, dec_map }, &schemas);
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();
    // Leaf columns: ints.key, ints.value, decs.key, decs.value.
    const chunks = dr.metadata.row_groups[0].columns;
    try std.testing.expectEqual(format.PhysicalType.byte_array, chunks[0].meta_data.?.type_);
    try std.testing.expectEqual(format.PhysicalType.int64, chunks[1].meta_data.?.type_);
    try std.testing.expectEqual(format.PhysicalType.int32, chunks[3].meta_data.?.type_);
    for (dr.metadata.schema) |elem| {
        if (std.mem.eql(u8, elem.name, "key")) try std.testing.expect(elem.logical_type != null and elem.logical_type.? == .string);
    }

    const tree = try buildSchemaTree(arena_state.allocator(), dr.metadata.schema);
    var result = try readColumns(allocator, dr.getSource(), dr.metadata, 0, .{});
    defer result.deinit();
    var got: std.Io.Writer.Allocating = .init(allocator);
    defer got.deinit();
    for (0..4) |row| {
        for (tree, 0..) |*node, c| {
            try canonEntry(&got.writer, dr.metadata.schema, node, &result.arrays[c], row, false);
            try got.writer.writeByte(' ');
        }
        try got.writer.writeByte('\n');
    }
    try std.testing.expectEqualStrings(
        "[(x61:n)] [(x61:e150)] \n" ++
            "n n \n" ++
            "[] [] \n" ++
            "[(x62:n),(x63:n)] [(x62:n),(x63:e-225)] \n",
        got.written(),
    );
}

test "round-trip: arrow write then read - decimals in Arrow layout" {
    const allocator = std.testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const max30: i256 = std.math.pow(i256, 10, 30) - 1;
    const max50: i256 = std.math.pow(i256, 10, 50) - 1;
    const d9 = [_]?i256{ 12345, -99999, null };
    const d18 = [_]?i256{ 123456789012345678, -1, 0 };
    const d30 = [_]?i256{ -max30, null, max30 };
    const d50 = [_]?i256{ max50, -max50, null };
    const d9_32 = [_]?i256{ 1, null, -2 };

    // Format, bytes per Arrow entry, values; the Parquet storage follows from the precision.
    const Case = struct { format: [*:0]const u8, name: [*:0]const u8, width: usize, values: []const ?i256, physical: format.PhysicalType, type_length: ?i32, read_format: []const u8, read_width: usize };
    const cases = [_]Case{
        .{ .format = "d:9,2", .name = "d9", .width = 16, .values = &d9, .physical = .int32, .type_length = null, .read_format = "d:9,2", .read_width = 16 },
        .{ .format = "d:18,4,128", .name = "d18", .width = 16, .values = &d18, .physical = .int64, .type_length = null, .read_format = "d:18,4", .read_width = 16 },
        .{ .format = "d:30,2", .name = "d30", .width = 16, .values = &d30, .physical = .fixed_len_byte_array, .type_length = 13, .read_format = "d:30,2", .read_width = 16 },
        .{ .format = "d:50,2,256", .name = "d50", .width = 32, .values = &d50, .physical = .fixed_len_byte_array, .type_length = 21, .read_format = "d:50,2,256", .read_width = 32 },
        .{ .format = "d:9,2,32", .name = "d9_32", .width = 4, .values = &d9_32, .physical = .int32, .type_length = null, .read_format = "d:9,2", .read_width = 16 },
    };

    var arrays: [cases.len]ArrowArray = undefined;
    var schemas: [cases.len]ArrowSchema = undefined;
    var schema_ptrs: [cases.len]*ArrowSchema = undefined;
    for (cases, 0..) |c, i| {
        arrays[i] = try testDecimalArray(arena, c.width, c.values);
        schemas[i] = testLeafSchema(c.format, c.name);
        schema_ptrs[i] = &schemas[i];
    }
    const root = ArrowSchema{
        .format = "+s", .name = "", .metadata = null, .flags = 0, .n_children = cases.len,
        .children = @ptrCast(&schema_ptrs), .dictionary = null, .release = null, .private_data = null,
    };
    const col_defs = try importSchemaFromArrow(allocator, &root);
    defer freeImportedColumnDefs(allocator, col_defs);
    for (cases, col_defs) |c, def| {
        try std.testing.expectEqual(c.physical, def.type_);
        try std.testing.expectEqual(c.type_length, def.type_length);
    }

    var writer = try api_writer_mod.writeToBuffer(allocator, col_defs);
    try writeRowGroupFromArrow(&writer, allocator, &arrays, &schemas);
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();
    var result = try readColumns(allocator, dr.getSource(), dr.metadata, 0, .{});
    defer result.deinit();
    for (cases, 0..) |c, i| {
        try std.testing.expectEqualStrings(c.read_format, std.mem.span(result.schema.children.?[i].format));
        try expectDecimalArray(&result.arrays[i], c.read_width, c.values);
    }
}

test "round-trip: arrow write then read - decimals in a list and a struct" {
    const allocator = std.testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    // list<decimal(18,2)>: [[1.50, null], null, [], [-3.25]]
    const elements = [_]?i256{ 150, null, -325 };
    var element_arr = try testDecimalArray(arena, 16, &elements);
    var element_sch = testLeafSchema("d:18,2", "element");
    var list_offsets = [_]i32{ 0, 2, 2, 2, 3 };
    var list_validity = [_]u8{0b1101};
    var list_buffers = [_]?*anyopaque{ @ptrCast(&list_validity), @ptrCast(&list_offsets) };
    var list_children = [_]*ArrowArray{&element_arr};
    var list_child_schemas = [_]*ArrowSchema{&element_sch};
    const list_arr = ArrowArray{
        .length = 4, .null_count = 1, .offset = 0, .n_buffers = 2, .n_children = 1,
        .buffers = &list_buffers, .children = &list_children, .dictionary = null, .release = null, .private_data = null,
    };
    const list_sch = ArrowSchema{
        .format = "+l", .name = "prices", .metadata = null, .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 1,
        .children = &list_child_schemas, .dictionary = null, .release = null, .private_data = null,
    };

    // struct<a: decimal(30,2)>: [{a: 1.00}, {a: null}, null, {a: -10^29}]
    const big: i256 = -std.math.pow(i256, 10, 29);
    const fields = [_]?i256{ 100, null, 0, big };
    var field_arr = try testDecimalArray(arena, 16, &fields);
    var field_sch = testLeafSchema("d:30,2", "a");
    var struct_validity = [_]u8{0b1011};
    var struct_buffers = [_]?*anyopaque{@ptrCast(&struct_validity)};
    var struct_children = [_]*ArrowArray{&field_arr};
    var struct_child_schemas = [_]*ArrowSchema{&field_sch};
    const struct_arr = ArrowArray{
        .length = 4, .null_count = 1, .offset = 0, .n_buffers = 1, .n_children = 1,
        .buffers = &struct_buffers, .children = &struct_children, .dictionary = null, .release = null, .private_data = null,
    };
    const struct_sch = ArrowSchema{
        .format = "+s", .name = "point", .metadata = null, .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 1,
        .children = &struct_child_schemas, .dictionary = null, .release = null, .private_data = null,
    };

    var schemas = [_]ArrowSchema{ list_sch, struct_sch };
    var schema_ptrs = [_]*ArrowSchema{ &schemas[0], &schemas[1] };
    const root = ArrowSchema{
        .format = "+s", .name = "", .metadata = null, .flags = 0, .n_children = 2,
        .children = &schema_ptrs, .dictionary = null, .release = null, .private_data = null,
    };
    const col_defs = try importSchemaFromArrow(allocator, &root);
    defer freeImportedColumnDefs(allocator, col_defs);

    var writer = try api_writer_mod.writeToBuffer(allocator, col_defs);
    try writeRowGroupFromArrow(&writer, allocator, &.{ list_arr, struct_arr }, &schemas);
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();
    var result = try readColumns(allocator, dr.getSource(), dr.metadata, 0, .{});
    defer result.deinit();

    const list = &result.arrays[0];
    try std.testing.expectEqual(@as(i64, 1), list.null_count);
    const read_offsets: [*]const i32 = @ptrCast(@alignCast(list.buffers[1].?));
    try std.testing.expectEqualSlices(i32, &list_offsets, read_offsets[0..5]);
    try std.testing.expectEqualStrings("d:18,2", std.mem.span(result.schema.children.?[0].children.?[0].format));
    try expectDecimalArray(list.children.?[0], 16, &elements);

    const st = &result.arrays[1];
    try std.testing.expectEqual(@as(i64, 1), st.null_count);
    try std.testing.expectEqualStrings("d:30,2", std.mem.span(result.schema.children.?[1].children.?[0].format));
    // Struct slot 2 is null; its field reads back as null.
    try expectDecimalArray(st.children.?[0], 16, &.{ 100, null, null, big });
}

test "decimal files read as Arrow decimal128" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    // parquet-testing files holding 1.00, 2.00, ... in INT32, INT64, FIXED_LEN_BYTE_ARRAY
    // and BYTE_ARRAY decimals.
    const files = [_][]const u8{ "int32_decimal.parquet", "int64_decimal.parquet", "fixed_length_decimal.parquet", "fixed_length_decimal_legacy.parquet", "byte_array_decimal.parquet" };
    var dir = std.Io.Dir.cwd().openDir(io, "../test-files-wild/parquet-testing/data", .{}) catch return error.SkipZigTest;
    defer dir.close(io);
    for (files) |name| {
        const file = try dir.openFile(io, name, .{});
        defer file.close(io);
        var reader = try @import("../../lib.zig").openFileDynamic(allocator, file, io, .{});
        defer reader.deinit();
        var result = try readColumns(allocator, reader.getSource(), reader.metadata, 0, .{});
        defer result.deinit();
        const fmt = std.mem.span(result.schema.children.?[0].format);
        try std.testing.expect(std.mem.startsWith(u8, fmt, "d:") and std.mem.count(u8, fmt, ",") == 1);
        const arr = &result.arrays[0];
        try std.testing.expect(arr.length >= 4);
        const data: [*]const u8 = @ptrCast(arr.buffers[1].?);
        for (0..@intCast(arr.length)) |i| {
            std.testing.expectEqual(@as(i256, @intCast((i + 1) * 100)), arrowDecimalAt(data, 16, i)) catch |err| {
                std.debug.print("{s} entry {d}\n", .{ name, i });
                return err;
            };
        }
    }
}

// ============================================================================
// Arrow write round-trip tests: date64
// ============================================================================

test "round-trip: arrow write then read - date64" {
    const allocator = std.testing.allocator;
    const n: usize = 3;
    const bitmap_len: usize = 1;

    const validity = try allocator.alloc(u8, bitmap_len);
    defer allocator.free(validity);
    @memset(validity, 0xFF);
    arrow.clearBit(validity, 1);

    const data_mem = try allocator.alloc(u8, n * 8);
    defer allocator.free(data_mem);
    const typed: [*]i64 = @ptrCast(@alignCast(data_mem.ptr));
    typed[0] = 1705363200000; // 2024-01-15 in millis = day 19738
    typed[1] = 0; // null
    typed[2] = 0; // epoch = day 0

    var buffers = [_]?*anyopaque{ @ptrCast(validity.ptr), @ptrCast(data_mem.ptr) };
    const d64_arr = ArrowArray{
        .length = 3, .null_count = 1, .offset = 0, .n_buffers = 2,
        .n_children = 0, .buffers = &buffers, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };
    const d64_sch = ArrowSchema{
        .format = "tdm", .name = "date_col", .metadata = null,
        .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 0, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };

    const col_defs = [_]ColumnDef{
        .{ .name = "date_col", .type_ = .int32, .optional = true, .logical_type = .date },
    };

    var writer = try api_writer_mod.writeToBuffer(allocator, &col_defs);
    const arrays = [_]ArrowArray{d64_arr};
    const schemas = [_]ArrowSchema{d64_sch};
    try writeRowGroupFromArrow(&writer, allocator, &arrays, &schemas);
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();
    var result = try readColumns(allocator, dr.getSource(), dr.metadata, 0, .{});
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.arrays.len);
    const read_arr = &result.arrays[0];
    try std.testing.expectEqual(@as(i64, 3), read_arr.length);
    try std.testing.expectEqual(@as(i64, 1), read_arr.null_count);

    const read_data: [*]const i32 = @ptrCast(@alignCast(read_arr.buffers[1].?));
    try std.testing.expectEqual(@as(i32, 19738), read_data[0]); // 1705276800000 / 86400000
    try std.testing.expectEqual(@as(i32, 0), read_data[2]); // epoch
}

// ============================================================================
// Arrow write round-trip tests: time32
// ============================================================================

test "round-trip: arrow write then read - time32 seconds and millis" {
    const allocator = std.testing.allocator;
    const n: usize = 3;
    const bitmap_len: usize = 1;

    // Time32 seconds (tts -> stored as millis)
    const tts_validity = try allocator.alloc(u8, bitmap_len);
    defer allocator.free(tts_validity);
    @memset(tts_validity, 0xFF);

    const tts_data = try allocator.alloc(u8, n * 4);
    defer allocator.free(tts_data);
    const tts_typed: [*]i32 = @ptrCast(@alignCast(tts_data.ptr));
    tts_typed[0] = 3600; // 1 hour in seconds
    tts_typed[1] = 0; // midnight
    tts_typed[2] = 43200; // noon

    var tts_buffers = [_]?*anyopaque{ @ptrCast(tts_validity.ptr), @ptrCast(tts_data.ptr) };
    const tts_arr = ArrowArray{
        .length = 3, .null_count = 0, .offset = 0, .n_buffers = 2,
        .n_children = 0, .buffers = &tts_buffers, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };
    const tts_sch = ArrowSchema{
        .format = "tts", .name = "time_sec", .metadata = null,
        .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 0, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };

    // Time32 millis (ttm -> passthrough)
    const ttm_validity = try allocator.alloc(u8, bitmap_len);
    defer allocator.free(ttm_validity);
    @memset(ttm_validity, 0xFF);
    arrow.clearBit(ttm_validity, 2);

    const ttm_data = try allocator.alloc(u8, n * 4);
    defer allocator.free(ttm_data);
    const ttm_typed: [*]i32 = @ptrCast(@alignCast(ttm_data.ptr));
    ttm_typed[0] = 3600000; // 1 hour in millis
    ttm_typed[1] = 0; // midnight
    ttm_typed[2] = 0; // null

    var ttm_buffers = [_]?*anyopaque{ @ptrCast(ttm_validity.ptr), @ptrCast(ttm_data.ptr) };
    const ttm_arr = ArrowArray{
        .length = 3, .null_count = 1, .offset = 0, .n_buffers = 2,
        .n_children = 0, .buffers = &ttm_buffers, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };
    const ttm_sch = ArrowSchema{
        .format = "ttm", .name = "time_ms", .metadata = null,
        .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 0, .children = null,
        .dictionary = null, .release = null, .private_data = null,
    };

    const col_defs = [_]ColumnDef{
        .{ .name = "time_sec", .type_ = .int32, .optional = true, .logical_type = .{ .time = .{ .is_adjusted_to_utc = false, .unit = .millis } } },
        .{ .name = "time_ms", .type_ = .int32, .optional = true, .logical_type = .{ .time = .{ .is_adjusted_to_utc = false, .unit = .millis } } },
    };

    var writer = try api_writer_mod.writeToBuffer(allocator, &col_defs);
    const arrays = [_]ArrowArray{ tts_arr, ttm_arr };
    const schemas = [_]ArrowSchema{ tts_sch, ttm_sch };
    try writeRowGroupFromArrow(&writer, allocator, &arrays, &schemas);
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();
    var result = try readColumns(allocator, dr.getSource(), dr.metadata, 0, .{});
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 2), result.arrays.len);

    // Time32 seconds -> millis (* 1000)
    const read_tts: [*]const i32 = @ptrCast(@alignCast(result.arrays[0].buffers[1].?));
    try std.testing.expectEqual(@as(i32, 3600000), read_tts[0]); // 3600 * 1000
    try std.testing.expectEqual(@as(i32, 0), read_tts[1]);
    try std.testing.expectEqual(@as(i32, 43200000), read_tts[2]); // 43200 * 1000

    // Time32 millis passthrough
    const read_ttm: [*]const i32 = @ptrCast(@alignCast(result.arrays[1].buffers[1].?));
    try std.testing.expectEqual(@as(i32, 3600000), read_ttm[0]);
    try std.testing.expectEqual(@as(i32, 0), read_ttm[1]);
    try std.testing.expectEqual(@as(i64, 1), result.arrays[1].null_count);
}

test "checkedArray refuses offsets and lengths outside the array" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const ints = [_]i32{ 1, 2, 3 };
    var int_buffers = [_]?*anyopaque{ null, @ptrCast(@constCast(&ints)) };
    var int_sch = std.mem.zeroes(ArrowSchema);
    int_sch.format = "i";
    var arr = std.mem.zeroes(ArrowArray);
    arr.length = 3;
    arr.n_buffers = 2;
    arr.buffers = &int_buffers;
    _ = try checkedArray(arena.allocator(), &arr, &int_sch, 0, 3, 0);
    arr.offset = -1;
    try std.testing.expectError(error.TypeMismatch, checkedArray(arena.allocator(), &arr, &int_sch, 0, 3, 0));
    arr.offset = 0;
    arr.n_buffers = 1; // fewer than the 2 buffers of "i"
    try std.testing.expectError(error.TypeMismatch, checkedArray(arena.allocator(), &arr, &int_sch, 0, 3, 0));

    // Strings with decreasing offsets.
    const offsets = [_]i32{ 0, 5, 2 };
    const data = "hello";
    var str_buffers = [_]?*anyopaque{ null, @ptrCast(@constCast(&offsets)), @ptrCast(@constCast(data.ptr)) };
    var str_sch = std.mem.zeroes(ArrowSchema);
    str_sch.format = "u";
    var str = std.mem.zeroes(ArrowArray);
    str.length = 2;
    str.n_buffers = 3;
    str.buffers = &str_buffers;
    try std.testing.expectError(error.TypeMismatch, checkedArray(arena.allocator(), &str, &str_sch, 0, 2, 0));

    // Strings with a negative offset.
    const negative = [_]i32{ 0, -1 };
    str_buffers[1] = @ptrCast(@constCast(&negative));
    str.length = 1;
    try std.testing.expectError(error.TypeMismatch, checkedArray(arena.allocator(), &str, &str_sch, 0, 1, 0));

    // A list whose offsets address more entries than its child holds.
    arr.n_buffers = 2;
    const list_offsets = [_]i32{ 0, 100 };
    var list_buffers = [_]?*anyopaque{ null, @ptrCast(@constCast(&list_offsets)) };
    var child_ptr: *ArrowArray = &arr;
    var child_sch_ptr: *ArrowSchema = &int_sch;
    var list_sch = std.mem.zeroes(ArrowSchema);
    list_sch.format = "+l";
    list_sch.n_children = 1;
    list_sch.children = @ptrCast(&child_sch_ptr);
    var list = std.mem.zeroes(ArrowArray);
    list.length = 1;
    list.n_buffers = 2;
    list.n_children = 1;
    list.buffers = &list_buffers;
    list.children = @ptrCast(&child_ptr);
    try std.testing.expectError(error.TypeMismatch, checkedArray(arena.allocator(), &list, &list_sch, 0, 1, 0));

    // A map whose entries are not a struct of two.
    var map_sch = list_sch;
    map_sch.format = "+m";
    var one_entry = [_]i32{ 0, 1 };
    list_buffers[1] = @ptrCast(&one_entry);
    try std.testing.expectError(error.TypeMismatch, checkedArray(arena.allocator(), &list, &map_sch, 0, 1, 0));

    // A struct array with fewer children than its schema.
    var no_validity = [_]?*anyopaque{null};
    var two_schemas = [_]*ArrowSchema{ &int_sch, &int_sch };
    var two_sch = list_sch;
    two_sch.format = "+s";
    two_sch.n_children = 2;
    two_sch.children = &two_schemas;
    var one_child = list;
    one_child.buffers = &no_validity;
    one_child.n_buffers = 1;
    try std.testing.expectError(error.TypeMismatch, checkedArray(arena.allocator(), &one_child, &two_sch, 0, 1, 0));

    // Structs nested as deep as the limit, and one deeper.
    var schemas: [max_arrow_depth + 2]ArrowSchema = undefined;
    var arrays: [max_arrow_depth + 2]ArrowArray = undefined;
    var schema_children: [max_arrow_depth + 1][1]*ArrowSchema = undefined;
    var array_children: [max_arrow_depth + 1][1]*ArrowArray = undefined;
    for (0..max_arrow_depth + 1) |i| {
        schema_children[i] = .{&schemas[i + 1]};
        array_children[i] = .{&arrays[i + 1]};
        schemas[i] = two_sch;
        schemas[i].n_children = 1;
        schemas[i].children = &schema_children[i];
        arrays[i] = one_child;
        arrays[i].children = &array_children[i];
    }
    schemas[max_arrow_depth + 1] = int_sch;
    arrays[max_arrow_depth + 1] = arr;
    try std.testing.expectError(error.TypeMismatch, checkedArray(arena.allocator(), &arrays[0], &schemas[0], 0, 1, 0));
    _ = try checkedArray(arena.allocator(), &arrays[1], &schemas[1], 0, 1, 0);

    // A fixed-size binary width of -1.
    try std.testing.expectError(error.InvalidSchema, ArrowFormatInfo.parse("w:-1"));
}

test "Arrow write: buffers at addresses not aligned to the element size" {
    const allocator = std.testing.allocator;

    // The Arrow C Data Interface recommends aligned buffers but does not require them. Each
    // buffer here starts one byte past an 8-byte boundary.
    var ints: [1 + 3 * 8]u8 align(8) = @splat(0);
    for ([_]i64{ 100, -200, 300 }, 0..) |v, i| std.mem.writeInt(i64, ints[1 + i * 8 ..][0..8], v, native_endian);
    var str_offsets: [1 + 4 * 4]u8 align(8) = @splat(0);
    for ([_]i32{ 0, 2, 2, 5 }, 0..) |v, i| std.mem.writeInt(i32, str_offsets[1 + i * 4 ..][0..4], v, native_endian);
    var list_offsets: [1 + 4 * 4]u8 align(8) = @splat(0);
    for ([_]i32{ 0, 2, 2, 3 }, 0..) |v, i| std.mem.writeInt(i32, list_offsets[1 + i * 4 ..][0..4], v, native_endian);
    var elems: [1 + 3 * 4]u8 align(8) = @splat(0);
    for ([_]i32{ 7, 8, -9 }, 0..) |v, i| std.mem.writeInt(i32, elems[1 + i * 4 ..][0..4], v, native_endian);
    var chars = "abcde".*;

    var int_buffers = [_]?*anyopaque{ null, @ptrCast(&ints[1]) };
    const int_arr = ArrowArray{ .length = 3, .null_count = 0, .offset = 0, .n_buffers = 2, .n_children = 0, .buffers = &int_buffers, .children = null, .dictionary = null, .release = null, .private_data = null };
    var str_buffers = [_]?*anyopaque{ null, @ptrCast(&str_offsets[1]), @ptrCast(&chars) };
    const str_arr = ArrowArray{ .length = 3, .null_count = 0, .offset = 0, .n_buffers = 3, .n_children = 0, .buffers = &str_buffers, .children = null, .dictionary = null, .release = null, .private_data = null };
    var elem_buffers = [_]?*anyopaque{ null, @ptrCast(&elems[1]) };
    var elem_arr = ArrowArray{ .length = 3, .null_count = 0, .offset = 0, .n_buffers = 2, .n_children = 0, .buffers = &elem_buffers, .children = null, .dictionary = null, .release = null, .private_data = null };
    var list_buffers = [_]?*anyopaque{ null, @ptrCast(&list_offsets[1]) };
    var list_children = [_]*ArrowArray{&elem_arr};
    const list_arr = ArrowArray{ .length = 3, .null_count = 0, .offset = 0, .n_buffers = 2, .n_children = 1, .buffers = &list_buffers, .children = &list_children, .dictionary = null, .release = null, .private_data = null };

    var int_sch = testLeafSchema("l", "n");
    var str_sch = testLeafSchema("u", "s");
    var elem_sch = testLeafSchema("i", "element");
    var list_sch_children = [_]*ArrowSchema{&elem_sch};
    var list_sch = ArrowSchema{ .format = "+l", .name = "items", .metadata = null, .flags = arrow.ARROW_FLAG_NULLABLE, .n_children = 1, .children = &list_sch_children, .dictionary = null, .release = null, .private_data = null };
    var root_children = [_]*ArrowSchema{ &int_sch, &str_sch, &list_sch };
    const root = ArrowSchema{ .format = "+s", .name = "", .metadata = null, .flags = 0, .n_children = 3, .children = &root_children, .dictionary = null, .release = null, .private_data = null };

    const col_defs = try importSchemaFromArrow(allocator, &root);
    defer freeImportedColumnDefs(allocator, col_defs);
    var writer = try api_writer_mod.writeToBuffer(allocator, col_defs);
    try writeRowGroupFromArrow(&writer, allocator, &.{ int_arr, str_arr, list_arr }, &.{ int_sch, str_sch, list_sch });
    try writer.close();
    const buf = try writer.toOwnedSlice();
    defer allocator.free(buf);
    writer.deinit();

    var dr = try api_reader_mod.openBufferDynamic(allocator, buf, .{});
    defer dr.deinit();
    var result = try readColumns(allocator, dr.getSource(), dr.metadata, 0, .{});
    defer result.deinit();

    const read_ints: [*]const i64 = @ptrCast(@alignCast(result.arrays[0].buffers[1].?));
    try std.testing.expectEqualSlices(i64, &.{ 100, -200, 300 }, read_ints[0..3]);
    const read_str_offsets: [*]const i32 = @ptrCast(@alignCast(result.arrays[1].buffers[1].?));
    try std.testing.expectEqualSlices(i32, &.{ 0, 2, 2, 5 }, read_str_offsets[0..4]);
    const read_chars: [*]const u8 = @ptrCast(result.arrays[1].buffers[2].?);
    try std.testing.expectEqualStrings("abcde", read_chars[0..5]);
    const read_list_offsets: [*]const i32 = @ptrCast(@alignCast(result.arrays[2].buffers[1].?));
    try std.testing.expectEqualSlices(i32, &.{ 0, 2, 2, 3 }, read_list_offsets[0..4]);
    const read_elems: [*]const i32 = @ptrCast(@alignCast(result.arrays[2].children.?[0].buffers[1].?));
    try std.testing.expectEqualSlices(i32, &.{ 7, 8, -9 }, read_elems[0..3]);
}
