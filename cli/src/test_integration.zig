//! Integration tests for pqi CLI
//! These tests run the compiled pqi binary against real parquet files

const std = @import("std");
const testing = std.testing;
const io = std.testing.io;

const test_file_basic = "../test-files-arrow/basic/basic_types_plain_uncompressed.parquet";
const test_file_multi_rg = "../test-files-arrow/structure/multiple_row_groups.parquet";

const parquet = @import("parquet");
const helpers = @import("helpers.zig");

/// Writes `bytes` to a file in the build cache and returns its path.
fn writeTemp(name: []const u8, bytes: []const u8) ![]const u8 {
    try std.Io.Dir.cwd().createDirPath(io, ".zig-cache/tmp");
    const path = try std.fmt.allocPrint(testing.allocator, ".zig-cache/tmp/{s}", .{name});
    errdefer testing.allocator.free(path);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = bytes });
    return path;
}

/// A file without column data: the magic bytes around the serialized `metadata`.
fn footerOnlyFile(metadata: *const parquet.format.FileMetaData) ![]u8 {
    const allocator = testing.allocator;
    var thrift_writer = parquet.internals.thrift.CompactWriter.init(allocator);
    defer thrift_writer.deinit();
    try metadata.serialize(&thrift_writer);
    const footer = thrift_writer.getWritten();
    var len: [4]u8 = undefined;
    std.mem.writeInt(u32, &len, @intCast(footer.len), .little);
    return std.mem.concat(allocator, u8, &.{ "PAR1", footer, &len, "PAR1" });
}

/// Runs `command` on a file and expects it to end by itself with `code`: a crash ends it by
/// a signal. Returns the standard output.
fn expectExit(command: []const []const u8, code: u8) ![]u8 {
    const result = try runPq(testing.allocator, command);
    defer testing.allocator.free(result.stderr);
    errdefer testing.allocator.free(result.stdout);
    try testing.expect(result.term == .exited);
    try testing.expectEqual(code, result.term.exited);
    return result.stdout;
}

test "pq prints no control characters from file text" {
    const allocator = testing.allocator;
    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();
    try writer.addColumn("na\x1b]52;c;eA==\x07me", parquet.TypeInfo.string, .{});
    try writer.begin();
    try writer.setBytes(0, "red\x7f \u{9b}31m \xff caf\u{e9}\nnext");
    try writer.addRow();
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer allocator.free(bytes);
    const path = try writeTemp("control_characters.parquet", bytes);
    defer allocator.free(path);

    const commands = [_][]const []const u8{
        &.{ "schema", path },    &.{ "head", path }, &.{ "cat", path },    &.{ "cat", path, "--json" }, &.{ "stats", path },
        &.{ "rowgroups", path }, &.{ "size", path }, &.{ "column", path }, &.{ "page-index", path },
    };
    for (commands) |command| {
        const out = try expectExit(command, 0);
        defer allocator.free(out);
        try testing.expect(std.unicode.utf8ValidateSlice(out));
        try testing.expect(std.mem.indexOf(u8, out, "\\u001b]52;c;eA==\\u0007me") != null);
        var chars = (try std.unicode.Utf8View.init(out)).iterator();
        while (chars.nextCodepoint()) |c| {
            try testing.expect(c == '\n' or (c >= 0x20 and c < 0x7f) or c >= 0xa0);
        }
    }

    const table = try expectExit(&.{ "cat", path }, 0);
    defer allocator.free(table);
    try testing.expect(std.mem.indexOf(u8, table, "red\\u007f \\u009b31m \\xff caf\u{e9}\\nnext") != null);
    const json = try expectExit(&.{ "cat", path, "--json" }, 0);
    defer allocator.free(json);
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, json, .{});
    defer parsed.deinit();
}

/// A file with 7 INT32 columns and 2 row groups of 3 rows; column c of row r holds 10 * r + c.
fn wideFile() ![]u8 {
    var writer = try parquet.createBufferDynamic(testing.allocator);
    defer writer.deinit();
    for ([_][]const u8{ "a", "b", "c", "d", "e", "f", "g" }) |name| try writer.addColumn(name, parquet.TypeInfo.int32, .{});
    writer.setRowGroupSize(3);
    try writer.begin();
    for (0..6) |r| {
        for (0..7) |c| try writer.setInt32(c, @intCast(10 * r + c));
        try writer.addRow();
    }
    try writer.close();
    return writer.toOwnedSlice();
}

test "ColumnReads stays below the reader's value limit" {
    const allocator = testing.allocator;
    const bytes = try wideFile();
    defer allocator.free(bytes);
    // Two of the seven columns fit in one read.
    var reader = try parquet.openBufferDynamic(allocator, bytes, .{ .limits = .{ .max_row_values = 6 } });
    defer reader.deinit();
    try testing.expectError(error.AllocationLimitExceeded, reader.readAllRows(1));

    var reads: helpers.ColumnReads = .{ .allocator = allocator, .reader = &reader, .row_group = 1, .num_columns = 7 };
    var columns: usize = 0;
    while (try reads.next()) |part| {
        defer part.deinit();
        try testing.expectEqual(columns, part.first_column);
        try testing.expectEqual(3, part.rows.len);
        for (part.rows, 3..) |row, r| for (row.values, columns..) |value, c| {
            try testing.expectEqual(@as(i32, @intCast(10 * r + c)), value.int32_val);
        };
        columns += part.rows[0].values.len;
    }
    try testing.expectEqual(7, columns);
}

test "pq head and cat print rows across row groups, and cat has a value limit" {
    const allocator = testing.allocator;
    const bytes = try wideFile();
    defer allocator.free(bytes);
    const path = try writeTemp("wide.parquet", bytes);
    defer allocator.free(path);

    const head = try expectExit(&.{ "head", path, "-n", "4" }, 0);
    defer allocator.free(head);
    try testing.expectEqualStrings(
        \\| a  | b  | c  | d  | e  | f  | g  |
        \\|----|----|----|----|----|----|----|
        \\| 0  | 1  | 2  | 3  | 4  | 5  | 6  |
        \\| 10 | 11 | 12 | 13 | 14 | 15 | 16 |
        \\| 20 | 21 | 22 | 23 | 24 | 25 | 26 |
        \\| 30 | 31 | 32 | 33 | 34 | 35 | 36 |
        \\
        \\(4 of 6 rows shown)
        \\
    , head);

    // A table holds the 42 values of the file, JSON the 21 of a row group.
    const cases = [_]struct { args: []const []const u8, code: u8 }{
        .{ .args = &.{ "cat", path, "--max-values", "42" }, .code = 0 },
        .{ .args = &.{ "cat", path, "--max-values", "41" }, .code = 1 },
        .{ .args = &.{ "cat", path, "--json", "--max-values", "21" }, .code = 0 },
        .{ .args = &.{ "cat", path, "--json", "--max-values", "20" }, .code = 1 },
    };
    for (cases) |case| {
        const out = try expectExit(case.args, case.code);
        defer allocator.free(out);
        try testing.expectEqual(case.code == 0, out.len > 0);
    }
}

test "pq cat --json escapes map keys that are not strings" {
    const allocator = testing.allocator;
    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();
    const key = try writer.allocSchemaNode(.{ .double = .{} });
    const val = try writer.allocSchemaNode(.{ .int32 = .{} });
    const map = try writer.allocSchemaNode(.{ .map = .{ .key = key, .value = val } });
    try writer.addColumnNested("m", map, .{});
    try writer.begin();
    try writer.beginMap(0);
    try writer.beginMapEntry(0);
    try writer.appendNestedValue(0, .{ .double_val = std.math.inf(f64) });
    try writer.appendNestedValue(0, .{ .int32_val = 7 });
    try writer.endMapEntry(0);
    try writer.endMap(0);
    try writer.addRow();
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer allocator.free(bytes);
    const path = try writeTemp("map_keys.parquet", bytes);
    defer allocator.free(path);

    const out = try expectExit(&.{ "cat", path, "--json" }, 0);
    defer allocator.free(out);
    try testing.expectEqualStrings("{\"m\":{\"\\\"inf\\\"\":7}}\n", out);
}

test "pq commands do not crash on malformed footers" {
    const allocator = testing.allocator;
    const format = parquet.format;

    var no_schema = [_]format.SchemaElement{};
    var many_children = [_]format.SchemaElement{
        .{ .name = "root", .num_children = std.math.maxInt(i32) },
        .{ .name = "a", .type_ = .int32 },
    };
    // Each group claims more children than the schema has left.
    var deep: [20_000]format.SchemaElement = undefined;
    @memset(&deep, .{ .name = "g", .num_children = 2 });
    deep[0].num_children = 1;
    var one_column = [_]format.SchemaElement{
        .{ .name = "root", .num_children = 1 },
        .{ .name = "a", .type_ = .int32 },
    };
    const max = std.math.maxInt(i64);
    var path_in_schema = [_][]const u8{"a"};
    // The root has no child count and no type, so it is neither a group nor a column.
    var no_root_group = [_]format.SchemaElement{
        .{ .name = "schema" },
        .{ .name = "a", .type_ = .int32, .repetition_type = .optional },
    };
    var chunk = [_]format.ColumnChunk{.{ .file_path = null, .file_offset = 0, .meta_data = .{
        .type_ = .int32,
        .encodings = &.{},
        .path_in_schema = &path_in_schema,
        .codec = .uncompressed,
        .num_values = max,
        .total_uncompressed_size = max,
        .total_compressed_size = max,
        .data_page_offset = 4,
    } }};
    var row_groups: [3]format.RowGroup = undefined;
    @memset(&row_groups, .{ .columns = &chunk, .total_byte_size = -1, .num_rows = max });

    const schemas = [_][]format.SchemaElement{ &no_schema, &many_children, &deep, &one_column, &no_root_group };
    const commands = [_][]const u8{ "schema", "head", "cat", "stats", "count", "rowgroups", "size", "column", "validate", "page-index" };
    for (schemas, 0..) |schema, i| {
        const metadata: format.FileMetaData = .{
            .version = 2,
            .schema = schema,
            .num_rows = max,
            .row_groups = if (i == 3) &row_groups else &.{},
            .key_value_metadata = null,
            .created_by = null,
        };
        const bytes = try footerOnlyFile(&metadata);
        defer allocator.free(bytes);
        const path = try writeTemp("malformed_footer.parquet", bytes);
        defer allocator.free(path);
        for (commands) |command| {
            const result = try runPq(allocator, &.{ command, path });
            defer allocator.free(result.stdout);
            defer allocator.free(result.stderr);
            testing.expect(result.term == .exited) catch |err| {
                std.debug.print("pqi {s} crashed on schema {d}:\n{s}\n", .{ command, i, result.stderr });
                return err;
            };
        }
    }
}

test "pq prints unsigned min and max values as unsigned" {
    const allocator = testing.allocator;
    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();
    writer.write_page_index = true;
    try writer.addColumn("u", parquet.TypeInfo.uint32, .{});
    try writer.begin();
    for ([_]u32{ 5, 4294967294 }) |value| {
        try writer.setInt32(0, @bitCast(value));
        try writer.addRow();
    }
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer allocator.free(bytes);
    const path = try writeTemp("unsigned_bounds.parquet", bytes);
    defer allocator.free(path);

    const commands = [_][]const []const u8{ &.{ "stats", path }, &.{ "page-index", path }, &.{ "rowgroups", path }, &.{ "column", path, "u" } };
    for (commands) |command| {
        const out = try expectExit(command, 0);
        defer allocator.free(out);
        try testing.expect(std.mem.indexOf(u8, out, "4294967294") != null);
    }
}

/// Runs `command` and expects it to end with `code` and to print each of `parts`.
fn expectPrints(command: []const []const u8, code: u8, parts: []const []const u8) !void {
    const out = try expectExit(command, code);
    defer testing.allocator.free(out);
    for (parts) |part| {
        testing.expect(std.mem.indexOf(u8, out, part) != null) catch |err| {
            std.debug.print("pqi {s} did not print '{s}':\n{s}\n", .{ command[0], part, out });
            return err;
        };
    }
}

/// Runs `command` and expects it to fail and to say `part` on standard error.
fn expectFails(command: []const []const u8, part: []const u8) !void {
    const result = try runPq(testing.allocator, command);
    defer testing.allocator.free(result.stdout);
    defer testing.allocator.free(result.stderr);
    try testing.expect(result.term == .exited);
    try testing.expectEqual(@as(u8, 1), result.term.exited);
    try testing.expect(std.mem.indexOf(u8, result.stderr, part) != null);
}

/// A file with a struct `s` of `x` and `y`, a list `l` of UINT32, a map `m`, a top-level `x`
/// and a UINT64 `u`, with one row and page indexes.
fn nestedFile() ![]u8 {
    var writer = try parquet.createBufferDynamic(testing.allocator);
    defer writer.deinit();
    writer.write_page_index = true;

    const int64 = try writer.allocSchemaNode(.{ .int64 = .{} });
    const uint32 = try writer.allocSchemaNode(.{ .int32 = .{ .logical = .{ .int = .{ .bit_width = 32, .is_signed = false } } } });
    const string = try writer.allocSchemaNode(.{ .byte_array = .{ .logical = .string } });
    var fields = try writer.allocSchemaFields(2);
    fields[0] = .{ .name = try writer.dupeSchemaName("x"), .node = int64 };
    fields[1] = .{ .name = try writer.dupeSchemaName("y"), .node = string };
    try writer.addColumnNested("s", try writer.allocSchemaNode(.{ .struct_ = .{ .fields = fields } }), .{});
    try writer.addColumnNested("l", try writer.allocSchemaNode(.{ .list = uint32 }), .{});
    try writer.addColumnNested("m", try writer.allocSchemaNode(.{ .map = .{ .key = uint32, .value = uint32 } }), .{});
    try writer.addColumn("x", parquet.TypeInfo.int64, .{});
    try writer.addColumn("u", parquet.TypeInfo.uint64, .{});
    try writer.begin();

    const max: parquet.Value = .{ .int32_val = -2 };
    try writer.setValue(0, .{ .struct_val = &.{
        .{ .name = "x", .value = .{ .int64_val = 1 } },
        .{ .name = "y", .value = .{ .bytes_val = "p" } },
    } });
    try writer.setValue(1, .{ .list_val = &.{max} });
    try writer.setValue(2, .{ .map_val = &.{.{ .key = max, .value = max }} });
    try writer.setInt64(3, 500);
    try writer.setInt64(4, -2);
    try writer.addRow();
    try writer.close();
    return writer.toOwnedSlice();
}

test "pq names the leaf columns of a nested file by their dotted paths" {
    const allocator = testing.allocator;
    const bytes = try nestedFile();
    defer allocator.free(bytes);
    const path = try writeTemp("nested_names.parquet", bytes);
    defer allocator.free(path);

    const names = [_][]const u8{ "s.x", "s.y", "l.list.element", "m.key_value.key", "m.key_value.value", "x", "u" };
    try expectPrints(&.{ "schema", path }, 0, &.{ "├── s.x: INT64", "├── l.list.element: INT32", "├── m.key_value.value: INT32", "└── u: INT64" });
    try expectPrints(&.{ "stats", path }, 0, &.{ "] s.x (INT64)", "] s.y (BYTE_ARRAY)", "] l.list.element (INT32)", "] m.key_value.key (INT32)", "] x (INT64): min=500", "] u (INT64)" });
    try expectPrints(&.{ "rowgroups", path }, 0, &.{ "] s.x (INT64", "] l.list.element (INT32", "] m.key_value.value (INT32", "] u (INT64" });
    try expectPrints(&.{ "page-index", path }, 0, &.{ "(s.x)", "(l.list.element)", "(m.key_value.key)", "(u)" });
    for (names) |name| {
        var buf: [64]u8 = undefined;
        const size_line = try std.fmt.bufPrint(&buf, "\n    {s}: ", .{name});
        try expectPrints(&.{ "size", path }, 0, &.{size_line});
        const summary_line = try std.fmt.bufPrint(&buf, "{s}: INT", .{name});
        if (!std.mem.eql(u8, name, "s.y")) try expectPrints(&.{ "column", path }, 0, &.{summary_line});
    }
}

test "pqi column selects a leaf by its dotted path or by a name that only one has" {
    const allocator = testing.allocator;
    const bytes = try nestedFile();
    defer allocator.free(bytes);
    const path = try writeTemp("nested_select.parquet", bytes);
    defer allocator.free(path);

    // The top-level `x`, not `s.x`.
    try expectPrints(&.{ "column", path, "x" }, 0, &.{ "Column: x\n", "Min:          500" });
    try expectPrints(&.{ "column", path, "s.x" }, 0, &.{ "Column: s.x\n", "Min:          1\n" });
    try expectPrints(&.{ "column", path, "element" }, 0, &.{"Column: l.list.element\n"});
    try expectFails(&.{ "column", path, "s" }, "Column 's' not found");

    var schema = [_]parquet.format.SchemaElement{
        .{ .name = "root", .num_children = 2 },
        .{ .name = "a", .num_children = 1, .repetition_type = .required },
        .{ .name = "id", .type_ = .int32, .repetition_type = .required },
        .{ .name = "b", .num_children = 1, .repetition_type = .required },
        .{ .name = "id", .type_ = .int32, .repetition_type = .required },
    };
    const footer = try footerOnlyFile(&.{ .version = 1, .schema = &schema });
    defer allocator.free(footer);
    const twice = try writeTemp("ambiguous_name.parquet", footer);
    defer allocator.free(twice);
    try expectFails(&.{ "column", twice, "id" }, "ambiguous. Columns with it:\n  [0] a.id\n  [1] b.id\n");

    // A top-level column and a struct field with the same dotted path.
    var dotted_schema = [_]parquet.format.SchemaElement{
        .{ .name = "root", .num_children = 2 },
        .{ .name = "a.id", .type_ = .int64, .repetition_type = .required },
        .{ .name = "a", .num_children = 1, .repetition_type = .required },
        .{ .name = "id", .type_ = .int32, .repetition_type = .required },
    };
    const dotted_footer = try footerOnlyFile(&.{ .version = 1, .schema = &dotted_schema });
    defer allocator.free(dotted_footer);
    const dotted = try writeTemp("dotted_name.parquet", dotted_footer);
    defer allocator.free(dotted);
    try expectFails(&.{ "column", dotted, "a.id" }, "  [0] a.id\n  [1] a.id\n");
    try expectPrints(&.{ "column", dotted, "[0]" }, 0, &.{"INT64"});
    try expectPrints(&.{ "column", dotted, "[1]" }, 0, &.{"INT32"});
    try expectPrints(&.{ "column", dotted, "[ 1]" }, 0, &.{"INT32"});
    try expectFails(&.{ "column", dotted, "[2]" }, "Column '[2]' not found");
}

test "pq cat and head print unsigned and nested values" {
    const allocator = testing.allocator;
    const bytes = try nestedFile();
    defer allocator.free(bytes);
    const path = try writeTemp("nested_values.parquet", bytes);
    defer allocator.free(path);

    try expectPrints(&.{ "cat", path, "--json" }, 0, &.{
        "{\"s\":{\"x\":1,\"y\":\"p\"},\"l\":[4294967294],\"m\":{\"4294967294\":4294967294},\"x\":500,\"u\":18446744073709551614}\n",
    });
    for ([_][]const u8{ "cat", "head" }) |command| {
        try expectPrints(&.{ command, path }, 0, &.{
            "| {\"x\":1,\"y\":\"p\"} | [4294967294] | {\"4294967294\":4294967294} | 500 | 18446744073709551614 |",
        });
    }
}

/// `file` with the footer `metadata`.
fn withFooter(file: []const u8, metadata: *const parquet.format.FileMetaData) ![]u8 {
    const old_len = std.mem.readInt(u32, file[file.len - 8 ..][0..4], .little);
    const footer_only = try footerOnlyFile(metadata);
    defer testing.allocator.free(footer_only);
    return std.mem.concat(testing.allocator, u8, &.{ file[0 .. file.len - 8 - old_len], footer_only[4..] });
}

test "pq takes the rows from the row groups, and validate checks the footer's total" {
    const allocator = testing.allocator;
    const bytes = try wideFile();
    defer allocator.free(bytes);
    var reader = try parquet.openBufferDynamic(allocator, bytes, .{});
    defer reader.deinit();

    // The row groups hold 6 rows.
    for ([_]i64{ 4, 0, -1, 40 }) |total| {
        var metadata = reader.metadata;
        metadata.num_rows = total;
        const damaged = try withFooter(bytes, &metadata);
        defer allocator.free(damaged);
        const path = try writeTemp("row_total.parquet", damaged);
        defer allocator.free(path);

        try expectPrints(&.{ "cat", path }, 0, &.{"| 50 | 51 |"});
        try expectPrints(&.{ "head", path, "-n", "2" }, 0, &.{"(2 of 6 rows shown)"});
        try expectPrints(&.{ "count", path }, 0, &.{"6\n"});
        try expectPrints(&.{ "stats", path }, 0, &.{"Rows: 6\n"});
        try expectPrints(&.{ "validate", path }, 1, &.{ "Row count: FAILED", "\nInvalid\n" });
    }
}

test "pq does not read a file with column chunks and no columns as empty" {
    const allocator = testing.allocator;
    var schema = [_]parquet.format.SchemaElement{.{ .name = "root", .num_children = 0 }};
    var path_in_schema = [_][]const u8{"a"};
    var chunk = [_]parquet.format.ColumnChunk{.{ .file_path = null, .file_offset = 0, .meta_data = .{
        .type_ = .int32,
        .encodings = &.{},
        .path_in_schema = &path_in_schema,
        .codec = .uncompressed,
        .num_values = 3,
        .total_uncompressed_size = 0,
        .total_compressed_size = 0,
        .data_page_offset = 4,
    } }};
    var row_groups = [_]parquet.format.RowGroup{.{ .columns = &chunk, .total_byte_size = 0, .num_rows = 3 }};
    const bytes = try footerOnlyFile(&.{ .version = 1, .schema = &schema, .num_rows = 3, .row_groups = &row_groups });
    defer allocator.free(bytes);
    const path = try writeTemp("chunks_without_columns.parquet", bytes);
    defer allocator.free(path);

    for ([_][]const []const u8{ &.{ "cat", path }, &.{ "cat", path, "--json" }, &.{ "head", path } }) |command| {
        try expectFails(command, "InvalidSchema");
    }
    try expectPrints(&.{ "validate", path }, 1, &.{ "Schema: FAILED (InvalidSchema)", "\nInvalid\n" });
}

test "pqi column prints nothing when one of the names is not a column" {
    const allocator = testing.allocator;
    const result = try runPq(allocator, &.{ "column", test_file_basic, "int32_col", "nope" });
    defer allocator.free(result.stdout);
    defer allocator.free(result.stderr);
    try testing.expect(result.term == .exited);
    try testing.expectEqual(@as(u8, 1), result.term.exited);
    try testing.expectEqualStrings("", result.stdout);
    try testing.expectEqualStrings("Error: Column 'nope' not found\n", result.stderr);
}

test "the names of the leaves take no memory per leaf" {
    // A group of 1,000 leaves whose name has 100,000 bytes: a copy of the path per leaf would
    // take 100 MB.
    const long: [100_000]u8 = @splat('g');
    var schema: [1002]parquet.format.SchemaElement = @splat(.{ .name = "x", .type_ = .int32 });
    schema[0] = .{ .name = "root", .num_children = 1 };
    schema[1] = .{ .name = &long, .num_children = 1000 };

    const buffer = try testing.allocator.alloc(u8, 4 * 1024 * 1024);
    defer testing.allocator.free(buffer);
    var fixed: std.heap.FixedBufferAllocator = .init(buffer);
    var leaves = try helpers.Leaves.init(fixed.allocator(), &schema, &.{});
    defer leaves.deinit();

    try testing.expect(leaves.path(999).eql(long ++ ".x"));
    try testing.expect(!leaves.path(999).eql("x"));
    var out: std.Io.Writer.Allocating = .init(testing.allocator);
    defer out.deinit();
    // The 1,000 paths may take 16 MiB together, so each is cut to its end.
    try out.writer.print("{f}", .{leaves.path(999)});
    try testing.expectEqualStrings("…" ++ long[0 .. 16 * 1024 * 1024 / 1000 - 2] ++ ".x", out.written());
}

test "pqi does not repeat a long group name without bound" {
    const allocator = testing.allocator;
    // The paths of 200 leaves, and of the chunks of 200 row groups, take 60 MB.
    const letters: [150_000][2]u8 = @splat("é".*);
    const name: []const u8 = @ptrCast(&letters);
    var schema: [202]parquet.format.SchemaElement = @splat(.{ .name = "x", .type_ = .int32, .repetition_type = .required });
    schema[0] = .{ .name = "root", .num_children = 1 };
    schema[1] = .{ .name = name, .num_children = 200, .repetition_type = .required };
    var path_in_schema = [_][]const u8{"x"};
    var chunk = [_]parquet.format.ColumnChunk{.{ .file_path = null, .file_offset = 0, .meta_data = .{
        .type_ = .int32,
        .encodings = &.{},
        .path_in_schema = &path_in_schema,
        .codec = .uncompressed,
        .num_values = 0,
        .total_uncompressed_size = 0,
        .total_compressed_size = 0,
        .data_page_offset = 4,
    } }};
    var row_groups: [200]parquet.format.RowGroup = @splat(.{ .columns = &chunk, .total_byte_size = 0, .num_rows = 0 });
    const bytes = try footerOnlyFile(&.{ .version = 1, .schema = &schema, .row_groups = &row_groups });
    defer allocator.free(bytes);
    const path = try writeTemp("long_group_name.parquet", bytes);
    defer allocator.free(path);
    for ([_][]const u8{ "schema", "column", "size", "stats", "rowgroups", "page-index" }) |command| {
        errdefer std.debug.print("{s}\n", .{command});
        const out = try expectExit(&.{ command, path }, 0);
        defer allocator.free(out);
        try testing.expect(out.len < 17 * 1024 * 1024);
        // The end of the path, cut between two characters.
        try testing.expect(std.mem.find(u8, out, "…éé") != null);
        try testing.expect(std.mem.find(u8, out, "éé.x") != null);
        try testing.expect(std.mem.find(u8, out, "\\x") == null);
    }
    // One column's own view has its whole path.
    const detail = try expectExit(&.{ "column", path, "[199]" }, 0);
    defer allocator.free(detail);
    try testing.expect(std.mem.startsWith(u8, detail, "Column: é"));
    try testing.expect(detail.len > name.len);
}

test "pqi page-index fails for a damaged index" {
    const allocator = testing.allocator;
    const bytes = try nestedFile();
    defer allocator.free(bytes);
    var reader = try parquet.openBufferDynamic(allocator, bytes, .{});
    defer reader.deinit();
    const chunk = reader.metadata.row_groups[0].columns[0];
    for ([_][2]i64{
        .{ chunk.offset_index_offset.?, chunk.offset_index_length.? },
        .{ chunk.column_index_offset.?, chunk.column_index_length.? },
    }) |index| {
        const damaged = try allocator.dupe(u8, bytes);
        defer allocator.free(damaged);
        @memset(damaged[@intCast(index[0])..][0..@intCast(index[1])], 0xff);
        const path = try writeTemp("damaged_index.parquet", damaged);
        defer allocator.free(path);
        try expectFails(&.{ "page-index", path }, "index for rg=0 col=0");
    }
}

test "pqi validate does not call a file valid when it did not read a row group" {
    // A 3 KB file whose first page decompresses to about 2 GiB.
    const path = "../test-files-wild/parquet-testing/data/large_string_map.brotli.parquet";
    try expectPrints(&.{ "validate", path }, 1, &.{
        "Row group 0: NOT CHECKED (a page, a column or the row values exceed what pqi reads at once)\n",
        "\nIncomplete: some row groups were not checked\n",
    });
    try expectFails(&.{ "head", path }, "exceed what pqi reads at once");
    try expectFails(&.{ "cat", path, "--json" }, "exceed what pqi reads at once");
}

fn runPq(allocator: std.mem.Allocator, args: []const []const u8) !std.process.RunResult {
    var argv: std.ArrayList([]const u8) = .empty;
    defer argv.deinit(allocator);

    try argv.append(allocator, "./zig-out/bin/pqi");
    for (args) |arg| {
        try argv.append(allocator, arg);
    }

    return std.process.run(allocator, io, .{ .argv = argv.items });
}

// ============================================================================
// Help tests
// ============================================================================

test "pq --help shows usage" {
    const allocator = testing.allocator;

    const result = try runPq(allocator, &.{"--help"});
    defer allocator.free(result.stdout);
    defer allocator.free(result.stderr);

    try testing.expect(result.term == .exited);
    try testing.expectEqual(@as(u8, 0), result.term.exited);
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "pqi - Parquet file inspection tool"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "schema <file>"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "head <file>"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "cat <file>"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "stats <file>"));
}

test "pq -h shows usage" {
    const allocator = testing.allocator;

    const result = try runPq(allocator, &.{"-h"});
    defer allocator.free(result.stdout);
    defer allocator.free(result.stderr);

    try testing.expect(result.term == .exited);
    try testing.expectEqual(@as(u8, 0), result.term.exited);
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "Usage:"));
}

// ============================================================================
// Schema command tests
// ============================================================================

test "pq schema shows column tree" {
    const allocator = testing.allocator;

    const result = try runPq(allocator, &.{ "schema", test_file_basic });
    defer allocator.free(result.stdout);
    defer allocator.free(result.stderr);

    try testing.expect(result.term == .exited);
    try testing.expectEqual(@as(u8, 0), result.term.exited);

    // Check for expected schema elements
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "8 columns"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "bool_col: BOOLEAN"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "int32_col: INT32"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "int64_col: INT64"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "float_col: FLOAT"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "double_col: DOUBLE"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "string_col: BYTE_ARRAY"));

    // Check tree formatting
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "├──") or std.mem.containsAtLeast(u8, result.stdout, 1, "└──"));
}

test "pq schema shows fixed length info" {
    const allocator = testing.allocator;

    const result = try runPq(allocator, &.{ "schema", test_file_basic });
    defer allocator.free(result.stdout);
    defer allocator.free(result.stderr);

    try testing.expect(result.term == .exited);
    try testing.expectEqual(@as(u8, 0), result.term.exited);

    // Should show fixed_len_byte_array with length
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "FIXED_LEN_BYTE_ARRAY"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "[len=16]"));
}

test "pq schema errors on missing file" {
    const allocator = testing.allocator;

    const result = try runPq(allocator, &.{ "schema", "nonexistent.parquet" });
    defer allocator.free(result.stdout);
    defer allocator.free(result.stderr);

    try testing.expect(result.term == .exited);
    try testing.expect(result.term.exited != 0);
    try testing.expect(std.mem.containsAtLeast(u8, result.stderr, 1, "Error"));
}

// ============================================================================
// Stats command tests
// ============================================================================

test "pq stats shows file metadata" {
    const allocator = testing.allocator;

    const result = try runPq(allocator, &.{ "stats", test_file_basic });
    defer allocator.free(result.stdout);
    defer allocator.free(result.stderr);

    try testing.expect(result.term == .exited);
    try testing.expectEqual(@as(u8, 0), result.term.exited);

    // Check for expected stats
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "File:"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "Size:"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "Rows: 5"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "Row Groups: 1"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "Columns: 8"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "Compression:"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "Created by:"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "Format version:"));
}

test "pq stats shows multiple row groups" {
    const allocator = testing.allocator;

    const result = try runPq(allocator, &.{ "stats", test_file_multi_rg });
    defer allocator.free(result.stdout);
    defer allocator.free(result.stderr);

    try testing.expect(result.term == .exited);
    try testing.expectEqual(@as(u8, 0), result.term.exited);

    // Check for row group details
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "Row Groups: 10"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "Row Groups:"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "[ 0]"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "rows"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "bytes"));
}

// ============================================================================
// Head command tests
// ============================================================================

test "pq head shows default 5 rows" {
    const allocator = testing.allocator;

    const result = try runPq(allocator, &.{ "head", test_file_basic });
    defer allocator.free(result.stdout);
    defer allocator.free(result.stderr);

    try testing.expect(result.term == .exited);
    try testing.expectEqual(@as(u8, 0), result.term.exited);

    // Check for table structure
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "|"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "bool_col"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "int32_col"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "---")); // separator

    // Should show actual data
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "true") or std.mem.containsAtLeast(u8, result.stdout, 1, "false"));
}

test "pq head -n limits rows" {
    const allocator = testing.allocator;

    const result = try runPq(allocator, &.{ "head", test_file_basic, "-n", "2" });
    defer allocator.free(result.stdout);
    defer allocator.free(result.stderr);

    try testing.expect(result.term == .exited);
    try testing.expectEqual(@as(u8, 0), result.term.exited);

    // Count data rows (lines after header separator)
    var line_count: usize = 0;
    var found_separator = false;
    var lines = std.mem.splitScalar(u8, result.stdout, '\n');
    while (lines.next()) |line| {
        if (std.mem.containsAtLeast(u8, line, 1, "---")) {
            found_separator = true;
            continue;
        }
        if (found_separator and line.len > 0 and line[0] == '|') {
            line_count += 1;
        }
    }

    try testing.expectEqual(@as(usize, 2), line_count);
}

test "pq head handles large -n gracefully" {
    const allocator = testing.allocator;

    // Request more rows than exist
    const result = try runPq(allocator, &.{ "head", test_file_basic, "-n", "1000" });
    defer allocator.free(result.stdout);
    defer allocator.free(result.stderr);

    try testing.expect(result.term == .exited);
    try testing.expectEqual(@as(u8, 0), result.term.exited);

    // Should show all 5 rows without error
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "bool_col"));
}

// ============================================================================
// Cat command tests
// ============================================================================

test "pq cat outputs table format by default" {
    const allocator = testing.allocator;

    const result = try runPq(allocator, &.{ "cat", test_file_basic });
    defer allocator.free(result.stdout);
    defer allocator.free(result.stderr);

    try testing.expect(result.term == .exited);
    try testing.expectEqual(@as(u8, 0), result.term.exited);

    // Check for table structure
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "|"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "---"));
}

test "pq cat --json outputs NDJSON" {
    const allocator = testing.allocator;

    const result = try runPq(allocator, &.{ "cat", test_file_basic, "--json" });
    defer allocator.free(result.stdout);
    defer allocator.free(result.stderr);

    try testing.expect(result.term == .exited);
    try testing.expectEqual(@as(u8, 0), result.term.exited);

    // Check for JSON structure
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "{"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "}"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "\"bool_col\":"));
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "\"int32_col\":"));

    // Should NOT have table elements
    try testing.expect(!std.mem.containsAtLeast(u8, result.stdout, 1, "---"));

    // Each line should be valid JSON (ends with })
    var lines = std.mem.splitScalar(u8, result.stdout, '\n');
    var json_count: usize = 0;
    while (lines.next()) |line| {
        if (line.len > 0 and line[0] == '{') {
            try testing.expect(line[line.len - 1] == '}');
            json_count += 1;
        }
    }
    try testing.expectEqual(@as(usize, 5), json_count); // 5 rows
}

test "pq cat --json has correct boolean values" {
    const allocator = testing.allocator;

    const result = try runPq(allocator, &.{ "cat", test_file_basic, "--json" });
    defer allocator.free(result.stdout);
    defer allocator.free(result.stderr);

    try testing.expect(result.term == .exited);

    // JSON booleans should be lowercase without quotes
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, "\"bool_col\":true") or
        std.mem.containsAtLeast(u8, result.stdout, 1, "\"bool_col\":false"));

    // Should have null values for nullable fields
    try testing.expect(std.mem.containsAtLeast(u8, result.stdout, 1, ":null"));
}

// ============================================================================
// Error handling tests
// ============================================================================

test "pq with no args shows usage" {
    const allocator = testing.allocator;

    const result = try runPq(allocator, &.{});
    defer allocator.free(result.stdout);
    defer allocator.free(result.stderr);

    try testing.expect(result.term == .exited);
    try testing.expect(result.term.exited != 0);
}

test "pq with unknown command shows error" {
    const allocator = testing.allocator;

    const result = try runPq(allocator, &.{"unknown"});
    defer allocator.free(result.stdout);
    defer allocator.free(result.stderr);

    try testing.expect(result.term == .exited);
    try testing.expect(result.term.exited != 0);
    try testing.expect(std.mem.containsAtLeast(u8, result.stderr, 1, "Unknown command"));
}

test "pq schema without file shows error" {
    const allocator = testing.allocator;

    const result = try runPq(allocator, &.{"schema"});
    defer allocator.free(result.stdout);
    defer allocator.free(result.stderr);

    try testing.expect(result.term == .exited);
    try testing.expect(result.term.exited != 0);
    try testing.expect(std.mem.containsAtLeast(u8, result.stderr, 1, "Error"));
}

test "pqi cat does not pad every row to a long column name" {
    const allocator = testing.allocator;
    const letters: [100_000]u8 = @splat('n');
    var writer = try parquet.createBufferDynamic(allocator);
    defer writer.deinit();
    try writer.addColumn(&letters, parquet.TypeInfo.int32, .{});
    try writer.addColumn("b", parquet.TypeInfo.int32, .{});
    try writer.begin();
    for (0..500) |i| {
        try writer.setInt32(0, @intCast(i));
        try writer.setInt32(1, 7);
        try writer.addRow();
    }
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer allocator.free(bytes);
    const path = try writeTemp("long_column_name.parquet", bytes);
    defer allocator.free(path);
    const out = try expectExit(&.{ "cat", path }, 0);
    defer allocator.free(out);
    try testing.expect(out.len < 400_000);
    try testing.expect(std.mem.find(u8, out, letters ++ " | b |") != null);
    try testing.expect(std.mem.find(u8, out, "| 499 ") != null);
}

test "pqi column finds only the leaves that the schema tree reaches" {
    const allocator = testing.allocator;
    // The root has one child, so `b` belongs to no group.
    var schema = [_]parquet.format.SchemaElement{
        .{ .name = "root", .num_children = 1 },
        .{ .name = "a", .type_ = .int32, .repetition_type = .required },
        .{ .name = "b", .type_ = .int32, .repetition_type = .required },
    };
    const bytes = try footerOnlyFile(&.{ .version = 1, .schema = &schema });
    defer allocator.free(bytes);
    const path = try writeTemp("unreachable_leaf.parquet", bytes);
    defer allocator.free(path);
    allocator.free(try expectExit(&.{ "column", path }, 0));
    allocator.free(try expectExit(&.{ "column", path, "a" }, 0));
    allocator.free(try expectExit(&.{ "column", path, "b" }, 1));
}
