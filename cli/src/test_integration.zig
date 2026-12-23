//! Integration tests for pqi CLI
//! These tests run the compiled pqi binary against real parquet files

const std = @import("std");
const testing = std.testing;
const io = std.testing.io;

const test_file_basic = "../test-files-arrow/basic/basic_types_plain_uncompressed.parquet";
const test_file_multi_rg = "../test-files-arrow/structure/multiple_row_groups.parquet";

const parquet = @import("parquet");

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
        &.{ "schema", path },     &.{ "head", path }, &.{ "cat", path },    &.{ "cat", path, "--json" }, &.{ "stats", path },
        &.{ "rowgroups", path }, &.{ "size", path }, &.{ "column", path }, &.{ "page-index", path },
    };
    for (commands) |command| {
        const out = try expectExit(command, 0);
        defer allocator.free(out);
        try testing.expect(std.unicode.utf8ValidateSlice(out));
        try testing.expect(std.mem.indexOf(u8, out, "\\u001b]52;c;eA==\\u0007me") != null or std.mem.eql(u8, command[0], "column"));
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

    const schemas = [_][]format.SchemaElement{ &no_schema, &many_children, &deep, &one_column };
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

test "pq stats names the leaf columns of a nested file" {
    const allocator = testing.allocator;
    const out = try expectExit(&.{ "stats", "../test-files-arrow/nested/struct_nested.parquet" }, 0);
    defer allocator.free(out);
    try testing.expect(std.mem.indexOf(u8, out, "Column Statistics:") != null);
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
