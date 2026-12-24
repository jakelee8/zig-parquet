//! Tests for struct column support
//!
//! Tests reading and writing struct columns from Parquet files.

const std = @import("std");
const io = std.testing.io;
const parquet = @import("../lib.zig");
const helpers = @import("write_helpers.zig");

const Value = parquet.Value;
const Writer = parquet.Writer;
const ColumnDef = parquet.ColumnDef;

fn int(comptime v: i32) Value {
    return .{ .int32_val = v };
}

fn text(comptime bytes: []const u8) Value {
    return .{ .bytes_val = bytes };
}

fn field(comptime name: []const u8, comptime value: Value) Value.FieldValue {
    return .{ .name = name, .value = value };
}

// =============================================================================
// Read Tests
// =============================================================================

fn expectStructFile(path: []const u8, expected: []const Value) !void {
    const file = std.Io.Dir.cwd().openFile(io, path, .{}) catch |err| {
        std.debug.print("Skipping test - file not found: {}\n", .{err});
        return;
    };
    defer file.close(io);

    var reader = try parquet.openFileDynamic(std.testing.allocator, file, io, .{});
    defer reader.deinit();
    try std.testing.expect(reader.getSchema().len > 0);
    try helpers.expectColumns(&reader, .{expected});
}

/// A row of struct_simple.parquet.
fn point(comptime x: i32, comptime y: i32, comptime name: Value) Value {
    const fields = comptime [_]Value.FieldValue{ field("x", int(x)), field("y", int(y)), field("name", name) };
    return .{ .struct_val = &fields };
}

test "read struct_simple.parquet" {
    // Data from generate.py: a null struct in row 2, a null field in row 4.
    try expectStructFile("../test-files-arrow/nested/struct_simple.parquet", &.{
        point(1, 2, text("A")),
        point(3, 4, text("B")),
        .null_val,
        point(5, 6, text("C")),
        point(7, 8, .null_val),
    });
}

/// A struct {a, b}, the `inner` of struct_nested.parquet.
fn inner(comptime a: i32, comptime b: i32) Value {
    const fields = comptime [_]Value.FieldValue{ field("a", int(a)), field("b", int(b)) };
    return .{ .struct_val = &fields };
}

fn nested(comptime inner_value: Value, comptime value: Value) Value {
    const fields = comptime [_]Value.FieldValue{ field("inner", inner_value), field("value", value) };
    return .{ .struct_val = &fields };
}

test "read struct_nested.parquet" {
    // Data from generate.py: a null inner struct in row 2, a null struct in row 3, a null
    // field in row 4.
    try expectStructFile("../test-files-arrow/nested/struct_nested.parquet", &.{
        nested(inner(1, 2), text("first")),
        nested(inner(3, 4), text("second")),
        nested(.null_val, text("null_inner")),
        .null_val,
        nested(inner(5, 6), .null_val),
    });
}

// =============================================================================
// Round-trip Tests
// =============================================================================

/// Writes the fields of the one struct column `column` with `writeStructField` and expects the
/// rows `expected`. `values` holds one column of optionals per field.
fn expectStructRoundTrip(
    column: ColumnDef,
    values: anytype,
    parent_nulls: []const bool,
    expected: []const Value,
) !void {
    var tmp = try helpers.TmpFile.create();
    defer tmp.deinit();
    {
        var writer = try parquet.writeToFile(std.testing.allocator, tmp.file, io, &.{column});
        defer writer.deinit();
        inline for (values, 0..) |field_values, i| {
            const T = @typeInfo(std.meta.Elem(@TypeOf(field_values))).optional.child;
            try writer.writeStructField(T, 0, i, field_values, parent_nulls);
        }
        try writer.close();
    }

    var reader = try tmp.openReader();
    defer reader.deinit();
    try helpers.expectColumns(&reader, .{expected});
}

test "write and read simple struct" {
    const column = ColumnDef.struct_("point", &.{
        .{ .name = "x", .type_ = .int32, .optional = true },
        .{ .name = "y", .type_ = .int32, .optional = true },
    }, true);
    const xy = struct {
        fn f(comptime x: i32, comptime y: i32) Value {
            const fields = comptime [_]Value.FieldValue{ field("x", int(x)), field("y", int(y)) };
            return .{ .struct_val = &fields };
        }
    }.f;
    try expectStructRoundTrip(column, .{
        &[_]?i32{ 1, 3, null, 5 },
        &[_]?i32{ 2, 4, null, 6 },
    }, &.{ false, false, true, false }, &.{ xy(1, 2), xy(3, 4), .null_val, xy(5, 6) });
}

test "write and read struct with null fields" {
    const column = ColumnDef.struct_("data", &.{
        .{ .name = "a", .type_ = .int32, .optional = true },
        .{ .name = "b", .type_ = .int32, .optional = true },
    }, true);
    const ab = struct {
        fn f(comptime a: Value, comptime b: Value) Value {
            const fields = comptime [_]Value.FieldValue{ field("a", a), field("b", b) };
            return .{ .struct_val = &fields };
        }
    }.f;
    // The struct is present in every row, also where both fields are null.
    try expectStructRoundTrip(column, .{
        &[_]?i32{ 1, 3, null, null },
        &[_]?i32{ 2, null, 4, null },
    }, &.{ false, false, false, false }, &.{
        ab(int(1), int(2)),
        ab(int(3), .null_val),
        ab(.null_val, int(4)),
        ab(.null_val, .null_val),
    });
}

test "write and read struct with string field" {
    const column = ColumnDef.struct_("person", &.{
        .{ .name = "id", .type_ = .int32, .optional = true },
        .{ .name = "name", .type_ = .byte_array, .optional = true },
    }, true);
    const person = struct {
        fn f(comptime id: i32, comptime name: Value) Value {
            const fields = comptime [_]Value.FieldValue{ field("id", int(id)), field("name", name) };
            return .{ .struct_val = &fields };
        }
    }.f;
    try expectStructRoundTrip(column, .{
        &[_]?i32{ 1, null, 2 },
        &[_]?[]const u8{ "Alice", null, null },
    }, &.{ false, true, false }, &.{ person(1, text("Alice")), .null_val, person(2, .null_val) });
}
