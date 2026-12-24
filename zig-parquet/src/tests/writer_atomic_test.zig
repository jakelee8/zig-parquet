//! An operation of a writer takes effect whole or not at all, so that it can be repeated after
//! an error, and no accepted value is lost. Only a write that the target refused is final.

const std = @import("std");
const parquet = @import("../lib.zig");
const format = parquet.format;
const thrift = @import("../core/thrift/mod.zig");
const MapEntry = @import("../core/map_encoder.zig").MapEntry;
const Properties = parquet.internals.writer.ColumnProperties;

const Allocator = std.mem.Allocator;
const ColumnDef = parquet.ColumnDef;
const Optional = parquet.Optional;
const SchemaNode = parquet.SchemaNode;
const Value = parquet.Value;
const testing = std.testing;
const FailingAllocator = testing.FailingAllocator;

/// A target that keeps the output. Write number `refused` takes half of its data and then
/// fails.
const Sink = struct {
    data: std.ArrayList(u8) = .empty,
    writes: usize = 0,
    refused: ?usize = null,

    fn target(self: *Sink) parquet.WriteTarget {
        return .{ .ptr = self, .vtable = &.{ .write = write, .close = close } };
    }

    fn deinit(self: *Sink) void {
        self.data.deinit(testing.allocator);
    }

    fn write(ptr: *anyopaque, data: []const u8) parquet.WriteError!void {
        const self: *Sink = @ptrCast(@alignCast(ptr));
        defer self.writes += 1;
        const refuse = self.refused == self.writes;
        self.data.appendSlice(testing.allocator, if (refuse) data[0 .. data.len / 2] else data) catch return error.OutOfMemory;
        if (refuse) return error.WriteError;
    }

    fn close(_: *anyopaque) parquet.WriteError!void {}
};

/// Makes the calls of a test, and repeats the one that an injected allocation failure ended.
const Calls = struct {
    failing: *FailingAllocator,

    fn Payload(comptime function: anytype) type {
        return @typeInfo(@typeInfo(@TypeOf(function)).@"fn".return_type.?).error_union.payload;
    }

    fn call(self: Calls, comptime function: anytype, args: anytype) !Payload(function) {
        return @call(.auto, function, args) catch |err| {
            if (!self.failing.has_induced_failure) return err;
            try testing.expectEqual(error.OutOfMemory, @as(anyerror, err));
            self.failing.fail_index = std.math.maxInt(usize);
            self.failing.resize_fail_index = std.math.maxInt(usize);
            return @call(.auto, function, args);
        };
    }
};

fn failingAt(fail_index: usize) FailingAllocator {
    return .init(testing.allocator, .{ .fail_index = fail_index, .resize_fail_index = fail_index });
}

fn freeRows(rows: []parquet.Row) void {
    for (rows) |row| row.deinit();
    testing.allocator.free(rows);
}

/// The rows of every row group, and the footer and page indexes with the offsets taken out.
/// Two files that differ only in where their parts lie give equal strings.
fn contents(arena: Allocator, bytes: []const u8) ![]const u8 {
    var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{});
    defer reader.deinit();
    var out: std.Io.Writer.Allocating = .init(arena);
    var pages = parquet.PageIndexReader.init(testing.allocator, reader.getSource());

    const row_groups = try arena.dupe(format.RowGroup, reader.metadata.row_groups);
    for (row_groups, 0..) |*row_group, i| {
        const rows = try reader.readAllRows(i);
        defer freeRows(rows);
        for (rows) |row| for (row.values) |value| try printValue(&out.writer, value);

        row_group.file_offset = 0;
        const columns = try arena.dupe(format.ColumnChunk, row_group.columns);
        for (columns) |*chunk| {
            var column_index = try pages.readColumnIndex(chunk);
            if (column_index) |*index| {
                defer index.deinit(testing.allocator);
                var tw = thrift.CompactWriter.init(arena);
                try index.serialize(&tw);
                try out.writer.writeAll(tw.getWritten());
            }
            try out.writer.print("[{}{}]", .{ chunk.offset_index_offset != null, chunk.column_index_offset != null });
            chunk.file_offset = 0;
            chunk.offset_index_offset = null;
            chunk.offset_index_length = null;
            chunk.column_index_offset = null;
            chunk.column_index_length = null;
            chunk.meta_data.?.data_page_offset = 0;
            if (chunk.meta_data.?.dictionary_page_offset != null) chunk.meta_data.?.dictionary_page_offset = 0;
        }
        row_group.columns = columns;
    }
    var metadata = reader.metadata;
    metadata.row_groups = row_groups;
    var tw = thrift.CompactWriter.init(arena);
    try metadata.serialize(&tw);
    try out.writer.writeAll(tw.getWritten());
    return out.written();
}

fn printValue(writer: *std.Io.Writer, value: Value) !void {
    switch (value) {
        .list_val => |items| {
            try writer.writeAll("[");
            for (items) |item| try printValue(writer, item);
            try writer.writeAll("]");
        },
        .map_val => |entries| {
            try writer.writeAll("{");
            for (entries) |entry| {
                try printValue(writer, entry.key);
                try printValue(writer, entry.value);
            }
            try writer.writeAll("}");
        },
        .struct_val => |fields| {
            try writer.writeAll("(");
            for (fields) |field| try printValue(writer, field.value);
            try writer.writeAll(")");
        },
        .bytes_val, .fixed_bytes_val => |b| try writer.print("\"{x}\",", .{b}),
        inline else => |v| try writer.print("{any},", .{v}),
    }
}

const codec: format.CompressionCodec = if (@import("build_options").supports_zstd) .zstd else .uncompressed;

const element_node: SchemaNode = .{ .int32 = .{} };
const string_node: SchemaNode = .{ .byte_array = .{ .logical = .string } };
const entry_node: SchemaNode = .{ .struct_ = .{ .fields = &.{
    .{ .name = "x", .node = &element_node },
    .{ .name = "y", .node = &string_node },
} } };
const entries_node: SchemaNode = .{ .list = &entry_node };

const typed_columns = [_]ColumnDef{
    .{ .name = "flat", .type_ = .int32, .codec = codec },
    .{ .name = "fixed", .type_ = .fixed_len_byte_array, .type_length = 4 },
    ColumnDef.listInt32("list", true),
    ColumnDef.struct_("struct", &.{.{ .name = "a", .type_ = .int64 }}, true),
    ColumnDef.mapStringInt32("map", true),
    ColumnDef.fromNode("nested", &entries_node),
    .{ .name = "geometry", .type_ = .byte_array, .logical_type = .{ .geometry = .{} } },
    ColumnDef.string("text", false),
};

/// WKB Point(1, 2)
const point = [_]u8{ 1, 1, 0, 0, 0 } ++ @as([8]u8, @bitCast(@as(f64, 1))) ++ @as([8]u8, @bitCast(@as(f64, 2)));

/// Writes three rows to every column of `typed_columns`, one call per column.
fn writeTyped(calls: Calls, sink: *Sink) !void {
    const allocator = calls.failing.allocator();
    var writer = try calls.call(parquet.Writer.initWithTarget, .{ allocator, sink.target(), &typed_columns });
    defer writer.deinit();
    writer.max_page_size = 8;
    writer.write_page_index = true;
    writer.key_value_metadata = &.{.{ .key = "k", .value = "v" }};

    const W = parquet.Writer;
    try calls.call(W.writeColumn, .{ &writer, i32, 0, &[_]i32{ 1, 2, 3 } });
    try calls.call(W.writeColumnFixedByteArray, .{ &writer, 1, &[_][]const u8{ "aaaa", "bbbb", "cccc" } });
    try calls.call(W.writeListColumn, .{ &writer, i32, 2, &[_]Optional([]const Optional(i32)){
        .{ .value = &.{ .{ .value = 1 }, .null_value } }, .null_value, .{ .value = &.{} },
    } });
    try calls.call(W.writeStructField, .{ &writer, i64, 3, 0, &[_]?i64{ 1, null, 3 }, &[_]bool{ false, false, true } });
    try calls.call(W.writeMapColumn, .{ &writer, []const u8, i32, 4, &[_]Optional([]const MapEntry([]const u8, i32)){
        .{ .value = &.{ .{ .key = "a", .value = .{ .value = 1 } }, .{ .key = "b", .value = .null_value } } }, .null_value, .{ .value = &.{} },
    } });
    const entry: Value = .{ .struct_val = &.{ .{ .name = "x", .value = .{ .int32_val = 1 } }, .{ .name = "y", .value = .{ .bytes_val = "y" } } } };
    try calls.call(W.writeNestedColumn, .{ &writer, 5, &[_]Value{ .{ .list_val = &.{ entry, entry } }, .{ .list_val = &.{} }, .{ .list_val = &.{entry} } } });
    try calls.call(W.writeColumn, .{ &writer, []const u8, 6, &[_][]const u8{ &point, &point, &point } });
    try calls.call(W.writeColumn, .{ &writer, []const u8, 7, &[_][]const u8{ "one", "two", "one" } });
    try calls.call(W.close, .{&writer});
}

/// Writes four rows in row groups of three through the value builders.
fn writeDynamic(calls: Calls, sink: *Sink) !void {
    const allocator = calls.failing.allocator();
    const D = parquet.DynamicWriter;
    var writer = D.init(allocator, sink.target());
    defer writer.deinit();
    writer.write_page_index = true;
    writer.setMaxPageSize(8);
    writer.setRowGroupSize(3);

    const int = try calls.call(D.allocSchemaNode, .{ &writer, element_node });
    const string = try calls.call(D.allocSchemaNode, .{ &writer, string_node });
    const tags = try calls.call(D.allocSchemaNode, .{ &writer, SchemaNode{ .list = string } });
    const counts = try calls.call(D.allocSchemaNode, .{ &writer, SchemaNode{ .map = .{ .key = string, .value = int } } });
    const fields = try calls.call(D.allocSchemaFields, .{ &writer, 1 });
    fields[0] = .{ .name = "a", .node = int };
    const record = try calls.call(D.allocSchemaNode, .{ &writer, SchemaNode{ .struct_ = .{ .fields = fields } } });

    try calls.call(D.addColumn, .{ &writer, "id", parquet.TypeInfo.int32, Properties{} });
    try calls.call(D.addColumn, .{ &writer, "s", parquet.TypeInfo.string, Properties{} });
    try calls.call(D.addColumnNested, .{ &writer, "tags", tags, Properties{} });
    try calls.call(D.addColumnNested, .{ &writer, "counts", counts, Properties{} });
    try calls.call(D.addColumnNested, .{ &writer, "record", record, Properties{} });
    try calls.call(D.setPathProperties, .{ &writer, "tags.list.element", Properties{ .compression = codec, .use_dictionary = false } });
    try calls.call(D.setPathProperties, .{ &writer, "s", Properties{ .use_dictionary = false } });
    try calls.call(D.setKvMetadata, .{ &writer, "k", "first" });
    try calls.call(D.setKvMetadata, .{ &writer, "k", "second" });
    try calls.call(D.begin, .{&writer});
    try calls.call(D.setColumnCompression, .{ &writer, 0, codec });

    for (0..4) |row| {
        try calls.call(D.setInt32, .{ &writer, 0, @as(i32, @intCast(row)) });
        try calls.call(D.setBytes, .{ &writer, 1, "text" });

        try calls.call(D.beginList, .{ &writer, 2 });
        try calls.call(D.appendNestedBytes, .{ &writer, 2, "a" });
        try calls.call(D.appendNestedBytes, .{ &writer, 2, "b" });
        try calls.call(D.endList, .{ &writer, 2 });

        try calls.call(D.beginMap, .{ &writer, 3 });
        for (0..2) |_| {
            try calls.call(D.beginMapEntry, .{ &writer, 3 });
            try calls.call(D.appendNestedBytes, .{ &writer, 3, "key" });
            try calls.call(D.appendNestedValue, .{ &writer, 3, Value{ .int32_val = 7 } });
            try calls.call(D.endMapEntry, .{ &writer, 3 });
        }
        try calls.call(D.endMap, .{ &writer, 3 });

        try calls.call(D.beginStruct, .{ &writer, 4 });
        try calls.call(D.setStructField, .{ &writer, 4, 0, Value{ .int32_val = 9 } });
        try calls.call(D.endStruct, .{ &writer, 4 });
        try calls.call(D.addRow, .{&writer});
    }
    try calls.call(D.close, .{&writer});
}

test "each operation of both writers can be repeated after an allocation failure" {
    for ([_]*const fn (Calls, *Sink) anyerror!void{ writeTyped, writeDynamic }) |write| {
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        var reference: Sink = .{};
        defer reference.deinit();
        var none = failingAt(std.math.maxInt(usize));
        try write(.{ .failing = &none }, &reference);
        const expected = try contents(arena.allocator(), reference.data.items);

        var fail_index: usize = 0;
        while (true) : (fail_index += 1) {
            errdefer std.debug.print("fail_index {}\n", .{fail_index});
            var failing = failingAt(fail_index);
            var sink: Sink = .{};
            defer sink.deinit();
            try write(.{ .failing = &failing }, &sink);
            if (!failing.has_induced_failure) break;
            var file_arena: std.heap.ArenaAllocator = .init(testing.allocator);
            defer file_arena.deinit();
            try testing.expectEqualStrings(expected, try contents(file_arena.allocator(), sink.data.items));
        }
        try testing.expect(fail_index > 50);
    }
}

test "every write call after a refused write returns the error, and nothing more reaches the target" {
    var none = failingAt(std.math.maxInt(usize));
    const calls: Calls = .{ .failing = &none };
    var refused: usize = 0;
    while (true) : (refused += 1) {
        var sink: Sink = .{ .refused = refused };
        defer sink.deinit();
        writeTyped(calls, &sink) catch |err| {
            try testing.expectEqual(error.WriteError, err);
            try testing.expectEqual(refused + 1, sink.writes);
            continue;
        };
        try testing.expectEqual(refused, sink.writes);
        break;
    }

    // The typed writer's later calls.
    var sink: Sink = .{ .refused = 1 };
    defer sink.deinit();
    var writer = try parquet.Writer.initWithTarget(testing.allocator, sink.target(), &.{
        .{ .name = "a", .type_ = .int32 },
        .{ .name = "b", .type_ = .int32 },
    });
    defer writer.deinit();
    try testing.expectError(error.WriteError, writer.writeColumn(i32, 0, &.{1}));
    try testing.expectError(error.WriteError, writer.writeColumn(i32, 0, &.{1}));
    try testing.expectError(error.WriteError, writer.writeColumn(i32, 1, &.{1}));
    try testing.expectError(error.WriteError, writer.close());
    try testing.expectEqual(2, sink.writes);
}

/// Adds the rows 0 to 9 in row groups of three, repeats an `addRow` that failed once, and
/// closes. Returns the first error that came back twice.
fn writeRows(allocator: Allocator, sink: *Sink, failing: ?*FailingAllocator) !void {
    var writer = parquet.DynamicWriter.init(allocator, sink.target());
    defer writer.deinit();
    writer.setRowGroupSize(3);
    try writer.addColumn("id", .int32, .{});
    writer.begin() catch |err| {
        if (failing == null) {
            try testing.expectError(err, writer.begin());
            return err;
        }
        try testing.expectEqual(error.OutOfMemory, err);
        failing.?.fail_index = std.math.maxInt(usize);
        failing.?.resize_fail_index = std.math.maxInt(usize);
        try writer.begin();
    };
    for (0..10) |row| {
        try writer.setInt32(0, @intCast(row));
        writer.addRow() catch |err| {
            if (failing) |f| {
                try testing.expectEqual(error.OutOfMemory, err);
                f.fail_index = std.math.maxInt(usize);
                f.resize_fail_index = std.math.maxInt(usize);
                try writer.addRow();
            } else {
                // The target refused a write: the row stays current, and so does the error.
                try testing.expectError(err, writer.addRow());
                try testing.expectError(err, writer.flush());
                try testing.expectError(err, writer.close());
                return err;
            }
        };
    }
    writer.close() catch |err| {
        if (failing) |f| {
            try testing.expectEqual(error.OutOfMemory, err);
            f.fail_index = std.math.maxInt(usize);
            f.resize_fail_index = std.math.maxInt(usize);
            try writer.close();
        } else {
            try testing.expectError(err, writer.close());
            return err;
        }
    };
}

fn expectTenRows(bytes: []const u8) !void {
    var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{});
    defer reader.deinit();
    var next: i32 = 0;
    for (0..reader.getNumRowGroups()) |i| {
        const rows = try reader.readAllRows(i);
        defer freeRows(rows);
        try testing.expectEqual(@as(usize, if (i < 3) 3 else 1), rows.len);
        for (rows) |row| {
            try testing.expectEqual(next, row.getColumn(0).?.asInt32().?);
            next += 1;
        }
    }
    try testing.expectEqual(10, next);
}

test "with a row limit, every row is in the file once after allocation failures" {
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        errdefer std.debug.print("fail_index {}\n", .{fail_index});
        var failing = failingAt(std.math.maxInt(usize));
        var sink: Sink = .{};
        defer sink.deinit();
        // `init` and `addColumn` are not under test here.
        failing.fail_index = fail_index + 1;
        failing.resize_fail_index = fail_index;
        writeRows(failing.allocator(), &sink, &failing) catch |err| {
            // Only a failure in `addColumn` gets here.
            try testing.expectEqual(error.OutOfMemory, err);
            continue;
        };
        try expectTenRows(sink.data.items);
        if (!failing.has_induced_failure) break;
    }
}

test "with a row limit, a refused write comes back from each later call" {
    var refused: usize = 0;
    while (true) : (refused += 1) {
        errdefer std.debug.print("refused {}\n", .{refused});
        var sink: Sink = .{ .refused = refused };
        defer sink.deinit();
        writeRows(testing.allocator, &sink, null) catch |err| {
            try testing.expectEqual(error.WriteError, err);
            try testing.expectEqual(refused + 1, sink.writes);
            continue;
        };
        try expectTenRows(sink.data.items);
        break;
    }
}

test "a column whose write failed can be written again" {
    const columns = [_]ColumnDef{.{ .name = "f", .type_ = .fixed_len_byte_array, .type_length = 4 }};
    var writer = try parquet.writeToBuffer(testing.allocator, &columns);
    defer writer.deinit();
    writer.max_page_size = 4; // one value per page
    writer.write_page_index = true;
    // The third page fails, after two pages have reached the file.
    try testing.expectError(error.InvalidFixedLength, writer.writeColumnFixedByteArray(0, &.{ "aaaa", "bbbb", "cc" }));
    // A write that failed did not fix `write_page_index`.
    writer.write_page_index = false;
    try writer.writeColumnFixedByteArray(0, &.{ "xxxx", "yyyy", "zzzz" });
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer testing.allocator.free(bytes);

    var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{});
    defer reader.deinit();
    const rows = try reader.readAllRows(0);
    defer freeRows(rows);
    for (rows, [_][]const u8{ "xxxx", "yyyy", "zzzz" }) |row, want| {
        try testing.expectEqualStrings(want, row.getColumn(0).?.asBytes().?);
    }
    // The row group starts at its first page, after the pages of the failed write.
    const row_group = reader.metadata.row_groups[0];
    try testing.expectEqual(row_group.columns[0].file_offset, row_group.file_offset.?);
    try testing.expect(row_group.file_offset.? > 4);
}

test "a column with a refused row count can be written again" {
    var writer = try parquet.writeToBuffer(testing.allocator, &.{
        .{ .name = "a", .type_ = .int32 },
        .{ .name = "b", .type_ = .int32 },
    });
    defer writer.deinit();
    try writer.writeColumn(i32, 0, &.{ 1, 2, 3 });
    try testing.expectError(error.RowCountMismatch, writer.writeColumn(i32, 1, &.{ 4, 5 }));
    try writer.writeColumn(i32, 1, &.{ 4, 5, 6 });
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer testing.allocator.free(bytes);

    var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{});
    defer reader.deinit();
    const rows = try reader.readAllRows(0);
    defer freeRows(rows);
    try testing.expectEqual(3, rows.len);
    try testing.expectEqual(6, rows[2].getColumn(1).?.asInt32().?);
}

test "a nested column that was written cannot be written again" {
    var writer = try parquet.writeToBuffer(testing.allocator, &.{ColumnDef.fromNode("l", &entries_node)});
    defer writer.deinit();
    try writer.writeNestedColumn(0, &.{.{ .list_val = &.{} }});
    try testing.expectError(error.ColumnAlreadyWritten, writer.writeNestedColumn(0, &.{.{ .list_val = &.{} }}));
}

test "a struct that is built has one value for each field of its own schema node" {
    var writer = try parquet.createBufferDynamic(testing.allocator);
    defer writer.deinit();
    const int = try writer.allocSchemaNode(.{ .int32 = .{} });
    const nullable = try writer.allocSchemaNode(.{ .optional = int });
    const key_fields = try writer.allocSchemaFields(2);
    key_fields[0] = .{ .name = "k", .node = int };
    key_fields[1] = .{ .name = "l", .node = int };
    const value_fields = try writer.allocSchemaFields(2);
    value_fields[0] = .{ .name = "a", .node = nullable };
    value_fields[1] = .{ .name = "b", .node = nullable };
    const key = try writer.allocSchemaNode(.{ .struct_ = .{ .fields = key_fields } });
    const value = try writer.allocSchemaNode(.{ .struct_ = .{ .fields = value_fields } });
    const twice = try writer.allocSchemaFields(2);
    twice[0] = .{ .name = "a", .node = nullable };
    twice[1] = .{ .name = "a", .node = nullable };
    try testing.expectError(error.InvalidArgument, writer.addColumnNested("twice", try writer.allocSchemaNode(.{ .struct_ = .{ .fields = twice } }), .{}));
    try writer.addColumnNested("m", try writer.allocSchemaNode(.{ .map = .{ .key = key, .value = value } }), .{});
    try writer.begin();

    // The map itself is no struct, and neither is a map entry.
    try testing.expectError(error.InvalidState, writer.beginStruct(0));
    try writer.beginMap(0);
    try testing.expectError(error.InvalidState, writer.setStructField(0, 0, .{ .int32_val = 1 }));
    for (0..2) |entry| {
        try writer.beginMapEntry(0);
        try writer.beginStruct(0);
        // Out of order.
        try writer.setStructField(0, 1, .{ .int32_val = 2 });
        try writer.setStructField(0, 0, .{ .int32_val = 1 });
        try testing.expectError(error.InvalidArgument, writer.setStructField(0, 2, .{ .int32_val = 1 }));
        try writer.endStruct(0);
        // One field set twice, and the other one not.
        try writer.beginStruct(0);
        try writer.setStructField(0, entry, .{ .int32_val = 3 });
        try writer.setStructField(0, entry, .{ .int32_val = 4 });
        try writer.endStruct(0);
        try writer.endMapEntry(0);
    }
    try writer.endMap(0);
    try writer.addRow();
    try writer.close();

    const bytes = try writer.toOwnedSlice();
    defer testing.allocator.free(bytes);
    var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{});
    defer reader.deinit();
    const rows = try reader.readAllRows(0);
    defer freeRows(rows);
    for (rows[0].values[0].map_val, [_][2]?i32{ .{ 4, null }, .{ null, 4 } }) |entry, want| {
        for (entry.key.struct_val, [_]i32{ 1, 2 }) |field, number| try testing.expectEqual(number, field.value.asInt32());
        for (entry.value.struct_val, want) |field, number| try testing.expectEqual(number, field.value.asInt32());
    }
}

test "the builders open a container only where the schema has one" {
    var writer = try parquet.createBufferDynamic(testing.allocator);
    defer writer.deinit();
    const int = try writer.allocSchemaNode(.{ .int32 = .{} });
    const list = try writer.allocSchemaNode(.{ .list = int });
    const map = try writer.allocSchemaNode(.{ .map = .{ .key = int, .value = list } });
    try writer.addColumnNested("m", map, .{});
    try writer.addColumnNested("l", list, .{});
    try writer.begin();

    const refused = error.InvalidState;
    try testing.expectError(refused, writer.beginMap(1));
    try testing.expectError(refused, writer.beginStruct(1));
    try writer.beginList(1);
    // The elements are numbers.
    try testing.expectError(refused, writer.beginList(1));
    try writer.endList(1);

    try writer.beginMap(0);
    // A map takes entries only.
    try testing.expectError(refused, writer.beginMap(0));
    try writer.beginMapEntry(0);
    try writer.appendNestedValue(0, .{ .int32_val = 1 });
    try writer.beginList(0);
    try writer.appendNestedValue(0, .{ .int32_val = 2 });
    try writer.endList(0);
    // The entry has its key and its value: a third value has no place.
    try testing.expectError(refused, writer.beginList(0));
    try testing.expectError(refused, writer.beginMap(0));
    try testing.expectError(refused, writer.beginStruct(0));
    try writer.endMapEntry(0);
    try writer.endMap(0);
    try writer.addRow();
    try writer.close();
}

test "a target error comes back from each later call" {
    var sink: Sink = .{};
    defer sink.deinit();
    const Target = struct {
        fn write(ptr: *anyopaque, data: []const u8) parquet.WriteError!void {
            const inner: *Sink = @ptrCast(@alignCast(ptr));
            // The first write is the magic bytes.
            if (inner.writes > 0) return error.OutOfMemory;
            inner.writes += 1;
            inner.data.appendSlice(testing.allocator, data) catch return error.OutOfMemory;
        }
        fn close(_: *anyopaque) parquet.WriteError!void {}
    };
    const target: parquet.WriteTarget = .{ .ptr = &sink, .vtable = &.{ .write = Target.write, .close = Target.close } };

    var dynamic = parquet.DynamicWriter.init(testing.allocator, target);
    defer dynamic.deinit();
    try dynamic.addColumn("a", .int32, .{});
    try dynamic.begin();
    try dynamic.setInt32(0, 1);
    try dynamic.addRow();
    try testing.expectError(error.OutOfMemory, dynamic.flush());
    try testing.expectError(error.OutOfMemory, dynamic.flush());
    try testing.expectError(error.OutOfMemory, dynamic.close());

    sink.writes = 0;
    var typed = try parquet.Writer.initWithTarget(testing.allocator, target, &.{.{ .name = "a", .type_ = .int32 }});
    defer typed.deinit();
    try testing.expectError(error.OutOfMemory, typed.writeColumn(i32, 0, &.{1}));
    try testing.expectError(error.OutOfMemory, typed.writeColumn(i32, 0, &.{1}));
    try testing.expectError(error.OutOfMemory, typed.close());
}

test "the builders refuse what has no place, and keep what is open" {
    var writer = try parquet.createBufferDynamic(testing.allocator);
    defer writer.deinit();
    const int = try writer.allocSchemaNode(.{ .int32 = .{} });
    const nullable = try writer.allocSchemaNode(.{ .optional = int });
    const map = try writer.allocSchemaNode(.{ .map = .{ .key = int, .value = nullable } });
    const list = try writer.allocSchemaNode(.{ .list = int });
    try writer.addColumnNested("m", try writer.allocSchemaNode(.{ .optional = map }), .{});
    try writer.addColumnNested("l", list, .{});
    try writer.begin();

    try testing.expectError(error.InvalidState, writer.appendNestedValue(0, .{ .int32_val = 1 }));
    try writer.beginMap(0);
    // An entry with 1 to 4 values: the third and fourth have no place.
    for (1..5) |values| {
        try writer.beginMapEntry(0);
        for (0..values) |i| {
            const value: Value = .{ .int32_val = @intCast(values * 10 + i) };
            if (i < 2) try writer.appendNestedValue(0, value) else try testing.expectError(error.InvalidState, writer.appendNestedValue(0, value));
        }
        try writer.endMapEntry(0);
    }
    // A frame of another kind stays open.
    try testing.expectError(error.InvalidState, writer.endList(0));
    try writer.endMap(0);

    try writer.beginList(1);
    try writer.appendNestedValue(1, .{ .int32_val = 5 });
    // The open list would be lost.
    try testing.expectError(error.InvalidState, writer.addRow());
    try writer.endList(1);
    try writer.addRow();

    // A setter replaces a value that is being built.
    try writer.beginList(1);
    try writer.appendNestedValue(1, .{ .int32_val = 6 });
    try writer.setNull(0);
    try writer.setValue(1, .{ .list_val = &.{.{ .int32_val = 7 }} });
    try writer.addRow();
    try writer.setKvMetadata("k", "v");
    try writer.close();
    try testing.expectError(error.InvalidState, writer.setKvMetadata("k", "w"));
    try testing.expectError(error.InvalidState, writer.setInt32(0, 1));
    try testing.expectError(error.InvalidState, writer.flush());
    try testing.expectError(error.InvalidState, writer.close());

    const bytes = try writer.toOwnedSlice();
    defer testing.allocator.free(bytes);
    var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{});
    defer reader.deinit();
    const rows = try reader.readAllRows(0);
    defer freeRows(rows);
    var out: std.Io.Writer.Allocating = .init(testing.allocator);
    defer out.deinit();
    for (rows) |row| for (row.values) |value| try printValue(&out.writer, value);
    // The key 10 has no value.
    try testing.expectEqualStrings("{10,void,20,21,30,31,40,41,}[5,]void,[7,]", out.written());
}

/// The memory of one value of the columns "v", "s" and "l" below, which the caller reuses
/// after each call.
const Buffers = struct {
    text: [2]u8,
    fixed: [2]u8,
    names: [2][1]u8,
    items: [1]Value,
    entries: [1]Value.MapEntryValue,
    fields: [2]Value.FieldValue,
    records: [1]Value,

    /// A list of one struct: a map from a string to a list of one string, and a fixed value.
    fn fill(self: *Buffers, text: *const [2]u8) Value {
        self.text = text.*;
        self.fixed = text.*;
        self.names = .{ "m".*, "f".* };
        self.items = .{.{ .bytes_val = &self.text }};
        self.entries = .{.{ .key = .{ .bytes_val = &self.text }, .value = .{ .list_val = &self.items } }};
        self.fields = .{
            .{ .name = &self.names[0], .value = .{ .map_val = &self.entries } },
            .{ .name = &self.names[1], .value = .{ .fixed_bytes_val = &self.fixed } },
        };
        self.records = .{.{ .struct_val = &self.fields }};
        return .{ .list_val = &self.records };
    }

    fn clear(self: *Buffers) void {
        @memset(std.mem.asBytes(self), 0xaa);
    }
};

test "a row holds no memory of the caller, and a copy that fails leaves it as it was" {
    var failing = failingAt(std.math.maxInt(usize));
    var writer = try parquet.createBufferDynamic(failing.allocator());
    defer writer.deinit();

    const string = try writer.allocSchemaNode(.{ .byte_array = .{} });
    const strings = try writer.allocSchemaNode(.{ .list = string });
    const map = try writer.allocSchemaNode(.{ .map = .{ .key = string, .value = strings } });
    const fields = try writer.allocSchemaFields(2);
    fields[0] = .{ .name = "m", .node = map };
    fields[1] = .{ .name = "f", .node = try writer.allocSchemaNode(.{ .fixed_len_byte_array = .{ .len = 2 } }) };
    const records = try writer.allocSchemaNode(.{ .list = try writer.allocSchemaNode(.{ .struct_ = .{ .fields = fields } }) });
    const outer = try writer.allocSchemaFields(1);
    outer[0] = .{ .name = "r", .node = records };
    try writer.addColumn("flat", .string, .{});
    const record = try writer.allocSchemaNode(.{ .struct_ = .{ .fields = outer } });
    const nested = try writer.allocSchemaNode(.{ .list = records });
    try writer.addColumnNested("v", try writer.allocSchemaNode(.{ .optional = records }), .{});
    try writer.addColumnNested("s", try writer.allocSchemaNode(.{ .optional = record }), .{});
    try writer.addColumnNested("l", try writer.allocSchemaNode(.{ .optional = nested }), .{});
    try writer.begin();

    var buffers: Buffers = undefined;
    var flat: [2]u8 = undefined;
    for ([_]*const [2]u8{ "ab", "cd" }) |text| {
        flat = text.*;
        try writer.setValue(0, .{ .bytes_val = &flat });
        @memset(&flat, 0xaa);
        try writer.setValue(1, buffers.fill(text));
        buffers.clear();
        try writer.beginStruct(2);
        try writer.setStructField(2, 0, buffers.fill(text));
        buffers.clear();
        try writer.endStruct(2);
        try writer.beginList(3);
        try writer.appendNestedValue(3, buffers.fill(text));
        buffers.clear();
        try writer.endList(3);
        try writer.addRow();
    }

    // A value too large for what the arena holds, so that its copy has to allocate.
    const large: [1 << 16]u8 = @splat('z');
    try writer.setValue(0, .{ .bytes_val = "ef" });
    failing.fail_index = failing.alloc_index;
    failing.resize_fail_index = failing.resize_index;
    try testing.expectError(error.OutOfMemory, writer.setValue(0, .{ .bytes_val = &large }));
    failing.fail_index = std.math.maxInt(usize);
    failing.resize_fail_index = std.math.maxInt(usize);
    try writer.addRow();

    // More nesting than any schema.
    var deep: [66]Value = undefined;
    deep[0] = .{ .int32_val = 1 };
    for (deep[1..], deep[0 .. deep.len - 1]) |*node, *inner| node.* = .{ .list_val = inner[0..1] };
    try testing.expectError(error.InvalidData, writer.setValue(1, deep[65]));
    try writer.close();

    const bytes = try writer.toOwnedSlice();
    defer failing.allocator().free(bytes);
    var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{});
    defer reader.deinit();
    const rows = try reader.readAllRows(0);
    defer freeRows(rows);
    var out: std.Io.Writer.Allocating = .init(testing.allocator);
    defer out.deinit();
    for (rows) |row| {
        for (row.values) |value| try printValue(&out.writer, value);
        try out.writer.writeAll(";");
    }
    // "ab" is 6162 and "cd" 6364: the record is a map and a fixed value.
    const ab = "[({\"6162\",[\"6162\",]}\"6162\",)]";
    const cd = "[({\"6364\",[\"6364\",]}\"6364\",)]";
    try testing.expectEqualStrings(
        "\"6162\"," ++ ab ++ "(" ++ ab ++ ")[" ++ ab ++ "];" ++
            "\"6364\"," ++ cd ++ "(" ++ cd ++ ")[" ++ cd ++ "];" ++
            "\"6566\",void,void,void,;",
        out.written(),
    );
}

test "DynamicWriter reports a codec that it cannot write, and writes the rows with another" {
    var writer = try parquet.createBufferDynamic(testing.allocator);
    defer writer.deinit();
    writer.setCompression(.lzo);
    try writer.addColumn("flat", .int32, .{});
    try writer.addColumnNested("list", try writer.allocSchemaNode(.{
        .list = try writer.allocSchemaNode(.{ .int32 = .{} }),
    }), .{});
    try writer.begin();
    try writer.setInt32(0, 7);
    try writer.setValue(1, .{ .list_val = &.{.{ .int32_val = 8 }} });
    try writer.addRow();

    try testing.expectError(error.UnsupportedCompression, writer.flush());
    try writer.setColumnCompression(0, .uncompressed);
    try testing.expectError(error.UnsupportedCompression, writer.flush());
    try writer.setColumnCompression(1, .uncompressed);
    try writer.close();

    const bytes = try writer.toOwnedSlice();
    defer testing.allocator.free(bytes);
    var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{});
    defer reader.deinit();
    const rows = try reader.readAllRows(0);
    defer freeRows(rows);
    try testing.expectEqual(1, rows.len);
    try testing.expectEqual(7, rows[0].values[0].int32_val);
    try testing.expectEqual(8, rows[0].values[1].list_val[0].int32_val);
}
