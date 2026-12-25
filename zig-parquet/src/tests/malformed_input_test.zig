//! Input that a hostile file or caller can choose: counts that the data does not back, values
//! at the edges of their range, and values that fail halfway through a write. Each case must
//! return an error or a correct result, with no panic, leak or double free, and without
//! allocating what the input claims.

const std = @import("std");
const build_options = @import("build_options");
const parquet = @import("../lib.zig");
const format = parquet.format;
const compress = @import("../core/compress/mod.zig");
const thrift = @import("../core/thrift/mod.zig");
const parquet_reader = @import("../core/parquet_reader.zig");
const leaf_decoder = @import("../core/leaf_decoder.zig");
const schema_tree = @import("../core/schema_tree.zig");
const arrow_batch = @import("../core/arrow_batch.zig");
const rle = @import("../core/encoding/rle.zig");
const dictionary = @import("../core/encoding/dictionary.zig");
const delta_encoder = @import("../core/encoding/delta_binary_packed_encoder.zig");
const delta_decoder = @import("../core/encoding/delta_binary_packed.zig");
const wkb = @import("../core/geo/wkb.zig");
const column_writer = @import("../core/column_writer.zig");
const helpers = @import("helpers.zig");
const freeRows = helpers.freeRows;

const testing = std.testing;
const Allocator = std.mem.Allocator;
const SchemaNode = parquet.SchemaNode;
const Value = parquet.Value;

/// An allocator that fails the test's read when it asks for more than `limit` bytes at once.
fn smallAllocator(state: *LimitedAllocator) Allocator {
    return .{ .ptr = state, .vtable = &.{
        .alloc = LimitedAllocator.alloc,
        .resize = LimitedAllocator.resize,
        .remap = LimitedAllocator.remap,
        .free = LimitedAllocator.free,
    } };
}

const LimitedAllocator = struct {
    limit: usize,
    exceeded: bool = false,
    largest: usize = 0,

    fn check(self: *LimitedAllocator, len: usize) bool {
        self.largest = @max(self.largest, len);
        if (len > self.limit) self.exceeded = true;
        return len <= self.limit;
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *LimitedAllocator = @ptrCast(@alignCast(ctx));
        return if (self.check(len)) testing.allocator.rawAlloc(len, alignment, ra) else null;
    }

    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) bool {
        const self: *LimitedAllocator = @ptrCast(@alignCast(ctx));
        return self.check(len) and testing.allocator.rawResize(memory, alignment, len, ra);
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) ?[*]u8 {
        const self: *LimitedAllocator = @ptrCast(@alignCast(ctx));
        return if (self.check(len)) testing.allocator.rawRemap(memory, alignment, len, ra) else null;
    }

    fn free(_: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ra: usize) void {
        testing.allocator.rawFree(memory, alignment, ra);
    }
};

/// A file without column data: the magic bytes around the serialized `metadata`.
fn footerOnlyFile(metadata: *const format.FileMetaData) ![]u8 {
    var writer = thrift.CompactWriter.init(testing.allocator);
    defer writer.deinit();
    try metadata.serialize(&writer);
    const footer = writer.getWritten();
    var len: [4]u8 = undefined;
    std.mem.writeInt(u32, &len, @intCast(footer.len), .little);
    return std.mem.concat(testing.allocator, u8, &.{ "PAR1", footer, &len, "PAR1" });
}

/// `rows` rows of an INT32 column "a" and a string column "b".
fn twoColumnFile(rows: usize) ![]u8 {
    var writer = try parquet.createBufferDynamic(testing.allocator);
    defer writer.deinit();
    try writer.addColumn("a", parquet.TypeInfo.int32, .{});
    try writer.addColumn("b", parquet.TypeInfo.string, .{});
    try writer.begin();
    for (0..rows) |i| {
        try writer.setInt32(0, @intCast(i));
        try writer.setBytes(1, "value");
        try writer.addRow();
    }
    try writer.close();
    return writer.toOwnedSlice();
}

// =============================================================================
// Footers
// =============================================================================

test "row reader rejects a root that claims more columns than the schema holds" {
    const row_reader = parquet.c_api.row_reader;
    // Two claimed children fit in the element count, but the first child spans both elements.
    const claims = [_]struct { children: i32, first_is_group: bool }{
        .{ .children = 5, .first_is_group = false },
        .{ .children = std.math.maxInt(i32), .first_is_group = false },
        .{ .children = 2, .first_is_group = true },
    };
    for (claims) |claim| {
        var schema = [_]format.SchemaElement{
            .{ .name = "root", .num_children = claim.children },
            if (claim.first_is_group) .{ .name = "g", .num_children = 1 } else .{ .name = "a", .type_ = .int32 },
            .{ .name = "b", .type_ = .int32 },
        };
        const bytes = try footerOnlyFile(&.{
            .version = 2,
            .schema = &schema,
            .num_rows = 0,
            .row_groups = &.{},
            .key_value_metadata = null,
            .created_by = null,
        });
        defer testing.allocator.free(bytes);
        // Refused before the claimed count sizes an allocation.
        var limited: LimitedAllocator = .{ .limit = 1024 * 1024 };
        try testing.expectError(error.InvalidSchema, format.topLevelIndices(smallAllocator(&limited), &schema));
        try testing.expect(!limited.exceeded);

        var handle: ?*anyopaque = null;
        try testing.expect(row_reader.zp_row_reader_open_memory(bytes.ptr, bytes.len, &handle) != parquet.c_api.err.ZP_OK);
        try testing.expect(handle == null);
    }
}

test "a footer row count that the columns do not hold is an error on every read path" {
    const bytes = try twoColumnFile(10);
    defer testing.allocator.free(bytes);

    // The values of a million rows would take 24 MB, above the allocator's limit. The decoder
    // reserves room for the claimed entries of a column before it decodes, at most 8 MB here.
    comptime std.debug.assert(@sizeOf(Value) == 24);
    for ([_]i64{ 4, 9, 11, 1_000_000, 1 << 40 }) |claimed| {
        var limited: LimitedAllocator = .{ .limit = 16 * 1024 * 1024 };
        const allocator = smallAllocator(&limited);
        var reader = try parquet.openBufferDynamic(allocator, bytes, .{});
        defer reader.deinit();
        const rg = &reader.metadata.row_groups[0];
        rg.num_rows = claimed;
        for (rg.columns) |*chunk| chunk.meta_data.?.num_values = claimed;

        const too_many: anyerror = if (claimed == 1 << 40) error.AllocationLimitExceeded else error.InvalidRowCount;
        try testing.expectError(too_many, reader.readAllRows(0));
        try testing.expectError(too_many, reader.readRowsProjected(0, &.{}));

        // One row per batch: a list of batches sized from the row count would be huge.
        var batches = try parquet.ArrowBatchReader.init(allocator, reader.getSource(), reader.metadata, .{
            .batch_rows = 1,
            .read_ahead = 1,
            .io = testing.io,
        });
        defer batches.deinit();
        try testing.expectError(error.InvalidRowCount, batches.next());

        try testing.expect(!limited.exceeded);

        const columns = arrow_batch.readColumns(allocator, reader.getSource(), reader.metadata, 0, .{});
        if (claimed == 1 << 40) {
            // The room that is reserved for the entries of a column is at most 256 MiB. The
            // allocator refuses it, so the test does not take that memory.
            try testing.expectError(error.OutOfMemory, columns);
            try testing.expect(limited.largest <= 256 << 20);
        } else {
            try testing.expectError(error.InvalidRowCount, columns);
            try testing.expect(!limited.exceeded);
        }
    }
}

test "the values of a row read are limited over all its columns" {
    // 300 columns that point to the same page of 1000 nulls.
    const columns = 300;
    const rows = 1000;
    var writer = try parquet.createBufferDynamic(testing.allocator);
    defer writer.deinit();
    try writer.addColumn("b", parquet.TypeInfo.bool_, .{});
    try writer.begin();
    for (0..rows) |_| try writer.addRow();
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer testing.allocator.free(bytes);

    for ([_]usize{ columns * rows, columns * rows - 1 }) |limit| {
        var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{ .limits = .{ .max_row_values = limit } });
        defer reader.deinit();
        var schema: [columns + 1]format.SchemaElement = undefined;
        @memset(&schema, reader.metadata.schema[1]);
        schema[0] = .{ .name = "root", .num_children = columns };
        var chunks: [columns]format.ColumnChunk = undefined;
        @memset(&chunks, reader.metadata.row_groups[0].columns[0]);
        reader.metadata.schema = &schema;
        reader.metadata.row_groups[0].columns = &chunks;
        if (limit == columns * rows) {
            freeRows(testing.allocator, try reader.readAllRows(0));
        } else {
            try testing.expectError(error.AllocationLimitExceeded, reader.readAllRows(0));
            // Fewer columns stay below the limit.
            freeRows(testing.allocator, try reader.readRowsProjected(0, &.{ 0, 1 }));
        }
    }
}

test "a row group whose columns do not hold its row count is not read as empty" {
    const bytes = try twoColumnFile(10);
    defer testing.allocator.free(bytes);
    var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{});
    defer reader.deinit();
    const rg = &reader.metadata.row_groups[0];
    const chunks = rg.columns;

    rg.num_rows = 0;
    try testing.expectError(error.InvalidRowCount, reader.readAllRows(0));
    try testing.expectError(error.InvalidRowCount, reader.readRowsProjected(0, &.{1}));
    try testing.expectError(error.InvalidRowCount, reader.readRowsProjected(0, &.{}));
    try testing.expectError(error.InvalidRowCount, reader.readRowsFiltered(0, &.{}));
    var rows = reader.rowIterator();
    defer rows.deinit();
    try testing.expectError(error.InvalidRowCount, rows.next());

    // A row group without the chunks of its columns.
    rg.columns = &.{};
    defer rg.columns = chunks;
    for ([_]i64{ 0, 10 }) |num_rows| {
        rg.num_rows = num_rows;
        try testing.expectError(error.InvalidArgument, reader.readAllRows(0));
        try testing.expectError(error.InvalidArgument, reader.readRowsFiltered(0, &.{}));
    }
}

test "columns of different lengths are not exported as one struct" {
    const bytes = try twoColumnFile(10);
    defer testing.allocator.free(bytes);
    const short = try twoColumnFile(3);
    defer testing.allocator.free(short);

    // The second column's chunk comes from the file with 3 rows, placed after the first file.
    const joined = try std.mem.concat(testing.allocator, u8, &.{ bytes, short });
    defer testing.allocator.free(joined);
    var long_reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{});
    defer long_reader.deinit();
    var short_reader = try parquet.openBufferDynamic(testing.allocator, short, .{});
    defer short_reader.deinit();
    var meta = short_reader.metadata.row_groups[0].columns[1].meta_data.?;
    const base: i64 = @intCast(bytes.len);
    meta.data_page_offset += base;
    if (meta.dictionary_page_offset) |*offset| offset.* += base;
    long_reader.metadata.row_groups[0].columns[1].meta_data = meta;

    var buffer = parquet.io.BufferReader.init(joined);
    try testing.expectError(error.InvalidRowCount, arrow_batch.readColumns(testing.allocator, buffer.reader(), long_reader.metadata, 0, .{}));
}

test "an empty projection returns the rows of the row group" {
    const bytes = try twoColumnFile(4);
    defer testing.allocator.free(bytes);
    var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{});
    defer reader.deinit();
    const rows = try reader.readRowsProjected(0, &.{});
    defer freeRows(testing.allocator, rows);
    try testing.expectEqual(4, rows.len);
}

test "an annotation that does not go with the physical type is not exported" {
    const Case = struct { elem: format.SchemaElement, expected: []const u8 };
    const millis: format.LogicalType = .{ .timestamp = .{ .is_adjusted_to_utc = true, .unit = .millis } };
    const cases = [_]Case{
        .{ .elem = .{ .name = "x", .type_ = .boolean, .logical_type = millis }, .expected = "b" },
        .{ .elem = .{ .name = "x", .type_ = .int64, .logical_type = millis }, .expected = "tsm:UTC" },
        .{ .elem = .{ .name = "x", .type_ = .int32, .logical_type = .string }, .expected = "i" },
        .{ .elem = .{ .name = "x", .type_ = .fixed_len_byte_array, .type_length = 3, .logical_type = .uuid }, .expected = "w:3" },
        .{ .elem = .{ .name = "x", .type_ = .fixed_len_byte_array, .type_length = 16, .logical_type = .uuid }, .expected = "w:16" },
        .{ .elem = .{ .name = "x", .type_ = .int32, .logical_type = .{ .int = .{ .bit_width = 64, .is_signed = true } } }, .expected = "i" },
        .{ .elem = .{ .name = "x", .type_ = .boolean, .converted_type = format.ConvertedType.INT_64 }, .expected = "b" },
        .{ .elem = .{ .name = "x", .type_ = .int32, .converted_type = format.ConvertedType.UTF8 }, .expected = "i" },
        .{ .elem = .{ .name = "x", .type_ = .byte_array, .converted_type = format.ConvertedType.UTF8 }, .expected = "u" },
        .{ .elem = .{ .name = "x", .type_ = .fixed_len_byte_array, .type_length = 4, .converted_type = format.ConvertedType.INTERVAL }, .expected = "w:4" },
    };
    for (cases) |case| {
        var schema = [_]format.SchemaElement{ .{ .name = "root", .num_children = 1 }, case.elem };
        var exported = try parquet.exportSchemaAsArrow(testing.allocator, .{
            .version = 2,
            .schema = &schema,
            .num_rows = 0,
            .row_groups = &.{},
            .key_value_metadata = null,
            .created_by = null,
        });
        defer exported.doRelease();
        try testing.expectEqualStrings(case.expected, std.mem.sliceTo(exported.children.?[0].format, 0));
    }
}

test "schema builders bound depth, child counts and work" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const list = format.ConvertedType.LIST;

    // LIST groups whose repeated field, a LIST group with two fields, is the element.
    const chain = try a.alloc(format.SchemaElement, 200_000);
    for (chain) |*elem| elem.* = .{ .name = "l", .num_children = 2, .converted_type = list, .repetition_type = .repeated };
    chain[0] = .{ .name = "root", .num_children = 1 };
    try testing.expectError(error.InvalidSchema, schema_tree.buildSchemaTree(a, chain));

    // Repeated groups that own no element, so that the element after them would be built twice.
    const doubled = try a.alloc(format.SchemaElement, 120);
    for (doubled, 0..) |*elem, i| elem.* = if (i % 3 == 1)
        .{ .name = "list", .num_children = 0, .repetition_type = .repeated }
    else if (i % 3 == 2)
        .{ .name = "s", .num_children = 2 }
    else
        .{ .name = "l", .num_children = 1, .converted_type = list };
    try testing.expectError(error.InvalidSchema, SchemaNode.buildFromElements(a, doubled, 0));

    const claims_many = [_]format.SchemaElement{
        .{ .name = "s", .num_children = std.math.maxInt(i32) },
        .{ .name = "a", .type_ = .int32 },
    };
    try testing.expectError(error.InvalidSchema, SchemaNode.buildFromElements(a, &claims_many, 0));

    // A repeated group with several fields is the list's element.
    const two_level = [_]format.SchemaElement{
        .{ .name = "l", .num_children = 1, .converted_type = list, .repetition_type = .required },
        .{ .name = "element", .num_children = 2, .repetition_type = .repeated },
        .{ .name = "a", .type_ = .int32, .repetition_type = .required },
        .{ .name = "b", .type_ = .int64, .repetition_type = .required },
    };
    const built = try SchemaNode.buildFromElements(a, &two_level, 0);
    try testing.expectEqual(4, built.next_idx);
    try testing.expectEqual(2, built.node.list.struct_.fields.len);
}

test "Thrift lists and maps of the zero-width stop type are rejected" {
    // A list of 4 elements of type 0 (stop), a map of 2 stop entries.
    var list = thrift.CompactReader.init(&.{ 0x40, 0, 0, 0, 0 });
    try testing.expectError(error.InvalidListType, list.skip(.list));
    var map = thrift.CompactReader.init(&.{ 0x02, 0x00, 0, 0, 0 });
    try testing.expectError(error.InvalidFieldType, map.skip(.map));
    // Some writers put type 0 in the header of an empty list.
    var empty = thrift.CompactReader.init(&.{0x00});
    try empty.skip(.list);
}

test "page index blobs must lie in the file and not be shared" {
    const data: [200]u8 = @splat(0);
    var buffer = parquet.io.BufferReader.init(&data);
    var limited: LimitedAllocator = .{ .limit = 1024 * 1024 };
    var reader = parquet.PageIndexReader.init(smallAllocator(&limited), buffer.reader());

    var chunk: format.ColumnChunk = .{ .file_path = null, .file_offset = 0, .meta_data = null };
    chunk.offset_index_offset = 4;
    chunk.offset_index_length = std.math.maxInt(i32);
    try testing.expectError(error.InvalidPageIndex, reader.readOffsetIndex(&chunk));
    try testing.expect(!limited.exceeded);

    chunk.offset_index_length = 100;
    var chunks: [50]format.ColumnChunk = undefined;
    @memset(&chunks, chunk);
    const rg: format.RowGroup = .{ .columns = &chunks, .total_byte_size = 0, .num_rows = 0 };
    try testing.expectError(error.InvalidPageIndex, reader.readOffsetIndexesForRowGroup(&rg));
}

// =============================================================================
// Pages and encodings
// =============================================================================

test "RLE runs decode at every bit width" {
    for (1..32) |width| {
        const value: u32 = (@as(u32, 1) << @intCast(width)) - 1;
        var data: [5]u8 = undefined;
        data[0] = 3 << 1; // a run of 3
        std.mem.writeInt(u32, data[1..5], value, .little);
        var out: [3]u32 = undefined;
        try rle.decodeInto(data[0 .. 1 + (width + 7) / 8], @intCast(width), @as([]u32, &out));
        try testing.expectEqualSlices(u32, &.{ value, value, value }, &out);
    }
}

test "a string dictionary's value count is checked before it is allocated" {
    var limited: LimitedAllocator = .{ .limit = 1024 };
    try testing.expectError(error.EndOfData, dictionary.StringDictionary.fromPlain(smallAllocator(&limited), "", std.math.maxInt(i32)));
    try testing.expect(!limited.exceeded);
}

test "delta encoding round-trips values at the ends of the range" {
    const min64 = std.math.minInt(i64);
    const max64 = std.math.maxInt(i64);
    const longs = [_]i64{ min64, max64, min64, 0, max64, -1, 1, min64, min64, max64, max64, 0 };
    const encoded64 = try delta_encoder.encodeInt64(testing.allocator, &longs);
    defer testing.allocator.free(encoded64);
    const decoded64 = try delta_decoder.decodeInt64(testing.allocator, encoded64, longs.len);
    defer testing.allocator.free(decoded64);
    try testing.expectEqualSlices(i64, &longs, decoded64);

    const min32 = std.math.minInt(i32);
    const max32 = std.math.maxInt(i32);
    const ints = [_]i32{ min32, max32, min32, 0, max32, -1, 1, min32, min32, max32 };
    const encoded32 = try delta_encoder.encodeInt32(testing.allocator, &ints);
    defer testing.allocator.free(encoded32);
    const decoded32 = try delta_decoder.decodeInt32(testing.allocator, encoded32, ints.len);
    defer testing.allocator.free(decoded32);
    try testing.expectEqualSlices(i32, &ints, decoded32);
}

test "decoded entries are limited, whatever the size of the page" {
    // 1000 repeats of one 100-byte string, in a dictionary page and in PLAIN pages, and nulls.
    var writer = try parquet.createBufferDynamic(testing.allocator);
    defer writer.deinit();
    try writer.addColumn("dictionary", parquet.TypeInfo.string, .{});
    try writer.addColumn("nulls", parquet.TypeInfo.int64, .{});
    try writer.addColumn("plain", parquet.TypeInfo.string, .{ .encoding = .plain });
    try writer.begin();
    const value: [100]u8 = @splat('x');
    for (0..1000) |_| {
        try writer.setBytes(0, &value);
        try writer.setBytes(2, &value);
        try writer.addRow();
    }
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer testing.allocator.free(bytes);

    // Strings: 100,000 bytes and 1000 offsets of 8 bytes. Nulls: 1000 entries of 8 bytes.
    for ([_]struct { column: usize, fits: usize }{
        .{ .column = 0, .fits = 108_000 },
        .{ .column = 1, .fits = 8_000 },
        .{ .column = 2, .fits = 108_000 },
    }) |case| {
        for ([_]bool{ true, false }) |fits| {
            const limit = if (fits) case.fits else case.fits - 1;
            var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{ .limits = .{ .max_decoded_size = limit } });
            defer reader.deinit();
            if (fits) {
                freeRows(testing.allocator, try reader.readRowsProjected(0, &.{case.column}));
            } else {
                try testing.expectError(error.AllocationLimitExceeded, reader.readRowsProjected(0, &.{case.column}));
            }
        }
    }
}

test "delta strings past the decoded size limit are not allocated" {
    // 1000 strings that each repeat the whole of the one before: 10 MB from some 10 KB.
    const value: [10_000]u8 = @splat('x');
    var values: [1000][]const u8 = undefined;
    @memset(&values, &value);
    const body = try parquet.internals.encoding.delta_byte_array_encoder.encode(testing.allocator, &values);
    defer testing.allocator.free(body);
    const page = try onePage(body, body.len, values.len, .delta_byte_array);
    defer testing.allocator.free(page);

    var path = [_][]const u8{"s"};
    var counting = testing.FailingAllocator.init(testing.allocator, .{});
    try testing.expectError(error.AllocationLimitExceeded, leaf_decoder.decodeLeaf(counting.allocator(), page, chunkMeta(.byte_array, values.len, page.len, &path), byte_column, .{ .limits = .{ .max_decoded_size = 100_000 } }));
    try testing.expect(counting.allocated_bytes < 1024 * 1024);
}

test "levels kept without a value count toward the decoded size limit" {
    // A million empty lists: a run of repetition levels 0 and a run of definition levels 0.
    const entries = 1_000_000;
    const run = [_]u8{ 4, 0, 0, 0, 0x80, 0x89, 0x7a, 0 };
    const page = try onePage(&(run ++ run), 2 * run.len, entries, .plain);
    defer testing.allocator.free(page);

    var path = [_][]const u8{"l"};
    const info: format.ColumnInfo = .{
        .element = .{ .name = "l", .type_ = .int64 },
        .max_def_level = 1,
        .max_rep_level = 1,
        .column_index = 0,
    };
    const meta = chunkMeta(.int64, entries, page.len, &path);
    var options: leaf_decoder.Options = .{ .keep_levels = true, .slot_level = 1 };
    var leaf = try leaf_decoder.decodeLeaf(testing.allocator, page, meta, info, options);
    defer leaf.deinit(testing.allocator);
    try testing.expectEqual(0, leaf.buffers.length);
    options.limits.max_decoded_size = 1000;
    try testing.expectError(error.AllocationLimitExceeded, leaf_decoder.decodeLeaf(testing.allocator, page, meta, info, options));
}

test "an uncompressed page above max_page_size is refused" {
    var writer = try parquet.createBufferDynamic(testing.allocator);
    defer writer.deinit();
    try writer.addColumn("plain", parquet.TypeInfo.int64, .{ .encoding = .plain, .compression = .uncompressed });
    try writer.addColumn("dictionary", parquet.TypeInfo.string, .{ .compression = .uncompressed });
    try writer.begin();
    for (0..1000) |i| {
        try writer.setInt64(0, @intCast(i));
        var text: [16]u8 = undefined;
        try writer.setBytes(1, try std.fmt.bufPrint(&text, "value {d}", .{i % 500}));
        try writer.addRow();
    }
    try writer.close();
    const bytes = try writer.toOwnedSlice();
    defer testing.allocator.free(bytes);

    var reader = try parquet.openBufferDynamic(testing.allocator, bytes, .{ .limits = .{ .max_page_size = 2000 } });
    defer reader.deinit();
    for (0..2) |column| {
        try testing.expectError(error.AllocationLimitExceeded, reader.readRowsProjected(0, &.{column}));
        try testing.expectError(error.AllocationLimitExceeded, arrow_batch.readColumns(testing.allocator, reader.getSource(), reader.metadata, 0, .{ .columns = &.{column}, .limits = reader.limits }));
    }

    // A header that declares less than the page holds does not get it past the limit.
    const page = try onePage(&@as([4000]u8, @splat(0)), 4, 1000, .plain);
    defer testing.allocator.free(page);
    var path = [_][]const u8{"s"};
    try testing.expectError(error.AllocationLimitExceeded, leaf_decoder.decodeLeaf(testing.allocator, page, chunkMeta(.byte_array, 1000, page.len, &path), byte_column, .{ .limits = .{ .max_page_size = 2000 } }));
}

test "a raised max_page_size also raises the limit of a DELTA_BYTE_ARRAY page's values" {
    // Two values of one suffix byte. The second declares a prefix of 257 MiB, which the first
    // does not have, so that no large value is allocated under either limit.
    const lengths = parquet.internals.encoding.delta_binary_packed_encoder;
    const prefixes = try lengths.encodeInt32(testing.allocator, &.{ 0, 257 << 20 });
    defer testing.allocator.free(prefixes);
    const suffixes = try lengths.encodeInt32(testing.allocator, &.{ 1, 1 });
    defer testing.allocator.free(suffixes);
    const body = try std.mem.concat(testing.allocator, u8, &.{ prefixes, suffixes, "ab" });
    defer testing.allocator.free(body);
    const page = try onePage(body, body.len, 2, .delta_byte_array);
    defer testing.allocator.free(page);

    var path = [_][]const u8{"s"};
    const meta = chunkMeta(.byte_array, 2, page.len, &path);
    try testing.expectError(error.AllocationLimitExceeded, leaf_decoder.decodeLeaf(testing.allocator, page, meta, byte_column, .{}));
    // Past the limit, the prefix is what is wrong with the page.
    try testing.expectError(error.InvalidPageData, leaf_decoder.decodeLeaf(testing.allocator, page, meta, byte_column, .{ .limits = .{ .max_page_size = 258 << 20 } }));
}

test "a V2 page header is read as it was written" {
    var min = "a".*;
    for ([_]bool{ true, false }) |is_compressed| {
        const written: format.PageHeader = .{
            .type_ = .data_page_v2,
            .uncompressed_page_size = 100,
            .compressed_page_size = 90,
            .crc = -5,
            .data_page_header_v2 = .{
                .num_values = 7,
                .num_nulls = 2,
                .num_rows = 3,
                .encoding = .rle_dictionary,
                .definition_levels_byte_length = 11,
                .repetition_levels_byte_length = 12,
                .is_compressed = is_compressed,
                .statistics = .{ .min_value = &min },
            },
        };
        var writer = thrift.CompactWriter.init(testing.allocator);
        defer writer.deinit();
        try written.serialize(&writer);
        var reader = thrift.CompactReader.init(writer.getWritten());
        var read = try format.PageHeader.parse(testing.allocator, &reader);
        defer read.deinit(testing.allocator);
        try testing.expectEqualDeep(written, read);
        try testing.expectEqual(writer.getWritten().len, reader.pos);
    }
}

test "bytes of a V2 page are not values when its header declares no value bytes" {
    var writer = thrift.CompactWriter.init(testing.allocator);
    defer writer.deinit();
    const header: format.PageHeader = .{
        .type_ = .data_page_v2,
        .uncompressed_page_size = 0,
        .compressed_page_size = 8,
        .data_page_header_v2 = .{ .num_values = 1, .num_rows = 1 },
    };
    try header.serialize(&writer);
    const page = try std.mem.concat(testing.allocator, u8, &.{ writer.getWritten(), "8 bytes." });
    defer testing.allocator.free(page);
    var path = [_][]const u8{"i"};
    var meta = chunkMeta(.int64, 1, page.len, &path);
    meta.codec = .gzip;
    const info: format.ColumnInfo = .{ .element = .{ .name = "i", .type_ = .int64 }, .max_def_level = 0, .max_rep_level = 0, .column_index = 0 };
    try testing.expectError(error.EndOfData, leaf_decoder.decodeLeaf(testing.allocator, page, meta, info, .{}));
}

/// A source that, like a WebAssembly host, cannot take the address of an empty buffer.
const NonEmptyReads = struct {
    inner: parquet.io.BufferReader,

    fn readAt(ctx: *anyopaque, offset: u64, buf: []u8) parquet_reader.SeekableReader.Error!usize {
        const self: *NonEmptyReads = @ptrCast(@alignCast(ctx));
        if (buf.len == 0) return error.InputOutput;
        return self.inner.reader().readAt(offset, buf);
    }

    fn size(ctx: *anyopaque) u64 {
        const self: *NonEmptyReads = @ptrCast(@alignCast(ctx));
        return self.inner.reader().size();
    }
};

test "a column chunk of no bytes is not read from the source" {
    var source: NonEmptyReads = .{ .inner = parquet.io.BufferReader.init("PAR1") };
    var path = [_][]const u8{"s"};
    var meta = chunkMeta(.byte_array, 0, 0, &path);
    meta.data_page_offset = 4;
    const chunk: format.ColumnChunk = .{ .file_path = null, .file_offset = 0, .meta_data = meta };
    const data = try parquet_reader.readColumnChunkData(testing.allocator, .{ .ptr = &source, .vtable = &.{ .readAt = NonEmptyReads.readAt, .size = NonEmptyReads.size } }, &chunk);
    defer testing.allocator.free(data);
    try testing.expectEqual(0, data.len);
}

test "a dictionary page shorter than its value count is the end of the data" {
    for ([_]format.PhysicalType{ .byte_array, .int32, .int64, .float, .double, .int96, .fixed_len_byte_array }) |physical| {
        var set = parquet_reader.DictionarySet.init(testing.allocator);
        defer set.deinit();
        try testing.expectError(error.EndOfData, set.initFromPage("\x01\x00\x00\x00", 4, physical, 4, .uncompressed, 4));
    }
}

test "a second dictionary page is refused" {
    const page = "\x01\x00\x00\x00" ++ "abcdefghijkl";
    for ([_]format.PhysicalType{ .byte_array, .int32, .int64, .float, .double, .int96, .fixed_len_byte_array }) |physical| {
        var set = parquet_reader.DictionarySet.init(testing.allocator);
        defer set.deinit();
        try set.initFromPage(page, 1, physical, 4, .uncompressed, page.len);
        try testing.expectError(error.InvalidPageData, set.initFromPage(page, 1, physical, 4, .uncompressed, page.len));
    }
}

test "a column chunk with a negative size is refused alike by the row and the Arrow reads" {
    var writer = try parquet.writeToBuffer(testing.allocator, &.{.{ .name = "a", .type_ = .int32 }});
    defer writer.deinit();
    try writer.writeColumn(i32, 0, &.{1});
    var file = try helpers.closeAndOpen(&writer);
    defer file.deinit();
    file.reader.metadata.row_groups[0].columns[0].meta_data.?.total_compressed_size = -1;
    try testing.expectError(error.IntegerOverflow, file.reader.readAllRows(0));
    try testing.expectError(error.IntegerOverflow, file.reader.readColumns(0, .{}));
}

/// Writes one compressed INT96 chunk and decodes it.
fn int96Chunk(allocator: std.mem.Allocator, codec: format.CompressionCodec) !void {
    var buf: [512]u8 = undefined;
    var output: std.Io.Writer = .fixed(&buf);
    const values = [_]parquet.Optional(i64){ .{ .value = 1 }, .null_value, .{ .value = 2 } };
    var chunk = try column_writer.writeColumnChunkInt96OptionalWithPathArray(allocator, &output, &.{"t"}, &values, true, 0, codec, false);
    defer chunk.deinit(allocator);
    const info: format.ColumnInfo = .{ .element = .{ .name = "t", .type_ = .int96 }, .max_def_level = 1, .max_rep_level = 0, .column_index = 0 };
    var leaf = try leaf_decoder.decodeLeaf(allocator, output.buffered(), chunk.metadata, info, .{});
    defer leaf.deinit(allocator);
    try testing.expectEqual(3, leaf.buffers.length);
}

fn loadDictionary(allocator: std.mem.Allocator, page: []const u8, codec: format.CompressionCodec) !void {
    var set = parquet_reader.DictionarySet.init(allocator);
    defer set.deinit();
    try set.initFromPage(page, 1, .byte_array, null, codec, 5);
}

fn decodeIntegers(allocator: std.mem.Allocator, page: []const u8, codec: format.CompressionCodec) !void {
    var path = [_][]const u8{"i"};
    var meta = chunkMeta(.int32, 2, page.len, &path);
    meta.codec = codec;
    const info: format.ColumnInfo = .{ .element = .{ .name = "i", .type_ = .int32 }, .max_def_level = 0, .max_rep_level = 0, .column_index = 0 };
    var leaf = try leaf_decoder.decodeLeaf(allocator, page, meta, info, .{});
    defer leaf.deinit(allocator);
    try testing.expectEqual(2, leaf.buffers.length);
}

test "a failed allocation in a codec is OutOfMemory for the writer and the reader" {
    for ([_]format.CompressionCodec{ .snappy, .lz4_raw }) |codec| {
        if (!compress.isSupported(codec)) continue;
        try testing.checkAllAllocationFailures(testing.allocator, int96Chunk, .{codec});

        // A dictionary page of one string, and a V2 page of two integers.
        const strings = try compress.compress(testing.allocator, "\x01\x00\x00\x00a", codec);
        defer testing.allocator.free(strings);
        try testing.checkAllAllocationFailures(testing.allocator, loadDictionary, .{ strings, codec });
        const integers = try compress.compress(testing.allocator, "\x01\x00\x00\x00\x02\x00\x00\x00", codec);
        defer testing.allocator.free(integers);
        var header = thrift.CompactWriter.init(testing.allocator);
        defer header.deinit();
        try (format.PageHeader{
            .type_ = .data_page_v2,
            .uncompressed_page_size = 8,
            .compressed_page_size = @intCast(integers.len),
            .data_page_header_v2 = .{
                .num_values = 2,
                .num_nulls = 0,
                .num_rows = 2,
                .encoding = .plain,
                .definition_levels_byte_length = 0,
                .repetition_levels_byte_length = 0,
                .is_compressed = true,
            },
        }).serialize(&header);
        const page = try std.mem.concat(testing.allocator, u8, &.{ header.getWritten(), integers });
        defer testing.allocator.free(page);
        try testing.checkAllAllocationFailures(testing.allocator, decodeIntegers, .{ page, codec });
    }
}

/// A column chunk of one data page of `values` entries, whose header declares `declared` bytes.
fn onePage(body: []const u8, declared: usize, values: i32, encoding: format.Encoding) ![]u8 {
    var writer = thrift.CompactWriter.init(testing.allocator);
    defer writer.deinit();
    const header: format.PageHeader = .{
        .type_ = .data_page,
        .uncompressed_page_size = @intCast(declared),
        .compressed_page_size = @intCast(body.len),
        .data_page_header = .{
            .num_values = values,
            .encoding = encoding,
            .definition_level_encoding = .rle,
            .repetition_level_encoding = .rle,
        },
    };
    try header.serialize(&writer);
    return std.mem.concat(testing.allocator, u8, &.{ writer.getWritten(), body });
}

/// The metadata of a chunk of uncompressed pages held in memory.
fn chunkMeta(physical: format.PhysicalType, values: i64, size: usize, path: [][]const u8) format.ColumnMetaData {
    return .{
        .type_ = physical,
        .encodings = &.{},
        .path_in_schema = path,
        .codec = .uncompressed,
        .num_values = values,
        .total_uncompressed_size = @intCast(size),
        .total_compressed_size = @intCast(size),
        .data_page_offset = 0,
    };
}

const byte_column: format.ColumnInfo = .{
    .element = .{ .name = "s", .type_ = .byte_array },
    .max_def_level = 0,
    .max_rep_level = 0,
    .column_index = 0,
};

test "delta-encoded strings count toward the decoded size limit" {
    const encoders = parquet.internals.encoding;
    const value: [100]u8 = @splat('x');
    var values: [1000][]const u8 = undefined;
    @memset(&values, &value);
    const bodies = [_][]u8{
        try encoders.delta_byte_array_encoder.encode(testing.allocator, &values),
        try encoders.delta_length_byte_array_encoder.encode(testing.allocator, &values),
    };
    defer for (bodies) |body| testing.allocator.free(body);

    for (bodies, [_]format.Encoding{ .delta_byte_array, .delta_length_byte_array }) |body, encoding| {
        const page = try onePage(body, body.len, values.len, encoding);
        defer testing.allocator.free(page);
        var path = [_][]const u8{"s"};
        const meta = chunkMeta(.byte_array, values.len, page.len, &path);
        // 100,000 bytes and 1000 offsets of 4 bytes.
        var leaf = try leaf_decoder.decodeLeaf(testing.allocator, page, meta, byte_column, .{ .limits = .{ .max_decoded_size = 104_000 } });
        leaf.deinit(testing.allocator);
        try testing.expectError(error.AllocationLimitExceeded, leaf_decoder.decodeLeaf(testing.allocator, page, meta, byte_column, .{ .limits = .{ .max_decoded_size = 103_999 } }));
    }
}

test "PageIterator frees a header's statistics once when a page is rejected" {
    var writer = thrift.CompactWriter.init(testing.allocator);
    defer writer.deinit();
    const header: format.PageHeader = .{
        .type_ = .data_page,
        .uncompressed_page_size = 4,
        .compressed_page_size = 4,
        .crc = 1,
        .data_page_header = .{
            .num_values = 1,
            .encoding = .plain,
            .definition_level_encoding = .rle,
            .repetition_level_encoding = .rle,
            .statistics = .{ .min_value = "min", .max_value = "max" },
        },
    };
    try header.serialize(&writer);
    const with_body = try std.mem.concat(testing.allocator, u8, &.{ writer.getWritten(), "body" });
    defer testing.allocator.free(with_body);

    var truncated = parquet_reader.PageIterator.init(testing.allocator, with_body[0 .. with_body.len - 1]);
    try testing.expectError(error.InvalidPageData, truncated.next());
    var bad_crc = parquet_reader.PageIterator.initWithOptions(testing.allocator, with_body, .{ .validate_page_checksum = true });
    try testing.expectError(error.PageChecksumMismatch, bad_crc.next());
}

// =============================================================================
// Codecs
// =============================================================================

test "every codec returns an error or at most the requested size on damaged input" {
    @setEvalBranchQuota(10_000);
    // Text with matches, literals of uneven frequency and words of brotli's dictionary, so that
    // the encoders use most of what their formats offer.
    var plain: [3000]u8 = undefined;
    var prng = std.Random.DefaultPrng.init(0x7ea);
    const words = [_][]const u8{ "the government ", "abcabcabc", "University ", "\u{e9}t\u{e9} ", "0123456789" };
    var len: usize = 0;
    while (len < plain.len) {
        const word = words[prng.random().uintLessThan(usize, words.len)];
        const n = @min(word.len, plain.len - len);
        @memcpy(plain[len..][0..n], word[0..n]);
        len += n;
        if (len < plain.len) plain[len] = prng.random().int(u8) >> 3;
        len = @min(len + 1, plain.len);
    }
    inline for (.{ "zstd", "snappy", "gzip", "lz4", "brotli" }) |name| {
        const codec = @field(format.CompressionCodec, if (std.mem.eql(u8, name, "lz4")) "lz4_raw" else name);
        const c_built = @field(build_options, "enable_" ++ name);
        const zig_built = @field(build_options, "enable_zig_" ++ name);
        const c_codec = if (c_built) @field(compress, name) else void;
        const zig_codec = if (zig_built) @field(compress, "zig_" ++ name) else void;
        if (c_built) try decompressDamaged(codec, true, c_codec, zig_codec, &plain);
        if (zig_built) try decompressDamaged(codec, false, zig_codec, c_codec, &plain);
    }
}

/// Damages the output of `Encoder` and decodes it with each codec that is not void. What the C
/// codec accepts, the Zig codec must decode to the same bytes.
fn decompressDamaged(codec: format.CompressionCodec, comptime encoder_is_c: bool, Encoder: type, Other: type, plain: []const u8) !void {
    const allocator = testing.allocator;
    const good = try Encoder.compress(allocator, plain);
    defer allocator.free(good);
    const buf = try allocator.alloc(u8, @max(good.len, 24));
    defer allocator.free(buf);

    var prng = std.Random.DefaultPrng.init(0x5eed);
    const random = prng.random();
    for (0..damaged_rounds) |round| {
        // A damaged or cut copy of valid data, or a few random bytes.
        const input = if (round % 4 != 0) blk: {
            const copy = buf[0..good.len];
            @memcpy(copy, good);
            for (0..random.intRangeAtMost(usize, 1, 4)) |_| copy[random.uintLessThan(usize, copy.len)] = random.int(u8);
            break :blk if (round % 4 == 1) copy[0..random.intRangeAtMost(usize, 1, copy.len)] else copy;
        } else blk: {
            const bytes = buf[0..random.intRangeAtMost(usize, 1, 24)];
            random.bytes(bytes);
            break :blk bytes;
        };
        const first = Encoder.decompress(allocator, input, plain.len) catch null;
        defer if (first) |out| allocator.free(out);
        if (first) |out| try testing.expect(out.len <= plain.len);
        if (Other == void) continue;
        const second = Other.decompress(allocator, input, plain.len) catch null;
        defer if (second) |out| allocator.free(out);
        if (second) |out| try testing.expect(out.len <= plain.len);
        const c_out = (if (encoder_is_c) first else second) orelse continue;
        const zig_out = (if (encoder_is_c) second else first) orelse {
            // The C decoder accepts a match offset of 0, which the LZ4 format forbids.
            if (codec == .lz4_raw) continue;
            std.debug.print("{t}: round {d}, {d} bytes\n", .{ codec, round, input.len });
            return error.TestZigCodecRefusedValidData;
        };
        try testing.expectEqualSlices(u8, c_out, zig_out);
    }
}

const damaged_rounds = 3000;

// =============================================================================
// Arrow input
// =============================================================================

fn leafArray(length: i64, buffers: []?*anyopaque) parquet.ArrowArray {
    return .{
        .length = length,
        .null_count = 0,
        .offset = 0,
        .n_buffers = @intCast(buffers.len),
        .n_children = 0,
        .buffers = buffers.ptr,
        .children = null,
        .dictionary = null,
        .release = null,
        .private_data = null,
    };
}

fn leafSchema(fmt: [*:0]const u8, name: [*:0]const u8) parquet.ArrowSchema {
    return .{
        .format = fmt,
        .name = name,
        .metadata = null,
        .flags = 0,
        .n_children = 0,
        .children = null,
        .dictionary = null,
        .release = null,
        .private_data = null,
    };
}

test "a list value out of range fails the write without freeing unset rows" {
    // Timestamps in seconds; the third is too large in milliseconds, which Parquet stores.
    var values = [_]i64{ 1, 2, 1 << 62, 4 };
    var offsets = [_]i32{ 0, 2, 3, 4 };
    var child_buffers = [_]?*anyopaque{ null, &values };
    var child = leafArray(values.len, &child_buffers);
    var children = [_]*parquet.ArrowArray{&child};
    var buffers = [_]?*anyopaque{ null, &offsets };
    var array = leafArray(3, &buffers);
    array.n_children = 1;
    array.children = &children;

    var child_schema = leafSchema("tss:", "element");
    var schema_children = [_]*parquet.ArrowSchema{&child_schema};
    var schema = leafSchema("+l", "l");
    schema.n_children = 1;
    schema.children = &schema_children;

    var root_children = [_]*parquet.ArrowSchema{&schema};
    var root = leafSchema("+s", "");
    root.n_children = 1;
    root.children = &root_children;
    const columns = try parquet.importSchemaFromArrow(testing.allocator, &root);
    defer parquet.freeImportedColumnDefs(testing.allocator, columns);

    var writer = try parquet.writeToBuffer(testing.allocator, columns);
    defer writer.deinit();
    try testing.expectError(error.IntegerOverflow, parquet.writeRowGroupFromArrow(&writer, testing.allocator, &.{array}, &.{schema}));
}

test "nested large lists are read with 64-bit offsets" {
    // Rows [[1, 2], [3]] and [[4, 5, 6]] of list<large_list<int32>>.
    var values = [_]i32{ 1, 2, 3, 4, 5, 6 };
    var inner_offsets = [_]i64{ 0, 2, 3, 6 };
    var outer_offsets = [_]i32{ 0, 2, 3 };
    var leaf_buffers = [_]?*anyopaque{ null, &values };
    var leaf = leafArray(values.len, &leaf_buffers);
    var inner_children = [_]*parquet.ArrowArray{&leaf};
    var inner_buffers = [_]?*anyopaque{ null, &inner_offsets };
    var inner = leafArray(3, &inner_buffers);
    inner.n_children = 1;
    inner.children = &inner_children;
    var outer_children = [_]*parquet.ArrowArray{&inner};
    var outer_buffers = [_]?*anyopaque{ null, &outer_offsets };
    var outer = leafArray(2, &outer_buffers);
    outer.n_children = 1;
    outer.children = &outer_children;

    var leaf_schema = leafSchema("i", "element");
    var inner_schema_children = [_]*parquet.ArrowSchema{&leaf_schema};
    var inner_schema = leafSchema("+L", "element");
    inner_schema.n_children = 1;
    inner_schema.children = &inner_schema_children;
    var outer_schema_children = [_]*parquet.ArrowSchema{&inner_schema};
    var outer_schema = leafSchema("+l", "l");
    outer_schema.n_children = 1;
    outer_schema.children = &outer_schema_children;
    var root_children = [_]*parquet.ArrowSchema{&outer_schema};
    var root = leafSchema("+s", "");
    root.n_children = 1;
    root.children = &root_children;

    const columns = try parquet.importSchemaFromArrow(testing.allocator, &root);
    defer parquet.freeImportedColumnDefs(testing.allocator, columns);
    var writer = try parquet.writeToBuffer(testing.allocator, columns);
    defer writer.deinit();
    try parquet.writeRowGroupFromArrow(&writer, testing.allocator, &.{outer}, &.{outer_schema});
    var file = try helpers.closeAndRead(&writer);
    defer file.deinit();
    const rows = file.rows;
    try testing.expectEqual(2, rows.len);
    const first = rows[0].values[0].list_val;
    try testing.expectEqual(2, first.len);
    try testing.expectEqual(2, first[0].list_val[1].int32_val);
    try testing.expectEqual(3, first[1].list_val[0].int32_val);
    const second = rows[1].values[0].list_val;
    try testing.expectEqual(1, second.len);
    try testing.expectEqual(3, second[0].list_val.len);
    try testing.expectEqual(6, second[0].list_val[2].int32_val);
}

// =============================================================================
// Written values
// =============================================================================

test "a row rejected by addRow leaves nothing behind" {
    var writer = try parquet.createBufferDynamic(testing.allocator);
    defer writer.deinit();
    try writer.addColumn("a", parquet.TypeInfo.int32, .{});
    try writer.addColumn("b", parquet.TypeInfo.int32.asRequired(), .{});
    try writer.begin();
    try writer.setInt32(0, 1);
    try testing.expectError(error.InvalidArgument, writer.addRow());
    // The rejected row stays current and can be completed.
    try writer.setInt32(1, 2);
    try writer.addRow();
    try writer.setInt32(0, 3);
    try writer.setInt32(1, 4);
    try writer.addRow();
    var file = try helpers.closeAndRead(&writer);
    defer file.deinit();
    const rows = file.rows;
    try testing.expectEqual(2, rows.len);
    for (rows, 0..) |row, r| for (row.values, 0..) |value, c| {
        try testing.expectEqual(@as(i32, @intCast(r * 2 + c + 1)), value.int32_val);
    };
}

test "flush keeps the bytes of a row that is not added yet" {
    var writer = try parquet.createBufferDynamic(testing.allocator);
    defer writer.deinit();
    const element = try writer.allocSchemaNode(.{ .byte_array = .{} });
    const list = try writer.allocSchemaNode(.{ .list = element });
    try writer.addColumn("s", parquet.TypeInfo.string, .{});
    try writer.addColumnNested("l", try writer.allocSchemaNode(.{ .optional = list }), .{});
    try writer.begin();
    try writer.setBytes(0, "first");
    try writer.addRow();

    try writer.setBytes(0, "pending");
    try writer.beginList(1);
    try writer.appendNestedBytes(1, "item");
    try writer.flush();
    // New bytes would reuse the memory of the pending ones, had it been released.
    try writer.appendNestedBytes(1, "XXXXXXXXXXXXXXXXXXXXXXXX");
    try writer.endList(1);
    try writer.addRow();
    var file = try helpers.closeAndOpen(&writer);
    defer file.deinit();
    const reader = &file.reader;
    try testing.expectEqual(2, reader.getNumRowGroups());
    const rows = try reader.readAllRows(1);
    defer freeRows(testing.allocator, rows);
    try testing.expectEqualStrings("pending", rows[0].values[0].bytes_val);
    try testing.expectEqualStrings("item", rows[0].values[1].list_val[0].bytes_val);
}

test "a list after a longer sibling list starts at its own row" {
    // list<struct<x: list<int32>, y: list<int32>>>, and the same with a map in place of x.
    var writer = try parquet.createBufferDynamic(testing.allocator);
    defer writer.deinit();
    const int = try writer.allocSchemaNode(.{ .int32 = .{} });
    const ints = try writer.allocSchemaNode(.{ .list = int });
    const map = try writer.allocSchemaNode(.{ .map = .{ .key = int, .value = int } });
    for ([_]*const SchemaNode{ ints, map }, [_][]const u8{ "lists", "maps" }) |x, name| {
        const fields = try writer.allocSchemaFields(2);
        fields[0] = .{ .name = "x", .node = x };
        fields[1] = .{ .name = "y", .node = ints };
        const item = try writer.allocSchemaNode(.{ .struct_ = .{ .fields = fields } });
        try writer.addColumnNested(name, try writer.allocSchemaNode(.{ .list = item }), .{});
    }
    try writer.begin();
    const one: Value = .{ .int32_val = 1 };
    const pair: Value = .{ .list_val = &.{ one, one } };
    const pair_map: Value = .{ .map_val = &.{ .{ .key = one, .value = one }, .{ .key = one, .value = one } } };
    const rows_written = 3;
    var ys: [rows_written][1]Value = undefined;
    for (&ys, 0..) |*y, i| {
        y.* = .{.{ .int32_val = @intCast(i) }};
        for ([_]Value{ pair, pair_map }, 0..) |x, column| {
            try writer.beginList(column);
            try writer.beginStruct(column);
            try writer.setStructField(column, 0, x);
            try writer.setStructField(column, 1, .{ .list_val = y });
            try writer.endStruct(column);
            try writer.endList(column);
        }
        try writer.addRow();
    }
    var file = try helpers.closeAndRead(&writer);
    defer file.deinit();
    const rows = file.rows;
    try testing.expectEqual(rows_written, rows.len);
    for (rows, 0..) |row, i| for (row.values) |column| {
        try testing.expectEqual(1, column.list_val.len);
        const y = column.list_val[0].struct_val[1].value.list_val;
        try testing.expectEqual(1, y.len);
        try testing.expectEqual(@as(i32, @intCast(i)), y[0].int32_val);
    };
}

test "a geometry column's CRS is copied when the column is added" {
    var writer = try parquet.createBufferDynamic(testing.allocator);
    defer writer.deinit();
    var crs = "EPSG:4326".*;
    var info = parquet.TypeInfo.geometry;
    info.logical = .{ .geometry = .{ .crs = &crs } };
    try writer.addColumn("g", info, .{});
    @memset(&crs, 'X');
    try writer.begin();
    try writer.setNull(0);
    try writer.addRow();
    var file = try helpers.closeAndOpen(&writer);
    defer file.deinit();
    const reader = &file.reader;
    try testing.expectEqualStrings("EPSG:4326", reader.getSchema()[1].logical_type.?.geometry.crs.?);
}

test "WKB collections nested past the limit are an error" {
    const collection = [_]u8{ 1, 7, 0, 0, 0, 1, 0, 0, 0 };
    const point = [_]u8{ 1, 1, 0, 0, 0 } ++ @as([16]u8, @splat(0));
    for ([_]usize{ 32, 33, 200_000 }) |depth| {
        const value = try testing.allocator.alloc(u8, depth * collection.len + point.len);
        defer testing.allocator.free(value);
        for (0..depth) |i| value[i * collection.len ..][0..collection.len].* = collection;
        value[depth * collection.len ..][0..point.len].* = point;

        var bounder = wkb.WkbGeometryBounder.init();
        if (depth <= 32) {
            try bounder.mergeGeometry(value);
        } else {
            try testing.expectError(error.NestingTooDeep, bounder.mergeGeometry(value));
        }
    }
}

test "Uuid.parse rejects digits in place of hyphens" {
    const Uuid = parquet.types.Uuid;
    try testing.expectError(error.InvalidUuidFormat, Uuid.parse("0123456789abcdef0123456789abcdef0123"));
    const uuid = try Uuid.parse("01234567-89ab-cdef-0123-456789abcdef");
    try testing.expectEqual(0xef, uuid.bytes[15]);
}

test "a nested value of the wrong type is refused with its row" {
    var writer = try parquet.createBufferDynamic(testing.allocator);
    defer writer.deinit();
    const element = try writer.allocSchemaNode(.{ .int32 = .{} });
    try writer.addColumnNested("l", try writer.allocSchemaNode(.{ .list = element }), .{});
    try writer.addColumn("n", .int32, .{});
    try writer.begin();
    try testing.expectError(error.InvalidArgument, writer.setValue(1, .{ .int64_val = 1 }));
    for ([_]Value{ .{ .int32_val = 7 }, .{ .int64_val = 7 }, .{ .null_val = {} }, .{ .int32_val = 8 } }) |v| {
        try writer.setInt32(1, 1);
        try writer.beginList(0);
        try writer.appendNestedValue(0, v);
        try writer.endList(0);
        if (v == .int32_val) try writer.addRow() else try testing.expectError(error.InvalidData, writer.addRow());
    }
    var file = try helpers.closeAndOpen(&writer);
    defer file.deinit();
    const reader = &file.reader;
    try testing.expectEqual(2, reader.getTotalNumRows());
}

test "a nested column that is not set must allow null" {
    var writer = try parquet.createBufferDynamic(testing.allocator);
    defer writer.deinit();
    const fields = try writer.allocSchemaFields(1);
    fields[0] = .{ .name = "a", .node = try writer.allocSchemaNode(.{ .int32 = .{} }) };
    const node = try writer.allocSchemaNode(.{ .struct_ = .{ .fields = fields } });
    try writer.addColumnNested("required", node, .{});
    try writer.addColumnNested("optional", try writer.allocSchemaNode(.{ .optional = node }), .{});
    // Deeper than a value can be flattened.
    var deep: *const SchemaNode = fields[0].node;
    for (0..64) |_| deep = try writer.allocSchemaNode(.{ .list = deep });
    try writer.addColumnNested("deepest", deep, .{});
    try testing.expectError(error.InvalidArgument, writer.addColumnNested("too deep", try writer.allocSchemaNode(.{ .list = deep }), .{}));
    try writer.begin();
    try testing.expectError(error.InvalidData, writer.addRow());
    try writer.beginStruct(0);
    try writer.setStructField(0, 0, .{ .int32_val = 1 });
    try writer.endStruct(0);
    for (0..64) |_| try writer.beginList(2);
    try writer.appendNestedValue(2, .{ .int32_val = 1 });
    for (0..64) |_| try writer.endList(2);
    try writer.addRow();
    try writer.close();
}

test "the typed writer names a schema that is too deep" {
    var nodes: [66]SchemaNode = undefined;
    nodes[0] = .{ .int32 = .{} };
    for (nodes[1..], nodes[0..65]) |*list, *element| list.* = .{ .list = element };
    // `value` has a list at each level.
    var values: [66]Value = undefined;
    values[0] = .{ .int32_val = 1 };
    for (values[1..], 0..) |*value, i| value.* = .{ .list_val = values[i..][0..1] };
    for ([_]usize{ 64, 65 }) |levels| {
        const columns = [_]parquet.ColumnDef{parquet.ColumnDef.fromNode("l", &nodes[levels])};
        const opened = parquet.writeToBuffer(testing.allocator, &columns);
        if (levels == 65) {
            try testing.expectError(error.InvalidSchema, opened);
            continue;
        }
        var writer = try opened;
        defer writer.deinit();
        try writer.writeNestedColumn(0, values[levels..][0..1]);
    }
}

test "a small footer cannot expand to a large structure" {
    // One row group whose 1 MiB list of columns holds empty structs of one byte each.
    const columns = 1 << 20;
    var file: std.ArrayList(u8) = .empty;
    defer file.deinit(testing.allocator);
    try file.appendSlice(testing.allocator, "PAR1");
    try file.appendSlice(testing.allocator, &.{ 0x49, 0x1c, 0x19, 0xfc, 0x80, 0x80, 0x40 });
    try file.appendNTimes(testing.allocator, 0, columns);
    try file.appendSlice(testing.allocator, &.{ 0, 0 });
    var len: [4]u8 = undefined;
    std.mem.writeInt(u32, &len, @intCast(file.items.len - 4), .little);
    try file.appendSlice(testing.allocator, &len);
    try file.appendSlice(testing.allocator, "PAR1");
    try testing.expectError(error.FooterTooLarge, parquet.openBufferDynamic(testing.allocator, file.items, .{}));
}

test "dictionary strings that collide in an unkeyed hash are told apart in linear time" {
    // Wyhash multiplies the first 8 bytes, xored with this constant, into the 8 after them. An
    // unkeyed or seeded Wyhash gives all these strings one hash, and the write takes minutes.
    var writer = try parquet.createBufferDynamic(testing.allocator);
    defer writer.deinit();
    writer.setDictionarySizeLimit(null);
    try writer.addColumn("s", .string, .{});
    try writer.begin();
    var value: [32]u8 = @splat('x');
    std.mem.writeInt(u64, value[0..8], 0xe7037ed1a0b428db, .little);
    const count = 100_000;
    for (0..count) |i| {
        std.mem.writeInt(u64, value[8..16], i, .little);
        try writer.setBytes(0, &value);
        try writer.addRow();
    }
    var file = try helpers.closeAndOpen(&writer);
    defer file.deinit();
    const reader = &file.reader;
    const rows = try reader.readRowsProjected(0, &.{0});
    defer freeRows(testing.allocator, rows);
    try testing.expectEqual(count, rows.len);
    try testing.expectEqualSlices(u8, &value, rows[count - 1].values[0].bytes_val);
}
