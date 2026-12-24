//! Column Writer
//!
//! Writes column chunks to a Parquet file, including:
//! - Page headers (Thrift serialized)
//! - Page data (optionally compressed)
//! - Tracks file offsets for metadata

const std = @import("std");
const format = @import("format.zig");
const types = @import("types.zig");
const thrift = @import("thrift/mod.zig");
const page_writer = @import("page_writer.zig");
const max_page_entries = @import("leaf_decoder.zig").max_page_entries;
const compress = @import("compress/mod.zig");
const rle_encoder = @import("encoding/rle_encoder.zig");
const plain = @import("encoding/plain.zig");
const statistics = @import("statistics.zig");
const page_index_writer = @import("page_index_writer.zig");
const safe = @import("safe.zig");
const build_options = @import("build_options");
const write_target = @import("write_target.zig");
const WriteTargetWriter = write_target.WriteTargetWriter;
const WriteError = write_target.WriteError;

const Optional = types.Optional;
const ValueEncoding = page_writer.ValueEncoding;

/// The distinct values of a column chunk in the order they first appear, and the index of the
/// entry of each value.
pub fn DictBuilder(comptime K: type) type {
    return struct {
        indices: std.ArrayList(u32),
        entries: std.ArrayList(K) = .empty,
        /// Size of the PLAIN-encoded entries.
        bytes: usize = 0,
        index_of: std.HashMap(K, u32, DictHashContext(K), std.hash_map.default_max_load_percentage),

        const Self = @This();

        pub fn init(allocator: std.mem.Allocator, num_values: usize) error{OutOfMemory}!Self {
            const indices: std.ArrayList(u32) = try .initCapacity(allocator, num_values);
            return .{ .indices = indices, .index_of = .initContext(allocator, .init(indices.items.ptr)) };
        }

        pub fn deinit(self: *Self, allocator: std.mem.Allocator) void {
            self.indices.deinit(allocator);
            self.entries.deinit(allocator);
            self.index_of.deinit();
        }

        /// Adds the next value, of at most the `num_values` of `init`. Returns false when the
        /// entries exceed `size_limit` bytes; the dictionary is then incomplete.
        pub fn add(self: *Self, allocator: std.mem.Allocator, value: K, size_limit: ?usize) ColumnWriteError!bool {
            const is_bytes = K == []const u8;
            if (is_bytes and value.len > std.math.maxInt(i32)) return error.ValueTooLarge;
            const entry = try self.index_of.getOrPut(value);
            if (!entry.found_existing) {
                entry.value_ptr.* = try safe.castTo(u32, self.entries.items.len);
                try self.entries.append(allocator, value);
                self.bytes += if (is_bytes) 4 + value.len else @sizeOf(K);
                if (size_limit) |limit| if (self.bytes > limit) return false;
            }
            self.indices.appendAssumeCapacity(entry.value_ptr.*);
            return true;
        }

        /// The bits of an index into the entries.
        pub fn bitWidth(self: *const Self) error{IntegerOverflow}!u5 {
            const n = self.entries.items.len;
            return if (n <= 1) 0 else try safe.castTo(u5, std.math.log2_int(usize, n - 1) + 1);
        }

        /// Whether more than the share `threshold` of the first `count` values is distinct.
        /// Fewer than 1024 values do not tell.
        pub fn exceedsCardinality(self: *const Self, threshold: ?f32, count: usize) bool {
            if (threshold == null or count < 1024) return false;
            const ratio = @as(f32, @floatFromInt(self.entries.items.len)) / @as(f32, @floatFromInt(count));
            return ratio > threshold.?;
        }
    };
}

/// Hash context for dictionary keys. Values can come from untrusted input, so the hash is keyed:
/// with a fixed hash, chosen values that collide make the dictionary quadratic in their number.
/// Floats are hashed and compared by their bits.
fn DictHashContext(comptime K: type) type {
    return struct {
        key: [16]u8,

        /// The key is made of addresses, which are random where the system randomizes the
        /// address space. On WebAssembly they are not, so it is not secret there.
        pub fn init(allocation: *const anyopaque) @This() {
            var on_stack: u8 = 0;
            const addresses = [_]u64{ @intFromPtr(allocation), @intFromPtr(&on_stack) };
            return .{ .key = @bitCast(addresses) };
        }
        pub fn hash(self: @This(), key: K) u64 {
            // Wyhash is faster, but strings with one fixed prefix collide under every seed of it.
            // At most one key of a number's width has that prefix.
            if (K == []const u8) return std.hash.SipHash64(1, 3).toInt(key, &self.key);
            const halves: [2]u64 = @bitCast(self.key);
            return std.hash.Wyhash.hash(halves[0] ^ halves[1], std.mem.asBytes(&key));
        }
        pub fn eql(_: @This(), a: K, b: K) bool {
            return if (K == []const u8) std.mem.eql(u8, a, b) else std.mem.eql(u8, std.mem.asBytes(&a), std.mem.asBytes(&b));
        }
    };
}

/// Compute CRC32 checksum for page data (per Parquet spec, covers compressed data)
pub fn computePageCrc(data: []const u8) i32 {
    return @bitCast(std.hash.Crc32.hash(data));
}

pub const ColumnWriteError = error{
    OutOfMemory,
    InvalidFixedLength,
    WriteError,
    CompressionError,
    UnsupportedCompression,
    IntegerOverflow,
    ValueTooLarge,
    UnsupportedEncoding,
    NullInRequiredColumn,
};

/// Result of writing a column chunk
pub const ColumnChunkResult = struct {
    /// Column metadata for the footer
    metadata: format.ColumnMetaData,
    /// File offset where the column chunk starts
    file_offset: i64,
    /// Total bytes written
    total_bytes: usize,

    pub fn deinit(self: *ColumnChunkResult, allocator: std.mem.Allocator) void {
        freeMetadata(allocator, self.metadata);
    }
};

/// Frees what a column writer allocated for a chunk's metadata.
fn freeMetadata(allocator: std.mem.Allocator, metadata: format.ColumnMetaData) void {
    allocator.free(metadata.encodings);
    for (metadata.path_in_schema) |path| {
        allocator.free(path);
    }
    allocator.free(metadata.path_in_schema);
    if (metadata.statistics) |stats| {
        freeStatistics(allocator, stats);
    }
    if (metadata.geospatial_statistics) |geo_stats| {
        var gs = geo_stats;
        gs.deinit(allocator);
    }
}

/// The pages of one column chunk: compresses and writes them, counts their bytes and builds the
/// chunk's metadata. A dictionary page, when there is one, is written first.
pub const ChunkPages = struct {
    allocator: std.mem.Allocator,
    output: *std.Io.Writer,
    codec: format.CompressionCodec,
    write_page_checksum: bool,
    /// The file offset where the chunk starts.
    start_offset: i64,
    compressed_bytes: usize = 0,
    uncompressed_bytes: usize = 0,
    /// The size of the dictionary page in the file, when the chunk has one.
    dictionary_bytes: ?usize = null,

    pub const Page = union(enum) {
        data: struct { num_values: usize, encoding: format.Encoding },
        /// A PLAIN dictionary of this many entries.
        dictionary: usize,
    };

    /// The file offset of the next page.
    pub fn nextOffset(self: *const ChunkPages) error{IntegerOverflow}!i64 {
        return self.start_offset + try safe.castTo(i64, self.compressed_bytes);
    }

    /// Compresses and writes one page. Returns its size in the file, header included.
    pub fn write(self: *ChunkPages, data: []const u8, page: Page) ColumnWriteError!usize {
        if (self.codec == .uncompressed) return self.writeCompressed(data, data.len, page);
        const compressed = try compress.compress(self.allocator, data, self.codec);
        defer self.allocator.free(compressed);
        return self.writeCompressed(compressed, data.len, page);
    }

    /// `write` for `data` that `codec` has made from `uncompressed_len` bytes.
    fn writeCompressed(self: *ChunkPages, data: []const u8, uncompressed_len: usize, page: Page) ColumnWriteError!usize {
        const header: format.PageHeader = .{
            .type_ = switch (page) {
                .data => .data_page,
                .dictionary => .dictionary_page,
            },
            .uncompressed_page_size = try safe.castTo(i32, uncompressed_len),
            .compressed_page_size = try safe.castTo(i32, data.len),
            .crc = if (self.write_page_checksum) computePageCrc(data) else null,
            .data_page_header = switch (page) {
                .data => |d| .{
                    .num_values = try safe.castTo(i32, d.num_values),
                    .encoding = d.encoding,
                    .definition_level_encoding = .rle,
                    .repetition_level_encoding = .rle,
                    .statistics = null,
                },
                .dictionary => null,
            },
            .dictionary_page_header = switch (page) {
                .data => null,
                .dictionary => |n| .{
                    .num_values = try safe.castTo(i32, n),
                    .encoding = .plain,
                    .is_sorted = false,
                },
            },
        };
        var tw = thrift.CompactWriter.init(self.allocator);
        defer tw.deinit();
        header.serialize(&tw) catch return error.OutOfMemory;
        const header_bytes = tw.getWritten();

        self.output.writeAll(header_bytes) catch return error.WriteError;
        self.output.writeAll(data) catch return error.WriteError;

        const page_bytes = std.math.add(usize, header_bytes.len, data.len) catch return error.IntegerOverflow;
        self.compressed_bytes = std.math.add(usize, self.compressed_bytes, page_bytes) catch return error.IntegerOverflow;
        const uncompressed = std.math.add(usize, header_bytes.len, uncompressed_len) catch return error.IntegerOverflow;
        self.uncompressed_bytes = std.math.add(usize, self.uncompressed_bytes, uncompressed) catch return error.IntegerOverflow;
        if (page == .dictionary) self.dictionary_bytes = page_bytes;
        return page_bytes;
    }

    /// The metadata of the chunk of the pages written, whose data pages hold `num_values`
    /// entries: RLE_DICTIONARY data pages after a dictionary page, else data pages in
    /// `encoding`.
    pub fn finish(
        self: *const ChunkPages,
        comptime T: type,
        path_in_schema: []const []const u8,
        physical: format.PhysicalType,
        encoding: format.Encoding,
        num_values: usize,
        chunk_statistics: *const statistics.StatisticsBuilder(T),
        max_bound_len: ?usize,
    ) ColumnWriteError!ColumnChunkResult {
        const allocator = self.allocator;
        const path = try dupePath(allocator, path_in_schema);
        errdefer freePath(allocator, path);

        // The dictionary page, the definition levels and the data pages.
        const encodings = if (self.dictionary_bytes != null)
            try allocator.dupe(format.Encoding, &.{ .plain, .rle, .rle_dictionary })
        else
            try allocator.dupe(format.Encoding, &.{ .rle, encoding });
        errdefer allocator.free(encodings);

        return .{
            .metadata = .{
                .type_ = physical,
                .encodings = encodings,
                .path_in_schema = path,
                .codec = self.codec,
                .num_values = try safe.castTo(i64, num_values),
                .total_uncompressed_size = try safe.castTo(i64, self.uncompressed_bytes),
                .total_compressed_size = try safe.castTo(i64, self.compressed_bytes),
                .data_page_offset = self.start_offset + try safe.castTo(i64, self.dictionary_bytes orelse 0),
                .index_page_offset = null,
                .dictionary_page_offset = if (self.dictionary_bytes != null) self.start_offset else null,
                .statistics = chunk_statistics.build(allocator, max_bound_len) catch return error.OutOfMemory,
            },
            .file_offset = self.start_offset,
            .total_bytes = self.compressed_bytes,
        };
    }
};

/// The bounding box of a geospatial column's chunk. Nothing without the build option
/// `enable_geospatial`.
pub const Bbox = if (build_options.enable_geospatial) ?format.BoundingBox else void;

pub const no_bbox: Bbox = if (build_options.enable_geospatial) null else {};

/// A column chunk in the file and what a writer keeps of it for the footer.
pub const WrittenChunk = struct {
    chunk: format.ColumnChunk,
    /// The page index entries of the chunk's data pages, when the file gets indexes.
    page_index: ?page_index_writer.PageIndexBuilder,
    bbox: Bbox = no_bbox,

    /// Takes over the metadata of `result` and the page index.
    pub fn init(result: ColumnChunkResult, page_index: ?page_index_writer.PageIndexBuilder) WrittenChunk {
        return .{
            .chunk = .{ .file_path = null, .file_offset = result.file_offset, .meta_data = result.metadata },
            .page_index = page_index,
        };
    }

    pub fn deinit(self: *WrittenChunk, allocator: std.mem.Allocator) void {
        if (self.chunk.meta_data) |metadata| freeMetadata(allocator, metadata);
        if (self.page_index) |*page_index| page_index.deinit();
    }

    /// Writes one part of the chunk's page index to `output` and records its location in
    /// `footer_chunk`, the copy of the chunk that goes into the footer. Writes nothing for a
    /// chunk without a page index, and no ColumnIndex where the format allows none.
    pub fn writePageIndex(
        self: *const WrittenChunk,
        allocator: std.mem.Allocator,
        output: *WriteTargetWriter,
        part: PageIndexPart,
        footer_chunk: *format.ColumnChunk,
    ) WriteError!void {
        const builder = if (self.page_index) |*page_index| page_index else return;
        var tw = thrift.CompactWriter.init(allocator);
        defer tw.deinit();
        switch (part) {
            .column_index => {
                var column_index = (builder.buildColumnIndex(allocator) catch return error.OutOfMemory) orelse return;
                defer column_index.deinit(allocator);
                column_index.serialize(&tw) catch return error.OutOfMemory;
            },
            .offset_index => {
                var offset_index = builder.buildOffsetIndex(allocator) catch return error.OutOfMemory;
                defer offset_index.deinit(allocator);
                offset_index.serialize(&tw) catch return error.OutOfMemory;
            },
        }
        const blob = tw.getWritten();
        const length = try safe.castTo(i32, blob.len);
        const offset = output.position;
        try output.write(blob);
        switch (part) {
            .column_index => {
                footer_chunk.column_index_offset = offset;
                footer_chunk.column_index_length = length;
            },
            .offset_index => {
                footer_chunk.offset_index_offset = offset;
                footer_chunk.offset_index_length = length;
            },
        }
    }
};

/// The footer's row group of `chunks`, which each have metadata. Its offset is that of its
/// first chunk: chunks can be written in any order and after unused bytes. A row group without
/// a chunk has no offset.
pub fn rowGroup(
    chunks: []format.ColumnChunk,
    num_rows: i64,
    ordinal: ?i16,
    sorting_columns: ?[]const format.SortingColumn,
) error{IntegerOverflow}!format.RowGroup {
    var file_offset: ?i64 = null;
    var uncompressed: i64 = 0;
    var compressed: i64 = 0;
    for (chunks) |chunk| {
        const metadata = chunk.meta_data.?;
        file_offset = @min(file_offset orelse chunk.file_offset, chunk.file_offset);
        uncompressed = std.math.add(i64, uncompressed, metadata.total_uncompressed_size) catch return error.IntegerOverflow;
        compressed = std.math.add(i64, compressed, metadata.total_compressed_size) catch return error.IntegerOverflow;
    }
    return .{
        .columns = chunks,
        .total_byte_size = uncompressed,
        .num_rows = num_rows,
        .sorting_columns = sorting_columns,
        .file_offset = file_offset,
        .total_compressed_size = compressed,
        .ordinal = ordinal,
    };
}

/// Writes the footer of `metadata`, its length and the closing magic.
pub fn writeFooter(allocator: std.mem.Allocator, output: *WriteTargetWriter, metadata: format.FileMetaData) WriteError!void {
    var tw = thrift.CompactWriter.init(allocator);
    defer tw.deinit();
    metadata.serialize(&tw) catch return error.OutOfMemory;
    const footer = tw.getWritten();

    var len_buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &len_buf, try safe.castTo(u32, footer.len), .little);
    for ([_][]const u8{ footer, &len_buf, format.PARQUET_MAGIC }) |part| {
        try output.write(part);
    }
}

/// The two parts of a page index, in the order in which a file holds them.
pub const PageIndexPart = enum { column_index, offset_index };

// =============================================================================
// Helper Functions
// =============================================================================

/// A copy of `path_in_schema`, freed with `freePath`.
pub fn dupePath(allocator: std.mem.Allocator, path_in_schema: []const []const u8) error{OutOfMemory}![][]const u8 {
    const path = try allocator.alloc([]const u8, path_in_schema.len);
    var copied: usize = 0;
    errdefer {
        for (path[0..copied]) |segment| allocator.free(segment);
        allocator.free(path);
    }
    for (path_in_schema, path) |segment, *copy| {
        copy.* = try allocator.dupe(u8, segment);
        copied += 1;
    }
    return path;
}

pub fn freePath(allocator: std.mem.Allocator, path: []const []const u8) void {
    for (path) |segment| allocator.free(segment);
    allocator.free(path);
}

/// Free statistics memory
pub fn freeStatistics(allocator: std.mem.Allocator, stats: format.Statistics) void {
    if (stats.min) |m| allocator.free(m);
    if (stats.max) |m| allocator.free(m);
    if (stats.min_value) |m| allocator.free(m);
    if (stats.max_value) |m| allocator.free(m);
}

/// How a column chunk's min and max values are computed.
pub const ChunkBounds = struct {
    /// The order of the leaf in the footer.
    order: format.ColumnOrder,
    /// The chunk's statistics omit a byte-array min or max longer than this. Page index
    /// entries keep theirs.
    max_bound_len: ?usize,
};

/// Takes a data page's statistics into the chunk's, and records the page in the page index
/// when there is one.
pub fn recordPage(
    comptime T: type,
    chunk: *statistics.StatisticsBuilder(T),
    page: statistics.StatisticsBuilder(T),
    page_index: ?*page_index_writer.PageIndexBuilder,
    offset: i64,
    page_bytes: usize,
    first_row: i64,
    rows: i64,
) ColumnWriteError!void {
    chunk.merge(page);
    const builder = page_index orelse return;
    var buffer: statistics.BoundsBuffer = undefined;
    const bounds: page_index_writer.PageBounds = if (page.value_count == 0)
        .all_null
    else if (page.bounds(&buffer)) |found|
        .{ .range = found }
    else
        .unknown;
    builder.recordPage(offset, try safe.castTo(i32, page_bytes), first_row, rows, bounds, page.null_count) catch return error.OutOfMemory;
}

/// Writes `body` as a data page of the flat column values `page_values`, of which the first is
/// the row `first_row`, takes their statistics into the chunk's, and records the page in the
/// page index when there is one.
fn writeFlatPage(
    comptime T: type,
    pages: *ChunkPages,
    body: []const u8,
    encoding: format.Encoding,
    chunk: *statistics.StatisticsBuilder(T),
    page_values: []const Optional(T),
    page_index: ?*page_index_writer.PageIndexBuilder,
    first_row: usize,
) ColumnWriteError!void {
    const offset = try pages.nextOffset();
    const page_bytes = try pages.write(body, .{ .data = .{ .num_values = page_values.len, .encoding = encoding } });
    var page: statistics.StatisticsBuilder(T) = .init(chunk.order);
    page.updateOptional(page_values);
    return recordPage(T, chunk, page, page_index, offset, page_bytes, try safe.castTo(i64, first_row), try safe.castTo(i64, page_values.len));
}

// Tests
test "write column chunk i32 optional" {
    const allocator = std.testing.allocator;

    var aw: std.Io.Writer.Allocating = .init(allocator);
    defer aw.deinit();

    const values = [_]Optional(i32){
        .{ .value = 1 },
        .{ .value = 2 },
        .{ .value = 3 },
        .{ .value = 4 },
        .{ .value = 5 },
    };
    var result = try writeColumnChunkOptionalWithEncoding(
        i32,
        allocator,
        &aw.writer,
        &.{"test_col"},
        &values,
        false, // is_optional
        4, // After PAR1 magic
        .uncompressed,
        .{ .direct = .plain },
        null,
        true, // write_page_checksum
        null,
        .{ .order = .int32, .max_bound_len = null },
    );
    defer result.deinit(allocator);

    try std.testing.expectEqual(@as(i64, 5), result.metadata.num_values);
    try std.testing.expectEqual(format.PhysicalType.int32, result.metadata.type_);
    try std.testing.expect(result.total_bytes > 0);

    // Check that data was written (aw.writer.end tracks bytes written)
    try std.testing.expectEqual(result.total_bytes, aw.writer.end);
}

test "write column chunk i64 optional" {
    const allocator = std.testing.allocator;

    var aw: std.Io.Writer.Allocating = .init(allocator);
    defer aw.deinit();

    const values = [_]Optional(i64){
        .{ .value = 100 },
        .{ .null_value = {} },
        .{ .value = 300 },
    };
    var result = try writeColumnChunkOptionalWithEncoding(
        i64,
        allocator,
        &aw.writer,
        &.{"nullable_col"},
        &values,
        true, // is_optional
        4,
        .uncompressed,
        .{ .direct = .plain },
        null,
        true, // write_page_checksum
        null,
        .{ .order = .int64, .max_bound_len = null },
    );
    defer result.deinit(allocator);

    try std.testing.expectEqual(@as(i64, 3), result.metadata.num_values);
    try std.testing.expectEqual(format.PhysicalType.int64, result.metadata.type_);
}

test "write column chunk with statistics i32 optional" {
    const allocator = std.testing.allocator;

    var aw: std.Io.Writer.Allocating = .init(allocator);
    defer aw.deinit();

    const values = [_]Optional(i32){
        .{ .value = 5 },
        .{ .value = 2 },
        .{ .value = 8 },
        .{ .value = 1 },
        .{ .value = 9 },
    };
    var result = try writeColumnChunkOptionalWithEncoding(
        i32,
        allocator,
        &aw.writer,
        &.{"stats_col"},
        &values,
        false, // is_optional
        4,
        .uncompressed,
        .{ .direct = .plain },
        null,
        true, // write_page_checksum
        null,
        .{ .order = .int32, .max_bound_len = null },
    );
    defer result.deinit(allocator);

    // Check that statistics are present
    try std.testing.expect(result.metadata.statistics != null);

    const stats = result.metadata.statistics.?;

    // Verify min_value is 1 (PLAIN encoded as little-endian i32)
    try std.testing.expect(stats.min_value != null);
    try std.testing.expectEqual(@as(usize, 4), stats.min_value.?.len);
    try std.testing.expectEqual(@as(i32, 1), std.mem.readInt(i32, stats.min_value.?[0..4], .little));

    // Verify max_value is 9
    try std.testing.expect(stats.max_value != null);
    try std.testing.expectEqual(@as(usize, 4), stats.max_value.?.len);
    try std.testing.expectEqual(@as(i32, 9), std.mem.readInt(i32, stats.max_value.?[0..4], .little));

    // Verify null_count is 0
    try std.testing.expect(stats.null_count != null);
    try std.testing.expectEqual(@as(i64, 0), stats.null_count.?);

    // Deprecated fields should also be set
    try std.testing.expect(stats.min != null);
    try std.testing.expect(stats.max != null);
}

// =============================================================================
// Unified Optional Column Writers (Phase 11 style)
// =============================================================================

/// Writes a flat column chunk of values of `T` (`[]const u8` for BYTE_ARRAY) as
/// `value_encoding` asks. With `max_page_size`, the chunk is split into data pages of about
/// that many bytes of PLAIN-encoded values. A BYTE_ARRAY page ends before the first value at
/// which its values reach that size in PLAIN form (4 length bytes and the bytes of each
/// non-null value), or before a value that alone exceeds it, as `column_write_values` cuts
/// the pages of nested columns. Without it, only `max_page_entries` ends a page.
/// is_optional: true if column is optional in schema (writes def levels), false for required columns.
/// page_index_builder (optional) receives one entry per data page.
pub fn writeColumnChunkOptionalWithEncoding(
    comptime T: type,
    allocator: std.mem.Allocator,
    output: *std.Io.Writer,
    path_in_schema: []const []const u8,
    values: []const Optional(T),
    is_optional: bool,
    start_offset: i64,
    codec: format.CompressionCodec,
    value_encoding: ValueEncoding,
    max_page_size: ?usize,
    write_page_checksum: bool,
    page_index_builder: ?*page_index_writer.PageIndexBuilder,
    bounds: ChunkBounds,
) ColumnWriteError!ColumnChunkResult {
    const encoding = switch (value_encoding) {
        .direct => |encoding| encoding,
        .dictionary => |limits| if (try writeDictionaryChunk(T, allocator, output, path_in_schema, values, is_optional, start_offset, codec, limits, max_page_size, write_page_checksum, page_index_builder, bounds)) |result|
            return result
        else
            limits.fallback,
    };
    const limit: PageLimit = if (max_page_size) |mps|
        if (T == []const u8)
            .{ .plain_bytes = mps }
        else
            // PLAIN encodes a boolean in one bit.
            .{ .values = @max(1, (mps *| 8) / (if (T == bool) 1 else @bitSizeOf(T))) }
    else
        .{ .values = values.len };
    return writeFlatChunk(comptime page_writer.physicalTypeOf(T), allocator, output, path_in_schema, values, 0, is_optional, start_offset, codec, encoding, limit, write_page_checksum, page_index_builder, bounds);
}

/// Writes a flat column chunk as a dictionary page and RLE_DICTIONARY data pages. Returns null,
/// with nothing written, for an empty column, which has no dictionary, and when the dictionary
/// exceeds a limit of `limits`.
fn writeDictionaryChunk(
    comptime T: type,
    allocator: std.mem.Allocator,
    output: *std.Io.Writer,
    path_in_schema: []const []const u8,
    values: []const Optional(T),
    is_optional: bool,
    start_offset: i64,
    codec: format.CompressionCodec,
    limits: ValueEncoding.Dictionary,
    max_page_size: ?usize,
    write_page_checksum: bool,
    page_index_builder: ?*page_index_writer.PageIndexBuilder,
    bounds: ChunkBounds,
) ColumnWriteError!?ColumnChunkResult {
    const physical = comptime page_writer.physicalTypeOf(T);
    if (!page_writer.hasDictionary(physical)) return error.UnsupportedEncoding;
    if (values.len == 0) return null;

    var chunk_stats: statistics.StatisticsBuilder(T) = .init(bounds.order);

    // Build dictionary from non-null values
    var non_null_count: usize = 0;
    for (values) |v| {
        if (v != .null_value) non_null_count += 1;
    }
    var dict = try DictBuilder(T).init(allocator, non_null_count);
    defer dict.deinit(allocator);

    for (values) |v| {
        if (v == .null_value) continue;
        if (!try dict.add(allocator, v.value, limits.size_limit)) return null;
        if (dict.exceedsCardinality(limits.cardinality_threshold, dict.indices.items.len)) return null;
    }

    var pages: ChunkPages = .{
        .allocator = allocator,
        .output = output,
        .codec = codec,
        .write_page_checksum = write_page_checksum,
        .start_offset = start_offset,
    };
    const dict_data = try page_writer.encodeValues(physical, allocator, dict.entries.items, 0, .plain);
    defer allocator.free(dict_data);
    _ = try pages.write(dict_data, .{ .dictionary = dict.entries.items.len });

    const bit_width = try dict.bitWidth();

    // Calculate values per page
    const limit: PageLimit = .{ .values = if (max_page_size) |max_size| blk: {
        const bytes_per_value_estimate: usize = 3;
        const usable_size = if (max_size > 20) max_size - 20 else max_size;
        break :blk usable_size / bytes_per_value_estimate;
    } else values.len };

    var value_offset: usize = 0;
    var index_offset: usize = 0;

    while (value_offset < values.len) {
        const page_end = limit.pageEnd(T, values, value_offset);
        const page_values = values[value_offset..page_end];

        // Count non-null values in this page
        var page_non_null_count: usize = 0;
        for (page_values) |v| {
            if (v != .null_value) page_non_null_count += 1;
        }

        // Get indices for this page
        const page_indices = dict.indices.items[index_offset .. index_offset + page_non_null_count];
        index_offset += page_non_null_count;

        // Encode indices using RLE/bit-packed hybrid
        const rle_data = rle_encoder.encode(allocator, page_indices, bit_width) catch return error.OutOfMemory;
        defer allocator.free(rle_data);

        const def_level_data = try page_writer.flatDefLevels(T, allocator, page_values, is_optional);
        defer allocator.free(def_level_data);

        const body = try std.mem.concat(allocator, u8, &.{ def_level_data, &.{bit_width}, rle_data });
        defer allocator.free(body);

        try writeFlatPage(T, &pages, body, .rle_dictionary, &chunk_stats, page_values, page_index_builder, value_offset);
        value_offset = page_end;
    }

    return try pages.finish(T, path_in_schema, physical, .rle_dictionary, values.len, &chunk_stats, bounds.max_bound_len);
}

/// Write a FIXED_LEN_BYTE_ARRAY column chunk with Optional values and a specific encoding.
/// With `max_page_size`, a data page holds `max_page_size / fixed_len` values (at least one);
/// without it, only `max_page_entries` ends a page.
/// is_optional: true if column is optional in schema (writes def levels), false for required columns.
/// page_index_builder (optional) receives one entry per data page.
pub fn writeColumnChunkFixedByteArrayOptionalWithEncoding(
    allocator: std.mem.Allocator,
    output: *std.Io.Writer,
    path_in_schema: []const []const u8,
    values: []const Optional([]const u8),
    fixed_len: u32,
    is_optional: bool,
    start_offset: i64,
    codec: format.CompressionCodec,
    value_encoding: ValueEncoding,
    max_page_size: ?usize,
    write_page_checksum: bool,
    page_index_builder: ?*page_index_writer.PageIndexBuilder,
    bounds: ChunkBounds,
) ColumnWriteError!ColumnChunkResult {
    if (fixed_len == 0) return error.InvalidFixedLength;
    const encoding = switch (value_encoding) {
        .direct => |encoding| encoding,
        .dictionary => return error.UnsupportedEncoding,
    };
    const values_per_page = if (max_page_size) |mps| @max(1, mps / fixed_len) else values.len;
    return writeFlatChunk(.fixed_len_byte_array, allocator, output, path_in_schema, values, fixed_len, is_optional, start_offset, codec, encoding, .{ .values = values_per_page }, write_page_checksum, page_index_builder, bounds);
}

/// Where `writeFlatChunk` ends a data page. Every page ends at `max_page_entries` values, if
/// not before.
const PageLimit = union(enum) {
    /// At most this many values.
    values: usize,
    /// Before the first value at which the page's byte-array values reach this many bytes
    /// in PLAIN form, or before a value that alone exceeds it. Nulls, which take only a bit
    /// of the levels, end a page at eight times as many values. A page holds at least one
    /// value.
    plain_bytes: usize,

    /// The end of the page that starts at `start`.
    fn pageEnd(self: PageLimit, comptime T: type, values: []const Optional(T), start: usize) usize {
        const last = start + @min(max_page_entries, values.len - start);
        switch (self) {
            .values => |n| return start + @min(@max(n, 1), last - start),
            .plain_bytes => |limit| {
                if (T != []const u8) unreachable; // only byte-array columns use this limit
                var bytes: usize = 0;
                var end = start;
                while (end < last) : (end += 1) {
                    const size = switch (values[end]) {
                        .value => |v| 4 + v.len,
                        .null_value => 0,
                    };
                    if (end > start and (bytes >= limit or size > limit or end - start >= limit *| 8)) break;
                    bytes +|= size;
                }
                return end;
            },
        }
    }
};

/// Writes a flat column chunk as data pages ended by `limit` (one row per value) and records
/// each page in `page_index_builder`. `fixed_len` is the value length of a
/// FIXED_LEN_BYTE_ARRAY column and 0 for every other type.
fn writeFlatChunk(
    comptime physical: format.PhysicalType,
    allocator: std.mem.Allocator,
    output: *std.Io.Writer,
    path_in_schema: []const []const u8,
    values: []const Optional(page_writer.Elem(physical)),
    fixed_len: usize,
    is_optional: bool,
    start_offset: i64,
    codec: format.CompressionCodec,
    value_encoding: format.Encoding,
    limit: PageLimit,
    write_page_checksum: bool,
    page_index_builder: ?*page_index_writer.PageIndexBuilder,
    bounds: ChunkBounds,
) ColumnWriteError!ColumnChunkResult {
    const T = page_writer.Elem(physical);
    var chunk_stats: statistics.StatisticsBuilder(T) = .init(bounds.order);

    var pages: ChunkPages = .{
        .allocator = allocator,
        .output = output,
        .codec = codec,
        .write_page_checksum = write_page_checksum,
        .start_offset = start_offset,
    };
    var offset: usize = 0;
    while (offset < values.len) {
        const page_end = limit.pageEnd(T, values, offset);
        const page_values = values[offset..page_end];

        var page = try page_writer.writeDataPage(physical, allocator, page_values, fixed_len, is_optional, value_encoding);
        defer page.deinit(allocator);

        try writeFlatPage(T, &pages, page.data, value_encoding, &chunk_stats, page_values, page_index_builder, offset);
        offset = page_end;
    }

    return pages.finish(T, path_in_schema, physical, value_encoding, values.len, &chunk_stats, bounds.max_bound_len);
}

// =============================================================================
// INT96 Column Writing (Legacy timestamp format)
// =============================================================================

/// Write an INT96 column chunk (legacy timestamp format) as one page. More than
/// `max_page_entries` values return `error.ValueTooLarge`.
/// Takes i64 nanoseconds and encodes as 12-byte INT96 values.
/// is_optional: true if column is optional in schema (writes def levels), false for required columns.
pub fn writeColumnChunkInt96OptionalWithPathArray(
    allocator: std.mem.Allocator,
    output: *std.Io.Writer,
    path_in_schema: []const []const u8,
    values: []const Optional(i64),
    is_optional: bool,
    start_offset: i64,
    codec: format.CompressionCodec,
    write_page_checksum: bool,
) ColumnWriteError!ColumnChunkResult {
    if (values.len > max_page_entries) return error.ValueTooLarge;
    // Write data page using INT96 encoding
    var page_result = try page_writer.writeDataPageInt96Optional(allocator, values, is_optional);
    defer page_result.deinit(allocator);

    // Unlike `ChunkPages.write`, a failed allocation here is `error.CompressionError`.
    const compressed_data = if (codec != .uncompressed) blk: {
        break :blk compress.compress(allocator, page_result.data, codec) catch |err| switch (err) {
            error.UnsupportedCompression => return error.UnsupportedCompression,
            else => return error.CompressionError,
        };
    } else page_result.data;
    defer if (codec != .uncompressed) allocator.free(compressed_data);

    var pages: ChunkPages = .{
        .allocator = allocator,
        .output = output,
        .codec = codec,
        .write_page_checksum = write_page_checksum,
        .start_offset = start_offset,
    };
    _ = try pages.writeCompressed(compressed_data, page_result.data.len, .{ .data = .{ .num_values = page_result.num_values, .encoding = .plain } });

    // Create path array
    const path = allocator.alloc([]const u8, path_in_schema.len) catch return error.OutOfMemory;
    errdefer allocator.free(path);
    for (path_in_schema, 0..) |seg, i| {
        path[i] = allocator.dupe(u8, seg) catch return error.OutOfMemory;
    }

    // Build encodings list
    const encodings = allocator.alloc(format.Encoding, 2) catch return error.OutOfMemory;
    encodings[0] = .rle; // Definition levels
    encodings[1] = .plain; // Values

    return ColumnChunkResult{
        .metadata = .{
            .type_ = .int96, // INT96 physical type
            .encodings = encodings,
            .path_in_schema = path,
            .codec = codec,
            .num_values = try safe.castTo(i64, page_result.num_values),
            .total_uncompressed_size = try safe.castTo(i64, pages.uncompressed_bytes),
            .total_compressed_size = try safe.castTo(i64, pages.compressed_bytes),
            .data_page_offset = start_offset,
            .index_page_offset = null,
            .dictionary_page_offset = null,
            .statistics = null, // INT96 statistics not typically needed
        },
        .file_offset = start_offset,
        .total_bytes = pages.compressed_bytes,
    };
}

test "write column chunk with statistics optional i64" {
    const allocator = std.testing.allocator;

    var aw: std.Io.Writer.Allocating = .init(allocator);
    defer aw.deinit();

    const values = [_]Optional(i64){
        .{ .value = 100 },
        .{ .null_value = {} },
        .{ .value = 50 },
        .{ .null_value = {} },
        .{ .value = 75 },
    };
    var result = try writeColumnChunkOptionalWithEncoding(
        i64,
        allocator,
        &aw.writer,
        &.{"nullable_stats_col"},
        &values,
        true, // is_optional
        4,
        .uncompressed,
        .{ .direct = .plain },
        null,
        true, // write_page_checksum
        null,
        .{ .order = .int64, .max_bound_len = null },
    );
    defer result.deinit(allocator);

    // Check that statistics are present
    try std.testing.expect(result.metadata.statistics != null);

    const stats = result.metadata.statistics.?;

    // Verify min_value is 50
    try std.testing.expect(stats.min_value != null);
    try std.testing.expectEqual(@as(i64, 50), std.mem.readInt(i64, stats.min_value.?[0..8], .little));

    // Verify max_value is 100
    try std.testing.expect(stats.max_value != null);
    try std.testing.expectEqual(@as(i64, 100), std.mem.readInt(i64, stats.max_value.?[0..8], .little));

    // Verify null_count is 2
    try std.testing.expect(stats.null_count != null);
    try std.testing.expectEqual(@as(i64, 2), stats.null_count.?);
}

test "write column chunk with statistics byte array" {
    const allocator = std.testing.allocator;

    var aw: std.Io.Writer.Allocating = .init(allocator);
    defer aw.deinit();

    const values = [_]Optional([]const u8){
        .{ .value = "banana" },
        .{ .value = "apple" },
        .{ .value = "cherry" },
    };
    var result = try writeColumnChunkOptionalWithEncoding(
        []const u8,
        allocator,
        &aw.writer,
        &.{"string_stats_col"},
        &values,
        false, // is_optional
        4,
        .uncompressed,
        .{ .direct = .plain },
        null,
        true, // write_page_checksum
        null,
        .{ .order = .bytes, .max_bound_len = null },
    );
    defer result.deinit(allocator);

    // Check that statistics are present
    try std.testing.expect(result.metadata.statistics != null);

    const stats = result.metadata.statistics.?;

    // Verify min_value is "apple" (lexicographically smallest)
    try std.testing.expect(stats.min_value != null);
    try std.testing.expectEqualStrings("apple", stats.min_value.?);

    // Verify max_value is "cherry" (lexicographically largest)
    try std.testing.expect(stats.max_value != null);
    try std.testing.expectEqualStrings("cherry", stats.max_value.?);

    // Verify null_count is 0
    try std.testing.expect(stats.null_count != null);
    try std.testing.expectEqual(@as(i64, 0), stats.null_count.?);
}

test "write nullable byte array column tracks null_count in statistics" {
    const allocator = std.testing.allocator;

    var aw: std.Io.Writer.Allocating = .init(allocator);
    defer aw.deinit();

    const values = [_]Optional([]const u8){
        .{ .value = "hello" },
        .null_value,
        .{ .value = "world" },
        .null_value,
        .null_value,
    };
    var result = try writeColumnChunkOptionalWithEncoding(
        []const u8,
        allocator,
        &aw.writer,
        &.{"nullable_col"},
        &values,
        true,
        4,
        .uncompressed,
        .{ .direct = .plain },
        null,
        false,
        null,
        .{ .order = .bytes, .max_bound_len = null },
    );
    defer result.deinit(allocator);

    try std.testing.expect(result.metadata.statistics != null);
    const stats = result.metadata.statistics.?;
    try std.testing.expect(stats.null_count != null);
    try std.testing.expectEqual(@as(i64, 3), stats.null_count.?);
}

test "compressed column tracks uncompressed vs compressed sizes separately" {
    if (!build_options.supports_snappy) return;
    const allocator = std.testing.allocator;

    var aw: std.Io.Writer.Allocating = .init(allocator);
    defer aw.deinit();

    const values = [_]Optional(i32){
        .{ .value = 1 },
        .{ .value = 2 },
        .{ .value = 3 },
        .{ .value = 4 },
        .{ .value = 5 },
        .{ .value = 6 },
        .{ .value = 7 },
        .{ .value = 8 },
    };
    var result = try writeColumnChunkOptionalWithEncoding(
        i32,
        allocator,
        &aw.writer,
        &.{"compressed_col"},
        &values,
        false,
        4,
        .snappy,
        .{ .direct = .plain },
        null,
        false,
        null,
        .{ .order = .int32, .max_bound_len = null },
    );
    defer result.deinit(allocator);

    try std.testing.expect(result.metadata.total_uncompressed_size > 0);
    try std.testing.expect(result.metadata.total_compressed_size > 0);
    // With compression, uncompressed and compressed sizes should differ
    // (for small data snappy may expand, but the sizes must still be tracked independently)
    try std.testing.expect(result.metadata.total_uncompressed_size != result.metadata.total_compressed_size);
}


test "byte array pages end once their values reach max_page_size bytes in PLAIN form" {
    const allocator = std.testing.allocator;

    // 40 values of 6 bytes (10 in PLAIN form), then 10 of 96 bytes (100), then nulls (0).
    var long_value: [96]u8 = undefined;
    @memset(&long_value, 'x');
    var values: [60]Optional([]const u8) = undefined;
    for (values[0..40]) |*v| v.* = .{ .value = "abcdef" };
    for (values[40..50]) |*v| v.* = .{ .value = &long_value };
    for (values[50..60]) |*v| v.* = .null_value;

    var aw: std.Io.Writer.Allocating = .init(allocator);
    defer aw.deinit();
    var pib = page_index_writer.PageIndexBuilder.init(allocator, .bytes);
    defer pib.deinit();
    var result = try writeColumnChunkOptionalWithEncoding([]const u8, allocator, &aw.writer, &.{"s"}, &values, true, 4, .uncompressed, .{ .direct = .plain }, 200, false, &pib, .{ .order = .bytes, .max_bound_len = null });
    defer result.deinit(allocator);

    // A page takes values until they reach 200 bytes: 20 short values twice, 2 long values
    // five times, then the nulls, which add no bytes.
    const want = [_]i64{ 20, 20, 2, 2, 2, 2, 2, 10 };
    try std.testing.expectEqual(want.len, pib.entries.items.len);
    var first_row: i64 = 0;
    for (pib.entries.items, want) |entry, rows| {
        try std.testing.expectEqual(first_row, entry.first_row_index);
        try std.testing.expectEqual(rows, entry.num_rows);
        first_row += rows;
    }
}

test "a page of a flat column ends at the most entries that the reader takes" {
    const allocator = std.testing.allocator;
    // Only the count of the values is read.
    const flags = try allocator.alloc(Optional(bool), max_page_entries + 1);
    defer allocator.free(flags);
    const unlimited: PageLimit = .{ .values = flags.len };
    try std.testing.expectEqual(max_page_entries, unlimited.pageEnd(bool, flags, 0));
    try std.testing.expectEqual(flags.len, unlimited.pageEnd(bool, flags, max_page_entries));
}
