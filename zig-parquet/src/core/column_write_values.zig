//! Writes one leaf column chunk of a nested column from values and levels.
//!
//! `writeLeafChunk` takes the non-null values of the chunk's entries as one typed slice. An
//! entry holds a value when its definition level equals the maximum; the values are in entry
//! order. `LeafEntries` collects the values and levels in that form.
//!
//! The chunk is split into data pages of about `max_page_size` bytes of encoded values. A
//! page ends only before an entry with repetition level 0, so every page starts at a row;
//! page indexes and the readers require this. A row that alone exceeds the size starts a
//! page of its own. No page has more than `max_page_entries` entries, the most that the reader
//! takes, so a row with more is refused. With `page_index`, one entry per data page is
//! recorded: its location, first row, row count, min, max and null count. A dictionary, when
//! used, is built once for the chunk and written as one dictionary page before the data pages.

const std = @import("std");
const safe = @import("safe.zig");
const format = @import("format.zig");
const thrift = @import("thrift/mod.zig");
const page_writer = @import("page_writer.zig");
const compress = @import("compress/mod.zig");
const rle_encoder = @import("encoding/rle_encoder.zig");
const statistics = @import("statistics.zig");
const page_index_writer = @import("page_index_writer.zig");
const column_writer = @import("column_writer.zig");
const max_page_entries = @import("leaf_decoder.zig").max_page_entries;

const Allocator = std.mem.Allocator;
const ChunkBounds = column_writer.ChunkBounds;
const ValueEncoding = page_writer.ValueEncoding;
pub const ColumnWriteError = column_writer.ColumnWriteError;
pub const ColumnChunkResult = column_writer.ColumnChunkResult;

/// The entries of one leaf column of a list, struct, map or nested column: definition and
/// repetition levels, and the non-null values in entry order.
pub fn LeafEntries(comptime T: type) type {
    return struct {
        values: std.ArrayListUnmanaged(T) = .empty,
        def: std.ArrayListUnmanaged(u32) = .empty,
        rep: std.ArrayListUnmanaged(u32) = .empty,

        pub fn deinit(self: *@This(), allocator: Allocator) void {
            self.values.deinit(allocator);
            self.def.deinit(allocator);
            self.rep.deinit(allocator);
        }

        /// Appends an entry. `value` is null for an entry below the maximum definition level.
        pub fn append(self: *@This(), allocator: Allocator, def: u32, rep: u32, value: ?T) error{OutOfMemory}!void {
            try self.def.append(allocator, def);
            try self.rep.append(allocator, rep);
            if (value) |v| try self.values.append(allocator, v);
        }
    };
}

/// Encoding options for nested column writing.
pub const NestedEncodingOpts = struct {
    /// A leaf of a type without a dictionary takes `.direct` only.
    values: ValueEncoding = .{ .direct = .plain },
    /// Target size of a data page's encoded values, in bytes. With null, only
    /// `max_page_entries` ends a page.
    max_page_size: ?usize = null,
    write_page_checksum: bool = true,
    /// Receives one entry per data page.
    page_index: ?*page_index_writer.PageIndexBuilder = null,
};

/// Definition and repetition levels of a chunk's entries, one of each per entry. `rep` is
/// not read when `max_rep` is 0.
pub const Levels = struct {
    def: []const u32,
    rep: []const u32,
    max_def: u8,
    max_rep: u8,
};

/// The physical type of a leaf column, without INT96.
pub const Kind = enum { int32, int64, float, double, boolean, byte_array, fixed_len_byte_array };

/// The element type of a column of `kind`.
pub fn Elem(comptime kind: Kind) type {
    return page_writer.Elem(physicalType(kind));
}

/// The kind of a column whose values have Zig type `T`. `[]const u8` is a BYTE_ARRAY column.
pub fn kindOf(comptime T: type) Kind {
    return switch (T) {
        i32 => .int32,
        i64 => .int64,
        f32 => .float,
        f64 => .double,
        bool => .boolean,
        []const u8 => .byte_array,
        else => @compileError("Unsupported column type: " ++ @typeName(T)),
    };
}

/// Write a column chunk of `kind` from levels and the non-null values of its entries.
///
/// Entry `i` holds a value when `levels.def[i] == levels.max_def`; `values` holds those values
/// in entry order. Returns `error.WriteError` when the levels are inconsistent: a level above
/// its maximum, repetition levels of another length than the definition levels, a first
/// entry that does not start a row, or a value count that differs from the number of entries
/// at the maximum definition level. Returns `error.ValueTooLarge` for a row of more than
/// `max_page_entries` entries.
pub fn writeLeafChunk(
    comptime kind: Kind,
    allocator: Allocator,
    output: *std.Io.Writer,
    path_in_schema: []const []const u8,
    values: []const Elem(kind),
    levels: Levels,
    start_offset: i64,
    codec: format.CompressionCodec,
    bounds: ChunkBounds,
    opts: NestedEncodingOpts,
) ColumnWriteError!ColumnChunkResult {
    var present: usize = 0;
    for (levels.def) |d| {
        if (d > levels.max_def) return error.WriteError;
        if (d == levels.max_def) present += 1;
    }
    if (present != values.len) return error.WriteError;
    if (levels.max_rep > 0) {
        if (levels.rep.len != levels.def.len) return error.WriteError;
        if (levels.rep.len > 0 and levels.rep[0] != 0) return error.WriteError;
        var row_start: usize = 0;
        for (levels.rep, 0..) |r, i| {
            if (r > levels.max_rep) return error.WriteError;
            if (r == 0) row_start = i;
            if (i - row_start >= max_page_entries) return error.ValueTooLarge;
        }
    }

    const chunk: Chunk(kind) = .{
        .allocator = allocator,
        .output = output,
        .path_in_schema = path_in_schema,
        .vals = values,
        .levels = levels,
        .start_offset = start_offset,
        .codec = codec,
        .bounds = bounds,
        .opts = opts,
    };
    return chunk.write();
}

fn physicalType(comptime kind: Kind) format.PhysicalType {
    return switch (kind) {
        .int32 => .int32,
        .int64 => .int64,
        .float => .float,
        .double => .double,
        .boolean => .boolean,
        .byte_array => .byte_array,
        .fixed_len_byte_array => .fixed_len_byte_array,
    };
}

/// Size of a PLAIN-encoded value in bits; used to size pages.
fn plainBits(comptime kind: Kind, x: Elem(kind)) u64 {
    return switch (kind) {
        .boolean => 1,
        .byte_array => 8 * (4 + @as(u64, x.len)),
        .fixed_len_byte_array => 8 * @as(u64, x.len),
        else => @bitSizeOf(Elem(kind)),
    };
}

/// Dictionary of a chunk's non-null values.
fn Dictionary(comptime kind: Kind) type {
    return struct {
        /// Index of each non-null value.
        indices: []u32,
        /// PLAIN-encoded dictionary entries.
        page: []u8,
        count: usize,
        bit_width: u5,

        fn deinit(self: *@This(), allocator: Allocator) void {
            allocator.free(self.indices);
            allocator.free(self.page);
        }

        /// Builds the dictionary, or returns null when it exceeds a limit of `limits`.
        fn build(allocator: Allocator, vals: []const Elem(kind), limits: ValueEncoding.Dictionary) ColumnWriteError!?@This() {
            var dict = try column_writer.DictBuilder(Elem(kind)).init(allocator, vals.len);
            defer dict.deinit(allocator);
            for (vals, 0..) |v, i| {
                if (!try dict.add(allocator, v, limits.size_limit)) return null;
                if (dict.exceedsCardinality(limits.cardinality_threshold, i)) return null;
            }

            const n = dict.entries.items.len;
            const bit_width: u5 = if (n <= 1) 0 else try safe.castTo(u5, std.math.log2_int(usize, n - 1) + 1);
            const page = try page_writer.encodeValues(comptime physicalType(kind), allocator, dict.entries.items, 0, .plain);
            errdefer allocator.free(page);
            return .{
                .indices = try dict.indices.toOwnedSlice(allocator),
                .page = page,
                .count = n,
                .bit_width = bit_width,
            };
        }
    };
}

/// Writes compressed pages and counts the bytes written.
const PageOutput = struct {
    allocator: Allocator,
    output: *std.Io.Writer,
    codec: format.CompressionCodec,
    write_page_checksum: bool,
    compressed_bytes: usize = 0,
    uncompressed_bytes: usize = 0,

    const Page = union(enum) {
        data: struct { num_values: usize, encoding: format.Encoding },
        dictionary: usize,
    };

    /// Compresses and writes one page. Returns its size in the file, header included.
    fn write(self: *PageOutput, data: []const u8, page: Page) ColumnWriteError!usize {
        const compressed: []const u8 = if (self.codec == .uncompressed)
            data
        else
            compress.compress(self.allocator, data, self.codec) catch |err| return switch (err) {
                error.UnsupportedCompression => error.UnsupportedCompression,
                error.OutOfMemory => error.OutOfMemory,
                else => error.CompressionError,
            };
        defer if (self.codec != .uncompressed) self.allocator.free(compressed);

        const header: format.PageHeader = .{
            .type_ = switch (page) {
                .data => .data_page,
                .dictionary => .dictionary_page,
            },
            .uncompressed_page_size = try safe.castTo(i32, data.len),
            .compressed_page_size = try safe.castTo(i32, compressed.len),
            .crc = if (self.write_page_checksum) column_writer.computePageCrc(compressed) else null,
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
        self.output.writeAll(compressed) catch return error.WriteError;

        const page_bytes = std.math.add(usize, header_bytes.len, compressed.len) catch return error.IntegerOverflow;
        self.compressed_bytes = std.math.add(usize, self.compressed_bytes, page_bytes) catch return error.IntegerOverflow;
        const uncompressed = std.math.add(usize, header_bytes.len, data.len) catch return error.IntegerOverflow;
        self.uncompressed_bytes = std.math.add(usize, self.uncompressed_bytes, uncompressed) catch return error.IntegerOverflow;
        return page_bytes;
    }
};

/// Repetition levels, definition levels and `value_bytes` of entries `[e0, e1)`, as a data
/// page v1 body.
fn pageBody(allocator: Allocator, levels: Levels, e0: usize, e1: usize, value_bytes: []const []const u8) ColumnWriteError![]u8 {
    const rep: []const u8 = if (levels.max_rep > 0)
        try rle_encoder.encodeLevelsWithLength(allocator, levels.rep[e0..e1], levels.max_rep)
    else
        &.{};
    defer if (levels.max_rep > 0) allocator.free(rep);
    const def: []const u8 = if (levels.max_def > 0)
        try rle_encoder.encodeLevelsWithLength(allocator, levels.def[e0..e1], levels.max_def)
    else
        &.{};
    defer if (levels.max_def > 0) allocator.free(def);

    var len = rep.len + def.len;
    for (value_bytes) |part| len += part.len;
    const body = try allocator.alloc(u8, len);
    var at: usize = 0;
    for ([_][]const u8{ rep, def }) |part| {
        @memcpy(body[at..][0..part.len], part);
        at += part.len;
    }
    for (value_bytes) |part| {
        @memcpy(body[at..][0..part.len], part);
        at += part.len;
    }
    return body;
}

/// One column chunk being written.
fn Chunk(comptime kind: Kind) type {
    return struct {
        allocator: Allocator,
        output: *std.Io.Writer,
        path_in_schema: []const []const u8,
        /// The non-null values, one per entry at the maximum definition level.
        vals: []const Elem(kind),
        levels: Levels,
        start_offset: i64,
        codec: format.CompressionCodec,
        bounds: ChunkBounds,
        opts: NestedEncodingOpts,

        fn write(self: *const @This()) ColumnWriteError!ColumnChunkResult {
            const allocator = self.allocator;
            const num_entries = self.levels.def.len;
            const vals = self.vals;

            var fixed_len: usize = 0;
            if (comptime kind == .fixed_len_byte_array) if (vals.len > 0) {
                fixed_len = vals[0].len;
                if (fixed_len == 0) return error.InvalidFixedLength;
            };

            var dict: ?Dictionary(kind) = null;
            defer if (dict) |*d| d.deinit(allocator);
            const value_encoding: format.Encoding = switch (self.opts.values) {
                .direct => |encoding| encoding,
                .dictionary => |limits| chosen: {
                    if (comptime !page_writer.hasDictionary(physicalType(kind))) return error.UnsupportedEncoding;
                    if (vals.len > 0) dict = try Dictionary(kind).build(allocator, vals, limits);
                    break :chosen if (dict != null) .rle_dictionary else limits.fallback;
                },
            };

            var out: PageOutput = .{
                .allocator = allocator,
                .output = self.output,
                .codec = self.codec,
                .write_page_checksum = self.opts.write_page_checksum,
            };
            if (dict) |d| _ = try out.write(d.page, .{ .dictionary = d.count });
            const data_page_offset = self.start_offset + try safe.castTo(i64, out.compressed_bytes);

            var chunk_stats: statistics.StatisticsBuilder(Elem(kind)) = .init(self.bounds.order);

            // Pages are cut before a row once the page's values reach this many bits, before a
            // row that alone exceeds it, and, for the levels of entries without a value, at
            // this many entries. No row has more than `max_page_entries` entries.
            const limit_bits: u64 = if (self.opts.max_page_size) |m| @as(u64, m) *| 8 else std.math.maxInt(u64);

            var e0: usize = 0;
            var v0: usize = 0;
            var first_row: i64 = 0;
            while (true) {
                // Extend the page row by row.
                var e = e0;
                var v = v0;
                var rows: i64 = 0;
                var bits: u64 = 0;
                while (e < num_entries) {
                    var row_end = e;
                    var row_values_end = v;
                    var row_bits: u64 = 0;
                    while (true) {
                        if (self.levels.def[row_end] == self.levels.max_def) {
                            row_bits +|= if (dict) |d| @max(d.bit_width, 1) else plainBits(kind, vals[row_values_end]);
                            row_values_end += 1;
                        }
                        row_end += 1;
                        if (row_end == num_entries or self.levels.max_rep == 0 or self.levels.rep[row_end] == 0) break;
                    }
                    if (e > e0 and (bits >= limit_bits or row_bits > limit_bits or e - e0 >= limit_bits or row_end - e0 > max_page_entries)) break;
                    bits +|= row_bits;
                    e = row_end;
                    v = row_values_end;
                    rows += 1;
                }

                const page_vals = vals[v0..v];
                var value_bytes: []u8 = undefined;
                var bit_width_byte: [1]u8 = undefined;
                if (dict) |d| {
                    bit_width_byte[0] = d.bit_width;
                    value_bytes = rle_encoder.encode(allocator, d.indices[v0..v], d.bit_width) catch return error.OutOfMemory;
                } else {
                    value_bytes = try page_writer.encodeValues(comptime physicalType(kind), allocator, page_vals, fixed_len, value_encoding);
                }
                defer allocator.free(value_bytes);
                const parts: []const []const u8 = if (dict != null) &.{ &bit_width_byte, value_bytes } else &.{value_bytes};
                const body = try pageBody(allocator, self.levels, e0, e, parts);
                defer allocator.free(body);

                const page_offset = self.start_offset + try safe.castTo(i64, out.compressed_bytes);
                const page_bytes = try out.write(body, .{ .data = .{ .num_values = e - e0, .encoding = value_encoding } });

                var page_stats: statistics.StatisticsBuilder(Elem(kind)) = .init(self.bounds.order);
                page_stats.update(page_vals);
                page_stats.addNulls(try safe.castTo(i64, (e - e0) - page_vals.len));
                try column_writer.recordPage(Elem(kind), &chunk_stats, page_stats, self.opts.page_index, page_offset, page_bytes, first_row, rows);

                first_row = std.math.add(i64, first_row, rows) catch return error.IntegerOverflow;
                e0 = e;
                v0 = v;
                if (e0 >= num_entries) break;
            }

            const path = try column_writer.dupePath(allocator, self.path_in_schema);
            errdefer column_writer.freePath(allocator, path);
            const encodings = if (dict != null)
                try allocator.dupe(format.Encoding, &.{ .plain, .rle, .rle_dictionary })
            else
                try allocator.dupe(format.Encoding, &.{ .rle, value_encoding });
            errdefer allocator.free(encodings);

            return .{
                .metadata = .{
                    .type_ = physicalType(kind),
                    .encodings = encodings,
                    .path_in_schema = path,
                    .codec = self.codec,
                    .num_values = try safe.castTo(i64, num_entries),
                    .total_uncompressed_size = try safe.castTo(i64, out.uncompressed_bytes),
                    .total_compressed_size = try safe.castTo(i64, out.compressed_bytes),
                    .data_page_offset = data_page_offset,
                    .index_page_offset = null,
                    .dictionary_page_offset = if (dict != null) self.start_offset else null,
                    .statistics = chunk_stats.build(allocator, self.bounds.max_bound_len) catch return error.OutOfMemory,
                },
                .file_offset = self.start_offset,
                .total_bytes = out.compressed_bytes,
            };
        }
    };
}

test "a page of a nested column ends at the most entries that the reader takes" {
    const allocator = std.testing.allocator;
    // Null or empty lists, so there are no values. One slice serves as both levels.
    const zeros = try allocator.alloc(u32, max_page_entries + 1);
    defer allocator.free(zeros);
    @memset(zeros, 0);
    var pages = page_index_writer.PageIndexBuilder.init(allocator, .int32);
    defer pages.deinit();
    var discard: std.Io.Writer.Discarding = .init(&.{});
    const bounds: ChunkBounds = .{ .order = .int32, .max_bound_len = null };
    const opts: NestedEncodingOpts = .{ .page_index = &pages };
    var two_pages = try writeLeafChunk(.int32, allocator, &discard.writer, &.{"l"}, &.{}, .{ .def = zeros, .rep = zeros, .max_def = 3, .max_rep = 1 }, 4, .uncompressed, bounds, opts);
    defer two_pages.deinit(allocator);
    try std.testing.expectEqual(2, pages.entries.items.len);
    try std.testing.expectEqual(@as(i64, max_page_entries), pages.entries.items[0].num_rows);
    try std.testing.expectEqual(1, pages.entries.items[1].num_rows);

    // One row of all entries: a page takes the most entries, and not one more.
    const one_row = zeros;
    @memset(one_row[1..], 1);
    const written = discard.fullCount();
    try std.testing.expectError(error.ValueTooLarge, writeLeafChunk(.int32, allocator, &discard.writer, &.{"l"}, &.{}, .{ .def = one_row, .rep = one_row, .max_def = 3, .max_rep = 1 }, 4, .uncompressed, bounds, .{}));
    try std.testing.expectEqual(written, discard.fullCount());
    const most = one_row[0..max_page_entries];
    var one_page = try writeLeafChunk(.int32, allocator, &discard.writer, &.{"l"}, &.{}, .{ .def = most, .rep = most, .max_def = 3, .max_rep = 1 }, 4, .uncompressed, bounds, .{});
    defer one_page.deinit(allocator);
}
