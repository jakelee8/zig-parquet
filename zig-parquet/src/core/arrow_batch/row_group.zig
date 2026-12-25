//! Reads the columns of one row group as Arrow arrays.

const std = @import("std");
const format = @import("../format.zig");
const arrow = @import("../arrow.zig");
const types = @import("../types.zig");
const parquet_reader = @import("../parquet_reader.zig");
const leaf_decoder = @import("../leaf_decoder.zig");
const schema_tree = @import("../schema_tree.zig");
const parallel = @import("../parallel.zig");
const arrays_mod = @import("arrays.zig");
const treeSchema = @import("export.zig").treeSchema;

const Allocator = std.mem.Allocator;
const ArrowSchema = arrow.ArrowSchema;
const ArrowArray = arrow.ArrowArray;
const Node = schema_tree.Node;
const SeekableReader = parquet_reader.SeekableReader;
const ReaderError = types.ReaderError;
const NestedLeaf = arrays_mod.NestedLeaf;
const asErrorOf = arrays_mod.asErrorOf;
const leafToArrow = arrays_mod.leafToArrow;

/// Result of reading a row group as Arrow arrays.
pub const ReadResult = struct {
    arrays: []ArrowArray,
    schema: ArrowSchema,
    allocator: Allocator,

    pub fn deinit(self: *ReadResult) void {
        arrays_mod.freeArrays(self.allocator, self.arrays);
        self.schema.doRelease();
    }
};

/// Options of `readColumns` and `DynamicReader.readColumns`.
pub const RowGroupOptions = struct {
    /// Top-level columns to read, in this order; null reads all.
    columns: ?[]const usize = null,
    /// Decodes the columns, and the leaves of nested columns, as tasks of this `Io`, so an
    /// `Io` whose `async` uses threads (`std.Io.Threaded`) decodes them in parallel; see
    /// `parallel`. Then `allocator` and the source must allow concurrent use. Null decodes
    /// them one after another on the calling thread.
    io: ?std.Io = null,
    /// Largest decompressed page (default 128 MiB), dictionary (64 MiB) and decoded column
    /// (4 GiB) accepted; larger ones return `error.AllocationLimitExceeded`.
    limits: parquet_reader.AllocationLimits = .{},
    /// Page checksum validation. Null takes `DynamicReaderOptions.checksum` of the reader that
    /// is called; without a reader (`arrow_batch.readColumns`, `ArrowBatchReader.init`) it is
    /// none.
    checksum: ?parquet_reader.ChecksumOptions = null,
};

/// Reads the columns of row group `rg_index` as Arrow arrays: one ArrowArray per top-level
/// column read, and a schema whose children describe those columns in the same order.
/// `DynamicReader.readColumns` calls this with the reader's source and metadata.
pub fn readColumns(
    allocator: Allocator,
    source: SeekableReader,
    metadata: format.FileMetaData,
    rg_index: usize,
    options: RowGroupOptions,
) !ReadResult {
    if (rg_index >= metadata.row_groups.len) return error.InvalidArgument;
    const rg = &metadata.row_groups[rg_index];

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const columns = try schema_tree.buildSchemaTree(arena.allocator(), metadata.schema);
    const leaves = try format.leafColumns(arena.allocator(), metadata.schema);

    const col_indices = options.columns;
    const num_cols = if (col_indices) |ci| ci.len else columns.len;
    if (col_indices) |ci| for (ci) |c| if (c >= columns.len) return error.InvalidArgument;

    const arrays = try arrays_mod.allocArrays(allocator, num_cols);
    errdefer arrays_mod.freeArrays(allocator, arrays);

    const task: ColumnTask = .{
        .allocator = allocator,
        .source = source,
        .metadata = metadata,
        .leaves = leaves,
        .rg = rg,
        .columns = columns,
        .col_indices = col_indices,
        .arrays = arrays,
        .io = options.io,
        .decode = .{ .limits = options.limits, .checksum = options.checksum orelse .{} },
    };
    try parallel.forEach(options.io, allocator, num_cols, &task, ColumnTask.run);
    // The arrays become children of one struct, whose length must hold for each of them.
    for (arrays) |*a| if (a.length != rg.num_rows) return error.InvalidRowCount;

    var schema = try treeSchema(allocator, metadata.schema, columns, col_indices, false);
    errdefer schema.doRelease();

    return .{
        .arrays = arrays,
        .schema = schema,
        .allocator = allocator,
    };
}

/// Reads output column `i` of `readColumns` into `arrays[i]`.
const ColumnTask = struct {
    allocator: Allocator,
    source: SeekableReader,
    metadata: format.FileMetaData,
    leaves: []const format.ColumnInfo,
    rg: *const format.RowGroup,
    columns: []const Node,
    col_indices: ?[]const usize,
    arrays: []ArrowArray,
    io: ?std.Io,
    decode: leaf_decoder.Options,

    fn run(self: *const ColumnTask, i: usize) ReaderError!void {
        const column = &self.columns[if (self.col_indices) |ci| ci[i] else i];
        self.arrays[i] = if (column.kind == .leaf)
            try readColumnAsArrow(self.allocator, self.source, self.leaves, self.rg, column.physical_start, self.decode)
        else
            try readNestedColumn(self.allocator, self.source, self.metadata.schema, self.leaves, self.rg, column, self.io, self.decode);
    }
};

/// Reads a list, map or struct column: decodes its leaf columns with levels and assembles
/// the Arrow array from the levels (see `LevelInfo`).
fn readNestedColumn(
    allocator: Allocator,
    source: SeekableReader,
    schema: []const format.SchemaElement,
    leaf_columns: []const format.ColumnInfo,
    rg: *const format.RowGroup,
    node: *const Node,
    io: ?std.Io,
    decode: leaf_decoder.Options,
) ReaderError!ArrowArray {
    if (node.physical_count == 0) return error.InvalidSchema;
    if (node.physical_start + node.physical_count > rg.columns.len) return error.InvalidArgument;
    const leaves = try allocator.alloc(NestedLeaf, node.physical_count);
    defer allocator.free(leaves);
    const decoded = try allocator.alloc(bool, node.physical_count);
    defer allocator.free(decoded);
    @memset(decoded, false);
    defer for (leaves, decoded) |*l, d| if (d) l.leaf.deinit(allocator);
    const slot_levels = try allocator.alloc(u32, node.physical_count);
    defer allocator.free(slot_levels);
    arrays_mod.slotLevels(node, node.physical_start, slot_levels);
    const task: NestedLeafTask = .{
        .allocator = allocator,
        .source = source,
        .leaf_columns = leaf_columns,
        .rg = rg,
        .first = node.physical_start,
        .slot_levels = slot_levels,
        .leaves = leaves,
        .decoded = decoded,
        .decode = decode,
    };
    parallel.forEach(io, allocator, leaves.len, &task, NestedLeafTask.run) catch |e| return asErrorOf(ReaderError, e);
    return arrays_mod.assembleNode(allocator, schema, node, leaves, node.physical_start);
}

/// Decodes leaf `first + k` of a nested column, with levels, into `leaves[k]`.
const NestedLeafTask = struct {
    allocator: Allocator,
    source: SeekableReader,
    leaf_columns: []const format.ColumnInfo,
    rg: *const format.RowGroup,
    first: usize,
    slot_levels: []const u32,
    leaves: []NestedLeaf,
    decoded: []bool,
    decode: leaf_decoder.Options,

    fn run(self: *const NestedLeafTask, k: usize) ReaderError!void {
        const col_idx = self.first + k;
        const l = &self.leaves[k];
        var options = self.decode;
        options.keep_levels = true;
        options.slot_level = self.slot_levels[k];
        l.leaf = try decodeColumn(self.allocator, self.source, self.leaf_columns, self.rg, col_idx, options);
        const info = self.leaf_columns[col_idx];
        l.entries = arrays_mod.levelCount(&l.leaf);
        l.max_def = info.max_def_level;
        l.max_rep = info.max_rep_level;
        self.decoded[k] = true;
    }
};

/// Reads and decodes the chunk of leaf column `col_idx`, which is in `rg.columns`.
fn decodeColumn(
    allocator: Allocator,
    source: SeekableReader,
    leaf_columns: []const format.ColumnInfo,
    rg: *const format.RowGroup,
    col_idx: usize,
    options: leaf_decoder.Options,
) ReaderError!leaf_decoder.Leaf {
    const chunk = &rg.columns[col_idx];
    const meta = chunk.meta_data orelse return error.InvalidArgument;
    const page_data = try parquet_reader.readColumnChunkData(allocator, source, chunk);
    defer allocator.free(page_data);
    if (col_idx >= leaf_columns.len) return error.InvalidArgument;
    return leaf_decoder.decodeLeaf(allocator, page_data, meta, leaf_columns[col_idx], options) catch |e|
        return asErrorOf(ReaderError, e);
}

/// Decodes a leaf column chunk into an ArrowArray with one entry per level entry, null where
/// the definition level is below the maximum. For flat columns the entries are rows.
fn readColumnAsArrow(
    allocator: Allocator,
    source: SeekableReader,
    leaf_columns: []const format.ColumnInfo,
    rg: *const format.RowGroup,
    col_idx: usize,
    decode: leaf_decoder.Options,
) ReaderError!ArrowArray {
    if (col_idx >= rg.columns.len) return error.InvalidArgument;
    const leaf = try decodeColumn(allocator, source, leaf_columns, rg, col_idx, decode);
    return leafToArrow(allocator, leaf.buffers, leaf_columns[col_idx].element);
}

/// Decodes a flat column chunk (see `leaf_decoder.isFlat`) directly into an ArrowArray.
pub fn decodeFlatChunk(
    allocator: Allocator,
    page_data: []const u8,
    meta: format.ColumnMetaData,
    column_info: format.ColumnInfo,
) ReaderError!ArrowArray {
    const bufs = try leaf_decoder.decodeChunk(allocator, page_data, meta, column_info);
    return leafToArrow(allocator, bufs, column_info.element);
}
