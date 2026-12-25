//! Reads a file as Arrow batches that span row groups.

const std = @import("std");
const safe = @import("../safe.zig");
const format = @import("../format.zig");
const arrow = @import("../arrow.zig");
const types = @import("../types.zig");
const parquet_reader = @import("../parquet_reader.zig");
const leaf_decoder = @import("../leaf_decoder.zig");
const schema_tree = @import("../schema_tree.zig");
const parallel = @import("../parallel.zig");
const arrays_mod = @import("arrays.zig");
const treeSchema = @import("export.zig").treeSchema;
const ReadResult = @import("row_group.zig").ReadResult;

const Allocator = std.mem.Allocator;
const ArrowSchema = arrow.ArrowSchema;
const ArrowArray = arrow.ArrowArray;
const Node = schema_tree.Node;
const SeekableReader = parquet_reader.SeekableReader;
const ReaderError = types.ReaderError;
const NestedLeaf = arrays_mod.NestedLeaf;
const asErrorOf = arrays_mod.asErrorOf;

pub const BatchOptions = struct {
    /// Top-level columns to read, in this order; null reads all.
    columns: ?[]const usize = null,
    /// Row groups to read, in this order; null reads all.
    row_groups: ?[]const usize = null,
    /// Rows per batch. Batches span row groups; only the last batch can have fewer rows.
    /// Null returns one batch per row group.
    batch_rows: ?usize = 65536,
    /// Read BYTE_ARRAY columns as Arrow large_string / large_binary (formats "U" and "Z",
    /// i64 offsets). With i32 offsets, a batch whose column holds more than 2^31 - 1 bytes
    /// of byte-array data returns `error.IntegerOverflow`.
    large_offsets: bool = false,
    /// Decodes each batch's leaf columns, and assembles its columns, as tasks of this `Io`,
    /// so an `Io` whose `async` uses threads (`std.Io.Threaded`) does them in parallel; see
    /// `parallel`. Then the allocator and the source must allow concurrent use. Null does
    /// them one after another on the calling thread.
    io: ?std.Io = null,
    /// Row groups to decode ahead of the batches, as tasks of `io` (required when this is
    /// above 0). Each such row group is decoded whole and cut into the pieces the batches
    /// take, while the caller consumes earlier batches; see `ArrowBatchReader`. 0 decodes
    /// pages as batches need them.
    read_ahead: usize = 0,
    /// Largest decompressed page (default 128 MiB), dictionary (64 MiB) and decoded entries
    /// held for a column (4 GiB) accepted; larger ones return `error.AllocationLimitExceeded`.
    /// `batch_rows` bounds the entries held: those of one batch and one page. With it null, or
    /// with `read_ahead`, whole row groups are held.
    limits: parquet_reader.AllocationLimits = .{},
    /// Page checksum validation. Null takes `DynamicReaderOptions.checksum` of the reader that
    /// is called; without a reader (`arrow_batch.readColumns`, `ArrowBatchReader.init`) it is
    /// none.
    checksum: ?parquet_reader.ChecksumOptions = null,
};

/// Reads a file's columns as Arrow arrays, `batch_rows` rows at a time. A batch takes rows
/// from as many row groups as it needs.
///
/// With `read_ahead` 0, pages of the selected columns are read from the source and decoded
/// as batches need them; a page's entries past the end of a batch are kept for the next one.
/// Memory held between calls, per leaf column: one compressed page plus up to 1 KiB after it
/// (the start of the next page header), the dictionary, at most one page of decoded entries,
/// and buffers with room for the next batch's entries.
///
/// With `read_ahead` k above 0, the selected columns of a row group are decoded whole, as
/// one task of `io` per row group, and k row groups are decoded ahead of the one the batches
/// take rows from. Memory held between calls: the decoded entries of up to k + 1 row groups.
/// An error in a row group is returned by the first batch that takes rows from it.
///
/// After `next` returns an error, later calls return `error.InvalidState`; call `deinit`.
pub const ArrowBatchReader = struct {
    allocator: Allocator,
    source: SeekableReader,
    metadata: format.FileMetaData,
    /// Holds the schema tree and the column and row group lists.
    arena: std.heap.ArenaAllocator,
    tree: []const Node,
    columns: []const usize,
    row_groups: []const usize,
    batch_rows: ?usize,
    /// What the options ask of each leaf's decoding.
    decode: leaf_decoder.Options,
    io: ?std.Io,
    /// Levels of the selected columns' leaves, in column order.
    leaf_info: []const LeafInfo,
    /// Position in `row_groups` of the next row group to open.
    next_rg: usize = 0,
    /// Rows of the open row group not yet returned.
    rows_left: usize = 0,
    /// While a row group is open: a cursor per leaf of `leaf_info`.
    cursors: []leaf_decoder.ColumnCursor = &.{},

    /// With `read_ahead`: row groups being decoded, in `row_groups` order.
    read_ahead: usize,
    pending: std.ArrayList(std.Io.Future(ReaderError!Decoded)) = .empty,
    /// With `read_ahead`: the decoded row group the batches take rows from.
    current: ?Decoded = null,
    /// With `read_ahead`: rows a batch holds when row group `next_rg` starts.
    next_fill: usize = 0,
    /// Set when `next` returns an error; later calls return `error.InvalidState`.
    failed: bool = false,

    const LeafInfo = struct {
        column: format.ColumnInfo,
        /// Whether the leaf is part of a list, map or struct column, which needs its levels.
        nested: bool,
        /// `leaf_decoder.Options.slot_level` of the leaf (see `slotLevels`).
        slot_level: u32,
    };

    /// A row group decoded by `RowGroupJob`, cut into the pieces batches take.
    const Decoded = struct {
        allocator: Allocator,
        /// Rows of each piece.
        piece_rows: []usize,
        /// Piece `p` of leaf `k` is `pieces[k][p]`.
        pieces: [][]leaf_decoder.Leaf,
        /// The arrays of the pieces that are whole batches, assembled by the task; their
        /// leaves in `pieces` were moved out.
        batches: []?[]ArrowArray,
        /// Pieces before this one have been taken by batches.
        next_piece: usize = 0,

        fn deinit(self: *Decoded) void {
            for (self.next_piece..self.piece_rows.len) |p| {
                if (self.batches[p]) |arrays| {
                    arrays_mod.freeArrays(self.allocator, arrays);
                } else {
                    for (self.pieces) |leaf_pieces| leaf_pieces[p].deinit(self.allocator);
                }
            }
            self.allocator.free(self.batches);
            for (self.pieces) |leaf_pieces| self.allocator.free(leaf_pieces);
            self.allocator.free(self.pieces);
            self.allocator.free(self.piece_rows);
        }
    };

    pub fn init(allocator: Allocator, source: SeekableReader, metadata: format.FileMetaData, options: BatchOptions) !ArrowBatchReader {
        if (options.batch_rows == 0) return error.InvalidArgument;
        if (options.read_ahead > 0 and options.io == null) return error.InvalidArgument;
        var arena = std.heap.ArenaAllocator.init(allocator);
        errdefer arena.deinit();
        const a = arena.allocator();
        const tree = try schema_tree.buildSchemaTree(a, metadata.schema);

        const columns = try selection(a, options.columns, tree.len);
        const row_groups = try selection(a, options.row_groups, metadata.row_groups.len);

        var leaf_count: usize = 0;
        for (columns) |c| leaf_count += tree[c].physical_count;
        const leaf_info = try a.alloc(LeafInfo, leaf_count);
        const leaves = try format.leafColumns(a, metadata.schema);
        var k: usize = 0;
        for (columns) |c| {
            const node = &tree[c];
            if (node.physical_count == 0) return error.InvalidSchema;
            const slot_levels = try a.alloc(u32, node.physical_count);
            arrays_mod.slotLevels(node, node.physical_start, slot_levels);
            for (0..node.physical_count) |j| {
                const col_idx = node.physical_start + j;
                if (col_idx >= leaves.len) return error.InvalidSchema;
                leaf_info[k] = .{
                    .column = leaves[col_idx],
                    .nested = node.kind != .leaf,
                    .slot_level = slot_levels[j],
                };
                k += 1;
            }
        }

        return .{
            .allocator = allocator,
            .source = source,
            .metadata = metadata,
            .arena = arena,
            .tree = tree,
            .columns = columns,
            .row_groups = row_groups,
            .batch_rows = options.batch_rows,
            .decode = .{
                .large_offsets = options.large_offsets,
                .limits = options.limits,
                .checksum = options.checksum orelse .{},
            },
            .io = options.io,
            // Without columns there is nothing to decode ahead, and no data that bounds the
            // number of batches: they are made one at a time.
            .read_ahead = if (leaf_count == 0) 0 else options.read_ahead,
            .leaf_info = leaf_info,
        };
    }

    /// A copy of `chosen`, whose entries are below `count`; all of `0 .. count` when null.
    fn selection(arena: Allocator, chosen: ?[]const usize, count: usize) ![]const usize {
        const out = if (chosen) |c| try arena.dupe(usize, c) else blk: {
            const all = try arena.alloc(usize, count);
            for (all, 0..) |*n, i| n.* = i;
            break :blk all;
        };
        for (out) |n| if (n >= count) return error.InvalidArgument;
        return out;
    }

    pub fn deinit(self: *ArrowBatchReader) void {
        self.closeRowGroup();
        for (self.pending.items) |*f| {
            var d = f.cancel(self.io.?) catch continue;
            d.deinit();
        }
        self.pending.deinit(self.allocator);
        if (self.current) |*d| d.deinit();
        self.arena.deinit();
    }

    /// The schema of the batches: a struct whose children are the selected columns.
    pub fn schema(self: *const ArrowBatchReader) !ArrowSchema {
        return treeSchema(self.allocator, self.metadata.schema, self.tree, self.columns, self.decode.large_offsets);
    }

    /// The next batch, or null after the last row group.
    pub fn next(self: *ArrowBatchReader) !?ReadResult {
        // After an error the cursors and decoded row groups are in an undefined state.
        if (self.failed) return error.InvalidState;
        errdefer self.failed = true;
        const allocator = self.allocator;
        if (self.read_ahead > 0) {
            // A batch the row group's task assembled.
            if (!try self.advanceCurrent()) return null;
            const c = &self.current.?;
            if (c.batches[c.next_piece]) |arrays| {
                c.batches[c.next_piece] = null;
                c.next_piece += 1;
                return try self.result(arrays);
            }
        }
        // Decoded rows of each leaf, one piece per row group the batch takes rows from.
        const parts = try allocParts(allocator, self.leaf_info.len);
        defer freeParts(allocator, parts);

        const rows = if (self.read_ahead > 0) try self.takeDecoded(parts) else try self.decodePieces(parts);
        if (rows == 0) return null;

        const assembly: Assembly = .{
            .allocator = allocator,
            .schema = self.metadata.schema,
            .tree = self.tree,
            .columns = self.columns,
            .leaf_info = self.leaf_info,
            .io = self.io,
        };
        return try self.result(try assembly.arrays(parts, rows));
    }

    /// The batch of `arrays`, which are freed on error.
    fn result(self: *const ArrowBatchReader, arrays: []ArrowArray) !ReadResult {
        errdefer arrays_mod.freeArrays(self.allocator, arrays);
        return .{ .arrays = arrays, .schema = try self.schema(), .allocator = self.allocator };
    }

    /// An empty list of pieces for each of `n` leaves.
    fn allocParts(allocator: Allocator, n: usize) ![]std.ArrayList(leaf_decoder.Leaf) {
        const parts = try allocator.alloc(std.ArrayList(leaf_decoder.Leaf), n);
        @memset(parts, .empty);
        return parts;
    }

    fn freeParts(allocator: Allocator, parts: []std.ArrayList(leaf_decoder.Leaf)) void {
        for (parts) |*p| {
            freeLeaves(allocator, p.items);
            p.deinit(allocator);
        }
        allocator.free(parts);
    }

    fn freeLeaves(allocator: Allocator, leaves: []leaf_decoder.Leaf) void {
        for (leaves) |*l| l.deinit(allocator);
    }

    /// With `read_ahead`: makes `current` a decoded row group with pieces not yet taken,
    /// waiting for its task. Returns false after the last row group.
    fn advanceCurrent(self: *ArrowBatchReader) !bool {
        while (true) {
            if (self.current) |*c| {
                if (c.next_piece < c.piece_rows.len) return true;
                c.deinit();
                self.current = null;
            }
            try self.startDecoding();
            if (self.pending.items.len == 0) return false;
            var future = self.pending.orderedRemove(0);
            self.current = try future.await(self.io.?);
        }
    }

    /// Decodes the rows of the next batch from the open row group's cursors, opening row
    /// groups as needed, and appends them to `parts`. Returns the number of rows.
    fn decodePieces(self: *ArrowBatchReader, parts: []std.ArrayList(leaf_decoder.Leaf)) !usize {
        var rows: usize = 0;
        while (true) {
            if (self.batch_rows) |b| if (rows == b) break;
            if (self.rows_left == 0) {
                // Without batch_rows, a batch is one row group.
                if (self.batch_rows == null and rows > 0) break;
                self.closeRowGroup();
                if (self.next_rg == self.row_groups.len) break;
                try self.openRowGroup(self.row_groups[self.next_rg]);
                self.next_rg += 1;
                continue;
            }
            const n = if (self.batch_rows) |b| @min(b - rows, self.rows_left) else self.rows_left;
            const pieces: PieceTask = .{ .allocator = self.allocator, .cursors = self.cursors, .parts = parts, .rows = n };
            try parallel.forEach(self.io, self.allocator, self.cursors.len, &pieces, PieceTask.run);
            self.rows_left -= n;
            rows += n;
        }
        return rows;
    }

    /// Moves the pieces of the next batch from decoded row groups to `parts`, starting the
    /// decoding of further row groups. Returns the number of rows.
    fn takeDecoded(self: *ArrowBatchReader, parts: []std.ArrayList(leaf_decoder.Leaf)) !usize {
        const allocator = self.allocator;
        var rows: usize = 0;
        while (true) {
            if (self.batch_rows) |b| if (rows == b) break;
            const taken = if (self.current) |c| c.next_piece == c.piece_rows.len else true;
            if (taken) {
                // Without batch_rows, a batch is one row group.
                if (self.batch_rows == null and rows > 0) break;
                if (!try self.advanceCurrent()) break;
                continue;
            }
            const c = &self.current.?;
            // Assembled pieces are whole batches, which `next` takes before calling this.
            if (c.batches[c.next_piece] != null) return error.InvalidPageData;
            for (parts) |*p| try p.ensureUnusedCapacity(allocator, 1);
            for (parts, c.pieces) |*p, leaf_pieces| p.appendAssumeCapacity(leaf_pieces[c.next_piece]);
            rows += c.piece_rows[c.next_piece];
            c.next_piece += 1;
        }
        return rows;
    }

    /// Starts decoding row groups until `read_ahead` + 1 are decoding or decoded and not
    /// yet taken from, besides the current one.
    fn startDecoding(self: *ArrowBatchReader) !void {
        const io = self.io.?;
        while (self.pending.items.len < self.read_ahead + 1 and self.next_rg < self.row_groups.len) {
            try self.pending.ensureUnusedCapacity(self.allocator, 1);
            const rg = &self.metadata.row_groups[self.row_groups[self.next_rg]];
            const job: RowGroupJob = .{
                .allocator = self.allocator,
                .source = self.source,
                .schema = self.metadata.schema,
                .rg = rg,
                .tree = self.tree,
                .columns = self.columns,
                .leaf_info = self.leaf_info,
                .batch_rows = self.batch_rows,
                .fill = self.next_fill,
                .last = self.next_rg + 1 == self.row_groups.len,
                .decode = self.decode,
                .io = io,
            };
            self.pending.appendAssumeCapacity(io.async(RowGroupJob.run, .{job}));
            self.next_rg += 1;
            // The job returns error.InvalidRowCount for a negative row count; the fill of
            // later row groups does not matter then.
            if (self.batch_rows) |b| {
                const n = safe.castTo(usize, rg.num_rows) catch 0;
                // (next_fill + n) % b, without overflow when b is near maxInt(usize).
                const add = n % b;
                self.next_fill = if (add >= b - self.next_fill) add - (b - self.next_fill) else self.next_fill + add;
            }
        }
    }

    /// The rows of the pieces that batches take from a row group, one piece per `next`.
    const PieceSizes = struct {
        batch_rows: ?usize,
        /// Rows in the batch that takes the next piece.
        fill: usize,
        /// Rows of the row group not yet in a piece.
        left: usize,

        fn next(self: *PieceSizes) ?usize {
            if (self.left == 0) return null;
            const n = if (self.batch_rows) |b| @min(b - self.fill, self.left) else self.left;
            self.left -= n;
            self.fill = if (self.batch_rows) |b| (self.fill + n) % b else 0;
            return n;
        }
    };

    /// Decodes the selected columns of a row group and cuts each leaf into the pieces the
    /// batches take: a batch holding `fill` rows takes the first piece. Assembles the pieces
    /// that are whole batches: those that start a batch and fill it, or end the last row
    /// group (`last`).
    const RowGroupJob = struct {
        allocator: Allocator,
        source: SeekableReader,
        schema: []const format.SchemaElement,
        rg: *const format.RowGroup,
        tree: []const Node,
        columns: []const usize,
        leaf_info: []const LeafInfo,
        batch_rows: ?usize,
        fill: usize,
        last: bool,
        decode: leaf_decoder.Options,
        io: std.Io,

        fn run(job: RowGroupJob) ReaderError!Decoded {
            return job.decodeRowGroup() catch |e| asErrorOf(ReaderError, e);
        }

        fn decodeRowGroup(job: RowGroupJob) !Decoded {
            const allocator = job.allocator;
            const num_rows = safe.castTo(usize, job.rg.num_rows) catch return error.InvalidRowCount;
            // Pieces whose leaves were moved out to be assembled.
            var moved: []bool = &.{};
            defer allocator.free(moved);
            const num_leaves = job.leaf_info.len;
            const pieces = try allocator.alloc([]leaf_decoder.Leaf, num_leaves);
            @memset(pieces, &.{});
            errdefer {
                for (pieces) |leaf_pieces| {
                    for (leaf_pieces, 0..) |*l, p| if (p >= moved.len or !moved[p]) l.deinit(allocator);
                    allocator.free(leaf_pieces);
                }
                allocator.free(pieces);
            }

            const sizes: PieceSizes = .{ .batch_rows = job.batch_rows, .fill = job.fill, .left = num_rows };
            const task: LeafPiecesTask = .{ .job = &job, .sizes = sizes, .pieces = pieces };
            try parallel.forEach(job.io, allocator, num_leaves, &task, LeafPiecesTask.run);

            // Each task has cut the same rows into the same pieces. A reader without leaves
            // does not read ahead.
            const np = pieces[0].len;
            const piece_rows = try allocator.alloc(usize, np);
            errdefer allocator.free(piece_rows);
            var piece_sizes = sizes;
            for (piece_rows) |*n| n.* = piece_sizes.next().?;
            const batches = try allocator.alloc(?[]ArrowArray, np);
            @memset(batches, null);
            errdefer {
                for (batches) |b| if (b) |arrays| arrays_mod.freeArrays(allocator, arrays);
                allocator.free(batches);
            }
            moved = try allocator.alloc(bool, np);
            @memset(moved, false);

            // One list of one piece per leaf, for `Assembly.arrays`.
            const parts = try allocParts(allocator, num_leaves);
            defer freeParts(allocator, parts);
            for (parts) |*part| try part.ensureTotalCapacity(allocator, 1);
            const assembly: Assembly = .{
                .allocator = allocator,
                .schema = job.schema,
                .tree = job.tree,
                .columns = job.columns,
                .leaf_info = job.leaf_info,
                .io = job.io,
            };
            var batch_fill = job.fill;
            for (piece_rows, 0..) |n, p| {
                const whole = if (job.batch_rows) |b| batch_fill == 0 and (n == b or (job.last and p == np - 1)) else true;
                batch_fill = if (job.batch_rows) |b| (batch_fill + n) % b else 0;
                if (!whole) continue;
                moved[p] = true;
                for (parts, pieces) |*part, leaf_pieces| part.appendAssumeCapacity(leaf_pieces[p]);
                batches[p] = try assembly.arrays(parts, n);
                for (parts) |*part| {
                    freeLeaves(allocator, part.items);
                    part.clearRetainingCapacity();
                }
            }
            return .{ .allocator = allocator, .piece_rows = piece_rows, .pieces = pieces, .batches = batches };
        }
    };

    /// Decodes leaf `k` of a `RowGroupJob` into its pieces. The row count comes from the
    /// footer, so the list of pieces grows with the rows decoded, and a column with another
    /// number of rows returns `error.InvalidRowCount`.
    const LeafPiecesTask = struct {
        job: *const RowGroupJob,
        sizes: PieceSizes,
        pieces: [][]leaf_decoder.Leaf,

        fn run(self: *const LeafPiecesTask, k: usize) ReaderError!void {
            const job = self.job;
            const allocator = job.allocator;
            const info = job.leaf_info[k];
            var cursor = openCursor(allocator, job.source, job.rg, info, job.batch_rows, job.decode) catch |e|
                return asErrorOf(ReaderError, e);
            defer cursor.deinit();
            var out: std.ArrayList(leaf_decoder.Leaf) = .empty;
            defer {
                freeLeaves(allocator, out.items);
                out.deinit(allocator);
            }
            var sizes = self.sizes;
            while (sizes.next()) |n| {
                try out.ensureUnusedCapacity(allocator, 1);
                const leaf = cursor.next(n) catch |e| return asErrorOf(ReaderError, e);
                out.appendAssumeCapacity(leaf);
                if (rowCount(&leaf) != n) return error.InvalidRowCount;
            }
            var rest = cursor.next(1) catch |e| return asErrorOf(ReaderError, e);
            defer rest.deinit(allocator);
            if (rowCount(&rest) != 0) return error.InvalidRowCount;
            self.pieces[k] = try out.toOwnedSlice(allocator);
        }

        fn rowCount(leaf: *const leaf_decoder.Leaf) usize {
            const rep = leaf.rep_levels orelse return arrays_mod.levelCount(leaf);
            return std.mem.countScalar(leaf_decoder.Level, rep, 0);
        }
    };

    /// Opens a cursor over the column chunk of leaf `info` in row group `rg`.
    fn openCursor(
        allocator: Allocator,
        source: SeekableReader,
        rg: *const format.RowGroup,
        info: LeafInfo,
        batch_rows: ?usize,
        decode: leaf_decoder.Options,
    ) !leaf_decoder.ColumnCursor {
        if (info.column.column_index >= rg.columns.len) return error.InvalidArgument;
        const chunk = &rg.columns[info.column.column_index];
        const meta = chunk.meta_data orelse return error.InvalidArgument;
        const range = try parquet_reader.columnChunkRange(chunk);
        const pages = leaf_decoder.PageReader.fromSource(allocator, source, range.start, range.size);
        const reserve = @min(batch_rows orelse std.math.maxInt(usize), leaf_decoder.reservedEntries(meta.num_values));
        var options = decode;
        options.keep_levels = info.nested;
        options.slot_level = if (info.nested) info.slot_level else 0;
        return leaf_decoder.ColumnCursor.init(allocator, pages, meta, info.column, options, reserve);
    }

    const CursorError = @typeInfo(@typeInfo(@TypeOf(leaf_decoder.ColumnCursor.next)).@"fn".return_type.?).error_union.error_set;

    /// Decodes the next `rows` rows of leaf `k` and appends them to `parts[k]`.
    const PieceTask = struct {
        allocator: Allocator,
        cursors: []leaf_decoder.ColumnCursor,
        parts: []std.ArrayList(leaf_decoder.Leaf),
        rows: usize,

        fn run(self: *const PieceTask, k: usize) (CursorError || Allocator.Error)!void {
            var piece = try self.cursors[k].next(self.rows);
            self.parts[k].append(self.allocator, piece) catch |e| {
                piece.deinit(self.allocator);
                return e;
            };
        }
    };

    /// What assembling the arrays of a batch needs: the selected columns and their leaves.
    const Assembly = struct {
        allocator: Allocator,
        schema: []const format.SchemaElement,
        tree: []const Node,
        columns: []const usize,
        leaf_info: []const LeafInfo,
        io: ?std.Io,

        /// Assembles the arrays of a batch of `rows` rows from `parts`, the pieces of each
        /// leaf, with the columns as tasks of `io`. Pieces moved out of `parts` are removed
        /// from it.
        fn arrays(self: *const Assembly, parts: []std.ArrayList(leaf_decoder.Leaf), rows: usize) ReaderError![]ArrowArray {
            const allocator = self.allocator;
            const out = try arrays_mod.allocArrays(allocator, self.columns.len);
            errdefer arrays_mod.freeArrays(allocator, out);
            // The first leaf of each column in `parts`.
            const first_leaf = try allocator.alloc(usize, self.columns.len);
            defer allocator.free(first_leaf);
            var k: usize = 0;
            for (self.columns, first_leaf) |c, *f| {
                f.* = k;
                k += self.tree[c].physical_count;
            }
            const task: AssembleTask = .{ .assembly = self, .parts = parts, .first_leaf = first_leaf, .arrays = out };
            parallel.forEach(self.io, allocator, self.columns.len, &task, AssembleTask.run) catch |e| return asErrorOf(ReaderError, e);
            for (out) |arr| if (arr.length != rows) return error.InvalidPageData;
            return out;
        }
    };

    /// Assembles output column `i` of a batch into `arrays[i]`.
    const AssembleTask = struct {
        assembly: *const Assembly,
        parts: []std.ArrayList(leaf_decoder.Leaf),
        first_leaf: []const usize,
        arrays: []ArrowArray,

        fn run(self: *const AssembleTask, i: usize) ReaderError!void {
            const a = self.assembly;
            const node = &a.tree[a.columns[i]];
            const k = self.first_leaf[i];
            const count = node.physical_count;
            self.arrays[i] = try assembleColumn(a.allocator, a.schema, node, self.parts[k..][0..count], a.leaf_info[k..][0..count]);
        }
    };

    /// Joins each leaf's pieces and assembles the column's array. Pieces moved out of
    /// `parts` are removed from it.
    fn assembleColumn(allocator: Allocator, schema_elems: []const format.SchemaElement, node: *const Node, parts: []std.ArrayList(leaf_decoder.Leaf), info: []const LeafInfo) ReaderError!ArrowArray {
        const leaves = try allocator.alloc(NestedLeaf, parts.len);
        var joined: usize = 0;
        defer {
            for (leaves[0..joined]) |*l| l.leaf.deinit(allocator);
            allocator.free(leaves);
        }
        for (leaves, parts, info, 0..) |*l, *p, levels, k| {
            if (p.items.len == 0) return error.InvalidPageData;
            if (p.items.len == 1) {
                l.leaf = p.items[0];
                p.clearRetainingCapacity();
            } else {
                l.leaf = leaf_decoder.concatLeaves(allocator, p.items) catch |e| return asErrorOf(ReaderError, e);
            }
            l.entries = arrays_mod.levelCount(&l.leaf);
            l.max_def = levels.column.max_def_level;
            l.max_rep = levels.column.max_rep_level;
            joined = k + 1;
        }
        if (node.kind == .leaf) return arrays_mod.leafToArrow(allocator, leaves[0].leaf.buffers.takeAll(), schema_elems[node.schema_idx]);
        return arrays_mod.assembleNode(allocator, schema_elems, node, leaves, node.physical_start);
    }

    fn openRowGroup(self: *ArrowBatchReader, rg_index: usize) !void {
        const allocator = self.allocator;
        const rg = &self.metadata.row_groups[rg_index];
        const num_rows = safe.castTo(usize, rg.num_rows) catch return error.InvalidRowCount;

        const cursors = try allocator.alloc(leaf_decoder.ColumnCursor, self.leaf_info.len);
        var opened: usize = 0;
        errdefer {
            for (cursors[0..opened]) |*c| c.deinit();
            allocator.free(cursors);
        }
        for (cursors, self.leaf_info) |*cursor, info| {
            cursor.* = try openCursor(allocator, self.source, rg, info, self.batch_rows, self.decode);
            opened += 1;
        }
        self.cursors = cursors;
        self.rows_left = num_rows;
    }

    fn closeRowGroup(self: *ArrowBatchReader) void {
        for (self.cursors) |*c| c.deinit();
        self.allocator.free(self.cursors);
        self.cursors = &.{};
        self.rows_left = 0;
    }
};
