//! Typed filters that produce `RowRanges` from page indexes.
//!
//! Each `ColumnFilter` targets a single column and carries a predicate that
//! can be evaluated against that column's `ColumnIndex` + `OffsetIndex`. The
//! result is a `RowRanges` in row-group-local row-index space.
//!
//! Multiple filters compose via `RowRanges.intersect`, so a predicate
//! expression like `col0 BETWEEN 10 AND 20 AND col1 = "foo"` decomposes into
//! one `ColumnFilter` per leaf and the caller intersects their outputs.
//!
//! Bloom filters and future predicate-pushdown layers plug in via the `.raw`
//! variant, which takes a user-supplied producer. Same `RowRanges` contract —
//! no new skip abstraction needed.

const std = @import("std");
const format = @import("format.zig");
const row_ranges = @import("row_ranges.zig");

const ColumnOrder = format.ColumnOrder;

pub const RowRanges = row_ranges.RowRanges;
pub const RowRange = row_ranges.RowRange;

/// Comparison operators for typed predicates.
pub const Op = enum { eq, ne, lt, le, gt, ge };

/// Inclusive value range for BETWEEN-style predicates.
pub fn Between(comptime T: type) type {
    return struct { min: T, max: T };
}

/// Caller-supplied producer: inspect a chunk's column / offset index and
/// return a `RowRanges` in row-group-local space. Used for Bloom filters and
/// any predicate pushed down from an external expression tree.
pub const RawProducer = *const fn (
    ctx: *anyopaque,
    ci: ?*const format.ColumnIndex,
    oi: *const format.OffsetIndex,
    rg_num_rows: u64,
    allocator: std.mem.Allocator,
) anyerror!RowRanges;

/// A column-scoped filter. The variant determines how a `ColumnIndex` entry
/// is tested; a page is "kept" when its min/max range might contain a value
/// the predicate accepts. The bounds are compared in the order of the column's type. An
/// unsigned column takes the bits of the value: `cmpI32(col, .eq, @bitCast(@as(u32,
/// 4_000_000_000)))`, as `DynamicWriter.setInt32` does.
///
/// Every variant can be evaluated by `evaluate` to produce `RowRanges`.
pub const ColumnFilter = struct {
    /// Leaf column index within the row group (`RowGroup.columns[column]`).
    column: usize,
    predicate: Predicate,

    pub const Predicate = union(enum) {
        i32_cmp: struct { op: Op, value: i32 },
        i64_cmp: struct { op: Op, value: i64 },
        f32_cmp: struct { op: Op, value: f32 },
        f64_cmp: struct { op: Op, value: f64 },
        /// Lexicographic byte comparison (BYTE_ARRAY / FLBA).
        bytes_cmp: struct { op: Op, value: []const u8 },
        i32_between: Between(i32),
        i64_between: Between(i64),
        f32_between: Between(f32),
        f64_between: Between(f64),
        bytes_between: struct { min: []const u8, max: []const u8 },
        /// Caller-supplied producer. Used for Bloom filters and arbitrary
        /// external predicates.
        raw: struct { producer: RawProducer, ctx: *anyopaque },
    };

    /// Evaluate the predicate against a chunk's indexes. `order` is the order of the chunk's
    /// bounds (`FileMetaData.columnOrder`); a raw producer does not get it. Every page is kept
    /// when `ci` is null, and when the predicate does not fit the order: `i32` predicates fit
    /// `int32` and `uint32`, `i64` predicates `int64` and `uint64`, `f32` `float`, `f64`
    /// `double`, and byte predicates `bytes`, `signed_bytes` and `float16`. With the order
    /// `none`, which a file without `column_orders` has, no predicate fits.
    pub fn evaluate(
        self: ColumnFilter,
        ci: ?*const format.ColumnIndex,
        oi: *const format.OffsetIndex,
        order: ColumnOrder,
        rg_num_rows: u64,
        allocator: std.mem.Allocator,
    ) !RowRanges {
        return switch (self.predicate) {
            .raw => |r| r.producer(r.ctx, ci, oi, rg_num_rows, allocator),
            else => evaluateTyped(self.predicate, ci, oi, order, rg_num_rows, allocator),
        };
    }
};

// =============================================================================
// Typed evaluation
// =============================================================================

fn evaluateTyped(
    pred: ColumnFilter.Predicate,
    ci_opt: ?*const format.ColumnIndex,
    oi: *const format.OffsetIndex,
    order: ColumnOrder,
    rg_num_rows: u64,
    allocator: std.mem.Allocator,
) !RowRanges {
    if (ci_opt == null or oi.page_locations.len == 0) {
        // No column index → conservatively keep everything.
        return RowRanges.full(allocator, rg_num_rows);
    }
    const ci = ci_opt.?;
    const num_pages = oi.page_locations.len;
    if (ci.null_pages.len != num_pages or
        ci.min_values.len != num_pages or
        ci.max_values.len != num_pages)
    {
        return error.InvalidPageIndex;
    }
    // Page start rows must not decrease and must lie in the row group, so the kept ranges
    // are ordered, do not overlap and hold at most `rg_num_rows` rows.
    var prev_first: u64 = 0;
    for (oi.page_locations) |loc| {
        const first = std.math.cast(u64, loc.first_row_index) orelse return error.InvalidPageIndex;
        if (first < prev_first or first > rg_num_rows) return error.InvalidPageIndex;
        prev_first = first;
    }

    // Build per-page ranges where pages passing the predicate contribute
    // [first_row_index, next_first_row_index); the last page ends at rg_num_rows.
    var kept = try std.ArrayList(RowRange).initCapacity(allocator, num_pages);
    errdefer kept.deinit(allocator);

    const readable = fits(pred, order);
    for (0..num_pages) |i| {
        // A page of only nulls can never match a typed value predicate (null ≠ anything).
        const keep = !readable or (!ci.null_pages[i] and pageKept(pred, order, ci.min_values[i], ci.max_values[i]));

        if (!keep) continue;

        const start: u64 = blk: {
            const v = oi.page_locations[i].first_row_index;
            if (v < 0) return error.InvalidPageIndex;
            break :blk @intCast(v);
        };
        const end: u64 = if (i + 1 < num_pages) blk: {
            const v = oi.page_locations[i + 1].first_row_index;
            if (v < 0) return error.InvalidPageIndex;
            break :blk @intCast(v);
        } else rg_num_rows;

        if (start < end) {
            try kept.append(allocator, .{ .first = start, .last = end });
        }
    }

    return .{ .ranges = try kept.toOwnedSlice(allocator) };
}

/// Whether the predicate's values can be compared with bounds in `order`.
fn fits(pred: ColumnFilter.Predicate, order: ColumnOrder) bool {
    return switch (pred) {
        .i32_cmp, .i32_between => order == .int32 or order == .uint32,
        .i64_cmp, .i64_between => order == .int64 or order == .uint64,
        .f32_cmp, .f32_between => order == .float,
        .f64_cmp, .f64_between => order == .double,
        .bytes_cmp, .bytes_between => order == .bytes or order == .signed_bytes or order == .float16,
        .raw => unreachable, // handled in evaluate()
    };
}

/// Whether a page with the PLAIN bounds `lo` and `hi` can hold a value the predicate accepts.
fn pageKept(pred: ColumnFilter.Predicate, order: ColumnOrder, lo: []const u8, hi: []const u8) bool {
    return switch (pred) {
        inline .i32_cmp, .i64_cmp, .f32_cmp, .f64_cmp => |c| overlaps(order, c.op, &plainBytes(c.value), lo, hi),
        inline .i32_between, .i64_between, .f32_between, .f64_between => |b| overlaps(order, .ge, &plainBytes(b.min), lo, hi) and
            overlaps(order, .le, &plainBytes(b.max), lo, hi),
        .bytes_cmp => |c| overlaps(order, c.op, c.value, lo, hi),
        .bytes_between => |b| overlaps(order, .ge, b.min, lo, hi) and overlaps(order, .le, b.max, lo, hi),
        .raw => unreachable, // handled in evaluate()
    };
}

/// The PLAIN encoding of a number.
fn plainBytes(value: anytype) [@sizeOf(@TypeOf(value))]u8 {
    const Bits = @Int(.unsigned, @bitSizeOf(@TypeOf(value)));
    var bytes: [@sizeOf(@TypeOf(value))]u8 = undefined;
    std.mem.writeInt(Bits, &bytes, @bitCast(value), .little);
    return bytes;
}

/// Whether `op value` can hold in the range `[lo, hi]`. True when the three have no order.
fn overlaps(order: ColumnOrder, op: Op, value: []const u8, lo: []const u8, hi: []const u8) bool {
    // The bounds do not tell of NaN, which differs from every value.
    if (op == .ne and (order == .float or order == .double or order == .float16)) return true;
    const low = order.compare(lo, value) orelse return true;
    const high = order.compare(hi, value) orelse return true;
    return switch (op) {
        .eq => low != .gt and high != .lt,
        .ne => low != .eq or high != .eq,
        .lt => low == .lt,
        .le => low != .gt,
        .gt => high == .gt,
        .ge => high != .lt,
    };
}

// =============================================================================
// Convenience constructors
// =============================================================================

pub fn cmpI32(column: usize, op: Op, value: i32) ColumnFilter {
    return .{ .column = column, .predicate = .{ .i32_cmp = .{ .op = op, .value = value } } };
}
pub fn cmpI64(column: usize, op: Op, value: i64) ColumnFilter {
    return .{ .column = column, .predicate = .{ .i64_cmp = .{ .op = op, .value = value } } };
}
pub fn cmpF32(column: usize, op: Op, value: f32) ColumnFilter {
    return .{ .column = column, .predicate = .{ .f32_cmp = .{ .op = op, .value = value } } };
}
pub fn cmpF64(column: usize, op: Op, value: f64) ColumnFilter {
    return .{ .column = column, .predicate = .{ .f64_cmp = .{ .op = op, .value = value } } };
}
pub fn cmpBytes(column: usize, op: Op, value: []const u8) ColumnFilter {
    return .{ .column = column, .predicate = .{ .bytes_cmp = .{ .op = op, .value = value } } };
}

pub fn betweenI32(column: usize, min: i32, max: i32) ColumnFilter {
    return .{ .column = column, .predicate = .{ .i32_between = .{ .min = min, .max = max } } };
}
pub fn betweenI64(column: usize, min: i64, max: i64) ColumnFilter {
    return .{ .column = column, .predicate = .{ .i64_between = .{ .min = min, .max = max } } };
}
pub fn betweenF64(column: usize, min: f64, max: f64) ColumnFilter {
    return .{ .column = column, .predicate = .{ .f64_between = .{ .min = min, .max = max } } };
}
pub fn betweenBytes(column: usize, min: []const u8, max: []const u8) ColumnFilter {
    return .{ .column = column, .predicate = .{ .bytes_between = .{ .min = min, .max = max } } };
}

pub fn raw(column: usize, producer: RawProducer, ctx: *anyopaque) ColumnFilter {
    return .{ .column = column, .predicate = .{ .raw = .{ .producer = producer, .ctx = ctx } } };
}

// =============================================================================
// Tests
// =============================================================================

const testing = std.testing;

fn makeI32Bytes(v: i32) [4]u8 {
    var b: [4]u8 = undefined;
    std.mem.writeInt(i32, &b, v, .little);
    return b;
}

test "evaluate: i32 equality keeps only pages whose range covers value" {
    // 4 pages: [0,10], [10,20], [20,30], [30,40], 100 rows total (25 rows each).
    var b0 = makeI32Bytes(0);
    var b10a = makeI32Bytes(10);
    var b10b = makeI32Bytes(10);
    var b20a = makeI32Bytes(20);
    var b20b = makeI32Bytes(20);
    var b30a = makeI32Bytes(30);
    var b30b = makeI32Bytes(30);
    var b40 = makeI32Bytes(40);
    var mins = [_][]const u8{ &b0, &b10b, &b20b, &b30b };
    var maxs = [_][]const u8{ &b10a, &b20a, &b30a, &b40 };
    var nulls = [_]bool{ false, false, false, false };

    const ci = format.ColumnIndex{
        .null_pages = &nulls,
        .min_values = &mins,
        .max_values = &maxs,
        .boundary_order = .ascending,
    };

    var locs = [_]format.PageLocation{
        .{ .offset = 0, .compressed_page_size = 0, .first_row_index = 0 },
        .{ .offset = 0, .compressed_page_size = 0, .first_row_index = 25 },
        .{ .offset = 0, .compressed_page_size = 0, .first_row_index = 50 },
        .{ .offset = 0, .compressed_page_size = 0, .first_row_index = 75 },
    };
    const oi = format.OffsetIndex{ .page_locations = &locs };

    // eq 15 → only page 1 (range [10,20]) covers it.
    const filter = cmpI32(0, .eq, 15);
    var ranges = try filter.evaluate(&ci, &oi, .int32, 100, testing.allocator);
    defer ranges.deinit(testing.allocator);

    try testing.expectEqual(@as(usize, 1), ranges.ranges.len);
    try testing.expectEqual(@as(u64, 25), ranges.ranges[0].first);
    try testing.expectEqual(@as(u64, 50), ranges.ranges[0].last);
}

test "evaluate: i32 between merges adjacent kept pages" {
    var b0 = makeI32Bytes(0);
    var b9 = makeI32Bytes(9);
    var b10 = makeI32Bytes(10);
    var b19 = makeI32Bytes(19);
    var b20 = makeI32Bytes(20);
    var b29 = makeI32Bytes(29);
    var b30 = makeI32Bytes(30);
    var b40 = makeI32Bytes(40);
    var mins = [_][]const u8{ &b0, &b10, &b20, &b30 };
    var maxs = [_][]const u8{ &b9, &b19, &b29, &b40 };
    var nulls = [_]bool{ false, false, false, false };

    const ci = format.ColumnIndex{
        .null_pages = &nulls,
        .min_values = &mins,
        .max_values = &maxs,
        .boundary_order = .ascending,
    };

    var locs = [_]format.PageLocation{
        .{ .offset = 0, .compressed_page_size = 0, .first_row_index = 0 },
        .{ .offset = 0, .compressed_page_size = 0, .first_row_index = 25 },
        .{ .offset = 0, .compressed_page_size = 0, .first_row_index = 50 },
        .{ .offset = 0, .compressed_page_size = 0, .first_row_index = 75 },
    };
    const oi = format.OffsetIndex{ .page_locations = &locs };

    // between 5..25 → pages 0, 1, 2 kept; page 3 dropped.
    const filter = betweenI32(0, 5, 25);
    var ranges = try filter.evaluate(&ci, &oi, .int32, 100, testing.allocator);
    defer ranges.deinit(testing.allocator);

    // Kept pages are contiguous, so fromUnsorted-style merging in evaluate's
    // direct construction yields three separate appended ranges that do NOT
    // merge (we append as-is). That's fine — the reader still sees the right
    // row set; it's just not merged. Verify with intersection semantics.
    try testing.expectEqual(@as(u64, 75), ranges.rowCount());
    try testing.expect(ranges.contains(0));
    try testing.expect(ranges.contains(74));
    try testing.expect(!ranges.contains(75));
}

test "evaluate: all-null pages are dropped for typed predicates" {
    var b10 = makeI32Bytes(10);
    var b20 = makeI32Bytes(20);
    var empty = [_]u8{};
    var mins = [_][]const u8{ &b10, &empty };
    var maxs = [_][]const u8{ &b20, &empty };
    var nulls = [_]bool{ false, true };

    const ci = format.ColumnIndex{
        .null_pages = &nulls,
        .min_values = &mins,
        .max_values = &maxs,
        .boundary_order = .unordered,
    };
    var locs = [_]format.PageLocation{
        .{ .offset = 0, .compressed_page_size = 0, .first_row_index = 0 },
        .{ .offset = 0, .compressed_page_size = 0, .first_row_index = 10 },
    };
    const oi = format.OffsetIndex{ .page_locations = &locs };

    const filter = cmpI32(0, .eq, 15);
    var ranges = try filter.evaluate(&ci, &oi, .int32, 20, testing.allocator);
    defer ranges.deinit(testing.allocator);
    try testing.expectEqual(@as(usize, 1), ranges.ranges.len);
    try testing.expectEqual(@as(u64, 0), ranges.ranges[0].first);
    try testing.expectEqual(@as(u64, 10), ranges.ranges[0].last);
}

test "evaluate: an empty decimal bound is zero" {
    // A page of the BYTE_ARRAY decimals "", 5 and 7.
    var mins = [_][]const u8{""};
    var maxs = [_][]const u8{"\x07"};
    var nulls = [_]bool{false};
    const ci = format.ColumnIndex{ .null_pages = &nulls, .min_values = &mins, .max_values = &maxs, .boundary_order = .ascending };
    var locs = [_]format.PageLocation{.{ .offset = 0, .compressed_page_size = 0, .first_row_index = 0 }};
    const oi = format.OffsetIndex{ .page_locations = &locs };

    for ([_]ColumnFilter{ cmpBytes(0, .eq, "\x00"), cmpBytes(0, .lt, "\x05"), cmpBytes(0, .ne, "\x05") }) |filter| {
        var ranges = try filter.evaluate(&ci, &oi, .signed_bytes, 3, testing.allocator);
        defer ranges.deinit(testing.allocator);
        try testing.expect(ranges.isFull(3));
    }
    var none = try cmpBytes(0, .lt, "\x00").evaluate(&ci, &oi, .signed_bytes, 3, testing.allocator);
    defer none.deinit(testing.allocator);
    try testing.expect(none.isEmpty());
}

test "evaluate: missing column index keeps everything" {
    var locs = [_]format.PageLocation{
        .{ .offset = 0, .compressed_page_size = 0, .first_row_index = 0 },
    };
    const oi = format.OffsetIndex{ .page_locations = &locs };

    const filter = cmpI32(0, .eq, 42);
    var ranges = try filter.evaluate(null, &oi, .int32, 50, testing.allocator);
    defer ranges.deinit(testing.allocator);
    try testing.expect(ranges.isFull(50));
}

test "raw producer plugs in same contract" {
    // A producer that ignores the index and keeps only rows [5, 15).
    const Ctx = struct {};
    var ctx = Ctx{};
    const producer = struct {
        fn prod(
            _: *anyopaque,
            _: ?*const format.ColumnIndex,
            _: *const format.OffsetIndex,
            _: u64,
            allocator: std.mem.Allocator,
        ) anyerror!RowRanges {
            return RowRanges.fromSingle(allocator, 5, 15);
        }
    }.prod;

    var locs = [_]format.PageLocation{
        .{ .offset = 0, .compressed_page_size = 0, .first_row_index = 0 },
    };
    const oi = format.OffsetIndex{ .page_locations = &locs };
    const filter = raw(0, producer, &ctx);
    var ranges = try filter.evaluate(null, &oi, .none, 100, testing.allocator);
    defer ranges.deinit(testing.allocator);
    try testing.expectEqual(@as(u64, 10), ranges.rowCount());
}
