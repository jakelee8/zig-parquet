//! Page-index writer support.
//!
//! A `PageIndexBuilder` accumulates one `PageEntry` per data page as a column
//! chunk is written, then produces `OffsetIndex` + `ColumnIndex` at row-group
//! flush time.
//!
//! In the current first cut the single-data-page writer path produces exactly
//! one entry per chunk. Multi-page support is just "append more entries" —
//! nothing else changes at this layer.
//!
//! A column chunk gets no `ColumnIndex` when its type has no order, or a page of it has
//! values but no bounds. `OffsetIndex` is always emitted.

const std = @import("std");
const format = @import("format.zig");
const statistics = @import("statistics.zig");

/// What a page's values are known to lie in.
pub const PageBounds = union(enum) {
    all_null,
    /// Values without bounds: only NaN, or a value without an order.
    unknown,
    /// PLAIN-encoded min and max, computed in the order of the column's type.
    range: statistics.Bounds,
};

pub const PageEntry = struct {
    /// Absolute file offset of this page's header.
    offset: i64,
    /// Compressed size including the page header.
    compressed_page_size: i32,
    /// First top-level row index (within the row group) covered by this page.
    first_row_index: i64,
    /// Number of top-level rows this page covers. Used to set
    /// `PageLocation.first_row_index` on the *next* page.
    num_rows: i64,
    /// A range is owned by the builder.
    bounds: PageBounds,
    null_count: i64,
};

pub const PageIndexBuilder = struct {
    allocator: std.mem.Allocator,
    /// The order of the column, in which the pages' bounds were computed.
    order: format.ColumnOrder,
    entries: std.ArrayListUnmanaged(PageEntry) = .empty,

    const Self = @This();

    pub fn init(allocator: std.mem.Allocator, order: format.ColumnOrder) Self {
        return .{ .allocator = allocator, .order = order };
    }

    pub fn deinit(self: *Self) void {
        for (self.entries.items) |entry| self.freeBounds(entry.bounds);
        self.entries.deinit(self.allocator);
        self.* = .init(self.allocator, self.order);
    }

    fn freeBounds(self: *const Self, bounds: PageBounds) void {
        switch (bounds) {
            .range => |range| {
                self.allocator.free(range.min);
                self.allocator.free(range.max);
            },
            .all_null, .unknown => {},
        }
    }

    /// Record one page. The builder keeps a copy of the bounds.
    pub fn recordPage(
        self: *Self,
        offset: i64,
        compressed_page_size: i32,
        first_row_index: i64,
        num_rows: i64,
        bounds: PageBounds,
        null_count: i64,
    ) !void {
        const owned: PageBounds = switch (bounds) {
            .range => |range| blk: {
                const min = try self.allocator.dupe(u8, range.min);
                errdefer self.allocator.free(min);
                break :blk .{ .range = .{ .min = min, .max = try self.allocator.dupe(u8, range.max) } };
            },
            .all_null, .unknown => bounds,
        };
        errdefer self.freeBounds(owned);

        try self.entries.append(self.allocator, .{
            .offset = offset,
            .compressed_page_size = compressed_page_size,
            .first_row_index = first_row_index,
            .num_rows = num_rows,
            .bounds = owned,
            .null_count = null_count,
        });
    }

    pub fn pageCount(self: *const Self) usize {
        return self.entries.items.len;
    }

    /// Produce the OffsetIndex. Caller owns returned slices.
    pub fn buildOffsetIndex(self: *const Self, allocator: std.mem.Allocator) !format.OffsetIndex {
        const locs = try allocator.alloc(format.PageLocation, self.entries.items.len);
        errdefer allocator.free(locs);
        for (self.entries.items, 0..) |entry, i| {
            locs[i] = .{
                .offset = entry.offset,
                .compressed_page_size = entry.compressed_page_size,
                .first_row_index = entry.first_row_index,
            };
        }
        return .{ .page_locations = locs };
    }

    /// Produce the ColumnIndex, or null when the column has no order or a page has values
    /// without bounds (the format allows no ColumnIndex for a page of only NaN). Caller owns
    /// returned slices.
    pub fn buildColumnIndex(self: *const Self, allocator: std.mem.Allocator) !?format.ColumnIndex {
        if (self.order == .none) return null;
        if (self.entries.items.len == 0) return null;
        for (self.entries.items) |entry| if (entry.bounds == .unknown) return null;

        const n = self.entries.items.len;

        const null_pages = try allocator.alloc(bool, n);
        errdefer allocator.free(null_pages);

        const mins = try allocator.alloc([]const u8, n);
        var mins_count: usize = 0;
        errdefer {
            for (mins[0..mins_count]) |m| allocator.free(m);
            allocator.free(mins);
        }
        const maxs = try allocator.alloc([]const u8, n);
        var maxs_count: usize = 0;
        errdefer {
            for (maxs[0..maxs_count]) |m| allocator.free(m);
            allocator.free(maxs);
        }
        const null_counts = try allocator.alloc(i64, n);
        errdefer allocator.free(null_counts);

        for (self.entries.items, 0..) |entry, i| {
            null_pages[i] = entry.bounds == .all_null;
            // A page of only nulls has zero-length byte strings, per the ColumnIndex spec.
            const range: statistics.Bounds = switch (entry.bounds) {
                .range => |range| range,
                .all_null => .{ .min = "", .max = "" },
                .unknown => unreachable, // returned above
            };
            mins[i] = try allocator.dupe(u8, range.min);
            mins_count = i + 1;
            maxs[i] = try allocator.dupe(u8, range.max);
            maxs_count = i + 1;
            null_counts[i] = entry.null_count;
        }

        const boundary_order = self.computeBoundaryOrder();

        return format.ColumnIndex{
            .null_pages = null_pages,
            .min_values = mins,
            .max_values = maxs,
            .boundary_order = boundary_order,
            .null_counts = null_counts,
        };
    }

    /// Classify the per-page min/max sequence. Pages that are all-null are
    /// ignored when determining order, since their min/max are undefined.
    fn computeBoundaryOrder(self: *const Self) format.BoundaryOrder {
        var ascending = true;
        var descending = true;
        var previous: ?statistics.Bounds = null;

        for (self.entries.items) |entry| {
            const range = switch (entry.bounds) {
                .range => |range| range,
                .all_null, .unknown => continue,
            };
            if (previous) |p| {
                const min_cmp = self.order.compare(p.min, range.min) orelse return .unordered;
                const max_cmp = self.order.compare(p.max, range.max) orelse return .unordered;
                if (min_cmp == .gt or max_cmp == .gt) ascending = false;
                if (min_cmp == .lt or max_cmp == .lt) descending = false;
            }
            previous = range;
        }

        if (ascending and descending) return .ascending; // all equal — pick ascending
        if (ascending) return .ascending;
        if (descending) return .descending;
        return .unordered;
    }

};

// =============================================================================
// Tests
// =============================================================================

const testing = std.testing;

fn i32Bytes(v: i32) [4]u8 {
    var b: [4]u8 = undefined;
    std.mem.writeInt(i32, &b, v, .little);
    return b;
}

test "PageIndexBuilder: single page round-trip via OffsetIndex + ColumnIndex" {
    var b = PageIndexBuilder.init(testing.allocator, .int32);
    defer b.deinit();

    const mn = i32Bytes(5);
    const mx = i32Bytes(42);
    try b.recordPage(1000, 256, 0, 100, .{ .range = .{ .min = &mn, .max = &mx } }, 3);

    var oi = try b.buildOffsetIndex(testing.allocator);
    defer oi.deinit(testing.allocator);
    try testing.expectEqual(@as(usize, 1), oi.page_locations.len);
    try testing.expectEqual(@as(i64, 1000), oi.page_locations[0].offset);
    try testing.expectEqual(@as(i32, 256), oi.page_locations[0].compressed_page_size);
    try testing.expectEqual(@as(i64, 0), oi.page_locations[0].first_row_index);

    var ci = (try b.buildColumnIndex(testing.allocator)).?;
    defer ci.deinit(testing.allocator);
    try testing.expectEqual(@as(usize, 1), ci.null_pages.len);
    try testing.expectEqual(false, ci.null_pages[0]);
    try testing.expectEqualSlices(u8, &mn, ci.min_values[0]);
    try testing.expectEqualSlices(u8, &mx, ci.max_values[0]);
    try testing.expectEqual(format.BoundaryOrder.ascending, ci.boundary_order);
    try testing.expectEqual(@as(i64, 3), ci.null_counts.?[0]);
}

test "PageIndexBuilder: ascending boundary detected over multiple pages" {
    var b = PageIndexBuilder.init(testing.allocator, .int32);
    defer b.deinit();

    const pages = [_]struct { mn: i32, mx: i32 }{
        .{ .mn = 0, .mx = 99 },
        .{ .mn = 100, .mx = 199 },
        .{ .mn = 200, .mx = 299 },
    };
    for (pages, 0..) |p, i| {
        const mnb = i32Bytes(p.mn);
        const mxb = i32Bytes(p.mx);
        try b.recordPage(@intCast(1000 + i * 500), 400, @intCast(i * 100), 100, .{ .range = .{ .min = &mnb, .max = &mxb } }, 0);
    }

    var ci = (try b.buildColumnIndex(testing.allocator)).?;
    defer ci.deinit(testing.allocator);
    try testing.expectEqual(format.BoundaryOrder.ascending, ci.boundary_order);
}

test "PageIndexBuilder: unordered when pages mix direction" {
    var b = PageIndexBuilder.init(testing.allocator, .int32);
    defer b.deinit();

    const mins = [_]i32{ 0, 100, 50 };
    const maxs = [_]i32{ 99, 199, 149 };
    for (mins, maxs, 0..) |mn, mx, i| {
        const mnb = i32Bytes(mn);
        const mxb = i32Bytes(mx);
        try b.recordPage(@intCast(i), 10, @intCast(i * 100), 100, .{ .range = .{ .min = &mnb, .max = &mxb } }, 0);
    }

    var ci = (try b.buildColumnIndex(testing.allocator)).?;
    defer ci.deinit(testing.allocator);
    try testing.expectEqual(format.BoundaryOrder.unordered, ci.boundary_order);
}

test "PageIndexBuilder: all-null page skipped from boundary computation" {
    var b = PageIndexBuilder.init(testing.allocator, .int32);
    defer b.deinit();

    const mn0 = i32Bytes(0);
    const mx0 = i32Bytes(99);
    try b.recordPage(0, 10, 0, 100, .{ .range = .{ .min = &mn0, .max = &mx0 } }, 0);
    // Middle page is all-null — ignored when checking order.
    try b.recordPage(10, 10, 100, 100, .all_null, 100);
    const mn2 = i32Bytes(200);
    const mx2 = i32Bytes(299);
    try b.recordPage(20, 10, 200, 100, .{ .range = .{ .min = &mn2, .max = &mx2 } }, 0);

    var ci = (try b.buildColumnIndex(testing.allocator)).?;
    defer ci.deinit(testing.allocator);
    try testing.expectEqual(format.BoundaryOrder.ascending, ci.boundary_order);
    try testing.expectEqual(true, ci.null_pages[1]);
    try testing.expectEqual(@as(usize, 0), ci.min_values[1].len);
}

test "PageIndexBuilder: no ColumnIndex without an order, or with a page of unknown bounds" {
    const range: PageBounds = .{ .range = .{ .min = "aaa", .max = "zzz" } };
    for ([_]struct { format.ColumnOrder, PageBounds }{ .{ .none, range }, .{ .bytes, .unknown } }) |case| {
        var b = PageIndexBuilder.init(testing.allocator, case[0]);
        defer b.deinit();

        try b.recordPage(0, 10, 0, 5, range, 0);
        try b.recordPage(10, 10, 5, 5, case[1], 0);
        try testing.expect(try b.buildColumnIndex(testing.allocator) == null);

        // But OffsetIndex is still produced.
        var oi = try b.buildOffsetIndex(testing.allocator);
        defer oi.deinit(testing.allocator);
        try testing.expectEqual(@as(usize, 2), oi.page_locations.len);
    }
}

test "PageIndexBuilder: the boundary order is that of the column" {
    var b = PageIndexBuilder.init(testing.allocator, .uint32);
    defer b.deinit();
    const low = i32Bytes(1);
    const high = i32Bytes(-1);
    try b.recordPage(0, 10, 0, 5, .{ .range = .{ .min = &low, .max = &low } }, 0);
    try b.recordPage(10, 10, 5, 5, .{ .range = .{ .min = &high, .max = &high } }, 0);
    var ci = (try b.buildColumnIndex(testing.allocator)).?;
    defer ci.deinit(testing.allocator);
    try testing.expectEqual(format.BoundaryOrder.ascending, ci.boundary_order);
}
