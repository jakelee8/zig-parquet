//! Helpers of the C, WASI and freestanding WASM handles.

const std = @import("std");
const arrow = @import("../../core/arrow.zig");
const format = @import("../../core/format.zig");
const safe = @import("../../core/safe.zig");

const Allocator = std.mem.Allocator;
const ArrowArray = arrow.ArrowArray;

/// What a struct array made by `wrapColumns` owns.
const ColumnsWrapper = struct {
    allocator: Allocator,
    children: []ArrowArray,
    child_ptrs: []*ArrowArray,
    buffers: [1]?*anyopaque,

    fn release(array: *ArrowArray) callconv(.c) void {
        const self: *ColumnsWrapper = @ptrCast(@alignCast(array.private_data));
        const allocator = self.allocator;
        for (self.children) |*child| child.doRelease();
        allocator.free(self.children);
        allocator.free(self.child_ptrs);
        allocator.destroy(self);
        array.release = null;
    }
};

/// One struct array whose children are `columns`. It takes the column arrays, not the slice.
pub fn wrapColumns(allocator: Allocator, columns: []const ArrowArray) error{OutOfMemory}!ArrowArray {
    const wrapper = try allocator.create(ColumnsWrapper);
    errdefer allocator.destroy(wrapper);
    const children = try allocator.dupe(ArrowArray, columns);
    errdefer allocator.free(children);
    const child_ptrs = try allocator.alloc(*ArrowArray, columns.len);
    for (children, child_ptrs) |*child, *ptr| ptr.* = child;

    wrapper.* = .{ .allocator = allocator, .children = children, .child_ptrs = child_ptrs, .buffers = .{null} };
    return .{
        .length = if (columns.len > 0) columns[0].length else 0,
        .null_count = 0,
        .offset = 0,
        .n_buffers = 1,
        .n_children = safe.castTo(i64, columns.len) catch unreachable, // the length of a slice of structs fits i64
        .buffers = &wrapper.buffers,
        .children = @ptrCast(child_ptrs.ptr),
        .dictionary = null,
        .release = &ColumnsWrapper.release,
        .private_data = @ptrCast(wrapper),
    };
}

/// The names of the top-level columns of `schema`, with terminators. Free with
/// `freeColumnNames`.
pub fn columnNames(allocator: Allocator, schema: []const format.SchemaElement) ![][:0]u8 {
    const indices = try format.topLevelIndices(allocator, schema);
    defer allocator.free(indices);

    const names = try allocator.alloc([:0]u8, indices.len);
    var filled: usize = 0;
    errdefer {
        for (names[0..filled]) |name| allocator.free(name);
        allocator.free(names);
    }
    for (names, indices) |*name, index| {
        name.* = try allocator.dupeSentinel(u8, schema[index].name, 0);
        filled += 1;
    }
    return names;
}

pub fn freeColumnNames(allocator: Allocator, names: [][:0]u8) void {
    for (names) |name| allocator.free(name);
    allocator.free(names);
}
