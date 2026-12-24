//! ArrowArrays made from decoded leaf columns: the buffers, their release, and the assembly of
//! list, map and struct arrays from the levels.

const std = @import("std");
const safe = @import("../safe.zig");
const format = @import("../format.zig");
const arrow = @import("../arrow.zig");
const types = @import("../types.zig");
const leaf_decoder = @import("../leaf_decoder.zig");
const schema_tree = @import("../schema_tree.zig");
const annotationOf = @import("annotation.zig").annotationOf;

const Allocator = std.mem.Allocator;
const ArrowArray = arrow.ArrowArray;
const Node = schema_tree.Node;
const ReaderError = types.ReaderError;

/// Alignment of every buffer this module allocates for an ArrowArray. The Arrow C Data
/// Interface requires at least 8 bytes and recommends 64.
pub const buffer_alignment: std.mem.Alignment = .@"64";
pub const Buffer = []align(buffer_alignment.toByteUnits()) u8;

fn allocBuffer(allocator: Allocator, len: usize) Allocator.Error!Buffer {
    return allocator.alignedAlloc(u8, buffer_alignment, len);
}

const ArrayPrivateData = struct {
    allocator: Allocator,
    buffer_allocs: [3]?Buffer,
    children_alloc: ?[]ArrowArray,
    children_ptrs_alloc: ?[]*ArrowArray,
    buffers_alloc: []?*anyopaque,
};

fn arrayRelease(array_ptr: *ArrowArray) callconv(.c) void {
    const pd: *ArrayPrivateData = @ptrCast(@alignCast(array_ptr.private_data));
    const allocator = pd.allocator;

    if (pd.children_alloc) |children| freeArrays(allocator, children);
    if (pd.children_ptrs_alloc) |ptrs| allocator.free(ptrs);

    for (pd.buffer_allocs) |maybe_buf| {
        if (maybe_buf) |buf| allocator.free(buf);
    }

    allocator.free(pd.buffers_alloc);
    allocator.destroy(pd);
    array_ptr.release = null;
}

/// Releases the arrays of `arrays` and frees the slice. An array that is all zero is released,
/// so a slice filled with zeroes can be freed however far it was built.
pub fn freeArrays(allocator: Allocator, arrays: []ArrowArray) void {
    for (arrays) |*arr| arr.doRelease();
    allocator.free(arrays);
}

/// A slice of `n` released arrays, to be built and then freed with `freeArrays`.
pub fn allocArrays(allocator: Allocator, n: usize) Allocator.Error![]ArrowArray {
    const arrays = try allocator.alloc(ArrowArray, n);
    @memset(arrays, std.mem.zeroes(ArrowArray));
    return arrays;
}

/// An ArrowArray that owns `buffer_allocs` (the validity bitmap, then the other buffers of the
/// array's layout) and `children`. On error they stay the caller's.
fn makeArray(
    allocator: Allocator,
    length: usize,
    null_count: i64,
    buffer_allocs: [3]?Buffer,
    children: ?[]ArrowArray,
) error{OutOfMemory}!ArrowArray {
    var n_buffers: usize = 0;
    for (buffer_allocs) |b| n_buffers += @intFromBool(b != null);

    const pd = try allocator.create(ArrayPrivateData);
    errdefer allocator.destroy(pd);

    const buffers = try allocator.alloc(?*anyopaque, n_buffers);
    errdefer allocator.free(buffers);
    for (buffers, buffer_allocs[0..n_buffers]) |*out, b| out.* = @ptrCast(b.?.ptr);
    // The validity bitmap is left out without nulls.
    if (null_count == 0) buffers[0] = null;

    var child_ptrs: ?[]*ArrowArray = null;
    if (children) |c| {
        const ptrs = try allocator.alloc(*ArrowArray, c.len);
        for (ptrs, c) |*ptr, *child| ptr.* = child;
        child_ptrs = ptrs;
    }

    pd.* = .{
        .allocator = allocator,
        .buffer_allocs = buffer_allocs,
        .children_alloc = children,
        .children_ptrs_alloc = child_ptrs,
        .buffers_alloc = buffers,
    };

    return .{
        .length = safe.castTo(i64, length) catch unreachable, // usize fits in i64
        .null_count = null_count,
        .offset = 0,
        .n_buffers = safe.castTo(i64, n_buffers) catch unreachable, // at most 3
        .n_children = if (children) |c| (safe.castTo(i64, c.len) catch unreachable) else 0, // usize fits in i64
        .buffers = buffers.ptr,
        .children = if (child_ptrs) |p| p.ptr else null,
        .dictionary = null,
        .release = &arrayRelease,
        .private_data = @ptrCast(pd),
    };
}

/// A leaf column of a nested column, decoded with its levels.
pub const NestedLeaf = struct {
    /// Decoded with `Options.slot_level` from `slotLevels`: the buffers have no slots for
    /// the entries of empty and null lists and maps.
    leaf: leaf_decoder.Leaf,
    /// Entries decoded: the number of levels.
    entries: usize,
    max_def: u32,
    max_rep: u32,
};

/// Sets `out[k]` to the `leaf_decoder.Options.slot_level` of leaf column `base + k` under
/// `node`: the definition level of its innermost list or map, or 0 outside lists and maps.
pub fn slotLevels(node: *const Node, base: usize, out: []u32) void {
    if (node.kind == .leaf) {
        out[node.physical_start - base] = node.levels.ancestor_def_level;
        return;
    }
    for (node.children) |*c| slotLevels(c, base, out);
}

/// The number of entries of a leaf decoded with levels.
pub fn levelCount(leaf: *const leaf_decoder.Leaf) usize {
    if (leaf.def_levels) |d| return d.len;
    if (leaf.rep_levels) |r| return r.len;
    return leaf.buffers.length;
}

/// Assembles `node` from its decoded leaves; `leaves[k]` is leaf column `base + k`.
/// Shapes are computed from the node's first leaf before the children take their buffers.
pub fn assembleNode(allocator: Allocator, schema: []const format.SchemaElement, node: *const Node, leaves: []NestedLeaf, base: usize) ReaderError!ArrowArray {
    const first = &leaves[node.physical_start - base];
    if (node.kind == .leaf) {
        if (first.max_def != node.levels.def_level or first.max_rep != node.levels.rep_level) return error.InvalidSchema;
        // Slots: entries at or above the nearest repeated ancestor's definition level.
        // A leaf decoded with that `slot_level` has buffers with fewer entries than
        // levels, or the same number when every entry has a slot.
        const bufs = if (first.leaf.def_levels) |d|
            if (first.leaf.buffers.length < d.len)
                first.leaf.buffers.takeAll()
            else
                first.leaf.buffers.take(allocator, d, node.levels.ancestor_def_level, std.math.maxInt(usize)) catch |e|
                    return asErrorOf(ReaderError, e)
        else
            first.leaf.buffers.takeAll();
        return leafToArrow(allocator, bufs, schema[node.schema_idx]);
    }

    const is_list = node.kind != .struct_;
    const shape = try schema_tree.levelShape(allocator, first.leaf.def_levels, first.leaf.rep_levels, first.entries, node.levels, is_list);
    errdefer {
        allocator.free(shape.validity);
        if (shape.offsets) |o| allocator.free(o);
    }

    // The fields of a struct, or the one element of a list or map.
    const children = try allocArrays(allocator, node.children.len);
    errdefer freeArrays(allocator, children);
    const child_length = if (is_list) shape.elements else shape.length;
    for (children, node.children) |*child, *child_node| {
        child.* = try assembleNode(allocator, schema, child_node, leaves, base);
        if (child.length != child_length) return error.InvalidPageData;
    }
    return makeArray(allocator, shape.length, shape.null_count, .{ shape.validity, shape.offsets, null }, children);
}

/// Wraps a leaf's decoded buffers in an ArrowArray, converting decimals to Arrow's layout.
/// Takes ownership of `bufs` (they are freed on error).
pub fn leafToArrow(allocator: Allocator, bufs: leaf_decoder.Buffers, elem: format.SchemaElement) ReaderError!ArrowArray {
    if (decimalOf(elem)) |d| {
        return buffersToArrow(allocator, try decimalToArrow(allocator, bufs, elem.type_ orelse return error.InvalidSchema, d.precision));
    }
    if (smallIntOf(elem)) |small| switch (small) {
        .bits8 => narrowInt32(u8, bufs),
        .bits16 => narrowInt32(u16, bufs),
    };
    return buffersToArrow(allocator, bufs);
}

/// The width of an INT32 leaf that is exported as an 8-bit or 16-bit Arrow integer.
fn smallIntOf(elem: format.SchemaElement) ?enum { bits8, bits16 } {
    if (elem.type_ != .int32) return null;
    return switch (annotationOf(elem) orelse return null) {
        .int => |i| switch (i.bit_width) {
            8 => .bits8,
            16 => .bits16,
            else => null,
        },
        else => null,
    };
}

/// Rewrites INT32 entries in place as `T` entries, keeping the low bits, as Arrow C++ does for
/// values outside the annotated range. The buffer keeps its size.
fn narrowInt32(comptime T: type, bufs: leaf_decoder.Buffers) void {
    // Entry i is read before it, or an entry after it, is overwritten.
    for (0..bufs.length) |i| {
        const wide = std.mem.bytesToValue(u32, bufs.values[i * 4 ..][0..4]);
        const narrow: T = @truncate(wide);
        bufs.values[i * @sizeOf(T) ..][0..@sizeOf(T)].* = @bitCast(narrow);
    }
}

/// Precision and scale of a decimal leaf, from its logical type or DECIMAL converted type.
pub fn decimalOf(elem: format.SchemaElement) ?format.DecimalType {
    return switch (annotationOf(elem) orelse return null) {
        .decimal => |d| d,
        else => null,
    };
}

/// Rewrites a decimal leaf's values as Arrow decimal128 (precision up to 38) or decimal256 (up
/// to 76): 16 or 32 bytes per entry, little-endian two's complement. Parquet stores them as
/// native INT32 or INT64, or as big-endian two's complement bytes (FIXED_LEN_BYTE_ARRAY,
/// BYTE_ARRAY). Takes ownership of `bufs`; the validity bitmap is kept.
fn decimalToArrow(allocator: Allocator, bufs: leaf_decoder.Buffers, physical: format.PhysicalType, precision: i32) ReaderError!leaf_decoder.Buffers {
    var src = bufs;
    errdefer src.deinit(allocator);
    if (precision < 1 or precision > 76) return error.UnsupportedType;
    const width: usize = if (precision <= 38) 16 else 32;
    const n = src.length;
    const values = try allocBuffer(allocator, std.math.mul(usize, n, width) catch return error.IntegerOverflow);
    errdefer allocator.free(values);
    for (0..n) |i| {
        const v: i256 = switch (physical) {
            .int32 => std.mem.bytesToValue(i32, src.values[i * 4 ..][0..4]),
            .int64 => std.mem.bytesToValue(i64, src.values[i * 8 ..][0..8]),
            .fixed_len_byte_array => blk: {
                const w = src.layout.fixed;
                break :blk bigEndianToInt(src.values[i * w ..][0..w]) orelse return error.InvalidPageData;
            },
            .byte_array => bigEndianToInt(src.bytesAt(i)) orelse return error.InvalidPageData,
            else => return error.InvalidSchema,
        };
        const out = values[i * width ..][0..width];
        if (width == 16) {
            std.mem.writeInt(i128, out[0..16], std.math.cast(i128, v) orelse return error.InvalidPageData, .little);
        } else {
            std.mem.writeInt(i256, out[0..32], v, .little);
        }
    }
    allocator.free(src.values);
    if (src.offsets) |o| allocator.free(o);
    return .{
        .length = n,
        .null_count = src.null_count,
        .validity = src.validity,
        .values = values,
        .offsets = null,
        .layout = .{ .fixed = width },
    };
}

/// A big-endian two's complement integer of any length, or null when it does not fit in i256.
fn bigEndianToInt(b: []const u8) ?i256 {
    if (b.len == 0) return 0;
    const negative = b[0] & 0x80 != 0;
    var start: usize = 0;
    if (b.len > 32) {
        // Bytes before the last 32 must only extend the sign.
        start = b.len - 32;
        const pad: u8 = if (negative) 0xFF else 0;
        for (b[0..start]) |x| if (x != pad) return null;
        if ((b[start] & 0x80 != 0) != negative) return null;
    }
    var u: u256 = if (negative) std.math.maxInt(u256) else 0;
    for (b[start..]) |x| u = (u << 8) | x;
    return @bitCast(u);
}

/// Wraps decoded buffers in an ArrowArray, taking ownership of them (they are freed on error).
fn buffersToArrow(allocator: Allocator, bufs: leaf_decoder.Buffers) ReaderError!ArrowArray {
    var b = bufs;
    const null_count = safe.castTo(i64, b.null_count) catch unreachable; // null_count <= length, an allocated entry count
    const allocs: [3]?Buffer = if (b.offsets) |offsets| .{ b.validity, offsets, b.values } else .{ b.validity, b.values, null };
    return makeArray(allocator, b.length, null_count, allocs, null) catch |e| {
        b.deinit(allocator);
        return e;
    };
}

/// Returns `e` when it is in `Set`, otherwise `error.InvalidPageData`.
pub fn asErrorOf(comptime Set: type, e: anyerror) Set {
    inline for (@typeInfo(Set).error_set.error_names.?) |name| {
        if (e == @field(anyerror, name)) return @field(Set, name);
    }
    return error.InvalidPageData;
}

/// A one-entry, non-null int32 ArrowArray.
fn testInt32Array(allocator: Allocator, v: i32) !ArrowArray {
    const validity = try allocBuffer(allocator, 1);
    errdefer allocator.free(validity);
    @memset(validity, 0xFF);
    const data = try allocBuffer(allocator, 4);
    errdefer allocator.free(data);
    @memcpy(data, std.mem.asBytes(&v));
    return makeArray(allocator, 1, 0, .{ validity, data, null }, null);
}

test "ownership: local release must be null after transfer to struct children" {
    const allocator = std.testing.allocator;

    var key_array = try testInt32Array(allocator, 10);
    errdefer key_array.doRelease();

    var val_array = try testInt32Array(allocator, 20);
    errdefer val_array.doRelease();

    var entries_children = try allocator.alloc(ArrowArray, 2);
    entries_children[0] = key_array;
    entries_children[1] = val_array;
    key_array.release = null; // ownership transferred
    val_array.release = null; // ownership transferred

    // After ownership transfer, local copies must have null release pointers
    // to prevent double-free on error paths.
    try std.testing.expect(key_array.release == null);
    try std.testing.expect(val_array.release == null);

    const validity = try allocBuffer(allocator, 1);
    @memset(validity, 0xFF);
    var entries_struct = try makeArray(allocator, 1, 0, .{ validity, null, null }, entries_children);
    entries_struct.doRelease();
}
