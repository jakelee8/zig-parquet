//! ArrowArrays to a Parquet row group: checks the arrays against their schemas and the
//! columns of the writer.

const std = @import("std");
const safe = @import("../safe.zig");
const arrow = @import("../arrow.zig");
const types = @import("../types.zig");
const Writer = @import("../writer.zig").Writer;
const import = @import("import.zig");
const columnFits = @import("fits.zig").columnFits;
const write_values = @import("write_values.zig");

const Allocator = std.mem.Allocator;
const ArrowSchema = arrow.ArrowSchema;
const ArrowArray = arrow.ArrowArray;
const WriterError = types.WriterError;
const Validity = write_values.Validity;
const formatOf = import.formatOf;
const arrowDecimalWidth = import.arrowDecimalWidth;
const max_arrow_depth = import.max_arrow_depth;
const native_endian = @import("builtin").cpu.arch.endian();

/// The errors of the Arrow writes: `error.UnsupportedType` refuses a dictionary-encoded array.
pub const ArrowWriteError = WriterError || error{UnsupportedType};

/// Write Arrow arrays as a Parquet row group, one array for each column of the writer.
/// The Writer must be initialized with matching ColumnDefs (use importSchemaFromArrow), and
/// none of its columns may be written yet. The arrays, and the children of a struct, have the
/// names of the columns and fields, in their order, and formats whose values the columns take
/// (see `leafFits`); otherwise the call returns `error.TypeMismatch`.
///
/// The row group is written whole or not at all: after an error the writer has no columns, and
/// the call can be repeated. What it had already written stays in the file as unused bytes.
pub fn writeRowGroupFromArrow(
    writer: *Writer,
    allocator: Allocator,
    arrays: []const ArrowArray,
    schemas: []const ArrowSchema,
) ArrowWriteError!void {
    if (arrays.len != schemas.len) return error.InvalidColumnIndex;

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const checked = arena.allocator().alloc(ArrowArray, arrays.len) catch return error.OutOfMemory;
    const checked_schemas = arena.allocator().alloc(*const ArrowSchema, arrays.len) catch return error.OutOfMemory;
    for (checked, checked_schemas, arrays, schemas) |*out, *out_sch, *arr, *sch| {
        const len = safe.castTo(usize, arr.length) catch return error.TypeMismatch;
        out.* = try checkedArray(arena.allocator(), arr, sch, 0, len, 0);
        out_sch.* = sch;
    }
    return writeColumns(writer, allocator, checked, checked_schemas);
}

/// Like `writeRowGroupFromArrow`, for a batch: a struct array ("+s") whose children are the
/// columns. The struct's offset and length apply to them. A row cannot be null, so a null
/// struct entry returns `error.NullInRequiredColumn`.
pub fn writeRowGroupFromBatch(
    writer: *Writer,
    allocator: Allocator,
    batch: *const ArrowArray,
    schema: *const ArrowSchema,
) ArrowWriteError!void {
    if (!std.mem.eql(u8, std.mem.sliceTo(schema.format, 0), "+s")) return error.TypeMismatch;
    const len = safe.castTo(usize, batch.length) catch return error.TypeMismatch;

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const rows = try checkedArray(arena.allocator(), batch, schema, 0, len, 0);
    const validity: Validity = .of(rows);
    for (0..len) |i| if (!validity.has(i)) return error.NullInRequiredColumn;

    const n = safe.castTo(usize, rows.n_children) catch unreachable; // checked by `checkedArray`
    const columns = arena.allocator().alloc(ArrowArray, n) catch return error.OutOfMemory;
    const schemas = arena.allocator().alloc(*const ArrowSchema, n) catch return error.OutOfMemory;
    for (columns, schemas, 0..) |*column, *sch, i| {
        column.* = rows.children.?[i].*;
        sch.* = schema.children.?[i];
    }
    return writeColumns(writer, allocator, columns, schemas);
}

/// Writes the arrays of `checkedArray`, one for each column, as a row group.
fn writeColumns(
    writer: *Writer,
    allocator: Allocator,
    arrays: []const ArrowArray,
    schemas: []const *const ArrowSchema,
) ArrowWriteError!void {
    if (arrays.len != writer.columns.len) return error.InvalidColumnIndex;
    if (writer.state == .closed) return error.InvalidState;
    // Also keeps the columns of other calls out of the reach of `discardColumns`.
    if (writer.num_rows != null) return error.ColumnAlreadyWritten;
    for (schemas, writer.columns) |sch, column| if (!columnFits(sch, column)) return error.TypeMismatch;

    errdefer writer.discardColumns();
    for (arrays, schemas, 0..) |arr, sch, col_idx| {
        try write_values.writeArrowColumnToParquet(writer, allocator, col_idx, arr, sch.*);
    }
}


/// How an Arrow format lays out its buffers. The null format has none and no column holds it.
const ArrowLayout = union(enum) {
    bits,
    fixed: usize,
    /// Offsets of 4 or 8 bytes and a data buffer.
    bytes: usize,
    /// Offsets of 4 or 8 bytes and one child; `map` requires the child to be a struct of two.
    list: struct { offset_bytes: usize, map: bool },
    struct_,

    fn of(fmt: []const u8) ?ArrowLayout {
        if (std.mem.eql(u8, fmt, "b")) return .bits;
        if (std.mem.eql(u8, fmt, "u") or std.mem.eql(u8, fmt, "z")) return .{ .bytes = 4 };
        if (std.mem.eql(u8, fmt, "U") or std.mem.eql(u8, fmt, "Z")) return .{ .bytes = 8 };
        if (std.mem.eql(u8, fmt, "+l")) return .{ .list = .{ .offset_bytes = 4, .map = false } };
        if (std.mem.eql(u8, fmt, "+L")) return .{ .list = .{ .offset_bytes = 8, .map = false } };
        if (std.mem.eql(u8, fmt, "+m")) return .{ .list = .{ .offset_bytes = 4, .map = true } };
        if (std.mem.eql(u8, fmt, "+s")) return .struct_;
        if (fixedWidthOf(fmt)) |w| return if (w == 0) null else .{ .fixed = w };
        return null;
    }

    fn bufferCount(self: ArrowLayout) usize {
        return switch (self) {
            .struct_ => 1,
            .bits, .fixed, .list => 2,
            .bytes => 3,
        };
    }
};

/// The entries `start .. start + count` of `arr`, counted from `arr.offset`, as an array that
/// the column writers can read without a check: it has offset 0 and holds these entries only,
/// at every level, and has all the buffers of its format, where only the validity can be null.
/// Lists and maps address their children from 0.
///
/// Returns `error.UnsupportedType` for a dictionary-encoded array, and `error.TypeMismatch`
/// when the entries cannot be read through `sch` without leaving `arr`: a length or an offset
/// is negative or out of range, there are fewer buffers or other
/// children than the format has, a buffer that the entries use is null, or offsets decrease.
/// The size of a byte-array data buffer is not part of the Arrow C interface, so the last
/// offset is not checked against it.
///
/// Buffers are those of `arr` where they fit, and otherwise allocated in `arena`.
pub fn checkedArray(arena: Allocator, arr: *const ArrowArray, sch: *const ArrowSchema, start: usize, count: usize, depth: usize) ArrowWriteError!ArrowArray {
    if (depth > max_arrow_depth) return error.TypeMismatch;
    if (arr.dictionary != null) return error.UnsupportedType;
    const fmt = try formatOf(sch);
    const layout = ArrowLayout.of(fmt) orelse return error.TypeMismatch;
    const off = safe.castTo(usize, arr.offset) catch return error.TypeMismatch;
    const len = safe.castTo(usize, arr.length) catch return error.TypeMismatch;
    // The interface counts entries in int64, the offset included.
    _ = std.math.add(i64, arr.offset, arr.length) catch return error.TypeMismatch;
    if (start > len or count > len - start) return error.TypeMismatch;
    const first = std.math.add(usize, off, start) catch return error.IntegerOverflow;
    const end = std.math.add(usize, first, count) catch return error.IntegerOverflow;

    const nb = safe.castTo(usize, arr.n_buffers) catch return error.TypeMismatch;
    const nc = safe.castTo(usize, arr.n_children) catch return error.TypeMismatch;
    // Fewer buffers than the format uses would be read past; more are not read.
    if (nb < layout.bufferCount()) return error.TypeMismatch;
    if (nb > 0 and @intFromPtr(arr.buffers) == 0) return error.TypeMismatch;
    if (arr.n_children != sch.n_children) return error.TypeMismatch;
    if (nc > 0 and (arr.children == null or sch.children == null)) return error.TypeMismatch;

    const buffers = arena.alloc(?*anyopaque, layout.bufferCount()) catch return error.OutOfMemory;
    // An array without entries may leave its buffers null, also the offsets.
    @memset(buffers, @ptrCast(@constCast(&empty_buffer)));
    buffers[0] = if (count == 0) null else if (arr.buffers[0]) |b| try shiftedBitmap(arena, @ptrCast(b), first, count) else null;
    const children = arena.alloc(*ArrowArray, nc) catch return error.OutOfMemory;
    for (children) |*child| child.* = arena.create(ArrowArray) catch return error.OutOfMemory;

    switch (layout) {
        .bits => if (count > 0) {
            buffers[1] = try shiftedBitmap(arena, @ptrCast(arr.buffers[1] orelse return error.TypeMismatch), first, count);
        },
        .fixed => |w| if (count > 0) {
            const values: [*]u8 = @ptrCast(arr.buffers[1] orelse return error.TypeMismatch);
            _ = std.math.mul(usize, end, w) catch return error.IntegerOverflow;
            buffers[1] = values + first * w;
        },
        .bytes => |ob| if (count > 0) {
            const range = try offsetRange(arr, ob, first, end);
            const offsets: [*]u8 = @ptrCast(arr.buffers[1].?); // `offsetRange` has read it
            buffers[1] = offsets + first * ob;
            if (range.last > range.first) buffers[2] = arr.buffers[2] orelse return error.TypeMismatch;
        },
        .list => |l| {
            if (nc != 1) return error.TypeMismatch;
            const range: OffsetRange = if (count > 0) try offsetRange(arr, l.offset_bytes, first, end) else .{ .first = 0, .last = 0 };
            if (count > 0) buffers[1] = switch (l.offset_bytes) {
                4 => try offsetsFromZero(i32, arena, arr, first, count),
                else => try offsetsFromZero(i64, arena, arr, first, count),
            };
            const child = arr.children.?[0];
            const child_sch = sch.children.?[0];
            if (l.map) {
                if (!std.mem.eql(u8, std.mem.sliceTo(child_sch.format, 0), "+s") or child_sch.n_children != 2) return error.TypeMismatch;
            }
            children[0].* = try checkedArray(arena, child, child_sch, range.first, range.last - range.first, depth + 1);
        },
        // A struct's offset applies to its children.
        .struct_ => for (children, 0..) |child, i| {
            child.* = try checkedArray(arena, arr.children.?[i], sch.children.?[i], first, count, depth + 1);
        },
    }
    return .{
        .length = safe.castTo(i64, count) catch return error.IntegerOverflow,
        .null_count = -1,
        .offset = 0,
        .n_buffers = safe.castTo(i64, buffers.len) catch unreachable, // at most 3
        .n_children = arr.n_children,
        .buffers = buffers.ptr,
        .children = children.ptr,
        .dictionary = null,
        .release = null,
        .private_data = null,
    };
}

const OffsetRange = struct { first: usize, last: usize };

/// The offsets of list entries `first .. first + count` of `arr`, which `offsetRange` has
/// checked, less the first of them.
fn offsetsFromZero(comptime Offset: type, arena: Allocator, arr: *const ArrowArray, first: usize, count: usize) error{OutOfMemory}!*anyopaque {
    const all: [*]align(1) Offset = @ptrCast(arr.buffers[1].?);
    const offsets = all + first;
    if (offsets[0] == 0) return @ptrCast(offsets);
    const out = try arena.alloc(Offset, count + 1);
    for (out, offsets) |*to, from| to.* = from - offsets[0];
    return @ptrCast(out.ptr);
}

/// The first and last offsets of entries `first .. end` of a byte-array or list array, after
/// checking that the offsets buffer is present and the offsets are non-negative and do not
/// decrease.
fn offsetRange(arr: *const ArrowArray, offset_bytes: usize, first: usize, end: usize) WriterError!OffsetRange {
    const raw: [*]const u8 = @ptrCast(arr.buffers[1] orelse return error.TypeMismatch);
    _ = std.math.mul(usize, end +| 1, offset_bytes) catch return error.IntegerOverflow;
    var prev: usize = 0;
    var first_offset: usize = 0;
    for (first..end + 1) |i| {
        const v: i64 = if (offset_bytes == 4)
            std.mem.readInt(i32, raw[i * 4 ..][0..4], native_endian)
        else
            std.mem.readInt(i64, raw[i * 8 ..][0..8], native_endian);
        const o = safe.castTo(usize, v) catch return error.TypeMismatch;
        if (i == first) first_offset = o else if (o < prev) return error.TypeMismatch;
        prev = o;
    }
    return .{ .first = first_offset, .last = prev };
}

/// Bytes per entry of an Arrow format with one fixed-width values buffer, or null.
fn fixedWidthOf(fmt: []const u8) ?usize {
    if (fmt.len == 1) return switch (fmt[0]) {
        'c', 'C' => 1,
        's', 'S', 'e' => 2,
        'i', 'I', 'f' => 4,
        'l', 'L', 'g' => 8,
        else => null,
    };
    if (std.mem.eql(u8, fmt, "tdD") or std.mem.eql(u8, fmt, "tts") or std.mem.eql(u8, fmt, "ttm") or std.mem.eql(u8, fmt, "tiM")) return 4;
    if (std.mem.eql(u8, fmt, "tdm") or std.mem.eql(u8, fmt, "ttu") or std.mem.eql(u8, fmt, "ttn") or std.mem.eql(u8, fmt, "tiD")) return 8;
    if (std.mem.eql(u8, fmt, "tin")) return 16;
    if (std.mem.startsWith(u8, fmt, "ts") or std.mem.startsWith(u8, fmt, "tD")) return 8;
    if (std.mem.startsWith(u8, fmt, "d:")) return arrowDecimalWidth(fmt) catch null;
    if (std.mem.startsWith(u8, fmt, "w:")) return std.fmt.parseInt(usize, fmt[2..], 10) catch null;
    return null;
}

/// Zeros standing in for the buffers of an array without entries: one offset of 0 of either width.
const empty_buffer: [16]u8 align(16) = @splat(0);

/// Bits `off` to `off + n` of `bits`, starting at bit 0 of a new bitmap.
fn shiftedBitmap(arena: Allocator, bits: [*]const u8, off: usize, n: usize) error{OutOfMemory}!*anyopaque {
    if (off % 8 == 0) return @ptrCast(@constCast(bits + off / 8));
    const out = arena.alloc(u8, (n + 7) / 8) catch return error.OutOfMemory;
    @memset(out, 0);
    for (0..n) |i| {
        const j = off + i;
        if ((bits[j / 8] >> @intCast(j % 8)) & 1 == 1) out[i / 8] |= @as(u8, 1) << @intCast(i % 8);
    }
    return @ptrCast(out.ptr);
}
