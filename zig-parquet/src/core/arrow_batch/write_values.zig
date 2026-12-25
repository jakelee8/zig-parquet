//! Writes one checked Arrow array into its column: the conversion of Arrow values.

const std = @import("std");
const safe = @import("../safe.zig");
const format = @import("../format.zig");
const arrow = @import("../arrow.zig");
const types = @import("../types.zig");
const value_mod = @import("../value.zig");
const schema_mod = @import("../schema.zig");
const map_encoder = @import("../map_encoder.zig");
const Writer = @import("../writer.zig").Writer;
const arrowDecimalWidth = @import("import.zig").arrowDecimalWidth;
const fits = @import("fits.zig");

const Allocator = std.mem.Allocator;
const ArrowSchema = arrow.ArrowSchema;
const ArrowArray = arrow.ArrowArray;
const Value = value_mod.Value;
const SchemaNode = schema_mod.SchemaNode;
const Optional = types.Optional;
const WriterError = types.WriterError;
const MapEntry = map_encoder.MapEntry;
const leafTypeOf = fits.leafTypeOf;
const isList = fits.isList;

pub fn writeArrowColumnToParquet(
    writer: *Writer,
    allocator: Allocator,
    col_idx: usize,
    arr: ArrowArray,
    sch: ArrowSchema,
) WriterError!void {
    if (writer.columns[col_idx].schema_node) |node| {
        return writeNestedColumnFromArrow(writer, allocator, col_idx, node, arr, sch);
    }

    const fmt = std.mem.sliceTo(sch.format, 0);
    if (isList(fmt)) return writeListFromArrow(writer, allocator, col_idx, arr, sch);
    if (std.mem.eql(u8, fmt, "+s")) return writeStructFromArrow(writer, allocator, col_idx, arr, sch);
    if (std.mem.eql(u8, fmt, "+m")) return writeMapFromArrow(writer, allocator, col_idx, arr, sch);

    const column = &writer.columns[col_idx];
    const sink: ColumnSink = .{ .writer = writer, .allocator = allocator, .col_idx = col_idx, .values = arr };
    // `readLeaf` reads decimals as integers; other storage takes their bytes.
    if (std.mem.startsWith(u8, fmt, "d:") and column.type_ == .fixed_len_byte_array) {
        const width = safe.castTo(usize, column.type_length orelse return error.InvalidFixedLength) catch return error.IntegerOverflow;
        const data = try decimalBytes(allocator, arr, fmt, width);
        defer allocator.free(data);
        return sink.write(FixedBytesReader{ .data = data.ptr, .width = width });
    }
    return readLeaf(arr, fmt, column.type_, .ofColumn(writer, col_idx), sink);
}

// ============================================================================
// Nested Write: Arrow LIST/STRUCT/MAP → Parquet
// ============================================================================

fn writeNestedColumnFromArrow(
    writer: *Writer,
    allocator: Allocator,
    col_idx: usize,
    node: *const SchemaNode,
    arr: ArrowArray,
    sch: ArrowSchema,
) WriterError!void {
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const arena_alloc = arena.allocator();

    const n = safe.castTo(usize, arr.length) catch return error.IntegerOverflow;
    var values = arena_alloc.alloc(Value, n) catch return error.OutOfMemory;

    for (0..n) |i| values[i] = try arrowToValue(arena_alloc, arr, sch, node, i);

    try writer.writeNestedColumn(col_idx, values);
}

/// `optional_node` is the schema node that the value is written to, which `nodeFits`.
fn arrowToValue(allocator: Allocator, arr: ArrowArray, sch: ArrowSchema, optional_node: *const SchemaNode, idx: usize) WriterError!Value {
    const fmt = std.mem.sliceTo(sch.format, 0);
    if (!Validity.of(arr).has(idx)) return .null_val;
    const node = optional_node.unwrapOptional();
    return switch (node.*) {
        .list => |element| if (std.mem.eql(u8, fmt, "+L"))
            arrowListToValue(i64, allocator, arr, sch, element, idx)
        else
            arrowListToValue(i32, allocator, arr, sch, element, idx),
        .struct_ => |s| arrowStructToValue(allocator, arr, sch, s.fields, idx),
        .map => |map| arrowMapToValue(allocator, arr, sch, map.key, map.value, idx),
        else => arrowLeafToValue(allocator, arr, fmt, node, idx),
    };
}

/// The value of entry `idx`, which is not null, of the leaf `node`, which `leafFits`.
/// `allocator` holds the bytes of FIXED_LEN_BYTE_ARRAY decimals.
fn arrowLeafToValue(allocator: Allocator, arr: ArrowArray, fmt: []const u8, node: *const SchemaNode, idx: usize) WriterError!Value {
    const to = leafTypeOf(node);
    const fixed = to.physical == .fixed_len_byte_array;
    // `readLeaf` reads decimals as integers; other storage takes their bytes.
    if (std.mem.startsWith(u8, fmt, "d:") and fixed) {
        const src_width = arrowDecimalWidth(fmt) catch return error.TypeMismatch;
        const width = safe.castTo(usize, to.type_length orelse return error.InvalidFixedLength) catch return error.IntegerOverflow;
        const bytes = allocator.alloc(u8, width) catch return error.OutOfMemory;
        if (!intToBigEndian(arrowDecimalAt(@ptrCast(arr.buffers[1].?), src_width, idx), bytes)) return error.IntegerOverflow;
        return .{ .fixed_bytes_val = bytes };
    }
    var value: Value = undefined;
    const sink: ValueSink = .{ .idx = idx, .fixed = fixed, .out = &value };
    try readLeaf(arr, fmt, to.physical, .of(to.physical, to.logical, null), sink);
    return value;
}

/// Stores the value of entry `idx` that `readLeaf` reads.
const ValueSink = struct {
    idx: usize,
    /// Whether the column stores FIXED_LEN_BYTE_ARRAY.
    fixed: bool,
    out: *Value,

    fn write(self: ValueSink, reader: anytype) WriterError!void {
        const value = try reader.get(self.idx);
        self.out.* = switch (@TypeOf(reader).Value) {
            bool => .{ .bool_val = value },
            i32 => .{ .int32_val = value },
            i64 => .{ .int64_val = value },
            f32 => .{ .float_val = value },
            f64 => .{ .double_val = value },
            []const u8 => if (self.fixed) .{ .fixed_bytes_val = value } else .{ .bytes_val = value },
            else => unreachable,
        };
    }
};

/// The child entries of list or map `idx` of `arr`, whose offsets are of type `Offset`.
fn listRange(comptime Offset: type, arr: ArrowArray, idx: usize) WriterError!struct { start: usize, len: usize } {
    const offsets: [*]align(1) const Offset = @ptrCast(arr.buffers[1].?);
    const start = safe.castTo(usize, offsets[idx]) catch return error.IntegerOverflow;
    const end = safe.castTo(usize, offsets[idx + 1]) catch return error.IntegerOverflow;
    if (end < start) return error.InvalidSchema;
    return .{ .start = start, .len = end - start };
}

fn arrowListToValue(comptime Offset: type, allocator: Allocator, arr: ArrowArray, sch: ArrowSchema, element: *const SchemaNode, idx: usize) WriterError!Value {
    const child_arr = arr.children.?[0];
    const child_sch = sch.children.?[0];

    const range = try listRange(Offset, arr, idx);
    const elems = allocator.alloc(Value, range.len) catch return error.OutOfMemory;
    for (elems, range.start..) |*elem, j| {
        elem.* = try arrowToValue(allocator, child_arr.*, child_sch.*, element, j);
    }
    return .{ .list_val = elems };
}

fn arrowStructToValue(allocator: Allocator, arr: ArrowArray, sch: ArrowSchema, node_fields: []const SchemaNode.Field, idx: usize) WriterError!Value {
    const fields = allocator.alloc(Value.FieldValue, node_fields.len) catch return error.OutOfMemory;
    for (fields, node_fields, arr.children.?, sch.children.?) |*field, node_field, child_arr, child_sch| {
        field.* = .{
            .name = node_field.name,
            .value = try arrowToValue(allocator, child_arr.*, child_sch.*, node_field.node, idx),
        };
    }
    return .{ .struct_val = fields };
}

fn arrowMapToValue(allocator: Allocator, arr: ArrowArray, sch: ArrowSchema, key_node: *const SchemaNode, value_node: *const SchemaNode, idx: usize) WriterError!Value {
    const arrays = arr.children.?[0].children.?;
    const schemas = sch.children.?[0].children.?;

    const range = try listRange(i32, arr, idx);
    const entries = allocator.alloc(Value.MapEntryValue, range.len) catch return error.OutOfMemory;
    for (entries, range.start..) |*entry, j| {
        entry.* = .{
            .key = try arrowToValue(allocator, arrays[0].*, schemas[0].*, key_node, j),
            .value = try arrowToValue(allocator, arrays[1].*, schemas[1].*, value_node, j),
        };
    }
    return .{ .map_val = entries };
}

fn writeListFromArrow(
    writer: *Writer,
    allocator: Allocator,
    col_idx: usize,
    arr: ArrowArray,
    sch: ArrowSchema,
) WriterError!void {
    const child_arr = arr.children.?[0];
    const child_sch = sch.children.?[0];

    const large = std.mem.eql(u8, std.mem.sliceTo(sch.format, 0), "+L");
    const sink: ListSink = .{ .writer = writer, .allocator = allocator, .col_idx = col_idx, .lists = arr, .large = large, .elements = child_arr.* };
    try readLeaf(child_arr.*, std.mem.sliceTo(child_sch.format, 0), writer.columns[col_idx].type_, .ofColumn(writer, col_idx), sink);
}

/// Writes a list column whose elements `readLeaf` reads.
const ListSink = struct {
    writer: *Writer,
    allocator: Allocator,
    col_idx: usize,
    lists: ArrowArray,
    /// Whether the lists have 64-bit offsets.
    large: bool,
    elements: ArrowArray,

    fn write(self: ListSink, reader: anytype) WriterError!void {
        const T = @TypeOf(reader).Value;
        const n = safe.castTo(usize, self.lists.length) catch return error.IntegerOverflow;

        const lists = self.allocator.alloc(Optional([]const Optional(T)), n) catch return error.OutOfMemory;
        defer self.allocator.free(lists);
        const element_count = safe.castTo(usize, self.elements.length) catch return error.IntegerOverflow;
        const elements = self.allocator.alloc(Optional(T), element_count) catch return error.OutOfMemory;
        defer self.allocator.free(elements);

        const list_validity: Validity = .of(self.lists);
        const validity: Validity = .of(self.elements);
        for (lists, 0..) |*list, i| {
            if (!list_validity.has(i)) {
                // What the elements hold under a null list is not a value of the column.
                list.* = .null_value;
                continue;
            }
            const range = if (self.large) try listRange(i64, self.lists, i) else try listRange(i32, self.lists, i);
            const items = elements[range.start..][0..range.len];
            for (items, range.start..) |*element, j| {
                element.* = if (validity.has(j)) .{ .value = try reader.get(j) } else .null_value;
            }
            list.* = .{ .value = items };
        }
        try self.writer.writeListColumn(T, self.col_idx, lists);
    }
};

/// Which entries of an array are not null.
pub const Validity = struct {
    /// Null when every entry is valid.
    bits: ?[*]const u8,

    pub fn of(arr: ArrowArray) Validity {
        return .{ .bits = @ptrCast(arr.buffers[0]) };
    }

    pub fn has(self: Validity, idx: usize) bool {
        const bits = self.bits orelse return true;
        return bits[idx / 8] >> @truncate(idx) & 1 == 1; // the low 3 bits of `idx`
    }
};

/// Calls `sink.write` with the reader of `arr`, an array of `checkedArray` with the leaf format
/// `fmt`. A reader's `get` returns the Parquet value of an entry that is not null, or
/// `error.IntegerOverflow` when the column cannot hold it. `physical` and `ints` say what the
/// column stores. Decimals are read as the integers of INT32 and INT64 columns; the caller
/// converts those of FIXED_LEN_BYTE_ARRAY columns.
fn readLeaf(arr: ArrowArray, fmt: []const u8, physical: format.PhysicalType, ints: IntTarget, sink: anytype) WriterError!void {
    if (fmt.len == 1) return switch (fmt[0]) {
        'b' => sink.write(BitReader{ .bits = @ptrCast(arr.buffers[1].?) }),
        'c' => sink.write(CastReader(i8, i32).of(arr)),
        'C' => sink.write(CastReader(u8, i32).of(arr)),
        's' => sink.write(CastReader(i16, i32).of(arr)),
        'S' => sink.write(CastReader(u16, i32).of(arr)),
        'i' => sink.write(PlainReader(i32).of(arr)),
        'I' => switch (ints) {
            .unsigned32 => sink.write(PlainReader(i32).of(arr)),
            .int32 => sink.write(CastReader(u32, i32).of(arr)),
            .int64, .unsigned64 => sink.write(CastReader(u32, i64).of(arr)),
        },
        'l' => sink.write(PlainReader(i64).of(arr)),
        'L' => if (ints == .unsigned64)
            sink.write(PlainReader(i64).of(arr))
        else
            sink.write(CastReader(u64, i64).of(arr)),
        'e' => sink.write(FixedBytesReader{ .data = @ptrCast(arr.buffers[1].?), .width = 2 }),
        'f' => sink.write(PlainReader(f32).of(arr)),
        'g' => sink.write(PlainReader(f64).of(arr)),
        'u', 'z' => sink.write(BytesReader(i32).of(arr)),
        'U', 'Z' => sink.write(BytesReader(i64).of(arr)),
        else => error.TypeMismatch,
    };

    // Date, time, timestamp, fixed binary and decimal
    if (std.mem.eql(u8, fmt, "tdD") or std.mem.eql(u8, fmt, "ttm")) return sink.write(PlainReader(i32).of(arr));
    if (std.mem.eql(u8, fmt, "tdm")) return sink.write(ValueReader(i64, i32, date64ToDays).of(arr));
    if (std.mem.eql(u8, fmt, "tts")) return sink.write(ValueReader(i32, i32, secondsToMillis(i32)).of(arr));
    if (std.mem.eql(u8, fmt, "ttu") or std.mem.eql(u8, fmt, "ttn")) return sink.write(PlainReader(i64).of(arr));
    if (fmt.len >= 4 and std.mem.eql(u8, fmt[0..2], "ts")) {
        if (fmt[2] == 's') return sink.write(ValueReader(i64, i64, secondsToMillis(i64)).of(arr));
        return sink.write(PlainReader(i64).of(arr));
    }
    if (std.mem.startsWith(u8, fmt, "w:")) {
        const width = std.fmt.parseInt(usize, fmt[2..], 10) catch return error.TypeMismatch;
        return sink.write(FixedBytesReader{ .data = @ptrCast(arr.buffers[1].?), .width = width });
    }
    if (std.mem.startsWith(u8, fmt, "d:")) {
        const width = arrowDecimalWidth(fmt) catch return error.TypeMismatch;
        return switch (physical) {
            .int32 => sink.write(DecimalReader(i32){ .data = @ptrCast(arr.buffers[1].?), .width = width }),
            .int64 => sink.write(DecimalReader(i64){ .data = @ptrCast(arr.buffers[1].?), .width = width }),
            else => error.TypeMismatch,
        };
    }
    return error.TypeMismatch;
}

/// Reads entries of type `Src` through `convert`.
fn ValueReader(comptime Src: type, comptime Dst: type, comptime convert: fn (Src) error{IntegerOverflow}!Dst) type {
    return struct {
        data: [*]align(1) const Src,

        const Value = Dst;

        fn of(arr: ArrowArray) @This() {
            return .{ .data = @ptrCast(arr.buffers[1].?) };
        }

        fn get(self: @This(), idx: usize) error{IntegerOverflow}!Dst {
            return convert(self.data[idx]);
        }
    };
}

const BitReader = struct {
    bits: [*]const u8,

    const Value = bool;

    fn get(self: BitReader, idx: usize) error{IntegerOverflow}!bool {
        return arrow.getBit(self.bits[0 .. idx / 8 + 1], idx);
    }
};

fn BytesReader(comptime Offset: type) type {
    return struct {
        offsets: [*]align(1) const Offset,
        data: [*]const u8,

        const Value = []const u8;

        fn of(arr: ArrowArray) @This() {
            return .{ .offsets = @ptrCast(arr.buffers[1].?), .data = @ptrCast(arr.buffers[2].?) };
        }

        fn get(self: @This(), idx: usize) error{IntegerOverflow}![]const u8 {
            return self.data[try safe.cast(self.offsets[idx])..try safe.cast(self.offsets[idx + 1])];
        }
    };
}

const FixedBytesReader = struct {
    data: [*]const u8,
    width: usize,

    const Value = []const u8;

    fn get(self: FixedBytesReader, idx: usize) error{IntegerOverflow}![]const u8 {
        return self.data[idx * self.width ..][0..self.width];
    }
};

/// Reads decimals as the integers that INT32 and INT64 columns store.
fn DecimalReader(comptime T: type) type {
    return struct {
        data: [*]const u8,
        width: usize,

        const Value = T;

        fn get(self: @This(), idx: usize) error{IntegerOverflow}!T {
            return std.math.cast(T, arrowDecimalAt(self.data, self.width, idx)) orelse error.IntegerOverflow;
        }
    };
}

/// Reads entries as they are.
fn PlainReader(comptime T: type) type {
    return CastReader(T, T);
}

/// Reads entries of type `Src` as `Dst`, or returns `error.IntegerOverflow`.
fn CastReader(comptime Src: type, comptime Dst: type) type {
    return ValueReader(Src, Dst, struct {
        fn convert(value: Src) error{IntegerOverflow}!Dst {
            return if (Src == Dst) value else safe.castTo(Dst, value);
        }
    }.convert);
}

fn date64ToDays(millis: i64) error{IntegerOverflow}!i32 {
    return safe.castTo(i32, @divTrunc(millis, 86_400_000));
}

fn secondsToMillis(comptime T: type) fn (T) error{IntegerOverflow}!T {
    return struct {
        fn convert(seconds: T) error{IntegerOverflow}!T {
            return std.math.mul(T, seconds, 1000) catch error.IntegerOverflow;
        }
    }.convert;
}

fn writeStructFromArrow(
    writer: *Writer,
    allocator: Allocator,
    col_idx: usize,
    arr: ArrowArray,
    sch: ArrowSchema,
) WriterError!void {
    const n = safe.castTo(usize, arr.length) catch return error.IntegerOverflow;
    const fields = writer.columns[col_idx].struct_fields.?; // `columnFits`

    const parent_nulls = allocator.alloc(bool, n) catch return error.OutOfMemory;
    defer allocator.free(parent_nulls);
    const validity: Validity = .of(arr);
    for (parent_nulls, 0..) |*parent_null, i| parent_null.* = !validity.has(i);

    for (fields, arr.children.?, sch.children.?, 0..) |field, child_arr, child_sch, field_idx| {
        const sink: FieldSink = .{ .writer = writer, .allocator = allocator, .col_idx = col_idx, .field_idx = field_idx, .values = child_arr.*, .parent_nulls = parent_nulls };
        try readLeaf(child_arr.*, std.mem.sliceTo(child_sch.format, 0), field.type_, .of(field.type_, field.logical_type, null), sink);
    }
}

/// Writes a field of a struct column whose values `readLeaf` reads.
const FieldSink = struct {
    writer: *Writer,
    allocator: Allocator,
    col_idx: usize,
    field_idx: usize,
    values: ArrowArray,
    parent_nulls: []const bool,

    fn write(self: FieldSink, reader: anytype) WriterError!void {
        const T = @TypeOf(reader).Value;
        const values = self.allocator.alloc(?T, self.parent_nulls.len) catch return error.OutOfMemory;
        defer self.allocator.free(values);
        const validity: Validity = .of(self.values);
        for (values, self.parent_nulls, 0..) |*value, parent_null, i| {
            // `writeStructField` does not read a value under a null struct, so one that the
            // column cannot hold is no error.
            value.* = if (!validity.has(i)) null else reader.get(i) catch |e| if (parent_null) null else return e;
        }
        try self.writer.writeStructField(T, self.col_idx, self.field_idx, values, self.parent_nulls);
    }
};

/// Arrow decimal entry `i`: little-endian two's complement of `width` bytes.
pub fn arrowDecimalAt(data: [*]const u8, width: usize, i: usize) i256 {
    return switch (width) {
        4 => std.mem.readInt(i32, data[i * 4 ..][0..4], .little),
        8 => std.mem.readInt(i64, data[i * 8 ..][0..8], .little),
        16 => std.mem.readInt(i128, data[i * 16 ..][0..16], .little),
        else => std.mem.readInt(i256, data[i * 32 ..][0..32], .little),
    };
}

/// Writes `v` as big-endian two's complement into `out`, or returns false when it does not fit.
fn intToBigEndian(v: i256, out: []u8) bool {
    var u: u256 = @bitCast(v);
    var k = out.len;
    while (k > 0) {
        k -= 1;
        out[k] = @truncate(u);
        u = @bitCast(@as(i256, @bitCast(u)) >> 8);
    }
    // What is left must be the sign extension of the bytes written.
    const sign_ok = if (out.len > 0) (out[0] & 0x80 != 0) == (v < 0) else v == 0;
    const rest: i256 = @bitCast(u);
    return sign_ok and rest == (if (v < 0) @as(i256, -1) else 0);
}

/// The values of Arrow decimal array `arr` (format `fmt`) as big-endian numbers of `width`
/// bytes each, which the caller frees. Null entries are 0. A value that does not fit returns
/// `error.IntegerOverflow`.
fn decimalBytes(allocator: Allocator, arr: ArrowArray, fmt: []const u8, width: usize) WriterError![]u8 {
    const src_width = arrowDecimalWidth(fmt) catch return error.TypeMismatch;
    const n = safe.castTo(usize, arr.length) catch return error.IntegerOverflow;
    const data = allocator.alloc(u8, std.math.mul(usize, n, width) catch return error.IntegerOverflow) catch return error.OutOfMemory;
    errdefer allocator.free(data);
    @memset(data, 0);
    const validity: Validity = .of(arr);
    const src: [*]const u8 = @ptrCast(arr.buffers[1].?);
    for (0..n) |i| {
        if (!validity.has(i)) continue;
        if (!intToBigEndian(arrowDecimalAt(src, src_width, i), data[i * width ..][0..width])) return error.IntegerOverflow;
    }
    return data;
}

fn writeMapFromArrow(
    writer: *Writer,
    allocator: Allocator,
    col_idx: usize,
    arr: ArrowArray,
    sch: ArrowSchema,
) WriterError!void {
    const column = &writer.columns[col_idx];
    const value_type = column.map_value_type.?; // `columnFits`
    // Arrow maps of keys of other types are not written from flat columns.
    switch (column.type_) {
        inline .int32, .int64, .byte_array => |key_type| switch (value_type) {
            inline .boolean, .int32, .int64, .float, .double, .byte_array => |v| try writeMapOf(LeafValue(key_type), LeafValue(v), writer, allocator, col_idx, arr, sch),
            else => return error.TypeMismatch,
        },
        else => return error.TypeMismatch,
    }
}

/// The Zig type of the values of a map leaf of a physical type.
fn LeafValue(comptime physical: format.PhysicalType) type {
    return switch (physical) {
        .boolean => bool,
        .int32 => i32,
        .int64 => i64,
        .float => f32,
        .double => f64,
        .byte_array => []const u8,
        else => unreachable,
    };
}

/// `writeMapFromArrow` for the Zig types of the column's keys and values. Each side is read by
/// itself, so that no code is compiled for a pair of readers.
fn writeMapOf(
    comptime K: type,
    comptime V: type,
    writer: *Writer,
    allocator: Allocator,
    col_idx: usize,
    arr: ArrowArray,
    sch: ArrowSchema,
) WriterError!void {
    const column = &writer.columns[col_idx];
    const kv_arr = arr.children.?[0].children.?;
    const kv_sch = sch.children.?[0].children.?;
    const entry_count = safe.castTo(usize, kv_arr[0].length) catch return error.IntegerOverflow;

    const keys = allocator.alloc(Optional(K), entry_count) catch return error.OutOfMemory;
    defer allocator.free(keys);
    const key_sink: EntrySink(K) = .{ .maps = arr, .entries = kv_arr[0].*, .out = keys };
    try readLeaf(kv_arr[0].*, std.mem.sliceTo(kv_sch[0].format, 0), column.type_, .ofColumn(writer, col_idx), key_sink);

    const values = allocator.alloc(Optional(V), entry_count) catch return error.OutOfMemory;
    defer allocator.free(values);
    const value_type = column.map_value_type.?; // `columnFits`
    const value_sink: EntrySink(V) = .{ .maps = arr, .entries = kv_arr[1].*, .out = values };
    try readLeaf(kv_arr[1].*, std.mem.sliceTo(kv_sch[1].format, 0), value_type, .of(value_type, column.map_value_logical_type, null), value_sink);

    const n = safe.castTo(usize, arr.length) catch return error.IntegerOverflow;
    const maps = allocator.alloc(Optional([]const MapEntry(K, V)), n) catch return error.OutOfMemory;
    defer allocator.free(maps);
    const entries = allocator.alloc(MapEntry(K, V), entry_count) catch return error.OutOfMemory;
    defer allocator.free(entries);

    const map_validity: Validity = .of(arr);
    for (maps, 0..) |*map, i| {
        if (!map_validity.has(i)) {
            map.* = .null_value;
            continue;
        }
        const range = try listRange(i32, arr, i);
        const items = entries[range.start..][0..range.len];
        for (items, keys[range.start..][0..range.len], values[range.start..][0..range.len]) |*entry, key, value| {
            entry.* = .{
                .key = switch (key) {
                    .value => |k| k,
                    .null_value => return error.NullInRequiredColumn,
                },
                .value = value,
            };
        }
        map.* = .{ .value = items };
    }
    try writer.writeMapColumn(K, V, col_idx, maps);
}

/// Reads with `readLeaf` one side of the entries of the maps that are not null into `out`,
/// which has a place for each entry. The other places stay undefined.
fn EntrySink(comptime T: type) type {
    return struct {
        maps: ArrowArray,
        entries: ArrowArray,
        out: []Optional(T),

        fn write(self: @This(), reader: anytype) WriterError!void {
            // `columnFits` gives each side a format that reads as its type.
            if (@TypeOf(reader).Value != T) return error.TypeMismatch else {
                const n = safe.castTo(usize, self.maps.length) catch return error.IntegerOverflow;
                const map_validity: Validity = .of(self.maps);
                const validity: Validity = .of(self.entries);
                for (0..n) |i| {
                    if (!map_validity.has(i)) continue;
                    const range = try listRange(i32, self.maps, i);
                    for (self.out[range.start..][0..range.len], range.start..) |*value, j| {
                        value.* = if (validity.has(j)) .{ .value = try reader.get(j) } else .null_value;
                    }
                }
            }
        }
    };
}

/// Writes a flat column whose values `readLeaf` reads.
const ColumnSink = struct {
    writer: *Writer,
    allocator: Allocator,
    col_idx: usize,
    values: ArrowArray,

    fn write(self: ColumnSink, reader: anytype) WriterError!void {
        const T = @TypeOf(reader).Value;
        const n = safe.castTo(usize, self.values.length) catch return error.IntegerOverflow;
        const values = self.allocator.alloc(Optional(T), n) catch return error.OutOfMemory;
        defer self.allocator.free(values);
        const validity: Validity = .of(self.values);
        for (values, 0..) |*value, i| value.* = if (validity.has(i)) .{ .value = try reader.get(i) } else .null_value;
        if (T == []const u8) if (self.writer.columns[self.col_idx].type_ == .fixed_len_byte_array) {
            return self.writer.writeColumnFixedByteArrayOptional(self.col_idx, values);
        };
        try self.writer.writeColumnOptional(T, self.col_idx, values);
    }
};

/// How the integer column that takes Arrow uint32 or uint64 values stores them. An unsigned
/// Parquet integer holds the bits of the value; any other column holds the number, and a value
/// out of its range is an error.
const IntTarget = enum {
    /// INT32 annotated as unsigned.
    unsigned32,
    /// INT64 annotated as unsigned.
    unsigned64,
    int32,
    int64,

    fn of(physical: format.PhysicalType, logical: ?format.LogicalType, converted: ?i32) IntTarget {
        const is_unsigned = format.isUnsigned(logical, converted);
        if (physical == .int64) return if (is_unsigned) .unsigned64 else .int64;
        return if (is_unsigned) .unsigned32 else .int32;
    }

    /// The target of a flat column, of the elements of a list column or of the keys of a map column.
    fn ofColumn(writer: *const Writer, col_idx: usize) IntTarget {
        const col = writer.columns[col_idx];
        return of(col.type_, col.logical_type, col.converted_type);
    }
};
