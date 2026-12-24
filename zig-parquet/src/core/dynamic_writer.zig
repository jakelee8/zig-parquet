//! Dynamic Writer
//!
//! Runtime row-oriented API for writing Parquet files without comptime types.
//! Schema is defined at runtime via `addColumn` / `addColumnNested` calls,
//! rows are built with typed setters and nested value builders, and flushed
//! as row groups.
//!
//! Supports all Parquet types and arbitrary nesting depth (lists, maps, structs).
//!
//! ## Example
//! ```zig
//! const parquet = @import("parquet");
//!
//! var writer = try parquet.createFileDynamic(allocator, file, .{});
//! defer writer.deinit();
//!
//! try writer.addColumn("id", .int32, .{});
//! try writer.addColumn("name", .string, .{});
//! try writer.begin();
//!
//! try writer.setInt32(0, 42);
//! try writer.setBytes(1, "Alice");
//! try writer.addRow();
//!
//! try writer.close();
//! ```

const std = @import("std");
const format = @import("format.zig");
const column_writer = @import("column_writer.zig");
const values_writer = @import("column_write_values.zig");
const thrift = @import("thrift/mod.zig");
const types = @import("types.zig");
const nested_mod = @import("nested.zig");
const schema_mod = @import("schema.zig");
const safe = @import("safe.zig");
const write_target = @import("write_target.zig");
const value_mod = @import("value.zig");
const core_writer = @import("writer.zig");
const parquet_reader = @import("parquet_reader.zig");
const page_index_writer = @import("page_index_writer.zig");
const leaf_table = @import("leaf_table.zig");

const WrittenChunk = column_writer.WrittenChunk;

const WriteTarget = write_target.WriteTarget;
const WriteTargetWriter = write_target.WriteTargetWriter;
const SchemaNode = schema_mod.SchemaNode;
const Value = value_mod.Value;
const Allocator = std.mem.Allocator;
const BackendCleanup = parquet_reader.BackendCleanup;

pub const ColumnType = enum {
    bool_,
    int32,
    int64,
    float_,
    double_,
    bytes,
    fixed_bytes,
    nested,

    fn toPhysicalType(self: ColumnType) ?format.PhysicalType {
        return switch (self) {
            .bool_ => .boolean,
            .int32 => .int32,
            .int64 => .int64,
            .float_ => .float,
            .double_ => .double,
            .bytes => .byte_array,
            .fixed_bytes => .fixed_len_byte_array,
            .nested => null,
        };
    }
};

pub const TypeInfo = struct {
    physical: ColumnType,
    logical: ?format.LogicalType,
    type_length: ?i32,
    required: bool = false,

    pub const bool_ = TypeInfo{ .physical = .bool_, .logical = null, .type_length = null };
    pub const int32 = TypeInfo{ .physical = .int32, .logical = null, .type_length = null };
    pub const int64 = TypeInfo{ .physical = .int64, .logical = null, .type_length = null };
    pub const float_ = TypeInfo{ .physical = .float_, .logical = null, .type_length = null };
    pub const double_ = TypeInfo{ .physical = .double_, .logical = null, .type_length = null };
    pub const bytes = TypeInfo{ .physical = .bytes, .logical = null, .type_length = null };
    pub const string = TypeInfo{ .physical = .bytes, .logical = .string, .type_length = null };
    pub const date = TypeInfo{ .physical = .int32, .logical = .date, .type_length = null };
    pub const uuid = TypeInfo{ .physical = .fixed_bytes, .logical = .uuid, .type_length = 16 };
    pub const json = TypeInfo{ .physical = .bytes, .logical = .json, .type_length = null };
    pub const enum_ = TypeInfo{ .physical = .bytes, .logical = .enum_, .type_length = null };
    pub const bson = TypeInfo{ .physical = .bytes, .logical = .bson, .type_length = null };
    pub const float16 = TypeInfo{ .physical = .fixed_bytes, .logical = .float16, .type_length = 2 };
    pub const interval = TypeInfo{ .physical = .fixed_bytes, .logical = null, .type_length = 12 };
    pub const geometry = TypeInfo{ .physical = .bytes, .logical = .{ .geometry = .{} }, .type_length = null };
    pub const geography = TypeInfo{ .physical = .bytes, .logical = .{ .geography = .{} }, .type_length = null };

    pub const timestamp_millis = TypeInfo{ .physical = .int64, .logical = .{ .timestamp = .{ .is_adjusted_to_utc = true, .unit = .millis } }, .type_length = null };
    pub const timestamp_micros = TypeInfo{ .physical = .int64, .logical = .{ .timestamp = .{ .is_adjusted_to_utc = true, .unit = .micros } }, .type_length = null };
    pub const timestamp_nanos = TypeInfo{ .physical = .int64, .logical = .{ .timestamp = .{ .is_adjusted_to_utc = true, .unit = .nanos } }, .type_length = null };
    pub const time_millis = TypeInfo{ .physical = .int32, .logical = .{ .time = .{ .is_adjusted_to_utc = false, .unit = .millis } }, .type_length = null };
    pub const time_micros = TypeInfo{ .physical = .int64, .logical = .{ .time = .{ .is_adjusted_to_utc = false, .unit = .micros } }, .type_length = null };
    pub const time_nanos = TypeInfo{ .physical = .int64, .logical = .{ .time = .{ .is_adjusted_to_utc = false, .unit = .nanos } }, .type_length = null };

    pub const int8 = TypeInfo{ .physical = .int32, .logical = .{ .int = .{ .bit_width = 8, .is_signed = true } }, .type_length = null };
    pub const int16 = TypeInfo{ .physical = .int32, .logical = .{ .int = .{ .bit_width = 16, .is_signed = true } }, .type_length = null };
    pub const uint8 = TypeInfo{ .physical = .int32, .logical = .{ .int = .{ .bit_width = 8, .is_signed = false } }, .type_length = null };
    pub const uint16 = TypeInfo{ .physical = .int32, .logical = .{ .int = .{ .bit_width = 16, .is_signed = false } }, .type_length = null };
    pub const uint32 = TypeInfo{ .physical = .int32, .logical = .{ .int = .{ .bit_width = 32, .is_signed = false } }, .type_length = null };
    pub const uint64 = TypeInfo{ .physical = .int64, .logical = .{ .int = .{ .bit_width = 64, .is_signed = false } }, .type_length = null };

    pub fn forDecimal(precision: i32, scale: i32) TypeInfo {
        const logical: format.LogicalType = .{ .decimal = .{ .precision = precision, .scale = scale } };
        if (precision <= 9) {
            return .{ .physical = .int32, .logical = logical, .type_length = null };
        } else if (precision <= 18) {
            return .{ .physical = .int64, .logical = logical, .type_length = null };
        } else {
            const byte_len = types.decimalByteLengthRuntime(precision);
            const type_len = safe.castTo(i32, byte_len) catch unreachable; // decimalByteLengthRuntime returns max 16
            return .{ .physical = .fixed_bytes, .logical = logical, .type_length = type_len };
        }
    }

    pub fn fixedBytes(len: i32) TypeInfo {
        return .{ .physical = .fixed_bytes, .logical = null, .type_length = len };
    }

    pub fn asRequired(self: TypeInfo) TypeInfo {
        var copy = self;
        copy.required = true;
        return copy;
    }
};

/// Per-column or per-leaf-path property overrides.
/// Any non-null field overrides the global default.
pub const ColumnProperties = struct {
    compression: ?format.CompressionCodec = null,
    encoding: ?format.Encoding = null,
    use_dictionary: ?bool = null,
    dictionary_size_limit: ?usize = null,
    max_page_size: ?usize = null,
};

const PendingColumn = struct {
    name: [:0]u8,
    col_type: ColumnType,
    logical_type: ?format.LogicalType = null,
    type_length: ?i32 = null,
    required: bool = false,
    props: ColumnProperties = .{},
    schema_node: ?*const SchemaNode = null,
};

/// The value of one column in the current row.
const Cell = union(enum) {
    unset,
    set: Value,
    /// The open lists, structs, maps and map entries of a nested value, outermost first.
    /// Never empty. The frames live in the byte arena.
    building: std.ArrayList(Frame),
};

/// A value that the builders have opened and not ended.
const Frame = union(enum) {
    list: std.ArrayList(Value),
    /// One entry for each field of the schema, null until it is set.
    struct_: []Value.FieldValue,
    map: std.ArrayList(Value.MapEntryValue),
    map_entry: struct { key: ?Value = null, value: ?Value = null },

    /// Adds `value` as the next item of a list, or as the key and then the value of a map
    /// entry, which holds one of each. Other frames take no value.
    fn append(self: *Frame, allocator: Allocator, value: Value) error{ OutOfMemory, InvalidState }!void {
        switch (self.*) {
            .list => |*items| try items.append(allocator, value),
            .map_entry => |*entry| if (entry.key == null) {
                entry.key = value;
            } else if (entry.value == null) {
                entry.value = value;
            } else return error.InvalidState,
            .struct_, .map => return error.InvalidState,
        }
    }
};

/// A column of an open writer.
const Column = struct {
    type_: ColumnType,
    type_length: ?i32,
    required: bool,
    codec: format.CompressionCodec,
    props: ColumnProperties,
    /// The schema of a nested column.
    node: ?*const SchemaNode,
    leaves: []const leaf_table.Leaf,
    /// The dot-joined path of each leaf.
    paths: []const []const u8,
    cell: Cell = .unset,
    /// The rows of the current row group.
    rows: Rows,

    const Rows = union(enum) {
        flat: std.ArrayList(Value),
        nested: nested_mod.SplitColumn,

        fn deinit(self: *Rows, allocator: Allocator) void {
            switch (self.*) {
                .flat => |*values| values.deinit(allocator),
                .nested => |*split| split.deinit(allocator),
            }
        }
    };
};

/// What a writer holds from `begin` to `close`.
const Open = struct {
    /// Owns `schema`, the leaf table and `columns`.
    arena: std.heap.ArenaAllocator,
    schema: []format.SchemaElement,
    columns: []Column,
    /// `write_page_index` at `begin`.
    page_index_on: bool,
    /// The number of rows in the current row group.
    rows: usize = 0,

    fn deinit(self: *Open, allocator: Allocator) void {
        for (self.columns) |*column| column.rows.deinit(allocator);
        self.arena.deinit();
    }
};

const RowGroupMeta = struct {
    /// One per leaf column.
    chunks: []WrittenChunk,
    num_rows: i64,
    total_byte_size: i64,
    file_offset: i64,
};

pub const DynamicWriterError = error{
    InvalidState,
    InvalidArgument,
    WriteError,
    OutOfMemory,
    IntegerOverflow,
    InvalidData,
    TooManyValues,
    InvalidFixedLength,
    DuplicateColumnName,
    UnsupportedEncoding,
};

/// Writes rows to a schema that is defined at runtime.
///
/// Each call takes effect whole or not at all: after an error it can be repeated, and what it
/// had already written stays in the file as unused bytes. Only a write that the target refused
/// is final: every later write and `close` then return `error.WriteError`.
pub const DynamicWriter = struct {
    allocator: Allocator,
    target_writer: WriteTargetWriter,

    pending_columns: std.ArrayListUnmanaged(PendingColumn) = .empty,
    default_codec: format.CompressionCodec = .uncompressed,
    /// Only an open writer holds rows.
    phase: union(enum) { defining, open: Open, closed } = .defining,

    // Encoding options (set before begin())
    use_dictionary: bool = true,
    int_encoding: format.Encoding = .plain,
    float_encoding: format.Encoding = .plain,
    max_page_size: ?usize = null,
    dictionary_size_limit: ?usize = 1_048_576, // 1MB default, matches Arrow/parquet-go
    dictionary_cardinality_threshold: ?f32 = null,
    write_page_checksum: bool = true,
    /// Write an OffsetIndex and a ColumnIndex for every leaf column chunk, after the last
    /// row group and before the footer, and point the chunk's metadata at them. Set before
    /// `begin()`: a row group flushed or a `close` with a different value returns
    /// `error.InvalidState`, since the file would hold indexes for some row groups only.
    write_page_index: bool = false,

    path_properties: std.StringHashMapUnmanaged(ColumnProperties) = .empty,

    /// The bytes and open frames of the current row and of the rows of the current row group.
    bytes_arena: std.heap.ArenaAllocator,
    /// The schema nodes, names and strings that must live until `close`.
    schema_arena: std.heap.ArenaAllocator,

    row_groups: std.ArrayListUnmanaged(RowGroupMeta) = .empty,

    sorting_columns: ?[]const format.SortingColumn = null,

    row_group_row_limit: ?usize = null,
    kv_metadata: std.ArrayListUnmanaged(format.KeyValue) = .empty,

    _backend_cleanup: ?BackendCleanup = null,
    _to_owned_slice_fn: ?*const fn (*anyopaque) error{OutOfMemory}![]u8 = null,
    _to_owned_slice_ctx: ?*anyopaque = null,

    pub fn init(allocator: Allocator, target: WriteTarget) DynamicWriter {
        return .{
            .allocator = allocator,
            .target_writer = WriteTargetWriter.init(target),
            .bytes_arena = std.heap.ArenaAllocator.init(allocator),
            .schema_arena = std.heap.ArenaAllocator.init(allocator),
        };
    }

    /// Whether `begin` has succeeded, also after `close`.
    pub fn hasBegun(self: *const DynamicWriter) bool {
        return self.phase != .defining;
    }

    // -- Schema building --

    /// Validates that a value encoding is compatible with the given column type.
    fn validateEncodingForType(enc: format.Encoding, col_type: ColumnType) DynamicWriterError!void {
        switch (enc) {
            .byte_stream_split => switch (col_type) {
                .int32, .int64, .float_, .double_ => {},
                else => return error.UnsupportedEncoding,
            },
            .delta_binary_packed => switch (col_type) {
                .int32, .int64 => {},
                else => return error.UnsupportedEncoding,
            },
            .rle => switch (col_type) {
                .bool_ => {},
                else => return error.UnsupportedEncoding,
            },
            .plain, .rle_dictionary => {},
            else => return error.UnsupportedEncoding,
        }
    }

    /// Adds a column. A fixed-length column needs a `type_length` from 1 on.
    pub fn addColumn(self: *DynamicWriter, name: []const u8, info: TypeInfo, opts: ColumnProperties) DynamicWriterError!void {
        if (self.hasBegun()) return error.InvalidState;
        if (info.physical == .fixed_bytes and (info.type_length orelse 0) < 1) return error.InvalidArgument;
        if (opts.encoding) |enc| {
            try validateEncodingForType(enc, info.physical);
        }
        for (self.pending_columns.items) |col| {
            if (std.mem.eql(u8, col.name, name)) return error.DuplicateColumnName;
        }
        // The footer is written at `close`; the caller's CRS string need not live that long.
        var logical = info.logical;
        if (logical) |*lt| switch (lt.*) {
            inline .geometry, .geography => |*geo| if (geo.crs) |crs| {
                geo.crs = try self.dupeSchemaName(crs);
            },
            else => {},
        };
        const duped = self.allocator.dupeSentinel(u8, name, 0) catch return error.OutOfMemory;
        errdefer self.allocator.free(duped);
        self.pending_columns.append(self.allocator, .{
            .name = duped,
            .col_type = info.physical,
            .logical_type = logical,
            .type_length = info.type_length,
            .required = info.required,
            .props = opts,
        }) catch return error.OutOfMemory;
    }

    /// Adds a nested column. `node`, the nodes under it and their strings (field names, CRS)
    /// must stay valid until `close`; `allocSchemaNode`, `allocSchemaFields` and
    /// `dupeSchemaName` allocate them for that long.
    pub fn addColumnNested(self: *DynamicWriter, name: []const u8, node: *const SchemaNode, opts: ColumnProperties) DynamicWriterError!void {
        if (self.hasBegun()) return error.InvalidState;
        for (self.pending_columns.items) |col| {
            if (std.mem.eql(u8, col.name, name)) return error.DuplicateColumnName;
        }
        if (!nested_mod.schemaSupported(node)) return error.InvalidArgument;
        const duped = self.allocator.dupeSentinel(u8, name, 0) catch return error.OutOfMemory;
        errdefer self.allocator.free(duped);
        self.pending_columns.append(self.allocator, .{
            .name = duped,
            .col_type = .nested,
            .schema_node = node,
            .props = opts,
        }) catch return error.OutOfMemory;
    }

    pub fn allocSchemaNode(self: *DynamicWriter, node: SchemaNode) DynamicWriterError!*const SchemaNode {
        const ptr = self.schema_arena.allocator().create(SchemaNode) catch return error.OutOfMemory;
        ptr.* = node;
        return ptr;
    }

    pub fn allocSchemaFields(self: *DynamicWriter, count: usize) DynamicWriterError![]SchemaNode.Field {
        return self.schema_arena.allocator().alloc(SchemaNode.Field, count) catch return error.OutOfMemory;
    }

    pub fn dupeSchemaName(self: *DynamicWriter, name: []const u8) DynamicWriterError![]const u8 {
        return self.schema_arena.allocator().dupe(u8, name) catch return error.OutOfMemory;
    }

    pub fn setCompression(self: *DynamicWriter, codec: format.CompressionCodec) void {
        self.default_codec = codec;
    }

    pub fn setColumnCompression(self: *DynamicWriter, col_index: usize, codec: format.CompressionCodec) DynamicWriterError!void {
        switch (self.phase) {
            .defining => {
                if (col_index >= self.pending_columns.items.len) return error.InvalidArgument;
                self.pending_columns.items[col_index].props.compression = codec;
            },
            .open => |*open| {
                if (col_index >= open.columns.len) return error.InvalidArgument;
                open.columns[col_index].codec = codec;
            },
            .closed => return error.InvalidState,
        }
    }

    pub fn setRowGroupSize(self: *DynamicWriter, limit: usize) void {
        self.row_group_row_limit = limit;
    }

    pub fn setUseDictionary(self: *DynamicWriter, enable: bool) void {
        self.use_dictionary = enable;
    }

    pub fn setIntEncoding(self: *DynamicWriter, enc: format.Encoding) DynamicWriterError!void {
        try validateEncodingForType(enc, .int32);
        self.int_encoding = enc;
    }

    pub fn setFloatEncoding(self: *DynamicWriter, enc: format.Encoding) DynamicWriterError!void {
        try validateEncodingForType(enc, .float_);
        self.float_encoding = enc;
    }

    pub fn setMaxPageSize(self: *DynamicWriter, size: usize) void {
        self.max_page_size = size;
    }

    pub fn setDictionarySizeLimit(self: *DynamicWriter, limit: ?usize) void {
        self.dictionary_size_limit = limit;
    }

    pub fn setDictionaryCardinalityThreshold(self: *DynamicWriter, threshold: ?f32) void {
        self.dictionary_cardinality_threshold = threshold;
    }

    pub fn setWritePageChecksum(self: *DynamicWriter, enable: bool) void {
        self.write_page_checksum = enable;
    }

    /// Set per-leaf-path property overrides. The path is dot-joined
    /// (e.g. "address.city", "items.list.element"). Any non-null field
    /// in `props` overrides the column-level and global defaults for
    /// that specific leaf column.
    pub fn setPathProperties(self: *DynamicWriter, path: []const u8, props: ColumnProperties) DynamicWriterError!void {
        const duped = self.schema_arena.allocator().dupe(u8, path) catch return error.OutOfMemory;
        self.path_properties.put(self.allocator, duped, props) catch return error.OutOfMemory;
    }

    /// Resolve encoding options for a leaf column by merging (most specific wins):
    /// 1. path_properties lookup (dot-joined leaf path)
    /// 2. the column's properties (top-level column override from addColumn)
    /// 3. global defaults
    fn resolveOpts(self: *const DynamicWriter, column: *const Column, path: []const u8) EncodingOpts {
        const cp = column.props;

        var opts: EncodingOpts = .{
            .use_dictionary = cp.use_dictionary orelse self.use_dictionary,
            .encoding_override = cp.encoding,
            .int_encoding = self.int_encoding,
            .float_encoding = self.float_encoding,
            .max_page_size = cp.max_page_size orelse self.max_page_size,
            .dictionary_size_limit = cp.dictionary_size_limit orelse self.dictionary_size_limit,
            .dictionary_cardinality_threshold = self.dictionary_cardinality_threshold,
            .write_page_checksum = self.write_page_checksum,
            .codec = column.codec,
        };

        if (self.path_properties.get(path)) |pp| {
            if (pp.encoding) |e| opts.encoding_override = e;
            if (pp.use_dictionary) |d| opts.use_dictionary = d;
            if (pp.dictionary_size_limit) |l| opts.dictionary_size_limit = l;
            if (pp.max_page_size) |s| opts.max_page_size = s;
            if (pp.compression) |c| opts.codec = c;
        }

        return opts;
    }

    /// Ends the schema and writes the magic bytes.
    pub fn begin(self: *DynamicWriter) DynamicWriterError!void {
        if (self.phase != .defining) return error.InvalidState;
        if (self.pending_columns.items.len == 0) return error.InvalidState;
        var open = try self.openColumns();
        errdefer open.deinit(self.allocator);
        self.target_writer.write(format.PARQUET_MAGIC) catch return error.WriteError;
        self.phase = .{ .open = open };
    }

    fn openColumns(self: *DynamicWriter) DynamicWriterError!Open {
        const allocator = self.allocator;
        var arena: std.heap.ArenaAllocator = .init(allocator);
        errdefer arena.deinit();
        const a = arena.allocator();

        const schema = try self.buildSchema(a);
        const leaves = leaf_table.build(a, schema) catch |e| switch (e) {
            error.OutOfMemory => return error.OutOfMemory,
            // `addColumn` and `addColumnNested` refuse such columns.
            error.InvalidSchema => return error.InvalidArgument,
        };

        const columns = a.alloc(Column, self.pending_columns.items.len) catch return error.OutOfMemory;
        var made: usize = 0;
        errdefer for (columns[0..made]) |*column| column.rows.deinit(allocator);
        for (self.pending_columns.items, leaves, columns) |pending, column_leaves, *column| {
            const paths = a.alloc([]const u8, column_leaves.len) catch return error.OutOfMemory;
            for (paths, column_leaves) |*path, leaf| path.* = std.mem.join(a, ".", leaf.path) catch return error.OutOfMemory;

            const rows: Column.Rows = if (pending.schema_node) |node| nested: {
                const infos = a.alloc(format.ColumnInfo, column_leaves.len) catch return error.OutOfMemory;
                for (infos, column_leaves) |*info, leaf| info.* = leaf.info;
                break :nested .{ .nested = nested_mod.SplitColumn.init(allocator, node, infos) catch return error.OutOfMemory };
            } else .{ .flat = .empty };

            column.* = .{
                .type_ = pending.col_type,
                .type_length = pending.type_length,
                .required = pending.required,
                .codec = pending.props.compression orelse self.default_codec,
                .props = pending.props,
                .node = pending.schema_node,
                .leaves = column_leaves,
                .paths = paths,
                .rows = rows,
            };
            made += 1;
        }

        return .{ .arena = arena, .schema = schema, .columns = columns, .page_index_on = self.write_page_index };
    }

    // -- Row setters --

    fn openState(self: *DynamicWriter) DynamicWriterError!*Open {
        return switch (self.phase) {
            .open => |*open| open,
            .defining, .closed => error.InvalidState,
        };
    }

    fn columnAt(self: *DynamicWriter, col: usize) DynamicWriterError!*Column {
        const open = try self.openState();
        if (col >= open.columns.len) return error.InvalidArgument;
        return &open.columns[col];
    }

    /// Sets the current row's value of a flat column of the type `type_`.
    fn setTyped(self: *DynamicWriter, col: usize, type_: ColumnType, val: Value) DynamicWriterError!void {
        const column = try self.columnAt(col);
        if (column.type_ != type_) return error.InvalidArgument;
        column.cell = .{ .set = val };
    }

    pub fn setNull(self: *DynamicWriter, col: usize) DynamicWriterError!void {
        const column = try self.columnAt(col);
        if (column.required) return error.InvalidArgument;
        column.cell = .{ .set = .null_val };
    }

    pub fn setBool(self: *DynamicWriter, col: usize, val: bool) DynamicWriterError!void {
        return self.setTyped(col, .bool_, .{ .bool_val = val });
    }

    pub fn setInt32(self: *DynamicWriter, col: usize, val: i32) DynamicWriterError!void {
        return self.setTyped(col, .int32, .{ .int32_val = val });
    }

    pub fn setInt64(self: *DynamicWriter, col: usize, val: i64) DynamicWriterError!void {
        return self.setTyped(col, .int64, .{ .int64_val = val });
    }

    pub fn setFloat(self: *DynamicWriter, col: usize, val: f32) DynamicWriterError!void {
        return self.setTyped(col, .float_, .{ .float_val = val });
    }

    pub fn setDouble(self: *DynamicWriter, col: usize, val: f64) DynamicWriterError!void {
        return self.setTyped(col, .double_, .{ .double_val = val });
    }

    pub fn setBytes(self: *DynamicWriter, col: usize, data: []const u8) DynamicWriterError!void {
        const column = try self.columnAt(col);
        if (column.type_ != .bytes and column.type_ != .fixed_bytes) return error.InvalidArgument;
        if (data.len > std.math.maxInt(i32)) return error.InvalidArgument;
        if (column.type_ == .fixed_bytes) {
            if (column.type_length) |expected_len| {
                const expected: usize = safe.castTo(usize, expected_len) catch return error.InvalidFixedLength;
                if (data.len != expected) return error.InvalidFixedLength;
            }
        }
        const copy = self.bytes_arena.allocator().dupe(u8, data) catch return error.OutOfMemory;
        column.cell = .{ .set = .{ .bytes_val = copy } };
    }

    pub fn setValue(self: *DynamicWriter, col: usize, val: Value) DynamicWriterError!void {
        const column = try self.columnAt(col);
        // `addRow` checks nested columns, whose values can also come from the builders, as it
        // splits them.
        if (column.type_.toPhysicalType()) |physical| {
            const fits = if (val == .null_val) !column.required else leafFits(physical, column.type_length, val);
            if (!fits) return error.InvalidArgument;
        }
        column.cell = .{ .set = val };
    }

    /// Whether a non-null value can be written to a leaf column.
    fn leafFits(physical: format.PhysicalType, type_length: ?i32, val: Value) bool {
        return switch (physical) {
            .boolean => val == .bool_val,
            .int32 => val == .int32_val,
            .int64 => val == .int64_val,
            .float => val == .float_val,
            .double => val == .double_val,
            .byte_array => if (val.asBytes()) |b| b.len <= std.math.maxInt(i32) else false,
            .fixed_len_byte_array => if (val.asBytes()) |b| std.math.cast(i32, b.len) == type_length else false,
            .int96 => false,
        };
    }

    // -- Nested value builders --

    /// The schema node, without its optional ones, of the next value that the builders add to
    /// `column`, or null when the open frames are not those of the schema or take no value.
    fn nextNode(column: *const Column) ?*const SchemaNode {
        var node = (column.node orelse return null).unwrapOptional();
        const frames: []const Frame = switch (column.cell) {
            .building => |stack| stack.items,
            .unset, .set => &.{},
        };
        for (frames) |frame| {
            const next = switch (frame) {
                .list => if (node.* == .list) node.list else return null,
                .map => if (node.* == .map) node else return null,
                // The frame before is the map, whose node this still is.
                .map_entry => |entry| if (entry.key == null) node.map.key else node.map.value,
                .struct_ => return null,
            };
            node = next.unwrapOptional();
        }
        return node;
    }

    /// The innermost open frame of the column's value.
    fn topFrame(column: *Column) DynamicWriterError!*Frame {
        return switch (column.cell) {
            .building => |*stack| &stack.items[stack.items.len - 1],
            .unset, .set => error.InvalidState,
        };
    }

    /// Opens `frame` in the column's value. A value that was set is replaced.
    fn beginFrame(self: *DynamicWriter, column: *Column, frame: Frame) DynamicWriterError!void {
        const allocator = self.bytes_arena.allocator();
        switch (column.cell) {
            .building => |*stack| stack.append(allocator, frame) catch return error.OutOfMemory,
            .unset, .set => {
                var stack: std.ArrayList(Frame) = .empty;
                stack.append(allocator, frame) catch return error.OutOfMemory;
                column.cell = .{ .building = stack };
            },
        }
    }

    fn beginNested(self: *DynamicWriter, col: usize, frame: Frame) DynamicWriterError!void {
        const column = try self.columnAt(col);
        if (column.type_ != .nested) return error.InvalidArgument;
        try self.beginFrame(column, frame);
    }

    /// Ends the innermost frame, which must be of `kind`, and puts its value into the frame
    /// around it, or makes it the column's value. On error the frames stay as they are.
    fn endFrame(self: *DynamicWriter, col: usize, kind: std.meta.Tag(Frame)) DynamicWriterError!void {
        const column = try self.columnAt(col);
        const stack = switch (column.cell) {
            .building => |*stack| stack,
            .unset, .set => return error.InvalidState,
        };
        const allocator = self.bytes_arena.allocator();
        const depth = stack.items.len;
        const value: Value = switch (stack.items[depth - 1]) {
            .list => |items| if (kind == .list) .{ .list_val = items.items } else return error.InvalidState,
            .struct_ => |fields| if (kind == .struct_) .{ .struct_val = fields } else return error.InvalidState,
            .map => |entries| if (kind == .map) .{ .map_val = entries.items } else return error.InvalidState,
            .map_entry => |entry| {
                if (kind != .map_entry) return error.InvalidState;
                const key = entry.key orelse return error.InvalidState;
                // `beginMapEntry` opens an entry only in a map.
                stack.items[depth - 2].map.append(allocator, .{ .key = key, .value = entry.value orelse .null_val }) catch return error.OutOfMemory;
                stack.items.len -= 1;
                return;
            },
        };
        if (depth == 1) {
            column.cell = .{ .set = value };
        } else {
            try stack.items[depth - 2].append(allocator, value);
            stack.items.len -= 1;
        }
    }

    pub fn beginList(self: *DynamicWriter, col: usize) DynamicWriterError!void {
        return self.beginNested(col, .{ .list = .empty });
    }

    pub fn endList(self: *DynamicWriter, col: usize) DynamicWriterError!void {
        return self.endFrame(col, .list);
    }

    /// Opens a struct whose fields are null until `setStructField` sets them. Returns
    /// `error.InvalidState` where the schema has no struct.
    pub fn beginStruct(self: *DynamicWriter, col: usize) DynamicWriterError!void {
        const column = try self.columnAt(col);
        if (column.type_ != .nested) return error.InvalidArgument;
        const node = nextNode(column) orelse return error.InvalidState;
        if (node.* != .struct_) return error.InvalidState;
        const fields = self.bytes_arena.allocator().alloc(Value.FieldValue, node.struct_.fields.len) catch return error.OutOfMemory;
        for (fields, node.struct_.fields) |*field, schema_field| field.* = .{ .name = schema_field.name, .value = .null_val };
        try self.beginFrame(column, .{ .struct_ = fields });
    }

    /// Sets field `field_idx` of the open struct. The last value set counts.
    pub fn setStructField(self: *DynamicWriter, col: usize, field_idx: usize, val: Value) DynamicWriterError!void {
        const frame = try topFrame(try self.columnAt(col));
        if (frame.* != .struct_) return error.InvalidState;
        if (field_idx >= frame.struct_.len) return error.InvalidArgument;
        frame.struct_[field_idx].value = val;
    }

    pub fn setStructFieldBytes(self: *DynamicWriter, col: usize, field_idx: usize, data: []const u8) DynamicWriterError!void {
        const copy = self.bytes_arena.allocator().dupe(u8, data) catch return error.OutOfMemory;
        try self.setStructField(col, field_idx, .{ .bytes_val = copy });
    }

    pub fn endStruct(self: *DynamicWriter, col: usize) DynamicWriterError!void {
        return self.endFrame(col, .struct_);
    }

    pub fn beginMap(self: *DynamicWriter, col: usize) DynamicWriterError!void {
        return self.beginNested(col, .{ .map = .empty });
    }

    /// Opens an entry of the open map. An entry takes a key and then a value; a key without a
    /// value has a null value.
    pub fn beginMapEntry(self: *DynamicWriter, col: usize) DynamicWriterError!void {
        const column = try self.columnAt(col);
        if ((try topFrame(column)).* != .map) return error.InvalidState;
        try self.beginFrame(column, .{ .map_entry = .{} });
    }

    pub fn endMapEntry(self: *DynamicWriter, col: usize) DynamicWriterError!void {
        return self.endFrame(col, .map_entry);
    }

    pub fn endMap(self: *DynamicWriter, col: usize) DynamicWriterError!void {
        return self.endFrame(col, .map);
    }

    pub fn appendNestedValue(self: *DynamicWriter, col: usize, val: Value) DynamicWriterError!void {
        const frame = try topFrame(try self.columnAt(col));
        try frame.append(self.bytes_arena.allocator(), val);
    }

    pub fn appendNestedBytes(self: *DynamicWriter, col: usize, data: []const u8) DynamicWriterError!void {
        const copy = self.bytes_arena.allocator().dupe(u8, data) catch return error.OutOfMemory;
        try self.appendNestedValue(col, .{ .bytes_val = copy });
    }

    pub fn appendNestedFixedBytes(self: *DynamicWriter, col: usize, data: []const u8) DynamicWriterError!void {
        const copy = self.bytes_arena.allocator().dupe(u8, data) catch return error.OutOfMemory;
        try self.appendNestedValue(col, .{ .fixed_bytes_val = copy });
    }

    // -- Row finalization --

    fn isFull(self: *const DynamicWriter, rows: usize) bool {
        return if (self.row_group_row_limit) |limit| rows >= limit else false;
    }

    /// Adds the current row. A nested value that is being built returns `error.InvalidState`,
    /// a required column that is not set `error.InvalidArgument`, and a nested value that
    /// does not fit its column's schema `error.InvalidData`. A nested column that is not set
    /// is null, and a null in any place without an optional node returns `error.InvalidData`.
    ///
    /// An error means that nothing was added and the row stays current, so the call can be
    /// repeated. When the row group reaches the limit of `setRowGroupSize`, the row group is
    /// flushed. An error of that flush is not returned, because the row was added: the rows
    /// stay buffered, and the next `addRow`, `flush` or `close` tries again.
    pub fn addRow(self: *DynamicWriter) DynamicWriterError!void {
        const open = try self.openState();
        for (open.columns) |column| if (column.cell == .building) return error.InvalidState;
        for (open.columns) |column| if (column.required and column.cell == .unset) return error.InvalidArgument;
        // A flush that failed left the group full.
        if (self.isFull(open.rows)) try self.flush();

        for (open.columns) |*column| switch (column.rows) {
            .flat => |*values| values.ensureUnusedCapacity(self.allocator, 1) catch return error.OutOfMemory,
            .nested => |*split| split.stage(self.allocator, currentValue(column)) catch |e| return switch (e) {
                error.OutOfMemory => error.OutOfMemory,
                error.TypeMismatch => error.InvalidData,
            },
        };
        // Nothing below fails, so the columns always hold the same number of rows.
        for (open.columns) |*column| {
            switch (column.rows) {
                .flat => |*values| values.appendAssumeCapacity(currentValue(column)),
                .nested => |*split| split.commit(),
            }
            column.cell = .unset;
        }
        open.rows += 1;
        if (self.isFull(open.rows)) self.flush() catch {};
    }

    /// The value the current row has in `column`, whose cell is not being built.
    fn currentValue(column: *const Column) Value {
        return switch (column.cell) {
            .set => |value| value,
            .unset, .building => .null_val,
        };
    }

    // -- Flush (writes one row group) --

    pub fn flush(self: *DynamicWriter) DynamicWriterError!void {
        const open = try self.openState();
        if (open.rows == 0) return;
        if (self.write_page_index != open.page_index_on) return error.InvalidState;

        const allocator = self.allocator;
        const file_offset = self.target_writer.position;
        const num_rows = safe.castTo(i64, open.rows) catch return error.TooManyValues;
        self.row_groups.ensureUnusedCapacity(allocator, 1) catch return error.OutOfMemory;

        var leaf_count: usize = 0;
        for (open.columns) |column| leaf_count += column.leaves.len;
        const chunks = allocator.alloc(WrittenChunk, leaf_count) catch return error.OutOfMemory;
        var written: usize = 0;
        errdefer {
            for (chunks[0..written]) |*chunk| chunk.deinit(allocator);
            allocator.free(chunks);
        }

        var total_byte_size: i64 = 0;
        for (open.columns) |*column| for (0..column.leaves.len) |leaf| {
            chunks[written] = try self.writeChunk(column, leaf, open.page_index_on);
            written += 1;
            total_byte_size = std.math.add(i64, total_byte_size, chunks[written - 1].chunk.meta_data.?.total_compressed_size) catch // a written chunk has metadata
                return error.IntegerOverflow;
        };

        self.row_groups.appendAssumeCapacity(.{
            .chunks = chunks,
            .num_rows = num_rows,
            .total_byte_size = total_byte_size,
            .file_offset = file_offset,
        });
        for (open.columns) |*column| switch (column.rows) {
            .flat => |*values| values.clearRetainingCapacity(),
            .nested => |*split| split.clearRetainingCapacity(),
        };
        // A pending row's bytes are in the arena too; they are freed by a later flush.
        for (open.columns) |column| {
            if (column.cell != .unset) break;
        } else _ = self.bytes_arena.reset(.retain_capacity);
        open.rows = 0;
    }

    /// Writes the column chunk of leaf `index` of `column`.
    fn writeChunk(self: *DynamicWriter, column: *Column, index: usize, page_index_on: bool) DynamicWriterError!WrittenChunk {
        const allocator = self.allocator;
        const writer = self.target_writer.writer();
        const offset = self.target_writer.position;
        const leaf = column.leaves[index];
        const opts = self.resolveOpts(column, column.paths[index]);
        const bounds: column_writer.ChunkBounds = .{ .order = leaf.order, .max_bound_len = null };

        var page_index: ?page_index_writer.PageIndexBuilder = if (page_index_on) .init(allocator, leaf.order) else null;
        errdefer if (page_index) |*p| p.deinit();
        const builder = if (page_index) |*p| p else null;

        const result: column_writer.ColumnChunkResult = switch (column.rows) {
            .flat => |values| blk: {
                const path = leaf.path;
                const items = values.items;
                const n = items.len;
                const codec = opts.codec;
                const is_optional = !column.required;
                break :blk switch (column.type_) {
                    .bool_ => flushColumnBool(allocator, writer, path, items, n, offset, codec, is_optional, opts, builder, bounds),
                    .int32 => flushColumnTyped(i32, allocator, writer, path, items, n, offset, codec, is_optional, opts, builder, bounds),
                    .int64 => flushColumnTyped(i64, allocator, writer, path, items, n, offset, codec, is_optional, opts, builder, bounds),
                    .float_ => flushColumnTyped(f32, allocator, writer, path, items, n, offset, codec, is_optional, opts, builder, bounds),
                    .double_ => flushColumnTyped(f64, allocator, writer, path, items, n, offset, codec, is_optional, opts, builder, bounds),
                    .bytes => flushColumnBytes(allocator, writer, path, items, n, offset, codec, is_optional, opts, builder, bounds),
                    .fixed_bytes => flushColumnFixedBytes(
                        allocator, writer, path, items, n, offset, codec,
                        column.type_length orelse return error.InvalidState, is_optional, opts, builder, bounds,
                    ),
                    .nested => return error.InvalidState,
                } catch |e| return mapFlushError(e);
            },
            .nested => |*split| blk: {
                const entries = &split.leaves[index];
                break :blk switch (entries.entries) {
                    inline else => |_, kind| nested: {
                        const committed = entries.committed(kind);
                        break :nested values_writer.writeLeafChunk(
                            kind,
                            allocator,
                            writer,
                            leaf.path,
                            committed.values,
                            .{ .def = committed.def, .rep = committed.rep, .max_def = entries.max_def, .max_rep = leaf.info.max_rep_level },
                            offset,
                            opts.codec,
                            bounds,
                            .{
                                .use_dictionary = opts.use_dictionary,
                                .encoding = opts.encoding_override,
                                .int_encoding = opts.int_encoding,
                                .float_encoding = opts.float_encoding,
                                .max_page_size = opts.max_page_size,
                                .dictionary_size_limit = opts.dictionary_size_limit,
                                .dictionary_cardinality_threshold = opts.dictionary_cardinality_threshold,
                                .write_page_checksum = opts.write_page_checksum,
                                .page_index = builder,
                            },
                        ) catch |e| return mapFlushError(e);
                    },
                };
            },
        };
        return .init(result, page_index);
    }

    const EncodingOpts = struct {
        use_dictionary: bool = true,
        encoding_override: ?format.Encoding = null,
        int_encoding: format.Encoding = .plain,
        float_encoding: format.Encoding = .plain,
        max_page_size: ?usize = null,
        dictionary_size_limit: ?usize = 1_048_576,
        dictionary_cardinality_threshold: ?f32 = null,
        write_page_checksum: bool = true,
        codec: format.CompressionCodec,
    };

    fn mapFlushError(e: anyerror) DynamicWriterError {
        return switch (e) {
            error.UnsupportedEncoding => error.UnsupportedEncoding,
            error.OutOfMemory => error.OutOfMemory,
            // A value of another type than its column.
            error.InvalidData => error.InvalidData,
            else => error.WriteError,
        };
    }

    fn flushColumnBool(
        allocator: Allocator,
        writer: *std.Io.Writer,
        path: []const []const u8,
        items: []const Value,
        n: usize,
        offset: i64,
        codec: format.CompressionCodec,
        is_optional: bool,
        opts: EncodingOpts,
        page_index_builder: ?*page_index_writer.PageIndexBuilder,
        bounds: column_writer.ChunkBounds,
    ) !column_writer.ColumnChunkResult {
        const typed = try allocator.alloc(types.Optional(bool), n);
        defer allocator.free(typed);
        for (items, 0..) |v, j| {
            typed[j] = if (v.isNull()) .null_value else .{
                .value = v.asBool() orelse return error.InvalidData,
            };
        }
        return column_writer.writeColumnChunkOptionalWithEncoding(
            bool, allocator, writer, path, typed,
            is_optional, offset, codec, .plain, opts.max_page_size, opts.write_page_checksum,
            page_index_builder, bounds,
        );
    }

    fn flushColumnTyped(
        comptime T: type,
        allocator: Allocator,
        writer: *std.Io.Writer,
        path: []const []const u8,
        items: []const Value,
        n: usize,
        offset: i64,
        codec: format.CompressionCodec,
        is_optional: bool,
        opts: EncodingOpts,
        page_index_builder: ?*page_index_writer.PageIndexBuilder,
        bounds: column_writer.ChunkBounds,
    ) !column_writer.ColumnChunkResult {
        const typed = try allocator.alloc(types.Optional(T), n);
        defer allocator.free(typed);
        for (items, 0..) |v, j| {
            typed[j] = if (v.isNull()) .null_value else .{
                .value = extractTyped(T, v) orelse return error.InvalidData,
            };
        }

        if (opts.encoding_override) |enc| {
            return column_writer.writeColumnChunkOptionalWithEncoding(
                T, allocator, writer, path, typed,
                is_optional, offset, codec, enc, opts.max_page_size, opts.write_page_checksum,
                page_index_builder, bounds,
            );
        }

        if (!opts.use_dictionary) {
            const enc = switch (T) {
                i32, i64 => opts.int_encoding,
                f32, f64 => opts.float_encoding,
                else => format.Encoding.plain,
            };
            return column_writer.writeColumnChunkOptionalWithEncoding(
                T, allocator, writer, path, typed,
                is_optional, offset, codec, enc, opts.max_page_size, opts.write_page_checksum,
                page_index_builder, bounds,
            );
        }

        return column_writer.writeColumnChunkDictOptionalWithPathArray(
            T, allocator, writer, path, typed,
            is_optional, offset, codec,
            opts.dictionary_size_limit,
            opts.dictionary_cardinality_threshold,
            opts.max_page_size,
            opts.write_page_checksum,
            page_index_builder,
            bounds,
        );
    }

    fn flushColumnBytes(
        allocator: Allocator,
        writer: *std.Io.Writer,
        path: []const []const u8,
        items: []const Value,
        n: usize,
        offset: i64,
        codec: format.CompressionCodec,
        is_optional: bool,
        opts: EncodingOpts,
        page_index_builder: ?*page_index_writer.PageIndexBuilder,
        bounds: column_writer.ChunkBounds,
    ) !column_writer.ColumnChunkResult {
        const typed = try allocator.alloc(types.Optional([]const u8), n);
        defer allocator.free(typed);
        for (items, 0..) |v, j| {
            typed[j] = if (v.isNull()) .null_value else .{
                .value = v.asBytes() orelse return error.InvalidData,
            };
        }

        if (opts.encoding_override) |enc| {
            return column_writer.writeColumnChunkByteArrayOptionalWithEncoding(
                allocator, writer, path, typed,
                is_optional, offset, codec, enc, opts.max_page_size, opts.write_page_checksum,
                page_index_builder, bounds,
            );
        }

        if (!opts.use_dictionary) {
            return column_writer.writeColumnChunkByteArrayOptionalWithEncoding(
                allocator, writer, path, typed,
                is_optional, offset, codec, .plain, opts.max_page_size, opts.write_page_checksum,
                page_index_builder, bounds,
            );
        }

        return column_writer.writeColumnChunkByteArrayDictOptionalWithPathArray(
            allocator, writer, path, typed,
            is_optional, offset, codec,
            opts.dictionary_size_limit,
            opts.dictionary_cardinality_threshold,
            opts.max_page_size,
            opts.write_page_checksum,
            page_index_builder,
            bounds,
        );
    }

    fn flushColumnFixedBytes(
        allocator: Allocator,
        writer: *std.Io.Writer,
        path: []const []const u8,
        items: []const Value,
        n: usize,
        offset: i64,
        codec: format.CompressionCodec,
        type_length: i32,
        is_optional: bool,
        opts: EncodingOpts,
        page_index_builder: ?*page_index_writer.PageIndexBuilder,
        bounds: column_writer.ChunkBounds,
    ) !column_writer.ColumnChunkResult {
        const typed = try allocator.alloc(types.Optional([]const u8), n);
        defer allocator.free(typed);
        for (items, 0..) |v, j| {
            typed[j] = if (v.isNull()) .null_value else .{
                .value = v.asBytes() orelse return error.InvalidData,
            };
        }
        const fixed_len = safe.castTo(u32, type_length) catch return error.InvalidTypeLength;
        return column_writer.writeColumnChunkFixedByteArrayOptionalWithEncoding(
            allocator, writer, path, typed,
            fixed_len, is_optional, offset, codec, .plain, opts.max_page_size, opts.write_page_checksum,
            page_index_builder, bounds,
        );
    }

    fn extractTyped(comptime T: type, v: Value) ?T {
        return switch (T) {
            bool => v.asBool(),
            i32 => v.asInt32(),
            i64 => v.asInt64(),
            f32 => v.asFloat(),
            f64 => v.asDouble(),
            []const u8 => v.asBytes(),
            else => null,
        };
    }

    // -- Key-value metadata --

    pub fn setKvMetadata(self: *DynamicWriter, key: []const u8, val: ?[]const u8) DynamicWriterError!void {
        if (self.phase == .closed) return error.InvalidState;
        const allocator = self.allocator;
        const new_value = if (val) |v| allocator.dupe(u8, v) catch return error.OutOfMemory else null;
        errdefer if (new_value) |v| allocator.free(v);
        for (self.kv_metadata.items) |*kv| {
            if (std.mem.eql(u8, kv.key, key)) {
                if (kv.value) |old| allocator.free(old);
                kv.value = new_value;
                return;
            }
        }
        const owned_key = allocator.dupe(u8, key) catch return error.OutOfMemory;
        errdefer allocator.free(owned_key);
        self.kv_metadata.append(allocator, .{ .key = owned_key, .value = new_value }) catch return error.OutOfMemory;
    }

    // -- Close (flush remaining + write footer) --

    pub fn close(self: *DynamicWriter) DynamicWriterError!void {
        const open = try self.openState();
        if (self.write_page_index != open.page_index_on) return error.InvalidState;
        if (open.rows > 0) try self.flush();

        var arena: std.heap.ArenaAllocator = .init(self.allocator);
        defer arena.deinit();
        const a = arena.allocator();

        // The footer's copies of the chunks, which get the locations of the page indexes.
        const row_groups = a.alloc(format.RowGroup, self.row_groups.items.len) catch return error.OutOfMemory;
        var total_rows: i64 = 0;
        for (self.row_groups.items, row_groups, 0..) |rg, *copy, i| {
            total_rows = std.math.add(i64, total_rows, rg.num_rows) catch return error.IntegerOverflow;
            const chunks = a.alloc(format.ColumnChunk, rg.chunks.len) catch return error.OutOfMemory;
            for (rg.chunks, chunks) |written, *chunk| chunk.* = written.chunk;
            copy.* = .{
                .columns = chunks,
                .total_byte_size = rg.total_byte_size,
                .num_rows = rg.num_rows,
                .sorting_columns = self.sorting_columns,
                .file_offset = rg.file_offset,
                .total_compressed_size = rg.total_byte_size,
                .ordinal = safe.castTo(i16, i) catch null, // Parquet spec limits ordinal to i16
            };
        }

        // For each row group in order, every ColumnIndex, then every OffsetIndex, as
        // parquet-mr and PyArrow lay them out.
        for (std.enums.values(column_writer.PageIndexPart)) |part| {
            for (self.row_groups.items, row_groups) |rg, copy| {
                for (rg.chunks, copy.columns) |*written, *chunk| {
                    written.writePageIndex(self.allocator, &self.target_writer, part, chunk) catch |e| return switch (e) {
                        error.OutOfMemory => error.OutOfMemory,
                        error.WriteError => error.WriteError,
                        error.IntegerOverflow => error.IntegerOverflow,
                    };
                }
            }
        }

        try self.writeFooter(open.schema, row_groups, total_rows);
        self.target_writer.close() catch return error.WriteError;

        open.deinit(self.allocator);
        self.phase = .closed;
    }

    /// Writes the footer, its length and the closing magic.
    fn writeFooter(self: *DynamicWriter, schema: []format.SchemaElement, row_groups: []format.RowGroup, total_rows: i64) DynamicWriterError!void {
        const file_metadata = format.FileMetaData{
            .version = 1,
            .schema = schema,
            .num_rows = total_rows,
            .row_groups = row_groups,
            .key_value_metadata = if (self.kv_metadata.items.len > 0) self.kv_metadata.items else null,
            .created_by = "zig-parquet",
        };

        var thrift_writer = thrift.CompactWriter.init(self.allocator);
        defer thrift_writer.deinit();
        file_metadata.serialize(&thrift_writer) catch return error.OutOfMemory;
        const footer = thrift_writer.getWritten();

        var len_buf: [4]u8 = undefined;
        std.mem.writeInt(u32, &len_buf, safe.castTo(u32, footer.len) catch return error.IntegerOverflow, .little);
        for ([_][]const u8{ footer, &len_buf, format.PARQUET_MAGIC }) |part| {
            self.target_writer.write(part) catch return error.WriteError;
        }
    }

    /// The footer's schema, in `arena`; the names stay owned by the pending columns.
    fn buildSchema(self: *DynamicWriter, arena: Allocator) DynamicWriterError![]format.SchemaElement {
        const columns = self.pending_columns.items;
        const n = columns.len;

        var total_elements: usize = 1; // root
        for (columns) |column| {
            total_elements += if (column.schema_node) |node| core_writer.Writer.countSchemaElements(node) else 1;
        }

        const schema = arena.alloc(format.SchemaElement, total_elements) catch return error.OutOfMemory;

        schema[0] = .{
            .type_ = null,
            .type_length = null,
            .repetition_type = null,
            .name = "schema",
            .num_children = safe.castTo(i32, n) catch return error.IntegerOverflow,
            .converted_type = null,
            .scale = null,
            .precision = null,
            .field_id = null,
            .logical_type = null,
        };

        var idx: usize = 1;
        for (columns) |column| {
            if (column.schema_node) |node| {
                idx = core_writer.Writer.generateSchemaFromNodeStatic(schema, idx, column.name, node, .required) catch return error.OutOfMemory;
            } else {
                const pt = column.col_type.toPhysicalType() orelse return error.InvalidState;
                const lt = column.logical_type;

                var precision: ?i32 = null;
                var scale: ?i32 = null;
                var converted_type: ?i32 = null;
                if (lt) |l| {
                    if (l == .decimal) {
                        precision = l.decimal.precision;
                        scale = l.decimal.scale;
                    }
                } else if (pt == .fixed_len_byte_array and column.type_length == 12) {
                    converted_type = format.ConvertedType.INTERVAL;
                }

                schema[idx] = .{
                    .type_ = pt,
                    .type_length = column.type_length,
                    .repetition_type = if (column.required) .required else .optional,
                    .name = column.name,
                    .num_children = null,
                    .converted_type = converted_type,
                    .scale = scale,
                    .precision = precision,
                    .field_id = null,
                    .logical_type = lt,
                };
                idx += 1;
            }
        }
        return schema;
    }

    // -- Buffer access --

    pub fn toOwnedSlice(self: *DynamicWriter) error{OutOfMemory}![]u8 {
        if (self._to_owned_slice_fn) |func| {
            return func(self._to_owned_slice_ctx.?);
        }
        return error.OutOfMemory;
    }

    // -- Cleanup --

    pub fn deinit(self: *DynamicWriter) void {
        const allocator = self.allocator;

        switch (self.phase) {
            .open => |*open| open.deinit(allocator),
            .defining, .closed => {},
        }
        self.path_properties.deinit(allocator);

        self.bytes_arena.deinit();
        self.schema_arena.deinit();

        for (self.row_groups.items) |rg| {
            for (rg.chunks) |*chunk| chunk.deinit(allocator);
            allocator.free(rg.chunks);
        }
        self.row_groups.deinit(allocator);

        for (self.kv_metadata.items) |kv| {
            allocator.free(kv.key);
            if (kv.value) |v| allocator.free(v);
        }
        self.kv_metadata.deinit(allocator);

        for (self.pending_columns.items) |pc| {
            allocator.free(pc.name);
        }
        self.pending_columns.deinit(allocator);

        if (self._backend_cleanup) |cleanup| {
            cleanup.deinit_fn(cleanup.ptr, allocator);
        }
    }
};
