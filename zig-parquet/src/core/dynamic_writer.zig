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
const page_writer = @import("page_writer.zig");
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
const ValueEncoding = page_writer.ValueEncoding;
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
///
/// `encoding` and `use_dictionary` both say whether values go into a dictionary:
/// `.rle_dictionary` and `true` ask for one, every other encoding and `false` for none. The most
/// specific of path, column and writer that says so decides, and `encoding` decides over
/// `use_dictionary` of the same properties. Values without a dictionary take the most specific
/// encoding other than `.rle_dictionary`.
pub const ColumnProperties = struct {
    compression: ?format.CompressionCodec = null,
    encoding: ?format.Encoding = null,
    use_dictionary: ?bool = null,
    dictionary_size_limit: ?usize = null,
    max_page_size: ?usize = null,
};

const PendingColumn = struct {
    name: []const u8,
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

/// A value that the builders have opened and not ended, with the schema nodes, without their
/// optional ones, of the values that it takes.
const Frame = union(enum) {
    list: struct { element: *const SchemaNode, items: std.ArrayList(Value) = .empty },
    /// One entry for each field of the schema, null until it is set.
    struct_: []Value.FieldValue,
    map: struct { node: *const SchemaNode, entries: std.ArrayList(Value.MapEntryValue) = .empty },
    map_entry: struct { key_node: *const SchemaNode, value_node: *const SchemaNode, key: ?Value = null, value: ?Value = null },

    /// The node of the next value that the builders can open in this frame, or null when it
    /// has no place for one.
    fn place(self: Frame) ?*const SchemaNode {
        return switch (self) {
            .list => |list| list.element,
            .map_entry => |entry| if (entry.key == null) entry.key_node else if (entry.value == null) entry.value_node else null,
            .struct_, .map => null,
        };
    }

    /// Adds `value` as the next item of a list, or as the key and then the value of a map
    /// entry, which holds one of each. Other frames take no value.
    fn append(self: *Frame, allocator: Allocator, value: Value) error{ OutOfMemory, InvalidState }!void {
        switch (self.*) {
            .list => |*list| try list.items.append(allocator, value),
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
/// is final: every later write and `close` then return the target's error again, also when
/// that is `error.OutOfMemory` of a buffer that could not grow.
///
/// The setters and builders copy what a value points to, so the caller's memory is free for
/// other use when the call returns.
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
    /// Target size of a data page, in bytes, as `Writer.max_page_size` of the typed writer.
    max_page_size: ?usize = page_writer.default_max_page_size,
    dictionary_size_limit: ?usize = page_writer.default_dictionary_size_limit,
    dictionary_cardinality_threshold: ?f32 = null,
    write_page_checksum: bool = true,
    /// Write an OffsetIndex and a ColumnIndex for every leaf column chunk, after the last
    /// row group and before the footer, and point the chunk's metadata at them. Set before
    /// `begin()`: a row group flushed or a `close` with a different value returns
    /// `error.InvalidState`, since the file would hold indexes for some row groups only.
    write_page_index: bool = false,

    path_properties: std.StringHashMapUnmanaged(ColumnProperties) = .empty,
    /// The physical types of the leaves of the added columns, by dot-joined path. Names with
    /// dots can give several leaves one path.
    leaf_types: std.StringHashMapUnmanaged(std.EnumSet(format.PhysicalType)) = .empty,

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

    /// The path of `leaf` as `setPathProperties` takes it, in `arena`.
    fn dottedPath(arena: Allocator, leaf: leaf_table.Leaf) error{OutOfMemory}![]const u8 {
        return std.mem.join(arena, ".", leaf.path);
    }

    /// A leaf of a column that is being added: its dot-joined path and type.
    const PendingLeaf = struct { path: []const u8, physical: format.PhysicalType };

    /// The leaf columns that `column` will have, in `arena`.
    fn pendingLeaves(arena: Allocator, column: PendingColumn) DynamicWriterError![]const PendingLeaf {
        if (column.col_type.toPhysicalType()) |physical| {
            return arena.dupe(PendingLeaf, &.{.{ .path = column.name, .physical = physical }}) catch return error.OutOfMemory;
        }
        const schema = try buildSchema(arena, &.{column});
        const table = leaf_table.build(arena, schema) catch |e| switch (e) {
            error.OutOfMemory => return error.OutOfMemory,
            // `addColumnNested` refuses such schemas.
            error.InvalidSchema => return error.InvalidArgument,
        };
        const leaves = arena.alloc(PendingLeaf, table[0].len) catch return error.OutOfMemory;
        for (leaves, table[0]) |*leaf, from| leaf.* = .{ .path = try dottedPath(arena, from), .physical = from.info.physicalType() };
        return leaves;
    }

    /// Adds a column. A fixed-length column needs a `type_length` from 1 on.
    pub fn addColumn(self: *DynamicWriter, name: []const u8, info: TypeInfo, opts: ColumnProperties) DynamicWriterError!void {
        if (self.hasBegun()) return error.InvalidState;
        if (info.physical == .fixed_bytes and (info.type_length orelse 0) < 1) return error.InvalidArgument;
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
        try self.addPending(.{
            .name = name,
            .col_type = info.physical,
            .logical_type = logical,
            .type_length = info.type_length,
            .required = info.required,
            .props = opts,
        });
    }

    /// Adds `column` with a copy of its name, which the caller still owns. Refuses a column
    /// whose encoding, or whose encoding of a path that is already set, does not fit a leaf
    /// that it is for.
    fn addPending(self: *DynamicWriter, column: PendingColumn) DynamicWriterError!void {
        var arena: std.heap.ArenaAllocator = .init(self.allocator);
        defer arena.deinit();
        const leaves = try pendingLeaves(arena.allocator(), column);
        for (leaves) |leaf| {
            const of_path = if (self.path_properties.get(leaf.path)) |props| props.encoding else null;
            for ([_]?format.Encoding{ column.props.encoding, of_path }) |requested| {
                const encoding = requested orelse continue;
                if (!page_writer.fits(encoding, leaf.physical)) return error.UnsupportedEncoding;
            }
        }

        const count = std.math.cast(u32, leaves.len) orelse return error.InvalidArgument;
        self.leaf_types.ensureUnusedCapacity(self.allocator, count) catch return error.OutOfMemory;
        const paths = arena.allocator().alloc([]const u8, leaves.len) catch return error.OutOfMemory;
        for (paths, leaves) |*path, leaf| path.* = self.schema_arena.allocator().dupe(u8, leaf.path) catch return error.OutOfMemory;
        self.pending_columns.ensureUnusedCapacity(self.allocator, 1) catch return error.OutOfMemory;
        var owned = column;
        owned.name = self.allocator.dupe(u8, column.name) catch return error.OutOfMemory;

        // Nothing below fails.
        self.pending_columns.appendAssumeCapacity(owned);
        for (paths, leaves) |path, leaf| {
            const entry = self.leaf_types.getOrPutAssumeCapacity(path);
            if (!entry.found_existing) entry.value_ptr.* = .empty;
            entry.value_ptr.insert(leaf.physical);
        }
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
        try self.addPending(.{
            .name = name,
            .col_type = .nested,
            .schema_node = node,
            .props = opts,
        });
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

    /// The encoding of the INT32 and INT64 values without one of their own that are not in a
    /// dictionary, also after a dictionary exceeds a limit. `.rle_dictionary` asks for a
    /// dictionary for these columns.
    pub fn setIntEncoding(self: *DynamicWriter, enc: format.Encoding) DynamicWriterError!void {
        if (!page_writer.fits(enc, .int32)) return error.UnsupportedEncoding;
        self.int_encoding = enc;
    }

    /// As `setIntEncoding`, for FLOAT and DOUBLE values.
    pub fn setFloatEncoding(self: *DynamicWriter, enc: format.Encoding) DynamicWriterError!void {
        if (!page_writer.fits(enc, .float)) return error.UnsupportedEncoding;
        self.float_encoding = enc;
    }

    /// Sets the target size of a data page. Null writes each column chunk as one data page.
    /// `Writer.max_page_size` of the typed writer says what larger pages need from a reader.
    pub fn setMaxPageSize(self: *DynamicWriter, size: ?usize) void {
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
    /// that specific leaf column. An encoding that does not fit the leaf of that path, or of
    /// a column that is added later, returns `error.UnsupportedEncoding`.
    pub fn setPathProperties(self: *DynamicWriter, path: []const u8, props: ColumnProperties) DynamicWriterError!void {
        if (props.encoding) |encoding| try self.checkPathEncoding(path, encoding);
        const duped = self.schema_arena.allocator().dupe(u8, path) catch return error.OutOfMemory;
        self.path_properties.put(self.allocator, duped, props) catch return error.OutOfMemory;
    }

    fn checkPathEncoding(self: *const DynamicWriter, path: []const u8, encoding: format.Encoding) DynamicWriterError!void {
        // An encoding that fits no type is refused also for a path that has no column.
        for (std.enums.values(format.PhysicalType)) |physical| {
            if (page_writer.fits(encoding, physical)) break;
        } else return error.UnsupportedEncoding;

        var types_at_path = (self.leaf_types.get(path) orelse return).iterator();
        while (types_at_path.next()) |physical| {
            if (!page_writer.fits(encoding, physical)) return error.UnsupportedEncoding;
        }
    }

    /// How one leaf column is written.
    const LeafOptions = struct {
        codec: format.CompressionCodec,
        /// Without the page index, which the chunk in turn gets.
        pages: values_writer.NestedEncodingOpts,
    };

    /// The options of a leaf column, the most specific first: the properties of its
    /// dot-joined path, those of its column, the writer's settings. `ColumnProperties` says how
    /// they ask for a dictionary.
    fn resolveOpts(self: *const DynamicWriter, column: *const Column, index: usize) LeafOptions {
        const cp = column.props;
        const pp: ColumnProperties = self.path_properties.get(column.paths[index]) orelse .{};
        const levels = [_]ColumnProperties{ pp, cp };
        const physical = column.leaves[index].info.physicalType();

        const setting = switch (physical) {
            .int32, .int64 => self.int_encoding,
            .float, .double => self.float_encoding,
            else => .plain,
        };
        // Also what a dictionary beyond a limit gives way to.
        const without_dictionary: format.Encoding = for (levels) |level| {
            if (level.encoding) |encoding| if (encoding != .rle_dictionary) break encoding;
        } else if (setting == .rle_dictionary) .plain else setting;
        const dictionary = for (levels) |level| {
            if (level.encoding) |encoding| break encoding == .rle_dictionary;
            if (level.use_dictionary) |use| break use;
        } else setting == .rle_dictionary or self.use_dictionary;

        const values: ValueEncoding = if (dictionary and page_writer.hasDictionary(physical)) .{ .dictionary = .{
            .fallback = without_dictionary,
            .size_limit = pp.dictionary_size_limit orelse cp.dictionary_size_limit orelse self.dictionary_size_limit,
            .cardinality_threshold = self.dictionary_cardinality_threshold,
        } } else .{ .direct = without_dictionary };

        return .{
            .codec = pp.compression orelse column.codec,
            .pages = .{
                .values = values,
                .max_page_size = pp.max_page_size orelse cp.max_page_size orelse self.max_page_size,
                .write_page_checksum = self.write_page_checksum,
            },
        };
    }

    /// Ends the schema and writes the magic bytes.
    pub fn begin(self: *DynamicWriter) DynamicWriterError!void {
        if (self.phase != .defining) return error.InvalidState;
        if (self.pending_columns.items.len == 0) return error.InvalidState;
        var open = try self.openColumns();
        errdefer open.deinit(self.allocator);
        try self.target_writer.write(format.PARQUET_MAGIC);
        self.phase = .{ .open = open };
    }

    fn openColumns(self: *DynamicWriter) DynamicWriterError!Open {
        const allocator = self.allocator;
        var arena: std.heap.ArenaAllocator = .init(allocator);
        errdefer arena.deinit();
        const a = arena.allocator();

        const schema = try buildSchema(a, self.pending_columns.items);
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
            for (paths, column_leaves) |*path, leaf| path.* = try dottedPath(a, leaf);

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
        column.cell = .{ .set = try self.own(.{ .bytes_val = data }) };
    }

    /// A copy of `value` in the byte arena, with its byte arrays, the items and entries of its
    /// lists, maps and structs, and the names of its fields. Every value of a caller enters a
    /// row through it. Returns `error.InvalidData` for more nesting than a schema can have.
    fn own(self: *DynamicWriter, value: Value) DynamicWriterError!Value {
        return copyValue(self.bytes_arena.allocator(), value, 0);
    }

    fn copyValue(arena: Allocator, value: Value, depth: u32) DynamicWriterError!Value {
        switch (value) {
            .null_val, .bool_val, .int32_val, .int64_val, .float_val, .double_val => return value,
            .bytes_val => |bytes| return .{ .bytes_val = try arena.dupe(u8, bytes) },
            .fixed_bytes_val => |bytes| return .{ .fixed_bytes_val = try arena.dupe(u8, bytes) },
            .list_val => |items| {
                const inner = try depthInside(depth);
                const copy = try arena.alloc(Value, items.len);
                for (copy, items) |*out, item| out.* = try copyValue(arena, item, inner);
                return .{ .list_val = copy };
            },
            .map_val => |entries| {
                const inner = try depthInside(depth);
                const copy = try arena.alloc(Value.MapEntryValue, entries.len);
                for (copy, entries) |*out, entry| out.* = .{
                    .key = try copyValue(arena, entry.key, inner),
                    .value = try copyValue(arena, entry.value, inner),
                };
                return .{ .map_val = copy };
            },
            .struct_val => |fields| {
                const inner = try depthInside(depth);
                const copy = try arena.alloc(Value.FieldValue, fields.len);
                for (copy, fields) |*out, field| out.* = .{
                    .name = try arena.dupe(u8, field.name),
                    .value = try copyValue(arena, field.value, inner),
                };
                return .{ .struct_val = copy };
            },
        }
    }

    /// The depth of the values of a list, map or struct at `depth`. Bounds the recursion of
    /// `copyValue`.
    fn depthInside(depth: u32) error{InvalidData}!u32 {
        if (depth == nested_mod.max_nesting_depth) return error.InvalidData;
        return depth + 1;
    }

    /// Sets the current row's value of a column. The writer copies it, at any depth, and
    /// returns `error.InvalidData` for more nesting than a schema can have.
    pub fn setValue(self: *DynamicWriter, col: usize, val: Value) DynamicWriterError!void {
        const column = try self.columnAt(col);
        // `addRow` checks nested columns, whose values can also come from the builders, as it
        // splits them.
        if (column.type_.toPhysicalType()) |physical| {
            const fits = if (val == .null_val) !column.required else leafFits(physical, column.type_length, val);
            if (!fits) return error.InvalidArgument;
        }
        column.cell = .{ .set = try self.own(val) };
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

    /// The innermost open frame of the column's value.
    fn topFrame(column: *Column) DynamicWriterError!*Frame {
        return switch (column.cell) {
            .building => |*stack| &stack.items[stack.items.len - 1],
            .unset, .set => error.InvalidState,
        };
    }

    /// Opens `frame` in the column's value. A value that was set is replaced.
    fn pushFrame(self: *DynamicWriter, column: *Column, frame: Frame) DynamicWriterError!void {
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

    /// Opens a list, struct or map as the column's value or as the next value of the open
    /// frame. Returns `error.InvalidState` where the schema has no `kind`.
    fn beginContainer(self: *DynamicWriter, col: usize, comptime kind: std.meta.Tag(SchemaNode)) DynamicWriterError!void {
        const column = try self.columnAt(col);
        if (column.type_ != .nested) return error.InvalidArgument;
        const node = switch (column.cell) {
            .building => |stack| stack.items[stack.items.len - 1].place() orelse return error.InvalidState,
            // A nested column has a schema node.
            .unset, .set => column.node.?.unwrapOptional(),
        };
        if (node.* != kind) return error.InvalidState;
        const frame: Frame = switch (kind) {
            .list => .{ .list = .{ .element = node.list.unwrapOptional() } },
            .map => .{ .map = .{ .node = node } },
            .struct_ => blk: {
                const fields = self.bytes_arena.allocator().alloc(Value.FieldValue, node.struct_.fields.len) catch return error.OutOfMemory;
                for (fields, node.struct_.fields) |*field, schema_field| field.* = .{ .name = schema_field.name, .value = .null_val };
                break :blk .{ .struct_ = fields };
            },
            else => @compileError("not a container: " ++ @tagName(kind)),
        };
        try self.pushFrame(column, frame);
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
            .list => |list| if (kind == .list) .{ .list_val = list.items.items } else return error.InvalidState,
            .struct_ => |fields| if (kind == .struct_) .{ .struct_val = fields } else return error.InvalidState,
            .map => |map| if (kind == .map) .{ .map_val = map.entries.items } else return error.InvalidState,
            .map_entry => |entry| {
                if (kind != .map_entry) return error.InvalidState;
                const key = entry.key orelse return error.InvalidState;
                // `beginMapEntry` opens an entry only in a map.
                stack.items[depth - 2].map.entries.append(allocator, .{ .key = key, .value = entry.value orelse .null_val }) catch return error.OutOfMemory;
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
        return self.beginContainer(col, .list);
    }

    pub fn endList(self: *DynamicWriter, col: usize) DynamicWriterError!void {
        return self.endFrame(col, .list);
    }

    /// Opens a struct whose fields are null until `setStructField` sets them. Returns
    /// `error.InvalidState` where the schema has no struct.
    pub fn beginStruct(self: *DynamicWriter, col: usize) DynamicWriterError!void {
        return self.beginContainer(col, .struct_);
    }

    /// Sets field `field_idx` of the open struct to a copy of `val`. The last value set counts.
    /// Returns `error.InvalidData` for more nesting than a schema can have.
    pub fn setStructField(self: *DynamicWriter, col: usize, field_idx: usize, val: Value) DynamicWriterError!void {
        const frame = try topFrame(try self.columnAt(col));
        if (frame.* != .struct_) return error.InvalidState;
        if (field_idx >= frame.struct_.len) return error.InvalidArgument;
        frame.struct_[field_idx].value = try self.own(val);
    }

    pub fn setStructFieldBytes(self: *DynamicWriter, col: usize, field_idx: usize, data: []const u8) DynamicWriterError!void {
        try self.setStructField(col, field_idx, .{ .bytes_val = data });
    }

    pub fn endStruct(self: *DynamicWriter, col: usize) DynamicWriterError!void {
        return self.endFrame(col, .struct_);
    }

    pub fn beginMap(self: *DynamicWriter, col: usize) DynamicWriterError!void {
        return self.beginContainer(col, .map);
    }

    /// Opens an entry of the open map. An entry takes a key and then a value; a key without a
    /// value has a null value.
    pub fn beginMapEntry(self: *DynamicWriter, col: usize) DynamicWriterError!void {
        const column = try self.columnAt(col);
        const map = switch ((try topFrame(column)).*) {
            .map => |map| map.node.map,
            else => return error.InvalidState,
        };
        try self.pushFrame(column, .{ .map_entry = .{ .key_node = map.key.unwrapOptional(), .value_node = map.value.unwrapOptional() } });
    }

    pub fn endMapEntry(self: *DynamicWriter, col: usize) DynamicWriterError!void {
        return self.endFrame(col, .map_entry);
    }

    pub fn endMap(self: *DynamicWriter, col: usize) DynamicWriterError!void {
        return self.endFrame(col, .map);
    }

    /// Adds a copy of `val` to the open list, or to the open map entry as its key or value.
    /// Returns `error.InvalidData` for more nesting than a schema can have.
    pub fn appendNestedValue(self: *DynamicWriter, col: usize, val: Value) DynamicWriterError!void {
        const frame = try topFrame(try self.columnAt(col));
        try frame.append(self.bytes_arena.allocator(), try self.own(val));
    }

    pub fn appendNestedBytes(self: *DynamicWriter, col: usize, data: []const u8) DynamicWriterError!void {
        try self.appendNestedValue(col, .{ .bytes_val = data });
    }

    pub fn appendNestedFixedBytes(self: *DynamicWriter, col: usize, data: []const u8) DynamicWriterError!void {
        try self.appendNestedValue(col, .{ .fixed_bytes_val = data });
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

        for (open.columns) |*column| for (0..column.leaves.len) |leaf| {
            // A refused write returns the target's error.
            chunks[written] = self.writeChunk(column, leaf, open.page_index_on) catch |e| return self.target_writer.failure orelse e;
            written += 1;
        };

        self.row_groups.appendAssumeCapacity(.{ .chunks = chunks, .num_rows = num_rows });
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
        var opts = self.resolveOpts(column, index);
        const bounds: column_writer.ChunkBounds = .{ .order = leaf.order, .max_bound_len = null };

        var page_index: ?page_index_writer.PageIndexBuilder = if (page_index_on) .init(allocator, leaf.order) else null;
        errdefer if (page_index) |*p| p.deinit();
        opts.pages.page_index = if (page_index) |*p| p else null;

        const result: column_writer.ColumnChunkResult = switch (column.rows) {
            .flat => |values| switch (column.type_) {
                inline .bool_, .int32, .int64, .float_, .double_, .bytes, .fixed_bytes => |type_| flushFlat(
                    comptime type_.toPhysicalType().?,
                    allocator,
                    writer,
                    leaf,
                    values.items,
                    offset,
                    !column.required,
                    opts,
                    bounds,
                ) catch |e| return mapFlushError(e),
                .nested => return error.InvalidState,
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
                            opts.pages,
                        ) catch |e| return mapFlushError(e);
                    },
                };
            },
        };
        return .init(result, page_index);
    }

    fn mapFlushError(e: anyerror) DynamicWriterError {
        return switch (e) {
            error.UnsupportedEncoding => error.UnsupportedEncoding,
            error.OutOfMemory => error.OutOfMemory,
            // A value of another type than its column.
            error.InvalidData => error.InvalidData,
            else => error.WriteError,
        };
    }

    /// Writes the column chunk of a flat column of `physical` from the values of its rows.
    fn flushFlat(
        comptime physical: format.PhysicalType,
        allocator: Allocator,
        writer: *std.Io.Writer,
        leaf: leaf_table.Leaf,
        items: []const Value,
        offset: i64,
        is_optional: bool,
        opts: LeafOptions,
        bounds: column_writer.ChunkBounds,
    ) !column_writer.ColumnChunkResult {
        const T = page_writer.Elem(physical);
        const typed = try allocator.alloc(types.Optional(T), items.len);
        defer allocator.free(typed);
        for (items, typed) |v, *out| {
            out.* = if (v.isNull()) .null_value else .{
                .value = extractTyped(T, v) orelse return error.InvalidData,
            };
        }

        if (physical == .fixed_len_byte_array) return column_writer.writeColumnChunkFixedByteArrayOptionalWithEncoding(
            allocator, writer, leaf.path, typed,
            try safe.castTo(u32, leaf.info.element.type_length.?), // a fixed column has a length
            is_optional, offset, opts.codec, opts.pages.values, opts.pages.max_page_size, opts.pages.write_page_checksum,
            opts.pages.page_index, bounds,
        );
        return column_writer.writeColumnChunkOptionalWithEncoding(
            T, allocator, writer, leaf.path, typed,
            is_optional, offset, opts.codec, opts.pages.values, opts.pages.max_page_size, opts.pages.write_page_checksum,
            opts.pages.page_index, bounds,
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
            else => @compileError("Unsupported column type: " ++ @typeName(T)),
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
            // Parquet spec limits ordinal to i16
            copy.* = try column_writer.rowGroup(chunks, rg.num_rows, safe.castTo(i16, i) catch null, self.sorting_columns);
        }

        // For each row group in order, every ColumnIndex, then every OffsetIndex, as
        // parquet-mr and PyArrow lay them out.
        for (std.enums.values(column_writer.PageIndexPart)) |part| {
            for (self.row_groups.items, row_groups) |rg, copy| {
                for (rg.chunks, copy.columns) |*written, *chunk| {
                    try written.writePageIndex(self.allocator, &self.target_writer, part, chunk);
                }
            }
        }

        try self.writeFooter(open.schema, row_groups, total_rows);
        try self.target_writer.close();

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
            try self.target_writer.write(part);
        }
    }

    /// The footer's schema of `columns`, in `arena`; the names stay owned by the columns.
    fn buildSchema(arena: Allocator, columns: []const PendingColumn) DynamicWriterError![]format.SchemaElement {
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
        self.leaf_types.deinit(allocator);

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
