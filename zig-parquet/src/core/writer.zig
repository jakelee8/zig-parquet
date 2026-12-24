//! Parquet Writer
//!
//! High-level API for writing Parquet files.
//!
//! ## Example
//! ```zig
//! const parquet = @import("parquet");
//!
//! var writer = try parquet.Writer.init(allocator, file, &.{
//!     .{ .name = "id", .type = .int64, .optional = true },
//!     .{ .name = "name", .type = .byte_array, .optional = true },
//! });
//! defer writer.deinit();
//!
//! // Use writeColumnOptional for unified nullable/non-nullable handling
//! try writer.writeColumnOptional(i64, 0, &[_]parquet.Optional(i64){
//!     .{ .value = 1 }, .{ .value = 2 }, .{ .null_value = {} },
//! });
//! try writer.writeColumnOptional([]const u8, 1, &[_]parquet.Optional([]const u8){
//!     .{ .value = "a" }, .{ .null_value = {} }, .{ .value = "c" },
//! });
//!
//! try writer.close();
//! ```

const std = @import("std");
const io = std.testing.io;
const safe = @import("safe.zig");
const format = @import("format.zig");
const thrift = @import("thrift/mod.zig");
const column_writer = @import("column_writer.zig");
const geo = @import("geo/mod.zig");
const build_options = @import("build_options");
const map_encoder = @import("map_encoder.zig");
const types = @import("types.zig");
const schema_mod = @import("schema.zig");
const value_mod = @import("value.zig");
const nested_mod = @import("nested.zig");
const column_def_mod = @import("column_def.zig");
const write_target = @import("write_target.zig");
const page_index_writer = @import("page_index_writer.zig");
const values_writer = @import("column_write_values.zig");
const leaf_table = @import("leaf_table.zig");

const Optional = types.Optional;
const Leaf = leaf_table.Leaf;
const WrittenChunk = column_writer.WrittenChunk;
const LeafEntries = values_writer.LeafEntries;
const MapEntry = map_encoder.MapEntry;
pub const SchemaNode = schema_mod.SchemaNode;
pub const Value = value_mod.Value;

// Re-export column definition types
pub const ColumnDef = column_def_mod.ColumnDef;
pub const StructField = column_def_mod.StructField;

// Re-export write target types
pub const WriteTarget = write_target.WriteTarget;
pub const WriteTargetWriter = write_target.WriteTargetWriter;
pub const WriteError = write_target.WriteError;
pub const BackendCleanup = @import("parquet_reader.zig").BackendCleanup;


/// The shape of a column. A `ColumnDef` that sets several of its flags has the shape of the
/// first one set, in the order of the fields here; no other code reads the flags.
const Shape = union(enum) {
    node: *const SchemaNode,
    list,
    struct_: []const StructField,
    /// The value type; the key type is the column's `type_`.
    map: format.PhysicalType,
    flat,

    fn of(def: ColumnDef) error{InvalidSchema}!Shape {
        if (def.schema_node) |node| return .{ .node = node };
        if (def.is_list) return .list;
        if (def.is_struct) {
            const fields = def.struct_fields orelse return error.InvalidSchema;
            if (fields.len == 0) return error.InvalidSchema;
            return .{ .struct_ = fields };
        }
        if (def.is_map) return .{ .map = def.map_value_type orelse return error.InvalidSchema };
        return .flat;
    }
};

/// Writer state
const State = enum {
    open,
    closed,
};

pub const WriterError = types.WriterError;

/// Parquet file writer
///
/// Each column write and `close` take effect whole or not at all: after an error the call can
/// be repeated, and what it had already written stays in the file as unused bytes. Only a
/// write that the target refused is final: every later write and `close` then return
/// `error.WriteError`.
pub const Writer = struct {
    allocator: std.mem.Allocator,
    target_writer: WriteTargetWriter,
    columns: []const ColumnDef,
    state: State,
    num_rows: ?i64,

    /// Owns `schema` and `leaves`.
    schema_arena: std.heap.ArenaAllocator,
    /// The footer's schema, built from `columns` at init.
    schema: []format.SchemaElement,
    /// The leaf columns of each column, from `schema`.
    leaves: []const []const Leaf,
    /// Per leaf column, its chunk; null for a column not yet written.
    slots: []?WrittenChunk,

    sorting_columns: ?[]const format.SortingColumn = null,

    /// Target size of a data page, in bytes. Null writes each column chunk as one data page.
    /// Pages of list, struct and map columns end only before a row, so a page holds whole
    /// rows and can exceed this size. Applies to the columns written after it is set.
    max_page_size: ?usize = null,
    /// Write an OffsetIndex and a ColumnIndex for every column chunk, after the column data
    /// and before the footer, and point the chunk's metadata at them. Set before writing
    /// columns: once a column is written, writing another column or closing with a
    /// different value returns `error.InvalidState`, since the file would hold indexes for
    /// some of its columns only.
    write_page_index: bool = false,
    /// `write_page_index` when the first column was written.
    page_index_on: ?bool = null,
    /// With `write_page_index`, the names of the top-level columns that get a page index;
    /// the other columns get none. Null indexes every column. Set before writing columns.
    page_index_columns: ?[]const []const u8 = null,
    /// The chunk statistics of a BYTE_ARRAY or FIXED_LEN_BYTE_ARRAY column omit a min or a
    /// max longer than this many bytes, and keep the null count. Null keeps every min and max.
    /// Applies to the columns written after it is set.
    statistics_max_bytes: ?usize = null,
    /// Key-value pairs of the footer, written before the `geo` pair of geospatial columns.
    /// The writer does not copy them: they must live until `close` returns.
    key_value_metadata: ?[]const format.KeyValue = null,
    /// The name of the root element of the schema.
    schema_name: []const u8 = "schema",

    _backend_cleanup: ?BackendCleanup = null,
    _to_owned_slice_fn: ?*const fn (*anyopaque) error{OutOfMemory}![]u8 = null,
    _to_owned_slice_ctx: ?*anyopaque = null,

    const Self = @This();

    /// Initialize a writer with a WriteTarget. The caller manages target lifetime
    /// unless _backend_cleanup is set (by convenience constructors in api/zig/).
    pub fn initWithTarget(
        allocator: std.mem.Allocator,
        target: WriteTarget,
        columns: []const ColumnDef,
    ) WriterError!Self {
        var schema_arena: std.heap.ArenaAllocator = .init(allocator);
        errdefer schema_arena.deinit();
        const schema = try buildSchema(schema_arena.allocator(), columns);
        const leaves = try leaf_table.build(schema_arena.allocator(), schema);
        const slots = allocator.alloc(?WrittenChunk, leaf_table.count(leaves)) catch return error.OutOfMemory;
        errdefer allocator.free(slots);
        @memset(slots, null);

        var self: Self = .{
            .allocator = allocator,
            .target_writer = WriteTargetWriter.init(target),
            .columns = columns,
            .state = .open,
            .num_rows = null,
            .schema_arena = schema_arena,
            .schema = schema,
            .leaves = leaves,
            .slots = slots,
        };
        self.target_writer.write(format.PARQUET_MAGIC) catch return error.WriteError;
        return self;
    }

    /// Clean up resources
    pub fn deinit(self: *Self) void {
        for (self.slots) |*slot| if (slot.*) |*chunk| chunk.deinit(self.allocator);
        self.allocator.free(self.slots);
        self.schema_arena.deinit();

        if (self._backend_cleanup) |cleanup| {
            cleanup.deinit_fn(cleanup.ptr, self.allocator);
        }
    }

    /// Map Zig type to Parquet PhysicalType at comptime
    fn physicalTypeFor(comptime T: type) format.PhysicalType {
        return if (T == i32) .int32
        else if (T == i64) .int64
        else if (T == f32) .float
        else if (T == f64) .double
        else if (T == bool) .boolean
        else if (T == []const u8) .byte_array
        else @compileError("Unsupported column type: " ++ @typeName(T));
    }

    /// Write a column (non-nullable)
    /// Supports: i32, i64, f32, f64, bool, []const u8
    /// Deprecated: Use writeColumnOptional with Optional(T) instead.
    pub fn writeColumn(self: *Self, comptime T: type, column_index: usize, values: []const T) WriterError!void {
        // Convert to Optional and delegate to writeColumnOptional
        const optional_values = self.allocator.alloc(Optional(T), values.len) catch return error.OutOfMemory;
        defer self.allocator.free(optional_values);
        for (values, 0..) |v, i| {
            optional_values[i] = Optional(T).from(v);
        }
        return self.writeColumnOptional(T, column_index, optional_values);
    }

    /// Write a nullable column
    /// Supports: i32, i64, f32, f64, bool, []const u8
    /// Deprecated: Use writeColumnOptional with Optional(T) instead.
    pub fn writeColumnNullable(self: *Self, comptime T: type, column_index: usize, values: []const ?T) WriterError!void {
        // Convert ?T to Optional(T) and delegate to writeColumnOptional
        const optional_values = self.allocator.alloc(Optional(T), values.len) catch return error.OutOfMemory;
        defer self.allocator.free(optional_values);
        for (values, 0..) |v, i| {
            optional_values[i] = Optional(T).from(v);
        }
        return self.writeColumnOptional(T, column_index, optional_values);
    }

    /// Write a column with Optional values (unified API).
    /// This is the preferred method - accepts the same Optional(T) type that Reader returns.
    /// Works for both required and optional columns (uses schema to control def levels).
    /// Supports: i32, i64, f32, f64, bool, []const u8
    pub fn writeColumnOptional(self: *Self, comptime T: type, column_index: usize, values: []const Optional(T)) WriterError!void {
        const physical_type = comptime physicalTypeFor(T);
        const leaves = try self.validateColumnWrite(column_index, physical_type);
        const rows = try self.checkWrite(leaves, values.len);
        const leaf = leaves[0];
        const col_def = self.columns[column_index];

        var page_index = self.pageIndexFor(leaf);
        errdefer if (page_index) |*p| p.deinit();
        const builder = if (page_index) |*p| p else null;
        const writer = self.target_writer.writer();
        const bounds = self.chunkBounds(leaf);
        const result = if (T == []const u8)
            column_writer.writeColumnChunkByteArrayOptionalWithEncoding(
                self.allocator,
                writer,
                leaf.path,
                values,
                col_def.optional,
                self.target_writer.position,
                col_def.codec,
                .plain,
                self.max_page_size,
                true, // write_page_checksum
                builder,
                bounds,
            ) catch |e| return mapColumnError(e)
        else
            column_writer.writeColumnChunkOptionalWithEncoding(
                T,
                self.allocator,
                writer,
                leaf.path,
                values,
                col_def.optional,
                self.target_writer.position,
                col_def.codec,
                .plain,
                self.max_page_size,
                true, // write_page_checksum
                builder,
                bounds,
            ) catch |e| return mapColumnError(e);

        var chunk: WrittenChunk = .init(result, page_index);
        if (T == []const u8) chunk.bbox = boundingBox(col_def, values);
        self.commit(leaves, &.{chunk}, rows);
    }

    /// Write a fixed length byte array column (non-nullable)
    /// Deprecated: Use writeColumnFixedByteArrayOptional with Optional([]const u8) instead.
    pub fn writeColumnFixedByteArray(self: *Self, column_index: usize, values: []const []const u8) WriterError!void {
        // Convert to Optional and delegate to writeColumnFixedByteArrayOptional
        const optional_values = self.allocator.alloc(Optional([]const u8), values.len) catch return error.OutOfMemory;
        defer self.allocator.free(optional_values);
        for (values, 0..) |v, i| {
            optional_values[i] = Optional([]const u8).from(v);
        }
        return self.writeColumnFixedByteArrayOptional(column_index, optional_values);
    }

    /// Write a fixed length byte array column with Optional values (unified API).
    /// This is the preferred method - accepts the same Optional type that Reader returns.
    /// Works for both required and optional columns (uses schema to control def levels).
    pub fn writeColumnFixedByteArrayOptional(self: *Self, column_index: usize, values: []const Optional([]const u8)) WriterError!void {
        const leaves = try self.validateColumnWrite(column_index, .fixed_len_byte_array);
        const rows = try self.checkWrite(leaves, values.len);
        const leaf = leaves[0];
        const col_def = self.columns[column_index];
        const fixed_len = try safe.castTo(u32, leaf.info.element.type_length orelse return error.InvalidFixedLength);

        var page_index = self.pageIndexFor(leaf);
        errdefer if (page_index) |*p| p.deinit();
        const result = column_writer.writeColumnChunkFixedByteArrayOptionalWithEncoding(
            self.allocator,
            self.target_writer.writer(),
            leaf.path,
            values,
            fixed_len,
            col_def.optional,
            self.target_writer.position,
            col_def.codec,
            col_def.value_encoding,
            self.max_page_size,
            true, // write_page_checksum
            if (page_index) |*p| p else null,
            self.chunkBounds(leaf),
        ) catch |e| return mapColumnError(e);

        var chunk: WrittenChunk = .init(result, page_index);
        chunk.bbox = boundingBox(col_def, values);
        self.commit(leaves, &.{chunk}, rows);
    }

    /// Write a list column of i32 values
    pub fn writeListColumnI32(
        self: *Self,
        column_index: usize,
        lists: []const Optional([]const Optional(i32)),
    ) WriterError!void {
        return self.writeListColumn(i32, column_index, lists);
    }

    /// Write a list column for any supported element type (i32, i64, f32, f64, bool, []const u8).
    /// A null list requires an optional column (`optional`), and a null element an optional
    /// element (`element_optional`); otherwise the call returns `error.NullInRequiredColumn`.
    pub fn writeListColumn(
        self: *Self,
        comptime T: type,
        column_index: usize,
        lists: []const Optional([]const Optional(T)),
    ) WriterError!void {
        const pt = comptime physicalTypeFor(T);
        const leaves = try self.validateListColumnWrite(column_index, pt);
        const rows = try self.checkWrite(leaves, lists.len);
        const col_def = self.columns[column_index];

        // Definition levels: 0 for a null list (optional list only), `empty_def` for an empty
        // list, `empty_def + 1` for a null element (optional element only), `max_def` for a
        // value.
        const empty_def: u32 = @intFromBool(col_def.optional);
        const max_def: u8 = @intCast(empty_def + 1 + @intFromBool(col_def.element_optional));

        var leaf: LeafEntries(T) = .{};
        defer leaf.deinit(self.allocator);
        for (lists) |list| switch (list) {
            .null_value => {
                if (!col_def.optional) return error.NullInRequiredColumn;
                try leaf.append(self.allocator, 0, 0, null);
            },
            .value => |elements| {
                if (elements.len == 0) try leaf.append(self.allocator, empty_def, 0, null);
                for (elements, 0..) |element, i| {
                    const r: u32 = if (i == 0) 0 else 1;
                    switch (element) {
                        .null_value => {
                            if (!col_def.element_optional) return error.NullInRequiredColumn;
                            try leaf.append(self.allocator, empty_def + 1, r, null);
                        },
                        .value => |v| try leaf.append(self.allocator, max_def, r, v),
                    }
                }
            },
        };

        const chunk = try self.writeEntries(T, leaves[0], &leaf, max_def, 1, col_def.codec);
        self.commit(leaves, &.{chunk}, rows);
    }

    fn validateListColumnWrite(self: *Self, column_index: usize, expected_type: format.PhysicalType) WriterError![]const Leaf {
        if (self.state == .closed) return error.InvalidState;
        if (column_index >= self.columns.len) return error.InvalidColumnIndex;

        const col_def = self.columns[column_index];
        if (try Shape.of(col_def) != .list) return error.TypeMismatch;
        if (col_def.type_ != expected_type) return error.TypeMismatch;
        return self.leaves[column_index];
    }

    // =========================================================================
    // Struct field write methods
    // =========================================================================

    /// Write a struct field
    /// Supports: i32, i64, f32, f64, bool, []const u8
    /// parent_nulls indicates which rows have a null parent struct. A null parent requires an
    /// optional struct, and a null value an optional field; otherwise the call returns
    /// `error.NullInRequiredColumn`.
    pub fn writeStructField(
        self: *Self,
        comptime T: type,
        struct_col_index: usize,
        field_index: usize,
        values: []const ?T,
        parent_nulls: []const bool,
    ) WriterError!void {
        const physical_type = comptime physicalTypeFor(T);
        const leaves = try self.validateStructFieldWrite(struct_col_index, field_index, physical_type);
        if (parent_nulls.len != values.len) return error.RowCountMismatch;
        const rows = try self.checkWrite(leaves, values.len);

        const col_def = self.columns[struct_col_index];
        const field = col_def.struct_fields.?[field_index]; // a struct column has its fields

        // Definition levels: 0 for a null struct (optional struct only), `null_def` for a null
        // field (optional field only), `max_def` for a value.
        const null_def: u32 = @intFromBool(col_def.optional);
        const max_def: u8 = @intCast(null_def + @intFromBool(field.optional));

        var leaf: LeafEntries(T) = .{};
        defer leaf.deinit(self.allocator);
        for (values, parent_nulls) |maybe_val, parent_null| {
            if (parent_null) {
                if (!col_def.optional) return error.NullInRequiredColumn;
                try leaf.append(self.allocator, 0, 0, null);
            } else if (maybe_val) |val| {
                try leaf.append(self.allocator, max_def, 0, val);
            } else {
                if (!field.optional) return error.NullInRequiredColumn;
                try leaf.append(self.allocator, null_def, 0, null);
            }
        }

        const chunk = try self.writeEntries(T, leaves[0], &leaf, max_def, 0, col_def.codec);
        self.commit(leaves, &.{chunk}, rows);
    }

    /// The leaf of the struct field, as a slice of one.
    fn validateStructFieldWrite(self: *Self, struct_col_index: usize, field_index: usize, expected_type: format.PhysicalType) WriterError![]const Leaf {
        if (self.state == .closed) return error.InvalidState;
        if (struct_col_index >= self.columns.len) return error.InvalidColumnIndex;

        const fields = switch (try Shape.of(self.columns[struct_col_index])) {
            .struct_ => |fields| fields,
            else => return error.TypeMismatch,
        };
        if (field_index >= fields.len) return error.InvalidColumnIndex;
        if (fields[field_index].type_ != expected_type) return error.TypeMismatch;
        return self.leaves[struct_col_index][field_index..][0..1];
    }

    // =========================================================================
    // Map column write methods
    // =========================================================================

    /// Write a map column with the given key and value types.
    /// Supported types: i32, i64, f32, f64, bool, []const u8.
    /// A null map requires an optional column (`optional`), and a null value an optional
    /// value (`map_value_optional`); otherwise the call returns `error.NullInRequiredColumn`.
    pub fn writeMapColumn(
        self: *Self,
        comptime K: type,
        comptime V: type,
        column_index: usize,
        maps: []const Optional([]const MapEntry(K, V)),
    ) WriterError!void {
        const key_pt = comptime zigTypeToPhysicalType(K);
        const value_pt = comptime zigTypeToPhysicalType(V);
        const leaves = try self.validateMapColumnWrite(column_index, key_pt, value_pt);
        const rows = try self.checkWrite(leaves, maps.len);
        const col_def = self.columns[column_index];

        // Definition levels of both leaves: 0 for a null map (optional map only), `empty_def`
        // for an empty map. A key is at `empty_def + 1`. A value is at `value_max_def`, a null
        // value (optional value only) at `empty_def + 1`.
        const empty_def: u32 = @intFromBool(col_def.optional);
        const key_max_def: u8 = @intCast(empty_def + 1);
        const value_max_def: u8 = @intCast(empty_def + 1 + @intFromBool(col_def.map_value_optional));

        var keys: LeafEntries(K) = .{};
        defer keys.deinit(self.allocator);
        var vals: LeafEntries(V) = .{};
        defer vals.deinit(self.allocator);
        for (maps) |map| switch (map) {
            .null_value => {
                if (!col_def.optional) return error.NullInRequiredColumn;
                try keys.append(self.allocator, 0, 0, null);
                try vals.append(self.allocator, 0, 0, null);
            },
            .value => |entries| {
                if (entries.len == 0) {
                    try keys.append(self.allocator, empty_def, 0, null);
                    try vals.append(self.allocator, empty_def, 0, null);
                }
                for (entries, 0..) |entry, i| {
                    const r: u32 = if (i == 0) 0 else 1;
                    try keys.append(self.allocator, key_max_def, r, entry.key);
                    switch (entry.value) {
                        .null_value => {
                            if (!col_def.map_value_optional) return error.NullInRequiredColumn;
                            try vals.append(self.allocator, empty_def + 1, r, null);
                        },
                        .value => |v| try vals.append(self.allocator, value_max_def, r, v),
                    }
                }
            },
        };

        var key_chunk = try self.writeEntries(K, leaves[0], &keys, key_max_def, 1, col_def.codec);
        errdefer key_chunk.deinit(self.allocator);
        const value_chunk = try self.writeEntries(V, leaves[1], &vals, value_max_def, 1, col_def.codec);
        self.commit(leaves, &.{ key_chunk, value_chunk }, rows);
    }

    /// Write a map column with string keys and i32 values.
    /// Convenience wrapper around writeMapColumn.
    pub fn writeMapColumnStringInt32(
        self: *Self,
        column_index: usize,
        maps: []const Optional([]const MapEntry([]const u8, i32)),
    ) WriterError!void {
        return self.writeMapColumn([]const u8, i32, column_index, maps);
    }

    fn zigTypeToPhysicalType(comptime T: type) format.PhysicalType {
        if (T == i32) return .int32;
        if (T == i64) return .int64;
        if (T == f32) return .float;
        if (T == f64) return .double;
        if (T == bool) return .boolean;
        if (T == []const u8) return .byte_array;
        @compileError("Unsupported map key/value type");
    }

    /// Write a column using the Value type for nested data.
    /// This method uses the SchemaNode defined in the ColumnDef to split
    /// the nested Value data into the appropriate physical columns. A value that does not
    /// fit the schema returns `error.TypeMismatch`, and nothing of the column is written.
    ///
    /// Example:
    /// ```zig
    /// // Define schema: list<struct<id: i64, name: string>>
    /// const id_node = SchemaNode{ .int64 = .{} };
    /// const name_node = SchemaNode{ .byte_array = .{} };
    /// const struct_node = SchemaNode{ .struct_ = .{ .fields = &.{
    ///     .{ .name = "id", .node = &id_node },
    ///     .{ .name = "name", .node = &name_node },
    /// }}};
    /// const list_node = SchemaNode{ .list = &struct_node };
    ///
    /// const columns = [_]ColumnDef{ColumnDef.fromNode("items", &list_node)};
    /// var writer = try Writer.init(allocator, file, &columns);
    ///
    /// // Write data as Value
    /// const row_values = [_]Value{...};  // Array of list values, one per row
    /// try writer.writeNestedColumn(0, &row_values);
    /// ```
    pub fn writeNestedColumn(
        self: *Self,
        column_index: usize,
        rows: []const Value,
    ) WriterError!void {
        if (self.state == .closed) return error.InvalidState;
        if (column_index >= self.columns.len) return error.InvalidColumnIndex;

        const col_def = self.columns[column_index];
        const node = switch (try Shape.of(col_def)) {
            .node => |node| node,
            else => return error.TypeMismatch,
        };
        const leaves = self.leaves[column_index];
        const row_count = try self.checkWrite(leaves, rows.len);

        const infos = try self.allocator.alloc(format.ColumnInfo, leaves.len);
        defer self.allocator.free(infos);
        for (infos, leaves) |*info, leaf| info.* = leaf.info;
        var split = try nested_mod.SplitColumn.init(self.allocator, node, infos);
        defer split.deinit(self.allocator);
        for (rows) |row| {
            try split.stage(self.allocator, row);
            split.commit();
        }

        const chunks = try self.allocator.alloc(WrittenChunk, leaves.len);
        defer self.allocator.free(chunks);
        var written: usize = 0;
        errdefer for (chunks[0..written]) |*chunk| chunk.deinit(self.allocator);
        for (split.leaves, leaves, chunks) |*entries, leaf, *chunk| {
            chunk.* = switch (entries.entries) {
                inline else => |_, kind| blk: {
                    const committed = entries.committed(kind);
                    const levels: values_writer.Levels = .{ .def = committed.def, .rep = committed.rep, .max_def = entries.max_def, .max_rep = leaf.info.max_rep_level };
                    break :blk try self.writeLeaf(kind, leaf, committed.values, levels, col_def.codec);
                },
            };
            written += 1;
        }
        self.commit(leaves, chunks, row_count);
    }

    /// The key and value leaves of the map column.
    fn validateMapColumnWrite(self: *Self, column_index: usize, expected_key_type: format.PhysicalType, expected_value_type: format.PhysicalType) WriterError![]const Leaf {
        if (self.state == .closed) return error.InvalidState;
        if (column_index >= self.columns.len) return error.InvalidColumnIndex;

        const col_def = self.columns[column_index];
        const value_type = switch (try Shape.of(col_def)) {
            .map => |value_type| value_type,
            else => return error.TypeMismatch,
        };
        if (col_def.type_ != expected_key_type) return error.TypeMismatch;
        if (value_type != expected_value_type) return error.TypeMismatch;

        return self.leaves[column_index];
    }

    /// Finalize and close the Parquet writer.
    /// Finalize the file: write footer and close the target.
    pub fn close(self: *Self) WriterError!void {
        if (self.state == .closed) return error.InvalidState;
        // Before the check for missing columns, of which a refused write is the cause.
        if (self.target_writer.failure != null) return error.WriteError;

        try self.checkPageIndexUnchanged();
        // Callers set `schema_name` after init.
        self.schema[0].name = self.schema_name;

        // The footer's copies of the chunks, which get the locations of the page indexes.
        const chunks = self.allocator.alloc(format.ColumnChunk, self.slots.len) catch return error.OutOfMemory;
        defer self.allocator.free(chunks);
        for (self.slots, chunks) |slot, *chunk| chunk.* = (slot orelse return error.ColumnNotWritten).chunk;

        if (self.write_page_index) {
            // Every ColumnIndex, then every OffsetIndex; DynamicWriter uses the same order.
            for (std.enums.values(column_writer.PageIndexPart)) |part| {
                for (self.slots, chunks) |*slot, *chunk| {
                    slot.*.?.writePageIndex(self.allocator, &self.target_writer, part, chunk) catch |e| return switch (e) {
                        error.OutOfMemory => error.OutOfMemory,
                        error.WriteError => error.WriteError,
                        error.IntegerOverflow => error.IntegerOverflow,
                    };
                }
            }
        }
        try self.writeFooter(chunks);
        self.target_writer.close() catch return error.WriteError;

        self.state = .closed;
    }

    /// Get the written buffer data after close (buffer backend only).
    /// Only works when _to_owned_slice_fn is set by convenience constructors.
    /// Caller owns the returned slice and must free it with the allocator.
    pub fn toOwnedSlice(self: *Self) WriterError![]u8 {
        if (self.state != .closed) return error.InvalidState;
        const func = self._to_owned_slice_fn orelse return error.InvalidState;
        return func(self._to_owned_slice_ctx.?) catch return error.OutOfMemory;
    }

    /// Writes the footer of the one row group of `chunks`, its length and the closing magic.
    fn writeFooter(self: *Self, chunks: []format.ColumnChunk) WriterError!void {
        var total_byte_size: i64 = 0;
        // The first page of the row group. Columns are written in any order, and a failed write
        // leaves unused bytes.
        var file_offset = self.target_writer.position;
        for (chunks) |chunk| {
            file_offset = @min(file_offset, chunk.file_offset);
            if (chunk.meta_data) |md| {
                total_byte_size = std.math.add(i64, total_byte_size, md.total_compressed_size) catch return error.IntegerOverflow;
            }
        }

        const row_group = format.RowGroup{
            .columns = chunks,
            .total_byte_size = total_byte_size,
            .num_rows = self.num_rows orelse 0,
            .sorting_columns = self.sorting_columns,
            .file_offset = file_offset,
            .total_compressed_size = total_byte_size,
            .ordinal = 0,
        };

        // Build row groups array
        const row_groups = self.allocator.alloc(format.RowGroup, 1) catch return error.OutOfMemory;
        defer self.allocator.free(row_groups);
        row_groups[0] = row_group;

        // Build GeoParquet metadata if there are geospatial columns
        const geo_metadata = try self.buildGeoParquetMetadata();
        defer if (geo_metadata) |gm| {
            self.allocator.free(gm);
        };

        // The caller's key-value pairs, then the geo pair of geospatial columns
        const user_pairs = self.key_value_metadata orelse &.{};
        const pair_count = user_pairs.len + @intFromBool(geo_metadata != null);
        var key_value_slice: ?[]format.KeyValue = null;
        if (pair_count > 0) {
            const kv = self.allocator.alloc(format.KeyValue, pair_count) catch return error.OutOfMemory;
            @memcpy(kv[0..user_pairs.len], user_pairs);
            if (geo_metadata) |gm| kv[user_pairs.len] = .{ .key = "geo", .value = gm };
            key_value_slice = kv;
        }
        defer if (key_value_slice) |kv| self.allocator.free(kv);

        // Build file metadata
        const metadata = format.FileMetaData{
            .version = 1,
            .schema = self.schema,
            .num_rows = self.num_rows orelse 0,
            .row_groups = row_groups,
            .key_value_metadata = key_value_slice,
            .created_by = "zig-parquet",
        };

        // Serialize footer
        var thrift_writer = thrift.CompactWriter.init(self.allocator);
        defer thrift_writer.deinit();

        metadata.serialize(&thrift_writer) catch return error.OutOfMemory;
        const footer = thrift_writer.getWritten();

        var len_buf: [4]u8 = undefined;
        std.mem.writeInt(u32, &len_buf, try safe.castTo(u32, footer.len), .little);
        for ([_][]const u8{ footer, &len_buf, format.PARQUET_MAGIC }) |part| {
            self.target_writer.write(part) catch return error.WriteError;
        }
    }

    /// Build GeoParquet metadata JSON for geospatial columns.
    /// Returns null if there are no geospatial columns.
    fn buildGeoParquetMetadata(self: *Self) error{OutOfMemory}!?[]u8 {
        if (!build_options.enable_geospatial) return null;
        // Count geospatial columns
        var geo_count: usize = 0;
        for (self.columns) |col| {
            if (col.logical_type) |lt| {
                switch (lt) {
                    .geometry, .geography => geo_count += 1,
                    else => {},
                }
            }
        }

        if (geo_count == 0) return null;

        // Build GeoColumnInfo for each geospatial column
        const geo_columns = try self.allocator.alloc(geo.GeoColumnInfo, geo_count);
        defer self.allocator.free(geo_columns);

        var idx: usize = 0;
        var primary_column: ?[]const u8 = null;

        for (self.columns, self.leaves) |col, leaves| {
            if (col.logical_type) |lt| {
                // A flat column's one leaf has the box; `close` has checked that it is written.
                const bbox = if (leaves.len > 0) self.slots[leaves[0].info.column_index].?.bbox else column_writer.no_bbox;
                switch (lt) {
                    .geometry => |g| {
                        geo_columns[idx] = .{
                            .name = col.name,
                            .crs = g.crs,
                            .is_geography = false,
                            .algorithm = null,
                            .bbox = bbox,
                            .geometry_types = null,
                        };
                        if (primary_column == null) primary_column = col.name;
                        idx += 1;
                    },
                    .geography => |g| {
                        geo_columns[idx] = .{
                            .name = col.name,
                            .crs = g.crs,
                            .is_geography = true,
                            .algorithm = g.algorithm,
                            .bbox = bbox,
                            .geometry_types = null,
                        };
                        if (primary_column == null) primary_column = col.name;
                        idx += 1;
                    },
                    else => {},
                }
            }
        }

        return geo.generateMetadata(self.allocator, geo_columns, primary_column) catch return error.OutOfMemory;
    }

    fn validateColumnWrite(self: *Self, column_index: usize, expected_type: format.PhysicalType) WriterError![]const Leaf {
        if (self.state == .closed) return error.InvalidState;
        if (column_index >= self.columns.len) return error.InvalidColumnIndex;

        const col_def = self.columns[column_index];
        if (try Shape.of(col_def) != .flat) return error.TypeMismatch;
        if (col_def.type_ != expected_type) return error.TypeMismatch;
        return self.leaves[column_index];
    }

    /// The checks of every column write after those of the shape and the types: the leaves
    /// are not written, the row count is that of the columns before them, and
    /// `write_page_index` is unchanged. Returns the row count.
    fn checkWrite(self: *const Self, leaves: []const Leaf, row_count: usize) WriterError!i64 {
        for (leaves) |leaf| if (self.slots[leaf.info.column_index] != null) return error.ColumnAlreadyWritten;
        const rows = safe.castTo(i64, row_count) catch return error.TooManyRows;
        if (self.num_rows) |existing| if (existing != rows) return error.RowCountMismatch;
        try self.checkPageIndexUnchanged();
        return rows;
    }

    /// Takes every written column out of the file, whose bytes stay as unused ones, so that
    /// the columns can be written again.
    pub fn discardColumns(self: *Self) void {
        for (self.slots) |*slot| {
            if (slot.*) |*chunk| chunk.deinit(self.allocator);
            slot.* = null;
        }
        self.num_rows = null;
        self.page_index_on = null;
    }

    /// Makes the written chunks of `leaves` part of the file.
    fn commit(self: *Self, leaves: []const Leaf, chunks: []const WrittenChunk, rows: i64) void {
        for (leaves, chunks) |leaf, chunk| self.slots[leaf.info.column_index] = chunk;
        self.num_rows = rows;
        self.page_index_on = self.write_page_index;
    }

    fn chunkBounds(self: *const Self, leaf: Leaf) column_writer.ChunkBounds {
        return .{ .order = leaf.order, .max_bound_len = self.statistics_max_bytes };
    }

    /// The bounding box of the values of a GEOMETRY or GEOGRAPHY column.
    fn boundingBox(col_def: ColumnDef, values: []const Optional([]const u8)) column_writer.Bbox {
        if (!build_options.enable_geospatial) return column_writer.no_bbox;
        switch (col_def.logical_type orelse return null) {
            .geometry, .geography => {},
            else => return null,
        }
        var builder: geo.BoundingBoxBuilder = .init();
        for (values) |value| switch (value) {
            .value => |wkb| builder.update(wkb),
            .null_value => {},
        };
        return builder.build();
    }

    /// Count schema elements needed for a SchemaNode
    pub fn countSchemaElements(node: *const SchemaNode) usize {
        return switch (node.*) {
            .optional => |child| countSchemaElements(child),
            .list => |element| 2 + countSchemaElements(element), // container + list + element(s)
            .map => |m| 2 + countSchemaElements(m.key) + countSchemaElements(m.value), // container + key_value + key + value
            .struct_ => |s| {
                var count: usize = 1; // group element
                for (s.fields) |f| {
                    count += countSchemaElements(f.node);
                }
                return count;
            },
            // Primitives: 1 element each
            .boolean, .int32, .int64, .float, .double, .byte_array, .fixed_len_byte_array => 1,
        };
    }

    /// Generate schema elements from a SchemaNode recursively
    pub fn generateSchemaFromNodeStatic(
        schema: []format.SchemaElement,
        start_idx: usize,
        name: []const u8,
        node: *const SchemaNode,
        rep_type: format.RepetitionType,
    ) WriterError!usize {
        var idx = start_idx;

        switch (node.*) {
            .optional => |child| {
                return generateSchemaFromNodeStatic(schema, idx, name, child, .optional);
            },
            .list => |element| {
                if (idx >= schema.len) return error.InvalidSchema;
                schema[idx] = .{
                    .type_ = null,
                    .type_length = null,
                    .repetition_type = rep_type,
                    .name = name,
                    .num_children = 1,
                    .converted_type = format.ConvertedType.LIST,
                    .scale = null,
                    .precision = null,
                    .field_id = null,
                    .logical_type = null,
                };
                idx += 1;

                if (idx >= schema.len) return error.InvalidSchema;
                schema[idx] = .{
                    .type_ = null,
                    .type_length = null,
                    .repetition_type = .repeated,
                    .name = "list",
                    // The repeated group holds one field, "element".
                    .num_children = 1,
                    .converted_type = null,
                    .scale = null,
                    .precision = null,
                    .field_id = null,
                    .logical_type = null,
                };
                idx += 1;

                idx = try generateSchemaFromNodeStatic(schema, idx, "element", element, .required);
            },
            .map => |m| {
                if (idx >= schema.len) return error.InvalidSchema;
                schema[idx] = .{
                    .type_ = null,
                    .type_length = null,
                    .repetition_type = rep_type,
                    .name = name,
                    .num_children = 1,
                    .converted_type = format.ConvertedType.MAP,
                    .scale = null,
                    .precision = null,
                    .field_id = null,
                    .logical_type = null,
                };
                idx += 1;

                if (idx >= schema.len) return error.InvalidSchema;
                schema[idx] = .{
                    .type_ = null,
                    .type_length = null,
                    .repetition_type = .repeated,
                    .name = "key_value",
                    .num_children = 2,
                    .converted_type = null,
                    .scale = null,
                    .precision = null,
                    .field_id = null,
                    .logical_type = null,
                };
                idx += 1;

                idx = try generateSchemaFromNodeStatic(schema, idx, "key", m.key, .required);
                idx = try generateSchemaFromNodeStatic(schema, idx, "value", m.value, .optional);
            },
            .struct_ => |s| {
                if (idx >= schema.len) return error.InvalidSchema;
                schema[idx] = .{
                    .type_ = null,
                    .type_length = null,
                    .repetition_type = rep_type,
                    .name = name,
                    .num_children = try safe.castTo(i32, s.fields.len),
                    .converted_type = null,
                    .scale = null,
                    .precision = null,
                    .field_id = null,
                    .logical_type = null,
                };
                idx += 1;

                for (s.fields) |f| {
                    idx = try generateSchemaFromNodeStatic(schema, idx, f.name, f.node, .required);
                }
            },
            .boolean => |p| {
                if (idx >= schema.len) return error.InvalidSchema;
                schema[idx] = makePrimitiveElement(name, .boolean, null, rep_type, p.logical);
                idx += 1;
            },
            .int32 => |p| {
                if (idx >= schema.len) return error.InvalidSchema;
                schema[idx] = makePrimitiveElement(name, .int32, null, rep_type, p.logical);
                idx += 1;
            },
            .int64 => |p| {
                if (idx >= schema.len) return error.InvalidSchema;
                schema[idx] = makePrimitiveElement(name, .int64, null, rep_type, p.logical);
                idx += 1;
            },
            .float => |p| {
                if (idx >= schema.len) return error.InvalidSchema;
                schema[idx] = makePrimitiveElement(name, .float, null, rep_type, p.logical);
                idx += 1;
            },
            .double => |p| {
                if (idx >= schema.len) return error.InvalidSchema;
                schema[idx] = makePrimitiveElement(name, .double, null, rep_type, p.logical);
                idx += 1;
            },
            .byte_array => |p| {
                if (idx >= schema.len) return error.InvalidSchema;
                schema[idx] = makePrimitiveElement(name, .byte_array, null, rep_type, p.logical);
                idx += 1;
            },
            .fixed_len_byte_array => |f| {
                if (idx >= schema.len) return error.InvalidSchema;
                schema[idx] = makePrimitiveElement(name, .fixed_len_byte_array, try safe.castTo(i32, f.len), rep_type, f.logical);
                idx += 1;
            },
        }

        return idx;
    }

    fn makePrimitiveElement(
        name: []const u8,
        type_: format.PhysicalType,
        type_length: ?i32,
        rep_type: format.RepetitionType,
        logical_type: ?schema_mod.LogicalType,
    ) format.SchemaElement {
        // Extract scale/precision for decimal types
        var scale: ?i32 = null;
        var precision: ?i32 = null;
        if (logical_type) |lt| {
            if (lt == .decimal) {
                scale = lt.decimal.scale;
                precision = lt.decimal.precision;
            }
        }

        // Set converted_type for older Parquet readers that don't support LogicalType
        const converted_type: ?i32 = if (logical_type) |lt| blk: {
            break :blk switch (lt) {
                .decimal => format.ConvertedType.DECIMAL,
                .date => format.ConvertedType.DATE,
                .time => |t| if (t.unit == .millis) format.ConvertedType.TIME_MILLIS else format.ConvertedType.TIME_MICROS,
                .timestamp => |t| if (t.unit == .millis) format.ConvertedType.TIMESTAMP_MILLIS else format.ConvertedType.TIMESTAMP_MICROS,
                .string => format.ConvertedType.UTF8,
                .json => format.ConvertedType.JSON,
                .bson => format.ConvertedType.BSON,
                .enum_ => format.ConvertedType.ENUM,
                .uuid => null, // No converted_type for UUID (new logical type only)
                else => null,
            };
        } else null;

        return .{
            .type_ = type_,
            .type_length = type_length,
            .repetition_type = rep_type,
            .name = name,
            .num_children = null,
            .converted_type = converted_type,
            .scale = scale,
            .precision = precision,
            .field_id = null,
            .logical_type = logical_type,
        };
    }

    /// The footer's schema, in `arena`. Returns `error.InvalidSchema` for a column without a
    /// shape, a nested schema that the writers do not support and a fixed length that is not
    /// positive.
    fn buildSchema(arena: std.mem.Allocator, columns: []const ColumnDef) WriterError![]format.SchemaElement {
        // Calculate total schema elements needed
        var total_elements: usize = 1; // root
        for (columns) |col| {
            total_elements += switch (try Shape.of(col)) {
                .node => |node| blk: {
                    if (!nested_mod.schemaSupported(node)) return error.InvalidSchema;
                    break :blk countSchemaElements(node);
                },
                .list => 3, // container, list, element
                .struct_ => |fields| 1 + fields.len, // group, fields
                .map => 4, // container, key_value, key, value
                .flat => 1,
            };
        }

        const schema = try arena.alloc(format.SchemaElement, total_elements);

        // Root element
        schema[0] = .{
            .type_ = null,
            .type_length = null,
            .repetition_type = null,
            .name = "schema",
            .num_children = try safe.castTo(i32, columns.len),
            .converted_type = null,
            .scale = null,
            .precision = null,
            .field_id = null,
        };

        // Column elements
        var idx: usize = 1;
        for (columns) |col| switch (try Shape.of(col)) {
            // Generate schema elements from SchemaNode
            .node => |node| idx = try generateSchemaFromNodeStatic(schema, idx, col.name, node, .required),
            .list => {
                // List column: 3-level structure
                // Level 1: Container group (OPTIONAL)
                schema[idx] = .{
                    .type_ = null,
                    .type_length = null,
                    .repetition_type = if (col.optional) .optional else .required,
                    .name = col.name,
                    .num_children = 1,
                    .converted_type = format.ConvertedType.LIST,
                    .scale = null,
                    .precision = null,
                    .field_id = null,
                    .logical_type = null,
                };
                idx += 1;

                // Level 2: Repeated group (REPEATED)
                schema[idx] = .{
                    .type_ = null,
                    .type_length = null,
                    .repetition_type = .repeated,
                    .name = "list",
                    .num_children = 1,
                    .converted_type = null,
                    .scale = null,
                    .precision = null,
                    .field_id = null,
                    .logical_type = null,
                };
                idx += 1;

                // Level 3: Element (OPTIONAL or REQUIRED)
                schema[idx] = .{
                    .type_ = col.type_,
                    .type_length = col.type_length,
                    .repetition_type = if (col.element_optional) .optional else .required,
                    .name = "element",
                    .num_children = null,
                    .converted_type = null,
                    .scale = null,
                    .precision = null,
                    .field_id = null,
                    .logical_type = col.logical_type,
                };
                idx += 1;
            },
            .struct_ => |fields| {
                // Struct column: group + child fields

                // Parent group element
                schema[idx] = .{
                    .type_ = null,
                    .type_length = null,
                    .repetition_type = if (col.optional) .optional else .required,
                    .name = col.name,
                    .num_children = try safe.castTo(i32, fields.len),
                    .converted_type = null,
                    .scale = null,
                    .precision = null,
                    .field_id = null,
                    .logical_type = null,
                };
                idx += 1;

                // Child field elements
                for (fields) |field| {
                    schema[idx] = .{
                        .type_ = field.type_,
                        .type_length = null,
                        .repetition_type = if (field.optional) .optional else .required,
                        .name = field.name,
                        .num_children = null,
                        .converted_type = null,
                        .scale = null,
                        .precision = null,
                        .field_id = null,
                        .logical_type = field.logical_type,
                    };
                    idx += 1;
                }
            },
            .map => |value_type| {
                // Map column: 4-level structure
                // Level 1: Container group (OPTIONAL, MAP converted_type)
                schema[idx] = .{
                    .type_ = null,
                    .type_length = null,
                    .repetition_type = if (col.optional) .optional else .required,
                    .name = col.name,
                    .num_children = 1,
                    .converted_type = format.ConvertedType.MAP,
                    .scale = null,
                    .precision = null,
                    .field_id = null,
                    .logical_type = null,
                };
                idx += 1;

                // Level 2: key_value group (REPEATED)
                schema[idx] = .{
                    .type_ = null,
                    .type_length = null,
                    .repetition_type = .repeated,
                    .name = "key_value",
                    .num_children = 2,
                    .converted_type = null,
                    .scale = null,
                    .precision = null,
                    .field_id = null,
                    .logical_type = null,
                };
                idx += 1;

                // Level 3: key (REQUIRED)
                schema[idx] = .{
                    .type_ = col.type_, // key type
                    .type_length = col.type_length,
                    .repetition_type = .required, // keys are always required
                    .name = "key",
                    .num_children = null,
                    .converted_type = if (col.logical_type) |lt| convertedTypeOf(lt) else null,
                    .scale = null,
                    .precision = null,
                    .field_id = null,
                    // A map ColumnDef's logical type is its key's.
                    .logical_type = col.logical_type,
                };
                idx += 1;

                // Level 4: value (OPTIONAL or REQUIRED)
                schema[idx] = .{
                    .type_ = value_type,
                    .type_length = null,
                    .repetition_type = if (col.map_value_optional) .optional else .required,
                    .name = "value",
                    .num_children = null,
                    .converted_type = if (col.map_value_logical_type) |lt| convertedTypeOf(lt) else null,
                    .scale = null,
                    .precision = null,
                    .field_id = null,
                    .logical_type = col.map_value_logical_type,
                };
                idx += 1;
            },
            .flat => {
                // Flat column: single element
                // Determine converted_type: use explicit value if set, otherwise derive from logical_type
                const converted_type: ?i32 = if (col.converted_type) |ct|
                    ct
                else if (col.logical_type) |lt|
                    convertedTypeOf(lt)
                else
                    null;

                // Extract scale/precision for DECIMAL type
                var scale: ?i32 = null;
                var precision: ?i32 = null;
                if (col.logical_type) |lt| {
                    if (lt == .decimal) {
                        scale = lt.decimal.scale;
                        precision = lt.decimal.precision;
                    }
                }

                schema[idx] = .{
                    .type_ = col.type_,
                    .type_length = col.type_length,
                    .repetition_type = if (col.optional) .optional else .required,
                    .name = col.name,
                    .num_children = null,
                    .converted_type = converted_type,
                    .scale = scale,
                    .precision = precision,
                    .field_id = null,
                    .logical_type = col.logical_type,
                };
                idx += 1;
            },
        };

        return schema;
    }

    /// A page index builder for the chunk of `leaf`, or null when `write_page_index` is off or
    /// `page_index_columns` leaves its top-level column out.
    fn pageIndexFor(self: *const Self, leaf: Leaf) ?page_index_writer.PageIndexBuilder {
        if (!self.write_page_index) return null;
        if (self.page_index_columns) |names| {
            for (names) |name| {
                if (std.mem.eql(u8, name, leaf.path[0])) break;
            } else return null;
        }
        return .init(self.allocator, leaf.order);
    }

    /// `error.InvalidState` when `write_page_index` changed after the first column was written.
    fn checkPageIndexUnchanged(self: *const Self) WriterError!void {
        if (self.page_index_on) |on| if (on != self.write_page_index) return error.InvalidState;
    }

    /// Writes one leaf column chunk of a list, struct or map column.
    fn writeEntries(
        self: *Self,
        comptime T: type,
        leaf: Leaf,
        entries: *const LeafEntries(T),
        max_def: u8,
        max_rep: u8,
        codec: format.CompressionCodec,
    ) WriterError!WrittenChunk {
        const levels: values_writer.Levels = .{ .def = entries.def.items, .rep = entries.rep.items, .max_def = max_def, .max_rep = max_rep };
        return self.writeLeaf(comptime values_writer.kindOf(T), leaf, entries.values.items, levels, codec);
    }

    /// Writes the column chunk of a nested leaf. Pages end only before a row; with
    /// `write_page_index`, each page is recorded.
    fn writeLeaf(
        self: *Self,
        comptime kind: values_writer.Kind,
        leaf: Leaf,
        values: []const values_writer.Elem(kind),
        levels: values_writer.Levels,
        codec: format.CompressionCodec,
    ) WriterError!WrittenChunk {
        var page_index = self.pageIndexFor(leaf);
        errdefer if (page_index) |*p| p.deinit();
        const result = values_writer.writeLeafChunk(
            kind,
            self.allocator,
            self.target_writer.writer(),
            leaf.path,
            values,
            levels,
            self.target_writer.position,
            codec,
            self.chunkBounds(leaf),
            .{
                .max_page_size = self.max_page_size,
                .page_index = if (page_index) |*p| p else null,
            },
        ) catch |e| return mapColumnError(e);
        return .init(result, page_index);
    }

    fn mapColumnError(e: column_writer.ColumnWriteError) WriterError {
        return switch (e) {
            error.OutOfMemory => error.OutOfMemory,
            error.WriteError => error.WriteError,
            error.InvalidFixedLength => error.InvalidFixedLength,
            error.CompressionError => error.CompressionError,
            error.UnsupportedCompression => error.UnsupportedCompression,
            error.IntegerOverflow => error.IntegerOverflow,
            error.ValueTooLarge => error.ValueTooLarge,
            error.NullInRequiredColumn => error.NullInRequiredColumn,
            error.UnsupportedEncoding => error.UnsupportedEncoding,
        };
    }
};

// Tests
/// The legacy converted type written alongside a logical type, or null when there is none
/// (UUID and the newer types have only the logical type).
fn convertedTypeOf(lt: format.LogicalType) ?i32 {
    return switch (lt) {
        .decimal => format.ConvertedType.DECIMAL,
        .date => format.ConvertedType.DATE,
        .time => |t| if (t.unit == .millis) format.ConvertedType.TIME_MILLIS else format.ConvertedType.TIME_MICROS,
        .timestamp => |t| if (t.unit == .millis) format.ConvertedType.TIMESTAMP_MILLIS else format.ConvertedType.TIMESTAMP_MICROS,
        .string => format.ConvertedType.UTF8,
        .json => format.ConvertedType.JSON,
        .bson => format.ConvertedType.BSON,
        .enum_ => format.ConvertedType.ENUM,
        else => null,
    };
}

test "Writer basic i64 column" {
    const allocator = std.testing.allocator;

    // Create temp file
    var tmp_dir = std.testing.tmpDir(.{});
    defer tmp_dir.cleanup();

    const file = try tmp_dir.dir.createFile(io, "test.parquet", .{ .read = true });
    defer file.close(io);

    const columns = [_]ColumnDef{
        .{ .name = "id", .type_ = .int64, .optional = false },
    };

    const api_writer = @import("../api/zig/writer.zig");
    var writer = try api_writer.writeToFile(allocator, file, io, &columns);
    defer writer.deinit();

    const values = [_]i64{ 1, 2, 3, 4, 5 };
    try writer.writeColumn(i64, 0, &values);

    try writer.close();

    // Verify file has content
    var magic: [4]u8 = undefined;
    _ = try file.readPositionalAll(io, &magic, 0);
    try std.testing.expectEqualStrings("PAR1", &magic);
}

test "Writer nullable column" {
    const allocator = std.testing.allocator;

    var tmp_dir = std.testing.tmpDir(.{});
    defer tmp_dir.cleanup();

    const file = try tmp_dir.dir.createFile(io, "test_nullable.parquet", .{});
    defer file.close(io);

    const columns = [_]ColumnDef{
        .{ .name = "value", .type_ = .double, .optional = true },
    };

    const api_writer2 = @import("../api/zig/writer.zig");
    var writer = try api_writer2.writeToFile(allocator, file, io, &columns);
    defer writer.deinit();

    const values = [_]?f64{ 1.5, null, 3.5 };
    try writer.writeColumnNullable(f64, 0, &values);

    try writer.close();
}

test "Writer multiple columns" {
    const allocator = std.testing.allocator;

    var tmp_dir = std.testing.tmpDir(.{});
    defer tmp_dir.cleanup();

    const file = try tmp_dir.dir.createFile(io, "test_multi.parquet", .{});
    defer file.close(io);

    const columns = [_]ColumnDef{
        .{ .name = "id", .type_ = .int64, .optional = false },
        .{ .name = "name", .type_ = .byte_array, .optional = true },
        .{ .name = "value", .type_ = .double, .optional = true },
    };

    const api_writer3 = @import("../api/zig/writer.zig");
    var writer = try api_writer3.writeToFile(allocator, file, io, &columns);
    defer writer.deinit();

    const ids = [_]i64{ 1, 2, 3 };
    try writer.writeColumn(i64, 0, &ids);

    const names = [_]?[]const u8{ "alice", null, "charlie" };
    try writer.writeColumnNullable([]const u8, 1, &names);

    const values = [_]?f64{ 1.5, 2.5, null };
    try writer.writeColumnNullable(f64, 2, &values);

    try writer.close();
}
