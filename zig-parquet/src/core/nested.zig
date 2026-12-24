//! Splitting nested `Value` rows into the typed leaf columns of a column, with their
//! definition and repetition levels.
//!
//! These functions handle arbitrary nesting depth (list<struct<list<...>>>).

const std = @import("std");
const schema_mod = @import("schema.zig");
const value_mod = @import("value.zig");
const format = @import("format.zig");
const values_writer = @import("column_write_values.zig");

const SchemaNode = schema_mod.SchemaNode;
const Value = value_mod.Value;
const Allocator = std.mem.Allocator;
const Kind = values_writer.Kind;
const LeafEntries = values_writer.LeafEntries;

pub const max_nesting_depth: u32 = 64;

/// Whether the writers accept the schema: at most 64 levels of lists, maps, structs and
/// optional nodes, at least one field in each struct, fields of different names in each struct
/// (a `Value` addresses them by name), no optional node as a map key (the format requires
/// keys), and a length from 1 to `maxInt(i32)` for each fixed-length leaf.
pub fn schemaSupported(node: *const SchemaNode) bool {
    return schemaSupportedFrom(node, 0);
}

fn schemaSupportedFrom(node: *const SchemaNode, depth: u32) bool {
    if (depth > max_nesting_depth) return false;
    return switch (node.*) {
        .optional, .list => |child| schemaSupportedFrom(child, depth + 1),
        .map => |m| m.key.* != .optional and
            schemaSupportedFrom(m.key, depth + 1) and schemaSupportedFrom(m.value, depth + 1),
        .struct_ => |s| s.fields.len > 0 and for (s.fields, 0..) |f, i| {
            if (!schemaSupportedFrom(f.node, depth + 1)) break false;
            for (s.fields[0..i]) |earlier| if (std.mem.eql(u8, earlier.name, f.name)) return false;
        } else true,
        .fixed_len_byte_array => |f| f.len >= 1 and f.len <= std.math.maxInt(i32),
        .boolean, .int32, .int64, .float, .double, .byte_array => true,
    };
}

/// The leaf columns of one nested column, filled row by row. A row is staged first and then
/// committed; only committed rows are part of the column.
pub const SplitColumn = struct {
    node: *const SchemaNode,
    leaves: []Leaf,

    /// The typed entries of one leaf column.
    pub const Leaf = struct {
        entries: Entries,
        max_def: u8,
        /// The lengths of the committed entries. What `entries` holds beyond them is not part
        /// of the column.
        committed_values: usize = 0,
        committed_levels: usize = 0,

        pub const Entries = union(Kind) {
            int32: LeafEntries(i32),
            int64: LeafEntries(i64),
            float: LeafEntries(f32),
            double: LeafEntries(f64),
            boolean: LeafEntries(bool),
            byte_array: LeafEntries([]const u8),
            fixed_len_byte_array: LeafEntries([]const u8),
        };

        /// The committed values and levels of a leaf of `kind`.
        pub fn committed(self: *const Leaf, comptime kind: Kind) struct { values: []const values_writer.Elem(kind), def: []const u32, rep: []const u32 } {
            const e = &@field(self.entries, @tagName(kind));
            return .{
                .values = e.values.items[0..self.committed_values],
                .def = e.def.items[0..self.committed_levels],
                .rep = e.rep.items[0..self.committed_levels],
            };
        }
    };

    /// `infos` are the leaf columns of `node`, in order.
    pub fn init(allocator: Allocator, node: *const SchemaNode, infos: []const format.ColumnInfo) error{OutOfMemory}!SplitColumn {
        const leaves = try allocator.alloc(Leaf, infos.len);
        for (leaves, infos) |*leaf, info| {
            const physical = info.element.type_.?; // a leaf element has a type
            leaf.* = .{
                .max_def = info.max_def_level,
                .entries = switch (physical) {
                    .boolean => .{ .boolean = .{} },
                    .int32 => .{ .int32 = .{} },
                    .int64 => .{ .int64 = .{} },
                    .float => .{ .float = .{} },
                    .double => .{ .double = .{} },
                    .byte_array => .{ .byte_array = .{} },
                    .fixed_len_byte_array => .{ .fixed_len_byte_array = .{} },
                    .int96 => unreachable, // no schema node is INT96
                },
            };
        }
        return .{ .node = node, .leaves = leaves };
    }

    pub const StageError = error{ OutOfMemory, TypeMismatch };

    /// Splits `value` into entries after the committed ones, and replaces a row that was not
    /// committed. Returns `error.TypeMismatch` for a value that does not fit the schema. The
    /// entries of byte arrays are slices of `value`.
    pub fn stage(self: *SplitColumn, allocator: Allocator, value: Value) StageError!void {
        for (self.leaves) |*leaf| switch (leaf.entries) {
            inline else => |*e| {
                e.values.shrinkRetainingCapacity(leaf.committed_values);
                e.def.shrinkRetainingCapacity(leaf.committed_levels);
                e.rep.shrinkRetainingCapacity(leaf.committed_levels);
            },
        };
        var row: Row = .{ .allocator = allocator, .leaves = self.leaves };
        try row.split(self.node, value, 0, 0, 0);
    }

    /// Makes the staged row part of the column.
    pub fn commit(self: *SplitColumn) void {
        for (self.leaves) |*leaf| switch (leaf.entries) {
            inline else => |*e| {
                leaf.committed_values = e.values.items.len;
                leaf.committed_levels = e.def.items.len;
            },
        };
    }

    pub fn clearRetainingCapacity(self: *SplitColumn) void {
        for (self.leaves) |*leaf| {
            leaf.committed_values = 0;
            leaf.committed_levels = 0;
            switch (leaf.entries) {
                inline else => |*e| {
                    e.values.clearRetainingCapacity();
                    e.def.clearRetainingCapacity();
                    e.rep.clearRetainingCapacity();
                },
            }
        }
    }

    pub fn deinit(self: *SplitColumn, allocator: Allocator) void {
        for (self.leaves) |*leaf| switch (leaf.entries) {
            inline else => |*e| e.deinit(allocator),
        };
        allocator.free(self.leaves);
    }

    /// The walk of one row. `next` is the leaf that the node in turn starts at.
    const Row = struct {
        allocator: Allocator,
        leaves: []Leaf,
        next: usize = 0,

        /// Appends the entries of `value` to the leaves under `node`, and moves `next` past
        /// them. `def` is the definition level of an entry at this node, `rep` the repetition
        /// level of the first entry, and `repeated` the number of repeated ancestors. Only an
        /// optional node takes a null.
        fn split(self: *Row, node: *const SchemaNode, value: Value, def: u32, rep: u32, repeated: u32) StageError!void {
            switch (node.*) {
                .optional => |child| {
                    if (value == .null_val) return self.splitNull(child, def, rep);
                    // An optional node directly inside an optional node adds no level, as in
                    // the footer's schema.
                    try self.split(child, value, def + @intFromBool(child.* != .optional), rep, repeated);
                },
                .list => |element| {
                    const items = if (value == .list_val) value.list_val else return error.TypeMismatch;
                    if (items.len == 0) return self.splitNull(element, def, rep);
                    const first = self.next;
                    for (items, 0..) |item, i| {
                        self.next = first;
                        try self.split(element, item, def + 1, if (i == 0) rep else repeated + 1, repeated + 1);
                    }
                },
                .map => |m| {
                    const entries = if (value == .map_val) value.map_val else return error.TypeMismatch;
                    if (entries.len == 0) {
                        try self.splitNull(m.key, def, rep);
                        return self.splitNull(m.value, def, rep);
                    }
                    // The footer's schema makes map values OPTIONAL; a node that is not
                    // `.optional` itself takes that level.
                    const value_def = def + 1 + @intFromBool(m.value.* != .optional);
                    const first = self.next;
                    for (entries, 0..) |entry, i| {
                        self.next = first;
                        const entry_rep = if (i == 0) rep else repeated + 1;
                        try self.split(m.key, entry.key, def + 1, entry_rep, repeated + 1);
                        try self.split(m.value, entry.value, value_def, entry_rep, repeated + 1);
                    }
                },
                .struct_ => |s| {
                    const fields = if (value == .struct_val) value.struct_val else return error.TypeMismatch;
                    for (s.fields, 0..) |schema_field, i| {
                        // Fields in schema order are found at their position.
                        const field_value: Value = if (i < fields.len and std.mem.eql(u8, fields[i].name, schema_field.name))
                            fields[i].value
                        else for (fields) |f| {
                            if (std.mem.eql(u8, f.name, schema_field.name)) break f.value;
                        } else .null_val;
                        try self.split(schema_field.node, field_value, def, rep, repeated);
                    }
                },
                .boolean, .int32, .int64, .float, .double, .byte_array, .fixed_len_byte_array => {
                    const leaf = &self.leaves[self.next];
                    self.next += 1;
                    switch (leaf.entries) {
                        inline else => |*e, kind| {
                            const present: values_writer.Elem(kind) = switch (kind) {
                                .boolean => if (value == .bool_val) value.bool_val else return error.TypeMismatch,
                                .int32 => if (value == .int32_val) value.int32_val else return error.TypeMismatch,
                                .int64 => if (value == .int64_val) value.int64_val else return error.TypeMismatch,
                                .float => if (value == .float_val) value.float_val else return error.TypeMismatch,
                                .double => if (value == .double_val) value.double_val else return error.TypeMismatch,
                                .byte_array, .fixed_len_byte_array => value.asBytes() orelse return error.TypeMismatch,
                            };
                            if (kind == .byte_array) if (present.len > std.math.maxInt(i32)) return error.TypeMismatch;
                            if (kind == .fixed_len_byte_array) if (present.len != node.fixed_len_byte_array.len) return error.TypeMismatch;
                            try e.append(self.allocator, def, rep, present);
                        },
                    }
                },
            }
        }

        /// Appends one entry without a value to every leaf under `node`, for a null or an empty
        /// list or map above it. `def` is below the maximum level of these leaves.
        fn splitNull(self: *Row, node: *const SchemaNode, def: u32, rep: u32) StageError!void {
            switch (node.*) {
                .optional, .list => |child| try self.splitNull(child, def, rep),
                .map => |m| {
                    try self.splitNull(m.key, def, rep);
                    try self.splitNull(m.value, def, rep);
                },
                .struct_ => |s| for (s.fields) |f| try self.splitNull(f.node, def, rep),
                .boolean, .int32, .int64, .float, .double, .byte_array, .fixed_len_byte_array => {
                    const leaf = &self.leaves[self.next];
                    self.next += 1;
                    switch (leaf.entries) {
                        inline else => |*e| try e.append(self.allocator, def, rep, null),
                    }
                },
            }
        }
    };
};

// =============================================================================
// Tests
// =============================================================================

const leaf_table = @import("leaf_table.zig");
const Writer = @import("writer.zig").Writer;

/// The split column of a top-level column of `node`, allocated in `arena`.
fn testColumn(arena: Allocator, node: *const SchemaNode) !SplitColumn {
    const elements = try arena.alloc(format.SchemaElement, 1 + Writer.countSchemaElements(node));
    elements[0] = .{ .name = "schema", .num_children = 1 };
    _ = try Writer.generateSchemaFromNodeStatic(elements, 1, "c", node, .required);
    const leaves = (try leaf_table.build(arena, elements))[0];
    const infos = try arena.alloc(format.ColumnInfo, leaves.len);
    for (infos, leaves) |*info, leaf| info.* = leaf.info;
    return SplitColumn.init(arena, node, infos);
}

test "a primitive splits into one entry" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const schema = SchemaNode{ .int32 = .{} };
    var column = try testColumn(arena.allocator(), &schema);

    try column.stage(arena.allocator(), .{ .int32_val = 42 });
    column.commit();
    const got = column.leaves[0].committed(.int32);
    try std.testing.expectEqualSlices(i32, &.{42}, got.values);
    try std.testing.expectEqualSlices(u32, &.{0}, got.def);
}

test "a list splits into values with levels" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const element = SchemaNode{ .int32 = .{} };
    const schema = SchemaNode{ .list = &element };
    var column = try testColumn(arena.allocator(), &schema);

    try column.stage(arena.allocator(), .{ .list_val = &.{ .{ .int32_val = 1 }, .{ .int32_val = 2 }, .{ .int32_val = 3 } } });
    column.commit();
    const got = column.leaves[0].committed(.int32);
    try std.testing.expectEqualSlices(i32, &.{ 1, 2, 3 }, got.values);
    try std.testing.expectEqualSlices(u32, &.{ 1, 1, 1 }, got.def);
    try std.testing.expectEqualSlices(u32, &.{ 0, 1, 1 }, got.rep);
}

test "a struct splits into its fields" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const id_node = SchemaNode{ .int64 = .{} };
    const name_node = SchemaNode{ .byte_array = .{} };
    const schema = SchemaNode{ .struct_ = .{ .fields = &.{
        .{ .name = "id", .node = &id_node },
        .{ .name = "name", .node = &name_node },
    } } };
    var column = try testColumn(arena.allocator(), &schema);

    try column.stage(arena.allocator(), .{ .struct_val = &.{
        .{ .name = "name", .value = .{ .bytes_val = "test" } },
        .{ .name = "id", .value = .{ .int64_val = 123 } },
    } });
    column.commit();
    try std.testing.expectEqualSlices(i64, &.{123}, column.leaves[0].committed(.int64).values);
    try std.testing.expectEqualStrings("test", column.leaves[1].committed(.byte_array).values[0]);
}

test "stage refuses a value that does not fit, and the next row replaces what it left" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const element = SchemaNode{ .int32 = .{} };
    const list = SchemaNode{ .list = &element };
    const schema = SchemaNode{ .optional = &list };
    var column = try testColumn(arena.allocator(), &schema);
    const a = arena.allocator();

    try column.stage(a, .{ .list_val = &.{.{ .int32_val = 1 }} });
    column.commit();
    const refused = [_]Value{
        // A value of another type after one that fits.
        .{ .list_val = &.{ .{ .int32_val = 2 }, .{ .int64_val = 3 } } },
        // A null where no node is optional.
        .{ .list_val = &.{.null_val} },
        // Another container.
        .{ .int32_val = 7 },
        .{ .struct_val = &.{} },
        .{ .map_val = &.{} },
    };
    for (refused) |value| try std.testing.expectError(error.TypeMismatch, column.stage(a, value));
    try column.stage(a, .null_val);
    column.commit();
    const got = column.leaves[0].committed(.int32);
    try std.testing.expectEqualSlices(i32, &.{1}, got.values);
    try std.testing.expectEqualSlices(u32, &.{ 2, 0 }, got.def);
}

test "stage checks containers and lengths at each place" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fixed = SchemaNode{ .fixed_len_byte_array = .{ .len = 2 } };
    const key = SchemaNode{ .int32 = .{} };
    const map = SchemaNode{ .map = .{ .key = &key, .value = &fixed } };
    var column = try testColumn(a, &map);

    const refused = [_]Value{
        .{ .list_val = &.{} },
        .{ .map_val = &.{.{ .key = .{ .int32_val = 1 }, .value = .{ .bytes_val = "abc" } }} },
        .{ .map_val = &.{.{ .key = .null_val, .value = .{ .bytes_val = "ab" } }} },
        .{ .map_val = &.{.{ .key = .{ .int32_val = 1 }, .value = .null_val }} },
    };
    for (refused) |value| try std.testing.expectError(error.TypeMismatch, column.stage(a, value));
    try column.stage(a, .{ .map_val = &.{.{ .key = .{ .int32_val = 1 }, .value = .{ .fixed_bytes_val = "ab" } }} });
    column.commit();
    try std.testing.expectEqualSlices(u32, &.{2}, column.leaves[1].committed(.fixed_len_byte_array).def);

    const struct_ = SchemaNode{ .struct_ = .{ .fields = &.{.{ .name = "a", .node = &key }} } };
    var fields = try testColumn(a, &struct_);
    try std.testing.expectError(error.TypeMismatch, fields.stage(a, .{ .list_val = &.{} }));
    // A missing field is null, which a required field does not take.
    try std.testing.expectError(error.TypeMismatch, fields.stage(a, .{ .struct_val = &.{} }));
}

test "a null needs an optional node, also for a list, a map and a struct" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const int = SchemaNode{ .int32 = .{} };
    const nullable = SchemaNode{ .optional = &int };
    const list = SchemaNode{ .list = &nullable };
    const map = SchemaNode{ .map = .{ .key = &int, .value = &nullable } };
    const struct_ = SchemaNode{ .struct_ = .{ .fields = &.{.{ .name = "a", .node = &nullable }} } };
    for ([_]*const SchemaNode{ &list, &map, &struct_ }) |node| {
        var required = try testColumn(a, node);
        try std.testing.expectError(error.TypeMismatch, required.stage(a, .null_val));
        const wrapped = SchemaNode{ .optional = node };
        var optional = try testColumn(a, &wrapped);
        try optional.stage(a, .null_val);

        // The same inside another container, and for a field that is missing.
        const outer = SchemaNode{ .struct_ = .{ .fields = &.{.{ .name = "c", .node = node }} } };
        var nested = try testColumn(a, &outer);
        try std.testing.expectError(error.TypeMismatch, nested.stage(a, .{ .struct_val = &.{} }));
        const elements = SchemaNode{ .list = node };
        var repeated = try testColumn(a, &elements);
        try std.testing.expectError(error.TypeMismatch, repeated.stage(a, .{ .list_val = &.{.null_val} }));
    }
}

test "a failed allocation leaves the committed rows" {
    const element = SchemaNode{ .int32 = .{} };
    const list = SchemaNode{ .list = &element };
    const fields = SchemaNode{ .struct_ = .{ .fields = &.{
        .{ .name = "a", .node = &element },
        .{ .name = "b", .node = &list },
    } } };
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const row: Value = .{ .struct_val = &.{
        .{ .name = "a", .value = .{ .int32_val = 1 } },
        .{ .name = "b", .value = .{ .list_val = &.{ .{ .int32_val = 2 }, .{ .int32_val = 3 } } } },
    } };

    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var failing: std.testing.FailingAllocator = .init(std.testing.allocator, .{});
        var column = try testColumn(arena.allocator(), &fields);
        defer for (column.leaves) |*leaf| switch (leaf.entries) {
            inline else => |*e| e.deinit(failing.allocator()),
        };
        try column.stage(failing.allocator(), row);
        column.commit();
        failing.fail_index = failing.alloc_index + fail_index;
        failing.resize_fail_index = failing.resize_index;
        var failed = false;
        for (0..20) |_| {
            column.stage(failing.allocator(), row) catch |err| {
                try std.testing.expectEqual(error.OutOfMemory, err);
                failed = true;
                break;
            };
            column.commit();
        }
        const rows = column.leaves[0].committed_levels;
        try std.testing.expectEqual(rows, column.leaves[0].committed_values);
        try std.testing.expectEqual(2 * rows, column.leaves[1].committed_values);
        if (!failed) break;
        failing.fail_index = std.math.maxInt(usize);
        failing.resize_fail_index = std.math.maxInt(usize);
        try column.stage(failing.allocator(), row);
        column.commit();
        try std.testing.expectEqual(2 * (rows + 1), column.leaves[1].committed_values);
        for (column.leaves[1].committed(.int32).values, 0..) |v, i| try std.testing.expectEqual(@as(i32, @intCast(2 + i % 2)), v);
    }
}
