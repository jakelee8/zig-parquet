//! The leaf columns of the schema that a writer puts in the footer.
//!
//! Both writers take the number, order, paths, types and levels of their physical columns from
//! this table, so data and footer cannot differ in them.

const std = @import("std");
const format = @import("format.zig");
const schema_utils = @import("format/schema_utils.zig");

const Allocator = std.mem.Allocator;

pub const Leaf = struct {
    /// Element, maximum levels and leaf index.
    info: format.ColumnInfo,
    /// `path_in_schema`: the names from the root's child down to the leaf.
    path: []const []const u8,
    /// The order of its values, as the footer declares it.
    order: format.ColumnOrder,
};

pub const BuildError = error{ OutOfMemory, InvalidSchema };

/// The leaves of each child of the root of `schema`. The names in the paths are those of
/// `schema`. Everything is allocated in `arena`.
pub fn build(arena: Allocator, schema: []const format.SchemaElement) BuildError![]const []const Leaf {
    var total: usize = 0;
    for (schema) |element| {
        if (!schema_utils.isLeaf(element)) continue;
        total += 1;
        if (element.type_ == .fixed_len_byte_array and (element.type_length orelse 0) < 1) return error.InvalidSchema;
    }
    const infos = try schema_utils.leafColumns(arena, schema);
    // The level walk stops at schemas too deep for it, and at elements the root does not cover.
    if (infos.len != total) return error.InvalidSchema;

    const tops = try schema_utils.topLevelIndices(arena, schema);
    const leaves = try arena.alloc(Leaf, total);
    const columns = try arena.alloc([]const Leaf, tops.len);
    var walk: Walk = .{ .arena = arena, .schema = schema, .infos = infos, .leaves = leaves };
    for (tops, columns) |top, *column| {
        const first = walk.next_leaf;
        _ = try walk.visit(top);
        column.* = leaves[first..walk.next_leaf];
    }
    return columns;
}

/// The number of leaves in `columns`.
pub fn count(columns: []const []const Leaf) usize {
    var total: usize = 0;
    for (columns) |column| total += column.len;
    return total;
}

const Walk = struct {
    arena: Allocator,
    schema: []const format.SchemaElement,
    infos: []const format.ColumnInfo,
    leaves: []Leaf,
    path: std.ArrayList([]const u8) = .empty,
    next_leaf: usize = 0,

    /// Records the leaves under the element at `index`, and returns the index after them.
    fn visit(self: *Walk, index: usize) BuildError!usize {
        if (index >= self.schema.len) return error.InvalidSchema;
        const element = self.schema[index];
        try self.path.append(self.arena, element.name);
        defer _ = self.path.pop();
        if (schema_utils.isLeaf(element)) {
            self.leaves[self.next_leaf] = .{
                .info = self.infos[self.next_leaf],
                .order = .of(element, .type_defined),
                .path = try self.arena.dupe([]const u8, self.path.items),
            };
            self.next_leaf += 1;
            return index + 1;
        }
        var next = index + 1;
        const children = element.num_children orelse 0;
        var child: i32 = 0;
        while (child < children) : (child += 1) next = try self.visit(next);
        return next;
    }
};

test "a leaf table has the paths, levels and grouping of the schema" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();

    const schema = [_]format.SchemaElement{
        .{ .name = "root", .num_children = 2 },
        .{ .name = "m", .num_children = 1, .repetition_type = .optional },
        .{ .name = "key_value", .num_children = 2, .repetition_type = .repeated },
        .{ .name = "key", .type_ = .byte_array, .repetition_type = .required },
        .{ .name = "value", .type_ = .int32, .repetition_type = .optional },
        .{ .name = "f", .type_ = .double, .repetition_type = .required },
    };
    const columns = try build(arena.allocator(), &schema);

    try std.testing.expectEqual(2, columns.len);
    try std.testing.expectEqual(2, columns[0].len);
    try std.testing.expectEqual(1, columns[1].len);
    const value = columns[0][1];
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "m", "key_value", "value" }), value.path);
    try std.testing.expectEqual(3, value.info.max_def_level);
    try std.testing.expectEqual(1, value.info.max_rep_level);
    try std.testing.expectEqual(1, value.info.column_index);
    try std.testing.expectEqual(2, columns[1][0].info.column_index);
    try std.testing.expectEqual(0, columns[1][0].info.max_def_level);

    // A root that claims fewer children than the elements hold leaves a leaf out.
    var short = schema;
    short[0].num_children = 1;
    try std.testing.expectError(error.InvalidSchema, build(arena.allocator(), &short));
}
