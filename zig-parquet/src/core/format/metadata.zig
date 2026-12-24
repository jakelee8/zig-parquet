//! File metadata - the root structure in the Parquet footer

const std = @import("std");
const safe = @import("../safe.zig");
const thrift = @import("../thrift/mod.zig");
const schema_mod = @import("schema.zig");
const row_group_mod = @import("row_group.zig");
const column_order_mod = @import("column_order.zig");
const schema_utils = @import("schema_utils.zig");

const ColumnOrder = column_order_mod.ColumnOrder;
const DeclaredOrder = column_order_mod.DeclaredOrder;

pub const SchemaElement = schema_mod.SchemaElement;
pub const RowGroup = row_group_mod.RowGroup;
pub const KeyValue = row_group_mod.KeyValue;

/// File metadata - the root structure in the footer
pub const FileMetaData = struct {
    version: i32 = 0,
    schema: []SchemaElement = &.{},
    num_rows: i64 = 0,
    row_groups: []RowGroup = &.{},
    key_value_metadata: ?[]KeyValue = null,
    created_by: ?[]const u8 = null,
    /// Field 7. `parse` gives `undeclared` or the file's `listed` entries. The default is what
    /// the writers declare: TYPE_ORDER for every leaf.
    column_orders: ColumnOrders = .type_defined,

    const Self = @This();

    pub const ColumnOrders = union(enum) {
        /// TYPE_ORDER for every leaf.
        type_defined,
        /// The footer has no `column_orders`.
        undeclared,
        /// One entry per leaf, in the order of the leaves.
        listed: []const DeclaredOrder,
    };

    /// The order of the leaf's min and max values in this file.
    pub fn columnOrder(self: *const Self, leaf: schema_utils.ColumnInfo) ColumnOrder {
        const declared: DeclaredOrder = switch (self.column_orders) {
            .type_defined => .type_defined,
            .undeclared => .undeclared,
            .listed => |list| if (leaf.column_index < list.len) list[leaf.column_index] else .undeclared,
        };
        return ColumnOrder.of(leaf.element, declared);
    }

    pub fn parse(allocator: std.mem.Allocator, reader: *thrift.CompactReader) !Self {
        var meta: Self = .{ .column_orders = .undeclared };
        reader.resetFieldTracking();

        while (try reader.readFieldHeader()) |field| {
            switch (field.field_id) {
                1 => meta.version = try reader.readI32(),
                2 => {
                    const list_header = try reader.readListHeader();
                    var schema_list = try allocator.alloc(SchemaElement, list_header.size);
                    for (0..list_header.size) |i| {
                        schema_list[i] = try SchemaElement.parse(allocator, reader);
                    }
                    meta.schema = schema_list;
                },
                3 => meta.num_rows = try reader.readI64(),
                4 => {
                    const list_header = try reader.readListHeader();
                    var row_groups_list = try allocator.alloc(RowGroup, list_header.size);
                    for (0..list_header.size) |i| {
                        row_groups_list[i] = try RowGroup.parse(allocator, reader);
                    }
                    meta.row_groups = row_groups_list;
                },
                5 => {
                    const list_header = try reader.readListHeader();
                    var kvs = try allocator.alloc(KeyValue, list_header.size);
                    for (0..list_header.size) |i| {
                        kvs[i] = try KeyValue.parse(allocator, reader);
                    }
                    meta.key_value_metadata = kvs;
                },
                6 => meta.created_by = try allocator.dupe(u8, try reader.readString()),
                7 => {
                    const list_header = try reader.readListHeader();
                    const list = try allocator.alloc(DeclaredOrder, list_header.size);
                    for (list) |*order| order.* = try parseColumnOrder(reader);
                    meta.column_orders = .{ .listed = list };
                },
                else => try reader.skip(field.field_type),
            }
        }

        return meta;
    }

    /// Serialize to Thrift Compact Protocol
    pub fn serialize(self: *const Self, writer: *thrift.CompactWriter) !void {
        writer.resetFieldTracking();

        try writer.writeFieldHeader(1, .i32);
        try writer.writeI32(self.version);

        try writer.writeFieldHeader(2, .list);
        try writer.writeListHeader(.struct_, safe.castTo(u32, self.schema.len) catch return error.IntegerOverflow);
        for (self.schema) |*elem| {
            try elem.serialize(writer);
        }

        try writer.writeFieldHeader(3, .i64);
        try writer.writeI64(self.num_rows);

        try writer.writeFieldHeader(4, .list);
        try writer.writeListHeader(.struct_, safe.castTo(u32, self.row_groups.len) catch return error.IntegerOverflow);
        for (self.row_groups) |*rg| {
            try rg.serialize(writer);
        }

        if (self.key_value_metadata) |kvs| {
            try writer.writeFieldHeader(5, .list);
            try writer.writeListHeader(.struct_, safe.castTo(u32, kvs.len) catch return error.IntegerOverflow);
            for (kvs) |*kv| {
                try kv.serialize(writer);
            }
        }

        if (self.created_by) |cb| {
            try writer.writeFieldHeader(6, .binary);
            try writer.writeString(cb);
        }

        // Field 7, column_orders: one entry for each leaf column in schema order. Readers need it
        // to use min and max values.
        switch (self.column_orders) {
            .undeclared => {},
            .type_defined => {
                var leaves: u32 = 0;
                for (self.schema[@min(self.schema.len, 1)..]) |*elem| {
                    if (elem.num_children == null) leaves += 1;
                }
                if (leaves > 0) {
                    try writer.writeFieldHeader(7, .list);
                    try writer.writeListHeader(.struct_, leaves);
                    for (0..leaves) |_| try serializeColumnOrder(writer, .type_defined);
                }
            },
            .listed => |list| {
                try writer.writeFieldHeader(7, .list);
                try writer.writeListHeader(.struct_, safe.castTo(u32, list.len) catch return error.IntegerOverflow);
                for (list) |order| try serializeColumnOrder(writer, order);
            },
        }

        try writer.writeStructEnd();
    }

    /// The `ColumnOrder` union: field 1 is TYPE_ORDER, field 2 IEEE_754_TOTAL_ORDER, each an
    /// empty struct.
    fn parseColumnOrder(reader: *thrift.CompactReader) !DeclaredOrder {
        const saved_field_id = reader.last_field_id;
        reader.resetFieldTracking();
        var order: DeclaredOrder = .other;
        while (try reader.readFieldHeader()) |field| {
            order = switch (field.field_id) {
                1 => .type_defined,
                2 => .ieee754_total,
                else => .other,
            };
            try reader.skip(field.field_type);
        }
        reader.last_field_id = saved_field_id;
        return order;
    }

    /// `undeclared` has no member, and is written as `other`: as a union without one.
    fn serializeColumnOrder(writer: *thrift.CompactWriter, order: DeclaredOrder) !void {
        const member: ?i16 = switch (order) {
            .type_defined => 1,
            .ieee754_total => 2,
            .undeclared, .other => null,
        };
        const saved = writer.saveFieldId();
        writer.resetFieldTracking();
        if (member) |id| {
            try writer.writeFieldHeader(id, .struct_);
            try writer.writeStructEnd();
        }
        try writer.writeStructEnd();
        writer.restoreFieldId(saved);
    }
};

test "column_orders is written as it is held, and read back" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    var schema = [_]SchemaElement{
        .{ .name = "schema", .num_children = 3 },
        .{ .name = "a", .type_ = .int32 },
        .{ .name = "b", .type_ = .float },
        .{ .name = "c", .type_ = .int64 },
    };
    const mixed: []const DeclaredOrder = &.{ .type_defined, .ieee754_total, .other };
    const Case = struct { written: FileMetaData.ColumnOrders, read: FileMetaData.ColumnOrders };
    for ([_]Case{
        .{ .written = .type_defined, .read = .{ .listed = &@as([3]DeclaredOrder, @splat(.type_defined)) } },
        .{ .written = .undeclared, .read = .undeclared },
        .{ .written = .{ .listed = mixed }, .read = .{ .listed = mixed } },
    }) |case| {
        const metadata: FileMetaData = .{ .version = 1, .schema = &schema, .column_orders = case.written };
        var tw = thrift.CompactWriter.init(std.testing.allocator);
        defer tw.deinit();
        try metadata.serialize(&tw);
        var reader = thrift.CompactReader.init(tw.getWritten());
        const parsed = try FileMetaData.parse(arena.allocator(), &reader);
        try std.testing.expectEqualDeep(case.read, parsed.column_orders);
    }
}
