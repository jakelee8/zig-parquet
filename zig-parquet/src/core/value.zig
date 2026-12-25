//! Dynamic value types for nested Parquet data
//!
//! This module provides a recursive `Value` type that can represent any
//! Parquet value, including arbitrarily nested lists, maps, and structs.
//! This enables reading Parquet files without knowing the schema at compile time.

const std = @import("std");

/// A dynamic value that can represent any Parquet data.
///
/// Unlike the typed `Optional(T)` approach which requires knowing types at
/// compile time, `Value` can represent any nested structure dynamically.
///
/// ## Example
/// ```zig
/// // Represents: {"id": 1, "tags": ["a", "b"]}
/// const row = Value{ .struct_val = &[_]Value.FieldValue{
///     .{ .name = "id", .value = .{ .int64_val = 1 } },
///     .{ .name = "tags", .value = .{ .list_val = &[_]Value{
///         .{ .bytes_val = "a" },
///         .{ .bytes_val = "b" },
///     }}},
/// }};
/// ```
pub const Value = union(enum) {
    // Null
    null_val: void,

    // Primitives
    bool_val: bool,
    int32_val: i32,
    int64_val: i64,
    float_val: f32,
    double_val: f64,
    bytes_val: []const u8,
    fixed_bytes_val: []const u8,

    // Nested types (recursive via slices)
    list_val: []const Value,
    map_val: []const MapEntryValue,
    struct_val: []const FieldValue,

    /// A key-value pair in a map
    pub const MapEntryValue = struct {
        key: Value,
        value: Value,
    };

    /// A named field in a struct
    pub const FieldValue = struct {
        name: []const u8,
        value: Value,
    };

    /// Check if this value is null
    pub fn isNull(self: Value) bool {
        return self == .null_val;
    }

    /// Get the value as a specific type, or return null if type doesn't match
    pub fn asInt32(self: Value) ?i32 {
        return switch (self) {
            .int32_val => |v| v,
            else => null,
        };
    }

    /// Get the value as a specific type, or return null if type doesn't match
    pub fn asInt64(self: Value) ?i64 {
        return switch (self) {
            .int64_val => |v| v,
            else => null,
        };
    }

    /// Get the value as a specific type, or return null if type doesn't match
    pub fn asFloat(self: Value) ?f32 {
        return switch (self) {
            .float_val => |v| v,
            else => null,
        };
    }

    /// Get the value as a specific type, or return null if type doesn't match
    pub fn asDouble(self: Value) ?f64 {
        return switch (self) {
            .double_val => |v| v,
            else => null,
        };
    }

    /// Get the value as a specific type, or return null if type doesn't match
    pub fn asBool(self: Value) ?bool {
        return switch (self) {
            .bool_val => |v| v,
            else => null,
        };
    }

    /// Get the value as bytes (string), or return null if type doesn't match
    pub fn asBytes(self: Value) ?[]const u8 {
        return switch (self) {
            .bytes_val, .fixed_bytes_val => |v| v,
            else => null,
        };
    }

    /// Get the value as a list, or return null if not a list
    pub fn asList(self: Value) ?[]const Value {
        return switch (self) {
            .list_val => |v| v,
            else => null,
        };
    }

    /// Get the value as a map, or return null if not a map
    pub fn asMap(self: Value) ?[]const MapEntryValue {
        return switch (self) {
            .map_val => |v| v,
            else => null,
        };
    }

    /// Get the value as a struct, or return null if not a struct
    pub fn asStruct(self: Value) ?[]const FieldValue {
        return switch (self) {
            .struct_val => |v| v,
            else => null,
        };
    }

    /// Get a field from a struct value by name
    pub fn getField(self: Value, name: []const u8) ?Value {
        const fields = self.asStruct() orelse return null;
        for (fields) |f| {
            if (std.mem.eql(u8, f.name, name)) {
                return f.value;
            }
        }
        return null;
    }

    /// Format value for printing
    pub fn format(
        self: Value,
        writer: *std.Io.Writer,
    ) std.Io.Writer.Error!void {
        switch (self) {
            .null_val => try writer.writeAll("null"),
            .bool_val => |v| try writer.print("{}", .{v}),
            .int32_val => |v| try writer.print("{}", .{v}),
            .int64_val => |v| try writer.print("{}", .{v}),
            inline .float_val, .double_val => |v| try writeFloat(v, writer),
            .bytes_val, .fixed_bytes_val => |v| try writer.print("\"{s}\"", .{v}),
            .list_val => |items| {
                try writer.writeAll("[");
                for (items, 0..) |item, i| {
                    if (i > 0) try writer.writeAll(", ");
                    try item.format(writer);
                }
                try writer.writeAll("]");
            },
            .map_val => |entries| {
                try writer.writeAll("{");
                for (entries, 0..) |entry, i| {
                    if (i > 0) try writer.writeAll(", ");
                    try entry.key.format(writer);
                    try writer.writeAll(": ");
                    try entry.value.format(writer);
                }
                try writer.writeAll("}");
            },
            .struct_val => |fields| {
                try writer.writeAll("{");
                for (fields, 0..) |field, i| {
                    if (i > 0) try writer.writeAll(", ");
                    try writer.print("{s}: ", .{field.name});
                    try field.value.format(writer);
                }
                try writer.writeAll("}");
            },
        }
    }

    /// Frees this value's memory recursively with `allocator`: byte payloads, list items,
    /// map entries, struct fields and field names. Every one of them must have been
    /// allocated with `allocator`. Values of rows read by `DynamicReader` are freed with
    /// their rows (`Row.deinit`), not with this function.
    pub fn deinit(self: Value, allocator: std.mem.Allocator) void {
        switch (self) {
            .null_val, .bool_val, .int32_val, .int64_val, .float_val, .double_val => {},
            .bytes_val, .fixed_bytes_val => |v| allocator.free(v),
            .list_val => |items| {
                for (items) |item| {
                    item.deinit(allocator);
                }
                allocator.free(items);
            },
            .map_val => |entries| {
                for (entries) |entry| {
                    entry.key.deinit(allocator);
                    entry.value.deinit(allocator);
                }
                allocator.free(entries);
            },
            .struct_val => |fields| {
                for (fields) |field| {
                    allocator.free(field.name);
                    field.value.deinit(allocator);
                }
                allocator.free(fields);
            },
        }
    }
};

/// Writes a float, every NaN as "nan", whatever its sign bit.
pub fn writeFloat(v: anytype, writer: *std.Io.Writer) std.Io.Writer.Error!void {
    if (std.math.isNan(v)) {
        try writer.writeAll("nan");
    } else {
        try writer.print("{d}", .{v});
    }
}

/// Memory shared by the rows of one read: their `values` arrays, nested list,
/// map and struct arrays and struct field names, allocated in `arena`, plus
/// decoded byte buffers that byte payloads point into (`buffers`).
/// Each row holds a reference; everything is freed when the last reference is
/// released.
pub const RowStorage = struct {
    arena: std.heap.ArenaAllocator,
    refs: std.atomic.Value(usize),
    allocator: std.mem.Allocator,
    /// Buffers allocated with `allocator`, freed with the storage.
    buffers: std.ArrayList([]align(64) u8) = .empty,

    /// Creates the storage with one reference, held by the caller.
    pub fn create(allocator: std.mem.Allocator) std.mem.Allocator.Error!*RowStorage {
        const self = try allocator.create(RowStorage);
        self.* = .{
            .arena = std.heap.ArenaAllocator.init(allocator),
            .refs = std.atomic.Value(usize).init(1),
            .allocator = allocator,
        };
        return self;
    }

    /// Adds a reference and returns `self`.
    pub fn retain(self: *RowStorage) *RowStorage {
        _ = self.refs.fetchAdd(1, .monotonic);
        return self;
    }

    /// Adds `n` references.
    pub fn retainMany(self: *RowStorage, n: usize) void {
        _ = self.refs.fetchAdd(n, .monotonic);
    }

    /// Takes ownership of `buf` (allocated with `allocator`); it is freed with the storage.
    pub fn adopt(self: *RowStorage, buf: []align(64) u8) std.mem.Allocator.Error!void {
        try self.buffers.append(self.allocator, buf);
    }

    /// Drops a reference; the last one frees the arena and the adopted buffers.
    pub fn release(self: *RowStorage) void {
        // Release on each drop, acquire on the last, so the frees below see every
        // thread's writes to the storage.
        if (self.refs.fetchSub(1, .release) == 1) {
            _ = self.refs.load(.acquire);
            for (self.buffers.items) |buf| self.allocator.free(buf);
            self.buffers.deinit(self.allocator);
            self.arena.deinit();
            self.allocator.destroy(self);
        }
    }
};

/// A row of values, one per column
pub const Row = struct {
    values: []Value,
    allocator: std.mem.Allocator,
    /// When set, all of the row's memory (`values` and everything the values
    /// point to) lives in this storage; `deinit` releases the row's reference
    /// instead of freeing anything. When null, `deinit` frees `values` and the
    /// values' memory through `allocator`.
    storage: ?*RowStorage = null,

    /// Get the value for a specific column index
    pub fn getColumn(self: Row, col_idx: usize) ?Value {
        if (col_idx >= self.values.len) return null;
        return self.values[col_idx];
    }

    /// Get the number of columns in this row
    pub fn columnCount(self: Row) usize {
        return self.values.len;
    }

    /// Iterate over all columns, calling the callback for each
    /// Returns early if callback returns false
    pub fn range(self: Row, context: anytype, callback: fn (ctx: @TypeOf(context), col_idx: usize, value: Value) bool) void {
        for (self.values, 0..) |value, col_idx| {
            if (!callback(context, col_idx, value)) {
                break;
            }
        }
    }

    /// Free all memory owned by this row
    pub fn deinit(self: Row) void {
        if (self.storage) |storage| {
            storage.release();
            return;
        }
        for (self.values) |v| v.deinit(self.allocator);
        self.allocator.free(self.values);
    }
};

test "Value accessors give the payload of their tag, and getField finds a field by name" {
    const int_v: Value = .{ .int32_val = 42 };
    try std.testing.expect(!int_v.isNull());
    try std.testing.expect((Value{ .null_val = {} }).isNull());
    try std.testing.expectEqual(@as(?i32, 42), int_v.asInt32());
    try std.testing.expectEqual(@as(?i64, null), int_v.asInt64());

    const items = [_]Value{int_v};
    try std.testing.expectEqual(@as(usize, 1), (Value{ .list_val = &items }).asList().?.len);
    const entries = [_]Value.MapEntryValue{.{ .key = .{ .bytes_val = "a" }, .value = int_v }};
    try std.testing.expectEqualStrings("a", (Value{ .map_val = &entries }).asMap().?[0].key.asBytes().?);

    const fields = [_]Value.FieldValue{
        .{ .name = "id", .value = .{ .int64_val = 123 } },
        .{ .name = "name", .value = .{ .bytes_val = "test" } },
    };
    const struct_v: Value = .{ .struct_val = &fields };
    try std.testing.expectEqual(@as(?i64, 123), struct_v.getField("id").?.asInt64());
    try std.testing.expectEqualStrings("test", struct_v.getField("name").?.asBytes().?);
    try std.testing.expectEqual(@as(?Value, null), struct_v.getField("missing"));
}

test "Row getColumn, columnCount and range" {
    const allocator = std.testing.allocator;

    const values = try allocator.alloc(Value, 3);
    values[0] = .{ .int32_val = 1 };
    values[1] = .{ .int64_val = 100 };
    values[2] = .{ .int32_val = 99 };
    const row = Row{ .values = values, .allocator = allocator };
    defer row.deinit();

    try std.testing.expectEqual(@as(usize, 3), row.columnCount());
    try std.testing.expectEqual(@as(?i64, 100), row.getColumn(1).?.asInt64());
    try std.testing.expectEqual(@as(?Value, null), row.getColumn(10));

    // `range` passes each column, and stops when the callback returns false.
    var sum: i32 = 0;
    row.range(&sum, struct {
        fn callback(total: *i32, col_idx: usize, value: Value) bool {
            total.* += value.asInt32() orelse 0;
            return col_idx < 1;
        }
    }.callback);
    try std.testing.expectEqual(@as(i32, 1), sum);
}

test "Value prints null, numbers, text and nested values" {
    const value: Value = .{ .struct_val = &.{
        .{ .name = "id", .value = .{ .int32_val = -7 } },
        .{ .name = "ok", .value = .{ .bool_val = true } },
        .{ .name = "x", .value = .{ .double_val = 1.5 } },
        .{ .name = "tags", .value = .{ .list_val = &.{ .{ .bytes_val = "a" }, .null_val } } },
        .{ .name = "m", .value = .{ .map_val = &.{
            .{ .key = .{ .bytes_val = "k" }, .value = .{ .int64_val = 1 } },
            .{ .key = .{ .bytes_val = "l" }, .value = .{ .int64_val = 2 } },
        } } },
    } };
    try std.testing.expectFmt("{id: -7, ok: true, x: 1.5, tags: [\"a\", null], m: {\"k\": 1, \"l\": 2}}", "{f}", .{value});
}
