//! Reads of one `Value`, for the value handles (`zp_value_*`) and for the columns of a row
//! reader's current row (`zp_row_reader_get_*`), in all three surfaces. A null `val` is a
//! value that does not exist.

const err = @import("../c/error.zig");
const safe = @import("../../core/safe.zig");
const Value = @import("../../core/value.zig").Value;

const ZP_OK = err.ZP_OK;

/// The value behind a value handle.
pub fn castValue(ptr: ?*const anyopaque) ?*const Value {
    return if (ptr) |p| @ptrCast(@alignCast(p)) else null;
}

pub fn physicalType(v: Value) c_int {
    return switch (v) {
        .null_val => err.ZP_TYPE_NULL,
        .bool_val => err.ZP_TYPE_BOOL,
        .int32_val => err.ZP_TYPE_INT32,
        .int64_val => err.ZP_TYPE_INT64,
        .float_val => err.ZP_TYPE_FLOAT,
        .double_val => err.ZP_TYPE_DOUBLE,
        .bytes_val, .fixed_bytes_val => err.ZP_TYPE_BYTES,
        .list_val => err.ZP_TYPE_LIST,
        .map_val => err.ZP_TYPE_MAP,
        .struct_val => err.ZP_TYPE_STRUCT,
    };
}

pub fn getType(val: ?*const Value) c_int {
    return physicalType((val orelse return err.ZP_TYPE_NULL).*);
}

/// 1 for a null value and for one that does not exist.
pub fn isNull(val: ?*const Value) c_int {
    return @intFromBool((val orelse return 1).isNull());
}

pub fn int32(val: ?*const Value) i32 {
    return (val orelse return 0).asInt32() orelse 0;
}

pub fn int64(val: ?*const Value) i64 {
    return (val orelse return 0).asInt64() orelse 0;
}

pub fn float(val: ?*const Value) f32 {
    return (val orelse return 0).asFloat() orelse 0;
}

pub fn double(val: ?*const Value) f64 {
    return (val orelse return 0).asDouble() orelse 0;
}

/// 1 if true, 0 if false or if the value is not boolean.
pub fn boolean(val: ?*const Value) c_int {
    return @intFromBool((val orelse return 0).asBool() orelse false);
}

/// The bytes of a byte or string value. Without a value, returns `missing`; the outputs are
/// then empty, as they are for a value of another type.
pub fn bytes(val: ?*const Value, data_out: ?*[*]const u8, len_out: ?*usize, missing: c_int) c_int {
    const d_out = data_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const l_out = len_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const found: []const u8 = if (val) |v| v.asBytes() orelse "" else "";
    d_out.* = found.ptr;
    l_out.* = found.len;
    return if (val == null) missing else ZP_OK;
}

/// Null without bytes, or for empty ones.
pub fn bytesPtr(val: ?*const Value) ?[*]const u8 {
    const found = (val orelse return null).asBytes() orelse return null;
    if (found.len == 0) return null;
    return found.ptr;
}

pub fn bytesLen(val: ?*const Value) u32 {
    const found = (val orelse return 0).asBytes() orelse return 0;
    return safe.castTo(u32, found.len) catch 0;
}

pub fn listLen(val: ?*const Value) c_int {
    const items = (val orelse return 0).asList() orelse return 0;
    return safe.castTo(c_int, items.len) catch 0;
}

pub fn listElement(val: ?*const Value, index: c_int) ?*const anyopaque {
    const items = (val orelse return null).asList() orelse return null;
    const idx = safe.castTo(usize, index) catch return null;
    if (idx >= items.len) return null;
    return @ptrCast(&items[idx]);
}

pub fn mapLen(val: ?*const Value) c_int {
    const entries = (val orelse return 0).asMap() orelse return 0;
    return safe.castTo(c_int, entries.len) catch 0;
}

fn mapEntry(val: ?*const Value, entry_index: c_int) ?*const Value.MapEntryValue {
    const entries = (val orelse return null).asMap() orelse return null;
    const idx = safe.castTo(usize, entry_index) catch return null;
    if (idx >= entries.len) return null;
    return &entries[idx];
}

pub fn mapKey(val: ?*const Value, entry_index: c_int) ?*const anyopaque {
    const entry = mapEntry(val, entry_index) orelse return null;
    return @ptrCast(&entry.key);
}

pub fn mapValue(val: ?*const Value, entry_index: c_int) ?*const anyopaque {
    const entry = mapEntry(val, entry_index) orelse return null;
    return @ptrCast(&entry.value);
}

pub fn structFieldCount(val: ?*const Value) c_int {
    const fields = (val orelse return 0).asStruct() orelse return 0;
    return safe.castTo(c_int, fields.len) catch 0;
}

fn structField(val: ?*const Value, field_index: c_int) ?*const Value.FieldValue {
    const fields = (val orelse return null).asStruct() orelse return null;
    const idx = safe.castTo(usize, field_index) catch return null;
    if (idx >= fields.len) return null;
    return &fields[idx];
}

/// The outputs are empty when there is no such field.
pub fn structFieldName(val: ?*const Value, field_index: c_int, name_out: ?*[*]const u8, len_out: ?*usize) c_int {
    const n_out = name_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const l_out = len_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const field = structField(val, field_index) orelse {
        n_out.* = "";
        l_out.* = 0;
        return err.ZP_ERROR_INVALID_ARGUMENT;
    };
    n_out.* = field.name.ptr;
    l_out.* = field.name.len;
    return ZP_OK;
}

/// Null without the field, or for an empty name.
pub fn structFieldNamePtr(val: ?*const Value, field_index: c_int) ?[*]const u8 {
    const field = structField(val, field_index) orelse return null;
    if (field.name.len == 0) return null;
    return field.name.ptr;
}

pub fn structFieldNameLen(val: ?*const Value, field_index: c_int) u32 {
    const field = structField(val, field_index) orelse return 0;
    return safe.castTo(u32, field.name.len) catch 0;
}

pub fn structFieldValue(val: ?*const Value, field_index: c_int) ?*const anyopaque {
    const field = structField(val, field_index) orelse return null;
    return @ptrCast(&field.value);
}
