//! What the reader and row reader entry points of the three surfaces answer from a file's
//! footer. An error is recorded in `ctx`, the handle's error context.

const std = @import("std");
const err = @import("../c/error.zig");
const format = @import("../../core/format.zig");
const safe = @import("../../core/safe.zig");

const ErrorContext = err.ErrorContext;
const FileMetaData = format.FileMetaData;
const ZP_OK = err.ZP_OK;

/// `value` as an index, or null after recording why not.
pub fn toIndex(
    ctx: *ErrorContext,
    value: c_int,
    comptime negative_msg: []const u8,
    comptime range_msg: []const u8,
) ?usize {
    if (value < 0) {
        ctx.setError(err.ZP_ERROR_INVALID_ARGUMENT, negative_msg);
        return null;
    }
    return safe.castTo(usize, value) catch {
        ctx.setError(err.ZP_ERROR_INVALID_ARGUMENT, range_msg);
        return null;
    };
}

/// The index of a row group of the file, or null after recording why not.
pub fn rowGroupIndex(ctx: *ErrorContext, metadata: *const FileMetaData, rg_index: c_int) ?usize {
    const idx = toIndex(ctx, rg_index, "negative row group index", "row group index out of range") orelse return null;
    if (idx >= metadata.row_groups.len) {
        ctx.setErrorFmt(err.ZP_ERROR_INVALID_ARGUMENT, "row group index {d} >= {d}", .{ idx, metadata.row_groups.len });
        return null;
    }
    return idx;
}

pub fn numRowGroups(ctx: *ErrorContext, metadata: *const FileMetaData, count_out: ?*c_int) c_int {
    const out = count_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = safe.castTo(c_int, metadata.row_groups.len) catch
        return ctx.fail(err.ZP_ERROR_INVALID_DATA, "row group count too large");
    return ZP_OK;
}

pub fn numRows(ctx: *ErrorContext, metadata: *const FileMetaData, count_out: ?*i64) c_int {
    const out = count_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    var total: i64 = 0;
    for (metadata.row_groups) |rg| {
        total = std.math.add(i64, total, rg.num_rows) catch
            return ctx.fail(err.ZP_ERROR_INVALID_DATA, "row count overflow");
    }
    out.* = total;
    return ZP_OK;
}

pub fn rowGroupNumRows(ctx: *ErrorContext, metadata: *const FileMetaData, rg_index: c_int, count_out: ?*i64) c_int {
    const out = count_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const idx = rowGroupIndex(ctx, metadata, rg_index) orelse return ctx.code;
    out.* = metadata.row_groups[idx].num_rows;
    return ZP_OK;
}

/// The number of leaf (physical) columns: those of the first row group, or, in a file without
/// row groups, the schema elements after the root that have no children.
pub fn leafColumnCount(ctx: *ErrorContext, metadata: *const FileMetaData, count_out: ?*c_int) c_int {
    const out = count_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    if (metadata.row_groups.len > 0) {
        out.* = safe.castTo(c_int, metadata.row_groups[0].columns.len) catch
            return ctx.fail(err.ZP_ERROR_INVALID_DATA, "column count too large");
        return ZP_OK;
    }
    var leaf_count: c_int = 0;
    if (metadata.schema.len > 1) {
        for (metadata.schema[1..]) |elem| {
            if (elem.num_children == null or elem.num_children.? == 0) leaf_count += 1;
        }
    }
    out.* = leaf_count;
    return ZP_OK;
}

// ============================================================================
// Column statistics
// ============================================================================

fn statistics(metadata: *const FileMetaData, col_index: c_int, rg_index: c_int) ?format.Statistics {
    const rg_idx = safe.castTo(usize, rg_index) catch return null;
    const col_idx = safe.castTo(usize, col_index) catch return null;
    if (rg_idx >= metadata.row_groups.len) return null;
    const rg = metadata.row_groups[rg_idx];
    if (col_idx >= rg.columns.len) return null;
    const meta = rg.columns[col_idx].meta_data orelse return null;
    return meta.statistics;
}

pub fn hasStatistics(metadata: *const FileMetaData, col_index: c_int, rg_index: c_int) c_int {
    return @intFromBool(statistics(metadata, col_index, rg_index) != null);
}

pub fn nullCount(ctx: *ErrorContext, metadata: *const FileMetaData, col_index: c_int, rg_index: c_int, count_out: ?*i64) c_int {
    const out = count_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const stats = statistics(metadata, col_index, rg_index) orelse
        return ctx.fail(err.ZP_ERROR_INVALID_ARGUMENT, "no statistics available");
    out.* = stats.null_count orelse return ctx.fail(err.ZP_ERROR_INVALID_DATA, "null count not available");
    return ZP_OK;
}

pub fn distinctCount(ctx: *ErrorContext, metadata: *const FileMetaData, col_index: c_int, rg_index: c_int, count_out: ?*i64) c_int {
    const out = count_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const stats = statistics(metadata, col_index, rg_index) orelse
        return ctx.fail(err.ZP_ERROR_INVALID_ARGUMENT, "no statistics available");
    out.* = stats.distinct_count orelse return ctx.fail(err.ZP_ERROR_INVALID_DATA, "distinct count not available");
    return ZP_OK;
}

pub const Bound = enum { min, max };

/// The raw bytes of the minimum or maximum. `len_out` points to the surface's length type.
pub fn boundValue(
    ctx: *ErrorContext,
    metadata: *const FileMetaData,
    comptime bound: Bound,
    col_index: c_int,
    rg_index: c_int,
    data_out: ?*[*]const u8,
    len_out: anytype,
) c_int {
    const d_out = data_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const l_out = len_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const stats = statistics(metadata, col_index, rg_index) orelse
        return ctx.fail(err.ZP_ERROR_INVALID_ARGUMENT, "no statistics available");
    const value = switch (bound) {
        .min => stats.min_value orelse stats.min,
        .max => stats.max_value orelse stats.max,
    } orelse return ctx.fail(err.ZP_ERROR_INVALID_DATA, @tagName(bound) ++ " value not available");
    d_out.* = value.ptr;
    l_out.* = safe.castTo(@TypeOf(l_out.*), value.len) catch
        return ctx.fail(err.ZP_ERROR_INVALID_DATA, "value too large for u32");
    return ZP_OK;
}

// ============================================================================
// Key-value metadata
// ============================================================================

pub fn kvCount(ctx: *ErrorContext, metadata: *const FileMetaData, count_out: ?*c_int) c_int {
    const out = count_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const kvs = metadata.key_value_metadata orelse {
        out.* = 0;
        return ZP_OK;
    };
    out.* = safe.castTo(c_int, kvs.len) catch
        return ctx.fail(err.ZP_ERROR_INVALID_DATA, "metadata count too large");
    return ZP_OK;
}

/// The entry at `index`, or null without one. Records nothing.
pub fn kvEntry(metadata: *const FileMetaData, index: c_int) ?format.KeyValue {
    const kvs = metadata.key_value_metadata orelse return null;
    const idx = safe.castTo(usize, index) catch return null;
    if (idx >= kvs.len) return null;
    return kvs[idx];
}

/// The entry at `index`, or null after recording why not.
fn requireKvEntry(ctx: *ErrorContext, metadata: *const FileMetaData, index: c_int) ?format.KeyValue {
    const kvs = metadata.key_value_metadata orelse {
        ctx.setError(err.ZP_ERROR_INVALID_ARGUMENT, "no key-value metadata");
        return null;
    };
    const idx = safe.castTo(usize, index) catch {
        ctx.setError(err.ZP_ERROR_INVALID_ARGUMENT, "invalid metadata index");
        return null;
    };
    if (idx >= kvs.len) {
        ctx.setError(err.ZP_ERROR_INVALID_ARGUMENT, "metadata index out of range");
        return null;
    }
    return kvs[idx];
}

pub fn kvKey(ctx: *ErrorContext, metadata: *const FileMetaData, index: c_int, key_out: ?*[*]const u8, len_out: ?*usize) c_int {
    const k_out = key_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const l_out = len_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const kv = requireKvEntry(ctx, metadata, index) orelse return ctx.code;
    k_out.* = kv.key.ptr;
    l_out.* = kv.key.len;
    return ZP_OK;
}

/// An entry without a value has an empty one.
pub fn kvValue(ctx: *ErrorContext, metadata: *const FileMetaData, index: c_int, val_out: ?*[*]const u8, len_out: ?*usize) c_int {
    const v_out = val_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const l_out = len_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    const kv = requireKvEntry(ctx, metadata, index) orelse return ctx.code;
    const value = kv.value orelse "";
    v_out.* = value.ptr;
    l_out.* = value.len;
    return ZP_OK;
}
