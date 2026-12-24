//! The row reader entry points of the three surfaces, after the handle is found. Those that
//! read the footer only are in `metadata.zig`, and those of one value in `value.zig`.

const err = @import("../c/error.zig");
const metadata = @import("metadata.zig");
const value_ops = @import("value.zig");
const stream_options = @import("../stream_options.zig");
const format = @import("../../core/format.zig");
const safe = @import("../../core/safe.zig");
const core_dynamic = @import("../../core/dynamic_reader.zig");
const RowReaderHandle = @import("handles.zig").RowReaderHandle;
const Value = @import("../../core/value.zig").Value;

const ZP_OK = err.ZP_OK;

pub fn columnCount(handle: *RowReaderHandle, count_out: ?*c_int) c_int {
    const out = count_out orelse return err.ZP_ERROR_INVALID_ARGUMENT;
    out.* = safe.castTo(c_int, handle.col_names.len) catch
        return handle.err_ctx.fail(err.ZP_ERROR_INVALID_DATA, "column count too large");
    return ZP_OK;
}

pub fn columnName(handle: *RowReaderHandle, col_index: c_int) ?[*:0]const u8 {
    const idx = safe.castTo(usize, col_index) catch return null;
    if (idx >= handle.col_names.len) return null;
    return handle.col_names[idx];
}

fn loadRowGroup(handle: *RowReaderHandle, idx: usize) c_int {
    handle.readRowGroup(idx) catch |e| return handle.err_ctx.failIn("readRowGroup", e);
    return ZP_OK;
}

pub fn readRowGroup(handle: *RowReaderHandle, rg_index: c_int) c_int {
    handle.err_ctx.setOk();
    const idx = metadata.rowGroupIndex(&handle.err_ctx, &handle.reader.metadata, rg_index) orelse return handle.err_ctx.code;
    return loadRowGroup(handle, idx);
}

/// Reads the top-level columns `col_indices`, or all columns when it is null.
pub fn readRowGroupProjected(handle: *RowReaderHandle, rg_index: c_int, col_indices: ?[*]const c_int, num_cols: c_int) c_int {
    handle.err_ctx.setOk();
    const idx = metadata.rowGroupIndex(&handle.err_ctx, &handle.reader.metadata, rg_index) orelse return handle.err_ctx.code;
    const given = col_indices orelse return loadRowGroup(handle, idx);

    const n = metadata.toIndex(&handle.err_ctx, num_cols, "negative num_cols", "num_cols out of range") orelse
        return handle.err_ctx.code;
    const indices = handle.allocator.alloc(usize, n) catch
        return handle.err_ctx.fail(err.ZP_ERROR_OUT_OF_MEMORY, "alloc failed");
    defer handle.allocator.free(indices);

    for (indices, 0..) |*index, i| {
        index.* = safe.castTo(usize, given[i]) catch
            return handle.err_ctx.fail(err.ZP_ERROR_INVALID_ARGUMENT, "negative column index");
    }

    handle.readRowGroupProjected(idx, indices) catch |e| return handle.err_ctx.failIn("readRowGroupProjected", e);
    return ZP_OK;
}

pub fn next(handle: *RowReaderHandle) c_int {
    return if (handle.next()) ZP_OK else err.ZP_ROW_END;
}

pub fn nextAll(handle: *RowReaderHandle) c_int {
    const has_row = handle.nextAll() catch |e| return handle.err_ctx.failIn("nextAll", e);
    return if (has_row) ZP_OK else err.ZP_ROW_END;
}

pub fn setChecksumValidation(handle: *RowReaderHandle, validate: c_int, strict: c_int) c_int {
    handle.reader.checksum_options = .{
        .validate_page_checksum = validate != 0,
        .strict_checksum = strict != 0,
    };
    return ZP_OK;
}

pub fn setLimits(handle: *RowReaderHandle, max_page_size: i64, max_dictionary_size: i64, max_decoded_size: i64, max_row_values: i64) c_int {
    handle.err_ctx.setOk();
    handle.reader.limits = stream_options.rowLimits(max_page_size, max_dictionary_size, max_decoded_size, max_row_values) catch
        return handle.err_ctx.fail(err.ZP_ERROR_INVALID_ARGUMENT, "a limit must not be negative");
    return ZP_OK;
}

// ============================================================================
// Column types
// ============================================================================

fn logicalTypeToZpType(lt: format.LogicalType) c_int {
    return switch (lt) {
        .string => err.ZP_TYPE_STRING,
        .date => err.ZP_TYPE_DATE,
        .timestamp => |ts| switch (ts.unit) {
            .millis => err.ZP_TYPE_TIMESTAMP_MILLIS,
            .micros => err.ZP_TYPE_TIMESTAMP_MICROS,
            .nanos => err.ZP_TYPE_TIMESTAMP_NANOS,
        },
        .time => |t| switch (t.unit) {
            .millis => err.ZP_TYPE_TIME_MILLIS,
            .micros => err.ZP_TYPE_TIME_MICROS,
            .nanos => err.ZP_TYPE_TIME_NANOS,
        },
        .int => |i| {
            if (i.is_signed) {
                return switch (i.bit_width) {
                    8 => err.ZP_TYPE_INT8,
                    16 => err.ZP_TYPE_INT16,
                    else => err.ZP_TYPE_INT32,
                };
            } else {
                return switch (i.bit_width) {
                    8 => err.ZP_TYPE_UINT8,
                    16 => err.ZP_TYPE_UINT16,
                    32 => err.ZP_TYPE_UINT32,
                    64 => err.ZP_TYPE_UINT64,
                    else => err.ZP_TYPE_INT32,
                };
            }
        },
        .decimal => err.ZP_TYPE_DECIMAL,
        .uuid => err.ZP_TYPE_UUID,
        .json => err.ZP_TYPE_JSON,
        .enum_ => err.ZP_TYPE_ENUM,
        .float16 => err.ZP_TYPE_FLOAT16,
        .bson => err.ZP_TYPE_BSON,
        .geometry => err.ZP_TYPE_GEOMETRY,
        .geography => err.ZP_TYPE_GEOGRAPHY,
    };
}

fn convertedTypeToZpType(ct: i32) ?c_int {
    return switch (ct) {
        format.ConvertedType.UTF8 => err.ZP_TYPE_STRING,
        format.ConvertedType.DATE => err.ZP_TYPE_DATE,
        format.ConvertedType.TIMESTAMP_MILLIS => err.ZP_TYPE_TIMESTAMP_MILLIS,
        format.ConvertedType.TIMESTAMP_MICROS => err.ZP_TYPE_TIMESTAMP_MICROS,
        format.ConvertedType.TIME_MILLIS => err.ZP_TYPE_TIME_MILLIS,
        format.ConvertedType.TIME_MICROS => err.ZP_TYPE_TIME_MICROS,
        format.ConvertedType.INT_8 => err.ZP_TYPE_INT8,
        format.ConvertedType.INT_16 => err.ZP_TYPE_INT16,
        format.ConvertedType.UINT_8 => err.ZP_TYPE_UINT8,
        format.ConvertedType.UINT_16 => err.ZP_TYPE_UINT16,
        format.ConvertedType.UINT_32 => err.ZP_TYPE_UINT32,
        format.ConvertedType.UINT_64 => err.ZP_TYPE_UINT64,
        format.ConvertedType.DECIMAL => err.ZP_TYPE_DECIMAL,
        format.ConvertedType.JSON => err.ZP_TYPE_JSON,
        format.ConvertedType.BSON => err.ZP_TYPE_BSON,
        format.ConvertedType.ENUM => err.ZP_TYPE_ENUM,
        format.ConvertedType.INTERVAL => err.ZP_TYPE_INTERVAL,
        else => null,
    };
}

/// The type that the schema gives a column beyond its physical type, if any.
fn annotatedType(reader: *const core_dynamic.DynamicReader, col_idx: usize) ?c_int {
    if (reader.getColumnLogicalType(col_idx)) |lt| return logicalTypeToZpType(lt);
    const elem = reader.getLeafSchemaElement(col_idx) orelse return null;
    return convertedTypeToZpType(elem.converted_type orelse return null);
}

/// The type of a column of the current row: its logical type when the schema has one,
/// otherwise the physical type of the value. ZP_TYPE_NULL for a null value.
pub fn currentType(handle: *RowReaderHandle, col_index: c_int) c_int {
    const val = handle.currentValue(col_index) orelse return err.ZP_TYPE_NULL;
    if (val.isNull()) return err.ZP_TYPE_NULL;
    const idx = safe.castTo(usize, col_index) catch unreachable; // `currentValue` accepted it
    return annotatedType(&handle.reader, idx) orelse value_ops.physicalType(val.*);
}

/// The type of a column as the schema gives it.
pub fn columnType(handle: *RowReaderHandle, col_index: c_int) c_int {
    const idx = safe.castTo(usize, col_index) catch return err.ZP_TYPE_NULL;
    if (annotatedType(&handle.reader, idx)) |zp_type| return zp_type;
    const elem = handle.reader.getLeafSchemaElement(idx) orelse return err.ZP_TYPE_NULL;
    const physical = elem.type_ orelse return err.ZP_TYPE_NULL;
    return switch (physical) {
        .boolean => err.ZP_TYPE_BOOL,
        .int32 => err.ZP_TYPE_INT32,
        .int64 => err.ZP_TYPE_INT64,
        .float => err.ZP_TYPE_FLOAT,
        .double => err.ZP_TYPE_DOUBLE,
        .byte_array, .fixed_len_byte_array => err.ZP_TYPE_BYTES,
        .int96 => err.ZP_TYPE_INT64,
    };
}

/// 0 for a column that is not DECIMAL.
pub fn decimalPrecision(handle: *RowReaderHandle, col_index: c_int) c_int {
    const idx = safe.castTo(usize, col_index) catch return 0;
    const elem = handle.reader.getLeafSchemaElement(idx) orelse return 0;
    if (elem.logical_type) |lt| {
        if (lt == .decimal) return lt.decimal.precision;
    }
    return elem.precision orelse 0;
}

/// 0 for a column that is not DECIMAL.
pub fn decimalScale(handle: *RowReaderHandle, col_index: c_int) c_int {
    const idx = safe.castTo(usize, col_index) catch return 0;
    const elem = handle.reader.getLeafSchemaElement(idx) orelse return 0;
    if (elem.logical_type) |lt| {
        if (lt == .decimal) return lt.decimal.scale;
    }
    return elem.scale orelse 0;
}
