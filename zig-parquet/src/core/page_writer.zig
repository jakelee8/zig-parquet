//! Page Writer
//!
//! Creates data pages by combining definition levels with encoded values.
//! For V1 data pages, the format is:
//!   - Repetition levels (RLE encoded, with 4-byte length prefix) - not used for flat schemas
//!   - Definition levels (RLE encoded, with 4-byte length prefix)
//!   - Values (in the encoding the page header names)

const std = @import("std");
const format = @import("format.zig");
const types = @import("types.zig");
const rle_encoder = @import("encoding/rle_encoder.zig");
const plain_encoder = @import("encoding/plain_encoder.zig");
const byte_stream_split_encoder = @import("encoding/byte_stream_split_encoder.zig");
const delta_binary_packed_encoder = @import("encoding/delta_binary_packed_encoder.zig");
const delta_length_byte_array_encoder = @import("encoding/delta_length_byte_array_encoder.zig");
const delta_byte_array_encoder = @import("encoding/delta_byte_array_encoder.zig");

const Optional = types.Optional;
const Int96 = types.Int96;

pub const PageWriteError = error{
    OutOfMemory,
    InvalidFixedLength,
    IntegerOverflow,
    ValueTooLarge,
    UnsupportedEncoding,
    NullInRequiredColumn,
};

/// Result of writing a data page
pub const DataPageResult = struct {
    /// The raw page data (definition levels + values)
    data: []u8,
    /// Number of values in the page
    num_values: usize,
    /// Number of non-null values
    num_non_null: usize,

    pub fn deinit(self: *DataPageResult, allocator: std.mem.Allocator) void {
        allocator.free(self.data);
    }
};

// =============================================================================
// Value encodings
// =============================================================================

/// The default size limit of a chunk's dictionary.
pub const default_dictionary_size_limit = 1_048_576; // as Arrow and parquet-go

/// How the values of a column chunk are written.
pub const ValueEncoding = union(enum) {
    /// In a dictionary, or in `fallback` when the dictionary exceeds a limit.
    dictionary: Dictionary,
    /// In the data pages, in this encoding.
    direct: format.Encoding,

    pub const Dictionary = struct {
        fallback: format.Encoding = .plain,
        size_limit: ?usize = default_dictionary_size_limit,
        cardinality_threshold: ?f32 = null,
    };

    /// What a request for `encoding` asks for: `.rle_dictionary` asks for a dictionary.
    pub fn of(encoding: format.Encoding) ValueEncoding {
        return if (encoding == .rle_dictionary) .{ .dictionary = .{} } else .{ .direct = encoding };
    }
};

/// Whether the writers build a dictionary for values of `physical`.
pub fn hasDictionary(physical: format.PhysicalType) bool {
    return switch (physical) {
        .int32, .int64, .float, .double, .byte_array => true,
        .boolean, .int96, .fixed_len_byte_array => false,
    };
}

/// Whether a column of `physical` can be asked for `encoding`.
pub fn fits(encoding: format.Encoding, physical: format.PhysicalType) bool {
    return if (encoding == .rle_dictionary) hasDictionary(physical) else performs(encoding, physical);
}

/// Whether `encodeValues` writes values of `physical` in `encoding`.
fn performs(encoding: format.Encoding, physical: format.PhysicalType) bool {
    return switch (encoding) {
        .plain => physical != .int96,
        .rle => physical == .boolean,
        .delta_binary_packed => physical == .int32 or physical == .int64,
        .byte_stream_split => switch (physical) {
            .int32, .int64, .float, .double, .fixed_len_byte_array => true,
            .boolean, .int96, .byte_array => false,
        },
        .delta_length_byte_array, .delta_byte_array => physical == .byte_array,
        .plain_dictionary, .rle_dictionary, .bit_packed => false,
    };
}

/// The physical type of the values of `T`; `[]const u8` is BYTE_ARRAY.
pub fn physicalTypeOf(comptime T: type) format.PhysicalType {
    return switch (T) {
        i32 => .int32,
        i64 => .int64,
        f32 => .float,
        f64 => .double,
        bool => .boolean,
        []const u8 => .byte_array,
        else => @compileError("Unsupported column type: " ++ @typeName(T)),
    };
}

/// The element type of the values of `physical`.
pub fn Elem(comptime physical: format.PhysicalType) type {
    return switch (physical) {
        .int32 => i32,
        .int64 => i64,
        .float => f32,
        .double => f64,
        .boolean => bool,
        .byte_array, .fixed_len_byte_array => []const u8,
        .int96 => @compileError("INT96 values have their own page writer"),
    };
}

/// The bytes of `values` in `encoding`, which `performs` for `physical`; any other returns
/// `error.UnsupportedEncoding`, so a page holds what its header names. `fixed_len` is the
/// value length of a FIXED_LEN_BYTE_ARRAY column and is not read for other types.
pub fn encodeValues(
    comptime physical: format.PhysicalType,
    allocator: std.mem.Allocator,
    values: []const Elem(physical),
    fixed_len: usize,
    encoding: format.Encoding,
) PageWriteError![]u8 {
    switch (encoding) {
        inline else => |known| {
            if (comptime !performs(known, physical)) return error.UnsupportedEncoding;
            const encoded = switch (known) {
                .plain => switch (physical) {
                    .int32 => plain_encoder.encodeInt32(allocator, values),
                    .int64 => plain_encoder.encodeInt64(allocator, values),
                    .float => plain_encoder.encodeFloat(allocator, values),
                    .double => plain_encoder.encodeDouble(allocator, values),
                    .boolean => plain_encoder.encodeBooleans(allocator, values),
                    .byte_array => plain_encoder.encodeByteArrays(allocator, values),
                    .fixed_len_byte_array => plain_encoder.encodeFixedByteArrays(allocator, values, fixed_len),
                    .int96 => comptime unreachable,
                },
                .rle => rle_encoder.encodeBooleans(allocator, values),
                .delta_binary_packed => if (physical == .int32)
                    delta_binary_packed_encoder.encodeInt32(allocator, values)
                else
                    delta_binary_packed_encoder.encodeInt64(allocator, values),
                .byte_stream_split => switch (physical) {
                    .int32 => byte_stream_split_encoder.encodeInt32(allocator, values),
                    .int64 => byte_stream_split_encoder.encodeInt64(allocator, values),
                    .float => byte_stream_split_encoder.encodeFloat32(allocator, values),
                    .double => byte_stream_split_encoder.encodeFloat64(allocator, values),
                    .fixed_len_byte_array => byte_stream_split_encoder.encodeFixedByteArray(allocator, values, fixed_len),
                    else => comptime unreachable,
                },
                .delta_length_byte_array => delta_length_byte_array_encoder.encode(allocator, values),
                .delta_byte_array => delta_byte_array_encoder.encode(allocator, values),
                .plain_dictionary, .rle_dictionary, .bit_packed => comptime unreachable,
            };
            return encoded catch |e| switch (@as(anyerror, e)) {
                error.InvalidArgument, error.InvalidFixedLength => error.InvalidFixedLength,
                error.ValueTooLarge => error.ValueTooLarge,
                error.IntegerOverflow => error.IntegerOverflow,
                else => error.OutOfMemory,
            };
        },
    }
}

// =============================================================================
// Data pages of flat columns
// =============================================================================

/// The data page of `values`: definition levels for an optional column, then the non-null
/// values in `encoding`. `fixed_len` is as for `encodeValues`.
pub fn writeDataPage(
    comptime physical: format.PhysicalType,
    allocator: std.mem.Allocator,
    values: []const Optional(Elem(physical)),
    fixed_len: usize,
    is_optional: bool,
    encoding: format.Encoding,
) PageWriteError!DataPageResult {
    var non_null_values: std.ArrayList(Elem(physical)) = try .initCapacity(allocator, values.len);
    defer non_null_values.deinit(allocator);
    const is_defined = try allocator.alloc(bool, values.len);
    defer allocator.free(is_defined);

    for (values, is_defined) |v, *defined| {
        defined.* = v != .null_value;
        if (!defined.*) continue;
        if (physical == .fixed_len_byte_array and v.value.len != fixed_len) return error.InvalidFixedLength;
        non_null_values.appendAssumeCapacity(v.value);
    }

    if (!is_optional and non_null_values.items.len != values.len) return error.NullInRequiredColumn;

    const encoded_values = try encodeValues(physical, allocator, non_null_values.items, fixed_len, encoding);
    if (!is_optional) return .{ .data = encoded_values, .num_values = values.len, .num_non_null = values.len };
    defer allocator.free(encoded_values);
    return combineDefLevelsAndValues(allocator, is_defined, encoded_values, values.len);
}

/// Combine definition levels and values into a data page
fn combineDefLevelsAndValues(
    allocator: std.mem.Allocator,
    is_defined: []const bool,
    encoded_values: []const u8,
    total_values: usize,
) PageWriteError!DataPageResult {
    // Encode definition levels with length prefix
    const def_level_data = try rle_encoder.encodeDefLevelsWithLength(allocator, is_defined);
    defer allocator.free(def_level_data);

    // Count non-null values
    var num_non_null: usize = 0;
    for (is_defined) |d| {
        if (d) num_non_null += 1;
    }

    // Combine: def levels + values
    const total_size = def_level_data.len + encoded_values.len;
    const result = try allocator.alloc(u8, total_size);

    @memcpy(result[0..def_level_data.len], def_level_data);
    @memcpy(result[def_level_data.len..], encoded_values);

    return .{
        .data = result,
        .num_values = total_values,
        .num_non_null = num_non_null,
    };
}

/// Write a PLAIN data page with definition and repetition levels.
pub fn writeDataPageWithLevels(
    allocator: std.mem.Allocator,
    comptime T: type,
    values: []const T,
    def_levels: []const u32,
    rep_levels: []const u32,
    max_def_level: u8,
    max_rep_level: u8,
) PageWriteError!DataPageResult {
    const encoded_values = try encodeValues(comptime physicalTypeOf(T), allocator, values, 0, .plain);
    defer allocator.free(encoded_values);

    // Encode repetition levels with length prefix (if max_rep_level > 0)
    var rep_level_data: ?[]u8 = null;
    if (max_rep_level > 0) {
        rep_level_data = try rle_encoder.encodeLevelsWithLength(allocator, rep_levels, max_rep_level);
    }
    defer if (rep_level_data) |d| allocator.free(d);

    // Encode definition levels with length prefix (if max_def_level > 0)
    // When max_def_level=0, all values are required and no def levels are stored
    var def_level_data: ?[]u8 = null;
    if (max_def_level > 0) {
        def_level_data = try rle_encoder.encodeLevelsWithLength(allocator, def_levels, max_def_level);
    }
    defer if (def_level_data) |d| allocator.free(d);

    // Calculate total size: rep_levels + def_levels + values
    const rep_size = if (rep_level_data) |d| d.len else 0;
    const def_size = if (def_level_data) |d| d.len else 0;
    const total_size = rep_size + def_size + encoded_values.len;
    const result = try allocator.alloc(u8, total_size);

    var offset: usize = 0;

    // Write repetition levels (if any)
    if (rep_level_data) |d| {
        @memcpy(result[offset..][0..d.len], d);
        offset += d.len;
    }

    // Write definition levels (if any)
    if (def_level_data) |d| {
        @memcpy(result[offset..][0..d.len], d);
        offset += d.len;
    }

    // Write values
    @memcpy(result[offset..], encoded_values);

    return .{
        .data = result,
        .num_values = def_levels.len, // Total slots
        .num_non_null = values.len, // Actual values
    };
}

// =============================================================================
// INT96 Data Page Writers (Legacy timestamp format)
// =============================================================================

/// Encode INT96 values from i64 nanoseconds
/// Each value is 12 bytes: 8 bytes nanoseconds within day + 4 bytes Julian day
fn encodeInt96Values(allocator: std.mem.Allocator, values: []const i64) ![]u8 {
    const result = try allocator.alloc(u8, values.len * 12);
    errdefer allocator.free(result);

    for (values, 0..) |nanos, i| {
        const int96 = Int96.fromNanos(nanos);
        @memcpy(result[i * 12 ..][0..12], &int96.bytes);
    }

    return result;
}

/// Write a data page for Optional INT96 values (with nulls)
pub fn writeDataPageInt96Optional(
    allocator: std.mem.Allocator,
    values: []const Optional(i64),
    is_optional: bool,
) PageWriteError!DataPageResult {
    // Separate into non-null values and definition mask
    var non_null_values: std.ArrayList(i64) = .empty;
    defer non_null_values.deinit(allocator);

    var is_defined: std.ArrayList(bool) = .empty;
    defer is_defined.deinit(allocator);

    for (values) |v| {
        const defined = v != .null_value;
        try is_defined.append(allocator, defined);
        if (defined) {
            try non_null_values.append(allocator, v.value);
        }
    }

    if (!is_optional and non_null_values.items.len != values.len) return error.NullInRequiredColumn;

    // Encode the non-null values as INT96
    const encoded_values = try encodeInt96Values(allocator, non_null_values.items);
    defer allocator.free(encoded_values);

    if (!is_optional) {
        const result = try allocator.dupe(u8, encoded_values);
        return .{
            .data = result,
            .num_values = values.len,
            .num_non_null = non_null_values.items.len,
        };
    }
    return combineDefLevelsAndValues(allocator, is_defined.items, encoded_values, values.len);
}

