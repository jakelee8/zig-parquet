//! Checks that libparquet.h, translated from C, declares what the Zig code exports. The C
//! header and the Zig code are written separately; nothing else compares them.

const std = @import("std");
const c = @import("c_libparquet");
const stream_options = @import("../api/stream_options.zig");

// Each constant that the TypeScript declarations of the WASM examples give a number has the
// value of the C header's constant of that name.
test "the TypeScript declarations give the constants the values of the header" {
    const allocator = std.testing.allocator;
    for ([_][]const u8{ "examples/wasm_demo/host/types.d.ts", "examples/wasm_freestanding/host/types.d.ts" }) |path| {
        const declarations = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, path, allocator, .limited(1 << 20));
        defer allocator.free(declarations);
        var compared: usize = 0;
        var lines = std.mem.splitScalar(u8, declarations, '\n');
        while (lines.next()) |line| {
            var words = std.mem.tokenizeAny(u8, line, " =;");
            if (!std.mem.eql(u8, words.next() orelse continue, "export")) continue;
            if (!std.mem.eql(u8, words.next() orelse continue, "declare")) continue;
            if (!std.mem.eql(u8, words.next() orelse continue, "const")) continue;
            const name = words.next() orelse continue;
            const value = try std.fmt.parseInt(i64, words.next() orelse continue, 10);
            inline for (header_constants) |constant| {
                if (std.mem.eql(u8, name, constant)) {
                    errdefer std.debug.print("{s}: {s}\n", .{ path, name });
                    try std.testing.expectEqual(@as(i64, @field(c, constant)), value);
                    compared += 1;
                    break;
                }
            } else return error.ConstantNotInHeader;
        }
        try std.testing.expect(compared > 0);
    }
}

const header_constants = [_][]const u8{
    "ZP_OK",                     "ZP_ERROR_INVALID_DATA",     "ZP_ERROR_NOT_PARQUET",      "ZP_ERROR_IO",
    "ZP_ERROR_OUT_OF_MEMORY",    "ZP_ERROR_UNSUPPORTED",      "ZP_ERROR_INVALID_ARGUMENT", "ZP_ERROR_INVALID_STATE",
    "ZP_ERROR_CHECKSUM",         "ZP_ERROR_SCHEMA",           "ZP_ERROR_HANDLE_LIMIT",     "ZP_ROW_END",
    "ZP_TYPE_NULL",              "ZP_TYPE_BOOL",              "ZP_TYPE_INT32",             "ZP_TYPE_INT64",
    "ZP_TYPE_FLOAT",             "ZP_TYPE_DOUBLE",            "ZP_TYPE_BYTES",             "ZP_TYPE_LIST",
    "ZP_TYPE_MAP",               "ZP_TYPE_STRUCT",            "ZP_TYPE_STRING",            "ZP_TYPE_DATE",
    "ZP_TYPE_TIMESTAMP_MILLIS",  "ZP_TYPE_TIMESTAMP_MICROS",  "ZP_TYPE_TIMESTAMP_NANOS",   "ZP_TYPE_TIME_MILLIS",
    "ZP_TYPE_TIME_MICROS",       "ZP_TYPE_TIME_NANOS",        "ZP_TYPE_INT8",              "ZP_TYPE_INT16",
    "ZP_TYPE_UINT8",             "ZP_TYPE_UINT16",            "ZP_TYPE_UINT32",            "ZP_TYPE_UINT64",
    "ZP_TYPE_UUID",              "ZP_TYPE_JSON",              "ZP_TYPE_ENUM",              "ZP_TYPE_DECIMAL",
    "ZP_TYPE_FLOAT16",           "ZP_TYPE_BSON",              "ZP_TYPE_INTERVAL",          "ZP_TYPE_GEOMETRY",
    "ZP_TYPE_GEOGRAPHY",         "ZP_CODEC_UNCOMPRESSED",     "ZP_CODEC_SNAPPY",           "ZP_CODEC_GZIP",
    "ZP_CODEC_BROTLI",           "ZP_CODEC_ZSTD",             "ZP_CODEC_LZ4_RAW",
};

test "zp_stream_options has the layout of StreamOptions" {
    const C = c.zp_stream_options;
    const Z = stream_options.StreamOptions;
    try std.testing.expectEqual(@sizeOf(Z), @sizeOf(C));
    inline for (.{ "size", "flags", "col_indices", "num_cols", "row_groups", "num_row_groups", "batch_rows", "threads", "read_ahead", "max_page_size", "max_decoded_size" }) |field| {
        try std.testing.expectEqual(@offsetOf(Z, field), @offsetOf(C, field));
        try std.testing.expectEqual(@sizeOf(@FieldType(Z, field)), @sizeOf(@FieldType(C, field)));
    }
    try std.testing.expectEqual(stream_options.ZP_STREAM_LARGE_OFFSETS, c.ZP_STREAM_LARGE_OFFSETS);
}
