//! Compression codec support for Parquet
//!
//! Parquet supports multiple compression codecs. This module provides
//! compression and decompression for supported codecs.
//!
//! Use `-Dcodecs=` to control which codecs are included (default: all).
//! Values: all, c-only, none, zig-only, or comma-separated list of: c-zstd,zstd,c-snappy,snappy,c-gzip,gzip,c-lz4,lz4,c-brotli,brotli

const build_options = @import("build_options");

pub const zstd = if (build_options.enable_zstd) @import("c_zstd.zig") else {};
pub const snappy = if (build_options.enable_snappy) @import("c_snappy.zig") else {};
pub const gzip = if (build_options.enable_gzip) @import("c_gzip.zig") else {};
pub const lz4 = if (build_options.enable_lz4) @import("c_lz4.zig") else {};
pub const brotli = if (build_options.enable_brotli) @import("c_brotli.zig") else {};

pub const zig_zstd = if (build_options.enable_zig_zstd) @import("zstd.zig") else {};
pub const zig_snappy = if (build_options.enable_zig_snappy) @import("snappy.zig") else {};
pub const zig_gzip = if (build_options.enable_zig_gzip) @import("gzip.zig") else {};
pub const zig_lz4 = if (build_options.enable_zig_lz4) @import("lz4.zig") else {};
pub const zig_brotli = if (build_options.enable_zig_brotli) @import("brotli.zig") else {};

const std = @import("std");
const format = @import("../format.zig");

pub const CompressError = error{
    UnsupportedCompression,
    CompressionError,
    OutOfMemory,
};

pub const DecompressError = error{
    UnsupportedCompression,
    DecompressionError,
    OutOfMemory,
};

/// Whether this build can read and write data of `codec`.
pub fn isSupported(codec: format.CompressionCodec) bool {
    return switch (codec) {
        .uncompressed => true,
        .zstd => build_options.supports_zstd,
        .gzip => build_options.supports_gzip,
        .snappy => build_options.supports_snappy,
        .lz4_raw => build_options.supports_lz4,
        .brotli => build_options.supports_brotli,
        else => false,
    };
}

/// The module that implements `codec` in this build, the Zig one if both are built; `void`
/// when there is none.
fn Implementation(comptime codec: format.CompressionCodec) type {
    return switch (codec) {
        .zstd => if (build_options.enable_zig_zstd) zig_zstd else if (build_options.enable_zstd) zstd else void,
        .gzip => if (build_options.enable_zig_gzip) zig_gzip else if (build_options.enable_gzip) gzip else void,
        .snappy => if (build_options.enable_zig_snappy) zig_snappy else if (build_options.enable_snappy) snappy else void,
        .lz4_raw => if (build_options.enable_zig_lz4) zig_lz4 else if (build_options.enable_lz4) lz4 else void,
        .brotli => if (build_options.enable_zig_brotli) zig_brotli else if (build_options.enable_brotli) brotli else void,
        else => void,
    };
}

/// Compress data based on the codec
pub fn compress(
    allocator: std.mem.Allocator,
    data: []const u8,
    codec: format.CompressionCodec,
) CompressError![]u8 {
    switch (codec) {
        .uncompressed => return allocator.dupe(u8, data),
        inline .zstd, .gzip, .snappy, .lz4_raw, .brotli => |known| {
            const impl = Implementation(known);
            if (impl == void) return error.UnsupportedCompression;
            return impl.compress(allocator, data) catch |e| switch (e) {
                error.OutOfMemory => error.OutOfMemory,
                else => error.CompressionError,
            };
        },
        else => return error.UnsupportedCompression,
    }
}

/// Decompress data based on the codec. Data that holds more than `uncompressed_size`
/// bytes returns `error.DecompressionError`. The Zig codecs return data that holds fewer as it
/// is, because some files declare too much; the C codecs refuse it.
pub fn decompress(
    allocator: std.mem.Allocator,
    compressed: []const u8,
    codec: format.CompressionCodec,
    uncompressed_size: usize,
) DecompressError![]u8 {
    switch (codec) {
        .uncompressed => return allocator.dupe(u8, compressed),
        inline .zstd, .gzip, .snappy, .lz4_raw, .brotli => |known| {
            const impl = Implementation(known);
            if (impl == void) return error.UnsupportedCompression;
            return impl.decompress(allocator, compressed, uncompressed_size) catch |e| switch (e) {
                error.OutOfMemory => error.OutOfMemory,
                else => error.DecompressionError,
            };
        },
        else => return error.UnsupportedCompression,
    }
}

/// `decompress` for a page of a file. A codec that is not built is `error.DecompressionError`.
pub fn decompressPage(
    allocator: std.mem.Allocator,
    compressed: []const u8,
    codec: format.CompressionCodec,
    uncompressed_size: usize,
) error{ OutOfMemory, DecompressionError }![]u8 {
    return decompress(allocator, compressed, codec, uncompressed_size) catch |e| switch (e) {
        error.OutOfMemory => error.OutOfMemory,
        else => error.DecompressionError,
    };
}

/// Get a human-readable name for a codec
pub fn codecName(codec: format.CompressionCodec) []const u8 {
    return switch (codec) {
        .uncompressed => "UNCOMPRESSED",
        .snappy => "SNAPPY",
        .gzip => "GZIP",
        .lzo => "LZO",
        .brotli => "BROTLI",
        .lz4 => "LZ4",
        .zstd => "ZSTD",
        .lz4_raw => "LZ4_RAW",
    };
}
