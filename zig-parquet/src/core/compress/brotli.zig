//! Brotli compression/decompression for Parquet (pure Zig)
//!
//! Implements RFC 7932 Brotli compressed data format.
//! The compressor stores the data uncompressed, which every decoder reads; the decompressor
//! handles all features.
//! Reference: https://www.rfc-editor.org/rfc/rfc7932

const std = @import("std");
const test_util = @import("../test_util.zig");

pub const Error = error{
    CompressionError,
    DecompressionError,
    OutOfMemory,
    InvalidSize,
};


// =========================================================================
// Bit Writer (for encoder) — LSB-first
// =========================================================================

const BitWriter = struct {
    buf: *std.ArrayList(u8),
    allocator: std.mem.Allocator,
    container: u64 = 0,
    bit_pos: u6 = 0,

    fn writeBits(self: *BitWriter, bits: u32, nbits: u5) !void {
        if (nbits == 0) return;

        self.container |= @as(u64, @intCast(bits)) << @intCast(self.bit_pos);
        self.bit_pos += nbits;

        while (self.bit_pos >= 8) {
            const byte: u8 = @truncate(self.container);
            try self.buf.append(self.allocator, byte);
            self.container >>= 8;
            self.bit_pos -= 8;
        }
    }

    fn writeBitsWide(self: *BitWriter, bits: u64, nbits: u7) !void {
        // Write up to 64 bits, in chunks of at most 25
        var remaining = nbits;
        var val = bits;
        while (remaining > 0) {
            const chunk: u5 = if (remaining > 25) 25 else @intCast(remaining);
            try self.writeBits(@truncate(val), chunk);
            val >>= chunk;
            remaining -= chunk;
        }
    }

    fn byteAlign(self: *BitWriter) !void {
        if (self.bit_pos > 0) {
            const pad: u5 = @intCast(@as(u6, 8) - self.bit_pos);
            try self.writeBits(0, pad);
        }
    }

    fn flush(self: *BitWriter) !void {
        if (self.bit_pos > 0) {
            const byte: u8 = @truncate(self.container);
            try self.buf.append(self.allocator, byte);
            self.container = 0;
            self.bit_pos = 0;
        }
    }
};

// =========================================================================
// Bit Reader (for decoder) — LSB-first
// =========================================================================

const BitReader = struct {
    data: []const u8,
    pos: usize, // bit position

    fn init(data: []const u8) BitReader {
        return .{ .data = data, .pos = 0 };
    }

    fn bitsAvailable(self: *const BitReader) usize {
        return self.data.len * 8 -| self.pos;
    }

    fn readBits(self: *BitReader, n: u5) Error!u32 {
        if (n == 0) return 0;
        const result = try self.peekBits(n);
        self.pos += n;
        return result;
    }

    fn readBitsWide(self: *BitReader, n: u7) Error!u32 {
        if (n == 0) return 0;
        // For wider reads (up to 24 bits), do it in chunks
        if (n <= 25) {
            return self.readBitsUpTo25(n);
        }
        // For n > 25, read in two parts
        const low = try self.readBitsUpTo25(25);
        const high_bits: u5 = @intCast(n - 25);
        const high = try self.readBitsUpTo25(high_bits);
        return low | (high << 25);
    }

    fn readBitsUpTo25(self: *BitReader, n: anytype) Error!u32 {
        const nb: u5 = @intCast(n);
        if (nb == 0) return 0;
        if (self.pos + nb > self.data.len * 8) return error.DecompressionError;
        var result: u32 = 0;
        var i: u5 = 0;
        while (i < nb) : (i += 1) {
            const byte_idx = (self.pos + i) / 8;
            const bit_idx: u3 = @intCast((self.pos + i) % 8);
            if ((self.data[byte_idx] >> bit_idx) & 1 != 0) {
                result |= @as(u32, 1) << i;
            }
        }
        self.pos += nb;
        return result;
    }

    fn peekBits(self: *const BitReader, n: u5) Error!u32 {
        if (n == 0) return 0;
        if (self.pos + n > self.data.len * 8) return error.DecompressionError;
        var result: u32 = 0;
        var i: u5 = 0;
        while (i < n) : (i += 1) {
            const byte_idx = (self.pos + i) / 8;
            const bit_idx: u3 = @intCast((self.pos + i) % 8);
            if ((self.data[byte_idx] >> bit_idx) & 1 != 0) {
                result |= @as(u32, 1) << i;
            }
        }
        return result;
    }

    fn dropBits(self: *BitReader, n: u5) void {
        self.pos += n;
    }

    fn alignToByte(self: *BitReader) void {
        self.pos = (self.pos + 7) & ~@as(usize, 7);
    }

    fn readByte(self: *BitReader) Error!u8 {
        self.alignToByte();
        const byte_pos = self.pos / 8;
        if (byte_pos >= self.data.len) return error.DecompressionError;
        const b = self.data[byte_pos];
        self.pos += 8;
        return b;
    }

    fn readBytes(self: *BitReader, n: usize) Error![]const u8 {
        self.alignToByte();
        const byte_pos = self.pos / 8;
        if (byte_pos + n > self.data.len) return error.DecompressionError;
        const result = self.data[byte_pos .. byte_pos + n];
        self.pos += n * 8;
        return result;
    }
};

// =========================================================================
// Huffman Decoding Tables
// =========================================================================

const HuffmanEntry = struct {
    bits: u8,
    value: u16,
};

const PRIMARY_TABLE_BITS: u4 = 8;
const PRIMARY_TABLE_SIZE: usize = 1 << PRIMARY_TABLE_BITS;
const HuffmanTable = struct {
    entries: []HuffmanEntry,
    allocator: std.mem.Allocator,

    fn deinit(self: *HuffmanTable) void {
        self.allocator.free(self.entries);
    }

    fn lookup(self: *const HuffmanTable, reader: *BitReader) Error!u16 {
        // Peek up to 8 bits for primary table index
        const available = reader.bitsAvailable();
        const peek_bits: u5 = if (available >= PRIMARY_TABLE_BITS) PRIMARY_TABLE_BITS else @intCast(available);
        const primary_idx = try reader.peekBits(peek_bits);
        if (primary_idx >= self.entries.len) return error.DecompressionError;

        const entry = self.entries[primary_idx];

        if (entry.bits <= PRIMARY_TABLE_BITS) {
            if (entry.bits > peek_bits) return error.DecompressionError;
            reader.dropBits(@intCast(entry.bits));
            return entry.value;
        }

        // Secondary table lookup: entry.bits = secondary_table_bits + PRIMARY_TABLE_BITS,
        // entry.value = absolute offset to secondary table start.
        reader.dropBits(PRIMARY_TABLE_BITS);
        const secondary_table_bits: u5 = @intCast(entry.bits - PRIMARY_TABLE_BITS);
        // The last code of a stream can be shorter than the table is wide: bits past the end
        // read as 0, and the code itself must fit.
        const remaining_bits = reader.bitsAvailable();
        const secondary_idx = try reader.peekBits(@intCast(@min(secondary_table_bits, remaining_bits)));
        const table_offset = entry.value;
        const final_idx = table_offset + secondary_idx;
        if (final_idx >= self.entries.len) return error.DecompressionError;
        const secondary_entry = self.entries[final_idx];
        if (secondary_entry.bits > remaining_bits) return error.DecompressionError;
        // Drop only the actual code length's secondary bits, not the full table width
        reader.dropBits(@intCast(secondary_entry.bits));
        return secondary_entry.value;
    }
};

fn buildHuffmanTable(allocator: std.mem.Allocator, code_lengths: []const u8, alphabet_size: u16) Error!HuffmanTable {
    // Count code lengths
    var bl_count: [16]u16 = @splat(0);
    for (code_lengths) |cl| {
        if (cl > 15) return error.DecompressionError;
        bl_count[cl] += 1;
    }
    bl_count[0] = 0;

    // Compute next_code
    var next_code: [16]u32 = @splat(0);
    var code: u32 = 0;
    for (1..16) |bits| {
        code = (code + bl_count[bits - 1]) << 1;
        next_code[bits] = code;
    }

    // Determine max code length
    var max_bits: u8 = 0;
    for (code_lengths) |cl| {
        if (cl > max_bits) max_bits = cl;
    }
    if (max_bits == 0) {
        // All zero code lengths — single symbol tables
        const entries = allocator.alloc(HuffmanEntry, PRIMARY_TABLE_SIZE) catch return error.OutOfMemory;
        for (entries) |*e| {
            e.* = .{ .bits = 0, .value = 0 };
        }
        return .{ .entries = entries, .allocator = allocator };
    }

    // Count non-zero code lengths
    var num_nonzero: u16 = 0;
    var single_sym: u16 = 0;
    for (code_lengths, 0..) |cl, sym| {
        if (cl > 0) {
            num_nonzero += 1;
            single_sym = @intCast(sym);
        }
    }

    if (num_nonzero == 1) {
        // Single symbol — fill entire table with it, consuming 0 bits
        const entries = allocator.alloc(HuffmanEntry, PRIMARY_TABLE_SIZE) catch return error.OutOfMemory;
        for (entries) |*e| {
            e.* = .{ .bits = 0, .value = single_sym };
        }
        return .{ .entries = entries, .allocator = allocator };
    }

    // Compute per-primary-key secondary table bit widths
    var secondary_table_bits: [PRIMARY_TABLE_SIZE]u8 = @splat(0);
    var table_size: usize = PRIMARY_TABLE_SIZE;
    if (max_bits > PRIMARY_TABLE_BITS) {
        var temp_codes: [16]u32 = next_code;
        for (code_lengths) |cl| {
            if (cl > PRIMARY_TABLE_BITS) {
                const c2 = temp_codes[cl];
                temp_codes[cl] += 1;
                const reversed = reverseBits(c2, cl);
                const primary = reversed & (PRIMARY_TABLE_SIZE - 1);
                const sec_bits: u8 = @intCast(cl - PRIMARY_TABLE_BITS);
                if (sec_bits > secondary_table_bits[primary]) {
                    secondary_table_bits[primary] = sec_bits;
                }
            }
        }
        for (secondary_table_bits) |sb| {
            if (sb > 0) table_size += @as(usize, 1) << @intCast(sb);
        }
    }

    const entries = allocator.alloc(HuffmanEntry, table_size) catch return error.OutOfMemory;
    errdefer allocator.free(entries);
    for (entries) |*e| {
        e.* = .{ .bits = 0, .value = 0 };
    }

    // Build secondary table offset map
    var secondary_offsets: [PRIMARY_TABLE_SIZE]u16 = @splat(0);
    if (max_bits > PRIMARY_TABLE_BITS) {
        var offset: u16 = @intCast(PRIMARY_TABLE_SIZE);
        for (0..PRIMARY_TABLE_SIZE) |i| {
            secondary_offsets[i] = offset;
            if (secondary_table_bits[i] > 0) {
                offset += @as(u16, 1) << @intCast(secondary_table_bits[i]);
            }
        }
    }

    // Determine effective table bits (reduced if max_bits < PRIMARY_TABLE_BITS)
    const effective_table_bits: u8 = @intCast(@min(max_bits, PRIMARY_TABLE_BITS));
    const effective_table_size: usize = @as(usize, 1) << @intCast(effective_table_bits);

    // Fill primary table entries
    for (code_lengths, 0..) |cl, sym| {
        if (cl == 0) continue;
        const c2 = next_code[cl];
        next_code[cl] += 1;
        const reversed = reverseBits(c2, cl);

        if (cl <= PRIMARY_TABLE_BITS) {
            // Fill all aliased entries in the effective table
            const step = @as(usize, 1) << @intCast(cl);
            var idx: usize = reversed;
            while (idx < effective_table_size) : (idx += step) {
                entries[idx] = .{ .bits = @intCast(cl), .value = @intCast(sym) };
            }
        } else {
            // Secondary table entry
            const primary = reversed & (PRIMARY_TABLE_SIZE - 1);
            const stb = secondary_table_bits[primary];
            // Primary entry: bits = secondary table width + PRIMARY_TABLE_BITS,
            // value = absolute offset to secondary table start
            entries[primary] = .{ .bits = @intCast(stb + PRIMARY_TABLE_BITS), .value = secondary_offsets[primary] };

            // Replicate this symbol across the secondary table
            const sym_sec_bits: u8 = @intCast(cl - PRIMARY_TABLE_BITS);
            const secondary_idx = reversed >> PRIMARY_TABLE_BITS;
            const step = @as(usize, 1) << @intCast(sym_sec_bits);
            const base = secondary_offsets[primary];
            const sec_table_size = @as(usize, 1) << @intCast(stb);
            var idx: usize = secondary_idx;
            while (idx < sec_table_size) : (idx += step) {
                const final_idx = base + idx;
                if (final_idx < entries.len) {
                    entries[final_idx] = .{ .bits = @intCast(sym_sec_bits), .value = @intCast(sym) };
                }
            }
        }
    }

    // Replicate reduced table to fill the full PRIMARY_TABLE_SIZE
    if (effective_table_size < PRIMARY_TABLE_SIZE) {
        var size = effective_table_size;
        while (size < PRIMARY_TABLE_SIZE) {
            @memcpy(entries[size..][0..size], entries[0..size]);
            size <<= 1;
        }
    }

    _ = alphabet_size;

    return .{ .entries = entries, .allocator = allocator };
}

fn reverseBits(val: u32, nbits: anytype) usize {
    const n: u5 = @intCast(nbits);
    var result: usize = 0;
    var v = val;
    for (0..n) |_| {
        result = (result << 1) | @as(usize, v & 1);
        v >>= 1;
    }
    return result;
}

fn buildSimpleHuffmanTable(allocator: std.mem.Allocator, symbols: []const u16, nsym: u8) Error!HuffmanTable {
    const entries = allocator.alloc(HuffmanEntry, PRIMARY_TABLE_SIZE) catch return error.OutOfMemory;
    errdefer allocator.free(entries);
    for (entries) |*e| {
        e.* = .{ .bits = 0, .value = 0 };
    }

    switch (nsym) {
        1 => {
            for (entries) |*e| {
                e.* = .{ .bits = 0, .value = symbols[0] };
            }
        },
        2 => {
            // 1-bit code: smaller symbol gets bit 0, larger gets bit 1 (matching C)
            const s0 = if (symbols[0] < symbols[1]) symbols[0] else symbols[1];
            const s1 = if (symbols[0] < symbols[1]) symbols[1] else symbols[0];
            var i: usize = 0;
            while (i < PRIMARY_TABLE_SIZE) : (i += 1) {
                if (i & 1 == 0) {
                    entries[i] = .{ .bits = 1, .value = s0 };
                } else {
                    entries[i] = .{ .bits = 1, .value = s1 };
                }
            }
        },
        3 => {
            // symbols[0] has 1-bit code, symbols[1] and symbols[2] have 2-bit codes
            // Sort symbols[1] and symbols[2] so smaller gets first 2-bit code (matching C)
            const s1 = if (symbols[1] < symbols[2]) symbols[1] else symbols[2];
            const s2 = if (symbols[1] < symbols[2]) symbols[2] else symbols[1];
            var i: usize = 0;
            while (i < PRIMARY_TABLE_SIZE) : (i += 1) {
                if (i & 1 == 0) {
                    entries[i] = .{ .bits = 1, .value = symbols[0] };
                } else if (i & 3 == 1) {
                    entries[i] = .{ .bits = 2, .value = s1 };
                } else {
                    entries[i] = .{ .bits = 2, .value = s2 };
                }
            }
        },
        4 => {
            // 4 symbols, all 2-bit codes (tree_select=0)
            // Canonical codes: 00→sym[0], 01→sym[1], 10→sym[2], 11→sym[3]
            // LSB-first reversed: 00→sym[0], 10→sym[1], 01→sym[2], 11→sym[3]
            // So table indices: 0→sym[0], 1→sym[2], 2→sym[1], 3→sym[3]
            var i: usize = 0;
            while (i < PRIMARY_TABLE_SIZE) : (i += 1) {
                const idx2 = i & 3;
                const sym_idx: usize = switch (idx2) {
                    0 => 0,
                    1 => 2,
                    2 => 1,
                    3 => 3,
                    else => unreachable,
                };
                entries[i] = .{ .bits = 2, .value = symbols[sym_idx] };
            }
        },
        else => return error.DecompressionError,
    }

    return .{ .entries = entries, .allocator = allocator };
}

// =========================================================================
// Context Lookup Table (RFC 7932 Section 7.1)
// =========================================================================

// Context modes
const CONTEXT_LSB6: u2 = 0;
const CONTEXT_MSB6: u2 = 1;
const CONTEXT_UTF8: u2 = 2;
const CONTEXT_SIGNED: u2 = 3;

// Context lookup table — exact copy of _kBrotliContextLookupTable from the C reference.
// 4 modes x 512 entries (256 for p1, 256 for p2). Context ID = table[mode*512 + p1] | table[mode*512 + 256 + p2].
const kContextLookup = [2048]u8{
    // CONTEXT_LSB6, p1 part
     0,  1,  2,  3,  4,  5,  6,  7,  8,  9, 10, 11, 12, 13, 14, 15,
    16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31,
    32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47,
    48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63,
     0,  1,  2,  3,  4,  5,  6,  7,  8,  9, 10, 11, 12, 13, 14, 15,
    16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31,
    32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47,
    48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63,
     0,  1,  2,  3,  4,  5,  6,  7,  8,  9, 10, 11, 12, 13, 14, 15,
    16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31,
    32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47,
    48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63,
     0,  1,  2,  3,  4,  5,  6,  7,  8,  9, 10, 11, 12, 13, 14, 15,
    16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31,
    32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47,
    48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63,
    // CONTEXT_LSB6, p2 part (all zeros)
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    // CONTEXT_MSB6, p1 part
     0,  0,  0,  0,  1,  1,  1,  1,  2,  2,  2,  2,  3,  3,  3,  3,
     4,  4,  4,  4,  5,  5,  5,  5,  6,  6,  6,  6,  7,  7,  7,  7,
     8,  8,  8,  8,  9,  9,  9,  9, 10, 10, 10, 10, 11, 11, 11, 11,
    12, 12, 12, 12, 13, 13, 13, 13, 14, 14, 14, 14, 15, 15, 15, 15,
    16, 16, 16, 16, 17, 17, 17, 17, 18, 18, 18, 18, 19, 19, 19, 19,
    20, 20, 20, 20, 21, 21, 21, 21, 22, 22, 22, 22, 23, 23, 23, 23,
    24, 24, 24, 24, 25, 25, 25, 25, 26, 26, 26, 26, 27, 27, 27, 27,
    28, 28, 28, 28, 29, 29, 29, 29, 30, 30, 30, 30, 31, 31, 31, 31,
    32, 32, 32, 32, 33, 33, 33, 33, 34, 34, 34, 34, 35, 35, 35, 35,
    36, 36, 36, 36, 37, 37, 37, 37, 38, 38, 38, 38, 39, 39, 39, 39,
    40, 40, 40, 40, 41, 41, 41, 41, 42, 42, 42, 42, 43, 43, 43, 43,
    44, 44, 44, 44, 45, 45, 45, 45, 46, 46, 46, 46, 47, 47, 47, 47,
    48, 48, 48, 48, 49, 49, 49, 49, 50, 50, 50, 50, 51, 51, 51, 51,
    52, 52, 52, 52, 53, 53, 53, 53, 54, 54, 54, 54, 55, 55, 55, 55,
    56, 56, 56, 56, 57, 57, 57, 57, 58, 58, 58, 58, 59, 59, 59, 59,
    60, 60, 60, 60, 61, 61, 61, 61, 62, 62, 62, 62, 63, 63, 63, 63,
    // CONTEXT_MSB6, p2 part (all zeros)
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    // CONTEXT_UTF8, p1 part
     0,  0,  0,  0,  0,  0,  0,  0,  0,  4,  4,  0,  0,  4,  0,  0,
     0,  0,  0,  0,  0,  0,  0,  0,  0,  0,  0,  0,  0,  0,  0,  0,
     8, 12, 16, 12, 12, 20, 12, 16, 24, 28, 12, 12, 32, 12, 36, 12,
    44, 44, 44, 44, 44, 44, 44, 44, 44, 44, 32, 32, 24, 40, 28, 12,
    12, 48, 52, 52, 52, 48, 52, 52, 52, 48, 52, 52, 52, 52, 52, 48,
    52, 52, 52, 52, 52, 48, 52, 52, 52, 52, 52, 24, 12, 28, 12, 12,
    12, 56, 60, 60, 60, 56, 60, 60, 60, 56, 60, 60, 60, 60, 60, 56,
    60, 60, 60, 60, 60, 56, 60, 60, 60, 60, 60, 24, 12, 28, 12,  0,
    // UTF8 continuation byte range
    0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1,
    0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1,
    0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1,
    0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1,
    // UTF8 lead byte range
    2, 3, 2, 3, 2, 3, 2, 3, 2, 3, 2, 3, 2, 3, 2, 3,
    2, 3, 2, 3, 2, 3, 2, 3, 2, 3, 2, 3, 2, 3, 2, 3,
    2, 3, 2, 3, 2, 3, 2, 3, 2, 3, 2, 3, 2, 3, 2, 3,
    2, 3, 2, 3, 2, 3, 2, 3, 2, 3, 2, 3, 2, 3, 2, 3,
    // CONTEXT_UTF8, p2 part
    // ASCII range
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
    2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 1, 1, 1, 1, 1, 1,
    1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2,
    2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 1, 1, 1, 1, 1,
    1, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3,
    3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 1, 1, 1, 1, 0,
    // UTF8 continuation byte range
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    // UTF8 lead byte range
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2,
    2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2,
    // CONTEXT_SIGNED, p1 part
     0, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8,
    16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16,
    16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16,
    16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16,
    24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24,
    24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24,
    24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24,
    24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24,
    32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32,
    32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32,
    32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32,
    32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32, 32,
    40, 40, 40, 40, 40, 40, 40, 40, 40, 40, 40, 40, 40, 40, 40, 40,
    40, 40, 40, 40, 40, 40, 40, 40, 40, 40, 40, 40, 40, 40, 40, 40,
    40, 40, 40, 40, 40, 40, 40, 40, 40, 40, 40, 40, 40, 40, 40, 40,
    48, 48, 48, 48, 48, 48, 48, 48, 48, 48, 48, 48, 48, 48, 48, 56,
    // CONTEXT_SIGNED, p2 part
    0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
    2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2,
    2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2,
    2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2,
    3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3,
    3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3,
    3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3,
    3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3,
    4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4,
    4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4,
    4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4,
    4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4,
    5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5,
    5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5,
    5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5,
    6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 7,
};

fn getContextId(mode: u2, p1: u8, p2: u8) u8 {
    const base: usize = @as(usize, mode) * 512;
    const v1 = kContextLookup[base + p1];
    const v2 = kContextLookup[base + 256 + p2];
    return v1 | v2;
}

// =========================================================================
// Command Lookup Table (comptime)
// =========================================================================

const CmdLutElement = struct {
    insert_len_extra_bits: u8,
    copy_len_extra_bits: u8,
    distance_code: i8,
    context: u8,
    insert_len_offset: u16,
    copy_len_offset: u16,
};

const kInsertLengthExtraBits = [24]u8{ 0, 0, 0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 7, 8, 9, 10, 12, 14, 24 };
const kCopyLengthExtraBits = [24]u8{ 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 7, 8, 9, 10, 24 };

const kInsertLengthOffsets = blk: {
    var offsets: [24]u16 = undefined;
    offsets[0] = 0;
    for (1..24) |i| {
        offsets[i] = offsets[i - 1] + (@as(u16, 1) << @intCast(kInsertLengthExtraBits[i - 1]));
    }
    break :blk offsets;
};

const kCopyLengthOffsets = blk: {
    var offsets: [24]u16 = undefined;
    offsets[0] = 2;
    for (1..24) |i| {
        offsets[i] = offsets[i - 1] + (@as(u16, 1) << @intCast(kCopyLengthExtraBits[i - 1]));
    }
    break :blk offsets;
};

const kCellPos = [11]u8{ 0, 1, 0, 1, 8, 9, 2, 16, 10, 17, 18 };

const kCmdLut: [704]CmdLutElement = blk: {
    var lut: [704]CmdLutElement = undefined;
    for (0..704) |symbol| {
        const cell_idx = symbol >> 6;
        const cell_pos = kCellPos[cell_idx];
        const copy_code: u8 = ((@as(u8, cell_pos) << 3) & 0x18) | @as(u8, @intCast(symbol & 7));
        const insert_code: u8 = (@as(u8, cell_pos) & 0x18) | @as(u8, @intCast((symbol >> 3) & 7));
        lut[symbol] = .{
            .insert_len_extra_bits = kInsertLengthExtraBits[insert_code],
            .copy_len_extra_bits = kCopyLengthExtraBits[copy_code],
            .distance_code = if (cell_idx >= 2) -1 else 0,
            .context = if (kCopyLengthOffsets[copy_code] > 4) 3 else @intCast(kCopyLengthOffsets[copy_code] - 2),
            .insert_len_offset = kInsertLengthOffsets[insert_code],
            .copy_len_offset = kCopyLengthOffsets[copy_code],
        };
    }
    break :blk lut;
};

// =========================================================================
// Block Length Prefix Code
// =========================================================================

const BlockLengthPrefixEntry = struct {
    offset: u32,
    nbits: u8,
};

const kBlockLengthPrefixCode = [26]BlockLengthPrefixEntry{
    .{ .offset = 1, .nbits = 2 },     .{ .offset = 5, .nbits = 2 },     .{ .offset = 9, .nbits = 2 },
    .{ .offset = 13, .nbits = 2 },    .{ .offset = 17, .nbits = 3 },    .{ .offset = 25, .nbits = 3 },
    .{ .offset = 33, .nbits = 3 },    .{ .offset = 41, .nbits = 3 },    .{ .offset = 49, .nbits = 4 },
    .{ .offset = 65, .nbits = 4 },    .{ .offset = 81, .nbits = 4 },    .{ .offset = 97, .nbits = 4 },
    .{ .offset = 113, .nbits = 5 },   .{ .offset = 145, .nbits = 5 },   .{ .offset = 177, .nbits = 5 },
    .{ .offset = 209, .nbits = 5 },   .{ .offset = 241, .nbits = 6 },   .{ .offset = 305, .nbits = 6 },
    .{ .offset = 369, .nbits = 7 },   .{ .offset = 497, .nbits = 8 },   .{ .offset = 753, .nbits = 9 },
    .{ .offset = 1265, .nbits = 10 }, .{ .offset = 2289, .nbits = 11 }, .{ .offset = 4337, .nbits = 12 },
    .{ .offset = 8433, .nbits = 13 }, .{ .offset = 16625, .nbits = 24 },
};

fn readBlockLength(reader: *BitReader, table: *const HuffmanTable) Error!u32 {
    const code = try table.lookup(reader);
    if (code >= 26) return error.DecompressionError;
    const entry = kBlockLengthPrefixCode[code];
    if (entry.nbits == 0) return entry.offset;
    const extra = try reader.readBitsWide(@intCast(entry.nbits));
    return entry.offset + extra;
}

// =========================================================================
// Distance Short Codes
// =========================================================================

// Distance short code lookup table, matching C TakeDistanceFromRingBuffer.
// For codes 0-3: index into dist_rb relative to dist_rb_idx.
// For codes 4-15: index_delta and value delta packed from C's 0x605142 magic.
// These are computed at comptime to match the C reference exactly.
const DistShortCode = struct { index_offset: i8, delta: i8 };
const dist_short_codes: [16]DistShortCode = blk: {
    var codes: [16]DistShortCode = undefined;
    // Codes 0-3: access dist_rb[(dist_rb_idx + offset) & 3] with offset derived from C
    // Code 0: offset = 3 (last distance)
    // Code 1: offset = 2 (second-to-last)
    // Code 2: offset = 1 (third-to-last)
    // Code 3: offset = 0 (fourth-to-last)
    codes[0] = .{ .index_offset = 3, .delta = 0 };
    codes[1] = .{ .index_offset = 2, .delta = 0 };
    codes[2] = .{ .index_offset = 1, .delta = 0 };
    codes[3] = .{ .index_offset = 0, .delta = 0 };
    // Codes 4-9: index_delta=3, delta from 0x605142 nibbles
    // C: base = code - 4, delta = ((0x605142 >> (4*base)) & 0xF) - 3
    for (4..10) |c| {
        const base = c - 4;
        const nibble: i8 = @intCast((0x605142 >> @intCast(4 * base)) & 0xF);
        codes[c] = .{ .index_offset = 3, .delta = nibble - 3 };
    }
    // Codes 10-15: index_delta=2, delta from 0x605142 nibbles
    // C: base = code - 10, delta = ((0x605142 >> (4*base)) & 0xF) - 3
    for (10..16) |c| {
        const base = c - 10;
        const nibble: i8 = @intCast((0x605142 >> @intCast(4 * base)) & 0xF);
        codes[c] = .{ .index_offset = 2, .delta = nibble - 3 };
    }
    break :blk codes;
};

// =========================================================================
// Static Dictionary
// =========================================================================

const brotli_dictionary = @embedFile("brotli_dictionary.bin");

const kSizeBitsByLength = [32]u8{
    0, 0, 0, 0, 10, 10, 11, 11, 10, 10, 10, 10, 10, 9, 9, 8,
    7, 7, 8,  7, 7,  6,  6,  5,  5,  0,  0,  0,  0, 0, 0, 0,
};

comptime {
    // The words of each length lie one after the other in the dictionary.
    for (0..31) |len| {
        const words: u32 = if (kSizeBitsByLength[len] == 0) 0 else 1 << kSizeBitsByLength[len];
        std.debug.assert(kOffsetsByLength[len + 1] - kOffsetsByLength[len] == words * len);
    }
}

const kOffsetsByLength = [32]u32{
    0,     0,     0,     0,     0,     4096,  9216,  21504,
    35840, 44032, 53248, 63488, 74752, 87040, 93696, 100864,
    104704, 106752, 108928, 113536, 115968, 118528, 119872, 121280,
    122016, 122784, 122784, 122784, 122784, 122784, 122784, 122784,
};

// =========================================================================
// Transforms
// =========================================================================

const TRANSFORM_IDENTITY: u8 = 0;
const TRANSFORM_OMIT_LAST_1: u8 = 1;
const TRANSFORM_OMIT_LAST_2: u8 = 2;
const TRANSFORM_OMIT_LAST_3: u8 = 3;
const TRANSFORM_OMIT_LAST_4: u8 = 4;
const TRANSFORM_OMIT_LAST_5: u8 = 5;
const TRANSFORM_OMIT_LAST_6: u8 = 6;
const TRANSFORM_OMIT_LAST_7: u8 = 7;
const TRANSFORM_OMIT_LAST_8: u8 = 8;
const TRANSFORM_OMIT_LAST_9: u8 = 9;
const TRANSFORM_UPPERCASE_FIRST: u8 = 10;
const TRANSFORM_UPPERCASE_ALL: u8 = 11;
const TRANSFORM_OMIT_FIRST_1: u8 = 12;
const TRANSFORM_OMIT_FIRST_2: u8 = 13;
const TRANSFORM_OMIT_FIRST_3: u8 = 14;
const TRANSFORM_OMIT_FIRST_4: u8 = 15;
const TRANSFORM_OMIT_FIRST_5: u8 = 16;
const TRANSFORM_OMIT_FIRST_6: u8 = 17;
const TRANSFORM_OMIT_FIRST_7: u8 = 18;
const TRANSFORM_OMIT_FIRST_8: u8 = 19;
const TRANSFORM_OMIT_FIRST_9: u8 = 20;

const NUM_TRANSFORMS: usize = 121;

const kTransformsData = [NUM_TRANSFORMS * 3]u8{
    49, 0,  49, 49, 0,  0,  0,  0,  0,  49, 12, 49, 49, 10, 0,
    49, 0,  47, 0,  0,  49, 4,  0,  0,  49, 0,  3,  49, 10, 49,
    49, 0,  6,  49, 13, 49, 49, 1,  49, 1,  0,  0,  49, 0,  1,
    0,  10, 0,  49, 0,  7,  49, 0,  9,  48, 0,  0,  49, 0,  8,
    49, 0,  5,  49, 0,  10, 49, 0,  11, 49, 3,  49, 49, 0,  13,
    49, 0,  14, 49, 14, 49, 49, 2,  49, 49, 0,  15, 49, 0,  16,
    0,  10, 49, 49, 0,  12, 5,  0,  49, 0,  0,  1,  49, 15, 49,
    49, 0,  18, 49, 0,  17, 49, 0,  19, 49, 0,  20, 49, 16, 49,
    49, 17, 49, 47, 0,  49, 49, 4,  49, 49, 0,  22, 49, 11, 49,
    49, 0,  23, 49, 0,  24, 49, 0,  25, 49, 7,  49, 49, 1,  26,
    49, 0,  27, 49, 0,  28, 0,  0,  12, 49, 0,  29, 49, 20, 49,
    49, 18, 49, 49, 6,  49, 49, 0,  21, 49, 10, 1,  49, 8,  49,
    49, 0,  31, 49, 0,  32, 47, 0,  3,  49, 5,  49, 49, 9,  49,
    0,  10, 1,  49, 10, 8,  5,  0,  21, 49, 11, 0,  49, 10, 10,
    49, 0,  30, 0,  0,  5,  35, 0,  49, 47, 0,  2,  49, 10, 17,
    49, 0,  36, 49, 0,  33, 5,  0,  0,  49, 10, 21, 49, 10, 5,
    49, 0,  37, 0,  0,  30, 49, 0,  38, 0,  11, 0,  49, 0,  39,
    0,  11, 49, 49, 0,  34, 49, 11, 8,  49, 10, 12, 0,  0,  21,
    49, 0,  40, 0,  10, 12, 49, 0,  41, 49, 0,  42, 49, 11, 17,
    49, 0,  43, 0,  10, 5,  49, 11, 10, 0,  0,  34, 49, 10, 33,
    49, 0,  44, 49, 11, 5,  45, 0,  49, 0,  0,  33, 49, 10, 30,
    49, 11, 30, 49, 0,  46, 49, 11, 1,  49, 10, 34, 0,  10, 33,
    0,  11, 30, 0,  11, 1,  49, 11, 33, 49, 11, 21, 49, 11, 12,
    0,  11, 5,  49, 11, 34, 0,  11, 12, 0,  10, 30, 0,  11, 34,
    0,  10, 34,
};

// Prefix/suffix string table (length-prefixed format)
const kPrefixSuffix = "\x01 \x02, \x10 of the \x04 of \x02s \x01.\x05 and \x04 in \x01\"\x04 to \x02\">\x01\n\x02. \x01]\x05 for \x03 a \x06 that \x01\'\x06 with \x06 from \x04 by \x01(\x06. The \x04 on \x04 as \x04 is \x04ing \x02\n\t\x01:\x03ed \x02=\"\x04 at \x03ly \x01,\x02=\'\x05.com/\x07. This \x05 not \x03er \x03al \x04ful \x04ive \x05less \x04est \x04ize \x02\xc2\xa0\x04ous \x05 the \x02e \x00";

const kPrefixSuffixMap = [50]u8{
    0x00, 0x02, 0x05, 0x0E, 0x13, 0x16, 0x18, 0x1E, 0x23, 0x25,
    0x2A, 0x2D, 0x2F, 0x32, 0x34, 0x3A, 0x3E, 0x45, 0x47, 0x4E,
    0x55, 0x5A, 0x5C, 0x63, 0x68, 0x6D, 0x72, 0x77, 0x7A, 0x7C,
    0x80, 0x83, 0x88, 0x8C, 0x8E, 0x91, 0x97, 0x9F, 0xA5, 0xA9,
    0xAD, 0xB2, 0xB7, 0xBD, 0xC2, 0xC7, 0xCA, 0xCF, 0xD5, 0xD8,
};

fn getPrefixSuffixStr(idx: u8) []const u8 {
    if (idx >= kPrefixSuffixMap.len) return "";
    const offset = kPrefixSuffixMap[idx];
    if (offset >= kPrefixSuffix.len) return "";
    const len = kPrefixSuffix[offset];
    if (offset + 1 + len > kPrefixSuffix.len) return "";
    return kPrefixSuffix[offset + 1 ..][0..len];
}

/// Changes the case of the UTF-8 character at the start of `text` as RFC 7932 section 8 does,
/// which is a change of one bit pattern, not of the Unicode case. Returns the character's length.
fn toUpperCase(text: []u8) usize {
    if (text.len == 0) return 1;
    if (text[0] < 0xC0) {
        if (text[0] >= 'a' and text[0] <= 'z') text[0] ^= 32;
        return 1;
    }
    if (text[0] < 0xE0) {
        if (text.len > 1) text[1] ^= 32;
        return 2;
    }
    if (text.len > 2) text[2] ^= 5;
    return 3;
}

/// Writes the transformed word to `output` and returns its length. The longest prefix, word and
/// suffix take less than 64 bytes.
fn applyTransform(
    word: []const u8,
    transform_idx: usize,
    output: *[256]u8,
) usize {
    if (transform_idx >= NUM_TRANSFORMS) return 0;

    const prefix_id = kTransformsData[transform_idx * 3];
    const transform_type = kTransformsData[transform_idx * 3 + 1];
    const suffix_id = kTransformsData[transform_idx * 3 + 2];

    const prefix = getPrefixSuffixStr(prefix_id);
    const suffix = getPrefixSuffixStr(suffix_id);

    var pos: usize = 0;

    // Write prefix
    @memcpy(output[pos..][0..prefix.len], prefix);
    pos += prefix.len;

    // Determine word slice after omit operations
    var word_start: usize = 0;
    var word_end: usize = word.len;

    if (transform_type >= TRANSFORM_OMIT_LAST_1 and transform_type <= TRANSFORM_OMIT_LAST_9) {
        const omit = transform_type - TRANSFORM_OMIT_LAST_1 + 1;
        if (word.len > omit) {
            word_end = word.len - omit;
        } else {
            word_end = 0;
        }
    } else if (transform_type >= TRANSFORM_OMIT_FIRST_1 and transform_type <= TRANSFORM_OMIT_FIRST_9) {
        const omit = transform_type - TRANSFORM_OMIT_FIRST_1 + 1;
        if (omit < word.len) {
            word_start = omit;
        } else {
            word_start = word.len;
        }
    }

    // Write word
    const written = output[pos..][0 .. word_end - word_start];
    @memcpy(written, word[word_start..word_end]);
    pos += written.len;
    if (transform_type == TRANSFORM_UPPERCASE_FIRST) {
        _ = toUpperCase(written);
    } else if (transform_type == TRANSFORM_UPPERCASE_ALL) {
        var i: usize = 0;
        while (i < written.len) i += toUpperCase(written[i..]);
    }

    // Write suffix
    @memcpy(output[pos..][0..suffix.len], suffix);
    pos += suffix.len;

    return pos;
}

// =========================================================================
// Context Map Decoding
// =========================================================================

fn decodeVarLenUint8(reader: *BitReader) Error!u32 {
    const bit = try reader.readBits(1);
    if (bit == 0) return 0;
    const n = try reader.readBits(3);
    if (n == 0) return 1;
    const nbits: u5 = @intCast(n);
    const val = try reader.readBits(nbits);
    return (@as(u32, 1) << nbits) + val;
}

fn decodeContextMap(allocator: std.mem.Allocator, reader: *BitReader, context_map_size: usize, num_htrees_out: *u32) Error![]u8 {
    const num_htrees = (try decodeVarLenUint8(reader)) + 1;
    num_htrees_out.* = num_htrees;

    const context_map = allocator.alloc(u8, context_map_size) catch return error.OutOfMemory;
    errdefer allocator.free(context_map);

    if (num_htrees == 1) {
        @memset(context_map, 0);
        return context_map;
    }

    const use_rle = try reader.readBits(1);
    var max_rle_prefix: u32 = 0;
    if (use_rle != 0) {
        max_rle_prefix = (try reader.readBits(4)) + 1;
    }

    const alphabet_size: u16 = @intCast(num_htrees + max_rle_prefix);
    var table = try readHuffmanCode(allocator, reader, alphabet_size);
    defer table.deinit();

    var i: usize = 0;
    while (i < context_map_size) {
        const code = try table.lookup(reader);
        if (code == 0) {
            context_map[i] = 0;
            i += 1;
        } else if (code <= max_rle_prefix) {
            // RLE of zeros: base is (1 << code), plus `code` extra bits
            const rle_bits: u5 = @intCast(code);
            const rle_extra = try reader.readBits(rle_bits);
            const rle_len = (@as(u32, 1) << rle_bits) + rle_extra;
            var j: u32 = 0;
            while (j < rle_len and i < context_map_size) : (j += 1) {
                context_map[i] = 0;
                i += 1;
            }
        } else {
            const htree_val = code - max_rle_prefix;
            if (htree_val > std.math.maxInt(u8)) return error.DecompressionError;
            context_map[i] = @intCast(htree_val);
            i += 1;
        }
    }

    // Inverse move-to-front
    const imtf_bit = try reader.readBits(1);
    if (imtf_bit != 0) {
        inverseMoveToFront(context_map);
    }

    return context_map;
}

fn inverseMoveToFront(context_map: []u8) void {
    var mtf: [256]u8 = undefined;
    for (0..256) |i| {
        mtf[i] = @intCast(i);
    }
    for (context_map) |*v| {
        const idx = v.*;
        const val = mtf[idx];
        v.* = val;
        // Move val to front
        var j: usize = idx;
        while (j > 0) : (j -= 1) {
            mtf[j] = mtf[j - 1];
        }
        mtf[0] = val;
    }
}

// =========================================================================
// Huffman Code Reading
// =========================================================================

const kCodeLengthCodeOrder = [18]u8{ 1, 2, 3, 4, 0, 5, 17, 6, 16, 7, 8, 9, 10, 11, 12, 13, 14, 15 };

fn readHuffmanCode(allocator: std.mem.Allocator, reader: *BitReader, alphabet_size: u16) Error!HuffmanTable {
    const simple = try reader.readBits(2);
    if (simple == 1) {
        // Simple prefix code
        const nsym_minus1 = try reader.readBits(2);
        const nsym: u8 = @intCast(nsym_minus1 + 1);
        var symbols: [4]u16 = @splat(0);

        // Number of bits per symbol: Log2Floor(alphabet_size - 1), matching C reference
        // C's Log2Floor counts right-shifts until 0, i.e. ceil(log2(x+1)) = number of bits needed
        const sym_bits: u5 = blk: {
            var n: u16 = alphabet_size - 1;
            var bits: u5 = 0;
            while (n != 0) : (n >>= 1) {
                bits += 1;
            }
            break :blk bits;
        };

        for (0..nsym) |i| {
            if (sym_bits <= 25) {
                symbols[i] = @intCast(try reader.readBits(@intCast(sym_bits)));
            } else {
                symbols[i] = @intCast(try reader.readBitsWide(@intCast(sym_bits)));
            }
            // `sym_bits` bits can hold values past the alphabet.
            if (symbols[i] >= alphabet_size) return error.DecompressionError;
        }

        if (nsym == 4) {
            // Read tree-select bit
            const tree_select = try reader.readBits(1);
            if (tree_select != 0) {
                // Shape 1,2,3,3: only sort the two 3-bit symbols (indices 2,3).
                // Symbols 0 and 1 keep their stream order (matching C case 4).
                if (symbols[2] > symbols[3]) {
                    const tmp = symbols[2];
                    symbols[2] = symbols[3];
                    symbols[3] = tmp;
                }
                return buildSimple4SymbolHuffmanTableDeep(allocator, &symbols);
            }
            // Shape 2,2,2,2: full sort all 4 symbols (matching C case 3)
            if (symbols[0] > symbols[1]) {
                const tmp = symbols[0];
                symbols[0] = symbols[1];
                symbols[1] = tmp;
            }
            if (symbols[2] > symbols[3]) {
                const tmp = symbols[2];
                symbols[2] = symbols[3];
                symbols[3] = tmp;
            }
            if (symbols[0] > symbols[2]) {
                const tmp = symbols[0];
                symbols[0] = symbols[2];
                symbols[2] = tmp;
            }
            if (symbols[1] > symbols[3]) {
                const tmp = symbols[1];
                symbols[1] = symbols[3];
                symbols[3] = tmp;
            }
            if (symbols[1] > symbols[2]) {
                const tmp = symbols[1];
                symbols[1] = symbols[2];
                symbols[2] = tmp;
            }
        }

        return buildSimpleHuffmanTable(allocator, &symbols, nsym);
    } else {
        // Complex prefix code — `simple` value (0, 2, or 3) is the HSKIP
        return readComplexHuffmanCodeWithSkip(allocator, reader, alphabet_size, simple);
    }
}

fn buildSimple4SymbolHuffmanTableDeep(allocator: std.mem.Allocator, symbols: *const [4]u16) Error!HuffmanTable {
    // Tree shape: symbol[0]=1bit, symbol[1]=2bits, symbol[2]=3bits, symbol[3]=3bits
    const entries = allocator.alloc(HuffmanEntry, PRIMARY_TABLE_SIZE) catch return error.OutOfMemory;
    errdefer allocator.free(entries);

    var i: usize = 0;
    while (i < PRIMARY_TABLE_SIZE) : (i += 1) {
        if (i & 1 == 0) {
            entries[i] = .{ .bits = 1, .value = symbols[0] };
        } else if (i & 3 == 1) {
            entries[i] = .{ .bits = 2, .value = symbols[1] };
        } else if (i & 7 == 3) {
            entries[i] = .{ .bits = 3, .value = symbols[2] };
        } else {
            entries[i] = .{ .bits = 3, .value = symbols[3] };
        }
    }

    return .{ .entries = entries, .allocator = allocator };
}

fn readComplexHuffmanCodeWithSkip(allocator: std.mem.Allocator, reader: *BitReader, alphabet_size: u16, hskip: u32) Error!HuffmanTable {
    // Read code-length code lengths
    var cl_code_lengths: [18]u8 = @splat(0);
    var space: i32 = 32;
    var num_codes: usize = 0;

    var i: usize = hskip;
    while (i < 18) : (i += 1) {
        const cl_order_idx = kCodeLengthCodeOrder[i];

        // Read code length using variable-length prefix (max 5 bits)
        const v = try readCodeLengthCodeLength(reader);
        cl_code_lengths[cl_order_idx] = v;
        if (v != 0) {
            num_codes += 1;
            space -= @as(i32, 32) >> @intCast(v);
        }
        if (space <= 0) break;
    }

    // Build Huffman table for code lengths
    var cl_table = try buildHuffmanTable(allocator, &cl_code_lengths, 18);
    defer cl_table.deinit();

    // Decode the actual code lengths using the same repeat accumulation as C reference
    const code_lengths = allocator.alloc(u8, alphabet_size) catch return error.OutOfMemory;
    defer allocator.free(code_lengths);
    @memset(code_lengths, 0);

    var sym_idx: usize = 0;
    var prev_code_len: u8 = 8;
    var repeat: u32 = 0;
    var repeat_code_len: u8 = 0;
    var code_space: i32 = 32768;
    if (space != 0 and num_codes != 1) return error.DecompressionError;

    while (sym_idx < alphabet_size and code_space > 0) {
        const code = try cl_table.lookup(reader);
        if (code < 16) {
            // Literal code length — reset repeat
            repeat = 0;
            code_lengths[sym_idx] = @intCast(code);
            if (code != 0) {
                prev_code_len = @intCast(code);
                code_space -= @as(i32, 32768) >> @intCast(code);
            }
            sym_idx += 1;
        } else {
            // code == 16: repeat prev_code_len, extra_bits=2
            // code == 17: repeat zero, extra_bits=3
            const new_len: u8 = if (code == 16) prev_code_len else 0;
            const extra_bits: u5 = if (code == 16) 2 else 3;
            const repeat_delta = try reader.readBits(extra_bits);

            // Reset repeat if switching repeat type
            if (repeat_code_len != new_len) {
                repeat = 0;
                repeat_code_len = new_len;
            }

            // Exponential repeat accumulation (matches C ProcessRepeatedCodeLength)
            const old_repeat = repeat;
            if (repeat > 0) {
                repeat = (repeat - 2) << extra_bits;
            }
            repeat += repeat_delta + 3;
            var delta = repeat - old_repeat;

            if (sym_idx + delta > alphabet_size) {
                delta = @intCast(alphabet_size - sym_idx);
            }

            if (new_len != 0) {
                code_space -= @as(i32, @intCast(delta)) * (@as(i32, 32768) >> @intCast(new_len));
            }

            while (delta > 0 and sym_idx < alphabet_size) : (delta -= 1) {
                code_lengths[sym_idx] = new_len;
                sym_idx += 1;
            }
        }
    }

    if (code_space != 0) return error.DecompressionError;
    return buildHuffmanTable(allocator, code_lengths, alphabet_size);
}

fn readCodeLengthCodeLength(reader: *BitReader) Error!u8 {
    // RFC 7932 section 3.5: static prefix code for code-length code lengths.
    // 4-bit lookup table from the reference implementation:
    //   kCodeLengthPrefixLength = {2,2,2,3,2,2,2,4,2,2,2,3,2,2,2,4}
    //   kCodeLengthPrefixValue  = {0,4,3,2,0,4,3,1,0,4,3,2,0,4,3,5}
    // Peek 4 bits, lookup value and consumed bits.
    const prefix_lengths = [16]u8{ 2, 2, 2, 3, 2, 2, 2, 4, 2, 2, 2, 3, 2, 2, 2, 4 };
    const prefix_values = [16]u8{ 0, 4, 3, 2, 0, 4, 3, 1, 0, 4, 3, 2, 0, 4, 3, 5 };

    // Peek 4 bits (we may consume fewer)
    const byte_pos = reader.pos >> 3;
    const bit_offset: u5 = @intCast(reader.pos & 7);
    if (byte_pos >= reader.data.len) return error.DecompressionError;

    var val: u32 = 0;
    const bytes_avail = @min(reader.data.len - byte_pos, 4);
    for (0..bytes_avail) |i| {
        val |= @as(u32, reader.data[byte_pos + i]) << @intCast(i * 8);
    }
    val >>= bit_offset;
    const idx: u4 = @intCast(val & 0xF);

    // The bits past the end of the input were read as 0 above.
    if (prefix_lengths[idx] > reader.bitsAvailable()) return error.DecompressionError;
    reader.pos += prefix_lengths[idx];
    return prefix_values[idx];
}

// =========================================================================
// Window bits decoding
// =========================================================================

fn decodeWindowBits(reader: *BitReader) Error!u5 {
    const bit = try reader.readBits(1);
    if (bit == 0) return 16;

    const n = try reader.readBits(3);
    if (n != 0) {
        return @intCast(17 + n);
    }

    const n2 = try reader.readBits(3);
    if (n2 == 0) return 17;
    if (n2 == 1) return error.DecompressionError; // large window, not supported
    return @intCast(8 + n2);
}

// =========================================================================
// Decoder
// =========================================================================

pub fn decompress(allocator: std.mem.Allocator, compressed: []const u8, uncompressed_size: usize) Error![]u8 {
    if (compressed.len == 0) return error.DecompressionError;
    if (compressed.len > std.math.maxInt(usize) / 8) return error.DecompressionError; // `BitReader` counts bits

    var reader = BitReader.init(compressed);

    // Parse WBITS
    const wbits = try decodeWindowBits(&reader);
    // Distances past the window, or past the start of the output, address the dictionary.
    const window_size: usize = (@as(usize, 1) << wbits) - 16;

    const output = allocator.alloc(u8, uncompressed_size) catch return error.OutOfMemory;
    errdefer allocator.free(output);
    var pos: usize = 0;

    var dist_rb = [4]usize{ 16, 15, 11, 4 }; // distance ring buffer, initialized per spec
    var dist_rb_idx: usize = 0; // rolling index, matches C reference

    // Main meta-block loop
    var is_last = false;
    while (!is_last) {
        // Read ISLAST
        is_last = (try reader.readBits(1)) != 0;

        if (is_last) {
            // Check ISEMPTY
            const is_empty = (try reader.readBits(1)) != 0;
            if (is_empty) {
                break; // Done
            }
        }

        // Read MLEN (meta-block length)
        const mlen = try readMetaBlockLength(&reader);
        const meta_block_len = mlen.len;

        if (mlen.is_metadata) {
            // Metadata block: skip
            _ = try reader.readBytes(meta_block_len);
            continue;
        }

        // A meta-block produces exactly `meta_block_len` bytes. Output past the page's
        // declared uncompressed size is an error, so a damaged or hostile stream cannot grow
        // it without limit.
        if (meta_block_len > output.len - pos) return error.DecompressionError;

        // ISUNCOMPRESSED bit is only present when ISLAST=0
        var is_uncompressed = false;
        if (!is_last) {
            is_uncompressed = (try reader.readBits(1)) != 0;
        }

        if (is_uncompressed) {
            // Uncompressed meta-block
            @memcpy(output[pos..][0..meta_block_len], try reader.readBytes(meta_block_len));
            pos += meta_block_len;
            continue;
        }

        // Compressed meta-block
        // Read block type / count info for 3 categories
        var lit_block_types: u32 = undefined;
        var lit_block_type_table: ?HuffmanTable = null;
        var lit_block_count_table: ?HuffmanTable = null;
        var lit_block_count: u32 = undefined;
        var lit_block_type: u32 = 0;
        var lit_prev_block_type: u32 = 1; // initial value per RFC 7932 section 6
        defer if (lit_block_type_table) |*t| t.deinit();
        defer if (lit_block_count_table) |*t| t.deinit();

        var cmd_block_types: u32 = undefined;
        var cmd_block_type_table: ?HuffmanTable = null;
        var cmd_block_count_table: ?HuffmanTable = null;
        var cmd_block_count: u32 = undefined;
        var cmd_block_type: u32 = 0;
        var cmd_prev_block_type: u32 = 1; // initial value per RFC 7932 section 6
        defer if (cmd_block_type_table) |*t| t.deinit();
        defer if (cmd_block_count_table) |*t| t.deinit();

        var dist_block_types: u32 = undefined;
        var dist_block_type_table: ?HuffmanTable = null;
        var dist_block_count_table: ?HuffmanTable = null;
        var dist_block_count: u32 = undefined;
        var dist_block_type: u32 = 0;
        var dist_prev_block_type: u32 = 1; // initial value per RFC 7932 section 6
        defer if (dist_block_type_table) |*t| t.deinit();
        defer if (dist_block_count_table) |*t| t.deinit();

        // Literal block types
        lit_block_types = (try decodeVarLenUint8(&reader)) + 1;
        if (lit_block_types >= 2) {
            lit_block_type_table = try readHuffmanCode(allocator, &reader, @intCast(lit_block_types + 2));
            lit_block_count_table = try readHuffmanCode(allocator, &reader, 26);
            lit_block_count = try readBlockLength(&reader, &lit_block_count_table.?);
        } else {
            lit_block_count = @intCast(meta_block_len);
        }

        // Command block types
        cmd_block_types = (try decodeVarLenUint8(&reader)) + 1;
        if (cmd_block_types >= 2) {
            cmd_block_type_table = try readHuffmanCode(allocator, &reader, @intCast(cmd_block_types + 2));
            cmd_block_count_table = try readHuffmanCode(allocator, &reader, 26);
            cmd_block_count = try readBlockLength(&reader, &cmd_block_count_table.?);
        } else {
            cmd_block_count = @intCast(meta_block_len);
        }

        // Distance block types
        dist_block_types = (try decodeVarLenUint8(&reader)) + 1;
        if (dist_block_types >= 2) {
            dist_block_type_table = try readHuffmanCode(allocator, &reader, @intCast(dist_block_types + 2));
            dist_block_count_table = try readHuffmanCode(allocator, &reader, 26);
            dist_block_count = try readBlockLength(&reader, &dist_block_count_table.?);
        } else {
            dist_block_count = @intCast(meta_block_len);
        }


        // Read NPOSTFIX and NDIRECT
        const npostfix = try reader.readBits(2);
        const ndirect_raw = try reader.readBits(4);
        const ndirect = ndirect_raw << @intCast(npostfix);

        // Context modes for literal block types
        const context_modes = allocator.alloc(u2, lit_block_types) catch return error.OutOfMemory;
        defer allocator.free(context_modes);
        for (0..lit_block_types) |ci| {
            context_modes[ci] = @intCast(try reader.readBits(2));
        }


        // Context maps
        const lit_context_map_size = lit_block_types * 64;
        var num_lit_htrees: u32 = 0;
        const lit_context_map = try decodeContextMap(allocator, &reader, lit_context_map_size, &num_lit_htrees);
        defer allocator.free(lit_context_map);

        const dist_context_map_size = dist_block_types * 4;
        var num_dist_htrees: u32 = 0;
        const dist_context_map = try decodeContextMap(allocator, &reader, dist_context_map_size, &num_dist_htrees);
        defer allocator.free(dist_context_map);

        // Read Huffman code groups
        // Literal trees
        const lit_htrees = allocator.alloc(HuffmanTable, num_lit_htrees) catch return error.OutOfMemory;
        var lit_htrees_init: usize = 0;
        defer {
            for (0..lit_htrees_init) |hi| {
                lit_htrees[hi].deinit();
            }
            allocator.free(lit_htrees);
        }
        for (0..num_lit_htrees) |hi| {
            lit_htrees[hi] = try readHuffmanCode(allocator, &reader, 256);
            lit_htrees_init = hi + 1;
        }

        // Command trees
        const cmd_htrees = allocator.alloc(HuffmanTable, cmd_block_types) catch return error.OutOfMemory;
        var cmd_htrees_init: usize = 0;
        defer {
            for (0..cmd_htrees_init) |hi| {
                cmd_htrees[hi].deinit();
            }
            allocator.free(cmd_htrees);
        }
        for (0..cmd_block_types) |hi| {
            cmd_htrees[hi] = try readHuffmanCode(allocator, &reader, 704);
            cmd_htrees_init = hi + 1;
        }


        // Distance trees
        const num_dist_codes: u16 = @intCast(16 + ndirect + (@as(u32, 48) << @as(u5, @intCast(npostfix))));
        const dist_htrees = allocator.alloc(HuffmanTable, num_dist_htrees) catch return error.OutOfMemory;
        var dist_htrees_init: usize = 0;
        defer {
            for (0..dist_htrees_init) |hi| {
                dist_htrees[hi].deinit();
            }
            allocator.free(dist_htrees);
        }
        for (0..num_dist_htrees) |hi| {
            dist_htrees[hi] = try readHuffmanCode(allocator, &reader, num_dist_codes);
            dist_htrees_init = hi + 1;
        }


        // Command loop
        const meta_block_end = pos + meta_block_len;
        while (pos < meta_block_end) {
            // Check/switch command block type
            if (cmd_block_count == 0 and cmd_block_types >= 2) {
                const new_type = try cmd_block_type_table.?.lookup(&reader);
                cmd_block_count = try readBlockLength(&reader, &cmd_block_count_table.?);
                if (new_type == 0) {
                    // Repeat previous type
                    const tmp = cmd_block_type;
                    cmd_block_type = cmd_prev_block_type;
                    cmd_prev_block_type = tmp;
                } else if (new_type == 1) {
                    // Next type
                    cmd_prev_block_type = cmd_block_type;
                    cmd_block_type = (cmd_block_type + 1) % cmd_block_types;
                } else {
                    if (new_type - 2 >= cmd_block_types) return error.DecompressionError;
                    cmd_prev_block_type = cmd_block_type;
                    cmd_block_type = new_type - 2;
                }
            }
            cmd_block_count -|= 1;

            // Read command
            const cmd_code = try cmd_htrees[cmd_block_type].lookup(&reader);
            if (cmd_code >= 704) return error.DecompressionError;
            const cmd = kCmdLut[cmd_code];

            // Calculate insert length
            var insert_len = @as(u32, cmd.insert_len_offset);
            if (cmd.insert_len_extra_bits > 0) {
                const extra = try reader.readBitsWide(@intCast(cmd.insert_len_extra_bits));
                insert_len += extra;
            }

            // Calculate copy length
            var copy_len = @as(u32, cmd.copy_len_offset);
            if (cmd.copy_len_extra_bits > 0) {
                const extra = try reader.readBitsWide(@intCast(cmd.copy_len_extra_bits));
                copy_len += extra;
            }

            // Emit literals
            if (insert_len > meta_block_end - pos) return error.DecompressionError;
            for (0..insert_len) |_| {
                // Check/switch literal block type
                if (lit_block_count == 0 and lit_block_types >= 2) {
                    const new_type = try lit_block_type_table.?.lookup(&reader);
                    lit_block_count = try readBlockLength(&reader, &lit_block_count_table.?);
                    if (new_type == 0) {
                        const tmp = lit_block_type;
                        lit_block_type = lit_prev_block_type;
                        lit_prev_block_type = tmp;
                    } else if (new_type == 1) {
                        lit_prev_block_type = lit_block_type;
                        lit_block_type = (lit_block_type + 1) % lit_block_types;
                    } else {
                        if (new_type - 2 >= lit_block_types) return error.DecompressionError;
                        lit_prev_block_type = lit_block_type;
                        lit_block_type = new_type - 2;
                    }
                }
                lit_block_count -|= 1;

                // Context for literal
                const p1: u8 = if (pos > 0) output[pos - 1] else 0;
                const p2: u8 = if (pos > 1) output[pos - 2] else 0;
                const context_id = getContextId(context_modes[lit_block_type], p1, p2);
                const cm_idx = lit_block_type * 64 + context_id;
                const htree_idx = if (cm_idx < lit_context_map.len) lit_context_map[cm_idx] else 0;
                if (htree_idx >= num_lit_htrees) return error.DecompressionError;
                const literal = try lit_htrees[htree_idx].lookup(&reader);

                output[pos] = @intCast(literal & 0xff);
                pos += 1;
            }

            if (pos == meta_block_end) break;

            // Resolve distance
            var distance: usize = 0;
            const distance_code = cmd.distance_code;

            // Save dist_rb_idx before distance resolution; dictionary references
            // restore it (C compensates with distance_context instead of updating).
            const saved_dist_rb_idx = dist_rb_idx;

            if (distance_code < 0) {
                // Use distance code from stream
                // Check/switch distance block type
                if (dist_block_count == 0 and dist_block_types >= 2) {
                    const new_type = try dist_block_type_table.?.lookup(&reader);
                    dist_block_count = try readBlockLength(&reader, &dist_block_count_table.?);
                    if (new_type == 0) {
                        const tmp = dist_block_type;
                        dist_block_type = dist_prev_block_type;
                        dist_prev_block_type = tmp;
                    } else if (new_type == 1) {
                        dist_prev_block_type = dist_block_type;
                        dist_block_type = (dist_block_type + 1) % dist_block_types;
                    } else {
                        if (new_type - 2 >= dist_block_types) return error.DecompressionError;
                        dist_prev_block_type = dist_block_type;
                        dist_block_type = new_type - 2;
                    }
                }
                dist_block_count -|= 1;

                // Distance context
                const dist_context = cmd.context;
                const dcm_idx = dist_block_type * 4 + dist_context;
                const dist_htree_idx = if (dcm_idx < dist_context_map.len) dist_context_map[dcm_idx] else 0;
                if (dist_htree_idx >= num_dist_htrees) return error.DecompressionError;
                const dist_code = try dist_htrees[dist_htree_idx].lookup(&reader);

                distance = try resolveDistance(dist_code, &dist_rb, &dist_rb_idx, npostfix, ndirect, &reader);
            } else {
                // Implicit distance: use last distance without reading from stream
                // Match C: --dist_rb_idx then read dist_rb[dist_rb_idx & 3]
                dist_rb_idx -%= 1;
                distance = dist_rb[dist_rb_idx & 3];
            }


            // Copy from the output or the dictionary
            const max_distance = @min(pos, window_size);
            if (distance <= max_distance) {
                // Update distance ring buffer (C line 2304-2305, only for normal copies)
                dist_rb[dist_rb_idx & 3] = distance;
                dist_rb_idx +%= 1;
                if (copy_len > meta_block_end - pos) return error.DecompressionError;
                // The source and destination overlap when `copy_len > distance`.
                for (output[pos..][0..copy_len], output[pos - distance ..][0..copy_len]) |*to, from| to.* = from;
                pos += copy_len;
            } else {
                // Static dictionary reference — restore dist_rb_idx
                // (C compensates via distance_context; no ring buffer write)
                dist_rb_idx = saved_dist_rb_idx;
                const dict_distance = distance - max_distance - 1;
                const word_len = copy_len;
                if (word_len < 4 or word_len > 24) return error.DecompressionError;
                const size_bits = kSizeBitsByLength[word_len];
                if (size_bits == 0) return error.DecompressionError;
                const num_words = @as(u32, 1) << @intCast(size_bits);
                const word_idx = dict_distance % num_words;
                const transform_idx = dict_distance / num_words;
                if (transform_idx >= NUM_TRANSFORMS) return error.DecompressionError;
                const offset = kOffsetsByLength[word_len] + word_idx * word_len;
                if (offset + word_len > brotli_dictionary.len) return error.DecompressionError;
                const word = brotli_dictionary[offset .. offset + word_len];

                var transformed: [256]u8 = undefined;
                const tlen = applyTransform(word, transform_idx, &transformed);

                if (tlen > meta_block_end - pos) return error.DecompressionError;
                @memcpy(output[pos..][0..tlen], transformed[0..tlen]);
                pos += tlen;
            }
        }
    }

    // `uncompressed_size` bounds the output; some files declare more than the data holds.
    return allocator.realloc(output, pos) catch return error.OutOfMemory;
}

fn resolveDistance(dist_code: u16, dist_rb: *[4]usize, dist_rb_idx: *usize, npostfix: u32, ndirect: u32, reader: *BitReader) Error!usize {
    if (dist_code < 16) {
        // Short code — lookup from ring buffer using rolling index
        const sc = dist_short_codes[dist_code];
        const rb_idx = (dist_rb_idx.* +% @as(usize, @intCast(sc.index_offset))) & 3;
        const base = dist_rb[rb_idx];
        const result = @as(i64, @intCast(base)) + @as(i64, sc.delta);
        if (result <= 0) {
            return 0x7FFFFFFF;
        }
        // Match C's TakeDistanceFromRingBuffer: for code 0, decrement dist_rb_idx
        // so the caller's unconditional ring buffer update becomes a no-op.
        // C uses: dist_rb_idx -= (1 >> distance_code), which is 1 for code 0, 0 otherwise.
        if (dist_code == 0) {
            dist_rb_idx.* -%= 1;
        }
        return @intCast(result);
    } else if (dist_code < 16 + ndirect) {
        // Direct distance
        return dist_code - 16 + 1;
    } else {
        // Distance with extra bits
        const code = dist_code - 16 - ndirect;
        const postfix_mask = (@as(u32, 1) << @intCast(npostfix)) - 1;
        const hcode = code >> @intCast(npostfix);
        const lcode = code & postfix_mask;
        if (hcode >> 1 >= 31) return error.DecompressionError;
        const nbits: u5 = @intCast(1 + (hcode >> 1));
        const offset2: u32 = ((2 + (hcode & 1)) << nbits) - 4;
        const extra = try reader.readBits(nbits);
        return ((offset2 + extra) << @intCast(npostfix)) + lcode + ndirect + 1;
    }
}

const MetaBlockLength = struct {
    len: usize,
    is_metadata: bool,
};

fn readMetaBlockLength(reader: *BitReader) Error!MetaBlockLength {
    // Read MNIBBLES
    const mnibbles_raw = try reader.readBits(2);
    if (mnibbles_raw == 3) {
        // MNIBBLES=0 means metadata or empty block
        const reserved = try reader.readBits(1);
        if (reserved != 0) return error.DecompressionError;
        const mskipbytes = try reader.readBits(2);
        if (mskipbytes == 0) {
            return .{ .len = 0, .is_metadata = true };
        }
        var metadata_len: usize = 0;
        for (0..mskipbytes) |i| {
            const byte = try reader.readBits(8);
            metadata_len |= @as(usize, byte) << @intCast(i * 8);
        }
        metadata_len += 1;
        return .{ .len = metadata_len, .is_metadata = true };
    }

    const mnibbles: usize = mnibbles_raw + 4;
    var mlen: usize = 0;
    for (0..mnibbles) |i| {
        const nibble = try reader.readBits(4);
        mlen |= @as(usize, nibble) << @intCast(i * 4);
    }
    mlen += 1;

    // The caller reads ISUNCOMPRESSED, which only a meta-block with ISLAST=0 has.
    return .{ .len = mlen, .is_metadata = false };
}

// =========================================================================
// Encoder
// =========================================================================

/// Writes valid brotli that stores `data` uncompressed.
/// TODO: compress: write literal, command and distance prefix codes and LZ77 matches.
pub fn compress(allocator: std.mem.Allocator, data: []const u8) Error![]u8 {
    var buf: std.ArrayList(u8) = .empty;
    errdefer buf.deinit(allocator);

    var writer = BitWriter{ .buf = &buf, .allocator = allocator };

    // Write window bits: bit 0 → WBITS=16
    try writer.writeBits(0, 1);

    if (data.len == 0) {
        // ISLAST=1, ISEMPTY=1
        try writer.writeBits(1, 1);
        try writer.writeBits(1, 1);
        try writer.flush();
        return buf.toOwnedSlice(allocator) catch return error.OutOfMemory;
    }

    // Emit data as uncompressed meta-blocks (max 65536 bytes each)
    var pos: usize = 0;
    while (pos < data.len) {
        const remaining = data.len - pos;
        const block_len = @min(remaining, 65536);
        const block = data[pos..][0..block_len];
        const is_final = (pos + block_len == data.len);

        try emitUncompressedMetaBlock(&writer, block, is_final);

        pos += block_len;
    }

    try writer.flush();
    return buf.toOwnedSlice(allocator) catch return error.OutOfMemory;
}

fn emitUncompressedMetaBlock(writer: *BitWriter, block: []const u8, is_last: bool) Error!void {
    // Can't emit is_last + uncompressed directly (ISUNCOMPRESSED only for ISLAST=0)
    // So emit as ISLAST=0 uncompressed, then add empty ISLAST=1 if needed
    try writer.writeBits(0, 1); // ISLAST=0
    try writeMetaBlockLength(writer, block.len);
    try writer.writeBits(1, 1); // ISUNCOMPRESSED=1
    try writer.byteAlign();
    for (block) |byte| {
        try writer.writeBits(byte, 8);
    }
    if (is_last) {
        try writer.writeBits(1, 1); // ISLAST=1
        try writer.writeBits(1, 1); // ISEMPTY=1
        try writer.byteAlign();
    }
}

fn writeMetaBlockLength(writer: *BitWriter, len: usize) !void {
    const mlen = len - 1;
    // Determine number of nibbles needed
    if (mlen < 1 << 16) {
        try writer.writeBits(0, 2); // MNIBBLES=4
        for (0..4) |i| {
            const nibble: u32 = @intCast((mlen >> @intCast(i * 4)) & 0xf);
            try writer.writeBits(nibble, 4);
        }
    } else if (mlen < 1 << 20) {
        try writer.writeBits(1, 2); // MNIBBLES=5
        for (0..5) |i| {
            const nibble: u32 = @intCast((mlen >> @intCast(i * 4)) & 0xf);
            try writer.writeBits(nibble, 4);
        }
    } else if (mlen < 1 << 24) {
        try writer.writeBits(2, 2); // MNIBBLES=6
        for (0..6) |i| {
            const nibble: u32 = @intCast((mlen >> @intCast(i * 4)) & 0xf);
            try writer.writeBits(nibble, 4);
        }
    } else {
        return error.CompressionError;
    }
}

// =========================================================================
// Tests
// =========================================================================

test "a command longer than its meta-block is refused" {
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(std.testing.allocator);
    var writer = BitWriter{ .buf = &buf, .allocator = std.testing.allocator };
    try writer.writeBits(0, 1); // WBITS = 16
    try writer.writeBits(0b01, 2); // ISLAST, not ISLASTEMPTY
    try writer.writeBits(0, 2); // MNIBBLES = 4
    try writer.writeBits(0, 16); // MLEN = 1
    try writer.writeBits(0, 3); // one block type per category
    try writer.writeBits(0, 6); // NPOSTFIX, NDIRECT
    try writer.writeBits(0, 2); // context mode
    try writer.writeBits(0, 2); // one literal and one distance tree
    // Each tree has one symbol, which takes no bits: 'a', the command that inserts 22594
    // literals or more, and distance code 0.
    for ([_][2]u32{ .{ 'a', 8 }, .{ 703, 10 }, .{ 0, 6 } }) |tree| {
        try writer.writeBits(0b0001, 4);
        try writer.writeBits(tree[0], @intCast(tree[1]));
    }
    try writer.writeBits(0, 24);
    try writer.writeBits(0, 24);
    try writer.flush();
    try std.testing.expectError(error.DecompressionError, decompress(std.testing.allocator, buf.items, 1));
}

fn findTransform(data: [3]u8) usize {
    return for (0..NUM_TRANSFORMS) |t| {
        if (std.mem.eql(u8, kTransformsData[t * 3 ..][0..3], &data)) break t;
    } else unreachable;
}

test "uppercase transforms change letters outside ASCII" {
    var out: [256]u8 = undefined;
    const first = findTransform(.{ 49, TRANSFORM_UPPERCASE_FIRST, 49 });
    const all = findTransform(.{ 49, TRANSFORM_UPPERCASE_ALL, 49 });
    try std.testing.expectEqualStrings("\u{c9}t\u{e9}s", out[0..applyTransform("\u{e9}t\u{e9}s", first, &out)]);
    try std.testing.expectEqualStrings("\u{c9}T\u{c9}S", out[0..applyTransform("\u{e9}t\u{e9}s", all, &out)]);
}

test "brotli zig round-trip" {
    const allocator = std.testing.allocator;
    const original = "Hello, World! This is a test of Brotli compression.";
    const compressed_data = try compress(allocator, original);
    defer allocator.free(compressed_data);
    const decompressed = try decompress(allocator, compressed_data, original.len);
    defer allocator.free(decompressed);
    try std.testing.expectEqualStrings(original, decompressed);
}

test "brotli zig compress empty data" {
    const allocator = std.testing.allocator;
    const original = "";
    const compressed_data = try compress(allocator, original);
    defer allocator.free(compressed_data);
    const decompressed = try decompress(allocator, compressed_data, original.len);
    defer allocator.free(decompressed);
    try std.testing.expectEqual(@as(usize, 0), decompressed.len);
}

test "brotli zig round-trip repeated data" {
    const allocator = std.testing.allocator;
    const original = test_util.repeatString(200, "ABCDEFGH");
    const compressed_data = try compress(allocator, original);
    defer allocator.free(compressed_data);
    const decompressed = try decompress(allocator, compressed_data, original.len);
    defer allocator.free(decompressed);
    try std.testing.expectEqualStrings(original, decompressed);
}


test "buildHuffmanTable: lookup correctness" {
    const allocator = std.testing.allocator;

    // Test 1: 8-symbol alphabet {1,2,3,4,5,5,5,5}
    {
        var cl = [_]u8{ 1, 2, 3, 4, 5, 6, 7, 7 };
        var table = try buildHuffmanTable(allocator, &cl, 8);
        defer table.deinit();
        // sym 0: 1-bit code
        var d0 = [_]u8{0b00000000};
        var r0 = BitReader.init(&d0);
        try std.testing.expectEqual(@as(u16, 0), try table.lookup(&r0));
        try std.testing.expectEqual(@as(usize, 1), r0.pos);
        // sym 1: 2-bit code
        var d1 = [_]u8{0b00000001};
        var r1 = BitReader.init(&d1);
        try std.testing.expectEqual(@as(u16, 1), try table.lookup(&r1));
        try std.testing.expectEqual(@as(usize, 2), r1.pos);
        // sym 2: 3-bit code
        var d2 = [_]u8{0b00000011};
        var r2 = BitReader.init(&d2);
        try std.testing.expectEqual(@as(u16, 2), try table.lookup(&r2));
        try std.testing.expectEqual(@as(usize, 3), r2.pos);
    }

    // Test 2: codes > 8 bits (secondary tables)
    {
        var cl: [300]u8 = @splat(0);
        cl[0] = 1;
        for (1..10) |i| cl[i] = 9;
        var table = try buildHuffmanTable(allocator, &cl, 300);
        defer table.deinit();
        // sym 0: 1-bit code
        var d0 = [_]u8{ 0, 0 };
        var r0 = BitReader.init(&d0);
        try std.testing.expectEqual(@as(u16, 0), try table.lookup(&r0));
        try std.testing.expectEqual(@as(usize, 1), r0.pos);
        // sym 1: 9-bit code (reversed(256,9)=1, low8=0x01, bit8=0)
        var d1 = [_]u8{ 0x01, 0x00 };
        var r1 = BitReader.init(&d1);
        try std.testing.expectEqual(@as(u16, 1), try table.lookup(&r1));
        try std.testing.expectEqual(@as(usize, 9), r1.pos);
        // sym 2: 9-bit code (reversed(257,9)=257, low8=0x01, bit8=1)
        var d2 = [_]u8{ 0x01, 0x01 };
        var r2 = BitReader.init(&d2);
        try std.testing.expectEqual(@as(u16, 2), try table.lookup(&r2));
        try std.testing.expectEqual(@as(usize, 9), r2.pos);
    }

    // Test 3: mixed short (2,4-bit) and long (9-bit)
    {
        var cl: [704]u8 = @splat(0);
        cl[0] = 2; cl[1] = 2; cl[2] = 4; cl[3] = 4; cl[4] = 4; cl[5] = 4;
        cl[6] = 9; cl[7] = 9; cl[8] = 9; cl[9] = 9;
        var table = try buildHuffmanTable(allocator, &cl, 704);
        defer table.deinit();
        // sym 0: 2-bit
        var d0 = [_]u8{0b00000000};
        var r0 = BitReader.init(&d0);
        try std.testing.expectEqual(@as(u16, 0), try table.lookup(&r0));
        try std.testing.expectEqual(@as(usize, 2), r0.pos);
        // sym 1: 2-bit
        var d1 = [_]u8{0b00000010};
        var r1 = BitReader.init(&d1);
        try std.testing.expectEqual(@as(u16, 1), try table.lookup(&r1));
        try std.testing.expectEqual(@as(usize, 2), r1.pos);
        // sym 2: 4-bit
        var d2 = [_]u8{0b00000001};
        var r2 = BitReader.init(&d2);
        try std.testing.expectEqual(@as(u16, 2), try table.lookup(&r2));
        try std.testing.expectEqual(@as(usize, 4), r2.pos);
    }
}

test "brotli zig round-trip large data" {
    const allocator = std.testing.allocator;
    const size = 100_000;
    const data = try allocator.alloc(u8, size);
    defer allocator.free(data);
    var prng = std.Random.DefaultPrng.init(0xdeadbeef);
    prng.random().bytes(data);
    const compressed_data = try compress(allocator, data);
    defer allocator.free(compressed_data);
    const decompressed = try decompress(allocator, compressed_data, size);
    defer allocator.free(decompressed);
    try std.testing.expectEqualSlices(u8, data, decompressed);
}

test "brotli decompress ignores oversized size hint" {
    const allocator = std.testing.allocator;
    const original = "Hello, World!";
    const compressed = try compress(allocator, original);
    defer allocator.free(compressed);
    const result = try decompress(allocator, compressed, original.len + 100);
    defer allocator.free(result);
    try std.testing.expectEqualSlices(u8, original, result);
}
