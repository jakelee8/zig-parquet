//! Bit output and length-limited prefix codes, which the gzip and brotli encoders share.
//! Both formats fill bytes from the lowest bit and use the canonical codes of RFC 1951.

const std = @import("std");

/// Writes bits to `buf`, from the lowest bit of each byte.
pub const BitWriter = struct {
    buf: *std.ArrayList(u8),
    allocator: std.mem.Allocator,
    container: u64 = 0,
    bit_pos: u6 = 0,

    pub fn writeBits(self: *BitWriter, bits: u32, nbits: u5) !void {
        if (nbits == 0) return;

        self.container |= @as(u64, bits) << self.bit_pos;
        self.bit_pos += nbits;

        while (self.bit_pos >= 8) {
            const byte: u8 = @truncate(self.container);
            try self.buf.append(self.allocator, byte);
            self.container >>= 8;
            self.bit_pos -= 8;
        }
    }

    /// Fills the last byte with zero bits.
    pub fn flush(self: *BitWriter) !void {
        if (self.bit_pos > 0) {
            const byte: u8 = @truncate(self.container);
            try self.buf.append(self.allocator, byte);
            self.container = 0;
            self.bit_pos = 0;
        }
    }
};

const HuffmanNode = struct {
    freq: u32,
    symbol: usize = 0,
    left: ?usize = null,
    right: ?usize = null,
};

/// The Huffman code of an alphabet of `symbols` symbols.
pub fn HuffmanTree(comptime symbols: usize) type {
    return struct {
        const Tree = @This();

        freq: [symbols]u32 = @splat(0),
        code: [symbols]u32 = @splat(0),
        len: [symbols]u5 = @splat(0),

        /// Removes the node of the least frequency from `heap`, the first one of equals.
        fn popMin(nodes: []const HuffmanNode, heap: *std.ArrayList(usize)) usize {
            var min_pos: usize = 0;
            for (1..heap.items.len) |i| {
                if (nodes[heap.items[i]].freq < nodes[heap.items[min_pos]].freq) {
                    min_pos = i;
                }
            }
            return heap.swapRemove(min_pos);
        }

        /// Sets `len` to an optimal code for `freq` with at most `max_bits` bits.
        pub fn build(self: *Tree, allocator: std.mem.Allocator, max_bits: u5) !void {
            var nodes: std.ArrayList(HuffmanNode) = .empty;
            defer nodes.deinit(allocator);

            // Create leaf nodes for non-zero frequencies
            var heap: std.ArrayList(usize) = .empty;
            defer heap.deinit(allocator);

            for (self.freq, 0..) |f, i| {
                if (f > 0) {
                    try nodes.append(allocator, .{ .freq = f, .symbol = i });
                    try heap.append(allocator, nodes.items.len - 1);
                }
            }

            // Ensure at least 2 nodes (pkzip requirement)
            while (heap.items.len < 2) {
                try nodes.append(allocator, .{ .freq = 1, .symbol = symbols });
                try heap.append(allocator, nodes.items.len - 1);
            }

            // Merge the two least frequent nodes until one is left.
            while (heap.items.len > 1) {
                const left = popMin(nodes.items, &heap);
                const right = popMin(nodes.items, &heap);
                try nodes.append(allocator, .{
                    .freq = nodes.items[left].freq +| nodes.items[right].freq,
                    .left = left,
                    .right = right,
                });
                try heap.append(allocator, nodes.items.len - 1);
            }

            self.assignLengths(nodes.items, heap.items[0], 0, max_bits);
            self.limitLengths(max_bits);
        }

        /// Makes the code complete again after `assignLengths` cut depths to `max_bits`.
        fn limitLengths(self: *Tree, max_bits: u5) void {
            // A code of `len` bits takes `1 << (max_bits - len)` of the `1 << max_bits` slots.
            var len_count: [16]u32 = @splat(0);
            var slots: u32 = 0;
            for (self.len) |len| {
                if (len == 0) continue;
                len_count[len] += 1;
                slots += @as(u32, 1) << (max_bits - len);
            }
            const limit = @as(u32, 1) << max_bits;
            if (slots <= limit) return;

            // As zlib's gen_bitlen: a leaf above the bottom moves one level down and takes a leaf
            // of the bottom level as its sibling. Each step frees one slot.
            while (slots > limit) : (slots -= 1) {
                var bits = max_bits - 1;
                while (len_count[bits] == 0) bits -= 1;
                len_count[bits] -= 1;
                len_count[bits + 1] += 2;
                len_count[max_bits] -= 1;
            }

            // Give the longest codes to the rarest symbols.
            var used: [symbols]u16 = undefined;
            var count: usize = 0;
            for (self.len, 0..) |len, symbol| {
                if (len == 0) continue;
                used[count] = @intCast(symbol);
                count += 1;
            }
            std.mem.sort(u16, used[0..count], @as([]const u32, &self.freq), struct {
                fn lessThan(freq: []const u32, a: u16, b: u16) bool {
                    return freq[a] < freq[b];
                }
            }.lessThan);
            var bits = max_bits;
            for (used[0..count]) |symbol| {
                while (len_count[bits] == 0) bits -= 1;
                self.len[symbol] = bits;
                len_count[bits] -= 1;
            }
        }

        fn assignLengths(self: *Tree, nodes: []const HuffmanNode, node_idx: usize, depth: u32, max_bits: u5) void {
            const node = nodes[node_idx];
            const left = node.left orelse {
                // A leaf. `build` adds leaves for no symbol when fewer than two symbols are used.
                if (node.symbol < symbols) self.len[node.symbol] = @intCast(@min(depth, max_bits));
                return;
            };
            self.assignLengths(nodes, left, depth + 1, max_bits);
            self.assignLengths(nodes, node.right.?, depth + 1, max_bits); // a node has both or neither
        }

        /// Sets `code` to the canonical code of `len`, with its first bit lowest.
        pub fn genCodes(self: *Tree) void {
            // RFC 1951 §3.2.2 canonical Huffman code assignment
            // Step 1: count symbols per bit-length
            var bl_count: [16]u32 = @splat(0);
            for (self.len) |len| {
                if (len > 0) bl_count[len] += 1;
            }

            // Step 2: compute starting code for each bit-length
            var next_code: [16]u32 = @splat(0);
            var code: u32 = 0;
            for (1..16) |bits| {
                code = (code + bl_count[bits - 1]) << 1;
                next_code[bits] = code;
            }

            // Step 3: assign canonical codes, bit-reversed for LSB-first deflate
            for (self.len, 0..) |len, i| {
                if (len > 0) {
                    // A code has at most 15 bits, so the reversed one is at the top of the u32.
                    self.code[i] = @bitReverse(next_code[len]) >> @intCast(32 - @as(u6, len));
                    next_code[len] += 1;
                } else {
                    self.code[i] = 0;
                }
            }
        }
    };
}

test "a Huffman code cut to the depth limit is complete" {
    var tree: HuffmanTree(286) = .{};
    for ([_]u5{ 7, 15 }) |max_bits| for (2..40) |count| {
        var a: u32 = 1;
        var b: u32 = 1;
        @memset(&tree.freq, 0);
        @memset(&tree.len, 0);
        for (tree.freq[0..count]) |*freq| {
            freq.* = a;
            const next = a +| b;
            a = b;
            b = next;
        }
        try tree.build(std.testing.allocator, max_bits);
        var slots: u32 = 0;
        for (tree.len[0..count]) |len| {
            try std.testing.expect(len >= 1 and len <= max_bits);
            slots += @as(u32, 1) << (max_bits - len);
        }
        try std.testing.expectEqual(@as(u32, 1) << max_bits, slots);
    };
}
