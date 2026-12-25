//! Brotli encoder (RFC 7932): LZ77 matches from hash chains, and one prefix code each for
//! literals, commands and distances per meta-block. A meta-block that would not get smaller
//! stores its data uncompressed.

const std = @import("std");
const huffman = @import("huffman.zig");
const BitWriter = huffman.BitWriter;
const HuffmanTree = huffman.HuffmanTree;
const brotli = @import("brotli.zig");

const min_window_bits: u5 = 16;
/// Covers a page of the writers' default size, about 1 MiB. The size of `MatchFinder.prev` grows
/// with the window.
const max_window_bits: u5 = 20;
/// Each meta-block of this many bytes gets its own prefix codes.
const max_block_len: usize = 1 << 18;

/// Compresses `data` to a brotli stream, which the caller owns. Data of 4 GiB - 1 bytes or more
/// returns `error.InvalidSize`.
pub fn compress(allocator: std.mem.Allocator, data: []const u8) brotli.Error![]u8 {
    // `MatchFinder` holds positions as u32 and uses the largest for none. A Parquet page is
    // smaller than 2 GiB.
    if (data.len >= std.math.maxInt(u32)) return error.InvalidSize;

    var buf: std.ArrayList(u8) = .empty;
    errdefer buf.deinit(allocator);
    var writer: BitWriter = .{ .buf = &buf, .allocator = allocator };

    var window_bits = min_window_bits;
    while (window_bits < max_window_bits and windowSize(window_bits) < data.len) window_bits += 1;
    switch (window_bits) {
        16 => try writer.writeBits(0, 1),
        17 => try writer.writeBits(1, 7),
        else => try writer.writeBits(@as(u32, window_bits - 17) << 1 | 1, 4),
    }

    if (data.len > 0) {
        var finder: MatchFinder = try .init(allocator, data, window_bits);
        defer finder.deinit(allocator);
        var commands: std.ArrayList(Command) = .empty;
        defer commands.deinit(allocator);
        var last_distances: LastDistances = .{ 4, 11, 15, 16 };

        var start: usize = 0;
        while (start < data.len) {
            const end = @min(start + max_block_len, data.len);
            const block = data[start..end];
            const writer_before = writer;
            const len_before = buf.items.len;
            const distances_before = last_distances;
            commands.clearRetainingCapacity();
            try finder.findCommands(allocator, start, end, &last_distances, &commands);
            try writeCompressedMetaBlock(allocator, &writer, block, commands.items);
            if (buf.items.len - len_before > block.len) {
                writer = writer_before;
                buf.shrinkRetainingCapacity(len_before);
                last_distances = distances_before;
                try writeUncompressedMetaBlock(&writer, block);
            }
            start = end;
        }
    }

    try writer.writeBits(0b11, 2); // ISLAST, ISLASTEMPTY
    try writer.flush();
    return buf.toOwnedSlice(allocator);
}

fn windowSize(window_bits: u5) usize {
    return (@as(usize, 1) << window_bits) - 16;
}

// =========================================================================
// Matches
// =========================================================================

/// The last four distances, the latest first.
const LastDistances = [4]u32;

const Match = struct {
    len: u32,
    distance: u32,
    /// About 30 times the number of bits that the match saves.
    score: i32,
};

/// Finds matches with a hash table of 4-byte strings, whose entries chain the positions of the
/// strings with the same hash.
const MatchFinder = struct {
    data: []const u8,
    max_distance: usize,
    hash_shift: u5,
    /// The last inserted position of each hash.
    head: []u32,
    /// The position inserted before position `p` with the same hash, at `p % prev.len`. The
    /// length is a power of two.
    prev: []u32,

    const hashed_len = 4;
    const no_position = std.math.maxInt(u32);
    /// The number of positions with the same hash that are compared.
    const max_chain = 16;
    /// A match of this length is taken without a search for a better one.
    const good_len = 128;
    /// A match that starts one byte later must score this much more, for the literal before it.
    const min_later_gain = 175;

    fn init(allocator: std.mem.Allocator, data: []const u8, window_bits: u5) error{OutOfMemory}!MatchFinder {
        const window = @as(usize, 1) << window_bits;
        const hash_bits: u5 = @intCast(std.math.clamp(std.math.log2_int(usize, data.len), 8, 16));
        const head = try allocator.alloc(u32, @as(usize, 1) << hash_bits);
        errdefer allocator.free(head);
        @memset(head, no_position);
        return .{
            .data = data,
            .max_distance = windowSize(window_bits),
            .hash_shift = @intCast(32 - @as(u6, hash_bits)), // 16 to 24
            .head = head,
            .prev = try allocator.alloc(u32, if (data.len >= window) window else std.math.ceilPowerOfTwoAssert(usize, data.len)),
        };
    }

    fn deinit(self: *MatchFinder, allocator: std.mem.Allocator) void {
        allocator.free(self.head);
        allocator.free(self.prev);
    }

    fn slot(self: *const MatchFinder, pos: usize) *u32 {
        return &self.prev[pos & (self.prev.len - 1)];
    }

    /// The hash table's entry for the string at `pos`, or null too close to the end of the data.
    fn headOf(self: *const MatchFinder, pos: usize) ?*u32 {
        if (self.data.len - pos < hashed_len) return null;
        const string = std.mem.readInt(u32, self.data[pos..][0..hashed_len], .little);
        return &self.head[(string *% 0x9E3779B1) >> self.hash_shift];
    }

    fn insert(self: *MatchFinder, pos: usize) void {
        const head = self.headOf(pos) orelse return;
        self.slot(pos).* = head.*;
        head.* = @intCast(pos); // `compress` checks that positions fit
    }

    fn matchLen(self: *const MatchFinder, from: usize, pos: usize, end: usize) u32 {
        const data = self.data;
        var len: usize = 0;
        while (pos + len + 8 <= end) : (len += 8) {
            const a = std.mem.readInt(u64, data[from + len ..][0..8], .little);
            const b = std.mem.readInt(u64, data[pos + len ..][0..8], .little);
            if (a != b) return @intCast(len + @ctz(a ^ b) / 8); // at most `max_block_len`
        }
        while (pos + len < end and data[from + len] == data[pos + len]) len += 1;
        return @intCast(len); // at most `max_block_len`
    }

    /// Returns the match of the string at `pos` that saves the most, if one saves enough. Only
    /// positions before `pos` may be inserted. The scores follow those of the C encoder.
    fn find(self: *const MatchFinder, pos: usize, end: usize, last_distances: *const LastDistances) ?Match {
        const reach = @min(pos, self.max_distance);
        var best: Match = .{ .len = 0, .distance = 0, .score = 100 };

        for (last_distances, 0..) |distance, i| {
            if (distance > reach) continue;
            const len = self.matchLen(pos - distance, pos, end);
            if (len < 3) continue;
            const score = 135 * @as(i32, @intCast(len)) + @as(i32, if (i == 0) 15 else -30);
            if (score > best.score) best = .{ .len = len, .distance = distance, .score = score };
        }

        if (self.headOf(pos)) |head| {
            var from: usize = head.*;
            for (0..max_chain) |_| {
                if (best.len >= good_len or pos + best.len >= end) break;
                // `no_position` is past every position. The slots of all positions within reach
                // are intact, because `prev` is longer than the reach.
                if (from >= pos or pos - from > reach) break;
                // Later entries are further away, so they must be longer to score more.
                if (self.data[from + best.len] == self.data[pos + best.len]) {
                    const len = self.matchLen(from, pos, end);
                    const distance: u32 = @intCast(pos - from);
                    const score = 135 * @as(i32, @intCast(len)) - 30 * @as(i32, std.math.log2_int(u32, distance));
                    if (len >= hashed_len and score > best.score) best = .{ .len = len, .distance = distance, .score = score };
                }
                from = self.slot(from).*;
            }
        }
        return if (best.len > 0) best else null;
    }

    /// Appends the commands that produce the bytes from `start` to `end`.
    fn findCommands(
        self: *MatchFinder,
        allocator: std.mem.Allocator,
        start: usize,
        end: usize,
        last_distances: *LastDistances,
        commands: *std.ArrayList(Command),
    ) error{OutOfMemory}!void {
        var literals_start = start;
        var pos = start;
        while (pos < end) {
            var match = self.find(pos, end, last_distances) orelse {
                // Search ever fewer positions of a long stretch without a match. A step of 8
                // would search the same byte of each 8-byte value, where the values may differ;
                // steps of 7 come to every byte.
                const next = @min(pos + 1 + ((pos - literals_start) >> 8), pos + 7, end);
                while (pos < next) : (pos += 1) self.insert(pos);
                continue;
            };
            self.insert(pos);
            while (match.len < good_len and pos + 1 < end) {
                const later = self.find(pos + 1, end, last_distances) orelse break;
                if (later.score < match.score + min_later_gain) break;
                pos += 1;
                self.insert(pos);
                match = later;
            }
            try commands.append(allocator, .init(
                @intCast(pos - literals_start), // at most `max_block_len`
                match.len,
                .init(match.distance, last_distances),
            ));
            const match_end = pos + match.len;
            pos += 1;
            while (pos < match_end) : (pos += 1) self.insert(pos);
            literals_start = pos;
        }
        if (literals_start < end) try commands.append(allocator, .literalsOnly(@intCast(end - literals_start)));
    }
};

// =========================================================================
// Commands
// =========================================================================

/// A distance as a symbol and extra bits, with NPOSTFIX and NDIRECT 0.
const DistanceCode = struct {
    symbol: u8,
    extra: u32 = 0,

    const symbols = 16 + 48;

    /// Codes `distance` and makes it the latest of `last`, as a decoder does.
    fn init(distance: u32, last: *LastDistances) DistanceCode {
        for (last, 0..) |known, i| {
            if (known != distance) continue;
            if (i != 0) push(last, distance);
            return .{ .symbol = @intCast(i) };
        }
        push(last, distance);
        // Each number of extra bits has two symbols, for the bit below the highest one.
        const value = distance + 3;
        const bits: u5 = std.math.log2_int(u32, value) - 1;
        return .{
            .symbol = @intCast(16 + 2 * (@as(u32, bits) - 1) + ((value >> bits) & 1)), // below `symbols`
            .extra = value & ((@as(u32, 1) << bits) - 1),
        };
    }

    fn push(last: *LastDistances, distance: u32) void {
        // Not `last.* = .{ distance, last[0], … }`: Zig stores each element before it reads the
        // next, so all four would get `distance`.
        std.mem.copyBackwards(u32, last[1..], last[0..3]);
        last[0] = distance;
    }

    fn extraBits(self: DistanceCode) u5 {
        return if (self.symbol < 16) 0 else @intCast(1 + (self.symbol - 16) / 2); // at most 24
    }
};

/// An insertion of literals and the copy of a match after them.
const Command = struct {
    insert_len: u32,
    copy_len: u32,
    insert_code: u8,
    copy_code: u8,
    symbol: u16,
    /// Null when the stream holds no distance: the symbol stands for the last one, or the
    /// meta-block ends before the copy.
    distance: ?DistanceCode,

    fn init(insert_len: u32, copy_len: u32, distance: DistanceCode) Command {
        const insert_code = lengthCode(&brotli.kInsertLengthOffsets, insert_len);
        const copy_code = lengthCode(&brotli.kCopyLengthOffsets, copy_len);
        const cell_pos = (insert_code & 0x18) | (copy_code >> 3);
        // The first two cells imply the last distance.
        const implied = distance.symbol == 0 and cell_pos < 2;
        const cell: u16 = if (implied) cell_pos else explicit_cell[cell_pos];
        return .{
            .insert_len = insert_len,
            .copy_len = copy_len,
            .insert_code = insert_code,
            .copy_code = copy_code,
            .symbol = cell << 6 | (insert_code & 7) << 3 | (copy_code & 7),
            .distance = if (implied) null else distance,
        };
    }

    /// The last command of a meta-block. Decoders read a copy length, but stop after the literals.
    fn literalsOnly(insert_len: u32) Command {
        var command: Command = .init(insert_len, brotli.kCopyLengthOffsets[0], .{ .symbol = 0 });
        command.distance = null;
        return command;
    }

    /// The cell with an explicit distance for each value of `kCellPos`.
    const explicit_cell = blk: {
        var cells: [19]u8 = @splat(0);
        for (brotli.kCellPos[2..], 2..) |cell_pos, cell| cells[cell_pos] = cell;
        break :blk cells;
    };

    fn lengthCode(offsets: *const [24]u16, len: u32) u8 {
        var code: u8 = 0;
        while (code + 1 < offsets.len and offsets[code + 1] <= len) code += 1;
        return code;
    }
};

// =========================================================================
// Meta-blocks
// =========================================================================

/// Writes ISLAST = 0, MLEN and ISUNCOMPRESSED.
fn writeMetaBlockHeader(writer: *BitWriter, len: usize, uncompressed: bool) !void {
    try writer.writeBits(0, 1);
    const nibbles: u5 = if (len <= 1 << 16) 4 else 5;
    try writer.writeBits(nibbles - 4, 2);
    try writer.writeBits(@intCast(len - 1), nibbles * 4); // below `max_block_len`
    try writer.writeBits(@intFromBool(uncompressed), 1);
}

fn writeUncompressedMetaBlock(writer: *BitWriter, block: []const u8) !void {
    try writeMetaBlockHeader(writer, block.len, true);
    try writer.flush();
    try writer.buf.appendSlice(writer.allocator, block);
}

fn writeCompressedMetaBlock(allocator: std.mem.Allocator, writer: *BitWriter, block: []const u8, commands: []const Command) !void {
    var literal_tree: HuffmanTree(256) = .{};
    var command_tree: HuffmanTree(brotli.kCmdLut.len) = .{};
    var distance_tree: HuffmanTree(DistanceCode.symbols) = .{};
    var pos: usize = 0;
    for (commands) |command| {
        command_tree.freq[command.symbol] += 1;
        for (block[pos..][0..command.insert_len]) |byte| literal_tree.freq[byte] += 1;
        pos += command.insert_len + command.copy_len;
        if (command.distance) |distance| distance_tree.freq[distance.symbol] += 1;
    }

    try writeMetaBlockHeader(writer, block.len, false);
    try writer.writeBits(0, 3); // one block type for literals, commands and distances each
    try writer.writeBits(0, 2 + 4); // NPOSTFIX, NDIRECT
    try writer.writeBits(0, 2); // the context mode, which has no effect with one literal code
    try writer.writeBits(0, 2); // one prefix code for literals and one for distances
    try writePrefixCode(allocator, writer, literal_tree.freq.len, &literal_tree);
    try writePrefixCode(allocator, writer, command_tree.freq.len, &command_tree);
    try writePrefixCode(allocator, writer, distance_tree.freq.len, &distance_tree);

    pos = 0;
    for (commands) |command| {
        try writer.writeBits(command_tree.code[command.symbol], command_tree.len[command.symbol]);
        // The tables hold at most 24 extra bits.
        try writer.writeBits(command.insert_len - brotli.kInsertLengthOffsets[command.insert_code], @intCast(brotli.kInsertLengthExtraBits[command.insert_code]));
        try writer.writeBits(command.copy_len - brotli.kCopyLengthOffsets[command.copy_code], @intCast(brotli.kCopyLengthExtraBits[command.copy_code]));
        for (block[pos..][0..command.insert_len]) |byte| {
            try writer.writeBits(literal_tree.code[byte], literal_tree.len[byte]);
        }
        pos += command.insert_len + command.copy_len;
        if (command.distance) |distance| {
            try writer.writeBits(distance_tree.code[distance.symbol], distance_tree.len[distance.symbol]);
            try writer.writeBits(distance.extra, distance.extraBits());
        }
    }
}

// =========================================================================
// Prefix codes (RFC 7932 section 3)
// =========================================================================

/// Builds the code of `tree` from its frequencies and writes its description.
fn writePrefixCode(allocator: std.mem.Allocator, writer: *BitWriter, comptime symbols: usize, tree: *HuffmanTree(symbols)) !void {
    const symbol_bits: u5 = comptime @intCast(std.math.log2_int_ceil(usize, symbols));
    var used: [4]u16 = @splat(0);
    var used_count: usize = 0;
    for (tree.freq, 0..) |freq, symbol| {
        if (freq == 0) continue;
        if (used_count < used.len) used[used_count] = @intCast(symbol);
        used_count += 1;
    }
    if (used_count <= 1) {
        // The only symbol takes no bits, which is the length that `tree` starts with.
        try writer.writeBits(0b0001, 4);
        return writer.writeBits(used[0], symbol_bits);
    }
    try tree.build(allocator, 15);
    tree.genCodes();
    if (used_count > used.len) return writeCodeLengths(allocator, writer, symbols, &tree.len);

    // An optimal code of 2 to 4 symbols has one of the shapes of a simple prefix code.
    const list = used[0..used_count];
    std.mem.sort(u16, list, @as(*const HuffmanTree(symbols), tree), struct {
        fn lessThan(t: *const HuffmanTree(symbols), a: u16, b: u16) bool {
            return t.len[a] < t.len[b];
        }
    }.lessThan);
    try writer.writeBits(1, 2);
    try writer.writeBits(@intCast(used_count - 1), 2);
    for (list) |symbol| try writer.writeBits(symbol, symbol_bits);
    if (used_count == 4) try writer.writeBits(@intFromBool(tree.len[list[0]] == 1), 1);
}

/// A symbol of the code length alphabet: a length, or 16 or 17 for repeats, with extra bits.
const LengthToken = struct { symbol: u5, extra: u3 = 0 };

/// Writes a complex prefix code. At least two of the lengths are not 0.
fn writeCodeLengths(allocator: std.mem.Allocator, writer: *BitWriter, comptime symbols: usize, code_lengths: *const [symbols]u5) !void {
    // Decoders stop when the code is complete, so the zeros at the end are left out.
    var count: usize = symbols;
    while (code_lengths[count - 1] == 0) count -= 1;

    var token_buf: [symbols]LengthToken = undefined;
    var tokens: std.ArrayList(LengthToken) = .initBuffer(&token_buf);
    var previous: u5 = 8; // what symbol 16 repeats before any length is given
    var i: usize = 0;
    while (i < count) {
        const len = code_lengths[i];
        var run: usize = 1;
        while (i + run < count and code_lengths[i + run] == len) run += 1;
        i += run;
        if (len != 0 and len != previous) {
            tokens.appendAssumeCapacity(.{ .symbol = len });
            previous = len;
            run -= 1;
        }
        if (run < 3) {
            tokens.appendNTimesAssumeCapacity(.{ .symbol = len }, run);
        } else if (len == 0) {
            appendRepeat(&tokens, 17, 3, run);
        } else {
            appendRepeat(&tokens, 16, 2, run);
        }
    }

    const order = brotli.kCodeLengthCodeOrder;
    var tree: HuffmanTree(order.len) = .{};
    for (tokens.items) |token| tree.freq[token.symbol] += 1;
    try tree.build(allocator, 5);
    tree.genCodes();

    // Decoders stop when this code is complete too, which a code of one symbol never is.
    const single = std.mem.countScalar(u32, &tree.freq, 0) == tree.freq.len - 1;
    var stored: usize = order.len;
    if (!single) {
        while (tree.len[order[stored - 1]] == 0) stored -= 1;
    }
    const skipped: usize = if (tree.len[order[0]] != 0 or tree.len[order[1]] != 0) 0 else if (tree.len[order[2]] != 0) 2 else 3;
    try writer.writeBits(@intCast(skipped), 2);
    // The fixed code of the lengths 0 to 5, which `brotli.readCodeLengthCodeLength` reads.
    const bits = [6]u32{ 0b00, 0b0111, 0b011, 0b10, 0b01, 0b1111 };
    const bit_counts = [6]u5{ 2, 4, 3, 2, 2, 4 };
    for (order[skipped..stored]) |symbol| {
        try writer.writeBits(bits[tree.len[symbol]], bit_counts[tree.len[symbol]]);
    }
    if (single) tree.len = @splat(0); // the only symbol takes no bits
    for (tokens.items) |token| {
        try writer.writeBits(tree.code[token.symbol], tree.len[token.symbol]);
        if (token.symbol >= 16) try writer.writeBits(token.extra, if (token.symbol == 16) 2 else 3);
    }
}

/// Appends the tokens that repeat a length `run` times, at least 3. A token of `extra_bits` after
/// another one makes the count `(count - 2) << extra_bits` plus its own.
fn appendRepeat(tokens: *std.ArrayList(LengthToken), symbol: u5, comptime extra_bits: u2, run: usize) void {
    const first = tokens.items.len;
    var rest = run - 3;
    while (true) {
        const digit = rest & ((1 << extra_bits) - 1);
        tokens.appendAssumeCapacity(.{ .symbol = symbol, .extra = @intCast(digit) });
        rest >>= extra_bits;
        if (rest == 0) break;
        rest -= 1;
    }
    std.mem.reverse(LengthToken, tokens.items[first..]);
}

// =========================================================================
// Tests
// =========================================================================

fn expectRoundTrip(data: []const u8, max_size: usize) !void {
    const allocator = std.testing.allocator;
    const compressed = try compress(allocator, data);
    defer allocator.free(compressed);
    const decompressed = try brotli.decompress(allocator, compressed, data.len);
    defer allocator.free(decompressed);
    try std.testing.expectEqualSlices(u8, data, decompressed);
    try std.testing.expect(compressed.len <= max_size);
}

test "brotli encoder makes repetitive and skewed data smaller" {
    const allocator = std.testing.allocator;
    // Two meta-blocks.
    const data = try allocator.alloc(u8, max_block_len + (1 << 16));
    defer allocator.free(data);

    @memset(data, 'A');
    try expectRoundTrip(data, 200);

    for (0..data.len / 8) |i| std.mem.writeInt(u64, data[i * 8 ..][0..8], 1_711_500_000_000_000 + i * 1_000_000, .little);
    try expectRoundTrip(data, data.len / 2);

    // 16 random letters gain from their prefix code, which takes 4 of 8 bits, and from hardly any
    // match.
    var prng: std.Random.DefaultPrng = .init(7);
    for (data) |*byte| byte.* = 'a' + prng.random().uintLessThan(u8, 16);
    try expectRoundTrip(data, data.len * 60 / 100);
}

test "brotli encoder finds matches in 8-byte values after a stretch without any" {
    const allocator = std.testing.allocator;
    var prng: std.Random.DefaultPrng = .init(10);
    const random = prng.random();
    var endings: [200][5]u8 = undefined;
    for (&endings) |*ending| random.bytes(ending);

    const values = 1 << 15;
    // The start decides which byte of the values the longest steps come to.
    for (2000..2008) |start| {
        const data = try allocator.alloc(u8, start + 8 * values);
        defer allocator.free(data);
        random.bytes(data);
        for (0..values) |i| {
            data[start + 8 * i + 3 ..][0..5].* = endings[random.uintLessThan(usize, endings.len)];
        }
        try expectRoundTrip(data, data.len * 63 / 100);
    }
}

test "brotli encoder codes a distance by its place among the last four" {
    var last: LastDistances = .{ 4, 11, 15, 16 };
    for ([_]u32{ 100, 200, 300, 400 }) |distance| {
        try std.testing.expect(DistanceCode.init(distance, &last).symbol >= 16);
    }
    try std.testing.expectEqual(LastDistances{ 400, 300, 200, 100 }, last);
    try std.testing.expectEqual(3, DistanceCode.init(100, &last).symbol);
    try std.testing.expectEqual(LastDistances{ 100, 400, 300, 200 }, last);
    try std.testing.expectEqual(0, DistanceCode.init(100, &last).symbol);
    try std.testing.expectEqual(LastDistances{ 100, 400, 300, 200 }, last);
}

test "brotli encoder adds a few bytes to data that does not compress" {
    const allocator = std.testing.allocator;
    var prng: std.Random.DefaultPrng = .init(8);
    for ([_]usize{ 0, 1, 2, 3, 4, 5, 100, max_block_len - 1, max_block_len, max_block_len + 1, 3 * max_block_len }) |len| {
        const data = try allocator.alloc(u8, len);
        defer allocator.free(data);
        prng.random().bytes(data);
        try expectRoundTrip(data, len + 4 + 4 * (len / max_block_len + 1));
    }
}

test "brotli encoder keeps the last distances over an uncompressed meta-block" {
    // A decoder takes no distances from the middle block, which holds one short match.
    const allocator = std.testing.allocator;
    const data = try allocator.alloc(u8, 3 * max_block_len);
    defer allocator.free(data);
    var prng: std.Random.DefaultPrng = .init(9);
    prng.random().bytes(data);
    for ([_]usize{ 0, 2 }) |block| {
        for (data[block * max_block_len ..][0..max_block_len], 0..) |*byte, i| byte.* = data[i % 37];
    }
    @memcpy(data[max_block_len + 5000 ..][0..12], data[max_block_len + 1000 ..][0..12]);
    try expectRoundTrip(data, max_block_len + 1000);
}
