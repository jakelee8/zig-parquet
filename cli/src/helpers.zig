const std = @import("std");
const parquet = @import("parquet");

/// Prints an error to stderr and ends the command with status 1.
pub fn fail(io: std.Io, comptime format: []const u8, args: anytype) !noreturn {
    var buf: [4096]u8 = undefined;
    var file_writer = std.Io.File.stderr().writerStreaming(io, &buf);
    try file_writer.interface.print(format, args);
    try file_writer.interface.flush();
    std.process.exit(1);
}

/// Opens the file of a command, or ends the command.
pub fn openFile(io: std.Io, file_path: []const u8) !std.Io.File {
    return std.Io.Dir.cwd().openFile(io, file_path, .{}) catch |err|
        try fail(io, "Error: Cannot open file '{s}': {}\n", .{ file_path, err });
}

/// Reads the metadata of `file`, or ends the command.
pub fn openReader(allocator: std.mem.Allocator, io: std.Io, file: std.Io.File, options: parquet.DynamicReaderOptions) !parquet.DynamicReader {
    return parquet.openFileDynamic(allocator, file, io, options) catch |err|
        try fail(io, "Error: Cannot read parquet file: {}\n", .{err});
}

/// Text that comes from a file, for `{f}`. Control characters and bytes that are not valid
/// UTF-8 are written as escapes, so a file cannot send escape sequences to the terminal.
pub fn text(bytes: []const u8) Text {
    return .{ .bytes = bytes };
}

pub const Text = struct {
    bytes: []const u8,

    pub fn format(self: Text, writer: *std.Io.Writer) std.Io.Writer.Error!void {
        var chars: CharIterator = .{ .bytes = self.bytes };
        while (chars.next()) |char| {
            const code = char.code orelse {
                try writer.print("\\x{x:0>2}", .{char.bytes[0]});
                continue;
            };
            switch (code) {
                '\n' => try writer.writeAll("\\n"),
                '\r' => try writer.writeAll("\\r"),
                '\t' => try writer.writeAll("\\t"),
                else => if (isControl(code)) {
                    try writer.print("\\u{x:0>4}", .{code});
                } else {
                    try writer.writeAll(char.bytes);
                },
            }
        }
    }
};

/// Whether `code` is a C0 control, DEL or a C1 control.
pub fn isControl(code: u21) bool {
    return code < 0x20 or (code >= 0x7f and code < 0xa0);
}

/// The characters of `bytes`. A byte that starts no valid UTF-8 sequence is returned alone,
/// with a null `code`.
pub const CharIterator = struct {
    bytes: []const u8,

    pub const Char = struct { bytes: []const u8, code: ?u21 };

    pub fn next(self: *CharIterator) ?Char {
        if (self.bytes.len == 0) return null;
        const char = decodeFirst(self.bytes);
        self.bytes = self.bytes[char.bytes.len..];
        return char;
    }

    fn decodeFirst(bytes: []const u8) Char {
        const invalid: Char = .{ .bytes = bytes[0..1], .code = null };
        const len = std.unicode.utf8ByteSequenceLength(bytes[0]) catch return invalid;
        if (len > bytes.len) return invalid;
        const code = std.unicode.utf8Decode(bytes[0..len]) catch return invalid;
        return .{ .bytes = bytes[0..len], .code = code };
    }
};

/// The leaf columns of a file, in the order of a row group's column chunks. Every command that
/// shows or selects a leaf takes its name from here.
pub const Leaves = struct {
    arena: std.heap.ArenaAllocator,
    schema: []const parquet.format.SchemaElement,
    columns: []const parquet.format.ColumnInfo,
    positions: parquet.internals.schema_utils.LeafPositions,
    /// The most bytes of a path that a listing prints, before their escapes.
    max_path_bytes: usize,

    /// A listing whose paths take at most this many bytes prints them whole. A group's name is
    /// in the path of each of its leaves, so a footer of 1 MB can stand for gigabytes of paths.
    const max_listing_bytes = 16 * 1024 * 1024;
    /// A path of at most this length is printed whole in every listing.
    const min_path_bytes = 256;

    /// `row_groups` are those whose column chunks the command lists; a command that lists the
    /// leaves only gives none.
    pub fn init(allocator: std.mem.Allocator, schema: []const parquet.format.SchemaElement, row_groups: []const parquet.format.RowGroup) !Leaves {
        var arena: std.heap.ArenaAllocator = .init(allocator);
        errdefer arena.deinit();
        const a = arena.allocator();
        const columns = try parquet.format.leafColumns(a, schema);
        const positions = try parquet.internals.schema_utils.leafPositions(a, schema);
        return .{
            .arena = arena,
            .schema = schema,
            .columns = columns,
            .positions = positions,
            .max_path_bytes = try maxPathBytes(a, schema, positions, row_groups),
        };
    }

    fn maxPathBytes(
        arena: std.mem.Allocator,
        schema: []const parquet.format.SchemaElement,
        positions: parquet.internals.schema_utils.LeafPositions,
        row_groups: []const parquet.format.RowGroup,
    ) !usize {
        // The path length of each element. A parent stands before its children.
        const lengths = try arena.alloc(u64, schema.len);
        for (schema, positions.parents, lengths) |element, parent, *length| {
            length.* = element.name.len;
            if (parent != 0) length.* += lengths[parent] + 1;
        }
        var leaf_bytes: u64 = 0;
        for (positions.leaves) |leaf| leaf_bytes += lengths[leaf];
        var chunk_bytes: u64 = 0;
        var chunks: usize = 0;
        for (row_groups) |rg| {
            const named = @min(rg.columns.len, positions.leaves.len);
            chunks += named;
            for (positions.leaves[0..named]) |leaf| chunk_bytes += lengths[leaf];
        }
        if (@max(leaf_bytes, chunk_bytes) <= max_listing_bytes) return std.math.maxInt(usize);
        return @max(min_path_bytes, max_listing_bytes / @max(positions.leaves.len, chunks));
    }

    pub fn deinit(self: *Leaves) void {
        self.arena.deinit();
    }

    /// The name of column chunk `index` in a listing, for `{f}`.
    pub fn path(self: *const Leaves, index: usize) Path {
        return .{ .leaves = self, .index = index, .max_bytes = self.max_path_bytes };
    }

    /// As `path`, for a command that prints the name once: it is never cut.
    pub fn wholePath(self: *const Leaves, index: usize) Path {
        return .{ .leaves = self, .index = index, .max_bytes = std.math.maxInt(usize) };
    }

    pub fn column(self: *const Leaves, index: usize) ?parquet.format.ColumnInfo {
        return if (index < self.columns.len) self.columns[index] else null;
    }

    /// The dotted path of a leaf, from the root's child to the leaf. It is read from the schema
    /// each time: a copy per leaf would hold the names of its groups over and over.
    pub const Path = struct {
        leaves: *const Leaves,
        index: usize,
        max_bytes: usize,

        /// Writes the path escaped as `text` does, or "?" for a chunk without a leaf: a row
        /// group can hold more chunks than the schema has leaves. Of a path longer than
        /// `max_bytes`, it writes "…" and the end.
        pub fn format(self: Path, writer: *std.Io.Writer) std.Io.Writer.Error!void {
            if (self.index >= self.leaves.positions.leaves.len) return writer.writeAll("?");
            var chain: [parquet.internals.schema_utils.LeafPositions.max_path_len]usize = undefined;
            var len: usize = 0;
            var element = self.leaves.positions.leaves[self.index];
            var room = self.max_bytes;
            // The bytes left out at the start of the first name that is written.
            var skipped: usize = 0;
            while (true) {
                const name = self.leaves.schema[element].name;
                chain[len] = element;
                len += 1;
                if (name.len > room) {
                    skipped = name.len - room;
                    // Not inside a UTF-8 character, which has at most three continuation bytes.
                    for (0..3) |_| {
                        if (skipped < name.len and name[skipped] & 0xc0 == 0x80) skipped += 1;
                    }
                    try writer.writeAll("…");
                    break;
                }
                element = self.leaves.positions.parents[element];
                if (element == 0) break;
                room = (room - name.len) -| 1;
            }
            while (len > 0) {
                len -= 1;
                try text(self.leaves.schema[chain[len]].name[skipped..]).format(writer);
                skipped = 0;
                if (len > 0) try writer.writeAll(".");
            }
        }

        /// Whether the path, unescaped, is `name`. The column must have a leaf.
        pub fn eql(self: Path, name: []const u8) bool {
            var rest = name;
            var element = self.leaves.positions.leaves[self.index];
            while (true) {
                const last = self.leaves.schema[element].name;
                if (!std.mem.endsWith(u8, rest, last)) return false;
                rest = rest[0 .. rest.len - last.len];
                element = self.leaves.positions.parents[element];
                if (element == 0) return rest.len == 0;
                rest = std.mem.cutSuffix(u8, rest, ".") orelse return false;
            }
        }
    };
};

/// The rows of a file: those of its row groups, which are what a read takes them from. The
/// footer's own total can differ (`pqi validate` reports that).
pub fn rowCount(row_groups: []const parquet.format.RowGroup) error{InvalidRowCount}!u128 {
    var total: u128 = 0;
    for (row_groups) |rg| total += std.math.cast(u64, rg.num_rows) orelse return error.InvalidRowCount;
    return total;
}

/// What pqi says when a read meets one of the reader's limits. The reader's one error does not
/// say which of them it was.
pub const limit_exceeded = "a page, a column or the row values exceed what pqi reads at once";

/// Ends the command after a read met a limit.
pub fn exitAtLimit(io: std.Io) !noreturn {
    try fail(io, "Error: " ++ limit_exceeded ++ "\n", .{});
}

/// Values that `ColumnReads` reads at once: they take about 800 MB.
const values_per_read = 32 * 1024 * 1024;

/// Reads the first `num_columns` top-level columns of a row group a few at a time, so that a
/// wide row group stays below the reader's limit on the values of one read.
pub const ColumnReads = struct {
    allocator: std.mem.Allocator,
    reader: *parquet.DynamicReader,
    row_group: usize,
    num_columns: usize,
    next_column: usize = 0,

    /// The rows of the row group with some of its columns: column `first_column + i` is
    /// `rows[r].values[i]`. Free it with `deinit`.
    pub const Part = struct {
        allocator: std.mem.Allocator,
        first_column: usize,
        rows: []parquet.Row,

        pub fn deinit(self: Part) void {
            for (self.rows) |row| row.deinit();
            self.allocator.free(self.rows);
        }
    };

    pub fn next(self: *ColumnReads) !?Part {
        const left = self.num_columns - self.next_column;
        if (left == 0) return null;
        // A negative row count is an error of the read below.
        const rows = parquet.safe.cast(self.reader.getRowGroupNumRows(self.row_group)) catch 0;
        const limit = @min(values_per_read, self.reader.limits.max_row_values);
        const indices = try self.allocator.alloc(usize, @min(left, @max(1, limit / @max(rows, 1))));
        defer self.allocator.free(indices);
        for (indices, self.next_column..) |*index, column| index.* = column;
        const part: Part = .{
            .allocator = self.allocator,
            .first_column = self.next_column,
            .rows = try self.reader.readRowsProjected(self.row_group, indices),
        };
        self.next_column += indices.len;
        return part;
    }
};

pub fn codecToString(codec: parquet.format.CompressionCodec) []const u8 {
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

pub fn physicalTypeToString(t: parquet.format.PhysicalType) []const u8 {
    return switch (t) {
        .boolean => "BOOLEAN",
        .int32 => "INT32",
        .int64 => "INT64",
        .int96 => "INT96",
        .float => "FLOAT",
        .double => "DOUBLE",
        .byte_array => "BYTE_ARRAY",
        .fixed_len_byte_array => "FIXED_LEN_BYTE_ARRAY",
    };
}

pub fn repetitionToString(r: ?parquet.format.RepetitionType) []const u8 {
    return switch (r orelse .required) {
        .required => "REQUIRED",
        .optional => "OPTIONAL",
        .repeated => "REPEATED",
    };
}

pub fn encodingToString(e: parquet.format.Encoding) []const u8 {
    return switch (e) {
        .plain => "PLAIN",
        .plain_dictionary => "PLAIN_DICTIONARY",
        .rle => "RLE",
        .bit_packed => "BIT_PACKED",
        .delta_binary_packed => "DELTA_BINARY_PACKED",
        .delta_length_byte_array => "DELTA_LENGTH_BYTE_ARRAY",
        .delta_byte_array => "DELTA_BYTE_ARRAY",
        .rle_dictionary => "RLE_DICTIONARY",
        .byte_stream_split => "BYTE_STREAM_SPLIT",
    };
}

/// Writes the physical type, the logical type if any, and the repetition of a leaf column,
/// such as `BYTE_ARRAY/STRING (OPTIONAL)`.
pub fn printColumnType(writer: *std.Io.Writer, leaf: parquet.format.ColumnInfo) !void {
    try writer.writeAll(physicalTypeToString(leaf.physicalType()));
    if (leaf.element.logical_type) |lt| {
        var buf: [64]u8 = undefined;
        try writer.print("/{f}", .{text(lt.toDetailedString(&buf))});
    }
    try writer.print(" ({s})", .{repetitionToString(leaf.element.repetition_type)});
}

/// Writes the names of `encodings`, separated by commas.
pub fn printEncodings(writer: *std.Io.Writer, encodings: []const parquet.format.Encoding) !void {
    for (encodings, 0..) |encoding, i| {
        if (i > 0) try writer.writeAll(", ");
        try writer.writeAll(encodingToString(encoding));
    }
}

pub fn printFileSize(writer: *std.Io.Writer, bytes: u64) !void {
    const units = [_][]const u8{ "B", "KB", "MB", "GB", "TB" };
    var size: f64 = @floatFromInt(bytes);
    var unit_idx: usize = 0;

    while (size >= 1024 and unit_idx < units.len - 1) {
        size /= 1024;
        unit_idx += 1;
    }

    if (unit_idx == 0) {
        try writer.print("{} {s}", .{ bytes, units[0] });
    } else {
        try writer.print("{d:.1} {s}", .{ size, units[unit_idx] });
    }
}

pub fn formatFileSize(writer: *std.Io.Writer, bytes: u64) !void {
    try writer.writeAll("Size: ");
    try printFileSize(writer, bytes);
    try writer.writeAll("\n");
}

/// Prints a min or max value of the leaf column `column`, or its bytes in hex without one.
pub fn printStatValue(writer: *std.Io.Writer, value: ?[]const u8, column: ?parquet.format.ColumnInfo) !void {
    const bytes = value orelse {
        try writer.writeAll("null");
        return;
    };

    const leaf = column orelse return printHex(writer, bytes);
    const unsigned = parquet.format.isUnsigned(leaf.element.logical_type, leaf.element.converted_type);

    switch (leaf.physicalType()) {
        .int32 => try printStatInt(i32, writer, bytes, unsigned),
        .int64 => try printStatInt(i64, writer, bytes, unsigned),
        .float => try printStatFloat(f32, writer, bytes),
        .double => try printStatFloat(f64, writer, bytes),
        .boolean => {
            if (bytes.len >= 1) {
                try writer.writeAll(if (bytes[0] != 0) "true" else "false");
            } else {
                try writer.writeAll("?");
            }
        },
        .byte_array, .fixed_len_byte_array => {
            if (isPrintableString(bytes)) {
                try writer.print("\"{s}\"", .{bytes});
            } else if (bytes.len <= 16) {
                try printHex(writer, bytes);
            } else {
                try writer.print("({} bytes)", .{bytes.len});
            }
        },
        .int96 => {
            try writer.print("({} bytes)", .{bytes.len});
        },
    }
}

/// An integer statistic, or its bytes in hex when there are too few.
fn printStatInt(comptime T: type, writer: *std.Io.Writer, bytes: []const u8, unsigned: bool) !void {
    if (bytes.len < @sizeOf(T)) return printHex(writer, bytes);
    const val = std.mem.readInt(T, bytes[0..@sizeOf(T)], .little);
    if (unsigned) {
        try writer.print("{}", .{@as(@Int(.unsigned, @bitSizeOf(T)), @bitCast(val))});
    } else {
        try writer.print("{}", .{val});
    }
}

/// A floating-point statistic, or its bytes in hex when there are too few.
fn printStatFloat(comptime T: type, writer: *std.Io.Writer, bytes: []const u8) !void {
    if (bytes.len < @sizeOf(T)) return printHex(writer, bytes);
    const val: T = @bitCast(std.mem.readInt(@Int(.unsigned, @bitSizeOf(T)), bytes[0..@sizeOf(T)], .little));
    if (std.math.isNan(val)) {
        try writer.writeAll("NaN");
    } else if (std.math.isInf(val)) {
        try writer.writeAll(if (val < 0) "-inf" else "inf");
    } else if (@abs(val) > 1e10 or (@abs(val) < 1e-4 and val != 0)) {
        try writer.print("{e:.4}", .{val});
    } else {
        try writer.print("{d:.4}", .{val});
    }
}

pub fn printHex(writer: *std.Io.Writer, bytes: []const u8) !void {
    try writer.print("0x{x}", .{bytes});
}

pub fn isPrintableString(bytes: []const u8) bool {
    if (bytes.len == 0) return true;
    if (bytes.len > 100) return false;
    for (bytes) |b| {
        if (b < 0x20 or b > 0x7e) return false;
    }
    return true;
}
