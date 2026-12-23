# Codebase Hardening

Eliminating runtime panics when processing malformed or edge-case Parquet files.

## Philosophy

Zig's `@intCast` and array indexing are intentional "promises" that values are valid. In debug builds, violations panic; in release builds, they're undefined behavior. This is appropriate for trusted data but problematic when parsing untrusted external files.

Both reading and writing handle untrusted data:

- **Reading:** External files may be corrupted, maliciously crafted, use unsupported features, or hit unhandled edge cases.
- **Writing:** User code may provide out-of-range values, overflow-prone sizes, or schema mismatches.

The goal is to **return context-aware errors instead of panicking** for any malformed input, regardless of source.

## Safe Casting Module (`src/safe.zig`)

Centralized module replacing all `@intCast` on external data:

```zig
const safe = @import("safe.zig");

// Cast to usize — returns error if negative
const size = try safe.cast(page_header.uncompressed_page_size);

// Cast to specific type — returns error if out of range
const fixed_len = try safe.castTo(u32, type_length);

// Bounds-checked slice
const data = try safe.slice(buffer, offset, length);
```

Grep-verifiable: `rg "safe.cast" src/` audits all external data casts.

### `@intCast` Elimination Status

All production code uses `safe.cast()` — zero `@intCast` remaining:

| Area | Files | `@intCast` Count |
|------|-------|-----------------|
| Reader | `leaf_decoder.zig`, `parquet_reader.zig`, `dynamic_reader.zig`, `arrow_batch.zig`, `seekable_reader.zig` | 0 |
| Writer | `writer.zig`, `column_writer.zig`, `column_write_*.zig`, `row_writer.zig` | 0 |
| Encoding | `encoding/*.zig` | 0 |
| Thrift | `thrift/*.zig` | 0 |
| Format | `format/*.zig` | 0 |
| Compress | `compress/*.zig` | 0 |
| Arrow Batch | `arrow_batch.zig` | 0 |
| C API | `api/c/*.zig` | 0 |
| WASM API | `api/wasm/*.zig` | 0 |
| Other | `types.zig`, `arrow.zig`, `schema.zig` | 0 |
| Tests | `tests/*.zig`, `arrow_batch.zig` tests | ~96 (acceptable) |

### `catch unreachable` Policy

When a value is mathematically guaranteed to fit, `catch unreachable` is acceptable but **must** include an inline comment explaining the invariant:

```zig
// GOOD: invariant explained
const bit_idx: u3 = safe.castTo(u3, i % 8) catch unreachable; // i % 8 is strictly 0-7

// GOOD: refers to earlier check
if (value.len > std.math.maxInt(i32)) return error.ValueTooLarge;
const len = safe.castTo(i32, value.len) catch unreachable; // checked against maxInt(i32) above

// BAD: no explanation
const bit_idx: u3 = safe.castTo(u3, i % 8) catch unreachable;
```

## Fixes Applied

### Bounds Checks Before Slicing/Indexing

**Boolean decoding** (`src/encoding/plain.zig`):
Check `byte_idx < data.len` before accessing bool bit. Returns `EndOfData`.

**Level decoding** (`src/core/leaf_decoder.zig`):
Bounds checks before reading rep/def level length prefixes and data slices. Returns `EndOfData`.

**Value sections** (`src/core/leaf_decoder.zig`):
A value section shorter than the page's non-null entries need, or a delta-encoded page with fewer values than non-null entries, returns `EndOfData`. A dictionary index outside the dictionary, or a dictionary-encoded page without a dictionary, returns `InvalidPageData`. A dictionary bit width above 31 returns `InvalidBitWidth`.

**Page size underflow** (`src/reader/dynamic_reader.zig`):
Check `uncompressed_size >= rep_len + def_len` before subtraction. Returns `EndOfData`.

**Uuid/Interval slice-to-array conversion** (`src/reader/row_reader.zig`):
Call sites convert `[]const u8` from column decoder to fixed-size arrays (`[16]u8` for Uuid, `[12]u8` for Interval). Added length checks before the conversion to prevent out-of-bounds access on short data.

### Counts From the Footer and Page Headers

A count from the file sizes an allocation only after a check against the data:

- **Rows** (`src/core/dynamic_reader.zig`, `src/core/arrow_batch.zig`): the row block is allocated once a decoded column has the row group's row count, and batch lists grow with the rows decoded. In the row API, `readColumns` and batches with `read_ahead`, a column with another number of rows returns `InvalidRowCount`.
- **Decoded entries** (`src/core/leaf_decoder.zig`): run-length levels and dictionary indices expand without bound, so `AllocationLimits.max_decoded_size` limits the decoded bytes held for a column and `max_row_values` the values (rows times columns) of a row read. Both return `AllocationLimitExceeded`. No limit covers the decoded bytes of all columns of a read together.
- **Schema children** (`format.topLevelIndices`, `src/core/schema_tree.zig`, `src/core/schema.zig`): a child count above the elements left returns `InvalidSchema`, and each recursion has a depth limit.
- **Dictionary values, page index blobs, Thrift lists**: checked against the page, the file and the bytes left.
- **Footer structs** (`parseFooter` in `src/core/parquet_reader.zig`): a list element of one byte parses to a struct of hundreds of bytes, so the parsed metadata is limited to 16 MiB plus 64 times the footer's size. More returns `FooterTooLarge`.

`src/tests/malformed_input_test.zig` has a case for each.

### One Owner on Error

An `errdefer` beside an allocation frees it on every error return, so no error path frees it explicitly as well. A slice whose elements a `defer` frees is set to an empty value before the first statement that can fail.

### Integer Cast Safety

**Safe casting helpers** (`src/core/dynamic_reader.zig`):
- `safeRowCount(count) -> !usize` — validates i64 row count to usize

**Thrift reader** (`src/thrift/compact.zig`):
Length validation before `@intCast` in `readBinary` and `skip`. Bit-masking uses `@truncate` where semantically correct.

**RLE/Delta encoding** (`src/encoding/rle.zig`, `src/encoding/delta_binary_packed.zig`):
Shift amount validation in `readVarInt` (check before use). `std.math.cast` for header values. Bit width validation before shift operations.

### Type Conversion Safety

**Decimal.fromBytes** (`src/types.zig`):
Explicit bounds check that `raw_bytes.len <= 16` before copying into the fixed-size byte array. Returns `InvalidDecimalLength`. Previously assumed the caller would never pass more than 16 bytes — the subtraction `16 - raw_bytes.len` would underflow and `@memcpy` would write out of bounds.

**Int96.fromNanos Julian day** (`src/types.zig`):
Extreme nanosecond values produce day counts outside i32 range. Replaced `catch unreachable` with saturating `std.math.cast` that clamps to `maxInt(i32)` / `minInt(i32)`.

### Decompression Safety

Each decoder in `src/core/compress/` writes at most the page's declared size and returns `DecompressionError` for more. The Zig decoders return data that is shorter than declared, because some files declare too much (`large_string_map.brotli.parquet`); the C bindings refuse it. The gzip and zstd decoders check the checksums that the data holds. The C gzip binding refuses a page that declares more than 1032 times its compressed size, deflate's best ratio, before it allocates the output.

`malformed_input_test.zig` decodes damaged output of each encoder. What the C library accepts, the Zig decoder must decode to the same bytes.

**Concatenated gzip** (`src/compress/gzip.zig`):
Iterative decompression handles multiple concatenated gzip streams.

## Test Results

### Previously-Panicking Files

| File | Panic Type | Now Returns |
|------|------------|-------------|
| `alltypes_tiny_pages.parquet` | index out of bounds | Passes |
| `alltypes_tiny_pages_plain.parquet` | index out of bounds | Passes |
| `dms_test_table_LOAD00000001.parquet` | index out of bounds | Passes |
| `rle_boolean_encoding.parquet` | index out of bounds | Passes |
| `fixed_length_byte_array.parquet` | index out of bounds | `EndOfData` (malformed) |
| `nation.dict-malformed.parquet` | index out of bounds | `EndOfData` (malformed) |
| `ARROW-GH-41321.parquet` | integer overflow | `InvalidBitWidth` (malformed) |
| `ARROW-RS-GH-6229-DICTHEADER.parquet` | integer overflow | `InvalidPageSize` (malformed) |
| `yellow_tripdata_2023-01.parquet` | integer overflow | Passes |
| `concatenated_gzip_members.parquet` | segfault | Passes |

### Current Failures

`test-files-wild/README.md` lists the wild files that fail, with the error and the reason of each. Every failure is a proper error.

**Note on checksum failures:** The `pq validate` command enables CRC32 page checksum verification by default. Two wild files have intentionally corrupt checksums. The library default is `validate_page_checksum: false`, so library users are unaffected.

### Error Types

| Error | Meaning |
|-------|---------|
| `EndOfData` | Attempted to read past end of buffer |
| `InvalidBitWidth` | Bit width value > 31 |
| `InvalidPageSize` | Negative or overflow page size |
| `InvalidDecimalLength` | Decimal bytes exceed 16-byte limit |
| `SchemaParseError` | Invalid or unsupported schema structure |
| `PageChecksumMismatch` | Page CRC checksum verification failed |
| `UnsupportedCompression` | Compression codec not implemented |

### Validation

```bash
cd cli && ./validate-wild.sh        # Show failures only
cd cli && ./validate-wild.sh --all  # Show all results
cd zig-parquet && zig build test    # Unit tests
```

### Hashing Written Values

The dictionary encoder (`DictMap` in `src/core/column_writer.zig`) uses a keyed hash, because values chosen to collide in a fixed hash make it quadratic. The key comes from memory addresses, so it is not secret on WebAssembly or where address space randomization is off.

## Remaining Work

### Writer Input Validation

The writer receives user-provided data that needs validation at API boundaries:

```zig
if (num_rows > std.math.maxInt(i64)) return error.TooManyRows;
if (value.len > std.math.maxInt(i32)) return error.ValueTooLarge;
if (precision > 38) return error.InvalidPrecision;
```

Areas to audit:
- `Writer.writeRow` / `Writer.writeRows` — user data entry point
- `ColumnWriter.writeValues` — value encoding
- Page size calculations — potential overflow with large data

### Integer Arithmetic Overflow

Arithmetic on external values should use checked operations:

```zig
std.math.add(usize, a, b) catch return error.Overflow;
std.math.sub(usize, a, b) catch return error.Underflow;
```

## Guidelines for New Code

### Reader
1. **Never `@intCast` external data** — use `safe.cast` / `safe.castTo`
2. **Bounds-check before slicing** — `if (offset + len > data.len) return error.EndOfData`
3. **Use helpers** — `safe.cast`, `safe.castTo`, `safe.slice`, `safeRowCount`
4. **Specific errors** — `InvalidBitWidth` over generic `InvalidData`
5. **Comment `catch unreachable`** — explain the mathematical invariant

### Writer
1. **Validate at API boundary** — check sizes, counts, value ranges
2. **Checked arithmetic** — `std.math.add`/`mul` with error handling
3. **Validate schema constraints** — precision, scale, type lengths
4. **Clear errors** — `ValueTooLarge`, `TooManyRows`, `InvalidSchema`
5. **Read caller Arrow buffers through `align(1)` pointers** — the Arrow C Data Interface recommends aligned buffers but does not require them. `@alignCast` on such a buffer panics in safe builds and is undefined behaviour in `ReleaseFast`; it panicked on the Linux CI runner for an `[8]u8` test buffer read as `i32`.

### Auditing
```bash
rg "@intCast" src/ --type zig -c    # Should be 0 outside tests
rg "catch unreachable" src/ --type zig  # Each should have an invariant comment
rg "\[.*\.\.\]\[0\.\." src/ --type zig  # Check for unchecked slicing
rg "@alignCast\(.*buffers" src/core --type zig  # Should only appear in tests (caller buffers use align(1))
```
