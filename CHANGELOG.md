# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

### Breaking changes
- Both writers, and with them the C and WASM writers, split data pages at about 1 MiB by default; they wrote one page per column chunk. With a null `max_page_size`, a page ends only at 64 Mi entries. `DynamicWriter.setMaxPageSize` takes `?usize`.
- `max_page_size` (default 128 MiB) also limits uncompressed and dictionary pages on read. Files that the writers of 0.3.0 wrote uncompressed, with a column above that size in one row group, need a raised `max_page_size`; `zp_row_reader_set_limits` raises it for the C and WASM row readers.
- The row API returns an error for a row group that claims no rows while its columns hold some, or that lacks column chunks. It returned no rows.
- An encoding that does not fit a column returns `error.UnsupportedEncoding` where it is set: `addColumn`, `addColumnNested`, `setPathProperties`, `setIntEncoding`, `setFloatEncoding`, and `Writer` init for `ColumnDef.value_encoding`. `.rle_dictionary` asks for a dictionary; BOOLEAN and FIXED_LEN_BYTE_ARRAY columns have none. `DynamicWriter` now accepts `.delta_length_byte_array` and `.delta_byte_array` for byte array columns and `.byte_stream_split` for fixed-length ones.
- The typed `Writer` applies `ColumnDef.value_encoding` to every leaf of every column, not only to flat FIXED_LEN_BYTE_ARRAY columns.
- Both writers refuse a map key that is an optional node.
- `DynamicWriter.beginList`, `beginStruct` and `beginMap` return `error.InvalidState` where the schema has no such container or the open map entry has its key and value. `setValue`, `setStructField` and `appendNestedValue` return `error.InvalidData` for a value nested deeper than 64 levels.
- The Arrow write refuses a column or nested field whose type only shares the storage of the schema's type, with `error.TypeMismatch`; its values were reinterpreted. It still converts small integers into wider ones, unsigned into signed by value, seconds into milliseconds, date64 into days, 32-bit and 64-bit offsets, any time zone name into a UTC timestamp, and a decimal of the same scale and no higher precision.
- `importSchemaFromArrow` and `zp_writer_set_schema` make a 16-byte fixed-size binary column a UUID only when its Arrow schema has the extension type `arrow.uuid`; they made every such column a UUID.
- The Arrow schema of a UUID column carries the extension type `arrow.uuid`, as PyArrow's does, so PyArrow imports the column as `uuid` and not as `fixed_size_binary[16]`.
- Dictionary-encoded Arrow arrays are refused with `error.UnsupportedType`; their indices were written as the data. `writeRowGroupFromArrow` returns `ArrowWriteError`.
- `zp_writer_write_row_group` refuses a batch with a null row, and `zp_writer_close` without a schema returns `ZP_ERROR_INVALID_STATE` (C and WASM).
- `pqi validate` ends with `Invalid` when the footer's row count differs from the sum of its row groups'. `pqi cat`, `head`, `count` and `stats` count the rows of the row groups.
- `pqi` names a nested column by its dotted path, such as `address.city`. `pqi column` rejects a name that several columns have, and lists their numbers and paths; `[2]` selects a column by its number. `pqi cat` and `head` show nested values in a table as JSON.
- A column whose number of rows differs from its row group's returns `error.InvalidRowCount` in the row API, `readColumns` and batches with `read_ahead`. Before, the row API filled missing rows with nulls and dropped extra ones.
- Reads refuse a column that decodes to more than 4 GiB (1 GiB on 32-bit targets) held at once, and row reads refuse more than 256 Mi values (rows times columns) per row group, with `error.AllocationLimitExceeded`. Raise the limits with `.limits`: `max_decoded_size` and `max_row_values`. C and WASM streams take `max_decoded_size` in `zp_stream_options`, and the C and WASM row readers take both limits in `zp_row_reader_set_limits`.
- `pqi cat` refuses to hold more than 256 Mi values (rows times columns) at once: those of a row group with `--json`, those of the file for a table. Raise the limit with `--max-values`.
- Arrow export writes 8-bit and 16-bit integer columns with 1 and 2 bytes per value, the width of their formats (`c`, `C`, `s`, `S`). Before, the buffers held 4-byte values, and Arrow consumers read wrong numbers. Zig code that read these buffers as `i32` must read the narrower type.
- Arrow export ignores a logical or converted type that the Parquet format does not allow on the column's physical type, and exports the physical type.
- `DynamicWriter.addRow` returns `error.InvalidData` for a nested value that does not fit its column's schema, also when a column whose schema does not allow null is not set. `setValue` returns `error.InvalidArgument` for a value that does not fit a flat column. The row stays current, so it can be corrected. Before, `flush` and `close` failed, and no later row could be written.
- `addRow` returns `error.InvalidState` while a nested value of the row is still being built, and the builders take no third value in a map entry. Before, the open value was stored as null and went into the next row, and a map entry with three values kept two of them, one with four was dropped.
- With a row limit, an error of the automatic flush is returned by the next `addRow`, `flush` or `close`, not by the `addRow` that added the row. An error of `addRow` means that the row was not added.
- `DynamicWriter.setKvMetadata` after `close` returns `error.InvalidState`, and so do the row calls before `begin` and after `close`.
- `writeColumn` and the other column writes of the typed `Writer` return `error.TypeMismatch` for a column of another shape, such as `writeColumn` on a list or map column.
- `writeNestedColumn` returns `error.TypeMismatch` for a value of another kind than the schema's, such as an integer for a list. Before, it wrote an empty list.
- Nested columns refuse a null list, map or struct where the schema has no optional node: `DynamicWriter.addRow` returns `error.InvalidData`, `writeNestedColumn` and Arrow batches `error.TypeMismatch`. Before, a null list or map was written as empty, and a null struct as a struct of nulls. This includes a nested column and a struct field that are not set; make them optional or set them.
- `writeRowGroupFromArrow` and `zp_writer_write_row_group` need one array for each column of the writer and one child for each struct field, with their names and in their order, and no column that is already written; another batch returns an error. Before, names were not compared: columns in another order were written to the wrong ones, and a struct field without a child of its name could be written as null. A batch with fewer columns was accepted, and the file could not be finished.
- A fixed-length column or leaf needs a length from 1 to 2147483647, and a nested schema is at most 64 levels deep and has fields in every struct, of different names: `Writer.initWithTarget` returns `error.InvalidSchema`, `DynamicWriter.addColumn` and `addColumnNested` return `error.InvalidArgument`. So do a struct column without fields and a map column without a value type in the typed `Writer`. `DynamicWriter.setBytes` returns `error.InvalidArgument` for more than 2147483647 bytes.
- Pages are filtered only by bounds in files that declare `column_orders`. Files written by 0.3.0 do not, so `readRowsFiltered` reads all their pages.
- Statistics of string columns and unsigned columns no longer set the deprecated `min` and `max` fields, only `min_value` and `max_value`.
- Zig API: the fields `limits` and `large_offsets` of `ArrowBatchReader` are replaced by `decode`. `ColumnFilter.evaluate` takes the column's `format.ColumnOrder`. Removed: `SchemaNode.computeLeafLevels`, `leafPhysicalTypes`, `nested.flattenValue`, `nested.assembleValues`, `nested.FlatColumn`, `nested.FlatColumns`, `nested.FlatColumnSlice` and `nested.NestedError`. The fields `current_offset`, `began`, `current_row`, `row_set` and `value_builders` of the writers and the type `ValueBuilder` are removed; use `hasBegun()` for `began`. Also removed from `DynamicWriter`: `num_columns`, `rows_in_current_group`, `target`, `column_buffers`, `column_types`, `column_type_lengths`, `column_logical_types`, `column_names_owned`, `column_codecs`, `column_props`, `column_required`, `column_schema_nodes`, `page_index_builders` and `page_index_on`; from `Writer`: `column_chunks`, `columns_written`, `num_physical_columns`, `geo_stats_builders` and `page_index_builders`. `GeospatialStatisticsBuilder` is removed, and `BoundingBoxBuilder` and `WkbGeometryBounder` take no allocator and have no `deinit`. `format.getColumnInfo` and `format.leafColumns` give only leaves that have a physical type. The `format` functions of `DecimalValue`, `Decimal`, `Interval` and `Optional` take a `*std.Io.Writer`.
- `DynamicWriter` writes a 12-byte column as INTERVAL only for `TypeInfo.interval`. Before, each fixed-length column of 12 bytes without a logical type, such as `TypeInfo.fixedBytes(12)`, became one.
- `ColumnDef.converted_type` applies only without a `logical_type`, as its description says. Before, it replaced the converted type of the logical type.
- Zig API: `DynamicReader.RowIterator.num_rgs` is removed; use `reader.getNumRowGroups()`.
- Zig API, `internals.writer`: `ByteArrayStatisticsBuilder`, `writeColumnChunkFromValues`, `writeColumnChunkWithEncoding`, `StatisticsBuilder.updateNullable`, `column_writer.DictHashContext` and `column_writer.values_writer` are removed. `StatisticsBuilder` and `PageIndexBuilder` take a `ColumnOrder`. `writeColumnChunkByteArrayOptionalWithEncoding`, the `Dict...` and `...WithPathArray` column chunk writers except the INT96 one, `writeDataPageWithEncoding`, the `writeDataPage*OptionalWithEncoding` and `writeDataPageByteArrayWithEncoding` functions and `encodeValuesWithEncoding`, `encodeByteArraysWithEncoding` and `encodeFixedByteArraysWithEncoding` are replaced by `writeColumnChunkOptionalWithEncoding`, `writeDataPage` and `encodeValues`. The column chunk writers take a `ValueEncoding`, the order and the limit of the bounds. `column_writer.NestedEncodingOpts` is removed. In `column_write_values.NestedEncodingOpts`, the field `values`, a `ValueEncoding`, replaces `use_dictionary`, `encoding`, `int_encoding`, `float_encoding`, `dictionary_size_limit`, `dictionary_cardinality_threshold` and `physical_type`. `rle_encoder.encodeBooleans` returns its runs after their 4-byte length.
- A footer whose parsed metadata takes more than 16 MiB plus 64 times its size returns `error.FooterTooLarge`.
- The Zig gzip and zstd decoders check the checksums in the data and return `error.DecompressionError` when they differ, as the C libraries do.
- The schema of an Arrow export gives timestamps with a TIMESTAMP_MILLIS or TIMESTAMP_MICROS converted type the time zone `UTC` (`tsm:UTC`, `tsu:UTC`), as PyArrow does. On import, a timestamp with any time zone is adjusted to UTC; before, only `UTC` was.
- `pqi validate` reports a row group above its read limit as not checked and ends with `Incomplete` (exit status 1), not `Invalid`.
- `pqi` prints control characters and invalid UTF-8 in file text as escapes (`\n`, `\u001b`, `\xff`); `pqi cat --json` replaces invalid UTF-8 with U+FFFD.
- `DynamicWriter.flush` and `close`, and the C and WASM row writers, return the cause of a failed column chunk, such as `error.UnsupportedCompression` (`ZP_ERROR_UNSUPPORTED`). They returned `error.WriteError` (`ZP_ERROR_IO`), which now means a write that the output refused. `DynamicWriterError` includes `ColumnWriteError`.
- A null in a required column of an Arrow batch is `ZP_ERROR_INVALID_ARGUMENT` in C and WASM; it was `ZP_ERROR_INVALID_DATA`.
- A memory writer whose buffer cannot grow returns `ZP_ERROR_OUT_OF_MEMORY` in C and WASM; it returned `ZP_ERROR_IO`. The write is final, as for a file.

### Fixed
- **Data loss:** the Zig zstd encoder could write wrong data for pages above 128 KiB, without an error. Releases 0.2.0 and 0.3.0, where this encoder is the default for `.zstd`, have the fault, and so have builds of 0.1.5 and 0.1.6 that select it (`zig-only`, `zig-zstd` without `zstd`, or `-Dprefer-zig` in 0.1.6). Write such files again from their source, or recover them: the encoder took each block to start with repeat offsets 1, 4 and 8, so a zstd decoder that sets them to these at the start of every block returns the data that was written.
- PyArrow could not read a dictionary-encoded column chunk with one distinct value, which `DynamicWriter` writes by default for a constant column.
- A column could be labelled with an encoding that its bytes did not have, and then no reader could read it. RLE-encoded booleans lacked their length prefix.
- `DynamicWriter.setValue`, `setStructField` and `appendNestedValue` copy the value they are given, at any depth, as `setBytes` does. They kept the caller's byte slices until the row group was written, so a reused buffer put wrong bytes in the file.
- TIME and TIMESTAMP in nanoseconds carried the converted type of microseconds, and `RowGroup.total_byte_size` held the compressed size instead of the uncompressed size.
- The most specific of path, column and writer that says whether to use a dictionary decides. A dictionary that exceeds its limits gives way to the encoding that the path or column names, else to the int or float encoding; flat columns wrote PLAIN.
- A decimal scale below 0 or above the precision is refused with `error.InvalidSchema` on Arrow import; the file could not be read.
- Flat map columns take Arrow keys and values of logical types in their own formats, and flat list columns take large lists.
- A C or WASM writer whose output refused the first write of the schema takes no new schema; it wrote a damaged file.
- With a null `max_page_size`, or one above 8 MiB, the writers could put more than 64 Mi entries in a page, which this library does not read. They end the page there. A list or map row of more entries returns `error.ValueTooLarge`.
- `PageHeader.serialize` left out the V2 data page header.
- `pqi` repeated a long group name for each leaf and column chunk, so a footer of 1 MB could print gigabytes. Where the paths of a listing take more than 16 MiB, it prints only the end of the longest paths, 256 bytes or more of each. `pqi cat` pads no table cell beyond 256 bytes.
- A DELTA_BYTE_ARRAY page whose values take more than 256 MiB could not be read at any limit. A raised `max_page_size` reads it.
- `zp_codec_supported` (C and WASM) returned 0 for gzip, LZ4 and brotli in builds that have only the Zig codecs, which read and write them.
- The WASM TypeScript declarations of the examples give `ZP_CODEC_BROTLI`, `ZP_CODEC_ZSTD` and `ZP_CODEC_LZ4_RAW` the values 4, 6 and 7. The freestanding WASM example's module exports the library's API again.
- `libparquet.h` says that limit errors are `ZP_ERROR_OUT_OF_MEMORY`, that buffers and callbacks must outlive open streams, that an Arrow writer takes one row group, and that the row group size has no effect on it.
- `pqi cat` (table) dropped rows when the footer's row count was lower than the row groups', and `pqi page-index` reported a file with damaged indexes as having none.
- The lz4 and C gzip decoders refuse data for a page declared as empty, and the C gzip decoder counts every member against the declared size. A V2 page that declares no value bytes no longer reads its stored bytes as values.
- An allocation failure leaked memory in a gzip write, and failed C opens leaked the footer or a file descriptor.
- README, COMPRESSION.md and the module documentation had samples that did not compile and said that page checksums are validated by default.
- The Zig gzip encoder wrote invalid data when a Huffman code needed more bits than deflate allows, which skewed data causes. Files written with it cannot be read back.
- The Zig brotli decoder returned wrong data or an error for valid data: 22-letter dictionary words, uppercase transforms of letters outside ASCII, dictionary words after more output than the window holds, a first block switch to the previous type, a last code near the end of the data, and dictionary words followed by " of the ".
- The Zig zstd decoder refused pages with a window above 8 MiB, among them every page above 8 MiB that the Zig encoder writes.
- The C gzip decoder (`c-gzip`) refused pages that compress more than 1000 times and pages above 256 MiB.
- Min and max statistics and the ColumnIndex of unsigned integers, FLOAT16 and decimals stored as bytes were in the order of the stored bytes, and readers skipped rows that match a filter. They are computed in the order of the column's type. Zero bounds of FLOAT, DOUBLE and FLOAT16 are written as -0.0 and +0.0, a column with a page of only NaN has no ColumnIndex, and INTERVAL, GEOMETRY, GEOGRAPHY and INT96 columns have no bounds.
- `readRowsFiltered` skipped pages that hold a match: it compared the bounds of unsigned and decimal columns as signed integers or plain bytes, dropped pages with a NaN for `!=`, and read an `i32` predicate on an INT64 column from the low 4 bytes of the bounds. A filter on an unsigned column takes the bits of the value.
- `pqi` prints unsigned values as unsigned, in bounds and in rows.
- A nested column with an optional node directly inside another one was written with more levels than its schema has, so that `[7, null]` read back as `[null, null]`.
- A column write of the typed `Writer` that failed could be followed by one that succeeded and left wrong data: a retried column read back values of the failed write, and a column refused for its row count could not be written again. Every operation of both writers now takes effect whole or not at all, and can be repeated. After a write that the output refused, every later write returns the output's error again, also `error.OutOfMemory` of a buffer that could not grow.
- `writeRowGroupFromArrow` and `zp_writer_write_row_group` write the batch whole or not at all. Before, a batch with an error in a later column kept the earlier ones, and the corrected batch was refused with `ColumnAlreadyWritten`.
- Arrow batches with nested columns return `error.OutOfMemory` and `error.IntegerOverflow` for these causes; both were `error.TypeMismatch`.
- In Arrow batches, a value that no row holds, such as one under a null struct or list, no longer fails the write when it is out of range. A null map key is refused; the bytes under it were written as the key.
- Lists of FLOAT16, fixed-size binary and decimals of more than 18 digits could not be written with a schema from `importSchemaFromArrow`.
- A nested struct with two fields of the same name was written with the values of the first in both; such a schema is refused.
- `DynamicWriter.setStructField` for a field that is already set replaces its value; the second value was ignored. A struct built as a map key got the field names of the struct in the map's value. `beginStruct` returns `error.InvalidState` where the schema has no struct.
- `Writer.close` after a write that the output refused returns the output's error, not `error.ColumnNotWritten`.
- An allocation failure could leave the `geo` metadata or the properties of a column path out of the file without an error.
- A nested struct without fields was written to a file that could not be read; it is refused.
- A nested schema with 128 or more definition levels, as 64 maps in each other give, panicked on write, and so did reading such a file.
- `DynamicWriter.setPathProperties` ignored the compression of a flat column.
- Arrow uint32 columns could not be written with a schema from `importSchemaFromArrow`, and uint64 values above 2^63 - 1 returned an error, also for unsigned columns. Columns that are not unsigned take the values as numbers, and one out of range is an error. Nested integers lost their width and sign.
- The Zig brotli encoder, the default for `.brotli`, stored the data uncompressed, while the documents claimed compression ratios for it. It compresses now. Two encoders that were never used and wrote invalid data are removed.
- Closing a WASM reader or writer opened on callbacks leaked their context.
- `TimestampInt96.fromMicros`, `fromMillis` and `fromSeconds` saturate; large values overflowed.
- Reading files with thousands of columns, `pqi stats` and `pqi column` looked up each column by walking the whole schema.
- `pqi column`, `rowgroups`, `size`, `page-index` and `schema` printed wrong or ambiguous names for the columns of files with nested columns.
- In a list of structs, a list or map field with several items moved the next field's first value into the previous row on write (`DynamicWriter`).
- DELTA_BINARY_PACKED encoding of integers whose differences overflow the column's type.
- Import of large lists (`+L`) nested in another type read their offsets as 32-bit.
- `DynamicWriter.addRow` adds nothing when a required column is not set; `flush` keeps the bytes of a row not yet added; `addColumn` copies the CRS of geometry and geography columns.
- `SchemaNode.buildFromElements` reads a repeated group with several fields as the list's element.
- `Uuid.parse` compiles, and so does printing a `DecimalValue`, `Decimal`, `Interval` or `Optional` with `{f}`.
- `pqi stats` crashed on files with nested columns.
- `pqi head`, `pqi cat` (table) and `pqi validate` read wide row groups a few columns at a time.
- A dictionary page shorter than its value count returns `error.EndOfData`; it returned `error.OutOfMemory`.
- `zp_row_reader_open_file` leaked an allocation when the file could not be opened.
- `DynamicReader.readColumns` and `columnBatches` ignored `DynamicReaderOptions.checksum` and checked no page. They follow it now, and `RowGroupOptions.checksum` and `BatchOptions.checksum` override it for one call. `zp_reader_set_checksum_validation` (C and WASM) asks for the check in row group reads and streams, which had no such option.
- `libparquet.a` links with gcc and clang. It is position-independent and holds the compiler runtime; the link failed with undefined references such as `__zig_probe_stack`, or because the executable is a PIE.
- The nested value calls and `zp_schema_*` functions of the C row writer, every row call of the WASM row writers, the freestanding stream calls and null pointer arguments left the message of an earlier error in `error_message`. Each records its own, with the same text in the C, WASI and freestanding APIs. A WASM stream reports a failed allocation before an index out of range, as in C.
- `DynamicWriter`, and with it the C and WASM row writers, writes the converted type of the logical type of each flat column; it wrote only the logical type. So do the leaves of flat list and struct columns of the typed `Writer`, and decimal leaves of its lists, structs and maps carry precision and scale. Both writers write the converted types of integers. Readers that know only converted types saw plain integers and bytes.
- The README told Zig projects to link the static library in addition to the module, which failed in release builds with the C codecs. The module is enough.
- A failed allocation in a codec returns `error.OutOfMemory` from every read and from the INT96 write; it was `error.DecompressionError` or `error.CompressionError`.
- The row reads return `error.IntegerOverflow` for a column chunk with a negative offset or size, as the Arrow reads do; they returned `error.InputOutput`.
- A DELTA_BYTE_ARRAY page whose values exceed the limit is refused before any value is allocated.
- With a dictionary cardinality threshold, a nested column of exactly 1,024 distinct values kept its dictionary, and a flat one did not.
- `SchemaNode.computeLevels` added up the levels of a struct's fields; it returns those of the deepest leaf.
- `pqi page-index` leaked the column index of a chunk without an offset index.
- INTERVAL leaves of nested columns were written as 12 plain bytes, also from C and WASM. `SchemaNode.interval()` makes such a node; `FixedLenType` and `TypeInfo` have a field `converted_type`.
- `SchemaNode.buildFromElements` lost the type of a leaf that has only a converted type, as files of older writers do.
- The typed `Writer` ignored `ColumnDef.converted_type` for the elements of a list column and the keys of a map column.

### Security
- A zstd page that holds more than it declares aborted the process; it returns `error.DecompressionError`.
- A `read_at` callback that reports more bytes than its buffer holds fails the read; the reader read outside the buffer (C and WASM).
- An Arrow array whose offset plus length exceeds the largest int64 is refused; it crashed the writer.
- Arrow batches with an array of the null type in a nested column, or with a list whose unused elements have no buffers, crashed the writer; the first is an error and the second is written.
- Memory errors: the C and WASM row readers freed uninitialised column names; the C codecs freed the output twice on corrupt data (`c-only` and `c-<codec>` builds); the WASM row readers freed the callback adapter twice when an open failed; the Arrow list and map writers freed unset rows after a value out of range; `PageIterator` freed page statistics twice; Arrow export could describe more data than a buffer holds.
- Panics and stack overflows: RLE runs of bit widths 25 to 31, damaged brotli data, nested LIST schemas, nested WKB collections, and malformed footers in `pqi`.
- Allocations and time: row counts, batch lists, string dictionaries, page index blobs and schema child counts are checked against the data; Thrift lists of the `stop` type are rejected.
- The brotli decoder could write tens of megabytes past the declared page size. On 32-bit targets, lengths in LZ4, DELTA_BYTE_ARRAY and WKB data could overflow the bounds checks.
- The dictionary encoder hashes values with a key: values chosen to collide made a write quadratic (92 s for 200,000 strings).
- CI actions are pinned to commits, Python packages to `uv.lock`, and only the release job can write to the repository.

## [0.3.0] - 2026-11-12

### Breaking changes
- **Zig 0.17 is required** (`minimum_zig_version = "0.17.0"`; CI uses 0.17.1). All file operations take an `io: std.Io` parameter.
- `readRowGroupAsArrow` is removed. Use `reader.readColumns(rg, options)` on a `DynamicReader`. The returned schema now describes only the columns read, in the order of `.columns`.
- Decimals use Arrow's decimal layout on read and write: decimal128 (`d:p,s`, 16 bytes) up to precision 38 and decimal256 (`d:p,s,256`) up to 76. Before, INT32 and INT64 decimals were exported with 4- or 8-byte values under the decimal128 format; PyArrow read 1.00 as 316912650112397582603894390785.00.
- Reads refuse a page whose decompressed size exceeds 128 MiB and a dictionary over 64 MiB with `error.AllocationLimitExceeded`. Raise the limits with `.limits` in `RowGroupOptions`, `BatchOptions` or `DynamicReaderOptions`, or `max_page_size` in `zp_stream_options`.
- Changing `write_page_index` after the first column write (`Writer`) or after `begin()` (`DynamicWriter`) returns `error.InvalidState`.
- In list, struct and map columns, writing `null` where the schema requires a value returns `NullInRequiredColumn`, and a value of another type than the column's returns `TypeMismatch`. Before, both were written with levels that did not match the values.
- `ColumnDef.fromSchemaNode` is removed; use `ColumnDef.fromNode`.
- `leaf_decoder.Leaf` stores definition and repetition levels as `u8` (`leaf_decoder.Level`).

### Added
- **Page index.** Read and write OffsetIndex and ColumnIndex (`write_page_index` on `Writer` and `DynamicWriter`). `DynamicReader.readRowsFiltered` reads only the pages whose min/max can match a `ColumnFilter`, for flat and nested columns. `pqi page-index` prints a file's page index.
- **Arrow batches.** `reader.columnBatches(options)` returns an `ArrowBatchReader` that reads a fixed number of rows per batch, across row groups, and reads pages as batches need them.
- **Parallel decoding.** `RowGroupOptions`, `BatchOptions` and `DynamicReaderOptions` take an optional `io: std.Io`; with `std.Io.Threaded`, columns and nested leaves decode on several threads. `BatchOptions.read_ahead = k` decodes k row groups ahead of the batches. Example: `examples/basic/src/06_threaded_read.zig`.
- `BatchOptions.large_offsets` reads byte arrays as Arrow `large_string`/`large_binary` (i64 offsets).
- `exportProjectedSchemaAsArrow` returns the Arrow schema of selected columns without reading data.
- `AllocationLimits` is exported and configurable per read.
- C and WASI: `zp_reader_get_stream_with_options` takes a `zp_stream_options` struct (columns, row groups, rows per batch, `ZP_STREAM_LARGE_OFFSETS`, threads, read-ahead, `max_page_size`). The struct starts with its size, so later fields can be added. The freestanding WASM build has `zp_reader_stream_init_with_options`, `zp_arrow_array_release` and `zp_arrow_schema_release`.
- C and WASM: `zp_row_reader_set_limits` sets the page, dictionary, column and value limits of a row reader.
- `max_page_size` on the typed `Writer`; nested columns are split into pages that start at a row.
- `ColumnDef.map_value_logical_type`.
- Root `Makefile` (`make test`, `make test-lib FILTER=...`, `make examples`, `make wasm`, `make validate-wild`).

### Changed
- Column chunks decode directly into Arrow-layout buffers through one decoder (`leaf_decoder`) for the Arrow and row APIs; row values reference those buffers instead of copying each byte array. Column benchmark on an M2 Max, 10 million rows: flat batches 149–153 ms (PyArrow 183), nested batches about 160 ms (PyArrow 164); 8 threads with read-ahead: flat 36–40 ms, nested 51–55 ms.
- The C API allocates its handles with `std.heap.smp_allocator`.
- Snappy decoding copies literals and back-references in blocks.

### Fixed
- Arrow write honours `ArrowArray.offset`; a sliced PyArrow batch was written with other rows.
- `importSchemaFromArrow` copies every name; nested names pointed into the caller's schema until close.
- A list with required elements, or a required struct field, was written with fixed definition levels and read back as nulls or other values; PyArrow could not open such files.
- A list of structs was written with the struct's field count on the repeated group; PyArrow reported "Malformed schema".
- Imported Arrow maps keep their key and value types; string keys were written as binary.
- A nested column whose values are all null keeps its schema type; it was written as INT32.
- The gzip encoder produced wrong output for inputs over 32 KiB and wrote past a stack buffer above 64 KiB.
- `zp_reader_close` with a stream open freed the reader under the stream, in the C, WASI and freestanding APIs. Readers now stay open until their last stream is released.
- The `bytes_between` page filter kept pages whose min was above the range.

### Security
Malformed files and Arrow input now return errors where they panicked, leaked or read outside buffers. A new test reads 3,612 damaged copies of the test files (15,997 reads) and fails on a panic or a leak. It runs in `zig build test`.
- Reads: DELTA_BINARY_PACKED, DELTA_BYTE_ARRAY and PLAIN byte-array length overflows; Thrift recursion depth, invalid types and collection sizes; schemas with typeless leaves or deep nesting; page indexes with overlapping ranges; footers that leaked on error.
- Allocations: column chunks, page buffers and page index blobs must lie within the file; at most 64Mi entries per page; DELTA_BYTE_ARRAY output at most 256 MiB per page; string reservations at most 16 times the chunk's bytes.
- Arrow input from C callers is validated before any buffer is read (lengths, offsets, buffer and child counts). Buffers are read without assuming alignment, which the Arrow C Data Interface does not require.

## [0.2.0] - 2026-04-07

### Changed
- **Pure Zig compression is now the default.** All five codecs (zstd, gzip, snappy, lz4, brotli) use pure Zig implementations out of the box. C/C++ backends are opt-in via `-Dcodecs=c-only` or individual `c-<codec>` tokens.
- `-Dcodecs=` token rename: Zig codecs are now plain `zstd`, `snappy`, `gzip`, `lz4`, `brotli`; C codecs are `c-zstd`, `c-snappy`, `c-gzip`, `c-lz4`, `c-brotli`
- Removed `-Dprefer-zig` build flag — Zig always wins when compiled in
- Dissolved `compress.experimental` namespace — Zig codec modules are now top-level
- Renamed `stable` codec preset to `c-only`
- Renamed codec source files: `zig_*.zig` → `*.zig`, `*.zig` (C) → `c_*.zig`

### Fixed
- All five Zig decompressors now treat `uncompressed_size` as a capacity hint only; actual decompressed bytes are returned regardless of hint value. Fixes decompression of files with bogus metadata hints (e.g. `large_string_map.brotli.parquet`)
- Brotli decompressor converted to `ArrayListUnmanaged` output — no longer pre-allocates to hint size
- Fixed pre-existing double-free in lz4 decompressor (errdefer + explicit free)
- Fixed `large_file` example: column count check compared physical schema leaves against logical columns (incorrect for nested types)

### Added
- Pure Zig LZ4 raw block codec with cross-implementation testing
- Pure Zig Brotli codec: full RFC 7932 decompressor + quality-0 compressor, with cross-implementation testing
- SortingColumn support: parse, serialize, and expose in writer API
- C→Zig direction added to all five codec cross-implementation round-trip tests
- Oversized hint test added to all five Zig decompressors

## [0.1.6] - 2026-04-04

### Added
- Experimental pure Zig gzip codec (`zig-gzip`) with full deflate encoder and cross-implementation testing
- Level-9 deflate encoder with LZ77 compression, Huffman tree building, and RLE tree descriptor encoding
- Concatenated gzip member support in the zig_gzip decompressor
- `-Dprefer-zig` build flag to select Zig codec implementations over C when both are available
- Cross-impl tests for concatenated gzip streams (C↔Zig interoperability)

### Changed
- Codec presets split: `all` includes experimental Zig implementations; `stable` for production use

## [0.1.5] - 2026-04-02

### Added
- Dual codec system: stable C/C++ implementations alongside experimental pure Zig compressors
- Experimental pure Zig zstd compressor (level 1, raw literals, predefined FSE tables)
- Experimental pure Zig snappy compressor and decompressor (full block format)
- `-Dcodecs=zig-zstd`, `-Dcodecs=zig-snappy`, `-Dcodecs=zig-only` build options
- `compress.experimental` API namespace for Zig codec implementations
- Cross-implementation test suites validating C↔Zig interoperability for zstd and snappy
- Write-path targeted tests for Zig zstd compressor (literals header boundaries, sequence count encoding, large LL/ML codes, large offsets, mixed block types, rep[0] gaps)
- COMPRESSION.md with codec details, build sizes, and API documentation

### Changed
- Stable C/C++ codecs remain default; dispatch falls back to Zig when stable is unavailable
- `supports_zstd` / `supports_snappy` build flags now cover both implementations

## [0.1.4] - 2026-03-28

### Changed
- Replace `-Dno_compression` with per-codec `-Dcodecs=` build option — enable any combination of zstd, snappy, gzip, lz4, brotli (default: all)

### Fixed
- Fix key-only map regression: fall back to list (Arrow C++ approach)

### Added
- Add validate-wild step to CI pipeline

## [0.1.3] - 2026-03-27

### Fixed
- Fix varint panic on malicious Thrift data in compact reader
- Fix errdefer undefined behavior and add checked arithmetic in core encodings
- Fix critical findings across multiple code review rounds (arrow_batch, column_decoder, column_writer, dynamic_reader, dynamic_writer)
- Remove dead branch in DictHashContext hash function

### Added
- Arrow write round-trip tests for arrow_batch hardening

## [0.1.2] - 2026-03-26

### Added
- REQUIRED column support in DynamicWriter via `TypeInfo.asRequired()` — non-nullable schema, write-time validation, no definition levels on disk

### Fixed
- Fix release script to update `zig fetch` URL in README for new versions

### Changed
- Document interop/ directory and missing subdirectories in test-files-arrow README

## [0.1.1] - 2026-03-25

### Added
- Test file pre-check in `zig build test` — fails early with a clear message instead of 52 FileNotFound errors

### Fixed
- Deduplicate `safeTypeLength` between column_decoder and dynamic_reader
- Fix incorrect file paths in AGENTS.md
- Document all pqi commands in README (count, column, rowgroups, size)
- Fix README feature claims: complete logical types list, clarify DataPage V2 and hardening

### Changed
- Reorder README features to lead with core capabilities
- Clean up CONTRIBUTING.md section ordering

## [0.1.0] - 2026-03-23

Initial release.

### Added
- Full read/write support for all Parquet physical types
- All standard encodings: PLAIN, RLE, DICTIONARY, DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY, DELTA_BYTE_ARRAY, BYTE_STREAM_SPLIT
- Nested types: LIST, MAP, STRUCT with arbitrary nesting depth
- Logical types: STRING, DATE, TIME, TIMESTAMP, DECIMAL, UUID, INT, FLOAT16, ENUM, JSON, BSON, INTERVAL, GEOMETRY, GEOGRAPHY
- Compression: zstd, gzip, snappy, lz4_raw, brotli
- DataPage V1 and V2 read support; write uses V1
- Runtime DynamicWriter and DynamicReader for schema-agnostic row I/O
- Column statistics (min/max/null_count)
- Page-level CRC32 checksums (written by default, validated on read)
- Key-value metadata read/write
- Column projection on DynamicReader
- Streaming RowIterator with C ABI support
- C ABI with Arrow C Data Interface (ArrowSchema, ArrowArray, ArrowArrayStream)
- WASM targets: wasm32-wasi (with compression) and wasm32-freestanding (no compression)
- `pqi` CLI: schema, head, cat, count, stats, rowgroups, size, column, validate
- Buffer, file, and callback I/O transports
- Hardening: safe casting, bounds checking, no `@intCast` on external data
- 219/219 pass rate on supported Apache parquet-testing files

[0.3.0]: https://github.com/akeating/zig-parquet/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/akeating/zig-parquet/compare/v0.1.6...v0.2.0
[0.1.7]: https://github.com/akeating/zig-parquet/compare/v0.1.6...v0.1.7
[0.1.6]: https://github.com/akeating/zig-parquet/compare/v0.1.5...v0.1.6
[0.1.5]: https://github.com/akeating/zig-parquet/compare/v0.1.4...v0.1.5
[0.1.4]: https://github.com/akeating/zig-parquet/compare/v0.1.3...v0.1.4
[0.1.3]: https://github.com/akeating/zig-parquet/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/akeating/zig-parquet/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/akeating/zig-parquet/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/akeating/zig-parquet/releases/tag/v0.1.0
