//! Parquet ↔ Arrow Batch API
//!
//! Runtime type dispatch for reading/writing row groups as Arrow arrays.
//! This is the bridge between Parquet's physical types and the Arrow C Data Interface.
//! The parts are in `arrow_batch/`.
//!
//! Functions:
//! - `exportSchemaAsArrow`: Convert Parquet FileMetaData schema to ArrowSchema
//! - `importSchemaFromArrow`: Convert ArrowSchema to Parquet ColumnDef[]
//! - `readColumns` (`DynamicReader.readColumns`): Decode a row group's columns into ArrowArray[]
//! - `writeRowGroupFromArrow`: Encode ArrowArray[] into a Parquet row group

const schema_export = @import("arrow_batch/export.zig");
const schema_import = @import("arrow_batch/import.zig");
const arrays = @import("arrow_batch/arrays.zig");
const row_group = @import("arrow_batch/row_group.zig");
const batch_reader = @import("arrow_batch/batch_reader.zig");
const write = @import("arrow_batch/write.zig");

pub const BatchError = error{
    OutOfMemory,
    InvalidArgument,
    UnsupportedType,
    InvalidSchema,
    InvalidMagic,
    FileTooSmall,
    FooterTooLarge,
    InputOutput,
    Unseekable,
    UnsupportedCompression,
    DecompressionError,
    UnsupportedEncoding,
    EndOfData,
    InvalidRowCount,
    InvalidPageSize,
    InvalidTypeLength,
    InvalidFieldType,
    IntegerOverflow,
    InvalidListType,
    ListTooLong,
    InvalidFieldId,
    NestingTooDeep,
    InvalidPhysicalType,
    InvalidRepetitionType,
    InvalidEncoding,
    InvalidCompressionCodec,
    PageChecksumMismatch,
    MissingPageChecksum,
    InvalidPageData,
    InvalidBitWidth,
    InvalidCompressionState,
    AllocationLimitExceeded,
    InvalidBitPackedLength,
};

pub const exportSchemaAsArrow = schema_export.exportSchemaAsArrow;
pub const exportProjectedSchemaAsArrow = schema_export.exportProjectedSchemaAsArrow;

pub const importSchemaFromArrow = schema_import.importSchemaFromArrow;
pub const freeImportedColumnDefs = schema_import.freeImportedColumnDefs;

pub const buffer_alignment = arrays.buffer_alignment;
pub const Buffer = arrays.Buffer;

pub const ReadResult = row_group.ReadResult;
pub const RowGroupOptions = row_group.RowGroupOptions;
pub const readColumns = row_group.readColumns;
pub const decodeFlatChunk = row_group.decodeFlatChunk;

pub const BatchOptions = batch_reader.BatchOptions;
pub const ArrowBatchReader = batch_reader.ArrowBatchReader;

pub const ArrowWriteError = write.ArrowWriteError;
pub const writeRowGroupFromArrow = write.writeRowGroupFromArrow;
pub const writeRowGroupFromBatch = write.writeRowGroupFromBatch;

test {
    _ = schema_export;
    _ = schema_import;
    _ = arrays;
    _ = row_group;
    _ = batch_reader;
    _ = write;
    _ = @import("arrow_batch/annotation.zig");
    _ = @import("arrow_batch/fits.zig");
    _ = @import("arrow_batch/write_values.zig");
    _ = @import("arrow_batch/tests.zig");
    _ = @import("arrow_batch/compare_test.zig");
}
