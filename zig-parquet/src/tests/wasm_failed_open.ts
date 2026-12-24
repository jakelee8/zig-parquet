// Opens files through the host callbacks of the freestanding WASM module and checks that
// - failed opens free each allocation once: the module's allocator hands out memory that was
//   freed twice to two owners;
// - closed handles free all memory: the module's memory does not grow;
// - a host_read_at that reports more bytes than its buffer holds fails the read;
// - a writer whose host_write refused a write takes no new schema, and a writer without a
//   schema has no file to close.
//
//   zig build -Dwasm_freestanding
//   deno run --allow-read src/tests/wasm_failed_open.ts zig-out/bin/parquet_freestanding.wasm
// Run it in the zig-parquet directory: it reads a file of test-files-arrow.

import { readFileSync } from "node:fs";
import process from "node:process";

const malformed = new Uint8Array(64).fill(7);
// A file with no columns and no rows: PAR1, the Thrift footer (version 1, a schema of one root
// without children, 0 rows, no row groups), its length, PAR1.
const footer = [0x15, 2, 0x19, 0x1c, 0x48, 1, 0x72, 0x15, 0, 0, 0x16, 0, 0x19, 0x0c, 0];
const magic = [0x50, 0x41, 0x52, 0x31];
const empty = new Uint8Array([...magic, ...footer, footer.length, 0, 0, 0, ...magic]);
let file = malformed;
let memory: WebAssembly.Memory;
let overReport = false;
let writeStatus = 0;
let writes = 0;

const env = {
  host_read_at(_ctx: number, offsetLo: number, _offsetHi: number, ptr: number, len: number): number {
    const part = file.subarray(offsetLo, offsetLo + len);
    new Uint8Array(memory.buffer).set(part, ptr);
    return overReport ? len + 1 : part.length;
  },
  host_size: (_ctx: number): bigint => BigInt(file.length),
  host_write: () => {
    writes++;
    return writeStatus;
  },
  host_close: () => 0,
};

const module = await WebAssembly.compile(readFileSync(process.argv[2]));
for (const open of ["zp_reader_open_host", "zp_row_reader_open_host"]) {
  const instance = await WebAssembly.instantiate(module, { env });
  const wasm = instance.exports as Record<string, (n: number) => number> & { memory: WebAssembly.Memory };
  memory = wasm.memory;
  const result = wasm[open](1);
  if (result >= 0) throw new Error(`${open} accepted a malformed file`);

  // Each size class of the allocator up to 256 bytes; the open's allocations are small.
  for (const size of [4, 12, 28, 60, 124, 252]) {
    const pointers = Array.from({ length: 8 }, () => wasm.zp_alloc(size));
    if (new Set(pointers).size !== pointers.length) {
      throw new Error(`${open} freed memory twice: allocations of ${size} bytes got ${pointers}`);
    }
  }
  console.log(`${open}: error ${-result}, no memory freed twice`);
}

file = empty;
for (const [open, close] of [
  ["zp_reader_open_host", "zp_reader_close"],
  ["zp_row_reader_open_host", "zp_row_reader_close"],
  ["zp_writer_open_host", "zp_writer_free"],
  ["zp_row_writer_open_host", "zp_row_writer_free"],
]) {
  const instance = await WebAssembly.instantiate(module, { env });
  const wasm = instance.exports as Record<string, (n: number) => number> & { memory: WebAssembly.Memory };
  memory = wasm.memory;
  let before = 0;
  for (let i = 0; i < 100_000; i++) {
    if (i === 100) before = memory.buffer.byteLength;
    const handle = wasm[open](1);
    if (handle < 0) throw new Error(`${open} failed with error ${-handle}`);
    wasm[close](handle);
  }
  const grown = memory.buffer.byteLength - before;
  if (grown > 0) throw new Error(`${open} and ${close} leaked: memory grew by ${grown} bytes`);
  console.log(`${open}, ${close}: no memory leaked`);
}

type Exports = Record<string, (...args: (number | null)[]) => number> & { memory: WebAssembly.Memory };

async function instantiate(): Promise<Exports> {
  const instance = await WebAssembly.instantiate(module, { env });
  const wasm = instance.exports as Exports;
  memory = wasm.memory;
  return wasm;
}

function expect(what: string, got: number, want: number): void {
  if (got !== want) throw new Error(`${what}: status ${got}, not ${want}`);
}

{
  const wasm = await instantiate();
  file = new Uint8Array(readFileSync("../test-files-arrow/basic/basic_types_plain_uncompressed.parquet"));
  const reader = wasm.zp_reader_open_host(1);
  const stream = wasm.zp_reader_stream_init(reader);
  if (reader < 0 || stream < 0) throw new Error(`open failed: ${reader}, ${stream}`);
  const array = wasm.zp_alloc(64);
  const schema = wasm.zp_alloc(48);
  overReport = true;
  expect("zp_reader_stream_get_next after an over-report", wasm.zp_reader_stream_get_next(stream, array, schema), 3);
  overReport = false;
  console.log("a host_read_at that over-reports: the read fails");
}

{
  const wasm = await instantiate();
  // wasm32 layout of ArrowSchema: format, name and metadata pointers, then the i64 flags at
  // 16 and n_children at 24, and the children and dictionary pointers at 32 and 36.
  const alloc = (bytes: number[]): number => {
    const ptr = wasm.zp_alloc(bytes.length);
    new Uint8Array(memory.buffer).set(bytes, ptr);
    return ptr;
  };
  const arrowSchema = (format: string, children: number[]): number => {
    // All allocations come first: one can grow the memory, which detaches earlier views.
    const [formatPtr, namePtr] = [format, "x"].map((s) => alloc([...new TextEncoder().encode(s), 0]));
    const childPointers = alloc(new Array(4 * children.length + 4).fill(0));
    const ptr = alloc(new Array(48).fill(0));
    const view = new DataView(memory.buffer);
    children.forEach((child, i) => view.setUint32(childPointers + 4 * i, child, true));
    view.setUint32(ptr, formatPtr, true);
    view.setUint32(ptr + 4, namePtr, true);
    view.setBigInt64(ptr + 24, BigInt(children.length), true);
    view.setUint32(ptr + 32, childPointers, true);
    return ptr;
  };
  const root = arrowSchema("+s", [arrowSchema("i", [])]);

  const unused = wasm.zp_writer_open_host(1);
  expect("zp_writer_close without a schema", wasm.zp_writer_close(unused), 7);

  const writer = wasm.zp_writer_open_host(1);
  writeStatus = 1;
  expect("zp_writer_set_schema with a refused write", wasm.zp_writer_set_schema(writer, root), 3);
  writeStatus = 0;
  writes = 0;
  expect("zp_writer_set_schema after a refused write", wasm.zp_writer_set_schema(writer, root), 7);
  expect("writes after a refused write", writes, 0);
  console.log("writers: no close without a schema, no new schema after a refused write");
}
