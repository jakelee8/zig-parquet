// Opens files through the host callbacks of the freestanding WASM module and checks that
// - failed opens free each allocation once: the module's allocator hands out memory that was
//   freed twice to two owners;
// - closed handles free all memory: the module's memory does not grow.
//
//   zig build -Dwasm_freestanding
//   deno run --allow-read src/tests/wasm_failed_open.ts zig-out/bin/parquet_freestanding.wasm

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

const env = {
  host_read_at(_ctx: number, offsetLo: number, _offsetHi: number, ptr: number, len: number): number {
    const part = file.subarray(offsetLo, offsetLo + len);
    new Uint8Array(memory.buffer).set(part, ptr);
    return part.length;
  },
  host_size: (_ctx: number): bigint => BigInt(file.length),
  host_write: () => 0,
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
