// Opens a malformed file through the host readers of the freestanding WASM module and checks
// that the failed opens free each allocation once: the module's allocator hands out memory
// that was freed twice to two owners.
//
//   zig build -Dwasm_freestanding
//   deno run --allow-read src/tests/wasm_failed_open.ts zig-out/bin/parquet_freestanding.wasm

import { readFileSync } from "node:fs";
import process from "node:process";

const malformed = new Uint8Array(64).fill(7);
let memory: WebAssembly.Memory;

const env = {
  host_read_at(_ctx: number, offsetLo: number, _offsetHi: number, ptr: number, len: number): number {
    const part = malformed.subarray(offsetLo, offsetLo + len);
    new Uint8Array(memory.buffer).set(part, ptr);
    return part.length;
  },
  host_size: (_ctx: number): bigint => BigInt(malformed.length),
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
