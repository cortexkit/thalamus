import assert from "node:assert/strict";
import { test } from "node:test";
import { readWindowsToken as readDirect } from "../index.ts";
import { readWindowsToken as readLoader } from "../loader/index.ts";

const token = "0123456789abcdef".repeat(4);
const handle = 0x1000144;

function pipe(chunks: string[], finalError = 109) {
  const pointers = new Map<number, Uint8Array | Uint32Array>();
  const closed: (number | string)[] = [];
  const ffi = {
    ptr(value: Uint8Array | Uint32Array) {
      const pointer = pointers.size + 1;
      pointers.set(pointer, value);
      return pointer;
    },
    dlopen(library: string) {
      assert.equal(library, "kernel32.dll");
      return {
        symbols: {
          ReadFile(raw: number, buffer: number, length: number, count: number, overlapped: null) {
            assert.equal(raw, handle);
            assert.equal(overlapped, null);
            const dest = pointers.get(buffer)!;
            const written = pointers.get(count)!;
            assert.ok(dest instanceof Uint8Array && written instanceof Uint32Array);
            assert.equal(dest.length, length);
            const chunk = chunks.shift();
            if (chunk === undefined) {
              written[0] = 0;
              return 0;
            }
            dest.set(Buffer.from(chunk, "latin1"));
            written[0] = chunk.length;
            return 1;
          },
          GetLastError: () => finalError,
          CloseHandle(raw: number) {
            closed.push(raw);
            return 1;
          },
        },
        close: () => { closed.push("library"); },
      };
    },
  };
  return { ffi, closed };
}

for (const [entry, read] of [["direct", readDirect], ["loader", readLoader]] as const) {
  test(`${entry} Windows reader assembles partial reads and treats a broken pipe as EOF`, () => {
    const { ffi, closed } = pipe(["\r\n", token.slice(0, 17), token.slice(17), "\n"]);
    assert.equal(read(handle, ffi), token);
    assert.deepEqual(closed, [handle, "library"]);
  });

  test(`${entry} Windows reader rejects read errors, malformed tokens and oversized input`, () => {
    for (const [chunks, error] of [[[token], 5], [["Z".repeat(64)], 109], [[token + " ".repeat(449)], 109]] as const) {
      const { ffi, closed } = pipe([...chunks], error);
      assert.throws(() => read(handle, ffi), { code: "invalid_launch_settings" });
      assert.deepEqual(closed, [handle, "library"]);
    }
  });
}
