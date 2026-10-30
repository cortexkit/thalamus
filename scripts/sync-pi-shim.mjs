import { copyFile, mkdir, readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { resolve } from "node:path";

export const shimFiles = Object.freeze([
  "deadline.mjs", "digest.mjs", "events.mjs", "persist.mjs", "queue.mjs",
  "rides.mjs", "tags.mjs", "transport.mjs", "core.test.mjs",
]);
export const sourceDirectory = new URL("../opencode-plugin/thalamus/shim/neutral/", import.meta.url);
export const copyDirectory = new URL("../pi-extension/thalamus/shim/", import.meta.url);

// Copy whole files, including the neutral tests: neither imports nor bytes are
// rewritten, so both hosts exercise the same implementation and test assertions.
export async function syncPiShim({ check = false } = {}) {
  if (!check) await mkdir(copyDirectory, { recursive: true });
  const mismatches = [];
  for (const file of shimFiles) {
    const source = new URL(file, sourceDirectory), copy = new URL(file, copyDirectory);
    if (!check) await copyFile(source, copy);
    else {
      const expected = await readFile(source);
      let actual;
      try { actual = await readFile(copy); }
      catch (error) { if (error.code !== "ENOENT") throw error; }
      if (!actual?.equals(expected)) mismatches.push(file);
    }
  }
  if (mismatches.length) throw new Error(`Pi shim copies differ: ${mismatches.join(", ")}. Run node scripts/sync-pi-shim.mjs`);
  return shimFiles.length;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const args = process.argv.slice(2);
  if (args.some((arg) => arg !== "--check")) throw new Error("usage: node scripts/sync-pi-shim.mjs [--check]");
  const count = await syncPiShim({ check: args.includes("--check") });
  console.log(`${count} neutral shim files ${args.includes("--check") ? "match" : "copied"}`);
}
