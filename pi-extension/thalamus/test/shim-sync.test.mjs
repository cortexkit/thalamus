import assert from "node:assert/strict";
import test from "node:test";
import { readFile, readdir } from "node:fs/promises";
import { shimFiles, sourceDirectory, copyDirectory } from "../../../scripts/sync-pi-shim.mjs";

test("shim_copies_match_the_shared_sources", async () => {
  const expectedFiles = [...shimFiles].sort();
  assert.deepEqual((await readdir(sourceDirectory)).sort(), expectedFiles, "sync manifest covers every neutral source");
  assert.deepEqual((await readdir(copyDirectory)).sort(), expectedFiles, "Pi shim contains only neutral copies");
  for (const file of shimFiles) {
    const source = await readFile(new URL(file, sourceDirectory));
    const copy = await readFile(new URL(file, copyDirectory));
    assert.ok(copy.equals(source), `${file} differs from its shared source in host-shim/neutral; run node scripts/sync-pi-shim.mjs`);
  }
});

test("neutral_shim_imports_stay_inside_the_copy_set", async () => {
  for (const file of shimFiles) {
    const text = await readFile(new URL(file, copyDirectory), "utf8");
    const imports = [...text.matchAll(/(?:from\s*|import\s*\()\s*["']([^"']+)["']/g)].map((match) => match[1]);
    for (const specifier of imports) {
      assert.ok(specifier.startsWith("node:") || (specifier.startsWith("./") && shimFiles.includes(specifier.slice(2))),
        `${file} imports non-neutral dependency ${specifier}`);
    }
  }
});
