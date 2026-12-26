import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

// opencode2-plugin/thalamus/test/catalog-trust.test.ts tests the check itself, for both.
test("the OpenCode plugin has the same check", () => {
  const here = dirname(fileURLToPath(import.meta.url));
  assert.equal(readFileSync(join(here, "../head/catalog-trust.ts"), "utf8"),
    readFileSync(join(here, "../../../opencode2-plugin/thalamus/catalog-trust.ts"), "utf8"));
});
