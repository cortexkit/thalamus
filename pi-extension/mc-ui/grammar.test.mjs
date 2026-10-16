import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { parse } from "./index.mjs";

const cases = JSON.parse(readFileSync(new URL("../../opencode-plugin/thalamus/mc-ui/grammar-cases.json", import.meta.url), "utf8"));
for (const row of cases) {
  test(row.name, () => {
    for (const host of row.host === "both" ? ["opencode", "pi"] : [row.host]) {
      assert.deepEqual(parse(host, row.command, row.args), row.expected, host);
    }
  });
}
