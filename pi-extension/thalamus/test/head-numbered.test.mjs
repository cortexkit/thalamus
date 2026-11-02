import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

import { numberAfter } from "../head/numbered.mjs";

// The module's mapping is tested against the same file
// (neutral::pi::tests::the_shared_numbering_vectors_hold).
const vectors = JSON.parse(readFileSync(new URL("./vectors/neutral-numbering-pi.json", import.meta.url), "utf8"));

test("new_entries_are_numbered_as_the_module_numbers_them", () => {
  assert.ok(vectors.cases.length > 0);
  for (const vector of vectors.cases) {
    const numbers = numberAfter(vector.checkpoint, vector.entries);
    const expected = new Map(
      vector.parts
        .map((entry) => [entry.mid, entry.parts.filter(([, tag]) => tag !== null)])
        .filter(([, numbered]) => numbered.length > 0),
    );
    const actual = new Map([...numbers].map(([mid, parts]) => [mid, [...parts]]));
    assert.deepEqual(actual, expected, vector.name);
  }
});
