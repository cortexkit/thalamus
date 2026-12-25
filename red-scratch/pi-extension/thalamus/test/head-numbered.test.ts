import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

import { numberAfter } from "../head/numbered.ts";
import type { SessionEntry } from "../host.ts";

// One case of the shared vectors: entries after a checkpoint, and the number each of
// their contract parts takes (null for a part that takes none).
type Vector = {
  name: string;
  checkpoint: number;
  entries: SessionEntry[];
  parts: { mid: string; parts: [string, number | null][] }[];
};

// The module's mapping is tested against the same file
// (neutral::pi::tests::the_shared_numbering_vectors_hold).
const vectors: { cases: Vector[] } = JSON.parse(readFileSync(new URL("./vectors/neutral-numbering-pi.json", import.meta.url), "utf8"));

test("new_entries_are_numbered_as_the_module_numbers_them", () => {
  assert.ok(vectors.cases.length > 0);
  for (const vector of vectors.cases) {
    const numbers = numberAfter(vector.checkpoint, vector.entries);
    const expected = new Map(
      vector.parts
        .map((entry): [string, [string, number | null][]] => [entry.mid, entry.parts.filter(([, tag]) => tag !== null)])
        .filter(([, numbered]) => numbered.length > 0),
    );
    const actual = new Map([...numbers].map(([mid, parts]) => [mid, [...parts]]));
    assert.deepEqual(actual, expected, vector.name);
  }
});
