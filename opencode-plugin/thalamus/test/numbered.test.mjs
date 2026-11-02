import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

import { numberAfter } from "../shim/numbered.mjs";

// The module's mapping is tested against the same file
// (neutral::opencode1::tests::the_shared_numbering_vectors_hold).
const vectors = JSON.parse(
  readFileSync(new URL("./vectors/neutral-numbering-opencode1.json", import.meta.url), "utf8"),
);

test("new_messages_are_numbered_as_the_module_numbers_them", () => {
  assert.ok(vectors.cases.length > 0);
  for (const vector of vectors.cases) {
    const numbers = numberAfter(vector.checkpoint, vector.messages);
    const expected = new Map(
      vector.entries
        .map((entry) => [entry.mid, entry.parts.filter(([, tag]) => tag !== null)])
        .filter(([, numbered]) => numbered.length > 0),
    );
    const actual = new Map([...numbers].map(([mid, parts]) => [mid, [...parts]]));
    assert.deepEqual(actual, expected, vector.name);
  }
});

test("numbering_continues_from_the_last_number_given", () => {
  const messages = [
    { info: { id: "u", role: "user" }, parts: [{ id: "a", type: "text", text: "x" }] },
    { info: { id: "m", role: "assistant" }, parts: [{ id: "b", type: "text", text: "y" }, { id: "c", type: "tool", state: { status: "running" } }] },
  ];
  const numbers = numberAfter(41, messages);
  assert.deepEqual([...numbers.get("u")], [["a", 42]]);
  assert.deepEqual([...numbers.get("m")], [["b", 43], ["c", 44]]);
});
