import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { cleanModelText, exposeModelText, numberParts } from "../shim/tags.mjs";
import { apply, compile } from "../shim/view.mjs";

const vectors = JSON.parse(readFileSync(new URL("./vectors/opencode-tags.json", import.meta.url), "utf8"));
const marker = (message) => message.info.summary === true || message.parts.some((part) => part.type === "compaction");
const descriptors = (vector) => vector.messages.flatMap((message, index) => marker(message) ? [] : message.parts.map((part) => ({
  mid: message.info.id, role: message.info.role, part, tagRendered: vector.tag_rendered[index],
})));

// Rust serializes object keys in sorted order. Canonicalize keys only, leaving
// every string's bytes intact so whitespace and Unicode cleaning differences fail.
function canonical(value) {
  if (Array.isArray(value)) return value.map(canonical);
  if (value !== null && typeof value === "object") {
    return Object.fromEntries(Object.keys(value).sort().map((key) => [key, canonical(value[key])]));
  }
  return value;
}
const bytes = (value) => Buffer.from(JSON.stringify(canonical(value)), "utf8");

test("opencode_tag_vectors_match", () => {
  assert.equal(vectors.length, 17);
  for (const vector of vectors) {
    const exposed = structuredClone(vector.messages);
    exposed.forEach((message, index) => {
      if (message.info.role !== "assistant") return;
      for (const part of message.parts) {
        if (part.type === "text") part.text = exposeModelText(part.text, vector.tag_rendered[index]);
      }
    });
    const numbers = numberParts(vector.checkpoint, vector.cut_mid, descriptors(vector));
    const actual = { numbers, exposed };
    if (vector.tag_edits) {
      const rendered = structuredClone(vector.messages);
      apply(rendered, compile(0, vector.tag_edits));
      actual.rendered = rendered;
    }
    assert.deepEqual(bytes(actual), bytes(vector.expected), vector.name);
  }
});

const text = (mid, raw = "body") => ({ mid, role: "user", tagRendered: false, part: { id: mid, type: "text", text: raw } });

test("checkpoints_and_numbers_must_be_safe_nonnegative_integers", () => {
  for (const checkpoint of [-1, 0.5, 2 ** 53, NaN, Infinity, "0", undefined]) {
    assert.throws(() => numberParts(checkpoint, null, []), { code: "invalid_checkpoint" });
  }
  assert.deepEqual(numberParts(Number.MAX_SAFE_INTEGER - 1, null, [text("last")]), [Number.MAX_SAFE_INTEGER]);
  assert.deepEqual(numberParts(Number.MAX_SAFE_INTEGER, null, [text("empty", "")]), [null]);
  assert.throws(() => numberParts(Number.MAX_SAFE_INTEGER, null, [text("overflow")]), { code: "numbering_overflow" });
  assert.throws(() => numberParts(Number.MAX_SAFE_INTEGER - 1, null, [text("last"), text("overflow")]), { code: "numbering_overflow" });
});

test("a_missing_cut_is_refused_instead_of_numbering_another_prefix", () => {
  assert.throws(() => numberParts(12, "missing", [text("other")]), { code: "cut_missing" });
  assert.throws(() => numberParts(12, "missing", []), { code: "cut_missing" });
  assert.deepEqual(numberParts(12, "cut", [text("before"), text("cut"), text("after")]), [null, 13, 14]);
});

test("suffix_numbering_matches_a_rebuild_without_visiting_the_old_parts", () => {
  const all = [], numbers = [];
  let highest = 17;
  for (let step = 0; step < 1000; step++) {
    const suffix = [text(`m${step}`, step % 3 === 0 ? "" : "new")];
    const added = numberParts(highest, null, suffix);
    if (added[0] !== null) highest = added[0];
    all.push(...suffix);
    numbers.push(...added);
  }
  assert.deepEqual(numbers, numberParts(17, "m0", all));
});

test("cleaning_is_idempotent_and_uses_the_producing_run_flag", () => {
  for (const vector of vectors) {
    for (const message of vector.messages) {
      for (const part of message.parts) {
        if (part.type !== "text") continue;
        const cleaned = cleanModelText(part.text);
        assert.equal(cleanModelText(cleaned), cleaned);
        assert.equal(exposeModelText(part.text, false), part.text);
      }
    }
  }
});
