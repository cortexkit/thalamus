import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import type { StoredRow } from "../host.ts";
import { RENDER_EPOCH_RESULT_EDITS, renderWithPlan } from "../render.ts";
import type { Message } from "../render.ts";
import type { HostPlan, PlanPart } from "../wire.ts";
import { fake } from "./fakes.ts";

type Block = { type: "text"; text: string } | { type: "image"; media_type: string; data: string };
type Vector = { name: string; stored: { status: string; content: string | Block[] }; edits: PlanPart["replace"]; rendered: { content?: Block[]; refused?: string } };
type Result = { type: string; value: string | { type: string; text: string; mediaType: string; data: string }[] };
const root = new URL("../../../crates/thalamus-harness-module/test-vectors/result-edits-v1/", import.meta.url);
const vectors = readFileSync(new URL("SHA256SUMS", root), "utf8").trim().split("\n").map((line) => {
  const [digest, file] = line.split("  ");
  const bytes = readFileSync(new URL(file!, root));
  assert.equal(createHash("sha256").update(bytes).digest("hex"), digest, file);
  return JSON.parse(bytes.toString()) as Vector;
});
assert.equal(vectors.length, 48);

function render(vector: Vector, epoch?: number): Result {
  const { status, content } = vector.stored;
  const result = status === "error" ? { type: "error", value: content }
    : typeof content === "string" ? { type: "text", value: content }
    : { type: "content", value: content.map((block) => block.type === "text" ? block
      : { type: "media", mediaType: block.media_type, data: block.data }) };
  const rows = fake<StoredRow[]>([{ id: "a", type: "assistant", content: [{ type: "tool", id: "call", name: "read", state: { status, input: {}, content: [] } }] }]);
  const messages = fake<Message[]>([
    { id: "a", role: "assistant", content: [{ type: "tool-call", id: "call", name: "read", input: {} }] },
    { role: "tool", content: [{ type: "tool-result", id: "call", name: "read", result }] },
  ]);
  const plan = fake<HostPlan>({ items: [{ item: "entry", mid: "a", parts: [{ id: "0", prefix: false, replace: vector.edits }] }], drop: {}, through: "a", last_tag: 0 });
  const rendered = renderWithPlan(messages, rows, plan, (text) => text, epoch);
  return fake<{ content: { result: Result }[] }>(rendered[1]).content[0]!.result;
}
function normalized(result: Result): Block[] {
  return typeof result.value === "string" ? [{ type: "text", text: result.value }]
    : result.value.map((block) => block.type === "text" ? { type: "text", text: block.text }
      : { type: "image", media_type: block.mediaType, data: block.data });
}
for (const vector of vectors) {
  test(`result-edits-v1: ${vector.name}`, () => {
    if (vector.rendered.refused) {
      assert.throws(() => render(vector, RENDER_EPOCH_RESULT_EDITS), { code: "plan_stale" });
    } else {
      const result = render(vector, RENDER_EPOCH_RESULT_EDITS);
      assert.deepEqual(normalized(result), vector.rendered.content);
      assert.equal(result.type === "error", vector.stored.status === "error");
    }
  });
}

test("result edits render epoch preserves the old view bytes and changes only a newly applied view", () => {
  const vector = vectors.find((vector) => vector.name === "text-image-output")!;
  const old = { type: "text", value: "summary" };
  for (const epoch of [1, 2, undefined]) assert.equal(JSON.stringify(render(vector, epoch)), JSON.stringify(old));
  assert.deepEqual(normalized(render(vector, RENDER_EPOCH_RESULT_EDITS)), vector.rendered.content);
});

test("a newer result render epoch uses the newest known rules", () => {
  // A rollback or an older host process can encounter a view applied by a newer build.
  const vector = vectors.find((vector) => vector.name === "text-image-output")!;
  const newest = render(vector, RENDER_EPOCH_RESULT_EDITS);
  assert.notEqual(JSON.stringify(newest), JSON.stringify(render(vector, 2)));
  assert.equal(JSON.stringify(render(vector, RENDER_EPOCH_RESULT_EDITS + 1)), JSON.stringify(newest));
});


test("a new result render epoch keeps the old plain text bytes when no attachment remains", () => {
  const output = vectors.find((vector) => vector.name === "text-image-output")!;
  const textOnly = { ...output, stored: { status: "completed", content: [{ type: "text" as const, text: "first" }, { type: "text" as const, text: "last" }] } };
  const cases = [textOnly, ...vectors.filter((vector) => ["string-output", "text-image-output-attachments-none", "text-image-attachments-none-output"].includes(vector.name))];
  for (const vector of cases) {
    assert.equal(JSON.stringify(render(vector, RENDER_EPOCH_RESULT_EDITS)), JSON.stringify(render(vector, 2)), vector.name);
    assert.deepEqual(render(vector, RENDER_EPOCH_RESULT_EDITS), { type: "text", value: "summary" });
  }
});
