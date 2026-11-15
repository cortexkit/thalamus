import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import type { SessionEntry } from "../host.ts";
import { RENDER_EPOCH_RESULT_EDITS, renderWithPlan } from "../head/plan.ts";
import type { Row } from "../head/plan.ts";
import type { HostPlan, PlanPart } from "../wire.ts";
import { fake } from "./fakes.ts";
import type { Observed } from "./fakes.ts";

type Block = { type: "text"; text: string } | { type: "image"; media_type: string; data: string };
type Vector = { name: string; stored: { status: string; content: string | Block[] }; edits: PlanPart["replace"]; rendered: { content?: Block[]; refused?: string } };
const root = new URL("../../../crates/thalamus-harness-module/test-vectors/result-edits-v1/", import.meta.url);
const vectors = readFileSync(new URL("SHA256SUMS", root), "utf8").trim().split("\n").map((line) => {
  const [digest, file] = line.split("  ");
  const bytes = readFileSync(new URL(file!, root));
  assert.equal(createHash("sha256").update(bytes).digest("hex"), digest, file);
  return JSON.parse(bytes.toString()) as Vector;
});
assert.equal(vectors.length, 48);

function render(vector: Vector, epoch?: number): Observed {
  const { status, content } = vector.stored;
  const blocks = typeof content === "string" ? content : content.map((block) => block.type === "text" ? block
    : { type: "image", mimeType: block.media_type, data: block.data });
  const row = (id: string, message: unknown): Row => ({ id, entry: fake<SessionEntry>({ id, type: "message", message }) });
  const rows = [
    row("a", { role: "assistant", content: [{ type: "toolCall", id: "call", name: "read", arguments: {} }] }),
    row("r", { role: "toolResult", toolCallId: "call", toolName: "read", content: blocks, isError: status === "error" }),
  ];
  const plan = fake<HostPlan>({ items: [{ item: "entry", mid: "a", parts: [{ id: "call", prefix: false, replace: vector.edits }] }], drop: {}, through: "r", last_tag: 0 });
  const options = { clean: (text: string) => text, toMessages: (entry: SessionEntry) => entry.type === "message" ? [entry.message] : [], epoch };
  return renderWithPlan(rows, plan, options).messages[1] as Observed;
}
function normalized(result: Observed): Block[] {
  return result.content.map((block: Observed) => block.type === "text" ? { type: "text", text: block.text }
    : { type: "image", media_type: block.mimeType, data: block.data });
}
for (const vector of vectors) {
  test(`result-edits-v1: ${vector.name}`, () => {
    if (vector.rendered.refused) {
      assert.throws(() => render(vector, RENDER_EPOCH_RESULT_EDITS), { code: "plan_stale" });
    } else {
      const result = render(vector, RENDER_EPOCH_RESULT_EDITS);
      assert.deepEqual(normalized(result), vector.rendered.content);
      assert.equal(result.isError, vector.stored.status === "error");
    }
  });
}

test("result edits render epoch preserves the old view bytes and changes only a newly applied view", () => {
  // Pi already kept images on output-only edits. Its old positional bug needs two text
  // items and an attachment selected after the removed text to distinguish the epochs.
  const vector = vectors.find((vector) => vector.name === "text-image-text-image-output-attachments-one")!;
  const old = [{ type: "text", text: "summary" }];
  for (const epoch of [1, 2, undefined]) assert.equal(JSON.stringify(render(vector, epoch).content), JSON.stringify(old));
  assert.deepEqual(normalized(render(vector, RENDER_EPOCH_RESULT_EDITS)), vector.rendered.content);
  const outputOnly = vectors.find((vector) => vector.name === "text-image-output")!;
  assert.deepEqual(render(outputOnly, 2), render(outputOnly, RENDER_EPOCH_RESULT_EDITS));
});

test("a newer result render epoch uses the newest known rules", () => {
  // A rollback or an older host process can encounter a view applied by a newer build.
  const vector = vectors.find((vector) => vector.name === "text-image-text-image-output-attachments-one")!;
  const newest = render(vector, RENDER_EPOCH_RESULT_EDITS);
  assert.notEqual(JSON.stringify(newest), JSON.stringify(render(vector, 2)));
  assert.equal(JSON.stringify(render(vector, RENDER_EPOCH_RESULT_EDITS + 1)), JSON.stringify(newest));
});
