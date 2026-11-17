// OpenCode 2.3.0's conversion of a failed or cut-off reply (`to-llm-message.ts`
// `assistant()` at v2.3.0), as restore.ts rebuilds it for rows kept below a marker under
// a view first served from render epoch 4, and for rows standing in for ones OpenCode
// hands the hook now. Each expected value is what 2.3.0's own code gives for the row.
import assert from "node:assert/strict";
import { test } from "node:test";
import type { ModelRef, StoredRow } from "../host.ts";
import { RENDER_EPOCH_CUT_REPLIES, RENDER_EPOCH_RESULT_EDITS } from "../render.ts";
import { conversionFor, restoreRow } from "../restore.ts";
import { fake } from "./fakes.ts";

const model = fake<ModelRef>({ providerID: "anthropic", id: "claude-opus-5-5" });
const restored = (row: StoredRow) => restoreRow(row, model, undefined, "restored", "2.3.0");

test("a view's render epoch picks the conversion of rows kept below its marker", () => {
  assert.equal(conversionFor(RENDER_EPOCH_RESULT_EDITS), "2.2.3");
  assert.equal(conversionFor(RENDER_EPOCH_CUT_REPLIES), "2.3.0");
  // An epoch newer than this plugin knows renders by its newest rules.
  assert.equal(conversionFor(RENDER_EPOCH_CUT_REPLIES + 1), "2.3.0");
});

test("a failed reply is kept up to its last local call that ran", () => {
  const row = fake<StoredRow>({
    id: "msg_f",
    type: "assistant",
    model: { providerID: "anthropic", id: "claude-opus-5-5" },
    error: { type: "provider.invalid-output", message: "stream ended" },
    content: [
      { type: "reasoning", text: "think", native: { signature: "s1" }, time: { created: 1, completed: 2 } },
      { type: "text", text: "a", native: { id: "t1" } },
      { type: "tool", id: "call_1", name: "bash", executed: false, time: { created: 3, ran: 4 },
        state: { status: "completed", input: { command: "ls" }, content: [{ type: "text", text: "ok" }] }, native: { id: "c1" } },
      { type: "reasoning", text: "more", time: { created: 5 } },
      { type: "tool", id: "call_2", name: "bash", executed: false, time: { created: 6 },
        state: { status: "streaming", input: "{\"command\":" } },
      { type: "text", text: "tail" },
    ],
  });
  assert.deepEqual(JSON.parse(JSON.stringify(restored(row))), [
    { id: "msg_f", role: "assistant", content: [
      { type: "reasoning", text: "think", providerMetadata: { anthropic: { signature: "s1" } } },
      { type: "text", text: "a", providerMetadata: { anthropic: { id: "t1" } } },
      { type: "tool-call", id: "call_1", name: "bash", input: { command: "ls" }, providerExecuted: false,
        providerMetadata: { anthropic: { id: "c1" } } },
    ] },
    { role: "tool", content: [
      { type: "tool-result", id: "call_1", name: "bash", providerExecuted: false,
        providerMetadata: { anthropic: { id: "c1" } }, result: { type: "text", value: "ok" } },
    ] },
  ]);
});

test("a stopped reply keeps its parts but not calls that never ran nor the last part's provider state", () => {
  const row = fake<StoredRow>({
    id: "msg_s",
    type: "assistant",
    model: { providerID: "anthropic", id: "claude-opus-5-5" },
    error: { type: "aborted", message: "stopped" },
    content: [
      { type: "text", text: "x", native: { id: "t1" } },
      { type: "tool", id: "call_3", name: "bash", executed: false, time: { created: 2 },
        state: { status: "streaming", input: "{\"a\":1" } },
      { type: "tool", id: "call_4", name: "edit", executed: false, time: { created: 3 },
        state: { status: "error", input: {}, error: { type: "tool.input.invalid", message: "bad" } }, native: { id: "c4" } },
      { type: "reasoning", text: "unfinished", time: { created: 4 } },
      { type: "text", text: "  ", native: { id: "t2" } },
    ],
  });
  assert.deepEqual(JSON.parse(JSON.stringify(restored(row))), [
    { id: "msg_s", role: "assistant", content: [
      { type: "text", text: "x", providerMetadata: { anthropic: { id: "t1" } } },
      { type: "tool-call", id: "call_4", name: "edit", input: {}, providerExecuted: false,
        providerMetadata: { anthropic: { id: "c4" } } },
    ] },
    { role: "tool", content: [
      { type: "tool-result", id: "call_4", name: "edit", providerExecuted: false, providerMetadata: { anthropic: { id: "c4" } },
        result: { type: "error", value: { error: { type: "tool.input.invalid", message: "bad" }, content: [] } } },
    ] },
  ]);
});

test("a reply that never finished withholds its last text's provider state", () => {
  const row = fake<StoredRow>({
    id: "msg_u",
    type: "assistant",
    model: { providerID: "anthropic", id: "claude-opus-5-5" },
    content: [{ type: "text", text: "partial", native: { id: "t1" } }],
  });
  assert.deepEqual(JSON.parse(JSON.stringify(restored(row))), [
    { id: "msg_u", role: "assistant", content: [{ type: "text", text: "partial" }] },
  ]);
});

test("an effort-only model switch is sent as OpenCode's effort marker", () => {
  const row = (variant: string, previous: string | undefined, id = "claude-opus-5-5") => fake<StoredRow>({
    id: "msg_m",
    type: "model-switched",
    model: { providerID: "anthropic", id, variant },
    ...(previous === undefined ? {} : { previous: { providerID: "anthropic", id: "claude-opus-5-5", variant: previous } }),
  });
  assert.deepEqual(JSON.parse(JSON.stringify(restored(row("xhigh", "high")))), [
    { role: "system", content: [{ type: "effort", effort: "xhigh", previous: "high" }] },
  ]);
  // The default variant names no effort.
  assert.deepEqual(JSON.parse(JSON.stringify(restored(row("default", "low")))), [
    { role: "system", content: [{ type: "effort", previous: "low" }] },
  ]);
  // A switch to another model, a variant that names no effort, or a first selection is no marker.
  assert.deepEqual(restored(row("high", "low", "claude-sonnet-5-5")), []);
  assert.deepEqual(restored(row("fast", "low")), []);
  assert.deepEqual(restored(row("high", undefined)), []);
  // OpenCode 2.2.3's form never carried it.
  assert.deepEqual(restoreRow(row("xhigh", "high"), model), []);
});

test("a finished reply is the same bytes under both conversions", () => {
  const row = fake<StoredRow>({
    id: "msg_ok",
    type: "assistant",
    finish: "tool-calls",
    model: { providerID: "anthropic", id: "claude-opus-5-5" },
    content: [
      { type: "reasoning", text: "r", native: { signature: "s" }, time: { created: 1, completed: 2 } },
      { type: "text", text: "" },
      { type: "text", text: "t", native: { id: "t" } },
      { type: "tool", id: "call_h", name: "web_search", executed: true, time: { created: 3, ran: 3 },
        state: { status: "completed", input: { q: "x" }, content: [{ type: "text", text: "hit" }] }, native: { id: "h" } },
      { type: "tool", id: "call_l", name: "bash", executed: false, time: { created: 4, ran: 5 },
        state: { status: "error", input: { command: "false" }, error: "exit 1", content: [] }, native: { id: "l" } },
    ],
  });
  for (const other of [model, fake<ModelRef>({ providerID: "anthropic", id: "claude-sonnet-5-5" }), fake<ModelRef>({ providerID: "openai", id: "gpt" })]) {
    for (const order of ["restored", "handed"] as const) {
      assert.equal(
        JSON.stringify(restoreRow(row, other, undefined, order, "2.3.0")),
        JSON.stringify(restoreRow(row, other, undefined, order, "2.2.3")),
        `${other.id} ${order}`,
      );
    }
  }
});

// OpenCode 2.2.3 sent the reasoning of a failed or interrupted reply back as plain text,
// which Anthropic refuses as reasoning extraction. Neither conversion may do that: the
// 2.2.3 form leaves such reasoning out, and the 2.3.0 form sends it only as reasoning.
test("no conversion sends a failed or interrupted reply's reasoning back as text", () => {
  const failed = fake<StoredRow>({
    id: "msg_a",
    type: "assistant",
    model: { providerID: "anthropic", id: "claude-opus-5-5" },
    error: { type: "aborted", message: "stopped" },
    content: [
      { type: "reasoning", text: "thinking", native: { signature: "s1" }, time: { created: 1, completed: 2 } },
      { type: "text", text: "ok", native: { id: "t1" } },
    ],
  });
  const interrupted = fake<StoredRow>({
    id: "msg_i",
    type: "assistant",
    model: { providerID: "anthropic", id: "claude-opus-5-5" },
    finish: "stop",
    content: [
      { type: "reasoning", text: "half a thought", time: { created: 1 } },
      { type: "text", text: "done" },
    ],
  });
  for (const conversion of ["2.2.3", "2.3.0"] as const) {
    for (const row of [failed, interrupted]) {
      const messages: Array<{ content: unknown }> = JSON.parse(JSON.stringify(restoreRow(row, model, undefined, "restored", conversion)));
      const parts = messages.flatMap((message): Array<{ type: string; text?: string }> =>
        Array.isArray(message.content) ? message.content : [{ type: "text", text: String(message.content) }]);
      const texts = parts.flatMap((part) => (part.type === "text" ? [part.text ?? ""] : []));
      assert.ok(!texts.some((text) => text.includes("thinking") || text.includes("half a thought")),
        `${conversion} sent reasoning as text: ${JSON.stringify(parts)}`);
    }
  }
  // The 2.2.3 form keeps the rest of the reply.
  assert.deepEqual(JSON.parse(JSON.stringify(restoreRow(failed, model, undefined, "restored", "2.2.3"))), [
    { id: "msg_a", role: "assistant", content: [{ type: "text", text: "ok" }] },
  ]);
});
