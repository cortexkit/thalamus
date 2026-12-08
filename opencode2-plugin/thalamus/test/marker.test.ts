import assert from "node:assert/strict";
import { test } from "node:test";
import type { ModelRef, SessionCompaction, StoredRow, ToolCallPart } from "../host.ts";
import { createThalamus } from "../index.ts";
import { restoreRow } from "../restore.ts";
import type { ModuleCall } from "../wire.ts";
import { fake } from "./fakes.ts";

const model = fake<ModelRef>({ providerID: "anthropic", id: "claude-opus-5-5" });

test("a compaction the module asked for stores its text and checkpoint, with no kept tail", async () => {
  const checkpoint = { checkpoint: 12, through: "msg_a", session: "ses_1" };
  const thalamus = createThalamus({
    call: fake<ModuleCall>(async (path: string) => (path === "/oc2/marker" ? { summary: "Earlier messages.", checkpoint } : {})),
  });
  const event = fake<SessionCompaction>({ sessionID: "ses_1" });
  await thalamus.compaction(event);
  assert.ok(event.result?.metadata);
  assert.equal(event.result.summary, "Earlier messages.");
  assert.deepEqual(event.result.metadata.cortexkit_checkpoint, checkpoint);
  // Present but undefined: OpenCode would otherwise keep a text copy of the recent tail.
  assert.ok("keepID" in event.result.metadata);
  assert.equal(event.result.metadata.keepID, undefined);
});

test("a compaction the module didn't ask for is refused, so OpenCode makes no summary call", async () => {
  const thalamus = createThalamus({ call: fake<ModuleCall>(async () => ({})) });
  const event = fake<SessionCompaction>({ sessionID: "ses_1" });
  await assert.rejects(thalamus.compaction(event), { code: "thalamus_compaction_refused" });
  assert.equal(event.result, undefined);
});

test("a stored user row restores as OpenCode renders it", () => {
  const row = fake<StoredRow>({ id: "msg_u", type: "user", text: "Hello.", metadata: { cortexkit_delivery: { mode: "idle_start" } } });
  assert.deepEqual(restoreRow(row, model), [{
    id: "msg_u",
    role: "user",
    content: [{ type: "text", text: "Hello." }],
    metadata: { cortexkit_delivery: { mode: "idle_start" } },
  }]);
});

test("an assistant row keeps provider state for its own model and pairs its tool result", () => {
  const row = fake<StoredRow>({
    id: "msg_a",
    type: "assistant",
    model: { providerID: "anthropic", id: "claude-opus-5-5" },
    content: [
      { type: "reasoning", text: "thinking", native: { signature: "sig" }, time: { created: 1, completed: 2 } },
      { type: "tool", id: "call_1", name: "bash", executed: false,
        state: { status: "completed", input: { command: "ls" }, content: [{ type: "text", text: "out" }] } },
    ],
  });
  const [assistant, tool] = restoreRow(row, model);
  assert.ok(assistant && Array.isArray(assistant.content));
  assert.deepEqual(assistant.content[0], {
    type: "reasoning", text: "thinking", providerMetadata: { anthropic: { signature: "sig" } },
  });
  assert.equal((assistant.content[1] as ToolCallPart).type, "tool-call");
  assert.deepEqual(tool, { role: "tool", content: [{
    type: "tool-result", id: "call_1", name: "bash", providerExecuted: false, providerMetadata: undefined,
    result: { type: "text", value: "out" },
  }] });
  // Another model gets no provider state back.
  const [other] = restoreRow(row, fake<ModelRef>({ providerID: "openai", id: "gpt" }));
  assert.ok(other && Array.isArray(other.content));
  assert.equal((other.content[0] as { providerMetadata?: unknown }).providerMetadata, undefined);
});

test("a failed tool call restores its result as OpenCode's error value", () => {
  const row = fake<StoredRow>({
    id: "msg_b",
    type: "assistant",
    model: { providerID: "anthropic", id: "claude-opus-5-5" },
    content: [
      { type: "tool", id: "call_2", name: "bash", executed: false,
        state: { status: "error", input: { command: "ls" }, error: "tool_not_selected",
          content: [{ type: "text", text: "partial" }] } },
    ],
  });
  const [, tool] = restoreRow(row, model);
  // What OpenCode 2.2.3's `ToolResultPart.make` gives for the same call
  // (to-llm-message.ts `toolResult`, then messages.ts `ToolResultValue.make`).
  assert.deepEqual(tool, { role: "tool", content: [{
    type: "tool-result", id: "call_2", name: "bash", providerExecuted: false, providerMetadata: undefined,
    result: { type: "error", value: { error: "tool_not_selected", content: [{ type: "text", text: "partial" }] } },
  }] });
});

// A restored image goes to OpenCode as its payload and type, which OpenCode's
// `Message.make` turns into its own `Media.Asset` after the hook. It does that only for a
// message carrying `metadata`, so a restored user row carries some even when its stored
// row has none.
test("an image restores as its payload and type, in a message carrying metadata", () => {
  const row = fake<StoredRow>({ id: "msg_u", type: "user", text: "See.", files: [{ mime: "image/png", data: "AAAA", name: "a.png", source: { type: "inline" } }] });
  assert.deepEqual(restoreRow(row, model), [{
    id: "msg_u",
    role: "user",
    content: [{ type: "text", text: "See." }, { type: "media", media: "AAAA", filename: "a.png", mediaType: "image/png" }],
    metadata: {},
  }]);
});
