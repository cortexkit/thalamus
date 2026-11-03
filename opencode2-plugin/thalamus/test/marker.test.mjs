import assert from "node:assert/strict";
import { test } from "node:test";
import { createThalamus } from "../index.mjs";
import { restoreRow, unavailableAttachmentNote } from "../restore.mjs";

const model = { providerID: "anthropic", id: "claude-opus-5-5" };

test("a compaction the module asked for stores its text and checkpoint, with no kept tail", async () => {
  const checkpoint = { checkpoint: 12, through: "msg_a", session: "ses_1" };
  const thalamus = createThalamus({
    call: async (path) => (path === "/oc2/marker" ? { summary: "Earlier messages.", checkpoint } : {}),
  });
  const event = { sessionID: "ses_1" };
  await thalamus.compaction(event);
  assert.equal(event.result.summary, "Earlier messages.");
  assert.deepEqual(event.result.metadata.cortexkit_checkpoint, checkpoint);
  // Present but undefined: OpenCode would otherwise keep a text copy of the recent tail.
  assert.ok("keepID" in event.result.metadata);
  assert.equal(event.result.metadata.keepID, undefined);
});

test("a compaction the module didn't ask for is refused, so OpenCode makes no summary call", async () => {
  const thalamus = createThalamus({ call: async () => ({}) });
  const event = { sessionID: "ses_1" };
  await assert.rejects(thalamus.compaction(event), { code: "thalamus_compaction_refused" });
  assert.equal(event.result, undefined);
});

test("a stored user row restores as OpenCode renders it", () => {
  const row = { id: "msg_u", type: "user", text: "Hello.", metadata: { cortexkit_delivery: { mode: "idle_start" } } };
  assert.deepEqual(restoreRow(row, model), [{
    id: "msg_u",
    role: "user",
    content: [{ type: "text", text: "Hello." }],
    metadata: { cortexkit_delivery: { mode: "idle_start" } },
  }]);
});

test("an assistant row keeps provider state for its own model and pairs its tool result", () => {
  const row = {
    id: "msg_a",
    type: "assistant",
    model: { providerID: "anthropic", id: "claude-opus-5-5" },
    content: [
      { type: "reasoning", text: "thinking", native: { signature: "sig" }, time: { created: 1, completed: 2 } },
      { type: "tool", id: "call_1", name: "bash", executed: false,
        state: { status: "completed", input: { command: "ls" }, content: [{ type: "text", text: "out" }] } },
    ],
  };
  const [assistant, tool] = restoreRow(row, model);
  assert.deepEqual(assistant.content[0], {
    type: "reasoning", text: "thinking", providerMetadata: { anthropic: { signature: "sig" } },
  });
  assert.equal(assistant.content[1].type, "tool-call");
  assert.deepEqual(tool, { role: "tool", content: [{
    type: "tool-result", id: "call_1", name: "bash", providerExecuted: false, providerMetadata: undefined,
    result: { type: "text", value: "out" },
  }] });
  // Another model gets no provider state back.
  const [other] = restoreRow(row, { providerID: "openai", id: "gpt" });
  assert.equal(other.content[0].providerMetadata, undefined);
});

test("an image with no host media object becomes a fixed note", () => {
  const row = { id: "msg_u", type: "user", text: "See.", files: [{ mime: "image/png", data: "AAAA", name: "a.png", source: { type: "inline" } }] };
  const media = { asset: () => "none", unavailable: () => {} };
  const [message] = restoreRow(row, model, media);
  assert.deepEqual(message.content[1], { type: "text", text: unavailableAttachmentNote("a.png", "image/png") });
});
