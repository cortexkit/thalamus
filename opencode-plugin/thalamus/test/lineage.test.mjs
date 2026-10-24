import assert from "node:assert/strict";
import test from "node:test";
import { createWindow } from "../shim/window.mjs";
import { createShim } from "../shim/index.mjs";
import { createCost } from "../shim/cost.mjs";
import { createQueue } from "../shim/queue.mjs";

const initial = { lineage: "root", first_ordinal: 0, cut: null, render_tags: true, checkpoint: 0,
  view: { view_version: 0, edits: [] } };
const user = (id) => ({ info: { id, role: "user" }, parts: [{ id: `${id}-text`, type: "text", text: id }] });
const answer = (id) => ({ info: { id, role: "assistant", time: { completed: 1 } }, parts: [
  { id: `${id}-call`, type: "tool", callID: id, tool: "read", state: { status: "completed", input: {}, output: "result" } },
  { id: `${id}-text`, type: "text", text: "after result" },
] });

test("a_landing_never_renumbers_shown_parts", () => {
  const window = createWindow({ initial });
  const old = [user("u"), answer("a")];
  window.step(structuredClone(old));
  window.acknowledge({ accepted: true, assigned: [{ mid: "u", ordinal: 0 }, { mid: "a", ordinal: 1 }] });
  window.push({ pending_landings: [{ id: "reminder", slot: "slot", text: "remember", fallback: false }] });
  const waiting = structuredClone(old);
  assert.equal(window.step(waiting).landing_changed, false);
  assert.equal(waiting[1].parts[1].text, "§3§ after result");
  assert.deepEqual(window.staged, ["reminder"]);
  const next = [...structuredClone(old), answer("fresh")];
  assert.equal(window.step(next).landing_changed, true);
  assert.equal(next[1].parts[1].text, "§3§ after result");
  assert.equal(next[2].parts[0].state.output, "§4§ result\n\n§6§ remember");
  assert.equal(window.lineage, "root");
});

test("steady_steps_never_call_cut_handshake", async () => {
  const cost = createCost();
  let calls = 0;
  const shim = createShim({ cost, connect: () => ({
    open: async () => initial,
    enqueue() {}, close() {},
    cut: async () => { calls++; return { nothing: true }; },
  }) });
  await shim.step({}, "steady", [user("u")]);
  cost.start();
  for (let index = 0; index < 20; index++) await shim.step({}, "steady", [user("u")]);
  assert.equal(calls, 0);
  assert.equal(cost.stop().awaitedInHook, 0);
  shim.forget("steady");
});

test("resync_snapshot_uses_bounded_batches_and_not_an_unbounded_report", async () => {
  const requests = [];
  const messages = Array.from({ length: 40 }, (_, index) => { const message = user(`u${index}`); message.parts[0].text = "x".repeat(100); return message; });
  const queue = createQueue({ client: { async batch(batch) {
    requests.push(batch);
    assert.ok(Buffer.byteLength(JSON.stringify(batch)) < 4096);
    assert.equal(batch.resync.messages, undefined);
    return { accepted: true, staged: true };
  } } });
  queue.configure({ ...initial, bounds: { chunk_bytes: 6000, queue_messages: 5 } });
  queue.resync({ lineage: "root", reason: "removed", messages });
  await queue.idle();
  assert.equal(requests.length, 8);
  assert.deepEqual(requests.map((request) => request.resync.offset), [0, 5, 10, 15, 20, 25, 30, 35]);
  assert.equal(requests.at(-1).resync.final, true);
  assert.equal(new Set(requests.map((request) => request.resync.id)).size, 1);
  queue.close();
});
