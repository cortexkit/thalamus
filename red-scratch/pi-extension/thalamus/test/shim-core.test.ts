import assert from "node:assert/strict";
import test from "node:test";
import { failure, within } from "../shim/deadline.ts";
import { createEvents } from "../shim/events.ts";
import type { Observed } from "./fakes.ts";

// How these tests' events are shaped: a lane, a coalescing key and a payload, read as
// the events module hands them back.
const eventShape = {
  display: (event: Observed) => event.lane === "display",
  weight: () => 1,
  capture: (event: Observed) => ({ ...event, payload: { ...event.payload } }),
  prepare: (event: Observed) => ({ ...event, payload: { ...event.payload } }),
  merge(previous: Observed, event: Observed) {
    if (previous.key !== event.key) return false;
    previous.payload.text += event.payload.text;
    return true;
  },
};

test("neutral events capture host envelopes and flush coalesced text off the hook", async () => {
  const posts: Observed[] = [], scheduled: (() => void)[] = [];
  const events = createEvents({ ...eventShape, schedule: (fn) => scheduled.push(fn), post: async (batch) => { posts.push(batch); } });
  const first = { lane: "display", key: "text", payload: { text: "a" } };
  events.push(first);
  first.payload.text = "mutated";
  events.push({ lane: "display", key: "text", payload: { text: "b" } });
  assert.equal(posts.length, 0);
  await events.flush();
  assert.equal(posts.length, 1);
  assert.equal(posts[0].batch[0].payload.text, "ab");
  assert.equal(posts[0].batch[0]._source.seq, 2);
  assert.equal(posts[0].gap, false);
  assert.equal(events.stats().queued, 0);
  events.close();
});

test("neutral events prefer controls and recover absolute display after overflow", async () => {
  const posts: Observed[] = [];
  const events = createEvents({ ...eventShape, capacity: 1, schedule: () => {},
    recover: () => [{ lane: "display", key: "text", payload: { text: "absolute" } }],
    post: async (batch) => { posts.push(batch); } });
  events.push({ lane: "display", key: "text", payload: { text: "lost" } });
  events.push({ lane: "control", payload: { state: "done" } });
  await events.flush();
  assert.equal(posts[0].gap, true);
  assert.equal(posts[0].batch[0].lane, "control");
  assert.equal(posts[0].batch[1].payload.text, "absolute");
  assert.equal(posts[0].batch[1]._snapshot, true);
  events.close();
});

test("neutral events retry controls and bound a flush waiting for a stalled post", async () => {
  const retries: (() => void)[] = [];
  let attempts = 0;
  const events = createEvents({ ...eventShape, schedule: (fn) => setImmediate(fn), retry: (fn) => retries.push(fn),
    post: async () => { if (++attempts === 1) throw new Error("offline"); } });
  events.push({ lane: "control", payload: { state: "done" } });
  await new Promise(setImmediate);
  assert.equal(retries.length, 1);
  retries[0]!();
  await events.flush();
  assert.equal(attempts, 2);
  events.close();
  const stalled = createEvents({ schedule: () => {}, post: () => new Promise(() => {}) });
  stalled.push({ state: "done" });
  // flush's timer is deliberately unref'd; keep the test alive until it resolves.
  const keepAlive = setTimeout(() => {}, 1000);
  try { await stalled.flush(5); } finally { clearTimeout(keepAlive); stalled.close(); }
});

test("neutral deadline failures retain their codes", async () => {
  assert.equal(failure("deadline").code, "deadline");
  assert.equal(await within(Promise.resolve(7), null), 7);
  await assert.rejects(within(new Promise(() => {}), 0, () => 1), { code: "deadline" });
});
