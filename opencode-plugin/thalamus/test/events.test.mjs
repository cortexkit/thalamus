import { test } from "node:test";
import assert from "node:assert/strict";
import { createEvents } from "../shim/events.mjs";
import { postEvents } from "../shim/transport.mjs";

const delta = (text = "x") => ({ type: "message.part.delta", properties: { messageID: "m", partID: "p", field: "text", delta: text } });
const control = (id) => ({ type: "message.updated", properties: { info: { id, role: "assistant", time: { completed: 1 } } } });

test("event_posts_use_the_v4_window_envelope", async () => {
  const original = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    const request = JSON.parse(init.body);
    assert.equal(new URL(url).pathname, "/bridge/v4/shim/events");
    assert.equal(request.session_id, "session");
    assert.deepEqual(request.batch, [delta("hello")]);
    return new Response(JSON.stringify({ protocol_version: 4, request_id: request.request_id, accepted: true }),
      { status: request.protocol_version === 4 ? 200 : 400 });
  };
  try {
    const reply = await postEvents({ origin: "http://127.0.0.1:1", token: "fake" }, "session", { batch: [delta("hello")], gap: false });
    assert.equal(reply.accepted, true);
  } finally { globalThis.fetch = original; }
});

test("event_posts_use_the_off_step_transport_budget", async () => {
  const original = globalThis.fetch;
  let clock = 0;
  globalThis.fetch = async (_url, init) => {
    const request = JSON.parse(init.body);
    clock += 1_500;
    return new Response(JSON.stringify({ protocol_version: 4, request_id: request.request_id, accepted: true }));
  };
  try {
    const reply = await postEvents({ origin: "http://127.0.0.1:1", token: "fake" }, "session", { batch: [], gap: false }, () => clock);
    assert.equal(reply.accepted, true);
  } finally { globalThis.fetch = original; }
});

test("control_events_survive_queue_overflow", async () => {
  const scheduled = [], posted = [], recovered = [];
  const events = createEvents({ capacity: 2, schedule: (fn) => scheduled.push(fn),
    post: async (body) => posted.push(body), recover: () => recovered.push("window") });
  events.push(delta()); events.push(delta()); events.push(control("m1"));
  assert.equal(events.stats().queued, 1);
  events.push(control("m2")); events.push(control("m3"));
  assert.equal(events.stats().queued, 2);
  assert.equal(posted.length, 0, "posting ran inside the hook");
  scheduled.shift()();
  await new Promise(setImmediate);
  assert.equal(recovered.length, 1, "the finished window must recover overflowed controls");
  assert.equal(posted[0].gap, true);
  assert.deepEqual(posted[0].batch.map((e) => e.properties.info.id), ["m1", "m2"]);
});

test("event_post_retries_controls_but_not_display", async () => {
  const scheduled = [], posted = [];
  let failed = false;
  const events = createEvents({ schedule: (fn) => scheduled.push(fn), retry: (fn) => fn(), post: async (body) => {
    if (!failed) { failed = true; throw new Error("offline"); }
    posted.push(body);
  } });
  events.push(control("m")); events.push(delta());
  scheduled.shift()(); await new Promise(setImmediate);
  scheduled.shift()(); await new Promise(setImmediate);
  assert.equal(posted[0].gap, true);
  assert.deepEqual(posted[0].batch.map((e) => e.type), ["message.updated"]);
});

test("event_queue_bounds_display_bytes_and_stops_after_close", async () => {
  const events = createEvents({ bytes: 512, schedule: () => {} });
  events.push(delta("x".repeat(1024)));
  assert.equal(events.stats().queued, 0);
  events.close(); events.push(control("m"));
  assert.equal(events.stats().queued, 0);
});

test("events_are_never_awaited_on_the_step", async () => {
  const { createCost } = await import("../shim/cost.mjs");
  const cost = createCost(), scheduled = [];
  let posted = 0;
  const events = createEvents({ cost, schedule: (fn) => scheduled.push(fn), post: async () => { posted++; } });
  cost.start();
  const result = events.push(delta());
  assert.equal(result, undefined, "the event hook returned a promise");
  assert.equal(posted, 0, "the event POST ran on the hook");
  assert.equal(cost.snapshot().awaitedInHook, 0);
  scheduled.shift()(); await new Promise(setImmediate);
  assert.equal(posted, 1);
});

test("event_drain_coalesces_deltas_and_snapshots_mutable_part_text", async () => {
  const scheduled = [], posted = [];
  const events = createEvents({ schedule: (fn) => scheduled.push(fn), post: async (body) => posted.push(body) });
  const part = { id: "p", messageID: "m", type: "text", text: "" };
  events.push({ type: "message.part.updated", properties: { part } });
  events.push(delta("hello ")); events.push(delta("world"));
  part.text = "hello world";
  scheduled.shift()(); await new Promise(setImmediate);
  assert.equal(posted[0].batch.length, 2);
  assert.equal(posted[0].batch[0].properties.part.text, "");
  assert.equal(posted[0].batch[1].properties.delta, "hello world");
});

test("oversized_tool_controls_recover_through_the_window_not_a_point_read", async () => {
  const scheduled = [], posted = [];
  let recovered = 0;
  const events = createEvents({ bytes: 1024, schedule: (fn) => scheduled.push(fn), recover: () => recovered++, post: async (body) => posted.push(body) });
  events.push({ type: "message.part.updated", properties: { part: { id: "p", messageID: "m", type: "tool", tool: "read", callID: "c", state: { status: "running", input: { value: "x".repeat(4096) } } } } });
  scheduled.shift()(); await new Promise(setImmediate);
  assert.equal(recovered, 1);
  assert.deepEqual(posted[0], { batch: [], gap: true });
});

test("overflow_replaces_lost_deltas_with_the_current_attach_snapshot", async () => {
  const scheduled = [], posted = [];
  const snapshot = { type: "message.part.updated", properties: { part: { messageID: "m", id: "p", type: "text", text: "complete live text" } } };
  const events = createEvents({ capacity: 1, schedule: (fn) => scheduled.push(fn), recover: () => [snapshot], post: async (body) => posted.push(body) });
  events.push(delta("lost ")); events.push(delta("text"));
  scheduled.shift()(); await new Promise(setImmediate);
  assert.equal(posted[0].gap, true);
  assert.equal(posted[0].batch.length, 1);
  assert.deepEqual(posted[0].batch[0].properties, snapshot.properties);
  assert.equal(posted[0].batch[0]._snapshot, true);
});

test("tool_event_posts_keep_recorded_metadata_without_attachment_payloads", async () => {
  const scheduled = [], posted = [];
  let recovered = 0;
  const state = { status: "completed", input: { path: "a" }, output: "é", time: { start: 12, end: 19 },
    attachments: [{ type: "file", mime: "image/png", url: `data:image/png;base64,${"a".repeat(8192)}` }] };
  const events = createEvents({ bytes: 1024, schedule: (fn) => scheduled.push(fn), recover: () => recovered++, post: async (body) => posted.push(body) });
  events.push({ type: "message.part.updated", properties: { part: { id: "p", messageID: "m", type: "tool", tool: "read", callID: "c", state } } });
  scheduled.shift()(); await new Promise(setImmediate);
  assert.equal(recovered, 0);
  assert.equal(posted[0].gap, false);
  assert.equal(posted[0].batch.length, 1);
  const sent = posted[0].batch[0].properties.part.state;
  assert.deepEqual(sent.time, { start: 12, end: 19 });
  assert.deepEqual(sent.input, { path: "a" });
  assert.equal(sent.output_bytes, 2);
  assert.equal(sent.attachments, undefined);
  assert.equal(state.attachments.length, 1, "the native message must keep its attachments");
});

test("tool_error_preview_does_not_split_a_surrogate_pair", async () => {
  const scheduled = [], posted = [];
  const prefix = "x".repeat(1023), error = `${prefix}😀tail`;
  const events = createEvents({ bytes: 2048, schedule: (fn) => scheduled.push(fn), post: async (body) => posted.push(body) });
  events.push({ type: "message.part.updated", properties: { part: { id: "p", messageID: "m", type: "tool", tool: "read", callID: "c", state: { status: "error", input: {}, error } } } });
  scheduled.shift()(); await new Promise(setImmediate);
  assert.equal(posted[0].gap, false);
  assert.equal(posted[0].batch[0].properties.part.state.error, prefix);
  assert.equal(posted[0].batch[0].properties.part.state.output_bytes, Buffer.byteLength(error));
});
