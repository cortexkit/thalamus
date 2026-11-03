import assert from "node:assert/strict";
import test from "node:test";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, rm, stat } from "node:fs/promises";
import { resolve } from "node:path";
import { canonical, digest, frozenDigest } from "./digest.mjs";
import { failure, within } from "./deadline.mjs";
import { createQueue, stampRender } from "./queue.mjs";
import { createEvents } from "./events.mjs";
import { createPersistence, ordinalMap, ordinalRanges } from "./persist.mjs";
import { createRides, surfaceDigest } from "./rides.mjs";
import { cleanModelText, exposeModelText, numberParts } from "./tags.mjs";
import { connect, shimEnvelope, shimExchange, postEvents } from "./transport.mjs";

const hash = (text) => createHash("sha256").update(text).digest("hex");
const entry = (id, text = "hello") => ({ id, message: { content: [{ type: "text", text }] } });
const codec = {
  messageID: (value) => value.id,
  modelDigest: (value) => digest(value, (value) => value.message),
};

test("neutral canonical JSON retains JSON value rules and sorts nested keys", () => {
  assert.equal(canonical({ z: undefined, b: [undefined, NaN, { z: 1, a: 2 }], a: true }), '{"a":true,"b":[null,null,{"a":2,"z":1}]}');
  assert.equal(canonical({ toJSON: () => ({ b: 1, a: 2 }) }), '{"a":2,"b":1}');
});

test("neutral digests use host projection and stored-part accessors, including id-less parts", () => {
  const value = entry("e1");
  const project = (value) => value.message;
  const expected = hash('{"content":[{"text":"hello","type":"text"}]}');
  assert.equal(digest(value, project), expected);
  assert.equal(frozenDigest(value, { project, parts: (value) => value.message.content,
    withParts: (value, content) => ({ ...value, message: { content } }), includePart: () => true }), expected);
  value.message.content.push({ type: "text", text: "temporary", transient: true });
  assert.equal(frozenDigest(value, { project, parts: (value) => value.message.content,
    withParts: (value, content) => ({ ...value, message: { content } }), includePart: (part) => !part.transient }), expected);
  assert.notEqual(digest(value, project), expected);
});

test("neutral queue defers encoding and uses host ids and model digests", async () => {
  const batches = [];
  let serializations = 0;
  const value = entry("e1");
  value.toJSON = () => { serializations++; return entry("e1"); };
  const queue = createQueue({ ...codec, client: { batch: async (batch, encoded) => {
    batches.push({ batch, encoded });
    return { accepted: true, assigned: [{ mid: "e1", ordinal: 4 }] };
  } } });
  try {
    queue.configure({ lineage: "line" });
    queue.enqueue({ messages: [{ message: value }], steps: [] });
    assert.equal(serializations, 0);
    await queue.idle();
    assert.equal(batches.length, 1);
    const item = batches[0].batch.messages[0];
    assert.equal(item.mid, "e1");
    assert.equal(item.model_digest, hash('{"content":[{"text":"hello","type":"text"}]}'));
    assert.equal(item.digest, hash(JSON.stringify(entry("e1"))));
    assert.deepEqual(JSON.parse(batches[0].encoded[0]).message, entry("e1"));
    assert.deepEqual(queue.cursor, { mid: "e1", ordinal: 4 });
  } finally { queue.close(); }
});

test("neutral queue resync uses the host id accessor and preserves render evidence", async () => {
  const batches = [];
  const queue = createQueue({ ...codec, client: { batch: async (batch) => {
    batches.push(batch);
    return { accepted: true, assigned: batch.messages.map(({ mid }, ordinal) => ({ mid, ordinal })) };
  } } });
  try {
    queue.configure({ lineage: "line" });
    queue.resync({ lineage: "line", reason: "changed", messages: [entry("branch-entry")] });
    await queue.idle();
    assert.equal(batches[0].messages[0].mid, "branch-entry");
    assert.equal(batches[0].resync.final, true);
    const step = stampRender({ included_through_mid: "branch-entry" });
    queue.enqueue({ messages: [], steps: [step] });
    assert.equal(queue.pendingRenders, true);
    await queue.idle();
    assert.equal(queue.pendingRenders, false);
    assert.deepEqual(batches.at(-1).steps, [step]);
  } finally { queue.close(); }
});

test("neutral queue carries optional parent_mid on enqueue and raw-entry resync", async () => {
  for (const withParents of [false, true]) {
    const batches = [];
    const parents = new Map([["first", null], ["second", "first"]]);
    const queue = createQueue({ ...codec,
      ...(withParents ? { parentMid: (value) => parents.get(value.id) } : {}),
      client: { batch: async (batch, encoded) => {
        batches.push({ batch, encoded });
        return { accepted: true, assigned: batch.messages.map(({ mid }, ordinal) => ({ mid, ordinal })) };
      } } });
    try {
      queue.configure({ lineage: "line" });
      const messages = [entry("first"), entry("second")];
      queue.enqueue({ messages: messages.map((message) => ({ message })), steps: [] });
      await queue.idle();
      queue.resync({ lineage: "line", reason: "changed", messages });
      await queue.idle();
      assert.equal(batches.length, 2);
      for (const { batch, encoded } of batches) {
        for (const [index, item] of batch.messages.entries()) {
          assert.equal(Object.hasOwn(item, "parent_mid"), withParents);
          assert.equal(Object.hasOwn(JSON.parse(encoded[index]), "parent_mid"), withParents);
          if (withParents) assert.equal(item.parent_mid, index === 0 ? null : "first");
          assert.strictEqual(item.message, messages[index]);
          assert.equal(Object.hasOwn(messages[index], "parent_mid"), false);
        }
      }
    } finally { queue.close(); }
  }
});

test("neutral queue does not digest live entries or point-read placeholders", async () => {
  const batches = [];
  const queue = createQueue({ messageID: codec.messageID, modelDigest: () => { throw new Error("no final parts"); },
    client: { batch: async (batch) => {
      batches.push(batch);
      return { accepted: true, assigned: [{ mid: "point", ordinal: 0 }] };
  } } });
  try {
    queue.configure({ lineage: "line" });
    queue.enqueue({ messages: [{ message: entry("live"), live: true }, { message: entry("point"), point_read: true }], steps: [] });
    await queue.idle();
    assert.equal(batches.length, 1);
    assert.ok(batches[0].messages.every((item) => !Object.hasOwn(item, "model_digest")));
  } finally { queue.close(); }
});

const eventShape = {
  display: (event) => event.lane === "display",
  weight: () => 1,
  capture: (event) => ({ ...event, payload: { ...event.payload } }),
  prepare: (event) => ({ ...event, payload: { ...event.payload } }),
  merge(previous, event) {
    if (previous.key !== event.key) return false;
    previous.payload.text += event.payload.text;
    return true;
  },
};

test("neutral events capture host envelopes and flush coalesced text off the hook", async () => {
  const posts = [], scheduled = [];
  const events = createEvents({ ...eventShape, schedule: (fn) => scheduled.push(fn), post: async (batch) => posts.push(batch) });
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
  const posts = [];
  const events = createEvents({ ...eventShape, capacity: 1, schedule: () => {},
    recover: () => [{ lane: "display", key: "text", payload: { text: "absolute" } }],
    post: async (batch) => posts.push(batch) });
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
  const retries = [];
  let attempts = 0;
  const events = createEvents({ ...eventShape, schedule: (fn) => setImmediate(fn), retry: (fn) => retries.push(fn),
    post: async () => { if (++attempts === 1) throw new Error("offline"); } });
  events.push({ lane: "control", payload: { state: "done" } });
  await new Promise(setImmediate);
  assert.equal(retries.length, 1);
  retries[0]();
  await events.flush();
  assert.equal(attempts, 2);
  events.close();
  const stalled = createEvents({ schedule: () => {}, post: () => new Promise(() => {}) });
  stalled.push({ state: "done" });
  // flush's timer is deliberately unref'd; keep the test alive until it resolves.
  const keepAlive = setTimeout(() => {}, 1000);
  try { await stalled.flush(5); } finally { clearTimeout(keepAlive); stalled.close(); }
});

test("neutral ordinal ranges preserve gaps and reject duplicate ids", () => {
  const values = new Map([["z", 7], ["a", 4], ["b", 5]]);
  const ranges = [{ from: 4, mids: ["a", "b"] }, { from: 7, mids: ["z"] }];
  assert.deepEqual(ordinalRanges(values), ranges);
  assert.deepEqual([...ordinalMap(ranges)], [["a", 4], ["b", 5], ["z", 7]]);
  assert.throws(() => ordinalMap([{ from: 4, mids: ["same", "same"] }]), /invalid_persisted_ordinals/);
});

test("neutral persistence round-trips private files and delegates landing-edit merge", async () => {
  await mkdir(resolve("target/scratch"), { recursive: true });
  const directory = await mkdtemp(resolve("target/scratch/neutral-persist-"));
  const merges = [];
  const persistence = createPersistence(directory, "session", { mergeLanding: (value, landed) => {
    merges.push({ value, landed });
    return { nativeEntries: [...value.view.nativeEntries, ...landed.nativeEntries] };
  } });
  try {
    assert.equal(await persistence.load(), null);
    await persistence.save({ lineage: "line", seq: 1, ordinals: [{ from: 1, mids: ["e1"] }], view: { nativeEntries: ["one"] } });
    assert.equal((await stat(persistence.path)).mode & 0o777, 0o600);
    assert.equal((await stat(directory)).mode & 0o777, 0o700);
    await persistence.saveLanding({ lineage: "line", seq: 2, landing_receipts: [], nativeEntries: ["two"] });
    const restored = await persistence.load();
    assert.deepEqual(restored.view, { nativeEntries: ["one", "two"] });
    assert.equal(restored.seq, 2);
    assert.equal(merges.length, 1);
    await persistence.save(restored);
    await persistence.flush();
    assert.deepEqual((await persistence.load()).view, restored.view);
    assert.equal(merges.length, 1);
    await persistence.remove();
    assert.equal(await persistence.load(), null);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("neutral rides accept a host TTL source and detect expiry, model and surface changes", async () => {
  let now = 0;
  const causes = [];
  const rides = createRides({ now: () => now, ttlSource: (host) => ({ model: host.model, ms: host.lifetime }),
    ride: async (_settings, _id, fields) => { causes.push(fields); return {}; } });
  const before = (model = "provider/model") => rides.before({ sessionID: "session", model, push: () => {} });
  rides.params("session", { model: "provider/model", lifetime: 10 });
  rides.observe("session", { surface: { tools: ["a"], system_digest: "one" } });
  await before();
  now = 10;
  await before();
  assert.equal(causes.at(-1).cause, "ttl_expired");
  assert.equal(causes.at(-1).sent_ttl_ms, 10);
  rides.observe("session", { surface: { tools: ["b"], system_digest: "one" } });
  await before();
  assert.equal(causes.at(-1).cause, "surface_change");
  await before("provider/other");
  assert.equal(causes.at(-1).cause, "model_change");
  assert.equal(causes.at(-1).sent_ttl_ms, null);
  assert.equal(surfaceDigest({ tools: ["a"], system_digest: "one" }), hash('{"system_digest":"one","tools":["a"]}'));
  rides.forget("session");
  await before();
  assert.equal(causes.length, 3);
});

test("neutral rides contain an unavailable module without refusing the model request", async () => {
  const rides = createRides({ ride: async () => { throw new Error("offline"); } });
  await rides.before({ sessionID: "session", model: "first", push: () => {} });
  await rides.before({ sessionID: "session", model: "second", push: () => assert.fail("no reply") });
});

test("neutral numbering counts a host-selected part shape without consuming skipped entries", () => {
  const parts = [{ mid: "old", visible: true }, { mid: "cut", visible: false }, { mid: "cut", visible: true }, { mid: "tail", visible: true }];
  assert.deepEqual(numberParts(7, "cut", parts, (part) => part.visible), [null, null, 8, 9]);
  assert.throws(() => numberParts(-1, null, parts, () => true), /invalid_checkpoint/);
  assert.throws(() => numberParts(0, "missing", parts, () => true), /cut_missing/);
  assert.throws(() => numberParts(Number.MAX_SAFE_INTEGER, null, parts, () => true), /numbering_overflow/);
});

test("neutral cleaning preserves section references and uses the producing run's flag", () => {
  const original = "§12§ hello §7! §3😀 see §12.3";
  assert.equal(cleanModelText(original), "hello   see 12.3");
  assert.equal(cleanModelText(cleanModelText(original)), cleanModelText(original));
  assert.equal(exposeModelText(original, false), original);
  assert.equal(exposeModelText(original, true), "hello   see 12.3");
});

test("neutral deadline failures retain their codes", async () => {
  assert.equal(failure("deadline").code, "deadline");
  assert.equal(await within(Promise.resolve(7), null), 7);
  await assert.rejects(within(new Promise(() => {}), 0, () => 1), { code: "deadline" });
});

function reply(request, fields = {}) {
  return new Response(JSON.stringify({ protocol_version: request.protocol_version, request_id: request.request_id, ...fields }));
}

test("neutral transport frames protocol 4 and rejects mismatched replies", async (t) => {
  const calls = [];
  t.mock.method(globalThis, "fetch", async (_url, options) => {
    const request = JSON.parse(options.body);
    calls.push({ request, options });
    return reply(request, { accepted: true });
  });
  const settings = { origin: "http://localhost", token: "private-test-token" };
  const request = shimEnvelope("session");
  assert.equal(request.protocol_version, 4);
  await shimExchange(settings, "/test", request, JSON.stringify(request), performance.now() + 1000);
  await postEvents(settings, "session", { batch: [], gap: false });
  assert.equal(calls[0].options.timeout, false);
  assert.equal(calls[0].options.headers.Authorization, "Bearer private-test-token");
  assert.equal(calls[1].request.protocol_version, 4);
  t.mock.method(globalThis, "fetch", async () => new Response('{"protocol_version":4,"request_id":"wrong"}'));
  await assert.rejects(shimExchange(settings, "/test", request, JSON.stringify(request), performance.now() + 1000), { code: "invalid_reply" });
});

test("neutral connection carries host open fields and keeps pending renders live", async (t) => {
  const opens = [], batches = [], controls = [];
  let withdrawn = 0;
  t.mock.method(globalThis, "fetch", async (url, options) => {
    if (url.includes("/watch?")) return new Promise((_, reject) => options.signal.addEventListener("abort", () => reject(failure("deadline")), { once: true }));
    const request = JSON.parse(options.body);
    if (url.endsWith("/batch")) {
      batches.push(request);
      return reply(request, { accepted: true, assigned: request.messages.map(({ mid }, ordinal) => ({ mid, ordinal })) });
    }
    opens.push(request);
    return reply(request, { accepted: true, lineage: "line", seq: 1 });
  });
  const connection = connect({ origin: "http://localhost", token: "test" }, "session", {
    queueOptions: codec, control: (state) => controls.push(state), withdraw: () => withdrawn++,
  });
  try {
    await connection.open({ branch_entry: "branch" });
    const step = stampRender({ included_through_mid: "e1" });
    connection.enqueue({ messages: [{ message: entry("e1") }], steps: [step] });
    assert.equal(connection.pendingRenders, true);
    await connection.synchronize();
    assert.equal(connection.pendingRenders, false);
    assert.equal(opens.length, 2);
    assert.ok(opens.every((request) => request.branch_entry === "branch"));
    assert.equal(batches[0].messages[0].mid, "e1");
    assert.equal(controls.length, 2);
  } finally { connection.close(); }
  assert.equal(withdrawn, 2);
});
