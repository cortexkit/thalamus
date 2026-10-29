import assert from "node:assert/strict";
import { createCost } from "../shim/cost.mjs";
import { createHash } from "node:crypto";
import { createServer } from "node:http";
import { once } from "node:events";
import test from "node:test";
import { createQueue, QUEUE_BYTES, QUEUE_MESSAGES } from "../shim/queue.mjs";
import { connect } from "../shim/transport.mjs";
import { createShim } from "../shim/index.mjs";

const immediate = () => new Promise(setImmediate);
const deferred = () => { let resolve; const promise = new Promise((done) => { resolve = done; }); return { promise, resolve }; };
function message(mid, output = "hello") {
  return { mid, digest: "digest", tags: [], message: { info: { id: mid }, parts: [{ type: "tool", state: { output } }] } };
}
function fixture({ beforeBatch = async () => {}, chunk = async () => ({ accepted: true }), cost } = {}) {
  const rows = new Map();
  const calls = [];
  const acks = [];
  const pushes = [];
  const queue = createQueue({ cost, retryMs: 1, push: (state) => pushes.push(state), acknowledge: (ack) => acks.push(ack),
    client: { chunk, async probe() { return { accepted: true }; }, async batch(batch, encoded) {
      calls.push(batch);
      const assigned = batch.messages.map((entry) => {
        if (!rows.has(entry.mid)) rows.set(entry.mid, rows.size);
        return { mid: entry.mid, ordinal: rows.get(entry.mid) };
      });
      await beforeBatch(batch, encoded);
      return { accepted: true, assigned };
    } } });
  queue.configure({ lineage: "l", acked: null });
  return { queue, rows, calls, acks, pushes };
}
function replayOf(messages, steps = []) {
  return (cursor) => ({ messages: messages.slice(cursor ? messages.findIndex((m) => m.mid === cursor.mid) + 1 : 0), steps });
}

test("a_new_native_removal_survives_an_earlier_resync_reopening_the_lineage", async () => {
  const entered = deferred(), release = deferred();
  const calls = [];
  const queue = createQueue({ client: {
    async batch(batch) {
      calls.push(batch);
      if (calls.length === 1) { entered.resolve(); await release.promise; }
      return { accepted: true, staged: true, reopen: true };
    },
    async probe() {
      const state = { accepted: true, lineage: `repaired-${calls.length}`, acked: null };
      queue.configure(state);
      return state;
    },
  } });
  try {
    queue.configure({ lineage: "old", acked: null });
    queue.resync({ lineage: "old", reason: "native_removed", native: true, messages: [] });
    await entered.promise;
    // The final native deletion happens after the first snapshot was read,
    // but before its replacement-lineage response reaches the shim.
    queue.resync({ lineage: "old", reason: "native_removed", native: true, messages: [] });
    release.resolve();
    await queue.idle();
    assert.equal(calls.length, 2, "the final deletion must trigger another native read");
    assert.equal(calls[1].lineage, "repaired-1");
    assert.equal(calls[1].resync.native, true);
    assert.notEqual(calls[0].resync.id, calls[1].resync.id);
  } finally { queue.close(); }
});

// A point read's placeholder has no parts: the module stores the host's copy instead,
// so a digest of the placeholder would not match that copy, and the next host start
// could report a change that never happened.
test("a_point_read_placeholder_carries_no_model_digest", async () => {
  const { queue, calls } = fixture();
  const finished = message("finished");
  const placeholder = { mid: "final", digest: "digest", tags: [], point_read: true, message: { info: { id: "final" }, parts: [] } };
  const messages = [finished, placeholder];
  queue.enqueue({ messages, replay: replayOf(messages) });
  await queue.idle();
  const sent = new Map(calls.flatMap((batch) => batch.messages).map((entry) => [entry.mid, entry]));
  assert.equal(typeof sent.get("finished").model_digest, "string");
  assert.equal(sent.get("final").point_read, true);
  assert.equal(sent.get("final").model_digest, undefined, "a point read's placeholder carried a model digest");
  queue.close();
});

test("step_serializes_nothing", async () => {
  // This counter records serialization in the hook and drain separately.
  const cost = createCost();
  cost.start();
  const { queue } = fixture({ cost });
  const messages = [message("m", "x".repeat(50 * 1024 * 1024))];
  queue.enqueue({ messages, replay: replayOf(messages) });
  assert.equal(cost.snapshot().serialized, 0, "the model hook must not stringify a finished message");
  await queue.idle();
  assert.equal(cost.snapshot().serialized, 1, "the drain serializes each accepted message once");
  queue.close();
});

test("queue_never_exceeds_its_byte_bound", async () => {
  const stalled = deferred();
  const entered = deferred();
  let first = true;
  let memoryAtStall;
  const { queue, rows } = fixture({ beforeBatch: async () => {
    if (first) {
      first = false;
      global.gc?.();
      memoryAtStall = process.memoryUsage().arrayBuffers;
      entered.resolve();
      await stalled.promise;
    }
  } });
  // The host already owns these strings. Reusing one output keeps the fixture's
  // source separate from memory allocated by the queue's two-gigabyte transfer.
  const output = "x".repeat(512 * 1024);
  const messages = Array.from({ length: 4096 }, (_, i) => message(`m${i.toString().padStart(5, "0")}`, output));
  queue.enqueue({ messages, replay: replayOf(messages) });
  await entered.promise;
  assert.ok(queue.stats.queuedBytes <= QUEUE_BYTES);
  assert.ok(queue.stats.queuedMessages <= QUEUE_MESSAGES);
  if (global.gc) assert.ok(memoryAtStall <= QUEUE_BYTES + 8 * 1024 * 1024,
    `serialized buffers retained at stall: ${memoryAtStall}`);
  // While the module is stalled, later hooks replace only the replay callback;
  // they cannot accumulate serialized copies or an unbounded list of batches.
  for (let i = 0; i < 2000; i++) queue.enqueue({ messages: [], replay: replayOf(messages) });
  global.gc?.();
  assert.ok(process.memoryUsage().arrayBuffers <= memoryAtStall + 1024 * 1024);
  stalled.resolve();
  await queue.idle();
  assert.ok(queue.stats.peakBytes <= QUEUE_BYTES, `peak bytes: ${queue.stats.peakBytes}`);
  assert.ok(queue.stats.peakMessages <= QUEUE_MESSAGES);
  assert.deepEqual([...rows.keys()], messages.map((m) => m.mid));
  assert.deepEqual([...rows.values()], messages.map((_, i) => i));
  queue.close();
});

test("overflow_uses_the_newest_replay_and_keeps_step_confirmations", async () => {
  const stalled = deferred();
  const entered = deferred();
  let first = true;
  const { queue, rows, calls } = fixture({ beforeBatch: async () => {
    if (first) { first = false; entered.resolve(); await stalled.promise; }
  } });
  const initial = [message("a")];
  queue.enqueue({ messages: initial, replay: () => { throw new Error("stale replay"); } });
  await entered.promise;
  const current = [...initial, message("b"), message("c")];
  const steps = [{ included_through_mid: "c" }];
  let replayed = 0;
  queue.enqueue({ messages: current.slice(1), steps, replay: (cursor) => {
    replayed++;
    return replayOf(current, steps)(cursor);
  } });
  stalled.resolve();
  await queue.idle();
  assert.equal(replayed, 1);
  assert.deepEqual([...rows.keys()], ["a", "b", "c"]);
  assert.deepEqual(calls.at(-1).steps, steps);
  queue.close();
});

test("a_dropped_ack_resends_from_the_cursor_without_duplicates", async () => {
  let dropped = false;
  const { queue, rows, calls, acks } = fixture({ beforeBatch: async () => {
    if (!dropped) { dropped = true; throw new Error("lost reply after durable commit"); }
  } });
  const messages = [message("a"), message("b")];
  queue.enqueue({ messages, replay: replayOf(messages) });
  await queue.idle();
  assert.equal(calls.length, 2);
  assert.deepEqual(calls[0].base, null);
  assert.deepEqual(calls[1].base, null);
  assert.equal(acks.length, 1, "a lost reply is never acknowledged locally");
  assert.deepEqual([...rows.entries()], [["a", 0], ["b", 1]]);
  assert.deepEqual(queue.cursor, { mid: "b", ordinal: 1 });
  queue.close();
});

test("a_200_mib_message_is_sent_alone_in_bounded_chunks_with_a_sha256", async () => {
  const hash = createHash("sha256");
  let offset = 0;
  let claimedHash;
  let complete = false;
  const { queue, calls } = fixture({ chunk: async (chunk) => {
    const data = Buffer.from(chunk.data, "base64");
    assert.equal(chunk.offset, offset);
    assert.ok(Buffer.byteLength(JSON.stringify(chunk)) < 1024 * 1024);
    offset += data.length;
    hash.update(data);
    claimedHash = chunk.sha256;
    complete = chunk.final;
    assert.equal(queue.stats.queuedBytes, 0, "a message above the bound does not enter the queue");
    return { accepted: true };
  } });
  const messages = [message("large", "x".repeat(200 * 1024 * 1024)), message("after")];
  queue.enqueue({ messages, replay: replayOf(messages) });
  await queue.idle();
  assert.equal(hash.digest("hex"), claimedHash);
  assert.ok(offset > 200 * 1024 * 1024);
  assert.equal(complete, true);
  assert.equal(calls[0].messages.length, 1);
  assert.ok(calls[0].messages[0].upload_id);
  assert.equal(calls[0].messages[0].message, undefined);
  assert.equal(calls[1].messages[0].mid, "after");
  queue.close();
});

test("a_busy_module_refusing_a_chunk_is_retried_never_kept_as_a_refusal", async () => {
  for (const reason of ["session_busy", "store_busy"]) {
    let refusedOnce = false;
    const uploads = [];
    const { queue, calls, pushes } = fixture({ chunk: async (chunk) => {
      if (!refusedOnce) { refusedOnce = true; return { accepted: false, reason }; }
      uploads.push(chunk.upload_id);
      return { accepted: true };
    } });
    const messages = [message("large", "x".repeat(2 * 1024 * 1024)), message("after")];
    queue.enqueue({ messages, replay: replayOf(messages) });
    await queue.idle();
    assert.ok(!queue.refusal, `${reason} must not stop the queue`);
    assert.ok(pushes.some((state) => state.error === reason), `${reason} is reported while retrying`);
    assert.ok(uploads.length > 0, "the upload restarted after the refusal");
    assert.deepEqual(calls.flatMap((batch) => batch.messages.map((m) => m.mid)), ["large", "after"]);
    assert.ok(calls[0].messages[0].upload_id);
    queue.close();
  }
});

test("a_300_mib_message_is_refused_at_ingest_by_name", async () => {
  let refused;
  const queue = createQueue({ push: (state) => { refused = state; }, client: {
    async chunk() { assert.fail("an oversize message must not upload a truncated prefix"); },
    async batch(batch) {
      assert.ok(batch.messages[0].message_bytes > 256 * 1024 * 1024);
      assert.equal(batch.messages[0].message, undefined);
      return { accepted: false, reason: "message_too_large" };
    },
  } });
  queue.configure({ lineage: "l" });
  queue.enqueue({ messages: [message("large", "x".repeat(300 * 1024 * 1024))] });
  await queue.idle();
  assert.equal(refused.reason, "message_too_large");
  assert.equal(queue.refusal, "message_too_large");
  assert.equal(queue.cursor, null);
  queue.close();
});

test("a batch the module refuses as invalid stops the queue by name instead of retrying", async () => {
  let refused;
  let batches = 0;
  const queue = createQueue({ push: (state) => { refused = state; }, client: {
    async probe() { return { accepted: true }; },
    async batch() { batches++; return { accepted: false, reason: "invalid_request" }; },
  } });
  queue.configure({ lineage: "l" });
  queue.enqueue({ messages: [message("m1", "text")] });
  // A queue that keeps retrying never goes idle, so the wait is bounded; 600 ms
  // covers several of the retries the old 100 ms backoff would have sent.
  await Promise.race([queue.idle(), new Promise((resolve) => setTimeout(resolve, 600))]);
  await new Promise((resolve) => setTimeout(resolve, 600));
  assert.equal(batches, 1, "the same refused batch was sent again");
  assert.equal(refused.reason, "invalid_request");
  assert.equal(queue.refusal, "invalid_request");
  queue.close();
});

test("batch_wire_bytes_reuse_the_message_serialization_and_carry_local_refusals", async () => {
  const { queue, calls } = fixture({ beforeBatch: async (batch, encoded) => {
    assert.deepEqual(encoded.map((raw) => JSON.parse(raw)), batch.messages);
  } });
  const messages = [message("a", "é\n\\\"")];
  queue.enqueue({ messages, steps: [{ included_through_mid: "a" }],
    refusal: { reason: "host_compaction_enabled", detail: "compaction.auto" } });
  await queue.idle();
  assert.equal(calls[0].refusal.reason, "host_compaction_enabled");
  queue.close();
});

test("connect_opens_once_watches_by_get_and_never_acks_an_unaccepted_batch", async () => {
  const requests = [];
  const pushed = deferred();
  const states = [];
  const acked = deferred();
  const server = createServer(async (request, response) => {
    const url = new URL(request.url, "http://localhost");
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const value = request.method === "GET" ? Object.fromEntries(url.searchParams)
      : JSON.parse(Buffer.concat(chunks));
    requests.push({ path: url.pathname, method: request.method, value });
    assert.equal(request.headers.authorization, "Bearer secret");
    const reply = { protocol_version: 4, request_id: value.request_id };
    if (url.pathname.endsWith("open")) Object.assign(reply, { lineage: "l", acked: null, render_tags: false });
    else if (url.pathname.endsWith("watch")) {
      if (+value.after_seq >= 2) return;
      const seq = +value.after_seq + 1;
      Object.assign(reply, { seq, render_tags: seq === 1, limits: { final_step: true } });
    } else Object.assign(reply, { accepted: true, assigned: value.messages.map((m, i) => ({ mid: m.mid, ordinal: i })) });
    response.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify(reply));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const connection = connect({ origin: `http://127.0.0.1:${server.address().port}`, token: "secret" }, "session/a", {
    push: (state) => { states.push(state); if (state.seq === 2) pushed.resolve(state); },
    acknowledge: (state) => acked.resolve(state),
  });
  try {
    assert.equal((await connection.open()).render_tags, false);
    await connection.open();
    connection.enqueue({ lineage: "l", messages: [message("m")], steps: [{ included_through_mid: "m" }] });
    await acked.promise;
    assert.equal((await pushed.promise).limits.final_step, true);
    assert.deepEqual(states.map((state) => state.render_tags), [false, true, false]);
    assert.equal(requests.filter((r) => r.path.endsWith("open")).length, 1);
    const watch = requests.find((r) => r.path.endsWith("watch"));
    assert.equal(watch.method, "GET");
    assert.equal(watch.value.session, "session/a");
    assert.equal(watch.value.after_seq, "0");
    const batch = requests.find((r) => r.path.endsWith("batch"));
    assert.equal(batch.value.messages[0].message.info.id, "m");
  } finally {
    connection.close();
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
  await immediate();
});

test("a_reopen_fences_an_old_in_flight_ack_from_the_new_lineage", async () => {
  const stalled = deferred();
  const entered = deferred();
  let first = true;
  const { queue, acks, calls } = fixture({ beforeBatch: async () => {
    if (first) { first = false; entered.resolve(); await stalled.promise; }
  } });
  const old = [message("old")];
  const fresh = [message("fresh")];
  let current = { messages: old, lineage: "l" };
  const replay = (cursor) => {
    assert.deepEqual(cursor, { mid: "new-cut", ordinal: 10 });
    return current;
  };
  queue.enqueue({ ...current, replay });
  await entered.promise;
  current = { messages: fresh, lineage: "new-lineage" };
  queue.configure({ lineage: "new-lineage", acked: { mid: "new-cut", ordinal: 10 } });
  queue.enqueue({ ...current, replay });
  stalled.resolve();
  await queue.idle();
  assert.equal(acks.length, 1);
  assert.equal(acks[0].assigned[0].mid, "fresh");
  assert.equal(calls[1].lineage, "new-lineage");
  assert.deepEqual(calls[1].base, { mid: "new-cut", ordinal: 10 });
  queue.close();
});

for (const staleHasView of [true, false]) test(staleHasView
  ? "an_ack_does_not_skip_an_undelivered_full_view"
  : "an_ack_does_not_skip_a_view_created_after_its_stale_watch_reply", async () => {
  const entered = deferred(), release = deferred(), acked = deferred(), next = deferred(), received = deferred();
  const newest = staleHasView ? 3 : 4;
  const viewVersion = staleHasView ? 2 : 3;
  const states = [];
  let opens = 0, watches = 0;
  const server = createServer(async (request, response) => {
    const url = new URL(request.url, "http://localhost");
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const value = request.method === "GET" ? Object.fromEntries(url.searchParams) : JSON.parse(Buffer.concat(chunks));
    const reply = { protocol_version: 4, request_id: value.request_id };
    if (url.pathname.endsWith("open")) {
      opens++;
      Object.assign(reply, { seq: 1, lineage: "l", acked: null, render_tags: false, view: { view_version: 1, edits: [] } });
    } else if (url.pathname.endsWith("batch")) {
      Object.assign(reply, { accepted: true, seq: newest, cut_ready: false, assigned: [{ mid: "m", ordinal: 0 }] });
    } else {
      watches++;
      if (watches === 1) {
        entered.resolve();
        await release.promise;
        Object.assign(reply, { seq: 2, ...(staleHasView ? { view: { view_version: 2, edits: [] } } : {}) });
      } else {
        next.resolve(+value.after_seq);
        if (+value.after_seq >= newest) return;
        Object.assign(reply, { seq: newest, view: { view_version: viewVersion, edits: [] } });
      }
    }
    response.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify(reply));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const connection = connect({ origin: `http://127.0.0.1:${server.address().port}`, token: "secret" }, "view-race", {
    push(state) { states.push(state); if (state.view?.view_version === viewVersion) received.resolve(state); },
    acknowledge: () => acked.resolve(),
  });
  try {
    await connection.open();
    await entered.promise;
    connection.enqueue({ lineage: "l", messages: [message("m")], steps: [] });
    await acked.promise;
    release.resolve();
    assert.equal(await next.promise, 1);
    assert.equal((await received.promise).seq, newest);
    assert.equal(states.some((state) => state.seq === 2), false);
    assert.equal(opens, 1);
  } finally {
    release.resolve();
    connection.close();
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
});

test("unreachable_drain_backs_off_without_serializing_replay", async (context) => {
  context.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 0 });
  const attempts = [];
  const cost = createCost();
  cost.start();
  let forcedDown = false;
  let replays = 0;
  const down = () => forcedDown || Date.now() < 10_000;
  const queue = createQueue({ cost, client: {
    async probe() {
      attempts.push({ at: Date.now(), kind: "probe" });
      if (down()) throw new Error("connection refused");
      return { accepted: true };
    },
    async chunk() { return { accepted: true }; },
    async batch(batch) {
      attempts.push({ at: Date.now(), kind: "batch" });
      if (down()) throw new Error("connection refused");
      return { accepted: true, assigned: batch.messages.map((m, ordinal) => ({ mid: m.mid, ordinal })) };
    },
  } });
  const messages = [message("a", "x".repeat(8 * 1024 * 1024)), message("b")];
  const replay = (cursor) => { replays++; return replayOf(messages)(cursor); };
  try {
    queue.configure({ lineage: "l" });
    // A step confirmation discovers the outage without encoding any message.
    queue.enqueue({ messages: [], steps: [{ included_through_mid: null }], replay });
    await immediate();
    for (let i = 0; i < 100; i++) {
      queue.enqueue({ messages, replay });
      context.mock.timers.tick(100);
      await immediate();
    }
    assert.ok(attempts.length <= 10, `attempts during 10 s outage: ${attempts.length}`);
    assert.equal(cost.snapshot().serialized, 0);
    assert.equal(replays, 0, "the suffix must not be read before a successful cheap probe");
    context.mock.timers.tick(1300);
    await immediate();
    await queue.idle();
    assert.equal(cost.snapshot().serialized, messages.length);
    assert.equal(replays, 1);
    assert.equal(attempts.find((a) => a.at >= 10_000).kind, "probe");
    forcedDown = true;
    queue.enqueue({ messages: [], replay: () => ({ messages: [] }) });
    await immediate();
    const count = attempts.length;
    context.mock.timers.tick(99);
    await immediate();
    assert.equal(attempts.length, count);
    context.mock.timers.tick(1);
    await immediate();
    assert.equal(attempts.length, count + 1, "a successful drain resets the retry delay to 100 ms");
  } finally { queue.close(); }
});

test("unreachable_watch_uses_exponential_backoff_and_resets_on_success", async (context) => {
  context.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 0 });
  const attempts = [];
  let recovered = false;
  const pushed = [];
  context.mock.method(globalThis, "fetch", async (address, options) => {
    const url = new URL(address);
    const request = url.pathname.endsWith("open") ? JSON.parse(options.body) : Object.fromEntries(url.searchParams);
    const reply = { protocol_version: 4, request_id: request.request_id };
    if (url.pathname.endsWith("open")) Object.assign(reply, { lineage: "l", acked: null, render_tags: false });
    else {
      attempts.push(Date.now());
      if (Date.now() < 10_000 || recovered) throw new Error("connection refused");
      recovered = true;
      Object.assign(reply, { seq: 1, render_tags: true });
    }
    return new Response(JSON.stringify(reply), { status: 200 });
  });
  const connection = connect({ origin: "http://module.invalid", token: "secret" }, "s", {
    push: (state) => pushed.push(state),
  });
  try {
    await connection.open();
    await immediate();
    for (let i = 0; i < 100; i++) {
      context.mock.timers.tick(100);
      await immediate();
    }
    assert.ok(attempts.length <= 10, `watch attempts during 10 s outage: ${attempts.length}`);
    context.mock.timers.tick(1300);
    await immediate();
    assert.equal(pushed.find((state) => state.seq === 1).render_tags, true);
    const count = attempts.length;
    context.mock.timers.tick(99);
    await immediate();
    assert.equal(attempts.length, count);
    context.mock.timers.tick(1);
    await immediate();
    assert.equal(attempts.length, count + 1, "a successful watch resets the retry delay to 100 ms");
  } finally { connection.close(); }
});


test("a_batch_ack_fences_an_older_in_flight_watch_before_retiring_proofs", async () => {
  const watching = deferred();
  const acknowledged = deferred();
  const fresh = deferred();
  const states = [];
  const after = [];
  let held;
  const server = createServer(async (request, response) => {
    const url = new URL(request.url, "http://localhost");
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const value = request.method === "GET" ? Object.fromEntries(url.searchParams) : JSON.parse(Buffer.concat(chunks));
    const reply = { protocol_version: 4, request_id: value.request_id };
    if (url.pathname.endsWith("open")) Object.assign(reply, { seq: 1, lineage: "l", acked: null, render_tags: false });
    else if (url.pathname.endsWith("watch")) {
      after.push(+value.after_seq);
      if (after.length === 1) { held = { response, reply }; watching.resolve(); return; }
      if (after.length > 2) return;
      Object.assign(reply, { seq: 4, pending_landings: [] });
    } else Object.assign(reply, { seq: 3, accepted: true, assigned: value.messages.map((m, i) => ({ mid: m.mid, ordinal: i })) });
    response.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify(reply));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const connection = connect({ origin: `http://127.0.0.1:${server.address().port}`, token: "secret" }, "s", {
    push: (state) => { states.push(state); if (state.seq === 4) fresh.resolve(); },
    acknowledge: () => acknowledged.resolve(),
  });
  try {
    await connection.open();
    await watching.promise;
    connection.enqueue({ lineage: "l", messages: [message("m")], steps: [] });
    await acknowledged.promise;
    held.response.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify({ ...held.reply, seq: 2, pending_landings: [{ id: "stale" }] }));
    await fresh.promise;
    assert.deepEqual(states.map((state) => state.seq), [1, 4]);
    assert.deepEqual(after.slice(0, 2), [1, 1]);
  } finally {
    connection.close(); server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
});


test("a_batch_ack_keeps_cut_readiness_when_it_fences_an_in_flight_watch", async () => {
  const watching = deferred();
  const acknowledged = deferred();
  const fresh = deferred();
  const states = [];
  const after = [];
  let cuts = 0;
  let held;
  const server = createServer(async (request, response) => {
    const url = new URL(request.url, "http://localhost");
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const value = request.method === "GET" ? Object.fromEntries(url.searchParams) : JSON.parse(Buffer.concat(chunks));
    const reply = { protocol_version: 4, request_id: value.request_id };
    if (url.pathname.endsWith("open")) Object.assign(reply, { seq: 1, lineage: "l", first_ordinal: 0, cut: null, checkpoint: 0, view: { view_version: 0, edits: [] }, acked: null, render_tags: false });
    else if (url.pathname.endsWith("watch")) {
      after.push(+value.after_seq);
      if (after.length === 1) { held = { response, reply }; watching.resolve(); return; }
      if (after.length > 2) return;
      Object.assign(reply, { seq: 4, pending_landings: [] });
    } else if (url.pathname.endsWith("cut")) { cuts++; Object.assign(reply, { nothing: true }); }
    else Object.assign(reply, { seq: 3, cut_ready: true, accepted: true, assigned: value.messages.map((m, i) => ({ mid: m.mid, ordinal: i })) });
    response.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify(reply));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const settings = { origin: `http://127.0.0.1:${server.address().port}`, token: "secret" };
  const shim = createShim({ connect: (options, session, callbacks) => connect(options, session, {
    ...callbacks,
    push: (state) => { states.push(state); callbacks.push(state); if (state.seq === 4) fresh.resolve(); },
    acknowledge: (reply) => { callbacks.acknowledge(reply); acknowledged.resolve(); },
  }) });
  const raw = () => [{ info: { id: "m", role: "user" }, parts: [{ id: "p", type: "text", text: "hello" }] }];
  try {
    await shim.step(settings, "s", raw());
    await watching.promise;
    await acknowledged.promise;
    held.response.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify({ ...held.reply, seq: 2, cut_ready: true, pending_landings: [{ id: "stale" }] }));
    await fresh.promise;
    await shim.step(settings, "s", raw());
    assert.equal(cuts, 1, "the next step must attempt the prepared cut handshake");
    assert.equal(states.find((state) => state.seq === 3)?.cut_ready, true);
    assert.equal(states.some((state) => state.seq === 2), false);
    assert.deepEqual(after.slice(0, 2), [1, 1]);
  } finally {
    shim.forget("s"); server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
});

test("a_two_mib_live_argument_uses_chunks_and_preserves_its_live_flag", async () => {
  const chunks = [];
  let sent;
  let claimed;
  const cost = createCost();
  cost.start();
  const queue = createQueue({ cost, client: {
    async chunk(chunk) { chunks.push(Buffer.from(chunk.data, "base64")); claimed = chunk.sha256; return { accepted: true }; },
    async batch(batch) { if (batch.messages.length) sent = batch.messages[0]; return { accepted: true, assigned: batch.messages.filter((message) => message.live !== true).map((message, ordinal) => ({ mid: message.mid, ordinal })) }; },
  } });
  queue.configure({ lineage: "l" });
  const args = { large: "x".repeat(2 * 1024 * 1024) };
  queue.enqueue({ messages: [{ mid: "live", live: true, tags: [], message: {
    info: { id: "live", role: "assistant" }, parts: [{ id: "tool", type: "tool", callID: "call", tool: "read", state: { status: "running", input: args } }],
  } }] });
  assert.equal(cost.snapshot().serialized, 0);
  await queue.idle();
  assert.equal(sent.live, true);
  assert.ok(sent.upload_id);
  assert.equal(sent.message, undefined);
  const payload = Buffer.concat(chunks);
  assert.equal(createHash("sha256").update(payload).digest("hex"), claimed);
  assert.deepEqual(JSON.parse(payload.toString("utf8")).parts[0].state.input, args);
  assert.equal(queue.cursor, null, "a live payload cannot acquire a finished-message cursor");
  queue.close();
});

test("a_live_payload_above_256_mib_is_refused_by_the_same_bound", async () => {
  let refused;
  const queue = createQueue({ push: (state) => { refused = state; }, client: {
    async chunk() { assert.fail("an oversized live payload must not upload a prefix"); },
    async batch(batch) {
      assert.equal(batch.messages[0].live, true);
      assert.ok(batch.messages[0].message_bytes > 256 * 1024 * 1024);
      return { accepted: false, reason: "message_too_large" };
    },
  } });
  queue.configure({ lineage: "l" });
  queue.enqueue({ messages: [{ ...message("large-live", "x".repeat(300 * 1024 * 1024)), live: true }] });
  await queue.idle();
  assert.equal(refused.reason, "message_too_large");
  assert.equal(queue.refusal, "message_too_large");
  assert.equal(queue.cursor, null);
  queue.close();
});


test("render_reports_remain_pending_through_ack_and_survive_replaced_batches", async () => {
  const entered = deferred();
  const release = deferred();
  let first = true;
  const { queue, calls } = fixture({ beforeBatch: async () => {
    if (first) { first = false; entered.resolve(); await release.promise; }
  } });
  const a = { included_through_mid: "a" };
  const b = { included_through_mid: "b" };
  const c = { included_through_mid: "c" };
  const messages = [message("a"), message("b"), message("c")];
  queue.enqueue({ messages: messages.slice(0, 1), steps: [a], replay: replayOf(messages, [a]) });
  await entered.promise;
  assert.equal(queue.pendingRenders, true);
  queue.enqueue({ messages: messages.slice(0, 2), steps: [b], replay: replayOf(messages, [b]) });
  queue.enqueue({ messages, steps: [c], replay: replayOf(messages, [c]) });
  release.resolve();
  await queue.idle();
  assert.deepEqual(calls.flatMap((batch) => batch.steps), [a, b, c]);
  assert.equal(queue.pendingRenders, false);
  queue.enqueue({ messages: [], steps: [c], replay: replayOf(messages, [c]) });
  await queue.idle();
  assert.deepEqual(calls.at(-1).steps, []);
  assert.equal(queue.pendingRenders, false);
  queue.close();
});


test("a_resync_ack_does_not_strand_its_unconfirmed_render_report", async () => {
  const calls = [];
  const queue = createQueue({ client: { async batch(batch) {
    calls.push(batch);
    return { accepted: true, assigned: batch.messages.map(({ mid }, ordinal) => ({ mid, ordinal })) };
  } } });
  queue.configure({ lineage: "root" });
  const step = { included_through_mid: "u", steers: ["old-control"] };
  queue.resync({ lineage: "root", reason: "plugin_restart", messages: [{ info: { id: "u", role: "user" }, parts: [{ type: "text", text: "u" }] }] });
  queue.enqueue({ messages: [], steps: [step], replay: () => ({ messages: [], steps: [] }) });
  await queue.idle();
  assert.equal(queue.pendingRenders, false, "a completed resync must flush the remaining render fence");
  assert.equal(calls.length, 2);
  assert.deepEqual(calls[0].steps, []);
  assert.deepEqual(calls[1].steps, [{ included_through_mid: "u" }]);
  queue.close();
});

// A module-shaped server behind the real shim transport, so its 1 MiB request
// check applies. Like the module, it keeps one upload per session: starting a new
// upload discards any other, and a batch naming a discarded upload is refused.
async function uploadServer() {
  const uploads = new Map();
  const batches = [];
  const server = createServer(async (request, response) => {
    const url = new URL(request.url, "http://localhost");
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const value = request.method === "GET" ? Object.fromEntries(url.searchParams) : JSON.parse(Buffer.concat(chunks));
    const reply = { protocol_version: 4, request_id: value.request_id };
    if (url.pathname.endsWith("open")) Object.assign(reply, { lineage: "l", acked: null, render_tags: false });
    else if (url.pathname.endsWith("watch")) return;
    else if (url.pathname.endsWith("chunk")) {
      if (!uploads.has(value.upload_id)) { uploads.clear(); uploads.set(value.upload_id, { mid: value.mid, data: [] }); }
      uploads.get(value.upload_id).data.push(Buffer.from(value.data, "base64"));
      Object.assign(reply, { accepted: true });
    } else {
      const resolved = (id, mid) => {
        const upload = uploads.get(id);
        return upload?.mid === mid ? JSON.parse(Buffer.concat(upload.data)) : undefined;
      };
      const messages = value.messages.map((m) => m.upload_id ? { ...m, message: resolved(m.upload_id, m.mid) } : m);
      const steps = value.steps_upload_id ? resolved(value.steps_upload_id, "steps") : value.steps;
      if (messages.some((m) => !m.message) || !steps) Object.assign(reply, { accepted: false, reason: "unknown_upload" });
      else {
        batches.push({ messages, steps });
        Object.assign(reply, { accepted: true, assigned: messages.map((m, i) => ({ mid: m.mid, ordinal: batches.length * 100 + i })) });
      }
    }
    response.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify(reply));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return { server, batches, async close() { server.closeAllConnections(); await new Promise((resolve) => server.close(resolve)); } };
}

// A conformance build's step confirmation carries the whole rendered window as its
// model-input capture. Sent inline, that request failed the transport's 1 MiB
// check on every retry and the final message never reached the module.
for (const uploadedMessage of [false, true]) test(uploadedMessage
  ? "oversized_steps_follow_an_uploaded_last_message_in_their_own_upload"
  : "oversized_steps_travel_as_a_chunked_upload_beside_the_final_message", async () => {
  const fixture = await uploadServer();
  const connection = connect({ origin: `http://127.0.0.1:${fixture.server.address().port}`, token: "secret" }, "session/a");
  const window = [message("tool", "x".repeat(3 * 1024 * 1024))];
  const step = { included_through_mid: "final", model_input: { id: "capture", messages: window } };
  const final = message("final", uploadedMessage ? "y".repeat(2 * 1024 * 1024) : "answer");
  try {
    await connection.open();
    connection.enqueue({ lineage: "l", messages: [final], steps: [step] });
    // A drain that keeps retrying a refused request never finishes; bound the wait
    // so that failure reads as an assertion rather than a hung test.
    const until = Date.now() + 5000;
    while (connection.pendingRenders || !fixture.batches.some((batch) => batch.steps.length)) {
      assert.ok(Date.now() < until, "the final message and its step confirmation never reached the module");
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    const delivered = fixture.batches.flatMap((batch) => batch.steps);
    assert.deepEqual(delivered, [step], "the capture arrives whole, exactly once");
    assert.equal(fixture.batches.find((batch) => batch.messages.length).messages[0].message.parts[0].state.output.length,
      uploadedMessage ? 2 * 1024 * 1024 : "answer".length);
    if (uploadedMessage) assert.equal(fixture.batches.at(-1).messages.length, 0, "steps follow the uploaded message");
  } finally {
    connection.close();
    await fixture.close();
  }
  await immediate();
});

// Refusal details are not chunked, so an oversized one makes a batch the
// transport refuses on every retry. The queue must report that refusal by name
// once and stop, not back off and retry the same bytes forever.
test("a_batch_over_the_body_limit_ends_the_run_by_name_instead_of_retrying", async () => {
  const batches = [];
  const server = createServer(async (request, response) => {
    const url = new URL(request.url, "http://localhost");
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const value = request.method === "GET" ? Object.fromEntries(url.searchParams) : JSON.parse(Buffer.concat(chunks));
    const reply = { protocol_version: 4, request_id: value.request_id };
    if (url.pathname.endsWith("open")) Object.assign(reply, { lineage: "l", acked: null, render_tags: false });
    else if (url.pathname.endsWith("watch")) return;
    else {
      batches.push(value);
      Object.assign(reply, { accepted: true, assigned: value.messages.map((m, i) => ({ mid: m.mid, ordinal: i })) });
    }
    response.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify(reply));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const pushes = [];
  const connection = connect({ origin: `http://127.0.0.1:${server.address().port}`, token: "secret" }, "session/a",
    { push: (state) => pushes.push(state) });
  try {
    await connection.open();
    connection.enqueue({ lineage: "l", messages: [message("m")], steps: [{ included_through_mid: "m" }],
      refusal: { reason: "host_compaction_enabled", detail: "x".repeat(2 * 1024 * 1024) } });
    const until = Date.now() + 5000;
    while (!batches.some((batch) => batch.refusal?.reason === "body_limit")) {
      assert.ok(Date.now() < until, "the body_limit refusal never reached the module");
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    // Give a retrying queue time to try again: none may follow the refusal.
    await new Promise((resolve) => setTimeout(resolve, 1000));
    assert.deepEqual(batches.map((batch) => [batch.messages.length, batch.steps.length, batch.refusal?.reason]),
      [[0, 0, "body_limit"]], "the refusal travels alone and nothing is resent after it");
    assert.equal(pushes.filter((state) => state.error === "body_limit").length, 1, "the oversized batch was tried once");
    assert.ok(pushes.some((state) => state.reason === "body_limit"));
  } finally {
    connection.close();
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
  await immediate();
});
