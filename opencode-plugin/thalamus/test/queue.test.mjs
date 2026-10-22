import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { createServer } from "node:http";
import { once } from "node:events";
import test from "node:test";
import { createQueue, QUEUE_BYTES, QUEUE_MESSAGES } from "../shim/queue.mjs";
import { connect } from "../shim/transport.mjs";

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
    client: { chunk, async batch(batch, encoded) {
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

test("step_serializes_nothing", async () => {
  // This counter records serialization in the hook and drain separately.
  const cost = { serialized: 0, add(name) { this[name]++; } };
  const { queue } = fixture({ cost });
  const messages = [message("m", "x".repeat(50 * 1024 * 1024))];
  queue.enqueue({ messages, replay: replayOf(messages) });
  assert.equal(cost.serialized, 0, "the model hook must not stringify a finished message");
  await queue.idle();
  assert.equal(cost.serialized, 1, "the drain serializes each accepted message once");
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
    if (url.pathname.endsWith("open")) Object.assign(reply, { lineage: "l", acked: null });
    else if (url.pathname.endsWith("watch")) {
      if (+value.after_seq > 0) return;
      Object.assign(reply, { seq: 1, limits: { final_step: true } });
    } else Object.assign(reply, { accepted: true, assigned: value.messages.map((m, i) => ({ mid: m.mid, ordinal: i })) });
    response.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify(reply));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const connection = connect({ origin: `http://127.0.0.1:${server.address().port}`, token: "secret" }, "session/a", {
    push: (state) => { if (state.seq === 1) pushed.resolve(state); },
    acknowledge: (state) => acked.resolve(state),
  });
  try {
    await connection.open();
    await connection.open();
    connection.enqueue({ lineage: "l", messages: [message("m")], steps: [{ included_through_mid: "m" }] });
    await acked.promise;
    assert.equal((await pushed.promise).limits.final_step, true);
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
