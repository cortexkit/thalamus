import assert from "node:assert/strict";
import test from "node:test";
import { createCost } from "../shim/cost.mjs";
import { createShim, HANDSHAKE, STEP } from "../shim/index.mjs";
import { httpServer, json } from "./helpers.mjs";

test("cost counters are opt-in and snapshots do not expose mutable totals", () => {
  const cost = createCost();
  cost.digested.increment();
  assert.deepEqual(cost.snapshot(), {
    digested: 0,
    serialized: 0,
    tagged: 0,
    prefixRenders: 0,
    awaitedInHook: 0,
  });

  cost.start();
  cost.digested.increment(2);
  cost.serialized.increment();
  cost.tagged.increment(3);
  cost.prefixRenders.increment();
  cost.awaitedInHook.increment(2);
  const snapshot = cost.snapshot();
  snapshot.digested = 99;
  assert.deepEqual(cost.stop(), {
    digested: 2,
    serialized: 1,
    tagged: 3,
    prefixRenders: 1,
    awaitedInHook: 2,
  });
  cost.digested.increment();
  assert.equal(cost.snapshot().digested, 2);
});

test("shim reports digest, serialization, prefix and awaited-call counts", async (t) => {
  const service = await httpServer(async (request, response, body) => {
    const envelope = { protocol_version: 3, request_id: body.request_id };
    if (request.url === HANDSHAKE) {
      return json(response, {
        ...envelope,
        cursor: { last_mid: null, last_digest: null, view_version: 0 },
        max_body_bytes: 1_048_576,
      });
    }
    assert.equal(request.url, STEP);
    const last = body.messages.at(-1);
    return json(response, {
      ...envelope,
      accepted: true,
      cursor: { last_mid: last.id, last_digest: last.digest, view_version: 0 },
      view: { view_version: 0, edits: [] },
    });
  });
  t.after(() => service.close());

  const cost = createCost();
  cost.start();
  const shim = createShim({ cost });
  const sessionID = "ses_cost";
  const messages = [
    {
      info: { id: "msg_user", sessionID, role: "user" },
      parts: [{ type: "text", text: "hello" }],
    },
    {
      info: { id: "msg_pending", sessionID, role: "assistant" },
      parts: [{ type: "text", text: "unfinished" }],
    },
  ];
  await shim.step({ origin: service.url, token: "private-test-token" }, sessionID, messages);

  assert.deepEqual(cost.stop(), {
    digested: 1,
    serialized: 2,
    tagged: 0,
    prefixRenders: 1,
    awaitedInHook: 2,
  });
});

test("window cost fixture is independent of session length and serializes only in the drain", async () => {
  const { createWindow } = await import("../shim/window.mjs");
  const { createQueue } = await import("../shim/queue.mjs");
  const measurements = [];
  for (const n of [1000, 20000]) {
    const cost = createCost();
    const initial = { lineage: "cost", first_ordinal: 0, cut: null, render_tags: true,
      view: {view_version:0, edits:[]} };
    const window = createWindow({ initial, cost });
    let ordinal = 0;
    const queue = createQueue({ cost, acknowledge: (reply) => window.acknowledge(reply), client: {
      async batch(batch) { return { accepted:true, assigned:batch.messages.map((m) => ({mid:m.mid, ordinal:ordinal++})) }; },
    } });
    queue.configure(initial);
    const message = (i) => ({ info:{id:`m${i}`,role:"user"},parts:[{id:`p${i}`,type:"text",text:"fixed body"}] });
    queue.enqueue(window.step(Array.from({length:n}, (_, i) => message(i))));
    await queue.idle();
    cost.start();
    queue.enqueue(window.step(Array.from({length:n+2}, (_, i) => message(i))));
    const hook = cost.snapshot();
    assert.deepEqual(hook, {digested:1,serialized:0,tagged:2,prefixRenders:0,awaitedInHook:0});
    await queue.idle();
    const drained = cost.stop();
    assert.equal(drained.serialized, 2);
    measurements.push({hook,drained});
    console.log(`window_cost N=${n} Δ=2 ${JSON.stringify({hook,drained})}`);
    queue.close();
  }
  assert.deepEqual(measurements[0], measurements[1]);
});
