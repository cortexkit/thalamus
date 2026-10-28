import assert from "node:assert/strict";
import test from "node:test";
import { chatParamsLifetime, createRides, requestModel, surfaceDigest } from "../shim/rides.mjs";
import { createShim } from "../shim/index.mjs";
import { createCost } from "../shim/cost.mjs";

const surface = (tools = [{ name: "shell", input_schema: { type: "object" } }], system_digest = "frozen") => ({ tools, system_digest });
const ttl = (ms, configured = true, model = "p/a") => ({ model, ms, configured });
const input = (id = "a") => ({ sessionID: "s", model: { providerID: "p", id, api: { npm: "@ai-sdk/anthropic" } } });
function fixture(options = {}) {
  let clock = 0;
  const calls = [], views = [];
  let answer = { nothing: true };
  const rides = createRides({ now: () => clock, ride: async (_settings, _id, request, deadline) => {
    calls.push({ ...request, deadline });
    return typeof answer === "function" ? answer() : answer;
  }, ...options });
  rides.observe("s", { surface: surface() });
  return {
    rides, calls, views,
    advance(ms) { clock += ms; },
    answer(value) { answer = value; },
    step(model = "p/a") { return rides.before({ sessionID: "s", model, push: (change) => views.push(change) }); },
  };
}

test("no cause does not ride, including the first request", async () => {
  const f = fixture();
  await f.step();
  f.advance(60 * 60_000);
  await f.step();
  assert.deepEqual(f.calls, []);
});

test("model change alone rides at the transform boundary", async () => {
  const f = fixture();
  await f.step();
  await f.step("p/b");
  await f.step("p/b");
  assert.deepEqual(f.calls.map((c) => c.cause), ["model_change"]);
  assert.equal(f.calls[0].model, "p/b");
  assert.equal(f.calls[0].deadline_ms, 10_000);
});

test("tool_list_change_rides_surface_change", async () => {
  const f = fixture();
  await f.step();
  f.rides.observe("s", { surface: surface([{ name: "read", input_schema: { type: "object" } }]) });
  await f.step();
  await f.step();
  assert.deepEqual(f.calls.map((c) => c.cause), ["surface_change"]);
  assert.equal(f.calls[0].surface_digest, surfaceDigest(surface([{ name: "read", input_schema: { type: "object" } }])));
});

test("a host restarted for a plan change rides surface_change before its first request", async () => {
  // A fresh process has no earlier surface; the module's flag says one was replaced.
  const fresh = fixture();
  fresh.rides.observe("s", { surface: surface(), surface_changed: true });
  await fresh.step();
  await fresh.step();
  assert.deepEqual(fresh.calls.map((c) => c.cause), ["surface_change"]);
  // Without the flag, a fresh process's first request does not ride.
  const plain = fixture();
  plain.rides.observe("s", { surface: surface(), surface_changed: false });
  await plain.step();
  assert.deepEqual(plain.calls, []);
});

test("frozen system and input schema changes each ride once", async () => {
  const f = fixture();
  await f.step();
  f.rides.observe("s", { surface: surface(undefined, "new-system") });
  await f.step();
  f.rides.observe("s", { surface: surface([{ name: "shell", input_schema: { type: "object", required: ["cmd"] } }], "new-system") });
  await f.step();
  assert.deepEqual(f.calls.map((c) => c.cause), ["surface_change", "surface_change"]);
});

test("TTL expiry alone rides once and uses time since the last request", async () => {
  const f = fixture();
  f.rides.observe("s", { cache_ttl: ttl(100) });
  await f.step();
  f.advance(99);
  await f.step();
  f.advance(99);
  await f.step();
  assert.equal(f.calls.length, 0);
  f.advance(100);
  await f.step();
  await f.step();
  assert.deepEqual(f.calls.map((c) => c.cause), ["ttl_expired"]);
  assert.equal(f.calls[0].sent_ttl_ms, 100);
});

test("two causes at one boundary ride only once", async () => {
  const f = fixture();
  f.rides.observe("s", { cache_ttl: ttl(100) });
  await f.step();
  f.advance(100);
  f.rides.observe("s", { surface: surface([], "other") });
  await f.step();
  assert.deepEqual(f.calls.map((c) => c.cause), ["surface_change"]);
});

test("configured_ttl_beats_chat_params", async () => {
  const f = fixture();
  f.rides.observe("s", { cache_ttl: ttl(10) });
  f.rides.params({ ...input(), model: { ...input().model, api: { npm: "@ai-sdk/anthropic" } } }, {});
  await f.step();
  f.advance(10);
  await f.step();
  assert.deepEqual(f.calls.map((c) => c.cause), ["ttl_expired"]);
  assert.equal(f.calls[0].sent_ttl_ms, 10);
});

test("chat.params beats the provider default", async () => {
  const f = fixture();
  f.rides.observe("s", { cache_ttl: ttl(1, false) });
  f.rides.params(input(), { options: { cacheControl: { type: "ephemeral", ttl: "1h" } } });
  await f.step();
  f.advance(5 * 60_000);
  await f.step();
  assert.equal(f.calls.length, 0);
  f.advance(60 * 60_000);
  await f.step();
  assert.equal(f.calls[0].sent_ttl_ms, 60 * 60_000);
});

test("provider default is used without a chat.params lifetime", async () => {
  const f = fixture();
  f.rides.observe("s", { cache_ttl: ttl(15, false) });
  await f.step();
  f.advance(15);
  await f.step();
  assert.equal(f.calls[0].sent_ttl_ms, 15);
});

test("configured null never expires despite observed markers", async () => {
  const f = fixture();
  f.rides.observe("s", { cache_ttl: ttl(null) });
  f.rides.params(input(), { options: { cacheControl: { type: "ephemeral" } } });
  await f.step();
  f.advance(1_000_000_000);
  await f.step();
  assert.equal(f.calls.length, 0);
});

test("newest entry replaces older configuration and other models are ignored", async () => {
  const f = fixture();
  f.rides.observe("s", { cache_ttl: ttl(null) });
  await f.step();
  f.rides.observe("s", { cache_ttl: ttl(5, false) });
  f.rides.observe("s", { cache_ttl: ttl(null, true, "other/model") });
  f.advance(5);
  await f.step();
  assert.deepEqual(f.calls.map((c) => c.cause), ["ttl_expired"]);
  assert.equal(f.calls[0].sent_ttl_ms, 5);
});

test("model_switch_forgets_previous_lifetime", async () => {
  const f = fixture();
  f.rides.observe("s", { cache_ttl: ttl(5) });
  f.rides.params(input(), { options: { cacheControl: { type: "ephemeral" } } });
  await f.step();
  f.advance(1_000_000);
  await f.step("p/b");
  f.advance(1_000_000);
  await f.step("p/b");
  await f.step("p/a");
  f.advance(1_000_000);
  await f.step("p/a");
  assert.deepEqual(f.calls.map((c) => c.cause), ["model_change", "model_change"]);
});

test("newest matching lifetime wins, including nothing and view answers", async () => {
  const f = fixture();
  f.rides.observe("s", { cache_ttl: ttl(100) });
  f.rides.observe("s", { cache_ttl: ttl(1, false, "other/model") });
  await f.step();
  f.answer({ nothing: true, cache_ttl: ttl(5, true, "p/b") });
  await f.step("p/b");
  f.advance(5);
  f.answer({ view: { view_version: 7, edits: [], cache_ttl: ttl(30) }, cache_ttl: ttl(20, true, "p/b") });
  await f.step("p/b");
  f.advance(10);
  await f.step("p/b");
  assert.deepEqual(f.calls.map((c) => c.cause), ["model_change", "ttl_expired"]);
  assert.equal(f.views[0].view.view_version, 7);
  f.rides.observe("s", { view: { cache_ttl: ttl(2, true, "p/b") } });
  f.advance(2);
  await f.step("p/b");
  assert.equal(f.calls.at(-1).sent_ttl_ms, 2);
});

test("nothing, unavailable, and missed deadline proceed with the current view", async () => {
  const f = fixture({ deadlineMs: 5 });
  await f.step();
  await f.step("p/b");
  f.answer(() => { throw new Error("unreachable"); });
  await f.step("p/c");
  f.answer(() => new Promise(() => {}));
  await f.step("p/d");
  assert.equal(f.calls.length, 3);
  assert.deepEqual(f.views, []);
});

test("chat.params captures explicit one-hour and marker five-minute lifetimes", () => {
  const anthropic = { ...input(), model: { ...input().model, api: { npm: "@ai-sdk/anthropic" } } };
  assert.deepEqual(chatParamsLifetime(anthropic, {}), { model: "p/a", ms: 300_000 });
  assert.deepEqual(chatParamsLifetime(input(), { options: { cacheControl: { type: "ephemeral", ttl: "1h" } } }), { model: "p/a", ms: 3_600_000 });
  assert.equal(chatParamsLifetime({ ...input(), model: { providerID: "p", id: "a" } }, {}), null);
  assert.equal(requestModel({ model: { providerID: "p", modelID: "a" } }), "p/a");
  assert.equal(requestModel({ role: "assistant", providerID: "p", modelID: "a" }), "p/a");
});

// Compare the real window hook with and without model metadata. Both runs do the
// same cursor check and tagging; adding rebuild detection must read no bodies.
test("ride_check_reads_no_messages", async () => {
  for (const size of [1000, 20_000]) {
    const run = async (withModel) => {
      const cost = createCost();
      const shim = createShim({ cost, connect: () => ({
        open: async () => ({ lineage: "l", first_ordinal: 0, view: { view_version: 0, edits: [] } }),
        enqueue() {}, close() {}, resync() {},
      }) });
      const messages = Array.from({ length: size }, (_, i) => ({
        info: { id: `m${i}`, role: "user", ...(withModel ? { model: { providerID: "p", modelID: "a" } } : {}) },
        parts: [{ id: `t${i}`, type: "text", text: "hello" }],
      }));
      await shim.step({}, "s", structuredClone(messages));
      cost.start();
      await shim.step({}, "s", structuredClone(messages));
      const result = cost.stop();
      assert.ok(result.digested <= 1, "cache-rebuild detection must not digest the prefix");
      shim.forget("s");
      return result;
    };
    assert.deepEqual(await run(true), await run(false));
  }
});


test("each cause rides before the transform renders its upcoming request", async (t) => {
  const { httpServer, json } = await import("./helpers.mjs");
  const calls = [];
  const server = await httpServer((request, response, body) => {
    assert.equal(request.url, "/bridge/v4/shim/ride");
    calls.push(body);
    json(response, { protocol_version: 4, request_id: body.request_id,
      view: { view_version: calls.length, edits: [{ op: "replace_text", mid: "m0", part: 0, text: `${body.cause} view` }] } });
  });
  t.after(() => server.close());
  let clock = 0, push;
  const shim = createShim({ now: () => clock, connect: (_settings, _session, hooks) => {
    push = hooks.push;
    return { open: async () => ({ lineage: "l", first_ordinal: 0, surface: surface(),
      cache_ttl: ttl(100), view: { view_version: 0, edits: [] } }), enqueue() {}, resync() {}, close() {} };
  } });
  t.after(() => shim.forget("s"));
  const messages = (modelID = "a") => [{ info: { id: "m0", role: "user", model: { providerID: "p", modelID } }, parts: [{ id: "part", type: "text", text: "raw" }] }];
  const settings = { origin: server.url, token: "test" };
  await shim.step(settings, "s", messages());
  clock = 100;
  const expired = messages();
  await shim.step(settings, "s", expired);
  assert.equal(expired[0].parts[0].text, "ttl_expired view");
  push({ surface: surface([{ name: "new_tool", input_schema: { type: "object" } }]) });
  const changed = messages();
  await shim.step(settings, "s", changed);
  assert.equal(changed[0].parts[0].text, "surface_change view");
  const switched = [...messages(), { ...messages("b")[0], info: { ...messages("b")[0].info, id: "m1" } }];
  await shim.step(settings, "s", switched);
  assert.equal(switched[0].parts[0].text, "model_change view");
  assert.deepEqual(calls.map((c) => c.cause), ["ttl_expired", "surface_change", "model_change"]);
});


async function modelMetadataCost(t, size, newUser) {
  const { httpServer, json } = await import("./helpers.mjs");
  const calls = [];
  const server = await httpServer((_request, response, body) => {
    calls.push(body);
    json(response, { protocol_version: 4, request_id: body.request_id, nothing: true });
  });
  t.after(() => server.close());
  const cost = createCost();
  const shim = createShim({ cost, connect: () => ({
    open: async () => ({ lineage: "l", first_ordinal: 0, surface: surface(), view: { view_version: 0, edits: [] } }),
    enqueue() {}, close() {}, resync() {},
  }) });
  t.after(() => shim.forget("s"));
  const settings = { origin: server.url, token: "test" };
  const prefix = Array.from({ length: size }, (_, i) => ({
    info: { id: `m${i}`, role: "user", model: { providerID: "p", modelID: "a" } },
    parts: [{ id: `p${i}`, type: "text", text: "hello" }],
  }));
  await shim.step(settings, "s", structuredClone(prefix));
  const next = { info: newUser ? { id: "new", role: "user", model: { providerID: "p", modelID: "b" } }
    : { id: "task", role: "assistant", parentID: `m${size - 1}`, providerID: "task-provider", modelID: "task-model", time: { completed: 1 } },
    parts: [{ id: "new-part", type: "text", text: "new text" }] };
  cost.start();
  await shim.step(settings, "s", [...structuredClone(prefix), next]);
  const counts = cost.stop();
  assert.ok(counts.digested <= 1, "model metadata must not read prefix bodies");
  assert.equal(counts.serialized, 0);
  assert.equal(counts.prefixRenders, 0);
  assert.equal(counts.tagged, 1);
  assert.equal(counts.awaitedInHook, newUser ? 1 : 0);
  assert.deepEqual(calls.map((c) => c.cause), newUser ? ["model_change"] : []);
  if (newUser) assert.equal(calls[0].model, "p/b");
}

test("task assistant model cannot trigger a ride or read prefix bodies", async (t) => {
  for (const size of [1000, 20_000]) await modelMetadataCost(t, size, false);
});

test("new user model triggers exactly one ride without reading prefix bodies", async (t) => {
  for (const size of [1000, 20_000]) await modelMetadataCost(t, size, true);
});
