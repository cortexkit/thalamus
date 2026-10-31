import test from "node:test";
import assert from "node:assert/strict";
import { createHeadRides } from "../head/rides.mjs";

const model = { provider: "provider", id: "one", name: "Display name" };
const other = { ...model, id: "two" };
const surface = { tools: ["read"], system_digest: "system-one" };
const settings = { origin: "http://module.invalid", token: "test-token" };

function fixture({ ride } = {}) {
  let now = 0;
  let reads = 0;
  const hooks = new Map();
  const calls = [];
  const pushed = [];
  const ctx = { model, sessionManager: {
    getSessionId: () => "session",
    getEntries() { reads++; return []; },
    getBranch() { reads++; return []; },
    getEntry() { reads++; return undefined; },
  } };
  const rides = createHeadRides({ on: (name, fn) => hooks.set(name, fn) }, {
    now: () => now,
    ride: async (...args) => { calls.push(args); return ride ? ride(...args) : {}; },
  });
  return { rides, ctx, hooks, calls, pushed, reads: () => reads,
    time: (value) => { now = value; },
    before: (context = ctx) => rides.before({ settings, ctx: context, push: (value) => pushed.push(value) }),
    select: (next, context = ctx) => hooks.get("model_select")({ type: "model_select", model: next,
      previousModel: context.model, source: "set" }, context),
  };
}

test("model_select_rides_model_change_once", async () => {
  const f = fixture();
  await f.before();
  f.select(other);
  assert.equal(f.calls.length, 0, "selection waits for the provider request");
  await f.before();
  await f.before();
  assert.equal(f.calls.length, 1);
  const [sentSettings, sessionID, fields, deadline] = f.calls[0];
  assert.equal(sentSettings, settings);
  assert.equal(sessionID, "session");
  assert.deepEqual(fields, { cause: "model_change", model: "provider/two", surface_digest: null,
    sent_ttl_ms: null, deadline_ms: 10_000 });
  assert.equal(deadline, 10_000);
});

test("no_cause_no_ride_including_same_model_selection", async () => {
  const f = fixture();
  f.rides.observe("session", { surface });
  f.rides.params("session", { model, ms: 100 });
  await f.before();
  f.select({ ...model, name: "Renamed display label" });
  f.rides.observe("session", { surface: { ...surface } });
  f.time(99);
  await f.before();
  await f.before();
  assert.deepEqual(f.calls, []);
});

test("surface_change_rides_once", async () => {
  const f = fixture();
  f.rides.observe("session", { surface });
  await f.before();
  f.rides.observe("session", { surface: { ...surface, tools: ["read", "write"] } });
  await f.before();
  await f.before();
  assert.equal(f.calls.length, 1);
  assert.equal(f.calls[0][2].cause, "surface_change");
  assert.match(f.calls[0][2].surface_digest, /^[a-f0-9]{64}$/);
});

test("explicit_surface_change_can_ride_after_restart_once", async () => {
  const f = fixture();
  f.rides.observe("session", { surface, surface_changed: true });
  await f.before();
  await f.before();
  assert.deepEqual(f.calls.map((call) => call[2].cause), ["surface_change"]);
});

test("ttl_expiry_rides_once_at_the_observed_lifetime", async () => {
  const f = fixture();
  f.rides.params("session", { model, ms: 100 });
  await f.before();
  f.time(100);
  await f.before();
  await f.before();
  assert.equal(f.calls.length, 1);
  assert.equal(f.calls[0][2].cause, "ttl_expired");
  assert.equal(f.calls[0][2].sent_ttl_ms, 100);
});

test("cache_lifetime_precedence_stays_in_the_shared_core", async (t) => {
  for (const { name, configured, providerMs, observedMs, checkAt, expected } of [
    { name: "configured provider overrides observation", configured: true, providerMs: 100, observedMs: 10, checkAt: 10, expected: [] },
    { name: "configured null disables expiry", configured: true, providerMs: null, observedMs: 10, checkAt: 100, expected: [] },
    { name: "observation overrides provider default", configured: false, providerMs: 10, observedMs: 100, checkAt: 10, expected: [] },
    { name: "provider default is the fallback", configured: false, providerMs: 10, observedMs: undefined, checkAt: 10, expected: ["ttl_expired"] },
    { name: "configured provider can expire earlier", configured: true, providerMs: 10, observedMs: 100, checkAt: 10, expected: ["ttl_expired"] },
  ]) {
    await t.test(name, async () => {
      const f = fixture();
      f.rides.observe("session", { view: { cache_ttl: { model: "provider/one", ms: providerMs, configured } } });
      if (observedMs !== undefined) f.rides.params("session", { model, ms: observedMs });
      await f.before();
      f.time(checkAt);
      await f.before();
      await f.before();
      assert.deepEqual(f.calls.map((call) => call[2].cause), expected);
      if (expected.length) assert.equal(f.calls[0][2].sent_ttl_ms, providerMs);
    });
  }
});

test("simultaneous_causes_ride_only_the_shared_core_winner", async () => {
  const f = fixture();
  f.rides.observe("session", { surface });
  f.rides.params("session", { model, ms: 10 });
  await f.before();
  f.time(10);
  f.select(other);
  f.rides.params("session", { model: other, ms: 10 });
  f.rides.observe("session", { surface: { ...surface, system_digest: "system-two" } });
  await f.before();
  await f.before();
  assert.deepEqual(f.calls.map((call) => call[2].cause), ["model_change"]);
  f.time(20);
  f.rides.observe("session", { surface });
  await f.before();
  await f.before();
  assert.deepEqual(f.calls.map((call) => call[2].cause), ["model_change", "surface_change"]);
});

test("model_identity_includes_provider_and_discards_the_previous_models_ttl", async () => {
  const f = fixture();
  f.rides.observe("session", { cache_ttl: { model: "provider/one", ms: 10, configured: true } });
  f.rides.params("session", { model, ms: 10 });
  await f.before();
  f.select({ ...model, provider: "another-provider" });
  f.time(100);
  await f.before();
  f.time(200);
  await f.before();
  assert.equal(f.calls.length, 1);
  assert.equal(f.calls[0][2].model, "another-provider/one");
  assert.equal(f.calls[0][2].sent_ttl_ms, null);
});

test("ride_check_reads_no_session_entries", async () => {
  const f = fixture();
  f.rides.observe("session", { surface });
  f.rides.params("session", { model, ms: 10 });
  await f.before();
  f.select(other);
  await f.before();
  f.rides.observe("session", { surface: { ...surface, tools: [] } });
  await f.before();
  f.rides.params("session", { model: other, ms: 10 });
  f.time(10);
  await f.before();
  await f.before();
  assert.deepEqual(f.calls.map((call) => call[2].cause), ["model_change", "surface_change", "ttl_expired"]);
  assert.equal(f.reads(), 0);
});

test("sessions_are_isolated_and_forget_resets_the_baseline", async () => {
  const f = fixture();
  const second = { ...f.ctx, sessionManager: { getSessionId: () => "second" } };
  await f.before();
  await f.before(second);
  f.select(other);
  await f.before(second);
  assert.deepEqual(f.calls, []);
  await f.before();
  f.rides.observe("session", { surface_changed: true });
  f.rides.params("session", { model: other, ms: 1 });
  f.rides.forget("session");
  f.time(100);
  await f.before();
  assert.equal(f.calls.length, 1);
  f.select(other);
  await f.before();
  assert.equal(f.calls.length, 2, "forget also discards the selected model");
});

test("ride_reply_view_is_forwarded_to_the_window", async () => {
  const view = { view_version: 2, edits: [] };
  const f = fixture({ ride: async () => ({ view }) });
  await f.before();
  f.select(other);
  await f.before();
  assert.deepEqual(f.pushed, [{ view }]);
});

test("ride_failure_does_not_block_or_retry_the_model_request", async () => {
  const f = fixture({ ride: async () => { throw new Error("offline"); } });
  await f.before();
  f.select(other);
  await f.before();
  await f.before();
  assert.equal(f.calls.length, 1);
  assert.deepEqual(f.pushed, []);
});
