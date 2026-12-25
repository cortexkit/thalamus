import assert from "node:assert/strict";
import test from "node:test";
import { createWindow, registerWindow } from "../head/window.ts";
import type { HeadSession } from "../head/bootstrap.ts";
import type { HeadConnection } from "../head/connect.ts";
import { createStep } from "../head/step.ts";
import type { StepRenderedBody } from "../wire.ts";
import { FakeSessionManager, fakePi, message } from "./fake-pi.ts";
import { fake } from "./fakes.ts";

function chain(size: number) {
  return Array.from({ length: size }, (_, index) => message(`m${index}`, index ? `m${index - 1}` : null));
}

const tick = () => new Promise((resolve) => setTimeout(resolve, 0));

// The module reads Pi's journal itself, so the window hands it no entry: a turn's end
// only says that Pi wrote something.
test("a turn end tells the module Pi wrote, and a model request hands nothing over", async () => {
  const told: unknown[][] = [];
  const window = createWindow({ wrote: async (...args: unknown[]) => { told.push(args); } });
  const pi = fakePi();
  const manager = new FakeSessionManager(chain(3));
  // One attached session: a new connection would close the window made for the last.
  const attached = fake<HeadSession>({ connection: {}, initial: {} });
  registerWindow(pi, { head: { session: () => attached }, create: () => window });
  const ctx = { sessionManager: manager, abort() {} };
  manager.resetCounters();
  assert.deepEqual(await pi.emit("context", { messages: [] }, ctx), [undefined]);
  assert.deepEqual(told, [], "a model request tells the module nothing by itself");
  assert.equal(manager.calls.getEntry, 0, "and walks none of Pi's entries for it");
  await pi.emit("turn_end", {}, ctx);
  assert.deepEqual(told, [[]], "one call, naming no entry");
});

test("a turn end the module couldn't be told of is reported, never thrown into Pi", async () => {
  const errors: unknown[] = [];
  const window = createWindow({ wrote: async () => { throw new Error("module down"); }, onError: (error) => errors.push(error) });
  const pi = fakePi();
  const attached = fake<HeadSession>({ connection: {}, initial: {} });
  registerWindow(pi, { head: { session: () => attached }, create: () => window });
  await pi.emit("turn_end", {}, { sessionManager: new FakeSessionManager(chain(1)) });
  await tick();
  assert.equal(errors.length, 1);
});

test("hook_registrar_leaves_unattached_sessions_alone_and_closes_on_shutdown", async () => {
  let told = 0;
  const window = createWindow({ wrote: async () => { told++; } });
  const pi = fakePi();
  let attached: HeadSession | undefined;
  let created = 0;
  const registration = registerWindow(pi, { head: { session: () => attached }, create: ({ sessionID, connection, initial }) => {
    created++;
    assert.equal(sessionID, "pi-session");
    assert.strictEqual(connection, attached!.connection);
    assert.strictEqual(initial, attached!.initial);
    return window;
  } });
  const ctx = { sessionManager: new FakeSessionManager(chain(3)) };
  await pi.emit("context", {}, ctx);
  await pi.emit("turn_end", {}, ctx);
  assert.equal(created, 0);
  assert.equal(told, 0, "an unattached session's turn end tells the module nothing");
  attached = fake<HeadSession>({ connection: {}, initial: { lineage: "line" } });
  await pi.emit("context", {}, ctx);
  await pi.emit("turn_end", {}, ctx);
  assert.equal(created, 1);
  assert.equal(told, 1);
  assert.strictEqual(registration.window("pi-session"), window);
  await pi.emit("session_shutdown", {}, ctx);
  assert.equal(registration.window("pi-session"), undefined);
  window.turnEnd();
  assert.equal(told, 1, "a closed window tells the module nothing");
});

test("each rendered request reports its timing once, and the request never waits on the report", async () => {
  let clock = 100;
  const sent: StepRenderedBody[] = [];
  const connection = fake<HeadConnection>({
    // The module's answer takes 30 ms, a wait on the compaction provider included.
    step: async () => { clock += 30; return { per_request: true, view_version: null }; },
    stepRefused: async () => ({}),
    available: async () => {},
    inOutage: () => false,
    outageRecovery: () => ({ count: 0, elapsedMs: 0 }),
    // A report the module never answers.
    stepRendered: (report: StepRenderedBody) => { sent.push(report); return new Promise(() => {}); },
  });
  const window = createWindow({ step: () => createStep({ connection, helpers: { toMessages: () => [] },
    clean: async () => (text) => text, now: () => clock }) });
  const pi = fakePi();
  registerWindow(pi, { head: { session: () => fake<HeadSession>({ connection, initial: {} }) }, create: () => window, now: () => clock });
  const ctx = { sessionManager: new FakeSessionManager(chain(3)), abort() {} };
  const messages = [{ role: "user", content: "hi" }, { role: "assistant", content: [{ type: "text", text: "yes" }] }];
  // With no plan and no rides, the request goes out as Pi built it.
  assert.deepEqual(await pi.emit("context", { messages }, ctx), [undefined]);
  assert.deepEqual(sent, [], "the report goes out after the handler has returned");
  await tick();
  assert.deepEqual(sent, [{ elapsed_ms: 30, wait_ms: 30, entries: 2, view_version: null, cached: false }]);
});

test("Pi acknowledges a newly rendered view, retries a lost ack, and leaves later renders unblocked", async () => {
  const views: number[] = [];
  const reports: StepRenderedBody[] = [];
  const connection = fake<HeadConnection>({
    step: async () => ({ per_request: true, view_version: 2, ack_view: views.length < 2 }),
    stepRefused: async () => ({}),
    stepRendered: async (report: StepRenderedBody) => { reports.push(report); },
    ackView: async (version: number) => {
      views.push(version);
      if (views.length === 1) throw Error("link unavailable");
      return { view_recorded: true };
    },
    available: async () => {},
    inOutage: () => false,
    outageRecovery: () => ({ count: 0, elapsedMs: 0 }),
  });
  const window = createWindow({ step: () => createStep({ connection, helpers: { toMessages: () => [] },
    clean: async () => (text) => text }) });
  const pi = fakePi();
  registerWindow(pi, { head: { session: () => fake<HeadSession>({ connection, initial: {} }) }, create: () => window });
  const ctx = { sessionManager: new FakeSessionManager(chain(3)), abort() { assert.fail("the ack cannot stop the turn"); } };
  const messages = [{ role: "user", content: "hi" }];
  assert.deepEqual(await pi.emit("context", { messages }, ctx), [undefined]);
  assert.deepEqual(views, [2]);
  assert.deepEqual(await pi.emit("context", { messages }, ctx), [undefined]);
  assert.deepEqual(views, [2, 2]);
  assert.deepEqual(await pi.emit("context", { messages }, ctx), [undefined]);
  assert.deepEqual(views, [2, 2]);
  await tick();
  assert.equal(reports.length, 3);
  assert.equal(typeof reports[1].parts_us?.view_ack, "number");
  assert.equal(reports[2].parts_us?.view_ack, undefined);
  console.log(`Pi view acknowledgement: ${reports[1].parts_us!.view_ack} µs (stand-in module)`);
});

// Every request asks the module, even after an answer said the run's requests needn't
// (head/step.ts): that answer leaves Pi's messages as Pi built them.
test("every request asks the module, and an answer with nothing to render leaves Pi's messages", async () => {
  let asked = 0;
  const connection = fake<HeadConnection>({
    step: async () => { asked++; return { per_request: false }; },
    stepRefused: async () => ({}),
    stepRendered: async () => ({}),
    available: async () => {},
    inOutage: () => false,
    outageRecovery: () => ({ count: 0, elapsedMs: 0 }),
  });
  const window = createWindow({ step: () => createStep({ connection, helpers: { toMessages: () => [] },
    clean: async () => (text) => text }) });
  const pi = fakePi();
  registerWindow(pi, { head: { session: () => fake<HeadSession>({ connection, initial: {} }) }, create: () => window });
  const ctx = { sessionManager: new FakeSessionManager(chain(3)), abort() {} };
  const messages = [{ role: "user", content: "hi" }];
  assert.deepEqual(await pi.emit("context", { messages }, ctx), [undefined], "Pi's own messages, unchanged");
  assert.deepEqual(await pi.emit("context", { messages }, ctx), [undefined]);
  await pi.emit("agent_start", {}, ctx);
  assert.deepEqual(await pi.emit("context", { messages }, ctx), [undefined]);
  assert.equal(asked, 3, "each request asked");
});
