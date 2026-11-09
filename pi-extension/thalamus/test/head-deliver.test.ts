import test from "node:test";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { createDeliveries, createDeliveryWindow, registerDeliveries } from "../head/deliver.ts";
import type { Claim, DeliveryOptions, DeliveryWindow } from "../head/deliver.ts";
import type { HeadSession } from "../head/bootstrap.ts";
import type { ExtensionContext } from "../host.ts";
import type { QueueClient } from "../shim/queue.ts";
import type { DeliveryRequest, LandedBody, WindowState } from "../wire.ts";
import { agentPi, sessionPi, fakePi, FakeSessionManager, message } from "./fake-pi.ts";
import { fake } from "./fakes.ts";
import type { Loose, Observed } from "./fakes.ts";

// The deliveries as these tests drive them: given a Pi with only the send a test
// expects, module seams that may answer synchronously (the deliveries await either way),
// and hand-written contexts, rows and handoffs.
type TestOptions = {
  pi: object;
  handoff: (claim: { id: string; request: DeliveryRequest }) => unknown;
  confirmPush: (landed: LandedBody) => unknown;
  onError?: (error: Observed) => void;
};
const deliveries = (options: TestOptions) =>
  createDeliveries(fake<DeliveryOptions>(options)) as Loose<ReturnType<typeof createDeliveries>>;

function deferred() {
  let resolve!: (value?: unknown) => void;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
}

// A push as the module offers it, with every request field the module sends.
type TestPush = { kind: string; id: string; request: DeliveryRequest & Record<string, unknown> };
function push(id: string, text = id, kind: DeliveryRequest["class"] = "steer"): TestPush {
  return { kind: "deliver", id, request: { delivery_id: id, session: "pi-session",
    class: kind, origin: "person", text, caller: { caller: "core" }, hold_limit: null } };
}

// This module seam owns the receipt state across adapter instances. Its claim
// and withdrawal commit synchronously; the extension cannot choose the winner.
function moduleSeam() {
  const receipts = new Map<string, { push: TestPush; state: string }>();
  const confirmations: LandedBody[] = [];
  const claims: string[] = [];
  return {
    receipts, confirmations, claims,
    offer(...pushes: TestPush[]) { for (const item of pushes) receipts.set(item.id, { push: item, state: "accepted" }); },
    snapshot() { return { pushes: [...receipts.values()].filter((item) => item.state === "accepted").map((item) => item.push) }; },
    handoff({ id }: { id: string }) {
      claims.push(id);
      const item = receipts.get(id)!;
      if (item.state === "withdrawn") return "withdrawn";
      assert.equal(item.state, "accepted");
      item.state = "handed";
      return "handed";
    },
    withdraw(id: string) {
      const item = receipts.get(id)!;
      if (item.state !== "accepted") return "already_started";
      item.state = "withdrawn";
      return "retracted";
    },
    confirmPush(proof: LandedBody) {
      const item = receipts.get(proof.id)!;
      if (item.state === "landed") return;
      assert.equal(item.state, "handed");
      item.state = "landed";
      confirmations.push(proof);
    },
  };
}

function client() {
  const assigned = new Map<string, number>();
  return fake<QueueClient>({
    async batch(batch: Observed) {
      return { accepted: true, assigned: batch.messages.map(({ mid }: { mid: string }) => {
        if (!assigned.has(mid)) assigned.set(mid, assigned.size);
        return { mid, ordinal: assigned.get(mid) };
      }) };
    },
    async probe() { return { accepted: true }; },
  });
}

// The host a rig runs on: Pi's agent loop alone (agentPi) or its whole AgentSession
// (sessionPi). The tests read either one's fields as they need them.
type HostFactory = (options: Observed) => Promise<Observed>;

async function rig(t: TestContext, options: { factory?: HostFactory; [option: string]: unknown } = {}) {
  const authority = moduleSeam();
  const errors: unknown[] = [];
  const { factory = agentPi, ...hostOptions } = options;
  const host = await factory({ responses: async () => ({}), ...hostOptions });
  let receive: ((state: WindowState) => Promise<void>) | undefined;
  let window: DeliveryWindow | undefined;
  const connection = {};
  let attached = true;
  let subscriptions = 0;
  let unsubscribed = 0;
  const registrar = registerDeliveries(host.pi, {
    head: { session: () => attached ? fake<HeadSession>({ connection, initial: { lineage: "line", first_ordinal: 0, pushes: [] } }) : undefined },
    create: (session) => {
      // The seam answers claims and landings synchronously, which the deliveries await.
      window = createDeliveryWindow({ ...session, client: client(), handoff: fake<Claim>(authority.handoff),
        confirmPush: fake<DeliveryOptions["confirmPush"]>(authority.confirmPush), onError: (error) => errors.push(error) });
      return window;
    },
    subscribe(_session, callback) {
      subscriptions++;
      receive = callback;
      return () => { unsubscribed++; };
    },
    onError: (error) => errors.push(error),
  });
  // The session attaches once it has started, and compose.ts then sets its deliveries up
  // with session_start's context, as this does.
  let started: ExtensionContext | undefined;
  host.pi.on("session_start", (_event: unknown, ctx: ExtensionContext) => { started = ctx; });
  if (host.initialize) await host.initialize();
  else await host.pi.emit("session_start", {}, host.ctx);
  registrar.attached(started!);
  t.after(() => { window?.queue.close(); host.session?.dispose(); });
  return { ...host, authority, errors, nativeErrors: host.errors,
    get window() { return window; },
    get subscriptions() { return subscriptions; },
    get unsubscribed() { return unsubscribed; },
    detach() { attached = false; },
    async offer(...pushes: TestPush[]) { authority.offer(...pushes); await receive!(authority.snapshot()); },
    async flush() { await window!.deliveries.flush(); await window!.queue.idle(); },
  };
}

test("AgentSession input preflight cannot reorder the adapter's steers", async (t) => {
  const providerEntered = deferred();
  const providerRelease = deferred();
  const inputEntered = deferred();
  const inputRelease = deferred();
  const firstEnqueued = deferred();
  t.after(() => { providerRelease.resolve(); inputRelease.resolve(); });
  const inputs: string[] = [];
  const enqueued: string[] = [];
  let sawFirstEntry = false;
  let calls = 0;
  const host = await rig(t, { factory: sessionPi,
    responses: async () => {
      if (calls++ === 0) { providerEntered.resolve(); await providerRelease.promise; }
      return {};
    },
    input: async (event: Observed) => {
      if (event.source !== "extension") return { action: "continue" };
      inputs.push(event.text);
      if (event.text === "first") { inputEntered.resolve(); await inputRelease.promise; }
      else sawFirstEntry = host.manager.getEntries().some((entry: Observed) =>
        entry.message?.role === "user" && entry.message.content[0]?.text === "rewritten first");
      return { action: "transform", text: `rewritten ${event.text}` };
    },
  });
  const steer = host.agent.steer.bind(host.agent);
  host.agent.steer = (entry: Observed) => {
    steer(entry);
    enqueued.push(entry.content[0].text);
    if (enqueued.length === 1) firstEnqueued.resolve();
  };
  host.start("person");
  await providerEntered.promise;
  await host.offer(push("first", "first"), push("second", "second"));
  await inputEntered.promise;
  assert.deepEqual(inputs, ["first"]);
  assert.deepEqual(host.authority.claims, ["first"]);
  inputRelease.resolve();
  await firstEnqueued.promise;
  providerRelease.resolve();
  await host.idle();
  await host.flush();
  assert.equal(sawFirstEntry, true);
  assert.deepEqual(inputs, ["first", "second"]);
  assert.deepEqual(enqueued, ["rewritten first", "rewritten second"]);
  assert.deepEqual(host.authority.confirmations.map(({ id }: LandedBody) => id), ["first", "second"]);
  assert.deepEqual(host.authority.confirmations.map(({ entry_id }: LandedBody) => host.manager.getEntry(entry_id).message.content), [
    [{ type: "text", text: "rewritten first" }], [{ type: "text", text: "rewritten second" }],
  ]);
  assert.deepEqual(host.nativeErrors, []);
  assert.deepEqual(host.errors, []);
});

for (const steeringMode of ["all", "one-at-a-time"]) {
  test(`same-text steers land twice in FIFO order (${steeringMode})`, async (t) => {
    const entered = deferred();
    const release = deferred();
    t.after(() => release.resolve());
    let calls = 0;
    const host = await rig(t, { steeringMode, responses: async () => {
      if (calls++ === 0) { entered.resolve(); await release.promise; }
      return {};
    } });
    host.start("person");
    await entered.promise;
    await host.offer(push("first", "same text"), push("second", "same text"));
    assert.equal(host.sends.length, 1);
    assert.equal(host.authority.receipts.get("second").state, "accepted");
    assert.deepEqual(host.authority.confirmations, []);
    release.resolve();
    await host.idle();
    await host.flush();
    assert.deepEqual(host.authority.confirmations.map(({ id }: LandedBody) => id), ["first", "second"]);
    const entries = host.authority.confirmations.map(({ entry_id }: LandedBody) => host.manager.getEntry(entry_id));
    assert.notEqual(entries[0].id, entries[1].id);
    assert.deepEqual(entries.map((entry: Observed) => entry.message.content), [
      [{ type: "text", text: "same text" }], [{ type: "text", text: "same text" }],
    ]);
    assert.deepEqual(host.errors, []);
  });
}

test("a deferred follow-up cannot delay a later steer during a tool call", async (t) => {
  const entered = deferred();
  const release = deferred();
  t.after(() => release.resolve());
  let responses = 0;
  const host = await rig(t, {
    tools: [{ name: "wait", description: "wait", parameters: { type: "object", properties: {} },
      execute: async () => { entered.resolve(); await release.promise; return { content: [{ type: "text", text: "tool done" }] }; } }],
    responses: async () => responses++ === 0 ? { stopReason: "toolUse",
      content: [{ type: "toolCall", id: "call", name: "wait", arguments: {} }] } : {},
  });
  host.start("person");
  await entered.promise;
  await host.offer(push("next-run", "follow up", "queue"), push("now", "steer"));
  assert.deepEqual(host.sends, [{ text: "steer", options: { deliverAs: "steer" } }]);
  assert.equal(host.authority.receipts.get("next-run").state, "accepted");
  assert.deepEqual(host.authority.confirmations, []);
  release.resolve();
  await host.idle();
  await host.flush();
  assert.deepEqual(host.authority.confirmations.map(({ id }: LandedBody) => id), ["now", "next-run"]);
  assert.deepEqual(host.sends, [
    { text: "steer", options: { deliverAs: "steer" } }, { text: "follow up", options: undefined },
  ]);
  const steer = host.authority.confirmations[0];
  const tool = host.manager.entries.find((entry: Observed) => entry.message.role === "toolResult");
  assert.equal(host.manager.getEntry(steer.entry_id).parentId, tool.id);
  assert.equal(steer.step.included_through_mid, steer.entry_id);
  const nextStep = host.requests[1];
  assert.equal(nextStep.at(-2).role, "toolResult");
  assert.deepEqual(nextStep.at(-1).content, [{ type: "text", text: "steer" }]);
  assert.deepEqual(host.errors, []);
});

test("idle starts are handed off one at a time, after the preceding user entry is included", async (t) => {
  const entered = deferred();
  const release = deferred();
  t.after(() => release.resolve());
  let calls = 0;
  const host = await rig(t, { responses: async () => {
    if (calls++ === 0) { entered.resolve(); await release.promise; }
    return {};
  } });
  await host.offer(push("idle-one", "one", "queue"), push("idle-two", "two", "queue"));
  await entered.promise;
  assert.equal(host.sends.length, 1);
  assert.equal(host.authority.receipts.get("idle-two").state, "accepted");
  release.resolve();
  await host.idle();
  await host.flush();
  assert.deepEqual(host.authority.confirmations.map(({ id }: LandedBody) => id), ["idle-one", "idle-two"]);
  assert.ok(host.sends.every(({ options }: Observed) => options === undefined));
  assert.deepEqual(host.errors, []);
});

for (const winner of ["withdrawn", "handed"]) {
  test(`module commits the ${winner} winner when withdrawal races a handoff`, async () => {
    const authority = moduleSeam();
    // An idle start: the extension claims it while Pi is idle.
    const control = push("race", "race", "queue");
    authority.offer(control);
    const entered = deferred();
    const release = deferred();
    const sends: unknown[][] = [];
    const manager = new FakeSessionManager();
    const ctx = { sessionManager: manager, isIdle: () => true };
    const delivery = deliveries({ pi: { sendUserMessage: (...args: unknown[]) => sends.push(args) },
      confirmPush: authority.confirmPush,
      handoff: async (request) => {
        const decision = winner === "handed" ? authority.handoff(request) : undefined;
        entered.resolve();
        await release.promise;
        return decision ?? authority.handoff(request);
      } });
    const applying = delivery.watch(authority.snapshot(), ctx);
    await entered.promise;
    assert.equal(authority.withdraw("race"), winner === "withdrawn" ? "retracted" : "already_started");
    const missing = delivery.watch(authority.snapshot(), ctx);
    release.resolve();
    await applying;
    await missing;
    assert.equal(sends.length, winner === "handed" ? 1 : 0);
    if (winner === "handed") {
      const entry = manager.append(message("native-race"));
      delivery.walk({ entries: [entry] }, manager, true);
      await delivery.flush();
    }
    assert.equal(authority.receipts.get("race")!.state, winner === "handed" ? "landed" : "withdrawn");
    assert.equal(authority.confirmations.length, winner === "handed" ? 1 : 0);
    delivery.close();
  });
}

test("withdrawn deferred offers are not claimed when Pi settles", async () => {
  const authority = moduleSeam();
  authority.offer(push("later", "later", "queue"));
  const manager = new FakeSessionManager();
  const ctx = { sessionManager: manager, isIdle: () => false };
  const sends: unknown[][] = [];
  const delivery = deliveries({ pi: { sendUserMessage: (...args: unknown[]) => sends.push(args) },
    handoff: authority.handoff, confirmPush: authority.confirmPush });
  await delivery.watch(authority.snapshot(), ctx);
  assert.equal(authority.withdraw("later"), "retracted");
  await delivery.watch(authority.snapshot(), ctx);
  await delivery.settled(ctx);
  assert.deepEqual(authority.claims, []);
  assert.deepEqual(sends, []);
});

test("walks stage persistence but only a context step confirms; replay cannot reuse a user entry", async () => {
  const authority = moduleSeam();
  const old = message("old");
  const manager = new FakeSessionManager([old]);
  const ctx = { sessionManager: manager, isIdle: () => false };
  const one = push("one");
  const two = push("two");
  authority.offer(one, two);
  const delivery = deliveries({ pi: { sendUserMessage() {} },
    handoff: authority.handoff, confirmPush: authority.confirmPush });
  await delivery.watch(authority.snapshot(), ctx);
  const first = manager.append(message("first", "old"));
  delivery.walk({ entries: [old, first], reason: "initial" }, manager, false);
  await delivery.flush();
  assert.deepEqual(authority.confirmations, []);
  delivery.walk({ entries: [old, first], reason: "branch_changed" }, manager, true);
  await delivery.flush();
  assert.deepEqual(authority.confirmations.map(({ id }: LandedBody) => id), ["one"]);
  const second = manager.append(message("second", "first"));
  delivery.walk({ entries: [second] }, manager, true);
  await delivery.flush();
  assert.deepEqual(authority.confirmations.map(({ id }: LandedBody) => id), ["one", "two"]);
});

test("reoffered pushes and a failed landing callback do not resend to Pi", async () => {
  const authority = moduleSeam();
  const control = push("once");
  authority.offer(control);
  const manager = new FakeSessionManager();
  const ctx = { sessionManager: manager, isIdle: () => false };
  const sends: unknown[][] = [];
  const errors: string[] = [];
  let attempts = 0;
  const delivery = deliveries({ pi: { sendUserMessage: (...args: unknown[]) => sends.push(args) },
    handoff: authority.handoff, onError: (error) => errors.push(error.message),
    confirmPush: (proof) => { if (attempts++ === 0) throw new Error("offline"); authority.confirmPush(proof); } });
  const snapshot = authority.snapshot();
  await delivery.watch(snapshot, ctx);
  await delivery.watch(snapshot, ctx);
  const entry = manager.append(message("native"));
  delivery.walk({ entries: [entry] }, manager, true);
  await delivery.flush();
  assert.deepEqual(errors, ["offline"]);
  await delivery.watch(snapshot, ctx);
  assert.equal(sends.length, 1);
  assert.equal(authority.confirmations.length, 1);
  assert.equal(attempts, 2);
});

test("a stop an older module left in the watch row is neither applied nor claimed", async () => {
  const applied: string[] = [];
  const claimed: string[] = [];
  const delivery = deliveries({ pi: {}, handoff: ({ id }) => { claimed.push(id); return "handed"; }, confirmPush() {} });
  const ctx = { isIdle: () => false, abort: async () => applied.push("abort") };
  const row = { pushes: [{ kind: "interrupt", id: "interrupt" }] };
  await delivery.watch(row, ctx);
  await delivery.watch(row, ctx);
  // Stopping Pi's turn is the module's, over Pi's RPC pipe.
  assert.deepEqual(applied, []);
  assert.deepEqual(claimed, []);
});

test("a delivery a stop cleared from Pi's queue no longer holds the next one back", async () => {
  const sends: { text: string; mode: unknown }[] = [];
  const claimed: string[] = [];
  const pi = { sendUserMessage: (text: string, mode: unknown) => { sends.push({ text, mode }); } };
  const delivery = deliveries({ pi, confirmPush() {},
    handoff: ({ id }) => { claimed.push(id); return "handed"; } });
  let idle = false;
  const ctx = { isIdle: () => idle, sessionManager: { getLeafEntry: () => undefined, getEntry: () => undefined } };
  // A steer handed to Pi for the running turn, which Pi queues.
  await delivery.watch({ pushes: [push("steer")] }, ctx);
  assert.deepEqual(claimed, ["steer"]);
  // The module stops the turn, clearing Pi's queue; Pi settles without storing it.
  idle = true;
  await delivery.settled(ctx);
  const next = push("next", "next", "queue");
  await delivery.watch({ pushes: [next] }, ctx);
  assert.deepEqual(claimed, ["steer"], "the next delivery went out past one Pi might still store");
  await delivery.watch({ pushes: [next], cleared: ["steer"] }, ctx);
  assert.deepEqual(claimed, ["steer", "next"]);
  assert.deepEqual(sends.map((send) => send.text), ["steer", "next"]);
});

test("the registrar scopes watch and window lifetime to an attached connection", async (t) => {
  const host = await rig(t);
  assert.equal(host.subscriptions, 1);
  host.detach();
  await host.pi.emit("context", {}, host.ctx);
  assert.equal(host.unsubscribed, 1);
  await host.pi.emit("session_shutdown", {}, host.ctx);
  assert.equal(host.unsubscribed, 1);
});

test("unattached sessions have neither watch subscriptions nor windows", async () => {
  const pi = fakePi();
  registerDeliveries(pi, { head: { session: () => undefined },
    create: () => assert.fail("unattached window"), subscribe: () => assert.fail("unattached watch") });
  await pi.emit("context", {}, { sessionManager: new FakeSessionManager() });
});

test("a steer offered while Pi is idle waits for a run and is never claimed to start one", async () => {
  const authority = moduleSeam();
  authority.offer(push("idle-steer", "steer text"));
  const sends: unknown[][] = [];
  let claims = 0;
  const manager = new FakeSessionManager();
  const ctx = { sessionManager: manager, isIdle: () => true };
  const delivery = deliveries({ pi: { sendUserMessage: (...args: unknown[]) => sends.push(args) },
    confirmPush: authority.confirmPush,
    handoff: async (request) => { claims += 1; return authority.handoff(request); } });
  await delivery.watch(authority.snapshot(), ctx);
  assert.equal(claims, 0, "an idle steer was claimed");
  assert.deepEqual(sends, []);
  delivery.started(ctx);
  await delivery.watch(authority.snapshot(), ctx);
  assert.equal(claims, 1);
  assert.deepEqual(sends, [["steer text", { deliverAs: "steer" }]]);
  delivery.close();
});

test("a template send is stored as Pi's extension message named by its template", async () => {
  const authority = moduleSeam();
  const control = push("note-1", "NOTE 3", "queue");
  control.request.template = "note";
  authority.offer(control);
  const messages: unknown[][] = [];
  const manager = new FakeSessionManager();
  const ctx = { sessionManager: manager, isIdle: () => true };
  const delivery = deliveries({
    pi: { sendUserMessage: () => assert.fail("a template send went out as user text"),
      sendMessage: (...args: unknown[]) => messages.push(args) },
    confirmPush: authority.confirmPush,
    handoff: async (request) => authority.handoff(request) });
  await delivery.watch(authority.snapshot(), ctx);
  assert.deepEqual(messages, [[{ customType: "cortexkit:note", content: "NOTE 3", display: true },
    { triggerTurn: true }]]);
  // Its landing is the extension message, not a user message stored first.
  const user = manager.append(message("someone-typed"));
  const stored = manager.append({ type: "custom_message", id: "stored-note", parentId: user.id,
    timestamp: "2026-10-30T00:00:00.000Z", customType: "cortexkit:note", content: "NOTE 3", display: true });
  delivery.walk({ entries: [user, stored] }, manager, true);
  await delivery.flush();
  assert.equal(authority.confirmations.length, 1);
  assert.equal(authority.confirmations[0].entry_id, stored.id);
  delivery.close();
});
