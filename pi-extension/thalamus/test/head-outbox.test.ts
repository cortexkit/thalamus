import test from "node:test";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { chmodSync, existsSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { outboxDir } from "../head/bootstrap.ts";
import { createHeadConnector, OUTAGE_MS } from "../head/connect.ts";
import { fileQueue } from "../head/outbox.ts";
import type { QueuedReport } from "../head/outbox.ts";
import type { OpenBody } from "../wire.ts";
import { fake } from "./fakes.ts";
import type { Observed } from "./fakes.ts";
import { httpServer, json } from "./helpers.ts";

const HOLDER_TOKEN = "b".repeat(64);
const payload = () => fake<OpenBody>({ session_id: "pi-session", session_file: "/project/session.jsonl", cwd: "/project", pi_version: "1.5.0", model: null });
const opened = (body: Observed) => ({ protocol_version: 4, request_id: body.request_id, lineage: "head-lineage", first_ordinal: 0,
  cut: null, acked: null, view: { view_version: 0, edits: [] }, bounds: {}, ceiling: 100_000, cache_ttl: 300,
  system_text: "project plan", tools: [], session_token: "a".repeat(64), store_epoch: "store-1" });
const answered = (body: Observed, extra: object = {}) => ({ protocol_version: 4, request_id: body.request_id, ...extra });
const fast = { retryMs: 5, sleep: (ms: number) => new Promise((resolve) => setTimeout(resolve, Math.min(ms, 20))) };

function folder(t: TestContext) {
  const dir = mkdtempSync(join(tmpdir(), "pi-head-outbox-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

// A stand-in holder in front of a module. `up` says whether the module answers; while it
// doesn't, the holder answers `503 recovering`. The module acknowledges each queued report
// with `ack` (acked by default), and answers a step as part of run `run-1`.
async function holder(t: TestContext) {
  const received: { path: string; body: Observed }[] = [];
  const state = { up: true, ack: (_entry: Observed): object => ({ acked: true }), lostAcks: 0 };
  const module = await httpServer((request, response, body) => {
    const path = request.url!;
    if (!state.up) return json(response, { error: "recovering" }, 503);
    received.push({ path, body });
    if (path === "/pi/open") return json(response, opened(body));
    if (path === "/pi/outbox") {
      const acks = (body.entries as Observed[]).map(state.ack);
      // The module applied the queue, and its answer is lost on the way back.
      if (state.lostAcks > 0 && body.entries.length > 0) {
        state.lostAcks -= 1;
        return json(response, { error: "lost" }, 502);
      }
      return json(response, answered(body, { acks }));
    }
    if (path === "/pi/step") return json(response, answered(body, { report: { run_id: "run-1" }, store_epoch: "store-1" }));
    return json(response, answered(body));
  });
  t.after(() => module.close());
  const drains = () => received.filter((seen) => seen.path === "/pi/outbox").map((seen) => seen.body.entries as QueuedReport[]);
  return { url: module.url, received, state, drains };
}

// The queue takes the rest of the outage's time, and the module then takes requests without an
// answer. The request was sent before, so its last try doesn't wait its whole time again.
test("a request that waited an outage out looks only briefly once more", async (t) => {
  const began = performance.now(), outageMs = 600;
  let sent = 0;
  const fetchImpl: typeof fetch = async (url, init) => {
    const body = JSON.parse(String(init?.body));
    if (String(url).endsWith("/pi/open")) return Response.json(opened(body));
    if (String(url).endsWith("/pi/surface") && ++sent === 1) return Response.json({ error: "recovering" }, { status: 503 });
    if (sent === 0) return Response.json(answered(body, { acks: [] }));
    return new Promise((_, reject) => init!.signal!.addEventListener("abort", () => reject(new Error("aborted")), { once: true }));
  };
  const connector = createHeadConnector({ link: { origin: "http://127.0.0.1:1", token: HOLDER_TOKEN },
    fetchImpl, outageMs, deadlineMs: 30_000, outboxDir: folder(t), ...fast });
  t.after(() => connector.close());
  await connector.open(payload());
  await assert.rejects(connector.surface({}), { code: "thalamus_unavailable" });
  const took = performance.now() - began;
  assert.equal(sent, 2);
  assert.ok(took >= outageMs && took < outageMs + 5_000, `the request took ${took} ms`);
});

async function until(what: string, done: () => boolean) {
  const deadline = Date.now() + 5_000;
  while (!done()) {
    if (Date.now() > deadline) assert.fail(`timed out waiting for ${what}`);
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

test("a report queue keeps its entries on disk, owner-only, and takes its file with it once empty", (t) => {
  const file = join(folder(t), "queues", "pi-session.jsonl");
  const queue = fileQueue(file);
  const entry = (step: number): QueuedReport => ({ kind: "rendered", key: { run_id: "run-1", step, attempt: 0 }, made_at_ms: step });
  queue.add(entry(1));
  queue.add(entry(2));
  if (process.platform !== "win32") {
    assert.equal(statSync(file).mode & 0o777, 0o600);
    assert.equal(statSync(join(file, "..")).mode & 0o777, 0o700);
  }
  // Another reader (the extension loaded again) finds what was kept.
  assert.deepEqual(fileQueue(file).entries(), [entry(1), entry(2)]);
  // Only what the module answered goes; an entry left unanswered stays.
  queue.settle([entry(1), entry(2)], [{ acked: true }]);
  assert.deepEqual(queue.entries(), [entry(2)]);
  queue.add(entry(3));
  queue.settle([entry(2)], [{ discarded: true }]);
  assert.deepEqual(queue.entries(), [entry(3)]);
  queue.settle([entry(3)], [{ refused: "invalid_request" }]);
  assert.equal(existsSync(file), false, "an empty queue left its file");
  assert.deepEqual(queue.entries(), []);
  // A line that can't be read is dropped with the next settled entry.
  queue.add(entry(4));
  writeFileSync(file, readFileSync(file, "utf8") + "not json\n");
  queue.settle([entry(4)], [{ acked: true }]);
  assert.equal(existsSync(file), false);
});

test("a hosted head keeps its queues beside Pi's agent folder, and none without one", () => {
  // On Windows this path starts with a drive.
  const head = join(tmpdir(), "pi-heads", "demo");
  assert.equal(outboxDir({ PI_CODING_AGENT_DIR: join(head, "agent") }), join(head, "outbox"));
  assert.equal(outboxDir({}), undefined);
  assert.equal(outboxDir({ PI_CODING_AGENT_DIR: "relative/agent" }), undefined);
});

test("a head that keeps a queue says so, sends it before its first request and after an outage, and reports through it", async (t) => {
  const module = await holder(t);
  const dir = folder(t);
  const connector = createHeadConnector({ link: { origin: module.url, token: HOLDER_TOKEN }, outageMs: 2_000, outboxDir: dir, ...fast });
  await connector.open(payload());
  assert.equal(module.received[0].body.outbox, 1, "the open didn't say the head keeps a queue");
  await connector.marker({});
  assert.deepEqual(module.received.map((seen) => seen.path), ["/pi/open", "/pi/outbox", "/pi/marker"]);
  assert.deepEqual(module.drains(), [[]], "the queue didn't go first, empty as it was");
  await connector.step({ at_ms: 1 });
  assert.equal(module.drains().length, 1, "an answered queue was sent again before the next request");

  // A render report goes through the queue, keyed by the run and step it is about.
  await connector.stepRendered({ elapsed_ms: 3, wait_ms: 1, entries: 2, view_version: null, cached: false });
  await until("the render report", () => module.drains().length === 2);
  const [rendered] = module.drains()[1];
  assert.equal(rendered.kind, "rendered");
  assert.deepEqual(rendered.key, { run_id: "run-1", step: 1, attempt: 0 });
  assert.equal(rendered.store_epoch, "store-1");
  assert.equal(rendered.elapsed_ms, 3);
  await until("its acknowledgement", () => !existsSync(join(dir, "pi-session.jsonl")));
  assert.equal(module.received.some((seen) => seen.path.startsWith("/pi/step/")), false, "a report went to its own route");

  // The module goes away, and a step it never answered is refused: the refusal waits in
  // the queue, naming no run, and reaches the module once, before anything else, when it
  // is back. Its first answer is lost, so it is sent again with the same key.
  module.state.up = false;
  const stepping = connector.step({ at_ms: 2 }, 30_000).catch((error) => error);
  await new Promise((resolve) => setTimeout(resolve, 50));
  const before = Date.now();
  await connector.stepRefused({ reason: "thalamus_unavailable" });
  const file = join(dir, "pi-session.jsonl");
  assert.equal(fileQueue(file).entries().length, 1, "the refusal wasn't kept while the module was away");
  module.state.lostAcks = 1;
  module.state.up = true;
  await stepping;
  await until("the refusal's acknowledgement", () => !existsSync(file));
  const sent = module.drains().filter((entries) => entries.some((entry) => entry.kind === "refused"));
  assert.equal(sent.length, 2, "the refusal wasn't sent again after its answer was lost");
  assert.deepEqual(sent[0], sent[1], "the refusal sent again changed");
  const [refusal] = sent[0];
  assert.equal(refusal.key.run_id, "");
  assert.ok(refusal.made_at_ms >= before);
  assert.equal(refusal.reason, "thalamus_unavailable");
  const afterOutage = module.received.findIndex((seen, index) => index > 0 && seen.path === "/pi/step" && seen.body.at_ms === 2);
  assert.equal(module.received[afterOutage - 1]?.path, "/pi/outbox", "the step after the outage didn't wait for the queue");
});

test("a queued report the module discards as made against another store is dropped", async (t) => {
  const module = await holder(t);
  module.state.ack = () => ({ discarded: true });
  const dir = folder(t);
  const connector = createHeadConnector({ link: { origin: module.url, token: HOLDER_TOKEN }, outageMs: 2_000, outboxDir: dir, ...fast });
  await connector.open(payload());
  await connector.stepRefused({ reason: "surface_unconfirmed" });
  await until("the discard", () => module.drains().some((entries) => entries.length === 1));
  await until("the file to go", () => !existsSync(join(dir, "pi-session.jsonl")));
});

test("a head with no place for a queue sends its reports to their routes and says nothing of a queue", async (t) => {
  const module = await holder(t);
  const connector = createHeadConnector({ link: { origin: module.url, token: HOLDER_TOKEN }, outageMs: 2_000, ...fast });
  await connector.open(payload());
  assert.equal("outbox" in module.received[0].body, false);
  await connector.stepRefused({ reason: "surface_unconfirmed" });
  assert.deepEqual(module.received.map((seen) => seen.path), ["/pi/open", "/pi/step/refused"]);
});

// The module's answer to one report arrives while another one was added, and the file can't be
// read in that moment (no file descriptor is left, say).
test("a queue that can't be read keeps its reports", { skip: process.getuid?.() === 0 || process.platform === "win32" }, (t) => {
  const file = join(folder(t), "reports.jsonl");
  const entry = (step: number): QueuedReport => ({ kind: "rendered", key: { run_id: "run-1", step, attempt: 0 }, made_at_ms: step });
  const queue = fileQueue(file);
  queue.add(entry(1));
  // Another part of the plugin adds the second one.
  fileQueue(file).add(entry(2));
  chmodSync(file, 0);
  assert.throws(() => queue.settle([entry(1)], [{ acked: true }]), { code: "EACCES" });
  assert.throws(() => queue.entries(), { code: "EACCES" });
  chmodSync(file, 0o600);
  assert.deepEqual(queue.entries(), [entry(1), entry(2)]);
  queue.settle([entry(1)], [{ acked: true }]);
  assert.deepEqual(fileQueue(file).entries(), [entry(2)]);
});

test("a queue that can't be looked at isn't an empty one", { skip: process.getuid?.() === 0 || process.platform === "win32" }, (t) => {
  const dir = join(folder(t), "queues"), file = join(dir, "reports.jsonl");
  const entry: QueuedReport = { kind: "rendered", key: { run_id: "run-1", step: 1, attempt: 0 }, made_at_ms: 1 };
  fileQueue(file).add(entry);
  const queue = fileQueue(file);
  chmodSync(dir, 0);
  try {
    assert.throws(() => queue.entries(), { code: "EACCES" });
  } finally {
    chmodSync(dir, 0o700);
  }
  assert.deepEqual(queue.entries(), [entry]);
});

test("a queue that couldn't be read once is sent as soon as it can be", { skip: process.getuid?.() === 0 || process.platform === "win32" }, async (t) => {
  const module = await holder(t);
  const dir = folder(t), file = join(dir, "pi-session.jsonl");
  const entry: QueuedReport = { kind: "rendered", key: { run_id: "run-1", step: 1, attempt: 0 }, made_at_ms: 1 };
  fileQueue(file).add(entry);
  chmodSync(file, 0);
  const connector = createHeadConnector({ link: { origin: module.url, token: HOLDER_TOKEN }, outageMs: 2_000, outboxDir: dir, ...fast });
  t.after(() => connector.close());
  await connector.open(payload());
  await connector.marker({});
  assert.deepEqual(module.drains(), []);
  chmodSync(file, 0o600);
  // Pi is idle now: nothing else asks for the queue to be sent.
  await until("the report", () => !existsSync(file));
  assert.deepEqual(module.drains(), [[entry]]);
});

// A transient store refusal leaves the plugin responsible for the report.
test("a report whose acknowledgement could not be stored remains queued", (t) => {
  const file = join(folder(t), "reports.jsonl");
  const queue = fileQueue(file);
  const entry: QueuedReport = { kind: "refused", key: { run_id: "run-1", step: 1, attempt: 0 }, made_at_ms: 1, reason: "plan_stale" };
  queue.add(entry);
  queue.settle([entry], [{ refused: "shim_unavailable" }]);
  assert.deepEqual(fileQueue(file).entries(), [entry]);
  queue.settle([entry], [{ acked: true }]);
  assert.deepEqual(queue.entries(), []);
});

test("successful queue drains do not renew a recovering step request's outage deadline", async (t) => {
  let clock = 0;
  let drains = 0;
  const steps: string[] = [];
  const fetchImpl: typeof fetch = async (url, init) => {
    const body = JSON.parse(String(init?.body));
    if (String(url).endsWith("/pi/open")) return Response.json(opened(body));
    if (String(url).endsWith("/pi/outbox")) {
      drains += 1;
      return Response.json(answered(body, { acks: [] }));
    }
    steps.push(String(init?.body));
    return Response.json({ error: "recovering" }, { status: 503 });
  };
  const connector = createHeadConnector({ link: { origin: "http://127.0.0.1:1", token: HOLDER_TOKEN },
    fetchImpl, outboxDir: folder(t), now: () => clock,
    sleep: async (ms) => { clock += ms; assert(clock <= OUTAGE_MS * 2, "the request deadline kept restarting"); },
  });
  t.after(() => connector.close());
  await connector.open(payload());
  await assert.rejects(connector.step({ at_ms: 1 }), { code: "thalamus_unavailable" });
  assert.equal(clock, OUTAGE_MS);
  assert(drains > 1, "the healthy report route must answer between step failures");
  assert.equal(new Set(steps).size, 1, "retries changed the logical request bytes");
  assert(connector.inOutage(), "the failed step must still suspend the local step deadline");
  assert(connector.outageMs() >= OUTAGE_MS, "tool deadlines must still exclude the outage time");
});

// The queue goes first, and its own wait for the module counts for the request behind it.
test("a request behind a queue that can't be sent gives up at the outage deadline", async (t) => {
  let clock = 0;
  const fetchImpl: typeof fetch = async (url, init) => {
    const body = JSON.parse(String(init?.body));
    if (String(url).endsWith("/pi/open")) return Response.json(opened(body));
    return Response.json({ error: "recovering" }, { status: 503 });
  };
  const connector = createHeadConnector({ link: { origin: "http://127.0.0.1:1", token: HOLDER_TOKEN },
    fetchImpl, outboxDir: folder(t), now: () => clock,
    sleep: async (ms) => { clock += ms; assert(clock <= OUTAGE_MS * 3, "the wait has no end"); },
  });
  t.after(() => connector.close());
  await connector.open(payload());
  await assert.rejects(connector.surface({}), { code: "thalamus_unavailable" });
  assert.equal(clock, OUTAGE_MS);
});

// Its queue answers for a while, so the queue's own outage begins later than the request's.
test("a queue that stops late doesn't hold a request past its outage deadline", async (t) => {
  const began = performance.now(), outageMs = 1_000;
  const fetchImpl: typeof fetch = async (url, init) => {
    const body = JSON.parse(String(init?.body));
    if (String(url).endsWith("/pi/open")) return Response.json(opened(body));
    if (String(url).endsWith("/pi/outbox") && performance.now() - began < outageMs * 0.8) return Response.json(answered(body, { acks: [] }));
    return Response.json({ error: "recovering" }, { status: 503 });
  };
  const connector = createHeadConnector({ link: { origin: "http://127.0.0.1:1", token: HOLDER_TOKEN },
    fetchImpl, outageMs, outboxDir: folder(t), ...fast });
  t.after(() => connector.close());
  await connector.open(payload());
  await assert.rejects(connector.surface({}), { code: "thalamus_unavailable" });
  const took = performance.now() - began;
  assert.ok(took >= outageMs && took < outageMs * 1.5, `the request took ${took} ms`);
});
