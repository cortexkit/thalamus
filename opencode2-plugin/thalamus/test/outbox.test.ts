import assert from "node:assert/strict";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import type { IncomingMessage, ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import type { TestContext } from "node:test";
import { createClient, outboxDirOf, OUTAGE_MS } from "../index.ts";
import { fileQueue } from "../outbox.ts";
import type { QueuedReport } from "../outbox.ts";

const TOKEN = "c".repeat(64);
const fast = { retryMs: 5, attemptMinMs: 1, sleep: (ms: number) => new Promise((resolve) => setTimeout(resolve, Math.min(ms, 20))) };

function folder(t: TestContext) {
  const dir = mkdtempSync(join(tmpdir(), "oc2-outbox-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

// A stand-in holder in front of the module. While `up` is false the holder answers
// `503 recovering`. The module acknowledges each queued report with `ack`, answers a step
// as part of run `run`, and loses its answer to the next `lostAcks` queues it applied.
async function holder(t: TestContext) {
  const received: { path: string; body: any }[] = [];
  const state = { up: true, run: "run-1", ack: (): object => ({ acked: true }), lostAcks: 0, managed: true };
  const server = createServer((request: IncomingMessage, response: ServerResponse) => {
    const chunks: Buffer[] = [];
    request.on("data", (chunk) => chunks.push(chunk));
    request.on("end", () => {
      const reply = (status: number, body: unknown) => {
        response.writeHead(status, { "content-type": "application/json" });
        response.end(JSON.stringify(body));
      };
      if (!state.up) return reply(503, { error: "recovering" });
      const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
      received.push({ path: request.url!, body });
      if (request.url === "/oc2/outbox") {
        if (!state.managed) return reply(200, { managed: false });
        if (state.lostAcks > 0 && body.entries.length > 0) {
          state.lostAcks -= 1;
          return reply(502, { error: "lost" });
        }
        return reply(200, { acks: body.entries.map(state.ack) });
      }
      if (request.url === "/oc2/surface" && body.step) {
        return reply(200, { managed: true, tools: [], report: { run_id: state.run }, store_epoch: "store-1" });
      }
      return reply(200, { managed: true });
    });
  });
  server.listen(0, "127.0.0.1");
  await new Promise((resolve) => server.once("listening", resolve));
  t.after(() => { server.closeAllConnections(); server.close(); });
  const drains = () => received.filter((seen) => seen.path === "/oc2/outbox").map((seen) => seen.body.entries as QueuedReport[]);
  return { url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, received, state, drains };
}

async function until(what: string, done: () => boolean) {
  const deadline = Date.now() + 5_000;
  while (!done()) {
    if (Date.now() > deadline) assert.fail(`timed out waiting for ${what}`);
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

test("the plugin keeps its queues in the server's state folder, and none without one", () => {
  assert.equal(outboxDirOf({ XDG_STATE_HOME: "/data/opencode2-server/state" }), "/data/opencode2-server/state/thalamus-outbox");
  assert.equal(outboxDirOf({}), undefined);
  assert.equal(outboxDirOf({ XDG_STATE_HOME: "state" }), undefined);
});

test("every request says the plugin keeps a queue, and a session's queue goes before its first request", async (t) => {
  const module = await holder(t);
  const call = createClient({ url: module.url, token: TOKEN }, fetch, { ...fast, outageMs: 2_000, outboxDir: folder(t) });
  await call("/oc2/surface", { session_id: "ses_1" });
  await call("/oc2/surface", { session_id: "ses_1" });
  await call("/oc2/surface", { session_id: "ses_2" });
  assert.deepEqual(module.received.map((seen) => [seen.path, seen.body.session_id]), [
    ["/oc2/outbox", "ses_1"], ["/oc2/surface", "ses_1"], ["/oc2/surface", "ses_1"],
    ["/oc2/outbox", "ses_2"], ["/oc2/surface", "ses_2"],
  ]);
  assert.ok(module.received.every((seen) => seen.body.outbox === 1), "a request didn't say the plugin keeps a queue");
  assert.deepEqual(module.drains(), [[], []]);
});

// An idle session's report made while the module was away waits in its queue, and goes to
// the module once, before the next run's first request, still naming the run it was made
// in. Its first acknowledgement is lost, so it is sent again with the same key.
test("a report made while the module was away reaches it once, before the next run, naming its own run", async (t) => {
  const module = await holder(t);
  const dir = folder(t);
  const call = createClient({ url: module.url, token: TOKEN }, fetch, { ...fast, outageMs: 2_000, outboxDir: dir });
  await call("/oc2/surface", { session_id: "ses_1", step: true, at_ms: 1 });
  module.state.up = false;
  // The render report of that step, made while the module is away.
  await call("/oc2/step/rendered", { session_id: "ses_1", elapsed_ms: 4, wait_ms: 1, entries: 2, view_version: null, cached: false });
  const file = join(dir, "ses_1.jsonl");
  assert.equal(fileQueue(file).entries().length, 1, "the report wasn't kept while the module was away");
  module.state.lostAcks = 1;
  module.state.run = "run-2";
  module.state.up = true;
  await call("/oc2/surface", { session_id: "ses_1", step: true, at_ms: 2 });
  await until("the report's acknowledgement", () => !existsSync(file));
  const sent = module.drains().filter((entries) => entries.length > 0);
  assert.equal(sent.length, 2, "the report wasn't sent again after its answer was lost");
  assert.deepEqual(sent[0], sent[1]);
  const [rendered] = sent[0];
  assert.equal(rendered.kind, "rendered");
  assert.deepEqual(rendered.key, { run_id: "run-1", step: 1, attempt: 0 });
  assert.equal(rendered.store_epoch, "store-1");
  assert.equal(rendered.elapsed_ms, 4);
  assert.equal("session_id" in rendered, false);
  const nextStep = module.received.findIndex((seen) => seen.path === "/oc2/surface" && seen.body.at_ms === 2);
  assert.ok(module.received.slice(0, nextStep).some((seen) => seen.path === "/oc2/outbox" && seen.body.entries.length === 1),
    "the next run's first request went before the queue");
  assert.equal(module.received.some((seen) => seen.path.startsWith("/oc2/step/")), false, "a report went to its own route");
});

test("a refusal of a step the module never answered names no run", async (t) => {
  const module = await holder(t);
  const call = createClient({ url: module.url, token: TOKEN }, fetch, { ...fast, outageMs: 2_000, outboxDir: folder(t) });
  await call("/oc2/surface", { session_id: "ses_1", step: true, at_ms: 1 });
  module.state.up = false;
  const stepping = call("/oc2/surface", { session_id: "ses_1", step: true, at_ms: 2 }).catch((error) => error);
  await new Promise((resolve) => setTimeout(resolve, 50));
  await call("/oc2/step/refused", { session_id: "ses_1", reason: "thalamus_unavailable" });
  module.state.up = true;
  await stepping;
  await until("the refusal", () => module.drains().some((entries) => entries.length === 1));
  const [refusal] = module.drains().find((entries) => entries.length === 1)!;
  assert.equal(refusal.key.run_id, "");
  assert.equal(refusal.reason, "thalamus_unavailable");
});

test("reports the module discards, or for a session it no longer knows, are dropped", async (t) => {
  for (const mode of ["discarded", "unknown session"]) {
    const module = await holder(t);
    if (mode === "discarded") module.state.ack = () => ({ discarded: true });
    else module.state.managed = false;
    const dir = folder(t);
    const call = createClient({ url: module.url, token: TOKEN }, fetch, { ...fast, outageMs: 2_000, outboxDir: dir });
    await call("/oc2/step/refused", { session_id: "ses_1", reason: "surface_unconfirmed" });
    await until(`the ${mode} report's file to go`, () => module.drains().some((entries) => entries.length === 1)
      && !existsSync(join(dir, "ses_1.jsonl")));
  }
});

test("a plugin with no place for a queue sends its reports to their routes and says nothing of a queue", async (t) => {
  const module = await holder(t);
  const call = createClient({ url: module.url, token: TOKEN }, fetch, { ...fast, outageMs: 2_000 });
  await call("/oc2/step/refused", { session_id: "ses_1", reason: "surface_unconfirmed" });
  assert.deepEqual(module.received.map((seen) => seen.path), ["/oc2/step/refused"]);
  assert.equal("outbox" in module.received[0].body, false);
});

test("a non-empty queue retries after the outage bound without another model request", async (t) => {
  const module = await holder(t);
  const dir = folder(t);
  const call = createClient({ url: module.url, token: TOKEN }, fetch, { ...fast, outageMs: 20, outboxDir: dir });
  await call("/oc2/surface", { session_id: "ses_1", step: true });
  module.state.up = false;
  await call("/oc2/step/rendered", { session_id: "ses_1", elapsed_ms: 4, wait_ms: 1, entries: 2, view_version: null, cached: false });
  const file = join(dir, "ses_1.jsonl");
  await new Promise((resolve) => setTimeout(resolve, 100));
  assert.equal(fileQueue(file).entries().length, 1, "the unacknowledged report must still fence recovery");
  module.state.up = true;
  await until("the timer to drain the queue without a model request", () => !existsSync(file));
  const reports = module.drains().filter((entries) => entries.length > 0);
  assert.equal(reports.length, 1);
  assert.equal(reports[0][0].kind, "rendered");
  assert.equal(module.received.filter((seen) => seen.path === "/oc2/surface").length, 1,
    "draining the report started another model request");
  const drains = module.drains().length;
  await new Promise((resolve) => setTimeout(resolve, 1_100));
  assert.equal(module.drains().length, drains, "an empty queue kept its retry timer");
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

test("successful queue drains do not renew a recovering surface request's outage deadline", async (t) => {
  let clock = 0;
  let drains = 0;
  const surfaces: string[] = [];
  const fetchImpl: typeof fetch = async (url, init) => {
    if (String(url).endsWith("/oc2/outbox")) {
      drains += 1;
      return Response.json({ acks: [] });
    }
    surfaces.push(String(init?.body));
    return Response.json({ error: "recovering" }, { status: 503 });
  };
  const call = createClient({ url: "http://127.0.0.1:1", token: TOKEN }, fetchImpl, {
    outboxDir: folder(t), now: () => clock,
    sleep: async (ms) => { clock += ms; assert(clock <= OUTAGE_MS * 2, "the request deadline kept restarting"); },
  });
  await assert.rejects(call("/oc2/surface", { session_id: "recovering", step: true }), { code: "thalamus_unavailable" });
  assert.equal(clock, OUTAGE_MS);
  assert(drains > 1, "the healthy report route must answer between surface failures");
  assert.equal(new Set(surfaces).size, 1, "retries changed the logical request bytes");
});

test("another session's healthy traffic does not renew a recovering request's outage deadline", async () => {
  let clock = 0;
  let healthy = 0;
  const surfaces: string[] = [];
  const fetchImpl: typeof fetch = async (_url, init) => {
    const body = JSON.parse(String(init?.body));
    if (body.session_id === "healthy") {
      healthy += 1;
      return Response.json({ managed: true });
    }
    surfaces.push(String(init?.body));
    return Response.json({ error: "recovering" }, { status: 503 });
  };
  const call = createClient({ url: "http://127.0.0.1:1", token: TOKEN }, fetchImpl, {
    now: () => clock,
    sleep: async (ms) => {
      clock += ms;
      assert(clock <= OUTAGE_MS * 2, "other traffic kept renewing the request deadline");
      await call("/oc2/surface", { session_id: "healthy" });
    },
  });
  await assert.rejects(call("/oc2/surface", { session_id: "recovering", step: true }), { code: "thalamus_unavailable" });
  assert.equal(clock, OUTAGE_MS);
  assert(healthy > 1);
  assert.equal(new Set(surfaces).size, 1);
});
