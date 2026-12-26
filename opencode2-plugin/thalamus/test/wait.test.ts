import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import type { IncomingMessage, ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import type { TestContext } from "node:test";
import type { HostContext, SessionContext, SessionPrompt } from "../host.ts";
import { createClient, createThalamus, DELIVERY_KEY, OUTAGE_MS, registryKey } from "../index.ts";
import { installRouting } from "../routing.ts";
import type { RoutingAccessor } from "../routing.ts";
import type { ModuleCall } from "../wire.ts";
import { fake } from "./fakes.ts";

const TOKEN = "c".repeat(64);
const routing = (session: string) => ((globalThis as { [key: symbol]: unknown })[Symbol.for("cortexkit.routing")] as RoutingAccessor)(session)!;
// Short pauses, so a test's outage is measured in milliseconds.
const fast = { retryMs: 5, attemptMinMs: 1, sleep: (ms: number) => new Promise((resolve) => setTimeout(resolve, Math.min(ms, 20))) };

// A stand-in holder in front of the module: `answer(path, body, attempt)` gives each
// request's status and body, `attempt` counting requests to that path so far, or `null`
// for no answer at all. Every request is recorded as the text it carried.
async function holder(t: TestContext, answer: (path: string, body: any, attempt: number) => [number, unknown] | null) {
  const received: { path: string; text: string; auth: string | undefined }[] = [];
  const server = createServer((request: IncomingMessage, response: ServerResponse) => {
    const chunks: Buffer[] = [];
    request.on("data", (chunk) => chunks.push(chunk));
    request.on("end", () => {
      const text = Buffer.concat(chunks).toString("utf8");
      received.push({ path: request.url!, text, auth: request.headers.authorization });
      const reply = answer(request.url!, JSON.parse(text), received.filter((seen) => seen.path === request.url).length);
      if (!reply) return;
      response.writeHead(reply[0], { "content-type": "application/json" });
      response.end(JSON.stringify(reply[1]));
    });
  });
  server.listen(0, "127.0.0.1");
  await new Promise((resolve) => server.once("listening", resolve));
  t.after(() => { server.closeAllConnections(); server.close(); });
  return { url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, received, server };
}

const recovering: [number, unknown] = [503, { error: "recovering" }];

test("the outage's bound is five minutes", () => {
  assert.equal(OUTAGE_MS, 5 * 60_000);
});

// A caller with almost no budget left (a step's last busy retry) still gets an attempt
// the module can answer. An attempt that timed out first was taken for an outage, and every
// retry of it timed out the same way until the outage's bound.
test("an attempt with a budget shorter than the module's answer still gets the answer", async (t) => {
  const server = createServer((request: IncomingMessage, response: ServerResponse) => {
    request.resume();
    request.on("end", () => setTimeout(() => {
      response.writeHead(200, { "content-type": "application/json" });
      response.end(JSON.stringify({ accepted: false, reason: "session_busy" }));
    }, 30));
  });
  server.listen(0, "127.0.0.1");
  await new Promise((resolve) => server.once("listening", resolve));
  t.after(() => { server.closeAllConnections(); server.close(); });
  const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const call = createClient({ url, token: TOKEN }, fetch, { retryMs: 5, outageMs: 1_000 });
  const answer = await call("/oc2/surface", { session_id: "ses_1", step: true }, 1);
  assert.deepEqual(answer, { accepted: false, reason: "session_busy" });
});

// The provider request waits behind an account choice, so the choice ends at its caller's
// deadline, while other requests wait the outage out.
test("an account choice during an outage ends within its deadline", async () => {
  let clock = 0, attempts = 0;
  const away = (async () => { attempts += 1; return Response.json({ error: "recovering" }, { status: 503 }); }) as typeof fetch;
  installRouting(createClient({ url: "http://127.0.0.1:1", token: TOKEN }, away,
    { now: () => clock, sleep: async (ms) => { clock += ms; } }));
  const choice = await routing("ses_1").accountFor({ provider: "openai", modelId: "m" }, { deadlineMs: 1_500 });
  assert.equal(choice, null);
  assert.equal(clock, 1_500);
  assert.ok(attempts > 1);
});

test("an account choice doesn't wait for a report queue longer than its deadline", async (t) => {
  const asked: string[] = [];
  const folder = mkdtempSync(join(tmpdir(), "thalamus-queue-"));
  t.after(() => rmSync(folder, { recursive: true, force: true }));
  // The queue's request is never answered.
  const module = await holder(t, (path) => { asked.push(path); return path === "/oc2/outbox" ? null : [200, {}]; });
  installRouting(createClient({ url: module.url, token: TOKEN }, fetch, { ...fast, outboxDir: folder }));
  const began = performance.now();
  assert.equal(await routing("ses_1").accountFor({ provider: "openai", modelId: "m" }, { deadlineMs: 200 }), null);
  assert.ok(performance.now() - began < 2_000);
  assert.deepEqual(asked, ["/oc2/outbox"], "nothing is asked once the caller is gone");
});

// A route with effects answers a repeat of a request id with the answer it gave, so a
// request sent again after an outage must carry the same id, and the next request its own.
test("each request carries a request id of its own, the same on every attempt", async (t) => {
  const module = await holder(t, (_path, _body, attempt) => (attempt === 1 ? recovering : [200, { managed: true }]));
  const call = createClient({ url: module.url, token: TOKEN }, fetch, { ...fast, outageMs: 2_000 });
  await call("/oc2/surface", { session_id: "ses_1" }, 200);
  await call("/oc2/surface", { session_id: "ses_1" }, 200);
  const ids = module.received.map((seen) => JSON.parse(seen.text).request_id);
  assert.equal(ids.length, 3);
  assert.match(ids[0], /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/);
  assert.equal(ids[1], ids[0], "a request sent again carried another request id");
  assert.notEqual(ids[2], ids[0], "two requests shared a request id");
  // The request's own fields go out as they were given, the id after them.
  assert.deepEqual(Object.keys(JSON.parse(module.received[0]!.text)), ["session_id", "request_id"]);
});

test("each kind of outage is waited out on the same link with the same request", async (t) => {
  // 503 recovering, another 5xx, and an answer that never comes within the request's own
  // deadline, each followed by the module's answer.
  const failures: ([number, unknown] | null)[] = [recovering, [502, {}], null];
  const module = await holder(t, (_path, _body, attempt) => (attempt <= failures.length ? failures[attempt - 1]! : [200, { managed: true }]));
  const call = createClient({ url: module.url, token: TOKEN }, fetch, { ...fast, outageMs: 2_000 });
  const answer = await call("/oc2/surface", { session_id: "ses_1" }, 200);
  assert.deepEqual(answer, { managed: true });
  assert.equal(module.received.length, 4);
  assert.equal(new Set(module.received.map((seen) => seen.text)).size, 1, "every attempt sent the same bytes");
  assert(module.received.every((seen) => seen.auth === `Bearer ${TOKEN}`));
  assert(call.outageMs!() > 0);
});

test("a refused connection is waited out until the module listens again", async (t) => {
  const probe = createServer();
  probe.listen(0, "127.0.0.1");
  await new Promise((resolve) => probe.once("listening", resolve));
  const port = (probe.address() as AddressInfo).port;
  await new Promise((resolve) => probe.close(resolve));
  const texts: string[] = [];
  const late = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on("data", (chunk) => chunks.push(chunk));
    request.on("end", () => {
      texts.push(Buffer.concat(chunks).toString("utf8"));
      response.writeHead(200, { "content-type": "application/json" });
      response.end(JSON.stringify({ row_texts: [] }));
    });
  });
  const listening = setTimeout(() => late.listen(port, "127.0.0.1"), 200);
  t.after(() => { clearTimeout(listening); late.closeAllConnections(); late.close(); });
  const call = createClient({ url: `http://127.0.0.1:${port}`, token: TOKEN }, fetch, { ...fast, outageMs: 2_000 });
  assert.deepEqual(await call("/oc2/rows", { session_id: "ses_1", marker: "m" }), { row_texts: [] });
  assert.equal(texts.length, 1);
});

test("past the outage's deadline a request fails thalamus_unavailable, and the next finds the module back", async (t) => {
  let up = false;
  const module = await holder(t, () => (up ? [200, { summary: "s", checkpoint: { checkpoint: 1 } }] : recovering));
  const call = createClient({ url: module.url, token: TOKEN }, fetch, { ...fast, outageMs: 200 });
  const started = performance.now();
  await assert.rejects(call("/oc2/marker", { session_id: "ses_1" }), { code: "thalamus_unavailable" });
  assert(performance.now() - started >= 150, "the request waited out the outage");
  up = true;
  assert.equal((await call("/oc2/marker", { session_id: "ses_1" }) as { summary: string }).summary, "s");
});

test("a 4xx is the module's answer, not an outage", async (t) => {
  const module = await holder(t, () => [401, {}]);
  const call = createClient({ url: module.url, token: TOKEN }, fetch, fast);
  await assert.rejects(call("/oc2/marker", { session_id: "ses_1" }), { code: "module_http_401" });
  assert.equal(module.received.length, 1);
});

test("an execute is sent again only with its durable key, and a cancel waits for the module", async (t) => {
  let up = false;
  const module = await holder(t, () => (up ? [200, { pending: false }] : recovering));
  const call = createClient({ url: module.url, token: TOKEN }, fetch, { ...fast, outageMs: 2_000 });
  await assert.rejects(call("/oc2/tools/execute", { session_id: "ses_1", call_id: "c1", call_key: undefined, tool: "board", args: {} }), { code: "module_http_503" });
  assert.equal(module.received.filter((seen) => seen.path === "/oc2/tools/execute").length, 1, "a keyless execute is never sent again");
  assert.deepEqual(await call("/oc2/tools/cancel", { session_id: "ses_1", call_id: "c1", call_key: "m/c1" }), { accepted: true, queued: true });
  setTimeout(() => { up = true; }, 100);
  await call("/oc2/tools/execute", { session_id: "ses_1", call_id: "c2", call_key: "m/c2", tool: "board", args: {} });
  const keyed = module.received.filter((seen) => seen.text.includes("m/c2"));
  assert(keyed.length >= 2);
  assert.equal(new Set(keyed.map((seen) => seen.text)).size, 1, "the keyed execute was sent again unchanged");
  await new Promise((resolve) => setTimeout(resolve, 50));
  const cancels = module.received.filter((seen) => seen.path === "/oc2/tools/cancel");
  assert.equal(cancels.length, 2, "the cancel was tried once, then sent once after the module answered");
  assert.equal(cancels[0]!.text, cancels[1]!.text);
});

// A stand-in for one folder's plugin context: no plan tool registered yet, and no rows.
function hostContext() {
  return fake<HostContext>({
    session: { async context() { return []; } },
    tool: { async transform() { return { dispose: async () => {} }; }, async reload() {} },
  });
}
const plan = { managed: true, generation: 1, system_text: "The plan's agent.", tools: [] };

// A model request rendered after waiting out the module's absence is the request it would
// have been without the wait, and nothing is refused meanwhile.
test("a model request waits out the module's absence and renders the same bytes", async (t) => {
  const messages = [{ id: "msg_1", role: "user", parts: [{ type: "text", text: "hi" }] }];
  const render = async (call: ModuleCall) => {
    const event = fake<SessionContext>({ sessionID: "ses_1", tools: {}, messages: structuredClone(messages), model: { id: "probe", providerID: "probe" } });
    await createThalamus({ call, now: () => 7 }).context(hostContext(), event);
    return JSON.stringify({ system: event.system, messages: event.messages, tools: event.tools, options: event.options });
  };
  let up = false;
  const away = await holder(t, (path) => (path === "/oc2/surface" ? (up ? [200, plan] : recovering) : [200, {}]));
  const direct = await holder(t, (path) => (path === "/oc2/surface" ? [200, plan] : [200, {}]));
  setTimeout(() => { up = true; }, 150);
  const waited = await render(createClient({ url: away.url, token: TOKEN }, fetch, { ...fast, outageMs: 2_000 }));
  // After a model request the plugin tells the module what it sent (`/oc2/step/rendered`),
  // and keeps trying while the module is away, for as long as the client's outage bound.
  // Both clients get two seconds here: with the default five minutes the second one would
  // keep trying this test's closed server for that long after the test has passed.
  const without = await render(createClient({ url: direct.url, token: TOKEN }, fetch, { ...fast, outageMs: 2_000 }));
  assert.equal(waited, without, "the wait changed the request");
  assert(away.received.filter((seen) => seen.path === "/oc2/surface").length >= 2, "the request waited");
  assert.equal(away.received.filter((seen) => seen.path === "/oc2/step/refused").length, 0, "nothing was refused while the module was away");
  const surfaces = away.received.filter((seen) => seen.path === "/oc2/surface");
  assert.equal(new Set(surfaces.map((seen) => seen.text)).size, 1, "the step was sent again unchanged");
});

test("a model request still waiting past the outage's deadline is refused thalamus_unavailable", async (t) => {
  let refusals = 0;
  const module = await holder(t, (path) => {
    if (path === "/oc2/step/refused") { refusals += 1; return recovering; }
    return recovering;
  });
  const call = createClient({ url: module.url, token: TOKEN }, fetch, { ...fast, outageMs: 200 });
  const event = fake<SessionContext>({ sessionID: "ses_1", tools: {}, messages: [] });
  await assert.rejects(createThalamus({ call, onError: () => {} }).context(hostContext(), event), { code: "thalamus_unavailable" });
  // A direct report shares the exhausted link budget instead of delaying failure twice.
  assert.equal(refusals, 1, "the refusal is reported to the module through the step-refusal route");
});

test("typed text waits out the module's absence for its pre-user hooks", async (t) => {
  let up = false;
  // The prompt is admitted, and the module goes before its pre-user hooks are asked.
  const module = await holder(t, (path) => {
    if (path === "/oc2/surface") return [200, plan];
    return up ? [200, { blocks: ["hooked"] }] : recovering;
  });
  setTimeout(() => { up = true; }, 150);
  const call = createClient({ url: module.url, token: TOKEN }, fetch, { ...fast, outageMs: 2_000 });
  const event = fake<SessionPrompt>({ sessionID: "ses_1", prompt: { text: "typed" } });
  await createThalamus({ call, onError: () => {} }).prompt(hostContext(), event);
  assert.equal(event.prompt.text, "hooked");
});

// A call's own reply limit counts only time the module could answer: a call the module
// still runs (`pending`) across an outage isn't ended by its limit while the outage lasts.
test("a tool call's own reply limit doesn't count an outage", async () => {
  let clock = 0;
  let away = 0;
  let waits = 0;
  const cancels: unknown[] = [];
  const limited = { ...plan, tools: [{ name: "board", description: "The board.", input_schema: { type: "object" }, reply: { max_ms: 1_000 } }] };
  const registered = new Map<string, { execute(input: unknown, context: unknown): Promise<unknown> }>();
  const ctx = fake<HostContext>({
    session: { async context() { return []; } },
    tool: {
      async transform(callback: (editor: unknown) => void) {
        callback({ get: () => undefined, remove: () => {}, add: (tool: { name: string; execute(input: unknown, context: unknown): Promise<unknown> }) => registered.set(tool.name, tool) });
        return { dispose: async () => {} };
      },
      async reload() {},
    },
  });
  const make = (outage: boolean) => {
    const call = fake<ModuleCall>(async (path: string, body: unknown) => {
      if (path === "/oc2/surface") return limited;
      if (path === "/oc2/tools/execute") return { pending: true };
      if (path === "/oc2/tools/cancel") {
        cancels.push(body);
        return new Promise(() => {});
      }
      if (path === "/oc2/tools/wait") {
        // Each wait spans 20 s of the clock, all of it while the module was away when the
        // outage is on, until the fourth answers.
        waits += 1;
        clock += 20_000;
        if (outage) away += 20_000;
        return waits < 4 ? { pending: true } : { result: { outcome: "completed", result: "done" } };
      }
      return { accepted: true };
    });
    call.outageMs = () => away;
    return call;
  };
  const thalamus = createThalamus({ call: make(true), now: () => clock });
  await thalamus.prompt(ctx, fake<SessionPrompt>({ sessionID: "ses_1", prompt: { text: "x" }, metadata: { [DELIVERY_KEY]: { mode: "idle_start" } } }));
  assert.deepEqual(await registered.get(registryKey("board"))!.execute({}, { sessionID: "ses_1", id: "c1", messageID: "m1" }), { content: "done" });
  waits = 0;
  clock = 0;
  registered.clear();
  const reachable = createThalamus({ call: make(false), now: () => clock });
  await reachable.prompt(ctx, fake<SessionPrompt>({ sessionID: "ses_2", prompt: { text: "x" }, metadata: { [DELIVERY_KEY]: { mode: "idle_start" } } }));
  const result = await registered.get(registryKey("board"))!.execute({}, { sessionID: "ses_2", id: "c1", messageID: "m1" });
  assert.deepEqual(result, { content: "this call may have run; check its effects before repeating it" });
  assert.deepEqual(cancels, [{ session_id: "ses_2", call_id: "c1", call_key: "m1/c1" }],
    "the call was cancelled by its key without waiting for the cancel reply");
});
