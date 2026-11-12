import test from "node:test";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { chmodSync, closeSync, fstatSync, mkdtempSync, openSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Writable } from "node:stream";
import { fileURLToPath } from "node:url";
import { createHeadConnector, discoveryPath, HOLDER_ENDPOINT_ENV, HOLDER_TOKEN_FD_ENV, OUTAGE_MS, readDiscovery, takeHolderLink } from "../head/connect.ts";
import type { Credentials } from "../head/connect.ts";
import type { OpenBody } from "../wire.ts";
import { fake } from "./fakes.ts";
import type { Observed } from "./fakes.ts";
import { httpServer, json, TOKEN } from "./helpers.ts";

function discovery(t: TestContext, value: unknown, mode = 0o600) {
  const dir = mkdtempSync(join(tmpdir(), "pi-head-discovery-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const path = join(dir, "connection.json");
  writeFileSync(path, JSON.stringify(value), { mode });
  return path;
}
const record = (origin: string) => ({ version: 1, origin, token: TOKEN });
// An open request with only the fields the connector reads.
const payload = () => fake<OpenBody>({ session_id: "pi-session", session_file: "/project/session.jsonl", cwd: "/project", pi_version: "1.5.0", model: null });
// The module's open answer to `request`, which a test may then spoil field by field.
const state = (request: Observed): Record<string, unknown> => ({ protocol_version: 4, request_id: request.request_id, lineage: "head-lineage", first_ordinal: 0,
  cut: null, acked: null, view: { view_version: 0, edits: [] }, bounds: {}, ceiling: 100_000, cache_ttl: 300,
  system_text: "project plan", tools: [], session_token: "a".repeat(64) });

test("owner_only_discovery_accepts_0600_and_explicit_path", async (t) => {
  const path = discovery(t, record("http://127.0.0.1:12345/"));
  assert.deepEqual(await readDiscovery(path), { origin: "http://127.0.0.1:12345", token: TOKEN });
  assert.equal(discoveryPath({ THALAMUS_HEAD_DISCOVERY_FILE: path }), path);
  assert.equal(discoveryPath({ XDG_DATA_HOME: "/private/data" }), "/private/data/cortexkit/thalamus-harness/pi-heads.json");
});

test("discovery_refuses_shared_permissions_wrong_owner_symlinks_and_invalid_records", async (t) => {
  const path = discovery(t, record("http://127.0.0.1:12345"));
  chmodSync(path, 0o640);
  await assert.rejects(readDiscovery(path), { code: "unsafe_discovery" });
  chmodSync(path, 0o600);
  await assert.rejects(readDiscovery(path, { uid: process.getuid!() + 1 }), { code: "unsafe_discovery" });
  const link = path + ".link";
  symlinkSync(path, link);
  await assert.rejects(readDiscovery(link), { code: "unsafe_discovery" });
  for (const value of [
    { ...record("http://127.0.0.1:1"), version: 2 },
    record("http://localhost:1"), record("https://127.0.0.1:1"), record("http://127.0.0.1:0"),
    record("http://127.0.0.1:65536"), record("http://127.0.0.1:1/path"), record("http://user@127.0.0.1:1"),
    { ...record("http://127.0.0.1:1"), token: "bad secret" }, { ...record("http://127.0.0.1:1"), token: "" },
  ]) {
    writeFileSync(path, JSON.stringify(value));
    await assert.rejects(readDiscovery(path), { code: "unsafe_discovery" });
  }
  writeFileSync(path, "x".repeat(16_385));
  await assert.rejects(readDiscovery(path), { code: "unsafe_discovery" });
});

test("windows_discovery_requires_owner_only_acl_verification_not_mode_bits", async (t) => {
  const path = discovery(t, record("http://127.0.0.1:12345"), 0o666);
  const checked: string[] = [];
  const value = await readDiscovery(path, { platform: "win32", checkWindowsAcl: async (file: string) => { checked.push(file); } });
  assert.equal(value.token, TOKEN);
  assert.deepEqual(checked, [path]);
  await assert.rejects(readDiscovery(path, { platform: "win32", checkWindowsAcl: async () => { throw new Error("ACL is shared"); } }), /ACL is shared/);
});

test("head_connector_opens_fake_module_with_session_metadata_but_no_persona", async (t) => {
  const requests: { path: string | undefined; auth: string | undefined; body: Observed }[] = [];
  const module = await httpServer((request, response, body) => {
    requests.push({ path: request.url, auth: request.headers.authorization, body });
    json(response, state(body));
  });
  t.after(() => module.close());
  const path = discovery(t, record(module.url));
  const connector = createHeadConnector({ path });
  const first = await connector.open(payload());
  assert.equal(first.lineage, "head-lineage");
  assert.equal(await connector.open(payload()), first, "duplicate opens must reuse their result");
  assert.equal(requests.length, 1);
  assert.equal(requests[0].path, "/pi/open");
  assert.equal(requests[0].auth, `Bearer ${TOKEN}`);
  assert.deepEqual(requests[0].body, { ...payload(), protocol_version: 4, request_id: requests[0].body.request_id });
  assert.equal(typeof requests[0].body.request_id, "string");
  assert(!("token" in connector));
  assert(!("request" in connector), "no arbitrary authenticated routes");
  await assert.rejects(connector.open({ ...payload(), session_id: "another-session" }), { code: "head_session_mismatch" });
  assert.equal(requests.length, 1);
  connector.close();
  await assert.rejects(connector.open(payload()), { code: "closed" });
});

test("discovery_failure_never_sends_a_request", async () => {
  let requests = 0;
  const connector = createHeadConnector({ discover: async () => { throw new Error("unsafe file"); }, fetchImpl: fake<typeof fetch>(async () => { requests++; }) });
  await assert.rejects(connector.open(payload()), /unsafe file/);
  assert.equal(requests, 0);
});

test("head_connector_snapshots_the_session_before_async_discovery", async () => {
  let discovered!: (credentials: Credentials) => void;
  let sent: Observed;
  const connector = createHeadConnector({
    discover: () => new Promise<Credentials>((resolve) => { discovered = resolve; }),
    fetchImpl: fake<typeof fetch>(async (_url: string, options: Observed) => {
      sent = JSON.parse(options.body);
      return new Response(JSON.stringify(state(sent)));
    }),
  });
  const metadata = payload();
  const opening = connector.open(metadata);
  metadata.session_id = "another-session";
  discovered({ origin: "http://127.0.0.1:1", token: TOKEN });
  await opening;
  assert.equal(sent.session_id, "pi-session");
});

test("head_open_refuses_bad_responses_redirects_and_unbounded_waits", async (t) => {
  const cases = ["denied", "wrong_protocol", "wrong_request", "missing_state", "malformed", "oversized", "http_error", "redirect", "partial_body"];
  for (const mode of cases) {
    await t.test(mode, async () => {
      const module = await httpServer((_request, response, body) => {
        if (mode === "http_error") return json(response, {}, 503);
        if (mode === "redirect") { response.writeHead(307, { Location: module.url + "/stolen" }); response.end(); return; }
        if (mode === "malformed") { response.end("not json"); return; }
        if (mode === "partial_body") { response.writeHead(200); response.write("{"); return; }
        const reply = state(body);
        if (mode === "denied") reply.accepted = false;
        if (mode === "wrong_protocol") reply.protocol_version = 2;
        if (mode === "wrong_request") reply.request_id = "wrong";
        if (mode === "missing_state") delete reply.lineage;
        if (mode === "oversized") reply.padding = "x".repeat(1_048_576);
        json(response, reply);
      });
      try {
        const connector = createHeadConnector({ discover: async () => ({ origin: module.url, token: TOKEN }), deadlineMs: mode === "partial_body" ? 100 : 5_000 });
        await assert.rejects(connector.open(payload()));
      } finally { await module.close(); }
    });
  }
});

// A holder's bearer token: 64 lowercase hex characters, as the holder makes it.
const HOLDER_TOKEN = "b".repeat(64);

// A descriptor holding `content`, as the holder hands its token over: read to its end.
function tokenFd(t: TestContext, content: string) {
  const dir = mkdtempSync(join(tmpdir(), "pi-holder-token-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  writeFileSync(join(dir, "token"), content);
  return openSync(join(dir, "token"), "r");
}

test("a held head takes its holder's link once at load and closes the token's descriptor", (t) => {
  const fd = tokenFd(t, HOLDER_TOKEN);
  const env: NodeJS.ProcessEnv = { [HOLDER_ENDPOINT_ENV]: "http://127.0.0.1:4555", [HOLDER_TOKEN_FD_ENV]: String(fd) };
  const shared = {};
  assert.deepEqual(takeHolderLink(env, { shared }), { link: { origin: "http://127.0.0.1:4555", token: HOLDER_TOKEN } });
  assert.throws(() => fstatSync(fd), { code: "EBADF" }, "the token's descriptor is closed once read");
  assert.equal(env[HOLDER_TOKEN_FD_ENV], undefined, "the descriptor's variable is removed");
  assert.equal(env[HOLDER_ENDPOINT_ENV], "http://127.0.0.1:4555");
  // An extension loaded again in the same process finds the link it read, without the
  // descriptor it closed.
  assert.deepEqual(takeHolderLink({ [HOLDER_ENDPOINT_ENV]: "http://127.0.0.1:4555" }, { shared, readFd: () => assert.fail("read twice") }),
    { link: { origin: "http://127.0.0.1:4555", token: HOLDER_TOKEN } });
});

test("a holder link that can't be read is a named failure", (t) => {
  const endpoint = { [HOLDER_ENDPOINT_ENV]: "http://127.0.0.1:4555" };
  assert.equal(takeHolderLink({}, { shared: {} }), undefined, "a Pi with no holder has no holder link");
  assert.deepEqual(takeHolderLink({ ...endpoint }, { shared: {} }), { failure: "holder_token_unavailable" }, "no descriptor");
  for (const fd of ["0", "2", "x"]) {
    assert.deepEqual(takeHolderLink({ ...endpoint, [HOLDER_TOKEN_FD_ENV]: fd }, { shared: {} }), { failure: "holder_token_unavailable" }, fd);
  }
  const closed = tokenFd(t, HOLDER_TOKEN);
  closeSync(closed);
  assert.deepEqual(takeHolderLink({ ...endpoint, [HOLDER_TOKEN_FD_ENV]: String(closed) }, { shared: {} }),
    { failure: "holder_token_unavailable" }, "a closed descriptor");
  const empty = tokenFd(t, "");
  assert.deepEqual(takeHolderLink({ ...endpoint, [HOLDER_TOKEN_FD_ENV]: String(empty) }, { shared: {} }),
    { failure: "holder_token_unavailable" }, "a pipe closed before any token was written");
  const short = tokenFd(t, "abc");
  assert.deepEqual(takeHolderLink({ ...endpoint, [HOLDER_TOKEN_FD_ENV]: String(short) }, { shared: {} }),
    { failure: "holder_token_unavailable" }, "not a holder's token");
  const fd = tokenFd(t, HOLDER_TOKEN);
  assert.deepEqual(takeHolderLink({ [HOLDER_ENDPOINT_ENV]: "http://localhost:4555", [HOLDER_TOKEN_FD_ENV]: String(fd) }, { shared: {} }),
    { failure: "invalid_holder_endpoint" });
});

test("a process the extension starts after load can't read the holder's token", async () => {
  const child = spawn(process.execPath, [fileURLToPath(new URL("./holder-token-child.ts", import.meta.url))], {
    env: { PATH: process.env.PATH, [HOLDER_ENDPOINT_ENV]: "http://127.0.0.1:4555", [HOLDER_TOKEN_FD_ENV]: "5" },
    stdio: ["ignore", "pipe", "inherit", "ignore", "ignore", "pipe"],
  });
  // The token pipe is the sixth stdio entry. The holder writes the token and closes its
  // end, with no newline.
  ((child.stdio as unknown[])[5] as Writable).end(HOLDER_TOKEN);
  const chunks: Buffer[] = [];
  for await (const chunk of child.stdout!) chunks.push(chunk);
  const [code] = await new Promise<unknown[]>((resolve) => child.on("close", (...args) => resolve(args)));
  assert.equal(code, 0);
  const result = JSON.parse(Buffer.concat(chunks).toString("utf8"));
  assert.deepEqual(result.link, { origin: "http://127.0.0.1:4555", token: HOLDER_TOKEN }, "the extension holds the token");
  assert.equal(result.open, false, "the token's descriptor is still open after load");
  assert(result.shell.includes("SHELL_RAN"), result.shell);
  assert(!result.shell.includes(HOLDER_TOKEN), "the token reached a process the extension started");
  assert(result.shell.includes("NO_TOKEN_FD"), "the token's descriptor reached a process the extension started");
  assert(!result.shell.includes(HOLDER_TOKEN_FD_ENV), "the descriptor's variable reached a process the extension started");
});

// A stand-in holder in front of a module: `answer(path, body, attempt)` gives each
// request's status and body, `attempt` counting the requests to that path so far; every
// request is recorded with its token.
async function holder(t: TestContext, answer: (path: string, body: Observed, attempt: number) => [number, unknown]) {
  const received: { path: string; auth: string | undefined; body: Observed; text: string }[] = [];
  const module = await httpServer((request, response, body) => {
    received.push({ path: request.url!, auth: request.headers.authorization, body, text: JSON.stringify(body) });
    const attempt = received.filter((seen) => seen.path === request.url).length;
    const [status, reply] = answer(request.url!, body, attempt);
    json(response, reply, status);
  });
  t.after(() => module.close());
  return { url: module.url, received };
}
const answered = (body: Observed, extra: object = {}) => ({ protocol_version: 4, request_id: body.request_id, ...extra });
const opened = (body: Observed) => state(body);
const fast = { retryMs: 5, sleep: (ms: number) => new Promise((resolve) => setTimeout(resolve, Math.min(ms, 20))) };

test("outage recovery counts ended outages, not ordinary answers or module refusals", async (t) => {
  let clock = 0;
  let reachableAt = 0;
  let attached = false;
  let refuse = false;
  const fetchImpl: typeof fetch = async (url, init) => {
    const body = JSON.parse(String(init?.body));
    if (clock < reachableAt) return Response.json({ error: "recovering" }, { status: 503 });
    if (String(url).endsWith("/pi/open")) {
      attached = true;
      return Response.json(opened(body));
    }
    if (!attached) return Response.json({}, { status: 401 });
    return Response.json(answered(body, refuse ? { accepted: false, reason: "plan_refused" } : {}));
  };
  const connector = createHeadConnector({ link: { origin: "http://127.0.0.1:1", token: HOLDER_TOKEN },
    fetchImpl, now: () => clock,
    sleep: async (ms) => { clock += Math.min(ms, reachableAt - clock); },
  });
  t.after(() => connector.close());
  await connector.open(payload());
  assert.equal(connector.outageRecovery().count, 0);
  clock = 5_000;
  reachableAt = 25_000;
  attached = false;
  await connector.step({ at_ms: 0 });
  assert.equal(clock, 25_000);
  assert.equal(connector.inOutage(), false);
  assert.deepEqual(connector.outageRecovery(), { count: 1, elapsedMs: 0 });
  clock = 37_000;
  await connector.marker({});
  assert.deepEqual(connector.outageRecovery(), { count: 1, elapsedMs: 12_000 });
  refuse = true;
  await assert.rejects(connector.marker({}), { code: "plan_refused" });
  assert.equal(connector.inOutage(), false);
  assert.deepEqual(connector.outageRecovery(), { count: 1, elapsedMs: 12_000 });
  refuse = false;
  clock = 40_000;
  reachableAt = 50_000;
  attached = false;
  await connector.step({ at_ms: 40_000 });
  assert.equal(clock, 50_000);
  assert.deepEqual(connector.outageRecovery(), { count: 2, elapsedMs: 0 });
});

test("a never recovered connection still expires at the five minute outage budget", async (t) => {
  let clock = 0;
  const connector = createHeadConnector({ link: { origin: "http://127.0.0.1:1", token: HOLDER_TOKEN },
    fetchImpl: async (url, init) => String(url).endsWith("/pi/open")
      ? Response.json(opened(JSON.parse(String(init?.body))))
      : Response.json({ error: "recovering" }, { status: 503 }),
    now: () => clock, sleep: async (ms) => { clock += ms; },
  });
  t.after(() => connector.close());
  await connector.open(payload());
  clock = 5_000;
  await assert.rejects(connector.step({ at_ms: 0 }, 30_000), { code: "thalamus_unavailable" });
  assert.equal(clock, 5_000 + OUTAGE_MS);
  assert.equal(connector.inOutage(), true);
  assert.equal(connector.outageRecovery().count, 0);
  await assert.rejects(connector.available(), { code: "thalamus_unavailable" });
});

test("through its holder a head waits out 503 recovering with the same request, then attaches", async (t) => {
  const module = await holder(t, (path, body, attempt) =>
    path === "/pi/open" && attempt <= 3 ? [503, { error: "recovering" }] : [200, opened(body)]);
  const connector = createHeadConnector({ link: { origin: module.url, token: HOLDER_TOKEN }, outageMs: 2_000, ...fast,
    discover: async () => assert.fail("a held head never reads the discovery file") });
  const first = await connector.open(payload());
  assert.equal(first.lineage, "head-lineage");
  assert.equal(module.received.length, 4);
  assert.deepEqual(new Set(module.received.map((seen) => seen.text)).size, 1, "every attempt sent the same bytes");
  assert(module.received.every((seen) => seen.auth === `Bearer ${HOLDER_TOKEN}`), "every request carries the holder's token");
  assert.equal(connector.inOutage(), false);
  await connector.available();
});

test("through its holder a head waits out a refused connection and a timeout", async (t) => {
  // A port nothing listens on yet.
  const probe = createServer();
  probe.listen(0, "127.0.0.1");
  await new Promise((resolve) => probe.once("listening", resolve));
  const port = (probe.address() as AddressInfo).port;
  await new Promise((resolve) => probe.close(resolve));
  const texts: string[] = [];
  let slow = true;
  const late = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on("data", (chunk) => chunks.push(chunk));
    request.on("end", () => {
      const text = Buffer.concat(chunks).toString("utf8");
      texts.push(text);
      // The first request reaching it gets no answer within its deadline.
      if (slow) { slow = false; return; }
      json(response, opened(JSON.parse(text)));
    });
  });
  const listening = setTimeout(() => late.listen(port, "127.0.0.1"), 200);
  t.after(() => { clearTimeout(listening); late.closeAllConnections(); late.close(); });
  const connector = createHeadConnector({ link: { origin: `http://127.0.0.1:${port}`, token: HOLDER_TOKEN }, deadlineMs: 300, outageMs: 2_000, ...fast });
  const first = await connector.open(payload());
  assert.equal(first.lineage, "head-lineage");
  assert.ok(texts.length >= 2);
  assert.equal(new Set(texts).size, 1, "the request sent again is the same bytes");
  assert(connector.outageMs() > 0);
});

test("past the outage's deadline a request is refused thalamus_unavailable", async (t) => {
  let up = true;
  const module = await holder(t, (path, body) => (up || path === "/pi/open" ? [200, path === "/pi/open" ? opened(body) : answered(body)]
    : [503, { error: "recovering" }]));
  const connector = createHeadConnector({ link: { origin: module.url, token: HOLDER_TOKEN }, outageMs: 200, ...fast });
  await connector.open(payload());
  up = false;
  const started = performance.now();
  await assert.rejects(connector.step({ at_ms: 1 }, 30_000), { code: "thalamus_unavailable" });
  assert.ok(performance.now() - started >= 150, "the request waited out the outage");
  await assert.rejects(connector.available(), { code: "thalamus_unavailable" });
  // Past the deadline a request still tries once, which finds the module back.
  up = true;
  assert.deepEqual(await connector.marker({}), answered(module.received.at(-1)!.body));
  await connector.available();
});

// An attach that fails for good ends the wait at once when the module refuses it outright,
// and once the outage's deadline passes while it goes unanswered; the bootstrap then shuts
// Pi down (head-bootstrap.test.ts).
test("through its holder an attach fails for good on a refusal at once, and past the outage's deadline", async (t) => {
  const refusing = await holder(t, (_path, body) => [200, answered(body, { accepted: false, reason: "plan_refused" })]);
  const refused = createHeadConnector({ link: { origin: refusing.url, token: HOLDER_TOKEN }, outageMs: 2_000, ...fast });
  await assert.rejects(refused.open(payload()), { code: "plan_refused" });
  assert.equal(refusing.received.length, 1, "a refusal was sent again");
  const away = await holder(t, () => [503, { error: "recovering" }]);
  const waiting = createHeadConnector({ link: { origin: away.url, token: HOLDER_TOKEN }, outageMs: 200, ...fast });
  const started = performance.now();
  await assert.rejects(waiting.open(payload()), { code: "thalamus_unavailable" });
  assert.ok(performance.now() - started >= 150, "the attach gave up before the outage's deadline");
  assert.ok(away.received.length >= 2, "the attach wasn't sent again during the outage");
});

test("an execute is sent again only with its durable key, and a cancel waits for the module", async (t) => {
  let up = false;
  const module = await holder(t, (path, body) => {
    if (path === "/pi/open") return [200, opened(body)];
    return up ? [200, answered(body, { pending: false })] : [503, { error: "recovering" }];
  });
  const connector = createHeadConnector({ link: { origin: module.url, token: HOLDER_TOKEN }, outageMs: 2_000, ...fast });
  await connector.open(payload());
  await assert.rejects(connector.tool({ call_id: "c1", tool: "read", args: {} }), { code: "head_open_refused" });
  assert.equal(module.received.filter((seen) => seen.path === "/pi/tools/execute").length, 1, "a keyless execute is never sent again");
  assert.deepEqual(await connector.cancelTool({ call_id: "c1", call_key: "s/e/c1" }), { accepted: true, queued: true });
  setTimeout(() => { up = true; }, 100);
  const keyed = await connector.tool({ call_id: "c2", call_key: "s/e/c2", tool: "read", args: {} });
  assert.equal(keyed.pending, false);
  const executes = module.received.filter((seen) => seen.body?.call_id === "c2");
  assert.ok(executes.length >= 2);
  assert.equal(new Set(executes.map((seen) => seen.text)).size, 1, "the keyed execute was sent again unchanged");
  await new Promise((resolve) => setTimeout(resolve, 50));
  const cancels = module.received.filter((seen) => seen.path === "/pi/tools/cancel");
  assert.equal(cancels.length, 2, "the cancel was tried once, then sent once after the module answered");
  assert.equal(cancels[0]!.text, cancels[1]!.text, "the queued cancel is the same request");
});

test("a module behind the holder that doesn't know the session gets it opened again, then the same request", async (t) => {
  let known = false;
  const module = await holder(t, (path, body) => {
    if (path === "/pi/open") { known = true; return [200, opened(body)]; }
    return known ? [200, answered(body, { id: "marker-1" })] : [401, { error: "not_admitted" }];
  });
  const connector = createHeadConnector({ link: { origin: module.url, token: HOLDER_TOKEN }, ...fast });
  await connector.open(payload());
  known = false;
  assert.equal((await connector.marker({})).id, "marker-1");
  const markers = module.received.filter((seen) => seen.path === "/pi/marker");
  assert.deepEqual(module.received.map((seen) => seen.path), ["/pi/open", "/pi/marker", "/pi/open", "/pi/marker"]);
  assert.equal(markers[0]!.text, markers[1]!.text, "the request after the open is the same bytes");
  assert(module.received.every((seen) => seen.auth === `Bearer ${HOLDER_TOKEN}`));
});

test("a head that reads the discovery file doesn't wait out a 503", async (t) => {
  const module = await holder(t, (path, body) => (path === "/pi/open" ? [200, opened(body)] : [503, { error: "recovering" }]));
  const connector = createHeadConnector({ discover: async () => ({ origin: module.url, token: TOKEN }), ...fast });
  await connector.open(payload());
  await assert.rejects(connector.marker({}), { code: "head_open_refused" });
  assert.equal(module.received.filter((seen) => seen.path === "/pi/marker").length, 1);
});
