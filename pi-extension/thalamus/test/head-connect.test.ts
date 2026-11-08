import test from "node:test";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { chmodSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createHeadConnector, discoveryPath, readDiscovery } from "../head/connect.ts";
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
