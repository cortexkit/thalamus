import test from "node:test";
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { createHeadConnector } from "../head/connect.ts";
import type { EventsBody, OpenBody } from "../wire.ts";
import { fake } from "./fakes.ts";
import type { Observed } from "./fakes.ts";

// An open request with only the fields the connector reads.
const metadata = (id: string) => fake<OpenBody>({ session_id: id, session_file: "/pi.jsonl", cwd: "/project", pi_version: "1.5.0",
  model: { provider: "test", id: "model", context_window: 1000, max_output_tokens: 200 } });
// An events request as a test writes it, including ones the connector must refuse.
const events = (body: object) => fake<EventsBody>(body);
// A stand-in for `fetch`, which the module's routes answer through.
const fetching = (answer: (url: string, options: Observed) => Promise<Response>) => fake<typeof fetch>(answer);
function module() {
  let generation = 0;
  let opens = 0;
  const calls: { url: string; auth: string; request: Observed }[] = [];
  const tokens = new Map<string, string>();
  const token = (id: string) => (id === "one" ? "a" : "b").repeat(62) + String(generation).padStart(2, "0");
  const link = { origin: "http://127.0.0.1:1", token: randomBytes(32).toString("hex") };
  const fetchImpl = fetching(async (url, options) => {
    const request = JSON.parse(options.body);
    const auth = options.headers.Authorization;
    calls.push({ url, auth, request });
    const opening = url.endsWith("/pi/open");
    if (auth !== `Bearer ${link.token}` || (!opening && !tokens.has(request.session_id))) return new Response("{}", { status: 401 });
    if (opening) {
      opens++;
      tokens.set(request.session_id, token(request.session_id));
      return new Response(JSON.stringify({ protocol_version: 4, request_id: request.request_id,
        lineage: "lineage", first_ordinal: 0, session_token: token(request.session_id), system_text: "frozen", tools: [] }));
    }
    return new Response(JSON.stringify({ protocol_version: 4, request_id: request.request_id, accepted: true }));
  });
  return { link, fetchImpl, calls, opens: () => opens,
    restart() { generation++; tokens.clear(); } };
}

test("holder_credentials_stay_private_and_connections_keep_sessions_separate", async () => {
  const server = module();
  const one = createHeadConnector(server);
  const two = createHeadConnector(server);
  const [first] = await Promise.all([one.open(metadata("one")), two.open(metadata("two"))]);
  assert(!("session_token" in first), "credential must stay inside the connector");
  await one.events(events({ batch: [] }));
  await two.wrote();
  assert(server.calls[2].auth === `Bearer ${server.link.token}`);
  assert(server.calls[3].auth === `Bearer ${server.link.token}`);
  assert.equal(server.calls[2].request.session_id, "one");
  const before = server.calls.length;
  await assert.rejects(one.events(events({ session_id: "two", batch: [] })), { code: "head_session_mismatch" });
  assert.equal(server.calls.length, before);
  assert(!("request" in one), "no arbitrary authenticated routes");
  one.close();
  await assert.rejects(one.events(events({ batch: [] })), { code: "closed" });
});

test("module_restart_reopens_session_routes_on_the_same_holder_link", async () => {
  const server = module();
  const connector = createHeadConnector(server);
  await connector.open(metadata("one"));
  server.restart();
  await Promise.all([connector.events(events({ batch: [] })), connector.hold({ estimate: 50 })]);
  assert.equal(server.opens(), 2);
  const reopened = server.calls.findIndex((call, index) => index > 0 && call.url.endsWith("/pi/open"));
  assert(reopened > 0);
  assert.equal(server.calls[reopened].request.session_id, "one");
  assert(server.calls.at(-1)!.auth === `Bearer ${server.link.token}`);
});

test("open_requires_a_fresh_256_bit_session_credential", async () => {
  for (const session_token of [undefined, "boot-token", "a".repeat(63)]) {
    const connector = createHeadConnector({ link: { origin: "http://127.0.0.1:1", token: randomBytes(32).toString("hex") },
      fetchImpl: fetching(async (_url, options) => {
        const request = JSON.parse(options.body);
        return new Response(JSON.stringify({ protocol_version: 4, request_id: request.request_id,
          lineage: "lineage", first_ordinal: 0, session_token }));
      }) });
    await assert.rejects(connector.open(metadata("one")), { code: "invalid_head_reply" });
  }
});

test("open_preserves_named_admission_refusals_without_attaching", async () => {
  for (const [reason, detail] of [["fetch_unavailable", undefined], ["model_limits_unknown", undefined], ["invalid_params", { field: "plan.compaction_item" }]] as [string, unknown][]) {
    const connector = createHeadConnector({ link: { origin: "http://127.0.0.1:1", token: randomBytes(32).toString("hex") },
      fetchImpl: fetching(async (_url, options) => {
        const request = JSON.parse(options.body);
        return new Response(JSON.stringify({ protocol_version: 4, request_id: request.request_id,
          accepted: false, reason, detail }));
      }) });
    await assert.rejects(connector.open(metadata("one")), { code: reason, ...(detail ? { field: "plan.compaction_item" } : {}) });
  }
});
