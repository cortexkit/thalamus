import assert from "node:assert/strict";
import test from "node:test";
import { installRouting } from "../routing.ts";
import type { RoutingAccessor } from "../routing.ts";
import { clearChosenTier, rememberChosenTier, tierFrame, tierHandshake, tierHttp } from "../service-tier.ts";
import type { ModuleCall } from "../wire.ts";
import { fake } from "./fakes.ts";

const main = { sessionID: "tier-test", kind: "primary", model: { id: "gpt-5.5", providerID: "openai" } } as const;
const makeRequest = () => new Request("http://localhost/codex/responses", {
  method: "POST", body: '{ "model": "gpt-5.5", "input": [] }', headers: { "content-type": "application/json" },
});

test("OpenCode transport uses the chosen tier on HTTP and WebSocket requests", async () => {
  for (const [chosen, tier] of [["fast", "priority"], ["ultrafast", "ultrafast"]] as const) {
    rememberChosenTier(main.sessionID, main.model.id, chosen);
    const http = { ...main, request: makeRequest() } as Parameters<typeof tierHttp>[0];
    await tierHttp(http);
    assert.equal(http.request.headers.get("x-codex-routing-hint"), `model=gpt-5.5;tier=${tier}`);
    assert.deepEqual(await http.request.json(), { model: "gpt-5.5", input: [], service_tier: tier });
    const handshake = { ...main, headers: {} } as Parameters<typeof tierHandshake>[0];
    tierHandshake(handshake);
    assert.equal(handshake.headers["x-codex-routing-hint"], `model=gpt-5.5;tier=${tier}`);
    const frame = { ...main, frame: '{"type":"response.create","input":[]}' } as Parameters<typeof tierFrame>[0];
    tierFrame(frame);
    assert.deepEqual(JSON.parse(frame.frame), { type: "response.create", input: [], service_tier: tier });
  }
  clearChosenTier(main.sessionID);
});

test("an API key's request takes the level as its provider names it", async () => {
  const sent = async (providerID: string, level: string, headers: Record<string, string> = {}) => {
    const model = { id: "a-model", providerID };
    rememberChosenTier(main.sessionID, model.id, level);
    const request = new Request("http://localhost/v1", { method: "POST", body: '{"model":"a-model"}', headers });
    const event = { ...main, model, request } as unknown as Parameters<typeof tierHttp>[0];
    await tierHttp(event);
    const { request: { headers: out } } = event;
    return { body: await event.request.json(), hint: out.get("x-codex-routing-hint"), betas: out.get("anthropic-beta"), same: event.request === request };
  };
  for (const [level, tier] of [["fast", "priority"], ["ultrafast", "ultrafast"]] as const) {
    const openai = await sent("openai-platform", level);
    assert.deepEqual(openai, { body: { model: "a-model", service_tier: tier }, hint: null, betas: null, same: false });
  }
  const body = { model: "a-model", speed: "fast" };
  const beta = "fast-mode-2026-02-01";
  assert.deepEqual(await sent("anthropic-platform", "fast"), { body, hint: null, betas: beta, same: false });
  const other = await sent("anthropic-platform", "fast", { "anthropic-beta": "one, two" });
  assert.equal(other.betas, `one,two,${beta}`);
  assert.equal((await sent("anthropic-platform", "fast", { "anthropic-beta": beta })).betas, beta);
  // No request has bytes for these, so they stay as they are.
  for (const [provider, level] of [["anthropic-platform", "ultrafast"], ["anthropic", "fast"], ["google", "fast"]]) {
    assert.equal((await sent(provider!, level!)).same, true, `${provider} ${level}`);
  }
  clearChosenTier(main.sessionID);
});

test("the level routing chose with the account reaches the request of each provider that has one", async () => {
  const choice = { account_id: "acct_1", credential_id: "cred_1" };
  installRouting(fake<ModuleCall>(async () => ({ choice, service_tier_chosen: "fast" })));
  const handles = (globalThis as { [key: symbol]: unknown })[Symbol.for("cortexkit.routing")] as RoutingAccessor;
  for (const [providerID, level] of [
    ["openai", { service_tier: "priority" }],
    ["openai-platform", { service_tier: "priority" }],
    ["anthropic-platform", { speed: "fast" }],
    ["anthropic", {}],
  ] as const) {
    clearChosenTier(main.sessionID);
    const model = { id: "a-model", providerID };
    assert.deepEqual(await handles(main.sessionID)!.accountFor({ provider: providerID, modelId: model.id }), choice);
    const event = { ...main, model, request: new Request("http://localhost/v1", { method: "POST", body: "{}" }) };
    await tierHttp(event as unknown as Parameters<typeof tierHttp>[0]);
    assert.deepEqual(await event.request.json(), level, providerID);
  }
  clearChosenTier(main.sessionID);
});

test("a standard answer does not clone, rewrite, or add headers", async () => {
  rememberChosenTier(main.sessionID, main.model.id, "fast");
  rememberChosenTier(main.sessionID, main.model.id, undefined);
  const request = makeRequest();
  const event = { ...main, request } as Parameters<typeof tierHttp>[0];
  await tierHttp(event);
  assert.equal(event.request, request);
  assert.equal(request.headers.has("x-codex-routing-hint"), false);
  assert.equal(await request.text(), '{ "model": "gpt-5.5", "input": [] }');
});
