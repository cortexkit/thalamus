import assert from "node:assert/strict";
import test from "node:test";
import { clearChosenTier, rememberChosenTier, tierFrame, tierHandshake, tierHttp } from "../service-tier.ts";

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
