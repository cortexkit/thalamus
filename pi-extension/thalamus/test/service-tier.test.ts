import assert from "node:assert/strict";
import test from "node:test";
import { clearChosenTier, rememberChosenTier, fastHeaders, tierPayload } from "../head/service-tier.ts";

test("Pi adds only the chosen body tier on the ChatGPT wire", () => {
  const model = { api: "openai-codex-responses", id: "gpt-5.5" };
  const original = { model: model.id, input: [], max_output_tokens: 123 };
  for (const [level, wire] of [["fast", "priority"], ["ultrafast", "ultrafast"]]) {
    rememberChosenTier("session", model.id, level);
    assert.deepEqual(tierPayload("session", model, original), { ...original, service_tier: wire });
    assert.equal(tierPayload("session", { ...model, api: "openai-responses" }, original), undefined);
    assert.equal(tierPayload("unmanaged", model, original), undefined);
  }
  clearChosenTier("session");
  assert.equal(tierPayload("session", model, original), undefined);
  assert.deepEqual(original, { model: "gpt-5.5", input: [], max_output_tokens: 123 });
});

test("Pi names the level of an API key's request as its provider does", () => {
  const openai = { api: "openai-responses", id: "gpt-5.5", provider: "openai-platform" };
  for (const [level, wire] of [["fast", "priority"], ["ultrafast", "ultrafast"]]) {
    rememberChosenTier("session", openai.id, level);
    assert.deepEqual(tierPayload("session", openai, { input: [] }), { input: [], service_tier: wire });
    assert.equal(tierPayload("session", { ...openai, provider: "some-gateway" }, { input: [] }), undefined);
  }
  const claude = { api: "anthropic-messages", id: "claude-opus-5-6", provider: "anthropic-platform" };
  rememberChosenTier("session", claude.id, "fast");
  assert.deepEqual(tierPayload("session", claude, { messages: [] }), { messages: [], speed: "fast" });
  assert.equal(tierPayload("session", { ...claude, provider: "anthropic" }, { messages: [] }), undefined);
  const headers: Record<string, string | null> = { "Anthropic-Beta": "one" };
  fastHeaders(claude, headers);
  fastHeaders(claude, headers);
  assert.deepEqual(headers, { "Anthropic-Beta": "one,fast-mode-2026-02-01" });
  for (const model of [{ ...claude, provider: "anthropic" }, openai]) {
    const none = {};
    fastHeaders(model, none);
    assert.deepEqual(none, {});
  }
  rememberChosenTier("session", claude.id, "ultrafast");
  assert.equal(tierPayload("session", claude, { messages: [] }), undefined);
  clearChosenTier("session");
});
