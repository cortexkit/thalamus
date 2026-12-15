import assert from "node:assert/strict";
import test from "node:test";
import { clearChosenTier, rememberChosenTier, tierPayload } from "../head/service-tier.ts";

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
