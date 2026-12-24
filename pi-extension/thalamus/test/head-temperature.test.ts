import assert from "node:assert/strict";
import test from "node:test";
import { temperaturePayload } from "../head/temperature.ts";

const messages = [{ role: "user", content: "hello" }];

test("each_request_shape_gets_the_runs_temperature_where_its_provider_reads_it", () => {
  for (const payload of [
    { messages, max_tokens: 100 },
    { messages, max_tokens: 100, temperature: 1, thinking: { type: "disabled" } },
    { input: messages, max_output_tokens: 100 },
  ]) {
    const kept = structuredClone(payload);
    assert.deepEqual(temperaturePayload(payload, 0.2), { ...payload, temperature: 0.2 });
    assert.deepEqual(payload, kept, "Pi's payload is left as it was");
  }
  assert.equal(temperaturePayload({ messages }, 0.2)!.messages, messages, "the messages are Pi's own array");
  for (const key of ["config", "generationConfig", "generation_config", "inferenceConfig"]) {
    const payload = { contents: messages, [key]: { temperature: 1, kept: true } };
    assert.deepEqual(temperaturePayload(payload, 0), { contents: messages, [key]: { temperature: 0, kept: true } });
  }
});

test("a_request_that_thinks_or_has_an_unknown_shape_is_left_as_it_is", () => {
  const thinking = { type: "enabled", budget_tokens: 2_000 };
  for (const payload of [
    { messages, max_tokens: 100, thinking },
    { messages, max_tokens: 100, thinking: { type: "adaptive" } },
    { messages, inferenceConfig: { maxTokens: 100 }, additionalModelRequestFields: { thinking } },
    { prompt: "hello" }, undefined, null, "text", [1],
  ]) assert.equal(temperaturePayload(payload, 0.2), undefined);
});
