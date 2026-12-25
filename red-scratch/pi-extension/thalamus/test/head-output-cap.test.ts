import assert from "node:assert/strict";
import test from "node:test";
import { capPayload } from "../head/output-cap.ts";

const messages = [{ role: "user", content: "hello" }];

test("each_output_field_is_lowered_to_the_cap_and_messages_are_shared_not_copied", () => {
  for (const [field, value] of [["max_tokens", 32_000], ["max_completion_tokens", 32_000], ["maxTokens", 32_000]] as const) {
    const payload = { model: "m", messages, [field]: value };
    const capped = capPayload(payload, 512)!;
    assert.equal(capped[field], 512, field);
    assert.equal(capped.messages, messages, `${field}: the messages are Pi's own array`);
    assert.equal(payload[field], value, `${field}: Pi's payload is left as it was`);
  }
  assert.equal(capPayload({ max_output_tokens: 8_000, input: [] }, 300)!.max_output_tokens, 300);
  const google = { contents: [], config: { maxOutputTokens: 65_536, temperature: 1 } };
  assert.deepEqual(capPayload(google, 1_000)!.config, { maxOutputTokens: 1_000, temperature: 1 });
  assert.equal(google.config.maxOutputTokens, 65_536);
  const rest = { contents: [], generationConfig: { maxOutputTokens: 65_536 } };
  assert.deepEqual(capPayload(rest, 1_000)!.generationConfig, { maxOutputTokens: 1_000 });
  const interactions = { input: [], generation_config: { max_output_tokens: 65_536, temperature: 1 } };
  assert.deepEqual(capPayload(interactions, 1_000)!.generation_config, { max_output_tokens: 1_000, temperature: 1 });
  assert.equal(interactions.generation_config.max_output_tokens, 65_536);
  const bedrock = { messages, inferenceConfig: { maxTokens: 64_000, temperature: 0.5 } };
  assert.deepEqual(capPayload(bedrock, 4_096)!.inferenceConfig, { maxTokens: 4_096, temperature: 0.5 });
});

test("a_request_already_within_the_cap_or_without_a_field_is_left_alone", () => {
  assert.equal(capPayload({ max_tokens: 400, messages }, 512), undefined);
  assert.equal(capPayload({ max_tokens: 512, messages }, 512), undefined);
  assert.equal(capPayload({ messages }, 512), undefined, "no output field: a sign-in plugin's own stream applies the cap");
  assert.equal(capPayload({ config: { temperature: 1 } }, 512), undefined);
  for (const bad of [0, -1, 1.5, Number.NaN]) assert.equal(capPayload({ max_tokens: 9_000 }, bad), undefined, String(bad));
  for (const payload of [undefined, null, "text", [1, 2]]) assert.equal(capPayload(payload, 512), undefined);
});

test("the_responses_api_gets_at_least_its_16_token_minimum", () => {
  assert.equal(capPayload({ max_output_tokens: 8_000 }, 5)!.max_output_tokens, 16);
  assert.equal(capPayload({ max_tokens: 8_000 }, 5)!.max_tokens, 5, "the minimum is the Responses API's alone");
});

test("anthropic_manual_thinking_keeps_1024_answer_tokens_or_is_left_out", () => {
  const thinking = (budget: number) => ({ type: "enabled", budget_tokens: budget, display: "summarized" });
  // Room for the whole budget: thinking unchanged.
  assert.deepEqual(capPayload({ max_tokens: 32_000, thinking: thinking(4_000) }, 8_000),
    { max_tokens: 8_000, thinking: thinking(4_000) });
  // The budget shrinks to leave 1,024 tokens for the answer.
  assert.deepEqual(capPayload({ max_tokens: 32_000, thinking: thinking(16_000) }, 8_000),
    { max_tokens: 8_000, thinking: thinking(6_976) });
  // Less than Anthropic's 1,024-token minimum would remain: thinking is left out.
  assert.deepEqual(capPayload({ max_tokens: 32_000, thinking: thinking(16_000) }, 2_000), { max_tokens: 2_000 });
  // Adaptive thinking has no budget.
  const adaptive = { type: "adaptive", display: "summarized" };
  assert.deepEqual(capPayload({ max_tokens: 32_000, thinking: adaptive }, 2_000), { max_tokens: 2_000, thinking: adaptive });
  // Bedrock carries a Claude model's thinking in its extra fields.
  const bedrock = capPayload({ inferenceConfig: { maxTokens: 32_000 }, additionalModelRequestFields: { thinking: thinking(16_000) } }, 8_000)!;
  assert.deepEqual(bedrock.additionalModelRequestFields, { thinking: thinking(6_976) });
});

test("an_openai_compatible_reasoning_budget_keeps_1024_answer_tokens", () => {
  assert.deepEqual(capPayload({ max_completion_tokens: 32_000, thinking_token_budget: 16_000 }, 4_000),
    { max_completion_tokens: 4_000, thinking_token_budget: 2_976 });
  assert.deepEqual(capPayload({ max_tokens: 32_000, thinking_token_budget: 2_000 }, 800),
    { max_tokens: 800 }, "no room beside the answer: the budget is not sent, as in Pi's builder");
  assert.deepEqual(capPayload({ max_tokens: 32_000, thinking_token_budget: 1_000 }, 8_000),
    { max_tokens: 8_000, thinking_token_budget: 1_000 });
});

test("a_routed_cap_sets_each_carried_field_exactly_raising_too", () => {
  const capped = capPayload({ max_tokens: 32_000, messages }, 128_000, true)!;
  assert.equal(capped.max_tokens, 128_000);
  assert.equal(capped.messages, messages);
  assert.equal(capPayload({ max_tokens: 64_000 }, 32_000, true)!.max_tokens, 32_000, "it lowers too");
  assert.equal(capPayload({ max_tokens: 64_000 }, 64_000, true), undefined, "already exact");
  assert.equal(capPayload({ messages }, 64_000, true), undefined, "a field the payload leaves out stays out");
  const google = { contents: [], generationConfig: { maxOutputTokens: 8_192 } };
  assert.deepEqual(capPayload(google, 65_536, true)!.generationConfig, { maxOutputTokens: 65_536 });
  assert.equal(capPayload({ max_output_tokens: 8_000 }, 100_000, true)!.max_output_tokens, 100_000);
  // A manual thinking budget still fits under the raised ceiling, unchanged.
  const thinking = { max_tokens: 32_000, thinking: { type: "enabled", budget_tokens: 16_000 } };
  assert.deepEqual(capPayload(thinking, 64_000, true), { max_tokens: 64_000, thinking: { type: "enabled", budget_tokens: 16_000 } });
  assert.equal(capPayload({ max_tokens: 32_000 }, 128_000), undefined, "a cap that isn't routed only lowers");
});
