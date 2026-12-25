import { strict as assert } from "node:assert";
import { test } from "node:test";
import { DEFAULT_MAX_OUTPUT_TOKENS, withLimits, withOutputCap, withTemperature } from "../limits.ts";

// Runner contract §9.3.1: every model request carries an output cap.
test("a request OpenCode sends with no cap gets the runner's default", () => {
  assert.deepEqual(withOutputCap({}, undefined), { maxTokens: DEFAULT_MAX_OUTPUT_TOKENS });
  assert.deepEqual(withOutputCap(undefined as never, null), { maxTokens: DEFAULT_MAX_OUTPUT_TOKENS });
  assert.deepEqual(withOutputCap({ temperature: 1 }, undefined), { temperature: 1, maxTokens: DEFAULT_MAX_OUTPUT_TOKENS });
});

test("OpenCode's own cap stands when the run sets none", () => {
  const options = { maxTokens: 1024 };
  assert.equal(withOutputCap(options, undefined), options);
  assert.equal(withOutputCap(options, 0), options);
});

test("the run's cap applies, never above OpenCode's own", () => {
  assert.deepEqual(withOutputCap({ maxTokens: 1024 }, 19), { maxTokens: 19 });
  assert.deepEqual(withOutputCap({ maxTokens: 1024 }, 9000), { maxTokens: 1024 });
  assert.deepEqual(withOutputCap({}, 9000), { maxTokens: 9000 });
});

test("a value that isn't a positive integer counts as none", () => {
  assert.deepEqual(withOutputCap({ maxTokens: -1 }, 2.5), { maxTokens: DEFAULT_MAX_OUTPUT_TOKENS });
  assert.deepEqual(withOutputCap({ maxTokens: 0 }, 19), { maxTokens: 19 });
});

test("a cap routing resolved is the request's output exactly, above OpenCode's own too", () => {
  assert.deepEqual(withOutputCap({ maxTokens: 32_000 }, 128_000, true), { maxTokens: 128_000 });
  assert.deepEqual(withOutputCap({ maxTokens: 32_000 }, 16_000, true), { maxTokens: 16_000 });
  const exact = { maxTokens: 64_000, temperature: 1 };
  assert.equal(withOutputCap(exact, 64_000, true), exact);
  assert.deepEqual(withOutputCap({}, 64_000, true), { maxTokens: 64_000 });
  // Exact without a valid cap changes nothing: OpenCode's own cap, or the default.
  assert.deepEqual(withOutputCap({ maxTokens: 1024 }, undefined, true), { maxTokens: 1024 });
  assert.deepEqual(withOutputCap({}, 0, true), { maxTokens: DEFAULT_MAX_OUTPUT_TOKENS });
});

test("the run's temperature replaces OpenCode's own, and a run without one changes nothing", () => {
  const options = { maxTokens: 1024, temperature: 1 };
  assert.deepEqual(withTemperature(options, 0.2), { maxTokens: 1024, temperature: 0.2 });
  assert.deepEqual(withTemperature({ maxTokens: 1024 }, 0), { maxTokens: 1024, temperature: 0 });
  assert.equal(options.temperature, 1);
  for (const none of [undefined, null, "0.2", Number.NaN]) assert.equal(withTemperature(options, none), options);
});

test("a run that reasons against a deadline asks for it beside the options it had", () => {
  const options = { maxTokens: 1024, reasoningEffort: "high", experimental: { other: true } };
  const kept = structuredClone(options);
  assert.deepEqual(withLimits(options, { reasoning_mode: "persistent" }), {
    ...options, experimental: { other: true, persistentReasoning: { deadline: "24h" } },
  });
  assert.deepEqual(options, kept);
  for (const mode of [undefined, "later"]) assert.equal(withLimits(options, { reasoning_mode: mode }), options);
  assert.equal(withLimits(options, undefined), options);
});
