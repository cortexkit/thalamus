import { strict as assert } from "node:assert";
import { test } from "node:test";
import { DEFAULT_MAX_OUTPUT_TOKENS, withOutputCap } from "../limits.ts";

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
