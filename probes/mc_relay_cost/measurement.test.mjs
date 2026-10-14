import assert from "node:assert/strict";
import test from "node:test";
import { measurePair, validateCounts } from "./measurement.mjs";

test("measurement counts require 400 pairs except in explicit smoke mode", () => {
  assert.doesNotThrow(() => validateCounts({ runs: 400, warmup: 50, cpuRuns: 200, smoke: false }));
  assert.throws(() => validateCounts({ runs: 399, warmup: 50, cpuRuns: 200, smoke: false }), /400 measured pairs/);
  assert.throws(() => validateCounts({ runs: 400, warmup: 0, cpuRuns: 200, smoke: false }));
  assert.throws(() => validateCounts({ runs: 400, warmup: 1, cpuRuns: 199, smoke: false }));
  assert.doesNotThrow(() => validateCounts({ runs: 2, warmup: 1, cpuRuns: 2, smoke: true }));
});

test("pairs alternate adjacent arm order after warm-up and keep signed nearest-rank deltas", async () => {
  const calls = [];
  const timings = {
    http_echo: [999, 100, 1, 2, 3],
    relay: [999, 99, 2, 1, 5],
  };
  const result = await measurePair({
    baseline: "http_echo", candidate: "relay", warmup: 1, runs: 4,
    trial: async (arm) => { calls.push(arm); return timings[arm].shift(); },
  });
  assert.deepEqual(calls, [
    "http_echo", "relay",
    "http_echo", "relay", "relay", "http_echo",
    "http_echo", "relay", "relay", "http_echo",
  ]);
  assert.deepEqual(result.samples.baseline_ms, [100, 1, 2, 3]);
  assert.deepEqual(result.samples.candidate_ms, [99, 2, 1, 5]);
  assert.deepEqual(result.samples.added_ms, [-1, 1, -1, 2]);
  assert.deepEqual(result.paired_added, { p50_ms: -1, p99_ms: 2 });
  assert.deepEqual(result.marginal_quantile_difference, { p50_ms: 0, p99_ms: -1 });
  assert.equal(result.baseline_arm, "http_echo");
  assert.equal(result.candidate_arm, "relay");
  assert.equal(result.runs_per_path, 4);
});
