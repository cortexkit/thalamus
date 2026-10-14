import { percentile } from "./payload.mjs";

export function validateCounts({ runs, warmup, cpuRuns, smoke }) {
  if (![runs, warmup, cpuRuns].every(Number.isSafeInteger) || warmup < 1
      || runs < 1 || cpuRuns < 1 || (!smoke && (runs < 400 || cpuRuns < 200))) {
    throw new Error("Use at least 400 measured pairs, 200 CPU runs, and one warm-up per path");
  }
}

export function summarize(values) {
  return { p50_ms: percentile(values, 0.5), p99_ms: percentile(values, 0.99) };
}

export async function measurePair({ baseline, candidate, runs, warmup, trial }) {
  for (let index = 0; index < warmup; index++) {
    await trial(baseline);
    await trial(candidate);
  }
  const samples = { baseline_ms: [], candidate_ms: [], added_ms: [] };
  for (let index = 0; index < runs; index++) {
    const order = index % 2 === 0 ? [baseline, candidate] : [candidate, baseline];
    const pair = {};
    for (const arm of order) pair[arm] = await trial(arm);
    samples.baseline_ms.push(pair[baseline]);
    samples.candidate_ms.push(pair[candidate]);
    // Subtract adjacent trials before selecting quantiles; do not clip negative deltas.
    samples.added_ms.push(pair[candidate] - pair[baseline]);
  }
  const baselineSummary = summarize(samples.baseline_ms);
  const candidateSummary = summarize(samples.candidate_ms);
  return {
    baseline_arm: baseline, candidate_arm: candidate,
    warmup_per_path: warmup, runs_per_path: runs,
    baseline: baselineSummary, candidate: candidateSummary,
    paired_added: summarize(samples.added_ms),
    marginal_quantile_difference: {
      p50_ms: candidateSummary.p50_ms - baselineSummary.p50_ms,
      p99_ms: candidateSummary.p99_ms - baselineSummary.p99_ms,
    },
    samples,
  };
}
