// Magic Context (MC) proves its replacement covers source history and fits the next
// request, then writes OpenCode's compaction boundary; this plugin never writes its database.
// Public contract at MC 919bc986: host-runner/bridge-types.ts:114-117 and
// host-runner/fallback-admissibility.ts:9-22.
export const MAGIC_CONTEXT_REV = "919bc9862839c3c1820b4e673e3ba210782a1d7c";

const positive = (value) => Number.isSafeInteger(value) && value > 0;
const nonnegative = (value) => Number.isSafeInteger(value) && value >= 0;

export async function advanceMarker(adapter, sessionId, receipt, inputs) {
  const deferred = (reason) => ({ kind: "deferred", reason });
  try {
    const current = adapter.receipt(sessionId);
    const applied = receipt?.last_applied;
    const coverage = receipt?.coverage;
    if (!applied || !coverage || receipt.last_not_applied ||
        !positive(applied.version) || typeof applied.compaction_id !== "string" || !applied.compaction_id ||
        !nonnegative(applied.range?.from) || !positive(applied.range?.to) || applied.range.from >= applied.range.to ||
        !positive(coverage.ordinal) || typeof coverage.end_mid !== "string" || !coverage.end_mid ||
        !current || JSON.stringify(current) !== JSON.stringify(receipt)) {
      return deferred("no-current-applied-receipt");
    }
    if (!Array.isArray(inputs?.messages) || !inputs.messages.length ||
        typeof inputs.model !== "string" || !inputs.model ||
        typeof inputs.envelope !== "string" || !inputs.envelope ||
        !positive(inputs.contextWindow) || !nonnegative(inputs.systemPromptTokens) ||
        !nonnegative(inputs.toolDefinitionTokens)) return deferred("host-envelope-unavailable");
    // The provider need not have finished, and its acknowledged message count
    // need not advance. MC rechecks the stored applied view, covered source,
    // request size and completed boundary/summary pair under its writer lease.
    return await adapter.advanceNativeMarker(sessionId, receipt, inputs);
  } catch {
    // A failed optional optimization must not prevent sending MC's returned messages.
    return deferred("native-marker-evidence-unavailable");
  }
}
