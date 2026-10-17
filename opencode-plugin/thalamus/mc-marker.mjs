// Magic Context (MC) proves its replacement covers source history and fits the next
// request, then writes OpenCode's compaction boundary; this plugin never writes its database.
// Public contract at MC b058b08e: host-runner/bridge-types.ts:124-131 (marker inputs),
// marker-envelope.ts:59-72 (material) and host-runner/bridge-adapter.ts:312-325, where
// MC counts the material itself and defers when it is absent or unusable.
export const MAGIC_CONTEXT_REV = "b058b08e38099ff80c4076309d3ee5c50407be37";
// Whether the pinned MC counts `material.unobserved_tools`. At b058b08e,
// boundMarkerEnvelope (marker-envelope.ts:181-213) still prices only `system`
// and visible `tools`, but the marker no longer relies on it alone for unobserved
// tools: advanceNativeMarker (host-runner/bridge-adapter.ts:315-325) defers unless
// qualifyingMarkerEnvelopeUpper (marker-envelope.ts:316-339) finds an upper bound
// from the provider usage of an earlier successful request that had the same model,
// the same sorted names of every sent tool (visible and unobserved,
// marker-envelope.ts:141-155), the same system strings and the same visible tool
// definitions. Fallback admission uses the larger of that usage bound and the
// visible count (host-runner/fallback-admissibility.ts:226-244). Turning this off
// again makes a request with any unobserved tool omit its material, so its marker
// defers.
export const MC_CONSUMES_UNOBSERVED_TOOLS = true;

const positive = (value) => Number.isSafeInteger(value) && value > 0;
const nonnegative = (value) => Number.isSafeInteger(value) && value >= 0;
const plain = (value) => value !== null && typeof value === "object" && !Array.isArray(value);

/**
 * A request's final system strings and every tool it carries: exact
 * definitions in `tools`, and in `unobserved_tools` the sorted, unique names
 * of tools whose sent definition is not observable, never named in both.
 */
export function completeMaterial(material, consumesUnobserved = MC_CONSUMES_UNOBSERVED_TOOLS) {
  if (!plain(material) || !Array.isArray(material.system) || !material.system.every((text) => typeof text === "string") ||
      !Array.isArray(material.tools) || !material.tools.every((tool) => plain(tool) &&
        typeof tool.name === "string" && tool.name && typeof tool.description === "string" && plain(tool.inputSchema))) return false;
  const names = material.unobserved_tools;
  if (!Array.isArray(names) || !names.every((name, index) => typeof name === "string" && name &&
      (index === 0 || names[index - 1] < name))) return false;
  if (names.length && !consumesUnobserved) return false;
  const exact = new Set(material.tools.map((tool) => tool.name));
  return exact.size === material.tools.length && names.every((name) => !exact.has(name));
}

export async function advanceMarker(adapter, sessionId, receipt, inputs, consumesUnobserved = MC_CONSUMES_UNOBSERVED_TOOLS) {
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
    // Absent material means the request's system strings or some tool schema
    // were not observable; MC must not price the cut from a partial envelope.
    if (!Array.isArray(inputs?.messages) || !inputs.messages.length ||
        typeof inputs.model !== "string" || !inputs.model ||
        !positive(inputs.contextWindow) || !completeMaterial(inputs.material, consumesUnobserved)) return deferred("host-envelope-unavailable");
    // The provider need not have finished, and its acknowledged message count
    // need not advance. MC rechecks the stored applied view, covered source,
    // request size and completed boundary/summary pair under its writer lease.
    return await adapter.advanceNativeMarker(sessionId, receipt, inputs);
  } catch {
    // A failed optional optimization must not prevent sending MC's returned messages.
    return deferred("native-marker-evidence-unavailable");
  }
}
