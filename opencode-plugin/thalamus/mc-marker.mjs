// Magic Context (MC) proves its replacement covers source history and fits the next
// request, then writes OpenCode's compaction boundary; this plugin never writes its database.
// Public contract at MC 46688430: host-runner/bridge-types.ts:122-128 (marker inputs),
// marker-envelope.ts:47-57 (material) and host-runner/bridge-adapter.ts:312-327, where
// MC counts the material itself and defers when it is absent or unusable.
export const MAGIC_CONTEXT_REV = "46688430740a04ab30cbc33b0edc83d448fd53bb";
// Whether the pinned MC counts `material.unobserved_tools`. At 46688430,
// boundMarkerEnvelope (marker-envelope.ts:74-120) prices only `system` and
// `tools` and ignores other keys, so it would price a request without its
// unobserved tools and could admit a cut that does not fit. While this is
// false, a request with any unobserved tool omits its material and the marker
// defers. Set it to true only together with a repin to an MC revision whose
// boundMarkerEnvelope consumes `unobserved_tools`.
export const MC_CONSUMES_UNOBSERVED_TOOLS = false;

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
