// Pi's native compaction entry for a bridged session is written only through Magic Context's
// Pi marker owner (MC b058b08e packages/pi-plugin/src/bridge-marker-pi.ts:30-150), which this
// extension reaches through the adapter's `advanceNativeMarker` (bridge-adapter-pi.ts:274-284)
// and which appends through this extension's journal owner (journal.mjs). Magic Context
// rechecks every condition below under its writer lease; these checks keep the extension from
// asking at all when the request's evidence is incomplete.

const positive = (value) => Number.isSafeInteger(value) && value > 0;
const nonnegative = (value) => Number.isSafeInteger(value) && value >= 0;
const plain = (value) => value !== null && typeof value === "object" && !Array.isArray(value);

/**
 * A request's final system strings and every tool it sends: exact definitions in `tools`
 * and, in `unobserved_tools`, the sorted unique names of sent tools whose definition is not
 * countable, never named in both (MC b058b08e marker-envelope.ts:53-73).
 *
 * At b058b08e Magic Context's Pi adapter has no reading that bounds an unobserved tool: it
 * does not use the material of a `provider_response` fact (bridge-adapter-pi.ts:254-273) and
 * its `recordProviderUsage` derives no envelope reading (bridge-adapter-pi.ts:310-333), so
 * fallback admission refuses such material (fallback-admissibility.ts:226-244) and the marker
 * waits. The names are still sent exactly, so a later adapter can count them.
 */
export function completeMaterial(material) {
  if (!plain(material) || !Array.isArray(material.system) || !material.system.every((text) => typeof text === "string") ||
      !Array.isArray(material.tools) || !material.tools.every((tool) => plain(tool) &&
        typeof tool.name === "string" && tool.name && typeof tool.description === "string" && plain(tool.inputSchema))) return false;
  const names = material.unobserved_tools;
  if (!Array.isArray(names) || !names.every((name, index) => typeof name === "string" && name &&
      (index === 0 || names[index - 1] < name))) return false;
  const exact = new Set(material.tools.map((tool) => tool.name));
  return exact.size === material.tools.length && names.every((name) => !exact.has(name));
}

/**
 * Asks Magic Context to move Pi's native compaction boundary for the request `published`
 * describes. The marker waits (an outcome of kind `deferred`, with nothing asked) unless the
 * adapter's current receipt is that request's and records a durably applied view whose
 * coverage names the cut, and unless every fit input is present: the raw window, the model,
 * its usable context window and the request's complete material. `live` says whether the
 * request is still the one in flight; once it is not, nothing is asked. Never throws: a marker
 * that cannot move leaves the turn to be served.
 */
export async function advanceMarker(adapter, sessionId, published, inputs, live = () => true) {
  const deferred = (reason) => ({ kind: "deferred", reason });
  try {
    if (!live()) return deferred("request-already-ended");
    const receipt = adapter.receipt(sessionId);
    const applied = receipt?.last_applied;
    const coverage = receipt?.coverage;
    if (!receipt || receipt.request_id !== published?.request_id || receipt.lineage_id !== published?.lineage_id ||
        !applied || !coverage || receipt.last_not_applied ||
        !positive(applied.version) || typeof applied.compaction_id !== "string" || !applied.compaction_id ||
        !nonnegative(applied.range?.from) || !positive(applied.range?.to) || applied.range.from >= applied.range.to ||
        !positive(coverage.ordinal) || typeof coverage.end_mid !== "string" || !coverage.end_mid) {
      return deferred("no-current-applied-receipt");
    }
    if (!Array.isArray(inputs?.messages) || !inputs.messages.length ||
        typeof inputs.model !== "string" || !inputs.model || typeof inputs.envelope !== "string" || !inputs.envelope ||
        !positive(inputs.contextWindow) || !completeMaterial(inputs.material)) {
      return deferred("host-envelope-unavailable");
    }
    // The current receipt, not the one the pass returned: the provider's clean completion may
    // already have been recorded, and Magic Context compares the receipt it holds. Nothing
    // between the `live` check above and this call yields, and Magic Context's Pi marker owner
    // appends synchronously, so no other Pi event runs in between.
    return await adapter.advanceNativeMarker(sessionId, receipt, inputs);
  } catch {
    return deferred("native-marker-evidence-unavailable");
  }
}
