import { pathToFileURL } from "node:url";
import { isAbsolute } from "node:path";
import { failure, within } from "./transport.mjs";

export const ORDINARY_STEP_MS = 5_000;
export const REBUILD_STEP_MS = 30_000;

// The pinned @cortexkit/opencode-magic-context adapter lacks fallback and usage
// methods. Refuse readiness instead of serving its unchecked recovery view or
// creating a separate provider client with different identity and storage rules.
export async function loadPinnedAdapter(binding) {
  if (!isAbsolute(binding.host_runner)) throw failure("magic_context_invalid_path");
  const mc = await import(pathToFileURL(binding.host_runner).href);
  if (typeof mc.loadOpenCodeProviderAdapter !== "function") {
    throw failure("magic_context_invalid_export");
  }
  throw failure("magic_context_adapter_seams_unavailable");
}

/**
 * Magic Context's adapter owns positions, durable frozen outcomes and request attribution.
 * run(input) resolves to the committed view; isFallbackAdmissible(input) returns
 * to {admissible:true, view} or {admissible:false, reason}. recordProviderUsage
 * accepts evidence attributed to the exact sent request, not latest session usage.
 * An adapter may await onOutcome(messageId, subject, outcome) after its commit;
 * that callback observes the outcome and is not a second persistence authority.
 */
export function magicContextLane(adapter, { now = () => performance.now() } = {}) {
  for (const method of ["run", "isFallbackAdmissible", "recordProviderUsage"]) {
    if (typeof adapter?.[method] !== "function") throw failure("magic_context_invalid_adapter");
  }
  let busy = false;
  return {
    async transform(input) {
      if (busy) throw failure("magic_context_step_in_flight");
      busy = true;
      const controller = new AbortController();
      const budget = input.kind === "ordinary" ? ORDINARY_STEP_MS : REBUILD_STEP_MS;
      try {
        let view;
        let lastFailure = null;
        try {
          view = await within(Promise.resolve().then(() => adapter.run({ ...input, signal: controller.signal })), now() + budget, now);
        } catch {
          controller.abort();
          lastFailure = "magic_context_step_failed";
          const fallback = adapter.isFallbackAdmissible(input);
          if (fallback?.admissible !== true) throw failure("magic_context_fallback_refused");
          view = fallback.view;
        }
        if (!Array.isArray(view) || !view.length) throw failure("magic_context_invalid_view");
        return { view, lastFailure };
      } finally {
        controller.abort();
        busy = false;
      }
    },
    // Evidence includes the exact sent messages, model and system/tool envelope.
    // A session's latest message.updated token counts alone cannot identify that request.
    recordProviderUsage: (evidence) => adapter.recordProviderUsage(evidence),
  };
}
