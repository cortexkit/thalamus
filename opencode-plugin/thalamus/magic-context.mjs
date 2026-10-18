import { pathToFileURL } from "node:url";
import { isAbsolute, basename } from "node:path";
import { failure, within } from "./transport.mjs";
import { bridgeTransport } from "./mc-relay.mjs";
import { createHostFacts } from "./mc-host-facts.mjs";
import { advanceMarker, MC_CONSUMES_UNOBSERVED_TOOLS } from "./mc-marker.mjs";

export const STEP_WATCHDOG_MS = 30_000;

export function mcFailureCode(error, otherwise = "magic_context_step_failed") {
  return typeof error?.code === "string" && /^[A-Za-z0-9_-]{1,96}$/.test(error.code) ? error.code : otherwise;
}

// Only Magic Context's public constructor may initialize its store; private
// storage imports would bypass its schema validation.
export async function loadPinnedAdapter(binding, { openCodeClient, settings } = {}) {
  for (const path of [binding.host_runner, binding.project_root, binding.storage_dir, binding.config_path, binding.subc?.connection_file]) {
    if (typeof path !== "string" || !isAbsolute(path)) throw failure("magic_context_invalid_path");
  }
  if (!["host-runner.js", "host-runner.mjs"].includes(basename(binding.host_runner))) throw failure("magic_context_invalid_export");
  const mc = await import(pathToFileURL(binding.host_runner).href);
  if (typeof mc.createBridgeAdapter !== "function") throw failure("magic_context_adapter_seams_unavailable");
  const adapter = await mc.createBridgeAdapter({
    openCodeClient,
    projectRoot: binding.project_root,
    connectionFile: binding.subc.connection_file,
    storageDir: binding.storage_dir,
    transport: bridgeTransport(settings, binding),
    configPath: binding.config_path,
  });
  // MC's public bridge adapter at f76234b8 must support observations, native
  // markers and session deletion before disposal. Reject any missing method.
  for (const method of ["run", "isFallbackAdmissible", "recordProviderUsage", "recordHostFact", "receipt", "advanceNativeMarker", "onOutcome", "onSessionDeleted", "dispose"]) {
    if (typeof adapter?.[method] !== "function") {
      await adapter?.dispose?.();
      throw failure("magic_context_invalid_adapter");
    }
  }
  return adapter;
}

/**
 * Magic Context's adapter owns positions, durable frozen outcomes and request attribution.
 * run({sessionId, messages, kind:"model"}) resolves to {messages, kind} after commit. The fallback
 * and usage methods take the session ID separately; isFallbackAdmissible returns
 * {admissible:true, view} or {admissible:false, reason}. recordProviderUsage
 * accepts evidence attributed to the exact sent request, not latest session usage.
 * onOutcome notifications follow commit/publication without being awaited by run;
 * Magic Context drains them on dispose, and they never authorize publication.
 */
export function magicContextLane(adapter, { now = () => performance.now(), openCodeClient, report, consumesUnobservedTools = MC_CONSUMES_UNOBSERVED_TOOLS } = {}) {
  for (const method of ["run", "isFallbackAdmissible", "recordProviderUsage"]) {
    if (typeof adapter?.[method] !== "function") throw failure("magic_context_invalid_adapter");
  }
  let busy = false;
  const facts = createHostFacts(adapter, { client: openCodeClient, report });
  return {
    facts,
    async transform(input) {
      if (busy) throw failure("magic_context_step_in_flight");
      busy = true;
      const budget = STEP_WATCHDOG_MS;
      try {
        await facts.drain();
        let view;
        let receipt;
        let kind = "unknown";
        let lastFailure = null;
        try {
          const result = await within(Promise.resolve().then(() => adapter.run({ sessionId: input.session, messages: input.messages, kind: "model" })), now() + budget, now);
          if (!Array.isArray(result?.messages) || !result.messages.length || typeof result.kind !== "string" || !/^[a-z_]{1,32}$/.test(result.kind)) throw failure("magic_context_invalid_view");
          view = result.messages;
          receipt = result.receipt;
          facts.published(receipt);
          kind = result.kind;
        } catch (error) {
          if (typeof error?.kind === "string" && /^[a-z_]{1,32}$/.test(error.kind)) kind = error.kind;
          lastFailure = mcFailureCode(error);
          // An explicit MC fail-closed refusal cannot authorize a second-chance provider send.
          if (error?.code === "EMERGENCY_FAIL_CLOSED" || error?.source === "relay") throw error;
          const fallback = adapter.isFallbackAdmissible(input.session, input.fallback ?? { messages: input.messages });
          if (fallback?.admissible !== true) {
            const refused = failure("magic_context_fallback_refused");
            refused.lastFailure = lastFailure;
            refused.kind = kind;
            throw refused;
          }
          view = fallback.view;
        }
        if (!Array.isArray(view) || !view.length) throw failure("magic_context_invalid_view");
        return { view, kind, lastFailure };
      } finally {
        busy = false;
      }
    },
    /**
     * Called from `chat.params`, after this request's view is published and its
     * system strings are final. `inputs.material` is omitted when any part of
     * the request's system/tool material was not observable, so the marker
     * defers. The provider_response fact for the same request carries the same
     * material, letting MC match its usage to this exact envelope.
     */
    async advance(sessionId, inputs) {
      let outcome = { kind: "deferred", reason: "native-marker-evidence-unavailable" };
      await facts.request(inputs?.material, async (receipt) => {
        outcome = await advanceMarker(adapter, sessionId, receipt, inputs, consumesUnobservedTools);
      });
      return outcome;
    },
    // Evidence includes the exact sent messages, model and system/tool envelope.
    // A session's latest message.updated token counts alone cannot identify that request.
    recordProviderUsage: (sessionId, evidence) => adapter.recordProviderUsage(sessionId, evidence),
    async onSessionDeleted(sessionId) {
      await facts.drain();
      await adapter.onSessionDeleted(sessionId);
    },
    dispose: async () => { await facts.drain(); await adapter.dispose?.(); },
  };
}
