import { pathToFileURL } from "node:url";
import { isAbsolute, basename } from "node:path";
import { failure, within } from "./transport.mjs";
import { bridgeTransport } from "./mc-relay.mjs";
import { createHostFacts } from "./mc-host-facts.mjs";
import { advanceMarker } from "./mc-marker.mjs";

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
  // Reject older adapters that cannot record host observations or validate native
  // cuts. MC 919bc986 host-runner/bridge-adapter.ts:162-187,270-279 adds these APIs;
  // host-runner/bridge-types.ts:26-36 keeps the constructor options unchanged.
  for (const method of ["run", "isFallbackAdmissible", "recordProviderUsage", "recordHostFact", "receipt", "advanceNativeMarker", "onOutcome", "dispose"]) {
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
export function magicContextLane(adapter, { now = () => performance.now(), openCodeClient, report } = {}) {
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
        // Hooks cannot attest every sent system/tool byte. MC's standalone tool
        // estimates even exclude array overhead (919bc986 tool-definition-tokens.ts:
        // 213-218; docs/integrations/host-runner.md:299-309). Do not treat them as
        // upper bounds: absent counts leave the marker unchanged, never underpriced.
        const marker = await advanceMarker(adapter, input.session, receipt, input.markerInputs);
        return { view, kind, lastFailure, marker };
      } finally {
        busy = false;
      }
    },
    // Evidence includes the exact sent messages, model and system/tool envelope.
    // A session's latest message.updated token counts alone cannot identify that request.
    recordProviderUsage: (sessionId, evidence) => adapter.recordProviderUsage(sessionId, evidence),
    dispose: async () => { await facts.drain(); await adapter.dispose?.(); },
  };
}
