import { readFileSync } from "node:fs";
import { join } from "node:path";
import type { AnyHook, ExtensionAPI, ExtensionContext } from "./host.ts";
import type { LaunchSettings } from "./launch.ts";

export const LIFECYCLE_PROTOCOL = "thalamus-pi-lifecycle/v1";
export const LIFECYCLE_VERSION = "1";

// The settings that must hold for a lifecycle-only launch, in Pi's effective settings or
// its global settings file.
export type SafetySettings = {
  compaction?: { enabled?: boolean };
  retry?: { enabled?: boolean };
  cacheWarming?: unknown;
  steeringMode?: unknown;
};

export function safeSettings(value: SafetySettings | null | undefined) {
  return value?.compaction?.enabled === false && value?.retry?.enabled === false
    && value?.cacheWarming === "off" && value?.steeringMode === "all";
}

// Lifecycle-only mode proves the extension loaded and Pi's settings are safe, and never
// lets a model turn run. It is separate from the bridge mode, so that mode's admission
// reply can't switch on runner features that aren't built yet.
export function registerLifecycle(pi: ExtensionAPI, settings: LaunchSettings, {
  readGlobal = () => JSON.parse(readFileSync(join(settings.lifecycle!.agentDir, "settings.json"), "utf8")) as SafetySettings,
}: { readGlobal?: () => SafetySettings } = {}) {
  function snapshot(ctx: ExtensionContext) {
    const effective = pi.getSettings();
    const global = readGlobal();
    if (ctx.isProjectTrusted() !== false || !safeSettings(effective) || !safeSettings(global)) {
      throw new Error("settings_drift");
    }
    // Both settings passed `safeSettings`, so each names its compaction and retry.
    const managed = (value: SafetySettings) => ({ compaction: { enabled: value.compaction!.enabled },
      retry: { enabled: value.retry!.enabled }, cacheWarming: value.cacheWarming, steeringMode: value.steeringMode });
    return { effective_settings: managed(effective), global_settings: managed(global), project_trusted: false };
  }

  pi.on("session_start", (_event, ctx) => {
    try {
      const assertion = snapshot(ctx);
      ctx.ui.notify(JSON.stringify({
        type: "thalamus_lifecycle", protocol: LIFECYCLE_PROTOCOL, version: LIFECYCLE_VERSION,
        pi_version: settings.version, generation: settings.lifecycle!.generation,
        session_id: ctx.sessionManager.getSessionId(),
        capabilities: { settings_assertion: true, no_turns: true, token_fd_closed: true },
        ...assertion,
      }), "info");
    } catch {
      ctx.abort();
      ctx.ui.notify(JSON.stringify({
        type: "thalamus_lifecycle", protocol: LIFECYCLE_PROTOCOL, version: LIFECYCLE_VERSION,
        pi_version: settings.version, generation: settings.lifecycle!.generation,
        session_id: ctx.sessionManager.getSessionId(), failure: "settings_drift",
      }), "error");
    }
  });

  for (const hook of ["before_agent_start", "context_with_system", "before_provider_request"]) {
    (pi.on as AnyHook)(hook, (_event, ctx) => {
      try { snapshot(ctx); } catch { /* The denial below also handles failed settings reads. */ }
      // Pi catches hook exceptions and continues; an explicit abort is the fence.
      ctx.abort();
    });
  }
  pi.on("tool_call", (_event, ctx) => {
    ctx.abort();
    return { block: true, reason: "managed_turns_disabled", terminate: true };
  });
  // Pi's cache warmer and its own compaction call the model without passing through the
  // provider hook above, so they're vetoed directly.
  pi.on("cache_warming_decision", () => ({ action: "stop" }));
  pi.on("session_before_compact", () => ({ cancel: true }));
  for (const hook of ["session_before_switch", "session_before_fork", "session_before_tree"]) {
    (pi.on as AnyHook)(hook, () => ({ cancel: true }));
  }
}
