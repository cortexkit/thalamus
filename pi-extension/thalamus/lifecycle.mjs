import { readFileSync } from "node:fs";
import { join } from "node:path";

export const LIFECYCLE_PROTOCOL = "thalamus-pi-lifecycle/v1";
export const LIFECYCLE_VERSION = "1";

export function safeSettings(value) {
  return value?.compaction?.enabled === false && value?.retry?.enabled === false
    && value?.cacheWarming === "off" && value?.steeringMode === "all";
}

// This lifecycle-only lane cannot authorize a model turn. Keeping it separate from the
// legacy bridge prevents an old HTTP admission reply from enabling incomplete runner support.
export function registerLifecycle(pi, settings, {
  readGlobal = () => JSON.parse(readFileSync(join(settings.lifecycle.agentDir, "settings.json"), "utf8")),
} = {}) {
  function snapshot(ctx) {
    const effective = pi.getSettings();
    const global = readGlobal();
    if (ctx.isProjectTrusted() !== false || !safeSettings(effective) || !safeSettings(global)) {
      throw new Error("settings_drift");
    }
    const managed = (value) => ({ compaction: { enabled: value.compaction.enabled },
      retry: { enabled: value.retry.enabled }, cacheWarming: value.cacheWarming, steeringMode: value.steeringMode });
    return { effective_settings: managed(effective), global_settings: managed(global), project_trusted: false };
  }

  pi.on("session_start", (_event, ctx) => {
    try {
      const assertion = snapshot(ctx);
      ctx.ui.notify(JSON.stringify({
        type: "thalamus_lifecycle", protocol: LIFECYCLE_PROTOCOL, version: LIFECYCLE_VERSION,
        pi_version: settings.version, generation: settings.lifecycle.generation,
        session_id: ctx.sessionManager.getSessionId(),
        capabilities: { settings_assertion: true, no_turns: true, token_fd_closed: true },
        ...assertion,
      }), "info");
    } catch {
      ctx.abort();
      ctx.ui.notify(JSON.stringify({
        type: "thalamus_lifecycle", protocol: LIFECYCLE_PROTOCOL, version: LIFECYCLE_VERSION,
        pi_version: settings.version, generation: settings.lifecycle.generation,
        session_id: ctx.sessionManager.getSessionId(), failure: "settings_drift",
      }), "error");
    }
  });

  for (const hook of ["before_agent_start", "context_with_system", "before_provider_request"]) {
    pi.on(hook, (_event, ctx) => {
      try { snapshot(ctx); } catch { /* The denial below also handles failed settings reads. */ }
      // Pi catches hook exceptions and continues; an explicit abort is the fence.
      ctx.abort();
    });
  }
  pi.on("tool_call", (_event, ctx) => {
    ctx.abort();
    return { block: true, reason: "managed_turns_disabled", terminate: true };
  });
  // Auxiliary paths do not all pass through the agent's provider hook.
  pi.on("cache_warming_decision", () => ({ action: "stop" }));
  pi.on("session_before_compact", () => ({ cancel: true }));
  for (const hook of ["session_before_switch", "session_before_fork", "session_before_tree"]) {
    pi.on(hook, () => ({ cancel: true }));
  }
}
