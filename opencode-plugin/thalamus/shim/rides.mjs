import { createHash, randomUUID } from "node:crypto";
import { canonical } from "./digest.mjs";
import { shimExchange, WINDOW_PROTOCOL_VERSION } from "./transport.mjs";

const FIVE_MINUTES = 5 * 60_000;
export const RIDE_DEADLINE_MS = 10_000;

export const requestModel = (info) => {
  const model = info?.model ?? info;
  return typeof model?.providerID === "string" && typeof model?.modelID === "string"
    ? `${model.providerID}/${model.modelID}` : undefined;
};

// The host's ephemeral markers omit ttl, which Anthropic defines as five minutes.
// Explicit provider options replace those markers, including the one-hour option.
export function chatParamsLifetime(input, output) {
  const model = input?.model;
  const key = typeof model?.providerID === "string" && typeof model?.id === "string"
    ? `${model.providerID}/${model.id}` : undefined;
  if (!key) return null;
  const control = output?.options?.cacheControl;
  const api = model.api;
  const automatic = control !== undefined && ["@ai-sdk/anthropic", "@ai-sdk/google-vertex/anthropic"].includes(api?.npm);
  if (automatic && control?.type === "ephemeral") {
    if (control.ttl === "1h") return { model: key, ms: 60 * 60_000 };
    if (control.ttl === undefined || control.ttl === "5m") return { model: key, ms: FIVE_MINUTES };
    return null;
  }
  const markers = model.providerID === "anthropic" || model.providerID === "google-vertex-anthropic" ||
    api?.id?.includes("anthropic") || api?.id?.includes("claude") || model.id.includes("claude") ||
    model.id.includes("anthropic") || api?.npm === "@ai-sdk/anthropic" || api?.npm === "@ai-sdk/alibaba";
  return !automatic && api?.npm !== "@ai-sdk/gateway" && markers ? { model: key, ms: FIVE_MINUTES } : null;
}

export function surfaceDigest(surface) {
  return createHash("sha256").update(canonical({ tools: surface.tools, system_digest: surface.system_digest })).digest("hex");
}

const ttlEntry = (value) => value && typeof value.model === "string" && typeof value.configured === "boolean" &&
  (value.ms === null || (Number.isSafeInteger(value.ms) && value.ms > 0)) ? value : null;

// Only control data enters the cause check. It neither holds nor inspects the
// transcript, so a large tool result cannot add work to cache-rebuild detection.
export function createRides({ now = () => performance.now(), cost, deadlineMs = RIDE_DEADLINE_MS,
  ride = async (settings, sessionID, fields, deadline) => {
    const request = { protocol_version: WINDOW_PROTOCOL_VERSION, request_id: randomUUID(), session_id: sessionID, ...fields };
    return shimExchange(settings, "/bridge/v4/shim/ride", request, JSON.stringify(request), deadline, now);
  } } = {}) {
  const sessions = new Map();
  const stateOf = (id) => {
    if (!sessions.has(id)) sessions.set(id, {});
    return sessions.get(id);
  };
  const budget = Math.min(RIDE_DEADLINE_MS, Math.max(1, deadlineMs));
  function observe(id, change) {
    const state = stateOf(id);
    if (change.surface) state.surface = surfaceDigest(change.surface);
    // The owner's plan change was applied by restarting this host, so this process
    // never saw the surface it replaced: its first request rides `surface_change`.
    // The module clears the flag once that ride reaches it.
    if (change.surface_changed === true) state.lastSurface = "";
    const ttl = ttlEntry(change.cache_ttl ?? change.view?.cache_ttl);
    if (ttl) {
      if (ttl.model === state.model) state.providerTtl = ttl;
      else {
        state.pendingTtls ??= new Map();
        state.pendingTtls.set(ttl.model, ttl);
      }
    }
  }
  return {
    observe,
    params(input, output) {
      const state = stateOf(input.sessionID);
      state.observedTtl = chatParamsLifetime(input, output);
    },
    async before({ settings, sessionID, model, push }) {
      if (!model) return;
      const state = stateOf(sessionID);
      const changedModel = state.model !== undefined && state.model !== model;
      if (state.pendingTtls?.has(model)) state.providerTtl = state.pendingTtls.get(model);
      state.pendingTtls?.clear();
      // Discard the previous model even if this model's ride never answers.
      if (state.providerTtl?.model !== model) state.providerTtl = null;
      if (state.observedTtl?.model !== model) state.observedTtl = null;
      const provider = state.providerTtl;
      const lifetime = provider?.configured ? provider : state.observedTtl ?? provider;
      const expired = lifetime?.ms != null && state.lastRequest !== undefined && now() - state.lastRequest >= lifetime.ms;
      const cause = changedModel ? "model_change" :
        state.lastSurface !== undefined && state.surface !== state.lastSurface ? "surface_change" :
        expired ? "ttl_expired" : null;
      state.model = model;
      state.lastSurface = state.surface;
      if (cause) {
        const deadline = now() + budget;
        let timer;
        try {
          cost?.awaitedInHook?.increment();
          const reply = await Promise.race([
            ride(settings, sessionID, { cause, model, surface_digest: state.surface ?? null,
              sent_ttl_ms: lifetime?.ms ?? null, deadline_ms: budget }, deadline),
            new Promise((resolve) => { timer = setTimeout(() => resolve(null), budget); }),
          ]);
          if (reply && now() < deadline) {
            observe(sessionID, reply);
            if (reply.view) push({ view: reply.view });
          }
        } catch {
          // A rebuild is an opportunity, not a prerequisite for sending the view
          // already accepted by the runner. Outages must not refuse this request.
        } finally { clearTimeout(timer); }
      }
      state.lastRequest = now();
    },
    forget(id) { sessions.delete(id); },
  };
}
