import { createRides as createNeutralRides } from "./neutral/rides.mjs";
export { surfaceDigest, RIDE_DEADLINE_MS } from "./neutral/rides.mjs";

const FIVE_MINUTES = 5 * 60_000;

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

export function createRides(options = {}) {
  const rides = createNeutralRides({ ...options, ttlSource: chatParamsLifetime });
  return { ...rides, params(input, output) { rides.params(input.sessionID, input, output); } };
}
