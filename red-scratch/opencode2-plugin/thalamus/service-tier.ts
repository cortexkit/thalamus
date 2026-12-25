import type {
  SessionHttpRequest, SessionWebSocketHandshake, SessionWebSocketSend,
} from "@opencode/plugin/promise/session";

type WireTier = "priority" | "ultrafast";
const CHOSEN = Symbol.for("thalamus.opencode2.service-tier");
const shared = globalThis as { [CHOSEN]?: Map<string, { model: string; tier: WireTier }> };
const choices = () => shared[CHOSEN] ??= new Map();

// Account hooks are registered before the Thalamus bridge. Keep their reply for the
// transport hooks, including retries that keep the same account without asking again.
export function rememberChosenTier(session: string, model: string, choice: unknown) {
  const tier = choice === "fast" ? "priority" : choice === "ultrafast" ? "ultrafast" : undefined;
  if (tier) choices().set(session, { model, tier });
  else clearChosenTier(session);
}

export function clearChosenTier(session: string) {
  shared[CHOSEN]?.delete(session);
}

function chosen(event: SessionHttpRequest | SessionWebSocketHandshake | SessionWebSocketSend) {
  const selection = shared[CHOSEN]?.get(event.sessionID);
  return event.kind === "primary" && event.model.providerID === "openai" && selection?.model === event.model.id
    ? selection.tier : undefined;
}

const HINT = "x-codex-routing-hint";
const hint = (model: string, tier: WireTier) => `model=${model};tier=${tier}`;

export async function tierHttp(event: SessionHttpRequest) {
  const tier = chosen(event);
  if (!tier || event.request.method !== "POST") return;
  const body = await event.request.clone().json() as Record<string, unknown>;
  const headers = new Headers(event.request.headers);
  headers.set(HINT, hint(typeof body.model === "string" ? body.model : event.model.id, tier));
  headers.delete("content-length");
  event.request = new Request(event.request, { headers, body: JSON.stringify({ ...body, service_tier: tier }) });
}

export function tierHandshake(event: SessionWebSocketHandshake) {
  const tier = chosen(event);
  if (tier) event.headers[HINT] = hint(event.model.id, tier);
}

export function tierFrame(event: SessionWebSocketSend) {
  const tier = chosen(event);
  if (!tier) return;
  const frame = JSON.parse(event.frame);
  if (frame?.type === "response.create") event.frame = JSON.stringify({ ...frame, service_tier: tier });
}
