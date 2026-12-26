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
  return event.kind === "primary" && selection?.model === event.model.id ? selection.tier : undefined;
}

// The providers whose requests take the level as `service_tier`: a ChatGPT sign-in, which also
// wants it in a header, and an OpenAI API key.
const CHATGPT = "openai";
const OPENAI = [CHATGPT, "openai-platform"];
const HINT = "x-codex-routing-hint";
const hint = (model: string, tier: WireTier) => `model=${model};tier=${tier}`;

// An Anthropic API key names the speed itself and asks for the feature in a header. A Claude
// subscription has no Fast.
const ANTHROPIC = "anthropic-platform";
const BETAS = "anthropic-beta";
const FAST_BETA = "fast-mode-2026-02-01";

/** Whether an account of `provider` can take a chosen level. */
export const hasTiers = (provider: unknown) =>
  provider === ANTHROPIC || OPENAI.some((name) => name === provider);

export async function tierHttp(event: SessionHttpRequest) {
  const tier = chosen(event);
  if (!tier || event.request.method !== "POST") return;
  const provider = event.model.providerID;
  const fastClaude = provider === ANTHROPIC && tier === "priority";
  if (!fastClaude && !OPENAI.includes(provider)) return;
  const body = await event.request.clone().json() as Record<string, unknown>;
  const headers = new Headers(event.request.headers);
  if (fastClaude) {
    const betas = (headers.get(BETAS) ?? "").split(",").map((beta) => beta.trim()).filter(Boolean);
    if (!betas.includes(FAST_BETA)) headers.set(BETAS, [...betas, FAST_BETA].join(","));
  } else if (provider === CHATGPT) {
    headers.set(HINT, hint(typeof body.model === "string" ? body.model : event.model.id, tier));
  }
  headers.delete("content-length");
  const level = fastClaude ? { speed: "fast" } : { service_tier: tier };
  event.request = new Request(event.request, { headers, body: JSON.stringify({ ...body, ...level }) });
}

export function tierHandshake(event: SessionWebSocketHandshake) {
  const tier = chosen(event);
  if (tier && event.model.providerID === CHATGPT) event.headers[HINT] = hint(event.model.id, tier);
}

export function tierFrame(event: SessionWebSocketSend) {
  const tier = chosen(event);
  if (!tier || !OPENAI.includes(event.model.providerID)) return;
  const frame = JSON.parse(event.frame);
  if (frame?.type === "response.create") event.frame = JSON.stringify({ ...frame, service_tier: tier });
}
