type WireTier = "priority" | "ultrafast";
const choices = new Map<string, { model: string; tier: WireTier }>();

export function rememberChosenTier(session: string, model: string, choice: unknown) {
  const tier = choice === "fast" ? "priority" : choice === "ultrafast" ? "ultrafast" : undefined;
  if (tier) choices.set(session, { model, tier });
  else clearChosenTier(session);
}

export function clearChosenTier(session: string) {
  choices.delete(session);
}

const OPENAI_KEY = "openai-platform";
const CLAUDE_KEY = "anthropic-platform";

/** Whether an account of `provider` can take a chosen level: a ChatGPT sign-in or one of the two API keys. */
export const hasTiers = (provider: unknown) =>
  provider === "openai" || provider === OPENAI_KEY || provider === CLAUDE_KEY;

type Model = { api: string; id: string; provider?: string } | undefined;

const BETAS = "anthropic-beta";
const FAST_BETA = "fast-mode-2026-02-01";

function chosen(session: string, model: Model) {
  const selection = choices.get(session);
  return selection && selection.model === model?.id ? selection.tier : undefined;
}

// How the provider names the level: a ChatGPT sign-in and an OpenAI API key as `service_tier`, an
// Anthropic API key as `speed`, for Fast alone. A Claude subscription has no Fast.
function level(session: string, model: Model) {
  const tier = chosen(session, model);
  if (!tier || !model) return undefined;
  if (model.api === "openai-codex-responses") return { service_tier: tier };
  if (model.provider === OPENAI_KEY && model.api === "openai-responses") return { service_tier: tier };
  return isClaudeKey(model) && tier === "priority" ? { speed: "fast" } : undefined;
}

const isClaudeKey = (model: Model) => model?.provider === CLAUDE_KEY && model.api === "anthropic-messages";

// The auth stream asks routing before handing its payload to Pi. Modify only a request whose
// level was chosen; an unmodified hook result lets Pi send its original object unchanged.
export function tierPayload(session: string, model: Model, payload: unknown) {
  const sent = level(session, model);
  if (!sent || payload === null || typeof payload !== "object" || Array.isArray(payload)) return undefined;
  return { ...payload, ...sent };
}

/**
 * Anthropic takes `speed` only from a request that asks for the feature in this header. Pi fixes
 * a request's headers before the auth stream asks routing, so this goes by what the run asked
 * for. Without `speed`, when routing chose Standard after all, the header changes nothing.
 */
export function fastHeaders(model: Model, headers: Record<string, string | null>) {
  if (!isClaudeKey(model)) return;
  const name = Object.keys(headers).find((name) => name.toLowerCase() === BETAS) ?? BETAS;
  const betas = (headers[name] ?? "").split(",").map((beta) => beta.trim()).filter(Boolean);
  if (!betas.includes(FAST_BETA)) headers[name] = [...betas, FAST_BETA].join(",");
}
