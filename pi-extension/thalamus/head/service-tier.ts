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

// The auth stream asks routing before handing its payload to Pi. Modify only a chosen
// ChatGPT tier; an unmodified hook result lets Pi send its original object unchanged.
export function tierPayload(session: string, model: { api: string; id: string } | undefined, payload: unknown) {
  const selection = choices.get(session);
  if (!selection || model?.api !== "openai-codex-responses" || selection.model !== model.id
      || payload === null || typeof payload !== "object" || Array.isArray(payload)) return undefined;
  return { ...payload, service_tier: selection.tier };
}
