// The models of a person's own Pi, with the sign-in that Pi uses for each of them now. The
// module asks for the list before it chooses a model for background work. Nothing here is a
// secret: no key, no token and no name of an account.
import type { ExtensionContext, PiModel, PiSettings } from "../host.ts";
import { addressOf } from "./address.ts";
import type { Address } from "./address.ts";

type Models = ExtensionContext["modelRegistry"];
export type Registry = Pick<Models, "getAvailable" | "isUsingOAuth" | "getProviderAuthStatus" | "streamSimple">
  // Newer than the oldest Pi that this extension runs in.
  & Partial<Pick<Models, "getAvailableOfType">>;

export type SignIn = {
  provider: string;
  // Pi has one place for a provider's sign-in and doesn't say whose it is.
  names: "provider";
  name: string;
  kind: "oauth" | "key" | "external" | "none" | "unknown";
  address: Address;
};
export type AppModel = {
  provider: string; model: string; context: number; output: number; input?: number; efforts: string[];
  // What the app shows. A price of zero isn't a promise that the model costs nothing.
  price_per_million?: { input: number; output: number; cache_read: number };
};
export type AppModels = { complete: boolean; default_model?: { provider: string; model: string }; sign_ins: SignIn[]; models: AppModel[] };

const EFFORTS = ["minimal", "low", "medium", "high", "xhigh", "max"] as const;

// The models whose provider has a working sign-in. Pi's own quick list can still lack the
// providers of its extensions when Pi has just started.
export async function usable(registry: Registry): Promise<readonly PiModel[]> {
  return registry.getAvailableOfType === undefined ? registry.getAvailable() : registry.getAvailableOfType("chat");
}

export async function listModels(registry: Registry, settings: Pick<PiSettings, "defaultProvider" | "defaultModel">): Promise<AppModels> {
  const listed = (await usable(registry)).filter(({ contextWindow, maxTokens }) => contextWindow > 0 && maxTokens > 0);
  const first = new Map(listed.map((model) => [model.provider as string, model]));
  const { defaultProvider: provider, defaultModel: model } = settings;
  return {
    // Pi has read its settings and its extensions before it runs any of them.
    complete: registry.getAvailableOfType !== undefined || listed.length > 0,
    ...(provider !== undefined && model !== undefined && { default_model: { provider, model } }),
    sign_ins: [...first.values()].map((one) => signInOf(registry, one)),
    models: listed.map((one) => ({
      provider: one.provider, model: one.id, context: one.contextWindow, output: one.maxTokens, efforts: effortsOf(one),
      ...(one.cost.input > 0 || one.cost.output > 0 ? { price_per_million: { input: one.cost.input, output: one.cost.output, cache_read: one.cost.cacheRead } } : {}),
    })),
  };
}

// The efforts that a request can ask for, as Pi's own picker offers them
// (`getSupportedThinkingLevels` in pi-ai), without "off".
export function effortsOf({ reasoning, thinkingLevelMap }: Pick<PiModel, "reasoning" | "thinkingLevelMap">): string[] {
  if (!reasoning) return [];
  return EFFORTS.filter((effort) => {
    const mapped = thinkingLevelMap?.[effort];
    return mapped !== null && (mapped !== undefined || (effort !== "xhigh" && effort !== "max"));
  });
}

export function signInOf(registry: Registry, model: PiModel): SignIn {
  const address = addressOf(model.baseUrl);
  const kind = registry.isUsingOAuth(model) ? "oauth" : registry.getProviderAuthStatus(model.provider).configured ? "key" : address === "internet" ? "unknown" : "none";
  return { provider: model.provider, names: "provider", name: model.provider, kind, address };
}
