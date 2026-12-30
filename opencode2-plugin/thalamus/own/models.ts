// The models of a person's own OpenCode, with the sign-in that OpenCode uses for each of them
// now. The module asks for the list before it chooses a model for background work. Nothing
// here is a secret: no key, no token and no name of an account.
import type { Context } from "../host.ts";
import { addressOf } from "./address.ts";
import type { Address } from "./address.ts";

export type ModelsHost = {
  readonly model: Pick<Context["model"], "list" | "default">;
  readonly provider: Pick<Context["provider"], "list">;
  readonly integration: { readonly connection: Pick<Context["integration"]["connection"], "active"> };
};

export type SignIn = {
  provider: string;
  // What `name` is: OpenCode's id of one login, a variable of the environment, or only the
  // provider, when nothing says whose login it is. A new login gets a new id in the first
  // case only.
  names: "credential" | "environment" | "provider";
  name: string;
  kind: "oauth" | "key" | "external" | "none" | "unknown";
  address: Address;
};
export type AppModel = {
  provider: string; model: string; context: number; output: number; input?: number; efforts: string[];
  // What the app shows. A price of zero isn't a promise that the model costs nothing.
  price_per_million?: { input: number; output: number; cache_read: number };
};
export type AppModels = {
  // Whether the list is whole. OpenCode answers an empty one while its plugins still load.
  complete: boolean;
  default_model?: { provider: string; model: string };
  sign_ins: SignIn[];
  models: AppModel[];
};

type Listed = Awaited<ReturnType<ModelsHost["model"]["list"]>>["data"][number];
type Provider = Awaited<ReturnType<ModelsHost["provider"]["list"]>>["data"][number];

export async function listModels(ctx: ModelsHost): Promise<AppModels> {
  const [{ data: all }, { data: first }, { data: providers }] = await Promise.all([ctx.model.list(), ctx.model.default(), ctx.provider.list()]);
  const listed = all.filter(({ enabled, limit }) => enabled && limit.context > 0 && limit.output > 0);
  const byId = new Map(providers.map((provider) => [provider.id as string, provider]));
  const sign_ins: SignIn[] = [];
  for (const id of new Set(listed.map(({ providerID }) => providerID as string))) {
    sign_ins.push(await signIn(ctx, id, byId.get(id), listed.find(({ providerID }) => providerID === id)));
  }
  return {
    complete: listed.length > 0,
    ...(first && { default_model: { provider: first.providerID, model: first.id } }),
    sign_ins,
    models: listed.map(({ providerID, id, limit, variants, cost }) => {
      const price = cost[0];
      return {
        provider: providerID, model: id, context: limit.context, output: limit.output, efforts: variants.map((variant) => variant.id),
        ...(limit.input === undefined ? {} : { input: limit.input }),
        ...(price !== undefined && (price.input > 0 || price.output > 0)
          ? { price_per_million: { input: price.input, output: price.output, cache_read: price.cache.read } } : {}),
      };
    }),
  };
}

// The sign-in that a request to this model goes out with now, or `undefined` when OpenCode
// doesn't have the model any more.
export async function activeSignIn(ctx: ModelsHost, provider: string, model: string): Promise<SignIn | undefined> {
  const listed = (await ctx.model.list()).data.find(({ providerID, id, enabled }) => providerID === provider && id === model && enabled);
  if (listed === undefined) return undefined;
  const known = (await ctx.provider.list()).data.find(({ id }) => id === provider);
  return signIn(ctx, provider, known, listed);
}

async function signIn(ctx: ModelsHost, provider: string, known: Provider | undefined, model: Listed | undefined): Promise<SignIn> {
  const active = await ctx.integration.connection.active(known?.integrationID ?? provider);
  const address = addressOf(model?.settings?.baseURL ?? known?.settings?.baseURL);
  if (active?.type === "credential") return { provider, names: "credential", name: active.id, kind: active.method, address };
  if (active?.type === "env") return { provider, names: "environment", name: active.name, kind: "key", address };
  // No login: a key in the settings, or a server that asks for none.
  const key = model?.settings?.apiKey ?? known?.settings?.apiKey;
  return { provider, names: "provider", name: provider, kind: typeof key === "string" && key !== "" ? "key" : address === "internet" ? "unknown" : "none", address };
}
