// Keeps the model list of a running Pi fresh, so that a model released after this Pi is
// offered without a restart and without a newer Pi.
//
// Pi can read each provider's models from pi.dev, with the wiring each one needs, and keeps
// them in `models-store.json` in its agent folder, which every later Pi with that folder
// reads. The module starts every Pi with `--offline`, so Pi never looks on its own and this
// extension does. Each provider that a sign-in package registers makes Pi read its own lists
// again, and that ends a running look without a word and without its answer. So the extension
// looks once the packages have registered theirs, and then twice an hour. When a request
// really goes out is up to Pi: it asks for a provider's list at most every four hours
// (core/remote-catalog-provider.js).
import { setTimeout as sleep } from "node:timers/promises";
import type { ExtensionContext } from "../host.ts";

// Tells the module that Pi offers other models now (`MODELS_CHANGED` in the module's
// pi_hosted/rpc.rs), as claustrum-auth's own two notices do for the keys in the vault.
export const MODELS_CHANGED = "cortexkit:thalamus:models-changed:v1";
export const MODELS_PENDING = "cortexkit:claustrum-auth:models-pending:v1";
export const MODELS_READY = "cortexkit:claustrum-auth:models-ready:v1";

const EVERY_MS = 30 * 60_000;
// How long the sign-in packages have to register their providers when claustrum-auth doesn't
// say that it is done.
const SETTLE_MS = 5_000;
const PI_LIMIT_MS = 4 * 60 * 60_000;
const GIVE_UP_MS = 30_000;

export type ModelRegistry = Pick<ExtensionContext["modelRegistry"], "refresh" | "getAvailable" | "getProvider"
  | "getRegisteredProviderIds" | "getRegisteredProviderConfig" | "getRegisteredNativeProvider">;

// Whether this Pi may ask for lists: the module says so (`MODEL_LISTS_ENV` in its
// pi_hosted.rs) unless the deployment sets PI_OFFLINE. PI_OFFLINE itself says nothing here,
// because Pi sets it for `--offline` too. A refresh that asks for the network by name goes out
// all the same (core/model-runtime.js), so each caller here checks this first.
export const MODEL_LISTS = "THALAMUS_MODEL_LISTS";
export const offline = (env: NodeJS.ProcessEnv) => env[MODEL_LISTS] !== "online";

// What the packages registered: Pi keeps a new object for each registration.
const registered = (registry: ModelRegistry) => registry.getRegisteredProviderIds()
  .map((id) => registry.getRegisteredNativeProvider(id) ?? registry.getRegisteredProviderConfig(id));

// Refreshes `providers`, or every provider with a login, from the network. A registration
// meanwhile can have ended it for some of them, which its answer doesn't tell, so it is made
// again then: Pi doesn't ask a second time for a list it has just read. Answers why it failed,
// or nothing.
export async function refreshModels(registry: ModelRegistry, signal: AbortSignal, providers?: string[]): Promise<string | undefined> {
  try {
    while (true) {
      const before = registered(registry);
      const { aborted, errors } = await registry.refresh({ allowNetwork: true, signal, ...(providers ? { providers } : {}) });
      if (errors.size > 0) return `no list for ${[...errors.keys()].sort().join(", ")}`;
      if (aborted || signal.aborted) return "no answer in time";
      const after = registered(registry);
      if (after.length === before.length && after.every((provider, index) => provider === before[index])) return undefined;
    }
  } catch (error) {
    return signal.aborted ? "no answer in time" : (error as Error | undefined)?.name ?? "failed";
  }
}

// The providers whose list comes from pi.dev, which Pi limits to one request in four hours.
// Pi asks for the others' lists (OpenRouter's) on every refresh.
function limited(registry: ModelRegistry) {
  const ids = new Set(registry.getAvailable().map((model) => model.provider));
  return [...ids].filter((id) => registry.getProvider(id)?.refreshModelsAuth === "configured");
}

// What hears the notices of one `ui`. It is kept on `ui` itself: an updated extension starts
// before the old one ends, and each has its own copy of this file. With one wrapper for both,
// no update leaves another one behind.
type Notices = {
  notify: ExtensionContext["ui"]["notify"];
  heard: Set<(text: string) => void>;
  // Gives `ui` its own `notify` back once nobody hears any more.
  leave(): void;
};
const NOTICES = Symbol.for("cortexkit.thalamus.notices/v1");

function noticesOf(ui: ExtensionContext["ui"]): Notices {
  const holder = ui as typeof ui & { [NOTICES]?: Notices };
  const kept = holder[NOTICES];
  if (kept) return kept;
  const notify = ui.notify;
  const heard: Notices["heard"] = new Set();
  const passOn: typeof notify = (text, kind) => {
    notify.call(ui, text, kind);
    for (const hear of [...heard]) hear(text);
  };
  ui.notify = passOn;
  return holder[NOTICES] = { notify, heard, leave() {
    if (heard.size > 0 || ui.notify !== passOn) return;
    ui.notify = notify;
    delete holder[NOTICES];
  } };
}

const offered = (registry: ModelRegistry) =>
  registry.getAvailable().map((model) => JSON.stringify([model.provider, model.id])).sort().join("\n");

export type FreshOptions = {
  env?: NodeJS.ProcessEnv;
  // Settles with whether the module attached this session. The module hears from Pi over RPC
  // first, and Pi answers there only after every extension's session_start has returned. So
  // by then claustrum-auth has said whether its models are still to come.
  attached: Promise<boolean>;
  settleMs?: number;
  everyMs?: number;
  limitMs?: number;
  giveUpMs?: number;
};

// Starts keeping the list of the Pi behind `ctx` fresh, from its session_start on, and answers
// how to stop. Nothing here is awaited by Pi.
export function keepModelsFresh(ctx: Pick<ExtensionContext, "ui"> & { modelRegistry: ModelRegistry }, {
  env = process.env, attached, settleMs = SETTLE_MS, everyMs = EVERY_MS, limitMs = PI_LIMIT_MS, giveUpMs = GIVE_UP_MS,
}: FreshOptions): () => void {
  if (offline(env)) return () => {};
  const { ui, modelRegistry: registry } = ctx;
  const stopped = new AbortController();
  // The list as the module last had reason to read it.
  let known = offered(registry);
  let pending = false;
  let settle = () => {};
  const settled = new Promise<void>((resolve) => { settle = resolve; });

  // claustrum-auth says to Pi's RPC pipe when its models are complete, and nowhere else. Pi
  // gives every extension the same `ui`, so its notices are heard by passing them on.
  const notices = noticesOf(ui);
  const { notify } = notices;
  const hear = (text: string) => {
    if (text === MODELS_PENDING) pending = true;
    if (text !== MODELS_READY) return;
    pending = false;
    known = offered(registry);
    settle();
  };
  notices.heard.add(hear);

  async function run() {
    if (!await attached || stopped.signal.aborted) return;
    // Once Pending was said, Ready follows: a list read before it would lack the vault's keys.
    await Promise.race([settled, ...(pending ? [] : [sleep(settleMs, undefined, { ref: false, signal: stopped.signal })])]);
    let failed = false;
    let everythingAt = performance.now() + limitMs;
    while (!stopped.signal.aborted) {
      const everything = performance.now() >= everythingAt;
      if (everything) everythingAt = performance.now() + limitMs;
      const signal = AbortSignal.any([stopped.signal, AbortSignal.timeout(giveUpMs)]);
      const why = await refreshModels(registry, signal, everything ? undefined : limited(registry));
      // A refresh of some providers can end Pi's look at which others have a login, if one
      // of the packages had just started it. This starts it over, without the network.
      if (!everything) await registry.refresh({ allowNetwork: false, signal: stopped.signal }).catch(() => {});
      if (stopped.signal.aborted) return;
      if (why && !failed) notify.call(ui, `Pi could not refresh its model list from pi.dev (${why}); it keeps the models it has.`, "info");
      failed = why !== undefined;
      const now = offered(registry);
      if (now !== known && !pending) {
        known = now;
        notify.call(ui, MODELS_CHANGED, "info");
      }
      await sleep(everyMs, undefined, { ref: false, signal: stopped.signal });
    }
  }
  // The end of the session ends the pause with an error, and a session that Pi has retired
  // can't show a notice any more.
  void run().catch(() => {});

  return () => {
    stopped.abort();
    settle();
    notices.heard.delete(hear);
    notices.leave();
  };
}
