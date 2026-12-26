import { createBridge } from "./bridge.ts";
import type { ExtensionAPI, ExtensionContext } from "./host.ts";
import { takeLaunchSettings } from "./launch.ts";
import { registerLifecycle } from "./lifecycle.ts";
import { registerManagedHead } from "./head/compose.ts";
import type { ComposeOptions, HeadOptions } from "./head/compose.ts";
import { createHeadConnector } from "./head/connect.ts";
import { keepModelsFresh } from "./head/models.ts";
import { installVault } from "./head/vault.ts";

// What a test passes in place of the process's own: its environment, the head's options,
// and the head composition's seams.
export type ThalamusOptions = {
  env?: NodeJS.ProcessEnv;
  headOptions?: HeadOptions;
  compose?: Omit<ComposeOptions, "headOptions">;
};

// Keeps Pi's model list fresh while a session runs (head/models.ts), once `managed` attached it.
function registerModels(pi: ExtensionAPI, managed: ReturnType<typeof registerManagedHead>, env: NodeJS.ProcessEnv) {
  const running = new Map<string, () => void>();
  function begin(id: string, ctx: ExtensionContext) {
    if (running.has(id)) return;
    try {
      running.set(id, keepModelsFresh(ctx, { env, attached: managed.started(id).then(() => managed.session(id) !== undefined) }));
    } catch {
      // A fresh list is never worth a Pi that doesn't start.
    }
  }
  function end(id: string) {
    running.get(id)?.();
    running.delete(id);
  }
  pi.on("session_start", (_event, ctx) => begin(ctx.sessionManager.getSessionId(), ctx));
  pi.on("session_shutdown", (_event, ctx) => end(ctx.sessionManager.getSessionId()));
  return { begin, stop: () => { for (const id of [...running.keys()]) end(id); } };
}

// A Pi head, which the Pi heads module starts, has no launch descriptor. Any launch
// variables still select the managed path, where malformed settings keep the existing
// bridge fences. `compose` passes test seams to the head composition, such as its
// renderer loader.
export default function thalamus(pi: ExtensionAPI, { env = process.env, headOptions, compose = {} }: ThalamusOptions = {}) {
  // The head's auth plugins reach the vault through the module's relay, when it runs one.
  installVault(env);
  const launched = Object.keys(env).some((key) => key.startsWith("THALAMUS_BRIDGE_")
    || key === "THALAMUS_PI_VERSION" || key === "THALAMUS_PI_LIFECYCLE_GENERATION");
  if (!launched) {
    const managed = registerManagedHead(pi, { ...compose, headOptions: { env, ...headOptions } });
    registerModels(pi, managed, env);
    return managed;
  }
  const { settings } = takeLaunchSettings(env);
  if (settings?.lifecycle) {
    registerLifecycle(pi, settings);
    return;
  }
  const bridge = createBridge({ settings });
  if (!settings) {
    process.stderr.write(JSON.stringify({ code: "THALAMUS_LAUNCH_SETTINGS_INVALID" }) + "\n");
  }
  bridge.register(pi);
}

// The version of the loader's interface this entry serves (loader/index.ts). The loader
// switches only to a version that names the one it speaks.
export const LOADER_API = 1;

// What the loader gives a version it loads.
export type VersionHost = {
  // Headers every module request carries: which loader and version sent it.
  headers(): Readonly<Record<string, string>>;
  // A look at every module answer, where the module names the version it wants.
  observe(answer: object): void;
};

// This extension as a version the loader runs, for a Pi head under a holder. `pi` is the
// loader's stand-in for Pi's API: hooks registered on it run only while this version is
// the one in use. The first version is loaded with the extension and attaches at
// session_start as usual. A later one is switched to at a run's start and takes over the
// session with `hydrate`; `retire` lets go of the sessions once a newer version took them.
export function instance(pi: ExtensionAPI, host: VersionHost, { env = process.env, compose = {} }: Omit<ThalamusOptions, "headOptions"> = {}) {
  installVault(env);
  const managed = registerManagedHead(pi, {
    ...compose,
    deferActivation: true,
    headOptions: { env, connect: (options) => createHeadConnector({ ...options, headers: host.headers, observe: host.observe }) },
  });
  const models = registerModels(pi, managed, env);
  return {
    async hydrate(sessions: readonly { session_id: string }[], ctx: ExtensionContext) {
      for (const session of sessions) await managed.adopt(session.session_id, ctx);
      // Only once every session was taken over: otherwise the version before goes on.
      for (const session of sessions) models.begin(session.session_id, ctx);
    },
    // Called by the loader once this version is the one in use.
    activate() {
      managed.activate();
    },
    async retire() {
      models.stop();
      await managed.retire();
    },
  };
}

// Set by this file's last statement. The loader counts a version as loaded only when this
// is present: Pi's module loader can hand back the exports of an entry whose evaluation
// threw part way, and those lack it.
export const complete = "thalamus-pi";
