import { createBridge } from "./bridge.ts";
import type { ExtensionAPI } from "./host.ts";
import { takeLaunchSettings } from "./launch.ts";
import { registerLifecycle } from "./lifecycle.ts";
import { registerManagedHead } from "./head/compose.ts";
import type { ComposeOptions, HeadOptions } from "./head/compose.ts";
import { installVault } from "./head/vault.ts";

// What a test passes in place of the process's own: its environment, the head's options,
// and the head composition's seams.
export type ThalamusOptions = {
  env?: NodeJS.ProcessEnv;
  headOptions?: HeadOptions;
  compose?: Omit<ComposeOptions, "headOptions">;
};

// A Pi head, which the Pi heads module starts, has no launch descriptor. Any launch
// variables still select the managed path, where malformed settings keep the existing
// bridge fences. `compose` passes test seams to the head composition, such as its
// renderer loader.
export default function thalamus(pi: ExtensionAPI, { env = process.env, headOptions, compose = {} }: ThalamusOptions = {}) {
  // The head's auth plugins reach the vault through the module's relay, when it runs one.
  installVault(env);
  const launched = Object.keys(env).some((key) => key.startsWith("THALAMUS_BRIDGE_")
    || key === "THALAMUS_PI_VERSION" || key === "THALAMUS_PI_LIFECYCLE_GENERATION");
  if (!launched) return registerManagedHead(pi, { ...compose, headOptions: { env, ...headOptions } });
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
