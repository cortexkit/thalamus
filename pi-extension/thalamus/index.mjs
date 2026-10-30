import { createBridge } from "./bridge.mjs";
import { takeLaunchSettings } from "./launch.mjs";
import { createMcUi } from "../mc-ui/index.mjs";
import { registerLifecycle } from "./lifecycle.mjs";
import { registerManagedHead } from "./head/compose.mjs";

// A person-started Pi has no launch descriptor. Any launch variables still select
// the managed path, where malformed settings keep the existing bridge fences.
// `compose` passes test seams to the head composition, such as its renderer loader.
export default function thalamus(pi, { env = process.env, headOptions, compose = {} } = {}) {
  const launched = Object.keys(env).some((key) => key.startsWith("THALAMUS_BRIDGE_")
    || key === "THALAMUS_PI_VERSION" || key === "THALAMUS_PI_LIFECYCLE_GENERATION");
  if (!launched) return registerManagedHead(pi, { ...compose, headOptions });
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
  createMcUi({ settings }).register(pi);
}
