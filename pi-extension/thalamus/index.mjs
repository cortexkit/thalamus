import { createBridge } from "./bridge.mjs";
import { takeLaunchSettings } from "./launch.mjs";
import { createMcUi } from "../mc-ui/index.mjs";

// Pi calls the default export once when it loads the extension. Launch settings are taken (and
// removed from the environment) here, before any tool can run. Invalid settings do not stop the
// load: the fences stay registered and refuse every send, tool and notice, which the tests cover.
export default function thalamus(pi) {
  const { settings, magicContextOwnsHistory } = takeLaunchSettings(process.env);
  const bridge = createBridge({ settings, magicContextOwnsHistory });
  if (!settings) {
    process.stderr.write(JSON.stringify({ code: "THALAMUS_LAUNCH_SETTINGS_INVALID" }) + "\n");
  }
  bridge.register(pi);
  createMcUi({ settings }).register(pi);
}
