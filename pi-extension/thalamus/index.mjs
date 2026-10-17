import { createBridge } from "./bridge.mjs";
import { magicContextLoader } from "./magic-context.mjs";
import { takeLaunchSettings } from "./launch.mjs";
import { createMcUi } from "../mc-ui/index.mjs";

// Pi calls the default export once when it loads the extension. Launch settings are taken (and
// removed from the environment) here, before any tool can run. Invalid settings do not stop the
// load: the fences stay registered and refuse every send, tool and notice, which the tests cover.
export default function thalamus(pi) {
  const { settings, magicContextOwnsHistory } = takeLaunchSettings(process.env);
  // Magic Context's adapter is loaded only when the launch says Magic Context owns history and
  // the module's admission reply names its pinned host runner; otherwise nothing is imported.
  const bridge = createBridge({
    settings,
    magicContextOwnsHistory,
    loadMagicContext: magicContextOwnsHistory ? magicContextLoader({ settings, pi }) : undefined,
  });
  if (!settings) {
    process.stderr.write(JSON.stringify({ code: "THALAMUS_LAUNCH_SETTINGS_INVALID" }) + "\n");
  }
  bridge.register(pi);
  createMcUi({ settings }).register(pi);
}
