import { createBridge } from "./bridge.mjs";
import { createUiLane } from "./mc-ui/server.mjs";

// OpenCode invokes every exported function as a plugin; helpers live in other files.
export default async function thalamus(input, options) {
  const bridge = createBridge({ openCodeClient: input?.client, directory: input?.directory, dreamer: options?.mcDreamer === true });
  await bridge.initializeNativeTools();
  if (options?.mcUi === true) {
    const ui = await createUiLane(input);
    const event = bridge.hooks.event;
    Object.assign(bridge.hooks, ui.hooks, {
      async event(input) { event(input); await ui.hooks.event(input); },
    });
  }
  return bridge.hooks;
}
