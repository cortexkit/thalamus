import { createBridge } from "./bridge.mjs";

// OpenCode invokes every exported function as a plugin; helpers live in other files.
export default async function thalamus(input) {
  const bridge = createBridge({ openCodeClient: input?.client });
  await bridge.initializeNativeTools();
  return bridge.hooks;
}
