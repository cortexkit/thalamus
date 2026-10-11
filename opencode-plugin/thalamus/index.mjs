import { createBridge } from "./bridge.mjs";

// OpenCode invokes every exported function as a plugin; helpers live in other files.
export default async function thalamus(input) {
  return createBridge({ openCodeClient: input?.client }).hooks;
}
