import { createBridge } from "./bridge.mjs";
import { createUserBridge, userHooks } from "./user-bridge.mjs";

// User-OpenCode entry: list this file in your own OpenCode config before Magic
// Context's plugin. It bridges only sessions the Thalamus harness module has
// enrolled (see user-bridge.mjs) and never reads the launch token pipe used by
// index.mjs. OpenCode invokes every exported function as a plugin, so this
// file exports only this one.
export default async function thalamusUser(input, options) {
  const user = createUserBridge({
    directory: input?.directory,
    client: input?.client,
    opencodeVersion: typeof options?.opencodeVersion === "string" ? options.opencodeVersion : undefined,
  });
  const bridge = createBridge({ openCodeClient: input?.client, directory: input?.directory, user });
  return userHooks(bridge, user);
}
