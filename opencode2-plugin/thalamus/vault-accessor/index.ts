// The vault accessor on its own, as an OpenCode 2 plugin: it installs
// `globalThis[Symbol.for("cortexkit.vault")]` from the vault relay's address and token in
// the environment, with the client in ../vault.ts, and does nothing else. It registers no
// hook, adds no tool and needs no link to the module, so it can load where the Thalamus
// plugin can't, and its place in the plugin list changes no hook's order.
//
// When the auth plugins reach the vault through the module's relay, the module lists this
// folder before them:
// - in each unattended login (`opencode auth login`), which loads only the auth plugins:
//   the Thalamus plugin needs the module's link, which a login doesn't get;
// - in the shared server, where the Thalamus plugin loads after the auth plugins so that
//   its hooks run after theirs. An auth plugin that reaches the vault while it loads then
//   finds the accessor already installed.
//
// OpenCode 2 loads a configured plugin only from a folder, never from a single file, so
// this entry is a folder of its own inside the Thalamus plugin's folder.
import type { PluginDefinition } from "../host.ts";
import { installVault, RELAY_ENV, RELAY_TOKEN_ENV } from "../vault.ts";

const ACCESSOR = Symbol.for("cortexkit.vault");

// Install the accessor from the relay settings in `env` unless this process already has
// one, which is then kept as it is: every plugin in the process shares one accessor. The
// relay's address and token are removed from `env` either way, so the tools an agent runs
// never inherit them. Answers whether it installed one.
export function installVaultOnce(env: NodeJS.ProcessEnv = process.env) {
  if (typeof (globalThis as { [ACCESSOR]?: unknown })[ACCESSOR] === "function") {
    delete env[RELAY_ENV];
    delete env[RELAY_TOKEN_ENV];
    return false;
  }
  return installVault(env);
}

export default {
  id: "thalamus-vault-accessor",
  async setup() {
    installVaultOnce(process.env);
  },
} satisfies PluginDefinition;
