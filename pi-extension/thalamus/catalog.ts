import type { ExtensionAPI } from "./host.ts";
import { offline, refreshModels } from "./head/models.ts";
import { installVault } from "./head/vault.ts";

// How long this Pi looks for new models before it lists the ones it has. The module waits a
// minute for the list, Pi's start included.
const LOOK_MS = 10_000;

// Sign-in packages need the scoped vault relay, but an inventory-only Pi never attaches.
export default function catalog(pi: ExtensionAPI) {
  installVault(process.env);
  if (offline(process.env)) return;
  // Pi answers the module only after this returns. The module names this file ahead of the
  // sign-in packages, so it also runs before claustrum-auth's session_start. That is on
  // purpose: claustrum-auth takes the list of each provider it serves as it finds it there,
  // and its later registrations would end this look.
  pi.on("session_start", async (_event, ctx) => {
    // Unlike `AbortSignal.timeout`, this timer keeps Pi running until the look is over. Pi
    // doesn't read its RPC pipe yet, so without a socket nothing else would.
    const look = new AbortController();
    const timer = setTimeout(() => look.abort(), LOOK_MS);
    // A package that registered a provider as it loaded can have left Pi reading its own
    // lists, which ends the first look for some providers unseen. The second one makes up for
    // it, and asks for no list that the first one brought.
    if (await refreshModels(ctx.modelRegistry, look.signal) === undefined) await refreshModels(ctx.modelRegistry, look.signal);
    clearTimeout(timer);
  });
}
