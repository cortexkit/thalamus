import type { Dial } from "./link.ts";
import { serviceDial } from "./service.ts";
import type { Client } from "./service.ts";

const consumer = "../vendor/subc-client/consumer.js";
const discovery = "../vendor/subc-client/connection-file-discovery.js";

export function liveDial(harness: "opencode2" | "pi", folder: string): Dial {
  return serviceDial({
    harness, folder,
    client: () => import(consumer) as Promise<Client>,
    connectionFile: async () => {
      const { discoverConnectionFile } = await import(discovery);
      return discoverConnectionFile({ timeoutMs: 2_000 });
    },
  });
}

// Only the installer reads this line, from a private pipe on the process it started.
export function reportOldPlugin(check: string | undefined, plugin: string): void {
  if (check) process.stdout.write(`${JSON.stringify({ cortexkit_own_check: check, beside_old_plugin: plugin })}\n`);
}
