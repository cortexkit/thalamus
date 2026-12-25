import { existsSync, writeFileSync } from "node:fs";
import { join } from "node:path";

export default function activationFixture(pi) {
  pi.on("session_start", (_event, ctx) => {
    const root = process.env.PI_CATALOG_FIXTURE;
    ctx.ui.notify("cortexkit:claustrum-auth:models-pending:v1", "info");
    writeFileSync(join(root, "pending"), "");
    const register = (provider, id) => {
      pi.registerProvider(provider, {
        baseUrl: "http://127.0.0.1:1",
        api: "openai-completions",
        apiKey: "fixture-placeholder",
        models: [{
          id, name: id, reasoning: false, input: ["text"],
          cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
          contextWindow: 8192, maxTokens: 1024,
        }],
      });
    };
    const waitFor = (file) => new Promise((resolve) => {
      const gate = setInterval(() => {
        if (!existsSync(join(root, file))) return;
        clearInterval(gate);
        resolve();
      }, 10);
      gate.unref();
    });
    const ready = async () => {
      // Pi's RPC reads the available-model snapshot, not the registrations themselves.
      await ctx.modelRegistry.refresh({ allowNetwork: false });
      ctx.ui.notify("cortexkit:claustrum-auth:models-ready:v1", "info");
    };
    void (async () => {
      await waitFor("allow-first");
      register("fixture-google", "first");
      await ready();
      await waitFor("allow-second");
      pi.unregisterProvider("fixture-google");
      register("fixture-extra", "second");
      await ready();
    })();
  });
}
