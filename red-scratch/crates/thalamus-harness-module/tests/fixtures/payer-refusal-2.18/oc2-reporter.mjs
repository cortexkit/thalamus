import { Database } from "bun:sqlite";
import { readFileSync } from "node:fs";
import { setTimeout as delay } from "node:timers/promises";

const turns = JSON.parse(readFileSync(new URL("./replay.json", import.meta.url), "utf8"));

export default {
  id: "payer-refusal-reporter",
  async setup(ctx) {
    const queuePath = readFileSync(new URL("./payer-queue-path", import.meta.url), "utf8");
    const store = new Database(queuePath, { readonly: true });
    const queued = store.query("SELECT 1 FROM harness_runner_payer_report WHERE attempt_id = ?");
    let turn = 0;
    await ctx.session.hook("http.response", async (event) => {
      if (event.kind !== "primary" || event.response.status !== 200) return;
      const handle = globalThis[Symbol.for("cortexkit.routing")]?.(event.sessionID);
      if (!handle) return;
      for (const report of turns[turn++].reports) {
        handle.report(report);
        // handle.report doesn't wait for delivery. Wait for the module to queue each
        // attempt before sending the next or letting OpenCode store the reply.
        while (!queued.get(report.attempt_id)) await delay(5);
      }
    }, { providerID: "anthropic" });
  },
};
