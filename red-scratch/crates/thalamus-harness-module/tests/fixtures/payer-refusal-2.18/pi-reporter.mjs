import { readFileSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { setTimeout as delay } from "node:timers/promises";

const turns = JSON.parse(readFileSync(new URL("./replay.json", import.meta.url), "utf8"));

export default function payerRefusalReporter(pi) {
  const queuePath = readFileSync(new URL("./payer-queue-path", import.meta.url), "utf8");
  let queued;
  let turn = 0;
  // Replay billing as the auth plug-in returns the response, before Pi journals it.
  pi.on("before_provider_request", async (_event, ctx) => {
    const handle = globalThis[Symbol.for("cortexkit.routing")]?.(ctx.sessionManager.getSessionId());
    if (!handle) return;
    queued ??= new DatabaseSync(queuePath, { readOnly: true })
      .prepare("SELECT 1 FROM harness_runner_payer_report WHERE attempt_id = ?");
    for (const report of turns[turn++].reports) {
      handle.report(report);
      // handle.report doesn't wait for delivery, so two reports sent back to back can
      // reach the module in either order. Reports without a `fallback` member (Anthropic
      // Auth 2.18.0) are joined by arrival order, so wait for the module to queue each
      // attempt before sending the next, as the plug-in's own sends are spaced in time.
      while (queued.get(report.attempt_id) === undefined) await delay(5);
    }
  });
}
