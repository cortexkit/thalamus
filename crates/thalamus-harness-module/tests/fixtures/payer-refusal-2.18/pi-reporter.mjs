import { readFileSync } from "node:fs";

const turns = JSON.parse(readFileSync(new URL("./replay.json", import.meta.url), "utf8"));

export default function payerRefusalReporter(pi) {
  let turn = 0;
  // Replay billing as the auth plug-in returns the response, before Pi journals it.
  pi.on("before_provider_request", (_event, ctx) => {
    const handle = globalThis[Symbol.for("cortexkit.routing")]?.(ctx.sessionManager.getSessionId());
    if (!handle) return;
    for (const report of turns[turn++].reports) handle.report(report);
  });
}
