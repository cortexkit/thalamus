// A stand-in for common-auth's `billing` report in Pi, loaded beside the thalamus extension
// by the module's real Pi tests. When Pi ends a turn with an assistant reply, it reports
// that request through the routing accessor the thalamus extension installs, as the auth
// plugin does once a request ends: the provider's response id Pi stored on the reply, its
// counts as Pi normalized them, and a stand-in login. Each report is also logged, one JSON
// line per report, to `billing.jsonl` in Pi's working folder.
import { appendFileSync } from "node:fs";
import { join } from "node:path";

export default function payerBillingStandIn(pi) {
  const folder = process.cwd();
  let sent = 0;
  pi.on("turn_end", (event, ctx) => {
    const message = event?.message;
    if (message?.role !== "assistant") return;
    const session = ctx.sessionManager.getSessionId();
    const handle = globalThis[Symbol.for("cortexkit.routing")]?.(session);
    if (!handle) return;
    sent += 1;
    const usage = message.usage ?? {};
    const report = {
      kind: "billing",
      // The same session may reopen in another process with its counter reset.
      attempt_id: `pi-stand-in-${session}-${process.pid}-${sent}`,
      request_kind: "primary",
      credential_id: "vault:stand-in",
      account_id: "acct-stand-in",
      provider: message.provider,
      model: message.model,
      provider_response_id: message.responseId,
      status: 200,
      outcome: message.stopReason === "error" ? "failed" : "completed",
      attempt: 1,
      usage: { input: usage.input, output: usage.output, cache_read: usage.cacheRead, cache_write: usage.cacheWrite },
    };
    handle.report(report);
    appendFileSync(join(folder, "billing.jsonl"), `${JSON.stringify(report)}\n`);
  });
}
