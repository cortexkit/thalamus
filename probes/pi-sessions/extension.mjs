import { appendFileSync, existsSync } from "node:fs";

export default function measure(pi) {
  const log = (kind, ctx, extra = {}) => {
    const file = ctx.sessionManager.getSessionFile();
    appendFileSync(process.env.SESSIONS_PROBE_LOG, JSON.stringify({
      kind,
      monotonic_ns: process.hrtime.bigint().toString(),
      pid: process.pid,
      session_id: ctx.sessionManager.getSessionId(),
      session_file: file ?? null,
      file_exists: Boolean(file && existsSync(file)),
      cwd: ctx.cwd,
      ...extra,
    }) + "\n");
  };
  pi.on("session_start", (event, ctx) => {
    if (process.env.SESSIONS_PROBE_NO_TOOLS === "1") pi.setActiveTools([]);
    log("session_start", ctx, { reason: event.reason, active_tools: pi.getActiveTools() });
  });
  for (const kind of ["input", "before_agent_start", "turn_start", "message_start", "message_update", "message_end", "agent_end"]) {
    pi.on(kind, (event, ctx) => log(kind, ctx, {
      role: event.message?.role ?? null,
      assistant_event: event.assistantMessageEvent?.type ?? null,
    }));
  }
}
