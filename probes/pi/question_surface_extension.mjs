/**
 * Offline Pi UI measurement fixture. Only probe_echo is intercepted; the tool records
 * execution instead of running shell commands. Answers are logged verbatim before a
 * deliberately small allow/deny mapping, so dismissal cannot become an approval.
 */
import fs from "node:fs";

export default function questionSurface(pi) {
  const log = (kind, data = {}) => fs.appendFileSync(process.env.PROBE_EXT_LOG,
    JSON.stringify({ at: new Date().toISOString(), kind, ...data }) + "\n");
  pi.on("session_start", (_event, ctx) => {
    log("session_start", { hasUI: ctx.hasUI });
  });
  pi.registerCommand("probe-abort", {
    description: "Abort this private fixture's active turn, without emitting a notice",
    handler: async (_args, ctx) => { log("abort_called"); ctx.abort(); },
  });
  pi.on("context", (event, ctx) => {
    const user = event.messages.filter(m => m.role === "user").at(-1);
    if (JSON.stringify(user?.content).includes("PROBE abort-context")) {
      log("context_abort_called");
      ctx.abort();
    }
  });
  pi.on("tool_call", async (event, ctx) => {
    if (event.toolName !== "probe_echo") return;
    const action = event.input.action;
    log("tool_call", { id: event.toolCallId, action });
    if (action === "control") return;
    if (action === "deny") return { block: true, reason: "PROBE_SPECIFIC_DENIAL" };
    if (action === "abort") { log("abort_called"); ctx.abort(); return; }
    if (action === "notice") {
      ctx.ui.notify("PROBE_EPHEMERAL_NOTICE", "warning");
      log("notify_returned");
      return;
    }
    // The timer can abort while the hook awaits a dialog; the RPC driver can
    // also send an abort. The optional signal lets a session abort end the wait.
    const options = action.includes("-signal") ? { signal: ctx.signal } : undefined;
    if (action.includes("-abort")) {
      setTimeout(() => { log("timer_abort_called", { action }); ctx.abort(); }, 5000);
    }
    let answer;
    log("question_open", { action, signalAborted: ctx.signal?.aborted ?? null });
    try {
      if (action.startsWith("confirm")) {
        answer = await ctx.ui.confirm("Fixture permission", "May the guarded echo run?", options);
      } else if (action.startsWith("select")) {
        answer = await ctx.ui.select("May the guarded echo run?", ["Allow once", "Deny once"], options);
      } else if (action.startsWith("input")) {
        answer = await ctx.ui.input("Why should the echo run?", "Type allow or a reason", options);
      } else throw new Error(`Unknown fixture action: ${action}`);
      log("question_answer", { action, defined: answer !== undefined, answer,
        signalAborted: ctx.signal?.aborted ?? null });
    } catch (error) {
      log("question_error", { action, error: String(error) });
      return { block: true, reason: "PROBE_QUESTION_REJECTED" };
    }
    if (answer !== true && answer !== "Allow once" && answer !== "allow") {
      return { block: true, reason: "PROBE_ANSWER_NOT_APPROVED" };
    }
  });
  for (const name of ["agent_start", "agent_end", "agent_settled", "session_shutdown"]) {
    pi.on(name, (event) => log(name, { aborted: event.aborted }));
  }
  pi.registerTool({
    name: "probe_echo", label: "Fixture echo", description: "Echo a marker; no external effects",
    parameters: { type: "object", properties: { action: { type: "string" } }, required: ["action"] },
    async execute(id, params) {
      log("execute", { id, action: params.action });
      return { content: [{ type: "text", text: `PROBE_EXECUTED:${params.action}` }], details: {} };
    },
  });
}
