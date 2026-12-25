import fs from "node:fs";

export default function surfaces(pi) {
  const log = (kind, data = {}) => fs.appendFileSync(process.env.LIGHT_STACK_LOG,
    JSON.stringify({ at: Date.now(), kind, ...data }) + "\n");
  let mode = "hook", active, ticks = 0, timer;
  pi.on("session_start", (_event, ctx) => {
    active = ctx;
    log("start", { hasUI: ctx.hasUI, tools: pi.getActiveTools(),
      sessionID: ctx.sessionManager.getSessionId(), cwd: ctx.cwd,
      model: ctx.model && { provider: ctx.model.provider, id: ctx.model.id } });
    ctx.ui.setWidget("measurement", ["LS_WIDGET: module panel", "Two persistent lines beside the editor"]);
    ctx.ui.setStatus("measurement", "LS_STATUS tick=0");
    timer = setInterval(() => ctx.ui.setStatus("measurement", `LS_STATUS tick=${++ticks}`), 1000);
  });
  pi.on("session_shutdown", () => { clearInterval(timer); log("shutdown"); });
  pi.on("agent_end", () => log("agent_end"));
  pi.on("context", (event, ctx) => {
    log("context", { messages: event.messages.length, system: ctx.getSystemPrompt() });
    return { messages: event.messages };
  });
  pi.registerCommand("ls-ui", {
    description: "Measure UI surfaces [notice|confirm|select|input|overlay|footer]",
    getArgumentCompletions: (prefix) => ["notice", "confirm", "select", "input", "overlay", "footer"]
      .filter(x => x.startsWith(prefix)).map(value => ({ value, label: value })),
    handler: async (args, ctx) => {
      log("command", { args });
      if (args === "notice") ctx.ui.notify("LS_NOTICE from extension", "warning");
      if (args === "confirm") log("confirm", { answer: await ctx.ui.confirm("LS_CONFIRM", "Permit this measurement?") });
      if (args === "select") log("select", { answer: await ctx.ui.select("LS_CHOICE", ["Allow once", "Deny once"]) });
      if (args === "input") log("input", { answer: await ctx.ui.input("LS_INPUT", "Reason") });
      if (args === "footer") {
        ctx.ui.setFooter(() => ({ render: () => ["LS_CUSTOM_FOOTER"], invalidate() {} }));
      }
      if (args === "overlay") {
        const answer = await ctx.ui.custom((_tui, _theme, _keys, done) => ({
          render: () => ["+-----------------------------+", "| LS_OVERLAY larger panel     |", "| Press Enter to close        |", "+-----------------------------+"],
          invalidate() {}, handleInput(data) { if (data === "\r") done("closed"); },
        }), { overlay: true, overlayOptions: { width: 44, anchor: "center" } });
        log("overlay", { answer });
      }
    },
  });
  pi.registerCommand("ls-mode", {
    description: "Set hook/execute question mode and cancellation",
    handler: async (args) => { mode = args; log("mode", { mode }); },
  });
  async function question(where, ctx, signal) {
    const options = mode.includes("signal") ? { signal } : undefined;
    let end;
    if (mode.includes("abort")) end = setTimeout(() => { log("abort_timer"); active.abort(); }, 2000);
    if (mode.includes("shutdown")) end = setTimeout(() => { log("shutdown_timer"); active.shutdown(); }, 2000);
    log("question_open", { where, mode });
    try {
      const answer = await ctx.ui.confirm(`LS_TOOL_${where}`, "Allow waiting tool?", options);
      log("question_answer", { where, mode, answer, aborted: signal?.aborted });
      return answer;
    } catch (error) { log("question_error", { where, error: String(error) }); return false; }
    finally { clearTimeout(end); }
  }
  pi.on("tool_call", async (event, ctx) => {
    if (event.toolName !== "head_fixture_image" || !mode.startsWith("hook")) return;
    if (!await question("hook", ctx, ctx.signal)) return { block: true, reason: "LS_DENIED" };
  });
  pi.registerTool({
    name: "head_fixture_image", label: "LS added tool", description: "Private measurement tool",
    parameters: { type: "object", properties: {}, additionalProperties: false },
    async execute(_id, _params, signal, _update, ctx) {
      log("execute", { mode });
      if (mode.startsWith("execute")) await question("execute", ctx, signal);
      return { content: [{ type: "text", text: "LS_TOOL_RESULT" }], details: {} };
    },
  });
}
