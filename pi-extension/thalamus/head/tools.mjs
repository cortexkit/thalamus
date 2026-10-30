// A person-started Pi head's tools and system text come from its plan, which the
// module froze when the head attached. Each plan tool is registered in Pi under its
// own name and runs in the module, through the provider that serves it. Pi's own
// built-in tools are switched off: the plan decides the whole tool set.

// A call without a declared reply limit gets this long before the extension gives up
// on the module's answer. The module enforces each tool's own limit first.
const UNDECLARED_CALL_MS = 10 * 60_000;
const REPLY_MARGIN_MS = 30_000;

function deadline(tool, args) {
  const reply = tool.reply;
  if (!reply || !Number.isSafeInteger(reply.max_ms)) return UNDECLARED_CALL_MS + REPLY_MARGIN_MS;
  const hold = reply.hold_argument;
  if (!hold) return reply.max_ms + REPLY_MARGIN_MS;
  const value = args?.[hold.name];
  const ms = Number.isSafeInteger(value) && value >= 1 ? value : hold.default_ms;
  return Math.min(ms + hold.grace_ms, reply.max_ms) + REPLY_MARGIN_MS;
}

// A provider's result in Pi's tool-result shape: text and images stay in order.
export function piResult(result) {
  if (typeof result === "string") return { content: [{ type: "text", text: result }], details: undefined };
  if (typeof result?.output === "string") return { content: [{ type: "text", text: result.output }], details: undefined };
  if (Array.isArray(result?.content)) {
    const content = result.content.flatMap((part) => {
      if (part?.type === "text" && typeof part.text === "string") return [{ type: "text", text: part.text }];
      if (part?.type === "image" && typeof part.data === "string" && typeof part.mimeType === "string") {
        return [{ type: "image", data: part.data, mimeType: part.mimeType }];
      }
      return [];
    });
    return { content, details: undefined, ...(result.structuredContent !== undefined ? { structuredContent: result.structuredContent } : {}) };
  }
  return { content: [{ type: "text", text: JSON.stringify(result) }], details: undefined };
}

// Registers the plan's tools once per attached session, and answers Pi's system
// prompt with the plan's frozen text. `session(id)` returns the attached session's
// `{connection, initial}`, where `initial` is the module's open reply.
export function registerPlanTools(pi, { session, onError = () => {} }) {
  const registered = new Set();

  function install(id) {
    const attached = session(id);
    if (!attached) return;
    const tools = Array.isArray(attached.initial?.tools) ? attached.initial.tools : [];
    for (const tool of tools) {
      if (typeof tool?.name !== "string" || registered.has(tool.name)) continue;
      registered.add(tool.name);
      pi.registerTool({
        name: tool.name,
        label: tool.name,
        description: typeof tool.description === "string" ? tool.description : "",
        parameters: tool.input_schema ?? { type: "object", properties: {} },
        async execute(toolCallId, params, signal, _onUpdate, ctx) {
          const current = session(ctx.sessionManager.getSessionId());
          if (!current) throw new Error("thalamus_session_detached");
          const cancel = () => { void current.connection.cancelTool({ call_id: toolCallId }).catch(onError); };
          if (signal?.aborted) throw new Error("cancelled");
          signal?.addEventListener("abort", cancel, { once: true });
          try {
            const reply = await current.connection.tool({ call_id: toolCallId, tool: tool.name, args: params ?? {} },
              deadline(tool, params));
            if (reply?.accepted === false) throw new Error(reply.reason ?? "tool_refused");
            const outcome = reply?.result;
            if (outcome?.outcome === "completed") return piResult(outcome.result);
            // The call ended without a result. Pi records the throw as a failed call,
            // and the model reads this text as the error result.
            if (outcome?.outcome === "provider_unavailable") throw new Error(`provider_unavailable: ${tool.module_id ?? "unknown"}`);
            throw new Error(JSON.stringify(outcome ?? { outcome: "invalid_reply" }));
          } finally {
            signal?.removeEventListener("abort", cancel);
          }
        },
      });
    }
    pi.setActiveTools(tools.map((tool) => tool.name).filter((name) => typeof name === "string"));
  }

  pi.on("session_start", (_event, ctx) => {
    try { install(ctx.sessionManager.getSessionId()); } catch (error) { onError(error); }
  });

  // The plan's system text replaces Pi's own prompt on every turn of an attached session.
  pi.on("before_agent_start", (_event, ctx) => {
    const attached = session(ctx.sessionManager.getSessionId());
    const text = attached?.initial?.system_text;
    return typeof text === "string" ? { systemPrompt: text } : undefined;
  });
}
