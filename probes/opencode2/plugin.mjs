// OpenCode 2 probe plugin: the `{ id, setup }` Promise shape that 2.0.26's loader accepts
// (core/src/plugin/module.ts). It records every hook it reaches and applies the
// marker-driven experiments the driver asks for. It is an experiment, not bridge code.
import { appendFileSync } from "node:fs";

const record = (kind, value) => {
  let line;
  try {
    line = JSON.stringify({ kind, time: Date.now(), value });
  } catch (error) {
    line = JSON.stringify({ kind, time: Date.now(), unserializable: String(error) });
  }
  appendFileSync(process.env.PROBE_PLUGIN_LOG, line + "\n");
};

// Rewrites every string inside a model message, so the result works whatever shape
// OpenCode 2 gives message content (a string or an array of parts).
const rewrite = (value) => {
  if (typeof value === "string") return value.replaceAll("HISTORY_BYTES", "WIRE_BYTES");
  if (Array.isArray(value)) return value.map(rewrite);
  if (value && typeof value === "object") return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, rewrite(v)]));
  return value;
};

export default {
  id: "thalamus-probe2",
  async setup(ctx) {
    record("loaded", { keys: Object.keys(ctx), session: Object.keys(ctx.session ?? {}), tool: Object.keys(ctx.tool ?? {}) });

    await ctx.session.hook("prompt", (event) => record("session.prompt", event));

    await ctx.session.hook("context", (event) => {
      const wire = JSON.stringify(event.messages);
      record("session.context", {
        sessionID: event.sessionID, agent: event.agent, model: event.model,
        messageCount: event.messages.length, messages: event.messages,
        system: event.system, tools: Object.keys(event.tools), options: event.options,
      });
      if (wire.includes("CONTEXT_DENY")) throw new Error("PROBE_CONTEXT_REFUSAL");
      if (wire.includes("REPLACE_ARRAY")) {
        // Replace the array instead of editing it: the host builds the request from this
        // event's `messages` field after every hook returns (core/src/session/model-request.ts).
        event.messages = event.messages.map(rewrite);
        record("context.replaced", { count: event.messages.length });
      } else if (wire.includes("HISTORY_BYTES")) {
        // Mutate the array the host passed in.
        event.messages.splice(0, event.messages.length, ...event.messages.map(rewrite));
        record("context.in_place", { count: event.messages.length });
      }
      if (wire.includes("DROP_SHELL")) {
        delete event.tools.shell;
        record("context.drop_shell", { tools: Object.keys(event.tools) });
      }
    });

    await ctx.session.hook("compaction", (event) => {
      record("session.compaction", { sessionID: event.sessionID, messageCount: event.messages.length });
      if (JSON.stringify(event.messages).includes("PLUGIN_SUMMARY")) {
        event.result = { summary: "PROBE_PLUGIN_SUMMARY" };
      }
    });

    await ctx.tool.hook("execute.before", (event) => {
      record("tool.before", event);
      if (JSON.stringify(event.input).includes("PROBE_GATE")) throw new Error("PROBE_GATE_DENIED");
    });
    await ctx.tool.hook("execute.after", (event) => record("tool.after", event));

    await ctx.tool.transform((tools) => {
      record("tool.transform", { before: tools.list().map((tool) => ({ id: tool.id, name: tool.name, options: tool.options })) });
      const echo = (name, description, options) => ({
        name,
        description,
        options,
        // OpenCode 2 accepts plain JSON Schema for tool input (schema/src/tool.ts ValueSchema).
        input: { type: "object", properties: { text: { type: "string" } }, required: ["text"] },
        execute: async (input, context) => {
          record("tool.execute", { name, input, sessionID: context?.sessionID, id: context?.id });
          return { content: "ECHO:" + input.text };
        },
      });
      // Default options: the host decides whether the tool is wrapped by code mode.
      tools.add(echo("probe_default", "Probe tool with default options"));
      // Code mode off: the tool should be a top-level definition on the wire.
      tools.add(echo("probe_echo", "Echo probe text", { codemode: false }));
      if (process.env.PROBE_REPLACE_READ === "1") {
        // Same-name replacement of a built-in: remove it, then add ours under its name.
        tools.remove("read");
        tools.add(echo("read", "PROBE_REPLACED_READ", { codemode: false }));
      }
      record("tool.transform.after", { after: tools.list().map((tool) => ({ id: tool.id, name: tool.name, options: tool.options })) });
    });

    if (ctx.event?.subscribe) record("event.subscribe", { available: true });
  },
};
