import { appendFileSync } from "node:fs";

const record = (kind, value) =>
  appendFileSync(process.env.PROBE_PLUGIN_LOG, JSON.stringify({ kind, value }) + "\n");

// Export one plugin only: the host invokes every exported plugin function.
export default async function probe(input) {
  record("loaded", Object.keys(input));
  record("session_surface", input.session && Object.keys(input.session));
  if (input.session?.hook) {
    input.session.hook("context", async (...args) => {
      record("v2_context", args);
    });
  }
  if (input.tool?.transform) {
    input.tool.transform(async (...args) => record("v2_tool_transform", args));
  }
  return {
    "chat.message": async (input, output) => record("chat.message", { input, output }),
    "experimental.chat.messages.transform": async (input, output) => {
      record("messages.transform", { input, output });
      if (output.messages.some((message) => message.parts.some((part) => part.text === "TRANSFORM_DENY"))) {
        throw new Error("PROBE_MANAGED_REFUSAL");
      }
      for (const message of output.messages) {
        for (const part of message.parts) {
          if (part.type === "text") {
            part.text = part.text.replaceAll("HISTORY_BYTES", "WIRE_BYTES");
          }
        }
      }
      const trigger = output.messages.some((message) => message.parts.some((part) => part.text === "EMULATE_TRIGGER TOOL_TURN"));
      const hasToolResult = output.messages.some((message) => message.parts.some((part) => part.type === "tool" && part.state.status === "completed"));
      if (trigger && hasToolResult && !output.messages.some((message) => message.info.id === "msg_probe_emulated")) {
        const sessionID = output.messages[0].info.sessionID;
        output.messages.push({
          info: { id: "msg_probe_emulated", sessionID, role: "user", time: { created: 1 }, agent: "build", model: { providerID: "probe", modelID: "probe" } },
          parts: [{ id: "prt_probe_emulated", sessionID, messageID: "msg_probe_emulated", type: "text", text: "EMULATED_BYTES", synthetic: true }],
        });
        record("emulated.insert", { id: "msg_probe_emulated" });
      }
    },
    "experimental.chat.system.transform": async (input, output) => record("system.transform", { input, output }),
    "tool.execute.before": async (input, output) => {
      record("tool.before", { input, output });
      if (output.args.command === "printf PROBE_GATE") throw new Error("PROBE_GATE_DENIED");
    },
    "tool.execute.after": async (input, output) => record("tool.after", { input, output }),
    "event": async (input) => record("event", input),
  };
}
