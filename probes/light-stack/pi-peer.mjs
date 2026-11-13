import fs from "node:fs";

export default function peer(pi) {
  const log = (kind) => fs.appendFileSync(process.env.LIGHT_STACK_LOG, JSON.stringify({ kind }) + "\n");
  pi.registerCommand("ls-peer", { description: "Independent extension command", handler: async (_args, ctx) => {
    ctx.ui.notify("LS_PEER command works"); log("peer_command");
  } });
  pi.registerTool({ name: "ls_peer", label: "Peer tool", description: "Independent extension tool",
    parameters: { type: "object", properties: {} },
    async execute() { log("peer_tool"); return { content: [{ type: "text", text: "LS_PEER_TOOL" }], details: {} }; },
  });
  pi.on("context", event => {
    log("peer_context");
    return { messages: event.messages.map(message => message.role === "user" && Array.isArray(message.content)
      ? { ...message, content: [...message.content, { type: "text", text: "LS_PEER_CONTEXT" }] } : message) };
  });
}
