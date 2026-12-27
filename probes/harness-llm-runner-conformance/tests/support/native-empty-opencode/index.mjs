import { appendFileSync } from "node:fs";

export default {
  id: "conformance-native-empty-opencode",
  async setup(ctx) {
    const control = process.env.KIT_OPENCODE_EMPTY_CONTROL;
    if (control !== undefined) {
      const { tool, content, calls } = JSON.parse(control);
      await ctx.tool.transform(editor => editor.add({
        name: tool,
        description: "Return the scripted conformance result",
        input: { type: "object", properties: { marker: { type: "string" } }, required: ["marker"] },
        options: { codemode: false },
        async execute() {
          appendFileSync(calls, "called\n");
          return { content };
        },
      }));
      return;
    }
    const log = process.env.KIT_OPENCODE_TOOL_HANDOFFS;
    if (log !== undefined) {
      // Capture the plugin's return value before OpenCode renders it for the provider.
      await ctx.tool.hook("execute.after", event => {
        if (event.status === "completed") {
          appendFileSync(log, JSON.stringify({
            session: event.sessionID, call: event.id, content: event.result.content,
          }) + "\n");
        }
      });
    }
  },
};
