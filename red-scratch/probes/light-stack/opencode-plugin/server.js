import fs from "node:fs";

export default {
  id: "light-stack-server",
  async setup(ctx) {
    const log = (kind, data = {}) => fs.appendFileSync(process.env.LIGHT_STACK_LOG,
      JSON.stringify({ kind, ...data }) + "\n");
    log("server_setup", { members: Object.keys(ctx) });
    await ctx.command.transform(editor => editor.add({ name: "ls-server",
      description: "LS server command [ARG]",
      async execute(invocation) { log("server_command", { invocation }); },
    }));
    await ctx.tool.transform(editor => {
      log("tools_before", { names: editor.list().map(tool => tool.name) });
      editor.add({ name: "head_fixture_image", description: "Private UI measurement tool", options: { codemode: false },
        input: { type: "object", properties: {}, additionalProperties: false },
        async execute() { log("tool_executed"); return { content: "LS_TOOL_RESULT" }; },
      });
      log("tools_after", { names: editor.list().map(tool => tool.name) });
    });
    await ctx.session.hook("context", event => {
      log("context", { systemBefore: event.system, tools: Object.keys(event.tools) });
      event.system.push({ type: "text", text: "LS_APPENDED_SYSTEM" });
    });
    await ctx.session.hook("prompt", async event => {
      log("prompt", { event });
      log("plugin_list_after_setup", { value: await ctx.plugin.list() });
      if (JSON.stringify(event.prompt).includes("LS_PERMISSION")) {
        log("permission_open");
        try {
          await ctx.permission.assert({ sessionID: event.sessionID, action: "ls_measure", resources: ["private-fixture"] });
          log("permission_answer", { allowed: true });
        } catch (error) { log("permission_answer", { allowed: false, error: String(error) }); throw error; }
      }
    });
    await ctx.session.hook("compaction", () => { log("compaction_hook"); });
    log("plugin_list", { value: await ctx.plugin.list() });
  },
};
