import fs from "node:fs";
import { createSignal, onCleanup } from "solid-js";

export default {
  id: "light-stack-tui",
  setup(ctx) {
    const log = (kind, data = {}) => fs.appendFileSync(process.env.LIGHT_STACK_LOG,
      JSON.stringify({ kind, ...data }) + "\n");
    log("tui_setup", { members: Object.keys(ctx), ui: Object.keys(ctx.ui) });
    const [tick, setTick] = createSignal(0);
    const timer = setInterval(() => setTick(value => value + 1), 1000);
    onCleanup(() => clearInterval(timer));
    ctx.ui.slot({ append: "home.footer.status", render: () => <text>LS_HOME_STATUS tick={tick()}</text> });
    ctx.ui.slot({ append: "prompt.footer.status", render: () => <text>LS_STATUS tick={tick()}</text> });
    ctx.ui.slot({ append: "sidebar.content", render: () => <box flexDirection="column"><text>LS_SIDEBAR module panel</text><text>LS second panel line</text></box> });
    ctx.ui.slot({ append: "session.panel", render: () => <box flexDirection="column"><text>LS_LARGE_PANEL</text><text>LS panel details</text></box> });
    ctx.keymap.layer(() => ({ commands: [{ id: "ls.measure", title: "LS module UI measurement",
      description: "Show a module dialog, notice and panel", palette: true, slash: { name: "ls-ui", arguments: true },
      run: async (input = "") => {
        log("tui_command", { input });
        if (input.includes("notice")) ctx.ui.toast.show({ title: "LS_TOAST", message: "Module short notice", variant: "warning", duration: 15000 });
        else if (input.includes("select")) log("select_answer", { answer: await ctx.ui.dialog.select({ title: "LS_CHOICE", options: [{ title: "Allow once", value: "allow" }, { title: "Deny", value: "deny" }] }) });
        else if (input.includes("input")) log("input_answer", { answer: await ctx.ui.dialog.prompt({ title: "LS_INPUT", placeholder: "Reason" }) });
        else if (input.includes("panel")) log("panel_open", { opened: ctx.ui.panel.open("measurement") });
        else if (input.includes("sidebar")) {
          const commands = ctx.keymap.commands();
          const command = commands.find(command => /sidebar/i.test(command.id ?? ""));
          log("sidebar_command", { command: command?.id, commands: commands.map(c => ({ id: c.id, title: c.title, slash: c.slash })) });
          if (command?.id) ctx.keymap.dispatch(command.id);
        }
        else log("confirm_answer", { answer: await ctx.ui.dialog.confirm({ title: "LS_CONFIRM", message: "Permit this measurement?" }) });
      },
    }] }));
    ctx.keymap.layer(() => ({ mode: "global", commands: [{ id: "ls.close", bind: "ctrl+g",
      run: () => { ctx.ui.panel.close(); log("panel_closed"); },
    }] }));
  },
};
