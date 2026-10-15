// Measures TUI-only plugin dialogs against the launcher's fake local provider.
// Opening a dialog is deliberately not treated as permission or a turn barrier.
import { appendFileSync } from "node:fs";
const record = (kind, value) => appendFileSync(process.env.PROBE_TUI_LOG,
  JSON.stringify({ time: Date.now(), kind, value }) + "\n");

export default {
  id: "offline-question-surface",
  async tui(api) {
    record("loaded", { version: api.app.version, keys: Object.keys(api), ui: Object.keys(api.ui) });
    const show = mode => {
      record("open", mode);
      const answer = value => { record("answer", { mode, value }); api.ui.dialog.clear(); };
      const cancel = () => answer(null);
      const render = () => {
        if (mode === "confirm") return api.ui.DialogConfirm({ title: "Offline confirmation",
          message: "May the offline fixture proceed?", onConfirm: () => answer(true), onCancel: () => answer(false) });
        if (mode === "prompt") return api.ui.DialogPrompt({ title: "Offline free text",
          placeholder: "Type a fixture answer", onConfirm: answer, onCancel: cancel });
        if (mode === "select") return api.ui.DialogSelect({ title: "Offline choice",
          options: [{ title: "Approve", value: "once" }, { title: "Deny", value: "reject" }],
          onSelect: option => answer(option.value) });
        return api.ui.DialogAlert({ title: "Offline alert", message: "PROBE_TUI_ALERT", onConfirm: () => answer(true) });
      };
      api.ui.dialog.replace(render, () => record("close", mode));
    };
    api.command.register(() => ["confirm", "prompt", "select", "alert"].map(mode => ({
      title: "Offline fixture " + mode, value: "offline." + mode,
      slash: { name: "fixture-" + mode }, onSelect: () => show(mode),
    })));
    api.event.on("tui.toast.show", event => {
      const mode = event.properties.message.match(/^PROBE_DIALOG:(confirm|prompt|select|alert)$/)?.[1];
      if (mode) show(mode);
    });
    api.lifecycle.onDispose(() => record("disposed", { open: api.ui.dialog.open }));
  },
};
