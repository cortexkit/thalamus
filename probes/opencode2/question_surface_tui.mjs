// A separate TUI entry is needed because server plugins have no toast method.
// The ordinary tool event is a trigger, not the notice text; only the TUI emits
// the sentinel, so history checks can distinguish display from stored content.
import { appendFileSync } from "node:fs";

const record = (kind, value) => appendFileSync(process.env.PROBE_PLUGIN_LOG,
  JSON.stringify({ time: Date.now(), kind, value }) + "\n");

export default {
  id: "question-surface",
  setup(ctx) {
    record("tui.loaded", {});
    return ctx.data.on("session.tool.called", event => {
      if (event.data.input.text !== "NOTICE") return;
      ctx.ui.toast.show({ title: "Module fixture", message: "PROBE_EPHEMERAL_TOAST",
        variant: "info", duration: 12000, sessionID: event.data.sessionID });
      record("tui.toast", { sessionID: event.data.sessionID });
    });
  },
};
