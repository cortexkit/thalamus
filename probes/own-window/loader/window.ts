import { appendFileSync } from "node:fs";

export default {
  id: "cortexkit-own-window-probe",
  async setup(context: { themeMode: string; keymap: { commands(): { id?: string; title?: string }[] } }) {
    const { default: window } = await import(process.env.OWN_WINDOW_ENTRY!);
    const log = (data: unknown) => appendFileSync(process.env.OWN_WINDOW_LOG!, `${JSON.stringify(data)}\n`);
    log({ imported: process.env.OWN_WINDOW_ENTRY, theme: context.themeMode });
    try {
      const cleanup = await window.setup(context);
      log({ setup: "done", commands: context.keymap.commands().filter(({ id }) => id?.startsWith("cortexkit.")) });
      return cleanup;
    } catch (error) {
      log({ setup: "failed", error: String(error), stack: (error as Error)?.stack });
      throw error;
    }
  },
};
