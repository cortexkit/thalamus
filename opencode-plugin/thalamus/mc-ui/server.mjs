import { settingsFromEnv } from "../transport.mjs";
import { moduleUiTransport, uiError } from "./transport.mjs";
import { createUiController, commandHooks } from "./controller.mjs";
import { startUiIpc, uiStateRoot } from "./ipc.mjs";

export async function createUiLane(input, { env = process.env, transport, root, present, text } = {}) {
  const settings = transport ? undefined : settingsFromEnv(env);
  if (settings && settings.version !== "1.18.35") throw uiError("unsupported_ui_capability", "MC native UI requires OpenCode 1.18.35");
  let ipc;
  const controller = createUiController({
    transport: transport ?? moduleUiTransport(settings), nativeClient: input.client,
    // OpenCode loads this plugin in the location the session is served from: the host's
    // private session folder.
    sessionDirectory: input.directory,
    present: present ?? ((notice) => ipc.present(notice)),
    journal: (intent) => ipc.journal(intent),
  });
  ipc = await startUiIpc({ root: root ?? uiStateRoot(env), dispatch: controller.rpc, ...(text ? { text } : {}) });
  const hooks = commandHooks(controller);
  hooks.event = async ({ event }) => {
    const session = event?.properties?.info?.id ?? event?.properties?.sessionID;
    if (!session) return;
    if (event.type === "session.deleted") { controller.close(); return; }
    if (event.type === "session.created") {
      // bridge.mjs registers the new OpenCode session with the harness module on its own,
      // and the module serves the session's binding only after that. So the binding
      // lookup may briefly fail and is retried; commands are never retried.
      for (let attempt = 0; attempt < 20; attempt++) {
        try { await controller.connect(session); return; }
        catch (error) {
          if (error.code !== "not_admitted" || attempt === 19) { await controller.reportFailure(error); return; }
          await new Promise((resolve) => setTimeout(resolve, 100));
        }
      }
    }
  };
  return { hooks, controller, close: async () => { controller.close(); await ipc.close(); } };
}
