import { COMMANDS, renderRead } from "./controller.mjs";
import { discoverUi, ipcCall, nativeActions, nativeReceipt } from "./ipc.mjs";
import { sameTarget, uiError } from "./transport.mjs";

const actions = new Set(["show-status", "recomp", "flush", "embed", "result-dialog"]);
export async function displayNative(api, notice) {
  if (!actions.has(notice.action)) throw uiError("ui_notice_unsupported", `Unknown native action: ${notice.action}`);
  if (notice.level === "progress") {
    api.ui.toast({ title: notice.title, message: notice.text, variant: "info", duration: 5000 });
  } else {
    api.ui.dialog.replace(() => api.ui.DialogAlert({ title: notice.title, message: notice.text }));
  }
  return "shown";
}

export async function installTui(api, options, runtime) {
  if (options?.enabled !== true) return;
  let active;
  let endpoint;
  let connection;
  let sidebar;
  let controls = COMMANDS.map((name) => ({ name, enabled: false, reason: "Capabilities unknown" }));
  let stale = true;
  let disposed = false;
  const texts = new Map();
  const shown = new Set();
  function refreshText() {
    for (const [session, text] of texts) {
      const summary = session !== active || !sidebar ? "Magic Context: UNKNOWN — native session not resolved" : renderRead(sidebar, stale);
      text.content = summary + "\n" + controls.map((control) => `${control.name}: ${control.enabled ? "available" : `disabled — ${control.reason}`}`).join("\n");
    }
  }
  function failure(error) {
    stale = true;
    refreshText();
    api.ui.toast({ title: "Magic Context UI failure", message: `${error.code ?? "ui_notice_unsupported"}: ${error.message}`, variant: "error", duration: 5000 });
  }
  async function call(name, params = {}) {
    const session = active;
    const directory = api.state.session.get(session)?.directory;
    if (!session || !directory || !endpoint) throw uiError("not_admitted", "Native session directory/bridge unresolved");
    return ipcCall(endpoint, name, { ...params, sessionId: session, directory });
  }
  async function snapshot() {
    const session = active;
    const value = await call("sidebar-snapshot");
    if (session !== active) return;
    sidebar = value.model;
    controls = value.controls;
    stale = value.stale;
    refreshText();
  }
  async function select(name) {
    if (name === "ctx-status") {
      await call("status-detail");
      return;
    }
    if (name === "ctx-rescore") {
      api.ui.dialog.replace(() => api.ui.DialogPrompt({ title: "Magic Context rescore", placeholder: "Empty previews; confirm <snapshot-id> confirms that snapshot",
        onConfirm: (argumentsText) => { void call("rescore", { arguments: argumentsText }).catch(failure); },
      }));
      return;
    }
    await call(name.slice(4));
  }
  function showControls() {
    api.ui.dialog.replace(() => api.ui.DialogSelect({ title: "Magic Context controls", skipFilter: true,
      options: controls.map((control) => ({ title: control.name, value: control.name, description: control.reason, disabled: !control.enabled })),
      onSelect: (option) => { if (!option.disabled) void select(option.value).catch(failure); },
    }));
  }
  api.command.register(() => [...COMMANDS.map((name) => ({
    title: name, value: `thalamus.${name}`, category: "Magic Context", slash: { name },
    // The dream, recomp and wrapup commands stay listed even when Magic Context doesn't
    // support them yet; their dialog buttons are then disabled and show Magic Context's
    // reason.
    onSelect: () => select(name).catch(failure),
  })), { title: "Magic Context controls", value: "thalamus.mc-controls", category: "Magic Context", onSelect: showControls },
  ...["start", "pause"].map((action) => ({ title: `Magic Context embed ${action}`, value: `thalamus.embed-${action}`, category: "Magic Context", onSelect: () => call("embed", { action }).catch(failure) }))]);
  api.slots.register({
    order: 50,
    slots: { sidebar_content(_context, props) {
      const session = props.session_id;
      const text = new runtime.TextRenderable(api.renderer, { id: `thalamus-mc-${session}`, content: "Magic Context: UNKNOWN", fg: api.theme.current.text });
      texts.set(session, text);
      refreshText();
      return text;
    } },
    dispose() { for (const text of texts.values()) text.destroy(); texts.clear(); },
  });
  async function attach(session) {
    if (session === active || disposed) return;
    connection?.abort();
    active = session;
    sidebar = undefined;
    endpoint = undefined;
    stale = true;
    shown.clear();
    refreshText();
    if (!session) return;
    const abort = new AbortController();
    connection = abort;
    while (!abort.signal.aborted && !disposed) {
      try {
        const route = await discoverUi(session, options.stateRoot);
        if (abort.signal.aborted) return;
        endpoint = route;
        await snapshot();
        for await (const push of nativeActions(route, session, abort.signal)) {
          if (abort.signal.aborted || session !== active) return;
          if (push.kind === "heartbeat") continue;
          const { id, notice } = push.value;
          try {
            const owner = await ipcCall(route, "session-owner", { sessionId: session });
            if (!sameTarget(owner.target, notice.target) || session !== active) throw uiError("scope_stale", "Native action belongs to an old session/epoch");
            if (!shown.has(id)) {
              if (notice.read) { sidebar = notice.read; stale = notice.stale === true; refreshText(); }
              await displayNative(api, notice);
              shown.add(id);
            }
            await nativeReceipt(route, session, id, "shown");
          } catch (error) {
            await nativeReceipt(route, session, id, undefined, error);
            failure(error);
          }
        }
      } catch (error) { if (!abort.signal.aborted) failure(error); }
      stale = true;
      refreshText();
      if (!abort.signal.aborted) await new Promise((resolve) => { const timer = setTimeout(resolve, 1000); timer.unref?.(); });
    }
  }
  runtime.createEffect(() => { void attach(api.route.current?.params?.sessionID).catch(failure); });
  api.event.on("session.updated", () => { if (active) void snapshot().catch(failure); });
  api.lifecycle.onDispose(() => { disposed = true; connection?.abort(); sidebar = undefined; refreshText(); });
  return { call, attach, snapshot };
}

export default {
  id: "thalamus-mc-ui",
  async tui(api, options) {
    if (options?.enabled !== true) return;
    // Use the pinned host's public OpenTUI runtime registry, not a second renderer.
    const core = await import("opentui:runtime-module:" + encodeURIComponent("@opentui/core"));
    const solid = await import("opentui:runtime-module:" + encodeURIComponent("solid-js"));
    await installTui(api, options, { TextRenderable: core.TextRenderable, createEffect: solid.createEffect });
  },
};
