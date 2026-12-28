import type { HeadSession } from "./bootstrap.ts";
import type { EntryReader, Timing } from "./step.ts";
import type { AgentMessage, ExtensionAPI, ExtensionContext, SessionManager } from "../host.ts";
import type { StepRenderedBody } from "../wire.ts";
import { unmarked } from "./mark.ts";
import { failure } from "../shim/deadline.ts";

// A session's model requests and turn ends.
//
// The module keeps its own record of the session's history, and takes it from Pi's
// session file (the journal), which Pi writes each entry to as it appends it. Nothing
// here hands entries to the module: before a model request the module reads the journal
// itself, and at a turn's end this window only tells it that Pi wrote something.

// The renderer a window renders model requests with (head/step.ts `createStep`).
export type Renderer = {
  render(event: { messages?: AgentMessage[] } | undefined, manager: EntryReader, timing?: Timing, model?: string):
    Promise<AgentMessage[] | undefined> | undefined;
  rendered(report: StepRenderedBody): void | Promise<void>;
};
export type WindowOptions = {
  // Makes the session's renderer, whose `render(manager)` answers undefined for a
  // request that goes out as Pi built it.
  step?: () => Renderer;
  // Tells the module Pi wrote entries to the journal; rejects when it couldn't be told.
  wrote?: () => Promise<unknown>;
  onError?: (error: unknown) => void;
};

export function createWindow({ step, wrote, onError = () => {} }: WindowOptions) {
  const renderer = step?.();
  let closed = false;
  return {
    // The request's messages from the module's answer, or undefined when it goes out as
    // Pi built it; see head/step.ts. `timing` gets how long the render waited on the
    // module and the view it rendered from; `model` is the id of the request's model.
    render: (event: { messages?: AgentMessage[] } | undefined, manager: EntryReader, timing?: Timing, model?: string) =>
      renderer?.render(event, manager, timing, model),
    // A rendered request's timing, and any acknowledgement its view still needs.
    rendered: (report: StepRenderedBody) => renderer?.rendered(report),
    // A turn ended: Pi wrote the turn's entries. Never awaited by Pi, so a slow module
    // holds no turn up. A call that fails is not lost work: the module also reads the
    // journal when Pi's run state changes and before the next model request.
    turnEnd() {
      if (closed || !wrote) return;
      wrote().catch(onError);
    },
    close() { closed = true; },
  };
}

// head.session(id) admits only attached sessions. An unattached session isn't served
// here: an unmarked Pi stays unmanaged, while a Pi its holder marked as managed runs
// nothing until it attaches (head/compose.ts).
// The attached sessions a registrar acts for (head/bootstrap.ts `registerHead`).
export type Head = { session(id: string | undefined): HeadSession | undefined };
// What the registrar calls on a session's window.
export type ActiveWindow = {
  render(event: { messages?: AgentMessage[] } | undefined, manager: SessionManager, timing?: Timing, model?: string):
    Promise<AgentMessage[] | undefined> | undefined;
  rendered?(report: StepRenderedBody): void | Promise<void>;
  turnEnd(): void;
  close(): void;
};

export function registerWindow(pi: ExtensionAPI,
  { head, create, onError = () => {}, now = Date.now, fenced = () => false, settled = () => Promise.resolve(), runOver = () => false,
    model = (ctx) => ctx.model }: {
    head: Head;
    create: (session: HeadSession & { sessionID: string }) => ActiveWindow | undefined;
    onError?: (error: unknown) => void;
    now?: () => number;
    // Whether the model requests of a session with no window (one not attached) are
    // refused: true for a managed head, which head/compose.ts says is one its holder
    // marked. Any other session's requests go out as Pi built them.
    fenced?: (ctx: ExtensionContext) => boolean;
    // Settles once the session's attach, if one is still in progress, has settled.
    settled?: (ctx: ExtensionContext) => Promise<unknown>;
    runOver?: (session: string) => boolean;
    // The model of the step under way (head/model-change.ts).
    model?: (ctx: ExtensionContext) => ExtensionContext["model"];
  }) {
  const windows = new Map<string, { connection: HeadSession["connection"]; window: ActiveWindow | undefined }>();
  function active(ctx: ExtensionContext) {
    const sessionID = ctx.sessionManager.getSessionId();
    const session = head.session(sessionID);
    if (!session) return undefined;
    if (windows.get(sessionID)?.connection !== session.connection) {
      windows.get(sessionID)?.window?.close();
      windows.set(sessionID, { connection: session.connection,
        window: create({ sessionID, ...session }) });
    }
    return windows.get(sessionID)!.window;
  }
  // Pi logs a context handler's error and sends the history unmodified, so a step this
  // window can't render is refused by aborting it: the request never goes out. The
  // empty list keeps history out of it should the abort come too late. The person sees
  // the refusal's fixed code, never an error's text.
  // A step of a session that doesn't compact waits for the module's answer too, which
  // renders it as Pi built it (head/step.ts).
  // Each request's render is timed and reported. The handler waits only for the
  // bounded acknowledgement of a view not yet recorded by the module.
  const refuse = (ctx: ExtensionContext, error: unknown) => {
    onError(error);
    ctx.abort();
    const thrown = error as { code?: unknown } | null | undefined;
    const code = typeof thrown?.code === "string" && /^[A-Za-z][A-Za-z0-9_]{0,63}$/.test(thrown.code) ? ` (${thrown.code})` : "";
    ctx.ui?.notify?.(`Thalamus refused this model step${code}; nothing was sent to the model.`, "error");
    return { messages: [] };
  };
  function serve(window: ActiveWindow, event: { messages?: AgentMessage[] } | undefined, ctx: ExtensionContext) {
    const started = now();
    const timing: Timing = { wait_ms: 0, view_version: null };
    const report = (messages: AgentMessage[] | undefined) => {
      const ack = window.rendered?.({
        elapsed_ms: now() - started, wait_ms: timing.wait_ms!,
        entries: (messages ?? event?.messages ?? []).length,
        // The renderer renders each request afresh; it never reuses an earlier one.
        view_version: timing.view_version!, cached: false,
        ...(timing.parts_us ? { parts_us: timing.parts_us } : {}),
        ...(timing.asked ? { asked: timing.asked } : {}),
        ...(timing.plan_notes_missing?.length ? { plan_notes_missing: timing.plan_notes_missing } : {}),
      });
      // A message the module gave Pi with its command mark goes to the model without it,
      // in a request rendered from a plan and in one Pi built alike (head/mark.ts).
      const sent = messages ?? event?.messages;
      if (!sent) return undefined;
      const clean = unmarked(sent);
      const output = messages || clean !== sent ? { messages: clean } : undefined;
      return ack ? ack.then(() => output) : output;
    };
    let rendered: Promise<AgentMessage[] | undefined> | undefined;
    try {
      rendered = window.render(event, ctx.sessionManager, timing, model(ctx)?.id);
    } catch (error) {
      return refuse(ctx, error);
    }
    if (rendered === undefined) return report(undefined);
    return rendered.then(report, (error) => refuse(ctx, error));
  }
  pi.on("context", (event, ctx) => {
    if (runOver(ctx.sessionManager.getSessionId())) return refuse(ctx, failure("thalamus_submit_done"));
    const window = active(ctx);
    if (window) return serve(window, event, ctx);
    if (!fenced(ctx)) return undefined;
    // A managed head's run is stopped before it starts while the head isn't attached
    // (head/compose.ts `before_agent_start`). This is the guard behind that one, where the
    // request is built: once any attach still in progress has settled, a request with no
    // attached session is refused as a step the module couldn't answer is, so it never
    // goes out with Pi's own tools and system prompt.
    return settled(ctx).then(() => {
      const attached = active(ctx);
      return attached ? serve(attached, event, ctx) : refuse(ctx, failure("thalamus_head_unattached"));
    });
  });
  pi.on("turn_end", (_event, ctx) => { active(ctx)?.turnEnd(); });
  pi.on("session_shutdown", (_event, ctx) => {
    const id = ctx.sessionManager.getSessionId();
    windows.get(id)?.window?.close();
    windows.delete(id);
  });
  // A resumed Pi may have stored the previous turn's final reply after the module's
  // last read of its journal. The module reads the journal itself once it answers an
  // attach (and again when Pi's run state changes), so nothing is handed over here:
  // `attached` only sets the session's window up.
  return {
    attached(ctx: ExtensionContext) {
      return active(ctx);
    },
    window: (id: string) => windows.get(id)?.window,
  };
}
