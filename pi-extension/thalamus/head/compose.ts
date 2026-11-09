import { registerHead } from "./bootstrap.ts";
import type { HeadOptions, HeadSession } from "./bootstrap.ts";
import { MANAGED_HEAD_ENV } from "./connect.ts";
import { createDeliveryWindow, registerDeliveries } from "./deliver.ts";
import type { DeliveryWindow } from "./deliver.ts";
import { createEvents, registerEvents } from "./events.ts";
import { registerPreUser } from "./input.ts";
import { createMarker, refuseOwnCompaction } from "./marker.ts";
import type { BoundaryEvent } from "./marker.ts";
import { installRouting, validTurnNotes } from "./routing.ts";
import { createStep, loadPiHelpers } from "./step.ts";
import type { Clean, PiHelpers } from "./step.ts";
import { registerPlanTools } from "./tools.ts";
import type { AgentMessage, ExtensionAPI, ExtensionContext } from "../host.ts";
import type { TurnNote, WindowState } from "../wire.ts";

// Composes the head-mode adapters for a Pi the Pi heads module started: attach, the
// window with its step renderer and deliveries, the module's watch, compaction markers,
// and the plan's tools and system text. Whether Pi runs a turn, stopping a turn and the
// model a run uses are the module's, over Pi's RPC pipe. Each adapter acts only on
// sessions the bootstrap attached; every other session is untouched.
//
// A session counts as attached here only once Pi's own entry conversion has loaded too,
// so no hook can hand a model request to a window that cannot render the module's plan.
// How many of the newest entries a live message's own entry is searched among. Pi
// stores a message as it finishes, so its entry is at or near the leaf by then.
const IDENTIFY_DEPTH = 8;

// A message is named by the entry Pi stored it under. Pi keeps a stored message object
// itself in its `message` entry. An extension's own message (a template send) is stored
// as a `custom_message` entry instead, which holds no message but keeps the message's
// type and the very content it was given (Pi 1.5.0 `appendCustomMessageEntry`). That
// content is a template send's text, which compares by value, so the stream never gives
// one entry to two messages (events.ts `bind`).
function identifyStored(message: AgentMessage, ctx: ExtensionContext) {
  const manager = ctx?.sessionManager;
  if (!manager?.getLeafEntry) return undefined;
  const custom = message.role === "custom" ? message as AgentMessage & { customType?: unknown; content?: unknown } : undefined;
  let entry = manager.getLeafEntry();
  for (let depth = 0; entry && depth < IDENTIFY_DEPTH; depth += 1) {
    if (entry.type === "message" && entry.message === message) return entry.id;
    if (custom && entry.type === "custom_message" && entry.customType === custom.customType
      && entry.content === custom.content) return entry.id;
    entry = manager.getEntry(entry.parentId!);
  }
  return undefined;
}

// What a test passes in place of the head's real parts: the bootstrap's options, Pi's
// helpers, the reply cleaner, an error sink, and the watch's retry timing.
export type ComposeOptions = {
  headOptions?: HeadOptions;
  loadHelpers?: () => Promise<PiHelpers>;
  clean?: () => Promise<Clean>;
  onError?: (error: unknown) => void;
  retryMs?: number;
  sleep?: (ms: number) => Promise<unknown>;
};
export type { HeadOptions };

export function registerManagedHead(pi: ExtensionAPI, {
  headOptions, loadHelpers = loadPiHelpers, clean, onError = () => {}, retryMs = 100,
  sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
}: ComposeOptions = {}) {
  const head = registerHead(pi, headOptions);
  const helpers = new Map<string | undefined, PiHelpers>();
  const windows = new Map<string, DeliveryWindow>();
  const markers = new Map<string, ReturnType<typeof createMarker>>();
  // Each session's live turn notes, from the module's answer to its newest model
  // request, for the routing accessor.
  const turnNotes = new Map<string, TurnNote[]>();
  // Each session's attach as this composition finishes it: helpers loaded and the
  // session set up.
  const starts = new Map<string | undefined, Promise<void>>();
  const managed = {
    session(id: string | undefined) {
      return helpers.has(id) ? head.session(id) : undefined;
    },
    // Settles once this session's attach has settled: attached and set up, or declined.
    // Never rejects.
    started(id: string | undefined) {
      return starts.get(id) ?? Promise.resolve();
    },
  };
  // What a session needs once it is attached, set up by `attached` below; each is
  // registered further down, with its hooks.
  let setUp: { tools: (id: string) => void; deliveries: (ctx: ExtensionContext) => void } | undefined;

  // Registered after the bootstrap's own session_start handler, which has started the
  // attach by then. Neither waits for it: Pi reads nothing from its RPC pipe until
  // session_start returns (bootstrap.ts). Once the attach settles, an attached session
  // gets Pi's helpers and then everything that acts for it, in `attached`. Until then
  // nothing acts for the session, and the fences below hold its runs and tool calls.
  pi.on("session_start", (_event, ctx) => {
    const id = ctx.sessionManager.getSessionId();
    if (starts.has(id)) return;
    starts.set(id, (async () => {
      await head.opened(id);
      if (!head.session(id) || helpers.has(id)) return;
      let loaded: PiHelpers;
      try {
        loaded = await loadHelpers();
      } catch (error) {
        onError(error);
        // The module has attached the session and controls its Pi, but this Pi couldn't
        // render a request, so it is asked to shut down and the module starts it again.
        ctx.ui.notify("Thalamus could not finish attaching this Pi: Pi's own helpers could not be loaded; Pi shuts down.", "error");
        ctx.shutdown();
        return;
      }
      // A session shut down while its helpers loaded stays down.
      if (!head.session(id)) return;
      helpers.set(id, loaded);
      attached(id!, ctx);
      // Nothing awaits this attach in Pi any more, so a fault in it (such as a context Pi
      // has since retired) is reported here rather than left unhandled.
    })().catch(onError));
  });

  // Sets up a session that has just attached: the plan's tools, which Pi offers from its
  // next run on, and the delivery window with the module's watch. Runs once per attach,
  // after the helpers loaded and before the attach counts as settled, so a run waiting on
  // it starts with the tools in place.
  function attached(id: string, ctx: ExtensionContext) {
    try {
      setUp!.tools(id);
    } catch (error) { onError(error); }
    try {
      setUp!.deliveries(ctx);
    } catch (error) { onError(error); }
  }

  // Every run and every typed message waits for the session's attach to settle, as it did
  // when session_start awaited it. A Pi its holder marks as a managed head
  // (`THALAMUS_MANAGED_HEAD`, which its holder sets and nothing removes) then runs only
  // attached: its turns and tools are the module's. Unattached (the attach was declined,
  // failed, or outlasted the module's absence) it runs no agent and no tool, rather than
  // acting as a Pi of its own. The marker is read from the environment at each hook, so it
  // holds through an extension reload too. A Pi without the marker is left as it was.
  const marked = () => typeof (headOptions?.env ?? process.env)[MANAGED_HEAD_ENV] === "string";
  pi.on("before_agent_start", async (_event, ctx) => {
    const id = ctx.sessionManager.getSessionId();
    await managed.started(id);
    if (!marked() || managed.session(id)) return undefined;
    ctx.abort();
    ctx.ui?.notify?.("Thalamus stopped this run: this managed Pi head isn't attached to its module; nothing was sent to the model.", "error");
    return undefined;
  });
  // Registered ahead of the pre-user hooks (`registerPreUser` below), so a message that
  // comes while the attach is still settling meets them attached, not passed by.
  pi.on("input", async (_event, ctx) => {
    await managed.started(ctx?.sessionManager?.getSessionId?.());
    return undefined;
  });
  pi.on("tool_call", (_event, ctx) => {
    if (!marked() || managed.session(ctx?.sessionManager?.getSessionId?.())) return undefined;
    return { block: true, reason: "thalamus_head_unattached" };
  });

  function create({ pi: host, sessionID, connection, initial }: HeadSession & { pi: ExtensionAPI; sessionID: string }) {
    // The marker waits on the window's queue, so the cut it records is among the
    // entries the module holds.
    let window: DeliveryWindow;
    const marker = createMarker({ connection, onError, queue: { idle: () => window.queue.idle() } });
    marker.install(initial ?? {});
    window = createDeliveryWindow({
      pi: host, initial, onError,
      step: (queue) => createStep({ queue, connection, helpers: helpers.get(sessionID)!,
        onTurnNotes: (notes) => {
          const kept = validTurnNotes(notes);
          if (kept.length > 0) turnNotes.set(sessionID, kept);
          else turnNotes.delete(sessionID);
        },
        ...(clean ? { clean } : {}) }),
      client: {
        // The shared queue sends each message as its encoded text; the connector
        // takes the request as one value.
        // The turn's live lifecycle and text go out before the entries that store it,
        // so a reader never sees the run end ahead of the reply it streamed. A slow
        // module costs at most a second here.
        batch: async (request, encoded) => {
          await live.events(sessionID)?.queue.flush(1000);
          return connection.batch({ ...request, messages: encoded!.map((text) => JSON.parse(text)) });
        },
        chunk: (request) => connection.chunk(request),
        probe: () => connection.reopen(),
      },
      handoff: async ({ id }) => (await connection.claim({ id })).claim,
      confirmPush: ({ id, entry_id }) => connection.landed({ id, entry_id }),
    });
    windows.set(sessionID, window);
    markers.set(sessionID, marker);
    return window;
  }

  // One long poll per attached session. A reply newer than the last one installs
  // the module's state in the window, then offers its pushes to the deliveries.
  function subscribe({ sessionID, connection, initial }: HeadSession & { sessionID: string },
    receive: (state: WindowState) => Promise<void>) {
    let closed = false;
    let seq = Number.isSafeInteger(initial?.seq) ? initial.seq! : 0;
    void (async () => {
      let delay = retryMs;
      while (!closed) {
        try {
          const reply = await connection.watch({ after_seq: seq });
          if (closed) break;
          if (reply.accepted === false) throw Object.assign(new Error(reply.reason ?? "invalid_reply"), { code: reply.reason });
          delay = retryMs;
          if (!Number.isSafeInteger(reply.seq) || reply.seq! <= seq) continue;
          seq = reply.seq!;
          windows.get(sessionID)?.install(reply);
          markers.get(sessionID)?.install(reply);
          await receive(reply);
        } catch (error) {
          if (closed) break;
          onError(error);
          await sleep(delay);
          delay = Math.min(delay * 2, 5000);
        }
      }
    })();
    return () => { closed = true; };
  }

  // Live lifecycle and text for the module's subscribers. A message is named by the
  // entry Pi stored it under (`identifyStored`): the newest few entries are searched for
  // the very message object, or for an extension message's type and content, never by
  // a user's text. Registered ahead of the deliveries, so at a turn's end its messages
  // are named and their events queued before the window hands the turn's entries over.
  const live = registerEvents(pi, { head: managed, create: ({ connection }) => createEvents({
    post: (payload) => connection.events(payload), identify: identifyStored,
  }) });
  const deliveries = registerDeliveries(pi, { head: managed, create, subscribe, onError });
  // Registered after the window's turn_end handler, so the turn's entries are handed
  // over before a marker records its cut.
  const boundary = (event: BoundaryEvent, ctx: ExtensionContext) => markers.get(ctx.sessionManager.getSessionId())?.boundary(event, ctx.sessionManager);
  pi.on("turn_end", boundary);
  pi.on("agent_before_settle", boundary);
  // A managed session compacts only through its provider's view.
  pi.on("session_before_compact", (_event, ctx) => (managed.session(ctx.sessionManager.getSessionId()) ? refuseOwnCompaction() : undefined));
  // The plan's tools install for a session once it is fully attached (`attached` above).
  const tools = registerPlanTools(pi, { session: (id) => managed.session(id), onError });
  setUp = { tools: tools.attached, deliveries: deliveries.attached };
  registerPreUser(pi, { session: (id) => managed.session(id), onError });
  // Auth plugins in Pi ask routing for an account through the same accessor our
  // OpenCode bridge plugin exposes, and read the session's turn notes there.
  installRouting({ session: (id) => managed.session(id), turnNotes: (id) => turnNotes.get(id) ?? [] });

  pi.on("session_shutdown", (_event, ctx) => {
    const id = ctx.sessionManager.getSessionId();
    starts.delete(id);
    helpers.delete(id);
    windows.delete(id);
    markers.delete(id);
    turnNotes.delete(id);
  });
  return managed;
}
