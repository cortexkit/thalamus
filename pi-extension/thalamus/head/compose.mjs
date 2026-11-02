import { registerHead } from "./bootstrap.mjs";
import { createCut } from "./cut.mjs";
import { createDeliveryWindow, registerDeliveries } from "./deliver.mjs";
import { createEvents, registerEvents } from "./events.mjs";
import { registerPreUser } from "./input.mjs";
import { loadPiRenderer } from "./render.mjs";
import { installRouting } from "./routing.mjs";
import { registerPlanTools } from "./tools.mjs";

// Composes the head-mode adapters for a person-started Pi: attach, the window with
// its renderer and deliveries, the module's watch, and Pi's loop state. Each adapter
// acts only on sessions the bootstrap attached; every other session is untouched.
//
// A session counts as attached here only once its renderer has loaded too, so no
// hook can hand a model request to a window that cannot render the module's view.
// How many of the newest entries a live message's own entry is searched among. Pi
// stores a message as it finishes, so its entry is at or near the leaf by then.
const IDENTIFY_DEPTH = 8;

function identifyStored(message, ctx) {
  const manager = ctx?.sessionManager;
  if (!manager?.getLeafEntry) return undefined;
  let entry = manager.getLeafEntry();
  for (let depth = 0; entry && depth < IDENTIFY_DEPTH; depth += 1) {
    if (entry.type === "message" && entry.message === message) return entry.id;
    entry = manager.getEntry(entry.parentId);
  }
  return undefined;
}

export function registerManagedHead(pi, {
  headOptions, loadRenderer = loadPiRenderer, onError = () => {}, retryMs = 100,
  sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
} = {}) {
  const head = registerHead(pi, headOptions);
  const renderers = new Map();
  const windows = new Map();
  const cuts = new Map();
  const states = new Map();
  const managed = {
    session(id) {
      return renderers.has(id) ? head.session(id) : undefined;
    },
  };

  // Registered after the bootstrap's own session_start handler, so it runs once
  // the attach it started has settled.
  pi.on("session_start", async (_event, ctx) => {
    const id = ctx.sessionManager.getSessionId();
    await head.opened(id);
    if (!head.session(id) || renderers.has(id)) return;
    try {
      renderers.set(id, await loadRenderer());
    } catch (error) {
      onError(error);
      ctx.ui.notify("Thalamus did not attach; Pi is running unmanaged. Pi's own helpers could not be loaded.", "warning");
    }
  });

  function create({ pi: host, sessionID, connection, initial }) {
    // The cut and the window refer to each other: the cut waits on the window's queue
    // and installs the successor line in it; the window asks the cut which compaction
    // entries are its own.
    let window;
    const cut = createCut({ connection, onError,
      window: { queue: { idle: () => window.queue.idle() }, install: (state) => window.install(state) } });
    cut.install(initial ?? {});
    window = createDeliveryWindow({
      pi: host, initial, renderer: renderers.get(sessionID), onError,
      isOwnCompaction: (entry) => cut.isOwnCompaction(entry),
      client: {
        // The shared queue sends each message as its encoded text; the connector
        // takes the request as one value.
        // The turn's live lifecycle and text go out before the entries that store it,
        // so a reader never sees the run end ahead of the reply it streamed. A slow
        // module costs at most a second here.
        batch: async (request, encoded) => {
          await live.events(sessionID)?.queue.flush(1000);
          return connection.batch({ ...request, messages: encoded.map((text) => JSON.parse(text)) });
        },
        chunk: (request) => connection.chunk(request),
        probe: () => connection.reopen(),
      },
      open: () => connection.window({}),
      handoff: async ({ id }) => (await connection.claim({ id })).claim,
      confirmPush: ({ id, entry_id }) => connection.landed({ id, entry_id }),
      confirmInterrupt: ({ id }) => connection.claim({ id }),
    });
    windows.set(sessionID, window);
    cuts.set(sessionID, cut);
    return window;
  }

  // One long poll per attached session. A reply newer than the last one installs
  // the module's state in the window, then offers its pushes to the deliveries.
  function subscribe({ sessionID, connection, initial }, receive) {
    let closed = false;
    let seq = Number.isSafeInteger(initial?.seq) ? initial.seq : 0;
    void (async () => {
      let delay = retryMs;
      while (!closed) {
        try {
          const reply = await connection.watch({ after_seq: seq });
          if (closed) break;
          if (reply.accepted === false) throw Object.assign(new Error(reply.reason ?? "invalid_reply"), { code: reply.reason });
          delay = retryMs;
          if (!Number.isSafeInteger(reply.seq) || reply.seq <= seq) continue;
          seq = reply.seq;
          windows.get(sessionID)?.install(reply);
          cuts.get(sessionID)?.install(reply);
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

  // An appended cut is confirmed before the window hands anything newer over, so this
  // context handler is registered ahead of the window's own.
  async function settleCut(ctx) {
    const cut = cuts.get(ctx.sessionManager.getSessionId());
    if (cut) await cut.settle(ctx.sessionManager).catch(onError);
  }
  pi.on("context", (_event, ctx) => settleCut(ctx));
  // Live lifecycle and text for the module's subscribers. A message is named by the
  // entry Pi stored it under: Pi keeps the very message object in that entry, so the
  // newest few entries are searched for it by identity, never by its text. Registered
  // ahead of the deliveries, so at a turn's end its messages are named and their
  // events queued before the window hands the turn's entries over.
  const live = registerEvents(pi, { head: managed, create: ({ connection }) => createEvents({
    post: (payload) => connection.events(payload), identify: identifyStored,
  }) });
  registerDeliveries(pi, { head: managed, create, subscribe, onError });
  // Registered after the window's turn_end handler, so the turn's entries are handed
  // over before a cut is activated. A run's end confirms an appended cut too.
  const boundary = (event, ctx) => cuts.get(ctx.sessionManager.getSessionId())?.boundary(event);
  pi.on("turn_end", boundary);
  pi.on("agent_before_settle", boundary);
  pi.on("agent_settled", (_event, ctx) => settleCut(ctx));
  // Registered after the renderer's session_start handler above, so the plan's tools
  // install only for a session that is fully attached.
  registerPlanTools(pi, { session: (id) => managed.session(id), onError });
  registerPreUser(pi, { session: (id) => managed.session(id), onError });
  // Auth plugins in Pi ask routing for an account through the same accessor our
  // OpenCode bridge plugin exposes.
  installRouting({ session: (id) => managed.session(id) });

  // Pi has no status API the module can read, so the extension reports when its
  // loop starts and settles. Reports for one session go out in order.
  function report(ctx, state) {
    const id = ctx.sessionManager.getSessionId();
    const session = managed.session(id);
    if (!session) return;
    const previous = states.get(id) ?? Promise.resolve();
    states.set(id, previous.then(() => session.connection.state({ state })).catch(onError));
  }
  pi.on("agent_start", (_event, ctx) => report(ctx, "busy"));
  pi.on("agent_settled", (_event, ctx) => report(ctx, "idle"));

  pi.on("session_shutdown", (_event, ctx) => {
    const id = ctx.sessionManager.getSessionId();
    renderers.delete(id);
    windows.delete(id);
    cuts.delete(id);
    states.delete(id);
  });
  return managed;
}
