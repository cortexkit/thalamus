import { registerHead } from "./bootstrap.ts";
import type { HeadOptions, HeadSession } from "./bootstrap.ts";
import { createAsks } from "./asks.ts";
import { MANAGED_HEAD_ENV } from "./connect.ts";
import { createEvents, registerEvents } from "./events.ts";
import { registerPreUser, registerWordlessMedia } from "./input.ts";
import { createMarker, refuseOwnCompaction } from "./marker.ts";
import type { BoundaryEvent } from "./marker.ts";
import { registerModelChanges } from "./model-change.ts";
import { createPlanNotes } from "./plan-notes.ts";
import type { PlanNotes } from "./plan-notes.ts";
import { createRecorder } from "./record.ts";
import type { Recorder } from "./record.ts";
import { createKeptRequests, modelRoute, registerForks } from "./forks.ts";
import type { MediaLimits } from "./media.ts";
import { capPayload } from "./output-cap.ts";
import { temperaturePayload } from "./temperature.ts";
import { copyCachePolicy, installRouting, registerFailureReports, validCachePolicy, validOutputCap, validTurnNotes } from "./routing.ts";
import { clearChosenTier, fastHeaders, tierPayload } from "./service-tier.ts";
import { createStep, loadPiHelpers, renderRestored } from "./step.ts";
import type { Clean } from "./plan.ts";
import type { PiHelpers } from "./step.ts";
import { createTrustCheck } from "./catalog-trust.ts";
import { parameters, registerPlanTools } from "./tools.ts";
import { createWindow, registerWindow } from "./window.ts";
import type { AgentMessage, ExtensionAPI, ExtensionContext } from "../host.ts";
import type { CachePolicy, TurnNote } from "../wire.ts";

// Composes the head-mode adapters for a Pi the Pi heads module started: attach, the
// window with its step renderer, the module's watch, compaction markers, and the plan's
// tools and system text. Whether Pi runs a turn, stopping a turn, the model a run uses
// and the messages sent to Pi are the module's, over Pi's RPC pipe, and the module reads
// the session's entries from Pi's own session file. Each adapter acts only on sessions
// the bootstrap attached; every other session is untouched.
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

// How often, and how far apart, a turn end's call to the module is tried.
const WROTE_TRIES = 3;
const WROTE_RETRY_MS = 300;

// What a test passes in place of the head's real parts: the bootstrap's options, Pi's
// helpers, the reply cleaner, an error sink, the watch's retry timing, and the step
// recorder.
export type ComposeOptions = {
  headOptions?: HeadOptions;
  loadHelpers?: () => Promise<PiHelpers>;
  clean?: () => Promise<Clean>;
  onError?: (error: unknown) => void;
  retryMs?: number;
  sleep?: (ms: number) => Promise<unknown>;
  recorder?: Recorder;
  // Under the loader: leave the process-wide routing accessor to `activate`, which the
  // loader calls once this version is the one in use. Auth plugins read that accessor for
  // every model request, so it must never point at a version that isn't serving.
  deferActivation?: boolean;
};
export type { HeadOptions };

export function registerManagedHead(pi: ExtensionAPI, {
  headOptions, loadHelpers = loadPiHelpers, clean, onError = () => {}, retryMs = 100,
  sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms)), recorder, deferActivation = false,
}: ComposeOptions = {}) {
  const models = registerModelChanges(pi, { connection: (id) => managed.session(id)?.connection });
  const head = registerHead(pi, headOptions);
   // Recording is opt-in: the folder contains the recorder's expiring switch file.
   const recordSwitchDir = (headOptions?.env ?? process.env).THALAMUS_PI_RECORD_SWITCH_DIR;
   const records = recorder ?? (recordSwitchDir ? createRecorder(recordSwitchDir, undefined, onError) : undefined);
  const helpers = new Map<string | undefined, PiHelpers>();
  const markers = new Map<string, ReturnType<typeof createMarker>>();
  // Each session's live turn notes, from the module's answer to its newest model
  // request, for the routing accessor.
  const turnNotes = new Map<string, TurnNote[]>();
  // Each session's plan notes, from the module's answers, for the routing accessor
  // (head/plan-notes.ts).
  const planNotes = new Map<string, PlanNotes>();
  // Each session's run cache policy, from the module's answer at the run's start and to
  // each of its model requests that asked, for the routing accessor's `cache()`. An
  // answer listing none clears it, and the auth plugin keeps its own settings.
  const caches = new Map<string, CachePolicy>();
  const keepCache = (id: string, policy: unknown) => {
    if (validCachePolicy(policy)) caches.set(id, copyCachePolicy(policy));
    else caches.delete(id);
  };
  // Each session's run output cap (llm-runner `max_output_tokens`), from the module's
  // answer at the run's start and to each request that asked, for the routing handle's
  // `max_output_tokens()`. An answer naming none clears it. `exactCaps` holds the sessions
  // whose cap routing resolved (`output_exact`): their requests ask for exactly the cap.
  const outputCaps = new Map<string, number>();
  const exactCaps = new Set<string>();
  // Each session's run temperature, from the same answers. Most runs have none.
  const temperatures = new Map<string, number>();
  // The sessions whose run asked for Fast on an Anthropic API key, from the same answers.
  const fastClaude = new Set<string>();
  const keepLimits = (id: string, limits: unknown) => {
    const cap = validOutputCap(limits);
    if (cap === null) outputCaps.delete(id);
    else outputCaps.set(id, cap);
    if (cap !== null && (limits as { output_exact?: unknown }).output_exact === true) exactCaps.add(id);
    else exactCaps.delete(id);
    const temperature = (limits as { temperature?: unknown } | null | undefined)?.temperature;
    if (typeof temperature === "number" && Number.isFinite(temperature)) temperatures.set(id, temperature);
    else temperatures.delete(id);
    if ((limits as { service_tier?: unknown } | null | undefined)?.service_tier === "fast") fastClaude.add(id);
    else fastClaude.delete(id);
  };
  // Each session's media limits (head/media.ts), from the module's answer at the run's
  // start and to each request it answered in full. An answer naming none clears them.
  const mediaLimits = new Map<string, MediaLimits>();
  const keepMedia = (id: string, limits: unknown) => {
    if (limits !== null && typeof limits === "object" && !Array.isArray(limits)) mediaLimits.set(id, limits as MediaLimits);
    else mediaLimits.delete(id);
  };
  // What the module said ahead about which of each session's model requests must ask it
  // (head/asks.ts): the step reports with it, the plan tools' answers and each run's
  // surface feed it.
  const asks = createAsks();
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
  let setUp: { tools: (id: string) => void; window: (ctx: ExtensionContext) => void } | undefined;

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
  // next run on, and the session window with the module's watch. Runs once per attach,
  // after the helpers loaded and before the attach counts as settled, so a run waiting on
  // it starts with the tools in place.
  function attached(id: string, ctx: ExtensionContext) {
    try {
      setUp!.tools(id);
    } catch (error) { onError(error); }
    try {
      setUp!.window(ctx);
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
    clearChosenTier(id);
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
  // A capped run's output limit on each of its model requests (head/output-cap.ts). An
  // uncapped run, or a session this composition doesn't manage, keeps Pi's request as it is.
  pi.on("before_provider_request", (event, ctx) => {
    const id = ctx?.sessionManager?.getSessionId?.();
    if (!id || !managed.session(id)) return undefined;
    const cap = outputCaps.get(id);
    const capped = cap === undefined ? undefined : capPayload(event.payload, cap, exactCaps.has(id));
    const temperature = temperatures.get(id);
    const warmed = temperature === undefined ? undefined : temperaturePayload(capped ?? event.payload, temperature);
    const changed = warmed ?? capped;
    return tierPayload(id, models.requestModel(id) ?? ctx.model, changed ?? event.payload) ?? changed;
  });
  pi.on("before_provider_headers", (event, ctx) => {
    const id = ctx?.sessionManager?.getSessionId?.();
    if (id && managed.session(id) && fastClaude.has(id)) fastHeaders(models.requestModel(id) ?? ctx.model, event.headers);
  });

  const untrusted = createTrustCheck({ env: headOptions?.env ?? process.env });
  function create(session: HeadSession & { sessionID: string }) {
    const { sessionID, connection, initial } = session;
    const marker = createMarker({ connection, onError });
    marker.install(initial ?? {});
    const notes = createPlanNotes();
    planNotes.set(sessionID, notes);
    const window = createWindow({
      onError,
      step: () => createStep({ connection, helpers: helpers.get(sessionID)!,
        onTurnNotes: (notes) => {
          const kept = validTurnNotes(notes);
          if (kept.length > 0) turnNotes.set(sessionID, kept);
          else turnNotes.delete(sessionID);
        },
        onCache: (policy) => keepCache(sessionID, policy),
        onLimits: (limits) => keepLimits(sessionID, limits),
        media: { get: () => mediaLimits.get(sessionID), set: (limits) => keepMedia(sessionID, limits) },
        planNotes: notes,
        asks, session: sessionID, models,
        ...(untrusted ? { untrusted } : {}),
        ...(clean ? { clean } : {}), ...(records ? { recorder: records } : {}) }),
      // The turn's live lifecycle and text go out before the module reads the entries
      // that store it, so a reader never sees the run end ahead of the reply it
      // streamed. A slow module costs at most a second here.
      wrote: async () => {
        await live.events(sessionID)?.queue.flush(1000);
        for (let tried = 1; ; tried += 1) {
          try {
            return await connection.wrote();
          } catch (error) {
            if (tried >= WROTE_TRIES) throw error;
            await sleep(WROTE_RETRY_MS);
          }
        }
      },
    });
    markers.set(sessionID, marker);
    // The watch ends with the window, which closes when its connection is replaced.
    const unsubscribe = subscribe(session);
    const close = window.close;
    window.close = () => { unsubscribe(); close(); windows.delete(window); };
    windows.add(window);
    return window;
  }
  // Every window this version made and hasn't closed, so `retire` can stop their watches.
  const windows = new Set<ReturnType<typeof createWindow>>();

  // One long poll per attached session. A reply newer than the last one installs the
  // marker the module asks for.
  function subscribe({ sessionID, connection, initial }: HeadSession & { sessionID: string }) {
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
          markers.get(sessionID)?.install(reply);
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
  // a user's text. Registered ahead of the window, so at a turn's end its messages are
  // named and their events queued before the window tells the module of the turn's
  // entries.
  const live = registerEvents(pi, { head: managed, create: ({ connection }) => createEvents({
    post: (payload) => connection.events(payload), identify: identifyStored,
    blockOrder: () => connection.blockOrder?.() === true,
  }) });
  const windowHooks = registerWindow(pi, { head: managed, create, onError, fenced: () => marked(),
    runOver: (id) => tools.runOver(id),
    model: (ctx) => models.requestModel(ctx.sessionManager.getSessionId()) ?? ctx.model,
    settled: (ctx) => managed.started(ctx.sessionManager.getSessionId()) });
  const boundary = (event: BoundaryEvent, ctx: ExtensionContext) => markers.get(ctx.sessionManager.getSessionId())?.boundary(event, ctx.sessionManager);
  pi.on("turn_end", boundary);
  pi.on("agent_before_settle", boundary);
  // A managed session compacts only through its provider's view.
  pi.on("session_before_compact", (_event, ctx) => (managed.session(ctx.sessionManager.getSessionId()) ? refuseOwnCompaction() : undefined));
  // The plan's tools install for a session once it is fully attached (`attached` above).
  const tools = registerPlanTools(pi, { session: (id) => managed.session(id), onError, asks, onRunCache: keepCache, onRunLimits: keepLimits, onRunMedia: keepMedia });
  setUp = { tools: tools.attached, window: windowHooks.attached };
  // Registered after the plan tools, whose request check runs first (head/forks.ts).
  const kept = createKeptRequests();
  const loaded = <Name extends "convertToLlm">(name: Name) => async () => {
    const helper = [...helpers.values()].find((pieces) => pieces[name])?.[name];
    if (!helper) throw Object.assign(new Error("pi_helper_missing"), { code: "pi_helper_missing" });
    return helper as NonNullable<PiHelpers[Name]>;
  };
  const forks = registerForks(pi, {
    connection: (id) => managed.session(id)?.connection,
    ready: managed.started,
    systemText: tools.systemText,
    requestModel: models.requestModel,
    turnNotes: (id) => turnNotes.get(id) ?? [],
    planNotes: (id) => planNotes.get(id)?.held() ?? [],
    kept,
    rebuild: async (ctx, take, surface) => {
      const { sessionManager: manager, model } = ctx;
      const helper = helpers.get(manager.getSessionId());
      if (!helper || model?.provider !== take.model.provider || model.id !== take.model.id || !Array.isArray(surface.tools)) return undefined;
      // Pi keeps its own tool order when it installs a plan (built-ins can precede
      // extension tools). Use that order, but the declarations of the effective plan.
      const tools = new Map(surface.tools.map((tool) => [tool.name, tool]));
      const order = pi.getActiveTools();
      if (tools.size !== order.length || !order.every((name) => tools.has(name))) return undefined;
      // The module checks its stored entries. Pi can have appended another entry
      // before the module sees it; check the journal's active path as well.
      const leaf = manager.getLeafId();
      const branch = manager.getBranch();
      const at = branch.findIndex((entry) => entry.id === take.at);
      if (at < 0 || branch.slice(at + 1).some((entry) => entry.type === "message" || entry.type === "custom_message"
        || entry.type === "branch_summary" || entry.type === "compaction" || entry.type === "context_edit")) return undefined;
      const last = branch[at]!;
      const reply = last.type === "message" && last.message.role === "assistant" ? last.message : undefined;
      const stored = Date.parse(last.timestamp);
      const unfinished = reply && !(stored <= take.based_at_ms && (reply.stopReason === "stop" || reply.stopReason === "length")
        && !reply.content.some((block) => block.type === "toolCall")) ? last.id : undefined;
      const messages = await renderRestored(manager, surface, helper, clean, unfinished);
      if (manager.getLeafId() !== leaf) return undefined;
      // Do not touch the live head's notes or the tools it installed after reattaching.
      const notes = createPlanNotes();
      notes.answered(surface.plan_notes, manager);
      notes.missing(messages);
      // The head's runs are forced to the plan's system text, or to "" when the plan has
      // none (head/tools.ts `before_agent_start`); never Pi's own prompt.
      const system = {
        role: "system", content: typeof surface.system_text === "string" ? surface.system_text : "",
        toolsAdded: order.map((name) => {
          const tool = tools.get(name)!;
          return { name, description: tool.description ?? "", parameters: parameters(tool) };
        }),
        timestamp: take.based_at_ms,
      } as AgentMessage;
      return {
         messages: [system, ...messages.filter((message) => message.role !== "system")], route: modelRoute(model), thinking: pi.getThinkingLevel(),
        generation: surface.generation, turnNotes: validTurnNotes(surface.turn_notes), planNotes: notes.held(),
      };
    },
    convertToLlm: loaded("convertToLlm"),
    onError,
  });
  registerPreUser(pi, { session: (id) => managed.session(id), onError });
  registerWordlessMedia(pi, { session: (id) => managed.session(id) });
  registerFailureReports(pi);
  pi.registerCommand("thalamus-resume", {
    description: "Resume an interrupted turn when instructed by Thalamus",
    async handler(args, ctx) {
      const trigger = args.trim();
      const manager = ctx.sessionManager;
      const connection = managed.session(manager.getSessionId())?.connection;
      const allowed = await connection?.restart?.({ trigger });
      if (allowed?.accepted !== true) throw new Error("thalamus_resume_not_authorized");
      // Retrying a command whose answer was lost must not start a second turn.
      if (manager.getBranch().some((entry) => entry.type === "custom_message"
        && entry.customType === "thalamus_resume" && entry.details !== null
        && typeof entry.details === "object" && "trigger" in entry.details
        && entry.details.trigger === trigger)) return;
      pi.sendMessage({ customType: "thalamus_resume", content: "", display: false, details: { trigger } },
        { triggerTurn: true });
    },
  });
  // Auth plugins in Pi ask routing for an account through the same accessor our
  // OpenCode bridge plugin exposes, and read the session's turn notes and cache policy
  // there.
  const activate = () => installRouting({ session: (id) => managed.session(id), turnNotes: (id) => turnNotes.get(id) ?? [],
    planNotes: (id) => planNotes.get(id), cache: (id) => caches.get(id), toolWait: (id) => tools.toolWait(id),
    outputCap: (id) => outputCaps.get(id), fork: forks.route, stale: models.refusal });
  if (!deferActivation) activate();

  pi.on("session_shutdown", (_event, ctx) => {
    const id = ctx.sessionManager.getSessionId();
    starts.delete(id);
    helpers.delete(id);
    markers.delete(id);
    turnNotes.delete(id);
    planNotes.delete(id);
    caches.delete(id);
    clearChosenTier(id);
    outputCaps.delete(id);
    temperatures.delete(id);
    fastClaude.delete(id);
    exactCaps.delete(id);
    mediaLimits.delete(id);
    asks.forget(id);
    kept.forget(id);
  });

  // Takes over a session an earlier version attached (the loader's switch, at a run's
  // start, with nothing in flight): opens it again, loads Pi's helpers and sets it up as
  // an attach does. Rejects if any of it fails, so the earlier version keeps serving.
  async function adopt(id: string, ctx: ExtensionContext) {
    const done = (async () => {
      await head.adopt(id, ctx);
      helpers.set(id, await loadHelpers());
      attached(id, ctx);
    })();
    starts.set(id, done.catch(() => {}));
    await done;
  }

  // Stops this version's watches and closes its connections, once a newer version serves
  // its sessions. The newer version's hooks run from now on; this one's are no longer
  // called. A fork this version is still asking (head/forks.ts) keeps the connection it
  // was asked on until its answer went to the module, so the connections close after.
  async function retire() {
    for (const window of [...windows]) window.close();
    await forks.settled();
    head.close();
  }

  return Object.assign(managed, { adopt, retire, activate });
}
