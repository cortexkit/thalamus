// Model requests of chats that a person runs in their own OpenCode.
//
// The app stays in charge of its request: the system text, the tools, the model and the
// options go out as OpenCode made them. The plugin adds the guidance for CortexKit's tools
// after the system text, and, when Magic Context looks after the chat's history, puts the
// messages in the form that its view gives them. The managed plugin (../index.ts) replaces
// all of it instead, which is why it isn't used here; rendering, numbering and joining are
// the same code, so both send the same bytes for the same view.
//
// An ordinary request asks nobody. It is the request before it with a reply and its tool
// results appended (../stitch.ts), and only what ../asks.ts lists makes one ask the module.
//
// The person's chat never waits for CortexKit longer than it must, and never breaks because
// CortexKit is away. Without an answer a request goes out, in this order of preference:
//
// 1. joined to the chat's last request, under the view that one had;
// 2. rendered from the view saved on disk (./saved.ts), after the app was started again;
// 3. as OpenCode built it, when its messages start at a compaction marker: the marker's
//    text is the chat's summary, so the request is short and makes sense by itself;
// 4. as OpenCode built it, for a chat that never had a view.
//
// What is left is a chat whose view no longer fits and that has no marker. Sending its full
// history could cost a lot or fail, so that request stops with a sentence for the person.
import { randomUUID } from "node:crypto";
import { createAsks, followsToolResult } from "../asks.ts";
import type { MustAsk } from "../asks.ts";
import { createRowsBelow, parseRows } from "../below.ts";
import { libraryClean } from "../clean.ts";
import type { Context, SessionCompaction, SessionContext, StoredRow } from "../host.ts";
import { compareWithPlan } from "../number.ts";
import { inserted, newestId, renderWithPlan, trace, UNRECORDED_RENDER_EPOCH, withoutUnsignedReasoning } from "../render.ts";
import type { Clean, FailedEdit, Message } from "../render.ts";
import { conversionFor, restoredBelow } from "../restore.ts";
import { createStitcher } from "../stitch.ts";
import type { Prepared, RenderedUnder } from "../stitch.ts";
import { namedHere } from "./names.ts";
import { createPatience } from "./patience.ts";
import type { Waits } from "./patience.ts";
import { recentText } from "./recent.ts";
import type { SavedView, SavedViews } from "./saved.ts";
import type { PlanInsert } from "../wire.ts";
import { neverSent } from "./wire.ts";
import type { OwnCall, OwnRenderedBody, OwnStep, OwnStepBody } from "./wire.ts";

// The system text and the tools of a kept request belong to the app and are taken from the
// request at hand, so nothing of them is kept. The stitcher only needs to know that they
// aren't what stops a request from being joined.
const APPS_OWN = Object.freeze({ system: undefined, tools: undefined });

// How long a report about a request that has gone may take. Nothing waits for it.
const REPORT_MS = 10_000;

export const VIEW_STALE = "cortexkit_view_stale";

const failure = (code: string, message = code) => Object.assign(new Error(message), { code });
const stale = () => failure(VIEW_STALE, "CortexKit can't match this chat's summaries to its messages right now, "
  + "and sending the whole chat could cost a lot. Start CortexKit and send your message again.");
// All that a person sees of our summary in the chat. A model that reads the chat after this
// plugin was removed gets the sentence, too, with the whole summary behind it.
export const SUMMARIZED = "CortexKit summarized the messages above for the model. You can still read all of them here.";
const NOT_NEEDED = "CortexKit no longer needs this compaction. The chat is unchanged.";
const codeOf = (error: unknown) => (error as { code?: unknown } | null | undefined)?.code;
const markerOf = (rows: readonly StoredRow[]) => (rows[0]?.type === "compaction" ? rows[0].id : null);

type Host = { readonly session: Pick<Context["session"], "context" | "compact"> };

export type OwnOptions = {
  call: OwnCall;
  saved: SavedViews;
  clean?: () => Promise<Clean>;
  // The limits of a model as OpenCode knows them, and whether it compacts chats by itself.
  limits?: (model: SessionContext["model"]) => Promise<{ context: number; output: number } | undefined>;
  compacts?: () => Promise<boolean>;
  waits?: Partial<Waits>;
  now?: () => number;
  onError?: (error: unknown) => void;
};

// What the module last said about a chat. `history` is undefined until it said something,
// and again after it told that something changed.
// `head` are the messages that go in front of a history that the app keeps.
// While `away` is true, the chat's requests go out with OpenCode's own tools (./tools.ts).
// `given_back` is when the answer was asked for that gave the history to the app.
// `running` says that a turn made a request and OpenCode hasn't reported its end.
type Chat = { history: "app" | "view" | undefined; given_back?: number; guidance: string | undefined; head: PlanInsert[]; away?: boolean; running?: boolean };

export function createOwnChats({ call, saved, clean = libraryClean, limits = async () => undefined, compacts = async () => false, waits, now = () => performance.now(), onError = () => {} }: OwnOptions) {
  const patience = createPatience(waits, now);
  // Only the last request: forks of a personal chat are chats of their own.
  const stitcher = createStitcher(undefined, undefined, 1);
  const asks = createAsks({ hostTools: true });
  const rowsBelow = createRowsBelow((body) => patience.ask("step", (ms) => call("/own/rows", body, ms)));
  const chats = new Map<string, Chat>();
  // The chats that OpenCode was asked to compact, until it does. Its hook doesn't say whose
  // compaction it is.
  const wanted = new Set<string>();
  // Markers that the module named while the chat's turn was still running.
  const due = new Map<string, string>();

  function chatOf(session: string): Chat {
    let chat = chats.get(session);
    if (!chat) chats.set(session, chat = { history: undefined, guidance: undefined, head: [] });
    return chat;
  }

  // Asks the module about a request. No answer and a refusal are the same for the person:
  // the request goes out without the module.
  async function ask(chat: Chat, body: Omit<OwnStepBody, "wait_ms">): Promise<Exclude<OwnStep, { refused: string }> | undefined> {
    const first = chat.history === undefined;
    try {
      const step = await patience.ask(first ? "first" : "step", (ms) => call("/own/step", { ...body, wait_ms: ms }, ms));
      chat.away = false;
      if ("refused" in step) {
        onError(failure(step.refused, step.message));
        return undefined;
      }
      if (step.history !== "app" && step.history !== "view") throw failure("cortexkit_step_unknown");
      return step;
    } catch (error) {
      onError(error);
      // Later in a chat only a call decides that (`left`). Other tools cost a new prompt cache,
      // and CortexKit also stops for a moment whenever it updates itself.
      if (first && (neverSent(error) || String(codeOf(error)).startsWith("personal_"))) chat.away = true;
      return undefined;
    }
  }

  // Tells the module about a request that has gone. The module may answer with a marker that
  // OpenCode should write. A report that doesn't arrive is no fault: the next request tells
  // the module where the chat is.
  async function tell(ctx: Host, body: OwnRenderedBody) {
    const answer = await call("/own/step/rendered", body, REPORT_MS).catch(() => undefined);
    if (typeof answer?.marker !== "string" || answer.marker === "") return;
    due.set(body.session_id, answer.marker);
    if (chats.get(body.session_id)?.running !== true) await writeMarker(ctx, body.session_id);
  }

  // Has OpenCode write the marker that is due. The person can have changed what looks after the
  // chat while its turn was running, and OpenCode draws a compaction that can't be made as an
  // error in the chat. So the module is asked first. It names a marker again that it still
  // wants later.
  async function writeMarker(ctx: Host, session: string) {
    const id = due.get(session);
    if (id === undefined) return;
    due.delete(session);
    const answer = await call("/own/marker", { session_id: session, asked: true }, REPORT_MS).catch(() => undefined);
    if (!answer?.summary) return;
    wanted.add(session);
    try {
      await ctx.session.compact({ sessionID: session, id, delivery: "queue" } as Parameters<Host["session"]["compact"]>[0]);
    } catch (error) {
      wanted.delete(session);
      throw error;
    }
  }

  async function context(ctx: Host, event: SessionContext): Promise<void> {
    const started = now();
    const session = event.sessionID;
    const chat = chatOf(session);
    chat.running = true;
    const handed: readonly Message[] = event.messages;
    const route = `${event.model?.providerID ?? ""}/${event.model?.id ?? ""}`;
    const selection = `${route}@${event.model?.variant ?? "default"}`;
    const prepared = stitcher.prepare(session, undefined, handed, route);
    const joinable = !("not" in prepared) && prepared.held !== undefined;
    const appended = joinable ? handed.slice(handed.length - (prepared as Prepared).tail) : [];
    const report: Omit<OwnRenderedBody, "elapsed_ms"> = {
      session_id: session, wait_ms: 0, view_version: null, went: "app", asked: { bytes: 0 },
    };
    const newest = newestId(handed);
    if (newest !== undefined) report.newest = newest;
    const done = (went: OwnRenderedBody["went"], view: number | null = null) => {
      report.went = went;
      report.view_version = view;
      const body = { ...report, elapsed_ms: now() - started };
      setTimeout(() => void tell(ctx, body).catch(onError), 0);
    };

    // The app keeps its own history here, so the module is asked once for each prompt, to
    // hear whether that changed.
    if (chat.history === "app" && !chat.away && handed.at(-1)?.role === "tool") {
      lead(event, chat.head);
      guide(event, chat.guidance);
      return done("app");
    }
    const decided: { must: MustAsk | undefined; bytes: number } = asks.decide(session, appended, joinable, selection);
    report.asked = decided.must === undefined ? { bytes: decided.bytes } : { must: decided.must, bytes: decided.bytes };
    if (chat.history === "view" && !chat.away && decided.must === undefined && joinable && asks.acts(session)) {
      await join(event, handed, prepared as Prepared);
      asks.sent(session, decided, undefined, selection);
      guide(event, chat.guidance);
      return done("joined", (prepared as Prepared).under.view);
    }

    let held = joinable ? (prepared as Prepared).held : undefined;
    let misfit: unknown;
    // Asked again when the view can't be put on this request and the module then serves it
    // differently: without the edit that failed, or without the view.
    for (let round = 0; round < 3; round++) {
      const body: Omit<OwnStepBody, "wait_ms"> = { request: randomUUID(), session_id: session, at_ms: Date.now() };
      if (event.model?.providerID) body.provider = event.model.providerID;
      if (event.model?.id) body.model = event.model.id;
      if (event.model?.variant) body.variant = event.model.variant;
      if (newest !== undefined) body.newest = newest;
      const size = await limits(event.model).catch((error) => { onError(error); return undefined; });
      if (size !== undefined) {
        body.context = size.context;
        body.output = size.output;
      }
      if (await compacts().catch((error) => { onError(error); return false; })) body.compacts = true;
      if (followsToolResult(appended)) body.after_tool = true;
      if (held !== undefined) {
        body.held = held;
        body.fresh_results = appended.some((message) => message.role === "tool");
      }
      const asked = now();
      const step = await ask(chat, body);
      report.wait_ms += now() - asked;
      if (step === undefined) break;
      report.request = body.request;
      chat.guidance = typeof step.guidance === "string" && step.guidance !== "" ? namedHere(step.guidance) : undefined;
      if (step.history === "app") {
        chat.history = "app";
        chat.given_back = body.at_ms;
        chat.head = step.head ?? [];
        setTimeout(() => void saved.giveBack(session, body.at_ms).catch(onError), 0);
        stitcher.forget(session);
        asks.forget(session);
        lead(event, chat.head);
        guide(event, chat.guidance);
        return done("app");
      }
      chat.history = "view";
      chat.head = [];
      asks.sent(session, { ...decided, must: decided.must ?? "no_facts" }, step.asks, selection);
      if (held !== undefined && step.held?.same === true && step.plan === undefined) {
        await join(event, handed, prepared as Prepared);
        guide(event, chat.guidance);
        return done("joined", (prepared as Prepared).under.view);
      }
      try {
        const view = await full(ctx, event, handed, step, body.at_ms, route, chat.guidance, report);
        guide(event, chat.guidance);
        return done("full", view);
      } catch (error) {
        if (codeOf(error) !== "plan_stale") {
          // The module or the app's store went away in the middle.
          onError(error);
          break;
        }
        misfit = error;
        held = undefined;
        if (!(await retried(session, step.view_version, error))) break;
      }
    }

    // From here on the request goes out without the module's answer. The next one asks
    // again, so a chat finds back by itself.
    asks.forget(session);
    report.kept = true;
    delete report.request;
    if (misfit === undefined && !("not" in prepared)) {
      await join(event, handed, prepared);
      guide(event, chat.guidance);
      return done("joined", prepared.under.view);
    }
    let lost = misfit !== undefined || chat.history === "view";
    const kept = misfit === undefined ? await saved.read(session, chat.given_back).catch((error) => { onError(error); lost = true; return undefined; }) : undefined;
    if (kept === undefined && !lost) {
      lead(event, chat.head);
      guide(event, chat.guidance);
      return done("app");
    }
    const rows = await ctx.session.context({ sessionID: session });
    const marker = markerOf(rows);
    if (kept?.marker === marker) {
      try {
        await fromView(event, handed, rows, kept, route);
        guide(event, kept.guidance);
        return done("full", kept.view);
      } catch (error) {
        if (codeOf(error) !== "plan_stale") throw error;
        onError(error);
      }
    }
    stitcher.forget(session);
    if (marker !== null) return done("app");
    throw stale();
  }

  // Joins the request to the chat's last one. The messages already sent go out again as the
  // same objects.
  async function join(event: SessionContext, handed: readonly Message[], prepared: Prepared) {
    const messages = prepared.render(await clean(), { finish: (tail) => withoutUnsignedReasoning(tail, event.model?.providerID, event.model?.id) });
    event.messages = messages as SessionContext["messages"];
    stitcher.keep(event.sessionID, prepared.under, handed, messages, prepared.next, APPS_OWN);
  }

  // Renders the request in full from the module's answer, and saves the view for the time
  // when the module can't be asked.
  async function full(ctx: Host, event: SessionContext, handed: readonly Message[], step: Extract<OwnStep, { history: "view" }>,
    asked_at: number, route: string, guidance: string | undefined, report: { differ?: OwnRenderedBody["differ"] }): Promise<number | null> {
    if (!step.plan || !Number.isSafeInteger(step.generation)) throw failure("cortexkit_step_without_plan");
    const session = event.sessionID;
    const rows = await ctx.session.context({ sessionID: session });
    const marker = markerOf(rows);
    const view: SavedView = {
      generation: step.generation,
      view: Number.isSafeInteger(step.view_version) ? step.view_version! : null,
      epoch: Number.isSafeInteger(step.render_epoch) ? step.render_epoch! : UNRECORDED_RENDER_EPOCH,
      plan: step.plan,
      guidance,
      marker,
      below: marker === null ? [] : (await rowsBelow(session, marker, step.view_version)).texts,
    };
    await fromView(event, handed, rows, view, route);
    // Later requests take their numbers from counting on, so each full render checks that
    // counting still gives the module's numbers.
    const compared = compareWithPlan(trace(handed, rows), step.plan, marker);
    if (compared.differ) report.differ = { mid: compared.differ.mid, part: compared.differ.part };
    setTimeout(() => void saved.write(session, view, asked_at).catch(onError), 0);
    return view.view;
  }

  // Renders the request from `view` and keeps it for the next one. The view's plan covers
  // the messages up to `plan.through`. Messages after it are appended to it, as they would
  // have been to a request sent at that time, so a chat that comes back from disk goes on
  // with the bytes it sent before.
  async function fromView(event: SessionContext, handed: readonly Message[], rows: readonly StoredRow[], view: SavedView, route: string) {
    const below = parseRows(view.below);
    const restored = restoredBelow(below, event.model, conversionFor(view.epoch));
    const all = [...below, ...rows];
    const messages = [...restored, ...handed];
    const place = new Map(all.map((row, index) => [row.id, index]));
    const through = view.plan.through === undefined ? undefined : place.get(view.plan.through);
    if (view.plan.through !== undefined && through === undefined) throw failure("plan_stale", `the view covers ${view.plan.through}, which the chat no longer has`);
    const covered = through === undefined ? messages.length
      : trace(messages, all).findLastIndex(({ owner }) => owner !== null && place.get(owner)! <= through) + 1;
    const head = handed.slice(0, Math.max(0, covered - restored.length));
    const signs = view.plan.signs_above;
    const under: RenderedUnder = {
      numbered: true, view: view.view, generation: view.generation, marker: view.marker, epoch: view.epoch, route,
      ...(signs !== undefined ? { signsAbove: signs } : {}),
    };
    const rendered = renderWithPlan([...restored, ...head], all, view.plan, await clean(), view.epoch);
    const sent = withoutUnsignedReasoning(rendered, event.model?.providerID, event.model?.id);
    if (head.length === handed.length) {
      event.messages = sent as SessionContext["messages"];
      stitcher.keep(event.sessionID, under, handed, sent, view.plan.last_tag + 1, APPS_OWN);
      return;
    }
    stitcher.keep(event.sessionID, under, head, sent, view.plan.last_tag + 1, APPS_OWN);
    const prepared = stitcher.prepare(event.sessionID, under, handed, route);
    if ("not" in prepared) {
      stitcher.forget(event.sessionID);
      throw failure("plan_stale", `the messages after the view can't be appended: ${prepared.not}`);
    }
    await join(event, handed, prepared);
  }

  // Tells the module about a view edit that this request couldn't carry, and answers whether
  // it serves the view differently now.
  async function retried(session: string, view: number | undefined, error: unknown): Promise<boolean> {
    const edit = (error as { edit?: FailedEdit }).edit;
    if (view === undefined || !edit?.mid || !edit.part) return false;
    try {
      const answer = await patience.ask("step", (ms) => call("/own/step/render_failed", { session_id: session, view_version: view, edit }, ms));
      return answer?.retry === true;
    } catch {
      return false;
    }
  }

  function lead(event: SessionContext, head: readonly PlanInsert[]) {
    if (head.length > 0) event.messages = [...head.map(inserted), ...event.messages] as SessionContext["messages"];
  }

  function guide(event: SessionContext, guidance: string | undefined) {
    // It explains tools that the request doesn't have then.
    if (guidance !== undefined && !chats.get(event.sessionID)?.away) event.system = [...event.system, { type: "text", text: guidance }];
  }

  // OpenCode is about to compact the chat. When Magic Context looks after its history, the
  // module answers the view's whole summary, and no model call is made. OpenCode draws a
  // compaction's `summary` in the chat, so the person gets one sentence there, and the
  // summary goes into the part that only the model gets (./recent.ts), with a text copy of
  // everything after the view's cut behind it. So what OpenCode builds from the marker is a
  // complete request of its own, for the time when the view can't be used and for a person
  // who removes this plugin; every other request leaves the marker's text out. Without an answer OpenCode compacts by itself, which keeps the
  // chat usable. A compaction that only the module wanted fails instead: nobody asked for a
  // summary that a model writes and the person pays for.
  async function compaction(ctx: Host, event: SessionCompaction): Promise<void> {
    const asked = wanted.delete(event.sessionID);
    const send = (ms: number) => call("/own/marker", { session_id: event.sessionID, ...(asked ? { asked } : {}) }, ms);
    // OpenCode itself looks after a chat of the history "app", so there is nothing to wait for.
    const answer = await (chats.get(event.sessionID)?.history === "app" ? patience.ask("marker", send) : patience.summary(send))
      .catch((error) => { onError(error); return undefined; });
    if (typeof answer?.summary !== "string" || answer.summary === "") {
      // OpenCode draws the error with its stack in the chat.
      if (asked) throw Object.assign(failure("cortexkit_marker_not_needed", NOT_NEEDED), { stack: `Error: ${NOT_NEEDED}` });
      return;
    }
    const recent = await keptFrom(ctx, event.sessionID, answer.keep).catch((error) => { onError(error); return undefined; });
    event.result = {
      // Without its messages the summary is drawn in the chat, which is ugly but complete.
      ...(recent === undefined ? { summary: answer.summary } : { summary: SUMMARIZED }),
      metadata: {
        // No `keepID` means OpenCode's own choice, and one that names no message leaves `recent` alone.
        ...(recent === undefined ? (typeof answer.keep === "string" ? { keepID: answer.keep } : {})
          : { keepID: null, recent: [answer.summary, recent].filter(Boolean).join("\n\n") }),
        ...(answer.checkpoint === undefined ? {} : { cortexkit_checkpoint: answer.checkpoint }),
      },
    };
  }

  // The text of the chat's messages from `keep` on. Some can stand before OpenCode's last
  // marker, which it no longer loads.
  async function keptFrom(ctx: Host, session: string, keep: string | undefined): Promise<string> {
    if (typeof keep !== "string") return "";
    const rows = await ctx.session.context({ sessionID: session });
    const marker = markerOf(rows);
    const all = [...(marker === null ? [] : (await rowsBelow(session, marker, undefined)).rows), ...rows];
    const from = all.findIndex((row) => row.id === keep);
    if (from < 0) throw failure("cortexkit_marker_messages", `the message ${keep} isn't among the chat's messages`);
    return recentText(all.slice(from));
  }

  // A fault of this plugin must not cost the person their request. It goes out as OpenCode
  // built it, unless that would silently send the whole history of a chat that has summaries.
  async function contextOrApps(ctx: Host, event: SessionContext): Promise<void> {
    const { messages, system } = event;
    try {
      await context(ctx, event);
    } catch (error) {
      if (codeOf(error) === VIEW_STALE) throw error;
      onError(error);
      event.messages = messages;
      event.system = system;
      const session = event.sessionID;
      stitcher.forget(session);
      asks.forget(session);
      const summarized = chats.get(session)?.history === "view"
        || await saved.read(session, chats.get(session)?.given_back).then((view) => view !== undefined, () => true);
      if (!summarized) return;
      const rows = await ctx.session.context({ sessionID: session }).catch(() => []);
      if (markerOf(rows) === null) throw stale();
    }
  }

  return {
    context: contextOrApps,
    compaction,
    // The chat's turn is over, so OpenCode can write a marker that is due.
    async turnEnded(ctx: Host, session: string) {
      const chat = chats.get(session);
      if (chat) chat.running = false;
      await writeMarker(ctx, session);
    },
    // The module says that the chat's next request has something to ask for: a new view, or
    // another answer about who looks after its history.
    changed(session: string) {
      const chat = chats.get(session);
      if (chat?.history === "app") chat.history = undefined;
      asks.toolSettled(session, "module");
    },
    // Whether the chat made a request in this process.
    knows: (session: string) => chats.has(session),
    // Whether the chat's next request can offer CortexKit's tools. A chat without them asks at
    // each request, so it has them again as soon as CortexKit answers.
    runs: (session: string) => chats.get(session)?.away !== true,
    // A call of the chat found no CortexKit.
    left(session: string) { chatOf(session).away = true; },
    // A call of a CortexKit tool settled: the request with its result needn't ask.
    toolSettled: (session: string, waits: string | undefined, call?: string) => asks.toolSettled(session, waits, call),
    // The chat was deleted.
    async forget(session: string) {
      chats.delete(session);
      wanted.delete(session);
      due.delete(session);
      stitcher.forget(session);
      asks.forget(session);
      await saved.remove(session);
    },
  };
}

export type OwnChats = ReturnType<typeof createOwnChats>;
