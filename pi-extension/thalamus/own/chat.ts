// Model requests of chats that a person runs in their own Pi.
//
// It follows the same rules as the plugin in a person's own OpenCode
// (opencode2-plugin/thalamus/own/chat.ts, which gives the reasons): the app stays in charge
// of its request, an ordinary request asks nobody, and a chat goes on when CortexKit is
// away. Two things are simpler in Pi. It hands an extension its whole chat, so nothing has
// to be read back from behind a compaction marker. And its system text is set once for each
// prompt, so the guidance is too (`guided`).
import { randomUUID } from "node:crypto";
import type { EntryReader, PiHelpers } from "../head/step.ts";
import { activeRows, libraryClean, rowsAfter } from "../head/step.ts";
import { createAsks } from "../head/asks.ts";
import { afterMarker, createMarker, markerDetails } from "../head/marker.ts";
import type { BoundaryEvent } from "../head/marker.ts";
import { inserted, renderWithPlan, UNRECORDED_RENDER_EPOCH } from "../head/plan.ts";
import type { Clean, FailedEdit, Row } from "../head/plan.ts";
import { createJoiner, lastListed } from "../head/stitch.ts";
import type { Prepared } from "../head/stitch.ts";
import type { AgentMessage, BoundaryResult, ExtensionContext, PiModel } from "../host.ts";
import { failure } from "../shim/deadline.ts";
import type { HostPlan, PlanInsert, PlanItem } from "../wire.ts";
import { createPatience } from "./patience.ts";
import type { Waits } from "./patience.ts";
import type { SavedView, SavedViews } from "./saved.ts";
import { neverSent } from "./wire.ts";
import type { OwnCall, OwnOpened, OwnRenderedBody, OwnStep, OwnStepBody } from "./wire.ts";
import { asRecord, DISPLAY } from "./rows/shared.ts";

// How long a report about a request that has gone may take. Nothing waits for it.
const REPORT_MS = 10_000;

export const VIEW_STALE = "cortexkit_view_stale";
export const VIEW_STALE_TEXT = "CortexKit can't match this chat's summaries to its messages right now, "
  + "and sending the whole chat could cost a lot. Start CortexKit and send your message again.";

const codeOf = (error: unknown) => (error as { code?: unknown } | null | undefined)?.code;

// Match the module's personal Pi index and its byte budget without changing Pi's entries.
export function withoutToolDetails(rows: Row[]): Row[] {
  return rows.map((row) => {
    const entry = row.entry;
    if (entry.type !== "message" || entry.message.role !== "toolResult") return row;
    const details = asRecord(entry.message.details);
    if (!details || !Object.hasOwn(details, DISPLAY)) return row;
    const others = { ...details };
    delete others[DISPLAY];
    const message = { ...entry.message };
    if (Object.keys(others).length) message.details = others as typeof message.details;
    else delete (message as { details?: unknown }).details;
    return { ...row, entry: { ...entry, message } };
  });
}

// What a request needs of Pi's context.
export type Asker = { readonly sessionManager: EntryReader & { getSessionId(): string }; readonly model?: Pick<PiModel, "provider" | "id"> & Partial<Pick<PiModel, "contextWindow" | "maxTokens">> | undefined };

export type OwnOptions = {
  call: OwnCall;
  // Opens a chat ahead of its first request (link.ts).
  open: (session: string, ms: number) => Promise<OwnOpened>;
  saved: SavedViews;
  helpers: () => Promise<PiHelpers>;
  clean?: () => Promise<Clean>;
  waits?: Partial<Waits>;
  now?: () => number;
  // The thinking level Pi sends the chat's requests with.
  effort?: () => string | undefined;
  // How much room Pi's own compaction keeps free in the model's window, or undefined when the
  // person switched it off.
  reserve?: () => number | undefined;
  onError?: (error: unknown) => void;
};

// What the module last said about a chat, and the chat's last request. `history` is
// undefined until the module said something, and again after it told that something changed.
// `told` says that `guidance` is the module's word and not only what was kept.
// `given_back` is when the answer was asked for that gave the history to Pi.
// `head` are the messages that go in front of a history that Pi keeps.
// While `away` is true, the chat has Pi's own tools (./tools.ts).
type Chat = {
  away?: boolean;
  history: "app" | "view" | undefined; given_back?: number; guidance: string | undefined; told: boolean; head: readonly PlanInsert[];
  joiner: ReturnType<typeof createJoiner>; marker: ReturnType<typeof createMarker>;
};

export function createOwnChats({ call, open, saved, helpers, clean = libraryClean, waits, now = () => performance.now(), effort = () => undefined, reserve = () => undefined, onError = () => {} }: OwnOptions) {
  const patience = createPatience(waits, now);
  const asks = createAsks();
  const chats = new Map<string, Chat>();

  async function chatOf(session: string): Promise<Chat> {
    const { toMessages } = await helpers();
    let chat = chats.get(session);
    if (!chat) chats.set(session, chat = {
      history: undefined, guidance: undefined, told: false, head: [], joiner: createJoiner(toMessages, (messages) => messages as AgentMessage[]),
      marker: createMarker({ connection: { marker: () => call("/own/marker", { session_id: session, asked: true }, REPORT_MS) }, onError }),
    });
    return chat;
  }

  function tell(chat: Chat, guidance: string | null | undefined) {
    chat.guidance = guidance || undefined;
    chat.told = true;
  }

  // Asks the module about a request. No answer and a refusal are the same for the person:
  // the request goes out without the module.
  async function ask(chat: Chat, body: Omit<OwnStepBody, "wait_ms">): Promise<Exclude<OwnStep, { refused: string }> | undefined> {
    try {
      const step = await patience.ask(chat.history === undefined ? "first" : "step", (ms) => call("/own/step", { ...body, wait_ms: ms }, ms));
      chat.away = false;
      if ("refused" in step) {
        onError(Object.assign(new Error(step.message ?? step.refused), { code: step.refused }));
        return undefined;
      }
      if (step.history !== "app" && step.history !== "view") throw failure("cortexkit_step_unknown");
      return step;
    } catch (error) {
      onError(error);
      return undefined;
    }
  }

  // The messages the request goes out with, or undefined for Pi's own. It throws
  // `VIEW_STALE` for a request that must not go out: Pi sends its own messages when a
  // handler throws, so the caller has to stop the turn (`stopped`).
  async function context(event: { messages: readonly AgentMessage[] }, ctx: Asker): Promise<AgentMessage[] | undefined> {
    const started = now();
    const manager = ctx.sessionManager;
    const session = manager.getSessionId();
    const chat = await chatOf(session);
    const leaf = manager.getLeafId() ?? undefined;
    const selection = JSON.stringify([ctx.model?.provider, ctx.model?.id, effort()]);
    const report: Omit<OwnRenderedBody, "elapsed_ms"> = { session_id: session, wait_ms: 0, view_version: null, went: "app", asked: { bytes: 0 } };
    if (leaf !== undefined) report.leaf = leaf;
    const done = (went: OwnRenderedBody["went"], view: number | null, messages: AgentMessage[] | undefined) => {
      report.went = went;
      report.view_version = view;
      const body = { ...report, elapsed_ms: now() - started };
      setTimeout(() => void Promise.resolve().then(() => call("/own/step/rendered", body, REPORT_MS)).then((answer) => {
        if (typeof answer?.marker === "string") chat.marker.install({ marker: answer.marker });
      }).catch(() => {}), 0);
      return messages;
    };

    const own = () => done("app", null, chat.head.length > 0 ? [...chat.head.map(inserted), ...event.messages] as AgentMessage[] : undefined);

    // Pi keeps its own history here, so the module is asked once for each prompt, to hear
    // whether that changed.
    if (chat.history === "app" && !chat.away && event.messages.at(-1)?.role === "toolResult") return own();

    let prepared: Prepared | { not: string };
    try {
      prepared = chat.joiner.prepare((at) => {
        const after = rowsAfter(manager, at);
        if (!("not" in after)) after.rows = withoutToolDetails(after.rows);
        return after;
      });
    } catch {
      prepared = { not: "not_held" };
    }
    const fresh = "not" in prepared ? [] : prepared.fresh.map((row) => (row.entry.type === "message" ? row.entry.message : row.entry));
    const decided = asks.decide(session, fresh, !("not" in prepared), selection);
    report.asked = decided.must === undefined ? { bytes: decided.bytes } : { must: decided.must, bytes: decided.bytes };
    if (chat.history === "view" && !chat.away && decided.must === undefined && !("not" in prepared) && asks.acts(session)) {
      const messages = await joined(chat, prepared);
      asks.sent(session, decided, undefined, selection);
      return done("joined", prepared.kept.version, messages);
    }

    let held = "not" in prepared ? undefined : prepared.held;
    let stale: unknown;
    // Asked again when the view can't be put on this request and the module then serves it
    // differently: without the edit that failed, or without the view.
    for (let round = 0; round < 3; round++) {
      const body: Omit<OwnStepBody, "wait_ms"> = { request: randomUUID(), session_id: session, at_ms: Date.now() };
      if (ctx.model?.provider) body.provider = ctx.model.provider;
      if (ctx.model?.id) body.model = ctx.model.id;
      if (ctx.model?.contextWindow) {
        body.context = ctx.model.contextWindow;
        const free = reserve();
        if (free !== undefined && free < body.context) body.compacts_at = body.context - free;
      }
      if (ctx.model?.maxTokens) body.output = ctx.model.maxTokens;
      const level = effort();
      if (level !== undefined) body.variant = level;
      if (leaf !== undefined) body.leaf = leaf;
      if (held !== undefined) body.held = held;
      const asked = now();
      const step = await ask(chat, body);
      report.wait_ms += now() - asked;
      if (step === undefined) break;
      report.request = body.request;
      tell(chat, step.guidance);
      if (step.history === "app") {
        chat.history = "app";
        chat.given_back = body.at_ms;
        chat.head = step.head ?? [];
        setTimeout(() => void saved.giveBack(session, body.at_ms).catch(onError), 0);
        chat.joiner.forget();
        asks.forget(session);
        return own();
      }
      chat.history = "view";
      chat.head = [];
      asks.sent(session, { ...decided, must: decided.must ?? "no_facts" }, step.asks, selection);
      try {
        if (held !== undefined && !("not" in prepared) && step.held?.same === true && step.plan === undefined) {
          return done("joined", prepared.kept.version, await joined(chat, prepared, step.held.tail));
        }
        const view = viewOf(step, chat.guidance);
        const messages = await fromView(chat, manager, view);
        setTimeout(() => void saved.write(session, view, body.at_ms).catch(onError), 0);
        return done("full", view.view, messages);
      } catch (error) {
        if (codeOf(error) !== "plan_stale") {
          onError(error);
          break;
        }
        stale = error;
        held = undefined;
        if (!(await retried(session, step.view_version, error))) break;
      }
    }

    // From here on the request goes out without the module's answer. The next one asks
    // again, so a chat finds back by itself.
    asks.forget(session);
    report.kept = true;
    delete report.request;
    if (stale === undefined && !("not" in prepared)) return done("joined", prepared.kept.version, await joined(chat, prepared));
    let lost = stale !== undefined || chat.history === "view";
    const kept = stale === undefined ? await saved.read(session, chat.given_back).catch((error) => { onError(error); lost = true; return undefined; }) : undefined;
    if (kept === undefined && !lost) return own();
    if (kept !== undefined) {
      try {
        const messages = await fromView(chat, manager, kept);
        chat.guidance ??= kept.guidance;
        return done("full", kept.view, messages);
      } catch (error) {
        if (codeOf(error) !== "plan_stale") throw error;
        onError(error);
      }
    }
    chat.joiner.forget();
    // Pi's request starts with the summary of its newest compaction, so it is short and
    // makes sense by itself.
    if (event.messages[0]?.role === "compactionSummary") return done("app", null, undefined);
    throw Object.assign(new Error(VIEW_STALE_TEXT), { code: VIEW_STALE });
  }

  // The kept request with the entries that Pi appended since: with the numbers of the module's
  // `tail`, or numbered by counting on when the module wasn't asked. The messages already sent go
  // out again as the same objects.
  async function joined(chat: Chat, prepared: Prepared, tail?: readonly PlanItem[]): Promise<AgentMessage[]> {
    const { generation, version, epoch } = prepared.kept;
    return chat.joiner.join(prepared, tail, await clean(), { generation, version, epoch }).messages;
  }

  function viewOf(step: Extract<OwnStep, { history: "view" }>, guidance: string | undefined): SavedView {
    if (!step.plan || !Number.isSafeInteger(step.generation)) throw failure("cortexkit_step_without_plan");
    return {
      generation: step.generation,
      view: Number.isSafeInteger(step.view_version) ? step.view_version! : null,
      epoch: Number.isSafeInteger(step.render_epoch) ? step.render_epoch! : UNRECORDED_RENDER_EPOCH,
      plan: step.plan as SavedView["plan"],
      guidance, marker: null, below: [],
    };
  }

  // Renders the request in full from `view` and keeps it for the next one. Entries newer
  // than the view's plan are numbered by counting on from it, as they would have been in a
  // request joined to one sent at that time, so a chat that comes back from disk goes on
  // with the bytes it sent before.
  async function fromView(chat: Chat, manager: EntryReader, view: SavedView): Promise<AgentMessage[]> {
    const { toMessages } = await helpers();
    const plan = view.plan as HostPlan;
    const rows = withoutToolDetails(activeRows(manager, plan));
    const { messages, sources, owners, last } = renderWithPlan(rows, plan, { clean: await clean(), toMessages, epoch: view.epoch });
    chat.joiner.take({
      generation: view.generation, version: view.view, epoch: view.epoch, signsAbove: plan.signs_above, through: lastListed(plan),
      rows, messages, sources, owners, last, leaf: manager.getLeafId() ?? null,
    }, undefined, undefined);
    return messages;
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

  return {
    context,
    // The system text of a run: Pi's own, then the guidance for CortexKit's tools. Pi sets
    // it once for each prompt, ahead of the chat's first request, so opening the chat tells
    // it. A chat with Pi's own tools goes without the guidance, because it explains ours.
    async guided(session: string, systemPrompt: string): Promise<string> {
      const chat = await chatOf(session);
      if (!chat.told || chat.away) {
        try {
          tell(chat, (await patience.ask("first", (ms) => open(session, ms))).guidance);
          chat.away = false;
        } catch (error) {
          onError(error);
          // Later in a chat only a call decides that (`left`). Other tools cost a new prompt cache,
          // and CortexKit also stops for a moment whenever it updates itself.
          if (neverSent(error) || String(codeOf(error)).startsWith("personal_")) chat.away = true;
          chat.guidance ??= (await saved.read(session).catch(() => undefined))?.guidance;
        }
      }
      return chat.guidance === undefined || chat.away ? systemPrompt : `${systemPrompt}\n\n${chat.guidance}`;
    },
    // The end of a turn, where Pi appends the compaction entry that the module waits for.
    async boundary(event: BoundaryEvent, manager: Asker["sessionManager"]): Promise<BoundaryResult | undefined> {
      return chats.get(manager.getSessionId())?.marker.boundary(event, manager);
    },
    // The result of a compaction that Pi is about to make: the summary of the view in use, at
    // the view's cut. Undefined when Pi has to make it by itself.
    async compaction(manager: Asker["sessionManager"], tokensBefore: number) {
      const session = manager.getSessionId();
      const send = (ms: number) => call("/own/marker", { session_id: session }, ms);
      // Pi itself looks after a chat of the history "app", so there is nothing to wait for.
      const marker = await (chats.get(session)?.history === "app" ? patience.ask("marker", send) : patience.summary(send))
        .catch((error) => { onError(error); return undefined; });
      if (!marker?.summary) return undefined;
      const kept = afterMarker(manager, marker)?.kept;
      return kept === undefined ? undefined : { summary: marker.summary, firstKeptEntryId: kept, tokensBefore, details: markerDetails(marker) };
    },
    // A reply as Pi is to store and show it: without the number that a model sometimes puts in
    // front of its text, because it sees one in front of older messages. Undefined when there
    // is nothing to take away. The newest rule stores it, which leaves the most: each request takes
    // away what its own rule does.
    async cleaned(session: string, message: AgentMessage): Promise<AgentMessage | undefined> {
      if (message.role !== "assistant" || chats.get(session)?.history !== "view") return undefined;
      const wash = await clean();
      let changed = false;
      const content = message.content.map((block) => {
        const text = block.type === "text" ? wash(block.text, true) : undefined;
        if (text === undefined || text === (block as { text: string }).text) return block;
        changed = true;
        return { ...block, text };
      });
      return changed ? { ...message, content } as AgentMessage : undefined;
    },
    // The module says that the chat's next request has something to ask for: a new view, or
    // another answer about who looks after its history.
    changed(session: string) {
      const chat = chats.get(session);
      if (chat?.history === "app") chat.history = undefined;
      asks.toolSettled(session, "module");
    },
    // Whether the chat's requests can offer CortexKit's tools. A chat without them asks at each
    // request, so it has them again soon after CortexKit answers.
    runs: (session: string) => chats.get(session)?.away !== true,
    // A call of the chat found no CortexKit.
    left(session: string) {
      const chat = chats.get(session);
      if (chat) chat.away = true;
    },
    // A call of a CortexKit tool settled, and its answer said what waits, if anything.
    toolSettled: (session: string, waits: string | undefined) => asks.toolSettled(session, waits),
    // The chat was deleted.
    async forget(session: string) {
      chats.delete(session);
      asks.forget(session);
      await saved.remove(session);
    },
  };
}

export type OwnChats = ReturnType<typeof createOwnChats>;

// Stops the turn of a request that must not go out. Pi sends its own messages when a
// context handler throws, so the turn is aborted, and an empty list keeps the chat's text
// out of a request that the abort came too late for.
export function stopped(ctx: Pick<ExtensionContext, "abort" | "ui">, error: unknown): { messages: AgentMessage[] } {
  ctx.abort();
  ctx.ui?.notify?.(codeOf(error) === VIEW_STALE ? VIEW_STALE_TEXT : "CortexKit couldn't prepare this request. Nothing was sent.", "error");
  return { messages: [] };
}
