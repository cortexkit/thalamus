// A request as the part already sent plus what it appends.
//
// Between two requests of a session almost nothing changes: the later one holds the
// earlier one's messages and a few new ones after them (a reply, its tool results, a new
// prompt). So a request need not be rendered from its first message each time. The
// messages rendered for the last request are kept as they were sent, the new ones are
// rendered once, and the request is the two joined. What was sent goes out again as the
// same objects, so its bytes can't change.
//
// The kept messages are rendered under one compaction view, one plan generation and one
// compaction marker. When any of those changes, or the request no longer starts with the
// kept messages (an undo), nothing kept can be used and the request is rendered in full.
//
// A new message needs three things to be rendered: the numbers its parts show, which
// `numberMessage` counts on from the last number given; the messages the module delivered
// with its tool results; and the notes about a plan change that follow a run's first
// prompt. The last two are the caller's to supply (`Appended`).
import { numberMessage } from "./number.ts";
import type { OpenCalls } from "./number.ts";
import { renderNumbered } from "./render.ts";
import type { Message } from "./render.ts";

// What the kept messages were rendered under. A request with another one is rendered in
// full.
export type RenderedUnder = {
  // Whether the session renders from a compaction plan, and so shows numbers.
  numbered: boolean;
  view: number | null;
  generation: number | null;
  marker: string | null;
  epoch: number;
};

// A session's last request: the messages OpenCode handed over (`handed`) and the messages
// that went out for them (`sent`).
type Kept = {
  under: RenderedUnder;
  handed: readonly Message[];
  sent: readonly Message[];
  // The first number still free, or undefined when it isn't known (the plan the request
  // was rendered from didn't cover its newest message).
  next: number | undefined;
  // The numbers of the calls whose results the request didn't carry yet, or undefined
  // when there were such calls and their numbers aren't known.
  calls: OpenCalls | undefined;
  // The system text and the tools the request went out with, for a request joined
  // without the module sending them again.
  head: Head | undefined;
};

// A request's system text and tools as they were sent.
export type Head = { system: unknown; tools: unknown };

// The numbers one appended message was given: the message's id (a tool message has
// none), and the numbers its own parts took, in order. A tool call's number is given in
// the assistant message that holds the call.
export type Numbered = { id: string | undefined; given: number[] };

// What rendering the appended messages needs beyond their numbers.
export type Appended = {
  // The appended messages with what must be left out of them and what the module
  // delivered with their tool results, applied to messages already numbered. `calls`
  // gives the number of each call the appended messages hold, by call id.
  finish(messages: readonly Message[], calls: ReadonlyMap<string, number>): readonly Message[];
};

// Why a request can't be joined from what was kept: one of these, or the module's reason
// for answering a request in full (`Surface.held`).
export type NotJoined =
  | "nothing_kept" | "view_changed" | "plan_changed" | "marker_changed" | "epoch_changed" | "numbering_changed"
  | "earlier_messages_changed" | "numbers_unknown" | "result_without_call" | (string & {});

// What a plugin that holds a session's last request tells the module about the next one
// (`SurfaceBody.held`): the plan generation, compaction view and render epoch the kept
// request was rendered under, the newest stored message it covers, the numbers counting
// gives the messages this request appends (those that take any), and the first number
// still free after them. `view` is null for a session whose compaction provider has
// applied no view yet.
export type Held = {
  generation: number; view: number | null; epoch: number; through: string;
  tail: { mid: string; tags: number[] }[]; next: number;
};

// A request that can be joined from the kept one: the appended messages and their
// numbers, worked out from the request alone, before anything is rendered or asked.
export type Prepared = {
  under: RenderedUnder;
  // The system text and tools the kept request went out with.
  head: Head | undefined;
  // How many messages the request appends.
  tail: number;
  // The first number still free after them, when numbers are known.
  next: number | undefined;
  numbered: readonly Numbered[];
  // What to tell the module, when the session shows numbers and the kept request holds
  // a stored message and went out with a known system text and tools.
  held: Held | undefined;
  // Whether the kept request holds the stored message `id`.
  holds(id: string): boolean;
  // The request's messages: the ones already sent, then the appended ones rendered.
  render(clean: (text: string) => string, appended: Appended): Message[];
};

const same = (a: RenderedUnder, b: RenderedUnder): NotJoined | undefined =>
  a.numbered !== b.numbered ? "numbering_changed"
    : a.view !== b.view ? "view_changed"
    : a.generation !== b.generation ? "plan_changed"
    : a.marker !== b.marker ? "marker_changed"
    : a.epoch !== b.epoch ? "epoch_changed" : undefined;

// Whether two request messages are the same stored message, told from what can be
// compared at once: its role, its id, and for a message without one (a tool result, a
// note OpenCode adds) how many parts it has and the first part's call id.
function sameMessage(a: Message | undefined, b: Message | undefined) {
  if (!a || !b || a.role !== b.role || a.id !== b.id) return false;
  if (typeof a.id === "string") return true;
  const first = (message: Message) => (typeof message.content === "string" ? undefined : (message.content[0] as { id?: string } | undefined)?.id);
  const count = (message: Message) => (typeof message.content === "string" ? 1 : message.content.length);
  return count(a) === count(b) && first(a) === first(b);
}

// The calls of `messages` that take a number and whose result `messages` doesn't hold.
function unanswered(messages: readonly Message[]) {
  const open = new Set<string>();
  for (const message of messages) {
    if (typeof message.content === "string") continue;
    for (const part of message.content) {
      if (part.type === "tool-call" && part.providerExecuted !== true && message.role === "assistant") open.add(part.id);
      else if (part.type === "tool-result") open.delete(part.id);
    }
  }
  return open;
}

// How many sessions' last requests are kept. A kept request holds every message OpenCode
// handed over in the session's last request, and nothing says when a session has ended,
// so the sessions used longest ago are let go: their next request is rendered in full.
export const SESSIONS_KEPT = 64;

export function createStitcher(sessionsKept: number = SESSIONS_KEPT) {
  const kept = new Map<string, Kept>();
  return {
    // Whether the request `handed` can be joined from what is kept for `session`, and if
    // so everything joining it needs. `under` is what this request renders under, or
    // undefined when that isn't known yet (the module hasn't been asked): the request is
    // then prepared under what the kept one was rendered under, which the module confirms
    // or not (`Held`).
    prepare(session: string, under: RenderedUnder | undefined, handed: readonly Message[]): Prepared | { not: NotJoined } {
      const last = kept.get(session);
      if (!last) return { not: "nothing_kept" };
      const rendersUnder = under ?? last.under;
      const changed = same(last.under, rendersUnder);
      if (changed) return { not: changed };
      const held = last.handed.length;
      if (handed.length < held || !sameMessage(handed[0], last.handed[0]) || !sameMessage(handed[held - 1], last.handed[held - 1])) {
        return { not: "earlier_messages_changed" };
      }
      const tail = handed.slice(held);
      let next = last.next;
      const calls: OpenCalls = new Map(last.calls);
      const shown: (number | null)[][] = [];
      const numbered: Numbered[] = [];
      if (rendersUnder.numbered && tail.length > 0) {
        if (next === undefined || last.calls === undefined) return { not: "numbers_unknown" };
        for (const message of tail) {
          const numbers = numberMessage(message, next, calls, rendersUnder.marker);
          if (!numbers) return { not: "result_without_call" };
          const first = next;
          numbered.push({ id: message.id, given: Array.from({ length: numbers.next - first }, (_, index) => first + index) });
          shown.push(numbers.shown);
          next = numbers.next;
        }
      }
      const { view, generation, marker, epoch } = rendersUnder;
      const through = last.handed.findLast((message) => typeof message.id === "string" && message.id !== marker)?.id;
      const tells = rendersUnder.numbered && last.next !== undefined && last.calls !== undefined
        && last.head !== undefined && generation !== null && through !== undefined;
      return {
        under: rendersUnder,
        head: last.head,
        tail: tail.length,
        next,
        numbered,
        held: tells
          ? {
            generation, view, epoch, through, next: next!,
            tail: numbered.flatMap(({ id, given }) => (id !== undefined && given.length > 0 ? [{ mid: id, tags: given }] : [])),
          }
          : undefined,
        holds: (id) => last.handed.some((message) => message.id === id),
        render(clean, appended) {
          const rendered = shown.length === 0 ? tail : tail.map((message, index) => renderNumbered(message, shown[index]!, clean, rendersUnder.epoch));
          return [...last.sent, ...appended.finish(rendered, calls)];
        },
      };
    },
    // Keep a request for the session's next one: what was handed over, what went out,
    // and the system text and tools it went out with. `next` is the first number still
    // free after it, when that is known.
    keep(session: string, under: RenderedUnder, handed: readonly Message[], sent: readonly Message[], next: number | undefined, head?: Head) {
      // Set last, so the map's order is the order of use.
      kept.delete(session);
      kept.set(session, { under, handed, sent, next, calls: unanswered(handed).size === 0 ? new Map() : undefined, head });
      while (kept.size > sessionsKept) kept.delete(kept.keys().next().value!);
    },
    // The messages kept as handed over for `session`'s last request.
    handed: (session: string) => kept.get(session)?.handed,
    // The newest stored message `session`'s last request carried (a compaction marker
    // isn't one), or undefined when nothing is kept or it carried none.
    through(session: string): string | undefined {
      const last = kept.get(session);
      return last?.handed.findLast((message) => typeof message.id === "string" && message.id !== last.under.marker)?.id;
    },
    // The request `session` would send next if OpenCode handed it `extra` after the
    // messages of its last request, prepared as that request would be. Nothing kept is
    // changed, and nothing is kept for it: a fork is built from this (index.ts
    // `forkBase`), and the session's own next request must still find what it left.
    ahead(session: string, extra: readonly Message[]): Prepared | { not: NotJoined } {
      const last = kept.get(session);
      if (!last) return { not: "nothing_kept" };
      return this.prepare(session, undefined, [...last.handed, ...extra]);
    },
    forget(session: string) {
      kept.delete(session);
    },
  };
}

export type Stitcher = ReturnType<typeof createStitcher>;
