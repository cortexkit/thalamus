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
};

// What rendering the appended messages needs beyond their numbers.
export type Appended = {
  // The appended messages with what must be left out of them and what the module
  // delivered with their tool results, applied to messages already numbered.
  finish(messages: readonly Message[]): readonly Message[];
};

// Why a request can't be joined from what was kept.
export type NotJoined =
  | "nothing_kept" | "view_changed" | "plan_changed" | "marker_changed" | "epoch_changed" | "numbering_changed"
  | "earlier_messages_changed" | "numbers_unknown" | "result_without_call";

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
    // The request `handed` joined from what was kept for `session`: the messages already
    // sent, then the appended ones rendered. `tail` is how many it appends. Or why it
    // can't be joined.
    join(session: string, under: RenderedUnder, handed: readonly Message[], clean: (text: string) => string, appended: Appended):
      { messages: Message[]; tail: number } | { not: NotJoined } {
      const last = kept.get(session);
      if (!last) return { not: "nothing_kept" };
      const changed = same(last.under, under);
      if (changed) return { not: changed };
      const held = last.handed.length;
      if (handed.length < held || !sameMessage(handed[0], last.handed[0]) || !sameMessage(handed[held - 1], last.handed[held - 1])) {
        return { not: "earlier_messages_changed" };
      }
      const tail = handed.slice(held);
      let rendered: readonly Message[] = tail;
      if (under.numbered && tail.length > 0) {
        if (last.next === undefined || last.calls === undefined) return { not: "numbers_unknown" };
        const calls: OpenCalls = new Map(last.calls);
        let next = last.next;
        const numbered: Message[] = [];
        for (const message of tail) {
          const numbers = numberMessage(message, next, calls, under.marker);
          if (!numbers) return { not: "result_without_call" };
          next = numbers.next;
          numbered.push(renderNumbered(message, numbers.shown, clean, under.epoch));
        }
        rendered = numbered;
      }
      return { messages: [...last.sent, ...appended.finish(rendered)], tail: tail.length };
    },
    // Keep a request for the session's next one: what was handed over and what went out.
    // `next` is the first number still free after it, when that is known.
    keep(session: string, under: RenderedUnder, handed: readonly Message[], sent: readonly Message[], next: number | undefined) {
      // Set last, so the map's order is the order of use.
      kept.delete(session);
      kept.set(session, { under, handed, sent, next, calls: unanswered(handed).size === 0 ? new Map() : undefined });
      while (kept.size > sessionsKept) kept.delete(kept.keys().next().value!);
    },
    // The messages kept as handed over for `session`'s last request.
    handed: (session: string) => kept.get(session)?.handed,
    forget(session: string) {
      kept.delete(session);
    },
  };
}

export type Stitcher = ReturnType<typeof createStitcher>;
