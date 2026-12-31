// A request as the part already sent plus what it appends.
//
// Between two requests of a session almost nothing changes: the later one holds the
// earlier one's messages and a few new ones after them (a reply, its tool results, a new
// prompt). So a request need not be rendered from its first message each time. The
// messages rendered for the last request are kept as they were sent, the new ones are
// rendered once, and the request is the two joined. What was sent goes out again as the
// same objects, so its bytes can't change.
//
// The kept messages are rendered under one compaction view, one plan generation, one
// compaction marker and one provider and model. When any of those changes, or the request
// no longer starts with the kept messages (an undo), nothing kept can be used and the
// request is rendered in full.
//
// Checking the first and the last kept message is enough because OpenCode 2.3.2 never
// rewrites a completed message in place once a later one exists: its updates touch only
// the reply being streamed and tool parts still running, and an undo deletes from the end.
// What does change earlier messages is a switch of provider or model, which lowers every
// earlier reply differently (signatures, reasoning); that is why the route is part of what
// the kept messages were rendered under.
//
// A new message needs three things to be rendered: the numbers its parts show, which
// `numberMessage` counts on from the last number given; the messages the module delivered
// with its tool results; and the notes about a plan change that follow a run's first
// prompt. The last two are the caller's to supply (`Appended`).
import { numberMessage } from "./number.ts";
import type { OpenCalls } from "./number.ts";
import type { MediaSummary } from "./media.ts";
import { renderNumbered } from "./render.ts";
import type { Clean, Message } from "./render.ts";

// What the kept messages were rendered under. A request with another one is rendered in
// full.
export type RenderedUnder = {
  // Whether the session renders from a compaction plan, and so shows numbers.
  numbered: boolean;
  view: number | null;
  generation: number | null;
  marker: string | null;
  epoch: number;
  // The plan's `signs_above`: which replies kept their own section signs.
  signsAbove?: number;
  // The provider and model the request went to, as `provider/model`. What a request may
  // carry differs by provider: Anthropic is never sent reasoning it didn't sign, which a
  // request to another provider keeps. So kept messages are reused only for the same
  // provider and model.
  route: string;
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
  // The session's last requests as they went out, oldest first, this one last.
  earlier: readonly Sent[];
  // The media measure of `sent` (media.ts), when the request was measured.
  media: MediaSummary | undefined;
};

// One request a session sent, kept after the session has sent newer ones: when it went
// out, the newest stored message it carried, the messages that went out, and what
// numbering a message appended to it needs. A fork is based on the request that was its
// head's newest when the fork was prepared (index.ts `forkBase`), and the head may have
// sent others by the time the fork first asks.
//
// Requests joined from the one before share their message objects with it, so a kept
// request usually costs one array of references. A request rendered in full holds its own
// copy of the window, which is why only a few are kept.
export type Sent = {
  at: number;
  under: RenderedUnder;
  through: string | undefined;
  sent: readonly Message[];
  next: number | undefined;
  calls: OpenCalls | undefined;
  head: Head | undefined;
  // What else went out with the request and isn't a message (the head's turn notes),
  // as the caller of `keep` gave it.
  beside: unknown;
};

// A request's system text and tools as they were sent, and the module's digest of the
// tools when its answer named one (`Surface.tools_digest`). `bytes` is the characters
// the two take in the request, when they were counted for a media limit (media.ts).
export type Head = { system: unknown; tools: unknown; digest?: string; bytes?: number };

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
  | "nothing_kept" | "route_changed" | "view_changed" | "plan_changed" | "marker_changed" | "epoch_changed" | "numbering_changed"
  | "earlier_messages_changed" | "numbers_unknown" | "result_without_call" | (string & {});

// What a plugin that holds a session's last request tells the module about the next one
// (`SurfaceBody.held`): the plan generation, compaction view and render epoch the kept
// request was rendered under, the newest stored message it covers, the numbers counting
// gives the messages this request appends (those that take any), and the first number
// still free after them. `view` is null for a session whose compaction provider has
// applied no view yet. A session that renders no numbers (no compaction provider) has
// no `next`, and its `tail` lists every appended message that has an id, with no
// numbers: the module checks that no send rides one of them. `tools` is the module's
// digest of the tools the kept request went out with, when its answer named one: a run
// whose tools differ under the same plan generation (structured output adds a tool its
// next run drops) is then answered in full. `left_out` is how many of the messages that no
// request carries (`Surface.excluded_message_ids`) the plugin knows: when the module lists more,
// the appended messages can hold a new one, so it answers in full. `signs` says that the kept
// request's plan let replies keep their own section signs (`HostPlan.signs_above`).
export type Held = {
  generation: number; view: number | null; epoch: number; through: string;
  tail: { mid: string; tags: number[] }[]; next?: number; tools?: string; left_out?: number; signs?: true;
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
  // What to tell the module, when the kept request holds a stored message and went out
  // with a known system text and tools under a known plan generation, and, for a session
  // that shows numbers, its numbers are known.
  held: Held | undefined;
  // Whether the kept request holds the stored message `id`.
  holds(id: string): boolean;
  // The media measure of the kept request's messages, when it was measured, and how
  // many messages the request starts with that the kept request sent: the measure of
  // a joined request adds only what follows them.
  media: MediaSummary | undefined;
  sentLength: number;
  // The request's messages: the ones already sent, then the appended ones rendered.
  render(clean: Clean, appended: Appended): Message[];
};

const same = (a: RenderedUnder, b: RenderedUnder): NotJoined | undefined =>
  a.route !== b.route ? "route_changed"
    : a.numbered !== b.numbered ? "numbering_changed"
    : a.view !== b.view ? "view_changed"
    : a.generation !== b.generation ? "plan_changed"
    : a.marker !== b.marker ? "marker_changed"
    : a.epoch !== b.epoch || (a.signsAbove === undefined) !== (b.signsAbove === undefined) ? "epoch_changed" : undefined;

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

// How many of a session's last requests are kept (`Sent`). A fork prepared before more
// than this many newer requests of its head has no base and is refused; its caller
// prepares a new fork, which is based on the head's newest request.
export const REQUESTS_KEPT = 8;

// How many sessions' last requests are kept. A kept request holds every message OpenCode
// handed over in the session's last request, and nothing says when a session has ended,
// so the sessions used longest ago are let go: their next request is rendered in full.
export const SESSIONS_KEPT = 64;

// The numbers counting on gives `tail`, the messages appended to a request that left
// `next` as its first free number and `open` as its unanswered calls: what each message
// shows, the numbers its own parts took, the first number free after them, and the calls
// still unanswered. Undefined numbers mean they can't be counted on from that request.
function numberTail(under: RenderedUnder, tail: readonly Message[], next: number | undefined, open: OpenCalls | undefined):
  { next: number | undefined; calls: OpenCalls; shown: (number | null)[][]; numbered: Numbered[] } | { not: NotJoined } {
  const calls: OpenCalls = new Map(open);
  const shown: (number | null)[][] = [];
  const numbered: Numbered[] = [];
  if (under.numbered && tail.length > 0) {
    if (next === undefined || open === undefined) return { not: "numbers_unknown" };
    for (const message of tail) {
      const numbers = numberMessage(message, next, calls, under.marker);
      if (!numbers) return { not: "result_without_call" };
      const first: number = next;
      numbered.push({ id: message.id, given: Array.from({ length: numbers.next - first }, (_, index) => first + index) });
      shown.push(numbers.shown);
      next = numbers.next;
    }
  }
  return { next, calls, shown, numbered };
}

// `now` is the clock a kept request is stamped with, in Unix milliseconds.
export function createStitcher(sessionsKept: number = SESSIONS_KEPT, now: () => number = Date.now, requestsKept: number = REQUESTS_KEPT) {
  const kept = new Map<string, Kept>();
  return {
    // Whether the request `handed` can be joined from what is kept for `session`, and if
    // so everything joining it needs. `under` is what this request renders under, or
    // undefined when that isn't known yet (the module hasn't been asked): the request is
    // then prepared under what the kept one was rendered under, which the module confirms
    // or not (`Held`). `route` is the provider and model this request goes to, which the
    // request itself always tells.
    prepare(session: string, under: RenderedUnder | undefined, handed: readonly Message[], route: string): Prepared | { not: NotJoined } {
      const last = kept.get(session);
      if (!last) return { not: "nothing_kept" };
      if (last.under.route !== route) return { not: "route_changed" };
      const rendersUnder = under ?? last.under;
      const changed = same(last.under, rendersUnder);
      if (changed) return { not: changed };
      const held = last.handed.length;
      if (handed.length < held || !sameMessage(handed[0], last.handed[0]) || !sameMessage(handed[held - 1], last.handed[held - 1])) {
        return { not: "earlier_messages_changed" };
      }
      const tail = handed.slice(held);
      const counted = numberTail(rendersUnder, tail, last.next, last.calls);
      if ("not" in counted) return counted;
      const { next, calls, shown, numbered } = counted;
      const { view, generation, marker, epoch } = rendersUnder;
      const through = last.handed.findLast((message) => typeof message.id === "string" && message.id !== marker)?.id;
      const tells = (!rendersUnder.numbered || (last.next !== undefined && last.calls !== undefined))
        && last.head !== undefined && generation !== null && through !== undefined;
      const tools = last.head?.digest !== undefined ? { tools: last.head.digest } : {};
      const signs = rendersUnder.signsAbove !== undefined ? { signs: true as const } : {};
      return {
        under: rendersUnder,
        head: last.head,
        tail: tail.length,
        next,
        numbered,
        held: !tells
          ? undefined
          : rendersUnder.numbered
            ? {
              generation, view, epoch, through, next: next!, ...tools, ...signs,
              tail: numbered.flatMap(({ id, given }) => (id !== undefined && given.length > 0 ? [{ mid: id, tags: given }] : [])),
            }
            : {
              generation, view, epoch, through, ...tools,
              tail: tail.flatMap((message) => (typeof message.id === "string" ? [{ mid: message.id, tags: [] }] : [])),
            },
        // A message the request rendered from rows below OpenCode's compaction marker is in
        // what went out but not in what OpenCode handed over, so both are searched: a plan
        // note after such a message is still in the kept request, and reporting it lost
        // would drop it from the next request rendered in full.
        holds: (id) => last.sent.some((message) => message.id === id) || last.handed.some((message) => message.id === id),
        media: last.media,
        sentLength: last.sent.length,
        render(clean, appended) {
          const rendered = shown.length === 0 ? tail : tail.map((message, index) => renderNumbered(message, shown[index]!, clean, rendersUnder.epoch, rendersUnder.signsAbove));
          return [...last.sent, ...appended.finish(rendered, calls)];
        },
      };
    },
    // Keep a request for the session's next one: what was handed over, what went out,
    // and the system text and tools it went out with. `next` is the first number still
    // free after it, when that is known. `beside` is kept with the request untouched.
    // `media` is the measure of what went out, when it was measured.
    keep(session: string, under: RenderedUnder, handed: readonly Message[], sent: readonly Message[], next: number | undefined, head?: Head, beside?: unknown, media?: MediaSummary) {
      const calls: OpenCalls | undefined = unanswered(handed).size === 0 ? new Map() : undefined;
      const through = handed.findLast((message) => typeof message.id === "string" && message.id !== under.marker)?.id;
      const earlier = [...(kept.get(session)?.earlier ?? []), { at: now(), under, through, sent, next, calls, head, beside }].slice(-requestsKept);
      // Set last, so the map's order is the order of use.
      kept.delete(session);
      kept.set(session, { under, handed, sent, next, calls, head, earlier, media });
      while (kept.size > sessionsKept) kept.delete(kept.keys().next().value!);
    },
    // The messages kept as handed over for `session`'s last request.
    handed: (session: string) => kept.get(session)?.handed,
    // The plan generation `session`'s last request went out under, when one is kept.
    generation: (session: string) => kept.get(session)?.under.generation,
    // The names of the tools `session`'s last request went out with, in its order, when
    // one is kept with its tools.
    toolNames: (session: string) => {
      const tools = kept.get(session)?.head?.tools;
      return tools && typeof tools === "object" ? Object.keys(tools) : undefined;
    },
    // Whether any request of `session` is kept. None is for a session that has sent
    // nothing since this plugin instance was loaded: OpenCode loads a directory's plugins
    // again after unloading them for an idle hour, and after a restart.
    keeps: (session: string) => kept.has(session),
    // The newest request `session` sent at or before `ms` (Unix milliseconds), when it
    // is still kept.
    sentBy(session: string, ms: number): Sent | undefined {
      return kept.get(session)?.earlier.findLast((request) => request.at <= ms);
    },
    // The request a session would have sent after `request` if OpenCode had handed it
    // `extra` next: `request`'s own messages, then `extra` numbered by counting on from
    // it and rendered as any appended message is. Nothing kept is changed and nothing is
    // kept for it: a fork is built from this (index.ts `forkBase`).
    after(request: Sent, extra: readonly Message[]): { head: Head | undefined; render(clean: Clean, appended: Appended): Message[] } | { not: NotJoined } {
      const counted = numberTail(request.under, extra, request.next, request.calls);
      if ("not" in counted) return counted;
      return {
        head: request.head,
        render(clean, appended) {
          const rendered = counted.shown.length === 0 ? extra : extra.map((message, index) => renderNumbered(message, counted.shown[index]!, clean, request.under.epoch, request.under.signsAbove));
          return [...request.sent, ...appended.finish(rendered, counted.calls)];
        },
      };
    },
    forget(session: string) {
      kept.delete(session);
    },
  };
}
