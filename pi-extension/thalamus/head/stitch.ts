// Joining a model request from the one before it.
//
// A session's requests grow by appending: between two changes of its compaction view,
// each request is the last one's messages followed by the messages of the entries Pi
// stored since. So a request can be built from what was sent last time, kept as it was,
// plus a render of only the new entries, numbered by counting on from the last number
// given (head/numbered.ts).
//
// Here that is only compared. Every request is still rendered in full from the module's
// plan, and that render goes out. After it has gone out, the request is also joined from
// the kept one and the two are compared, message by message. The outcome is reported to
// the module, which logs it (`step joined`): building requests by joining rests on this
// agreeing on live sessions first.
import { renderWithPlan } from "./plan.ts";
import type { Row, ToMessages } from "./plan.ts";
import type { AgentMessage, ContentBlock } from "../host.ts";

// How a joined request compares with the full render of the same request:
// - `not`: it couldn't be joined, and why. `nothing_kept` (the session's first rendered
//   request, or the one after a request that had no plan), `view` or `epoch` (the view or
//   the rendering rules changed, so every message is rendered again anyway), `end_gone`
//   (the last entry of the kept request is no longer among the request's entries: Pi's
//   path moved to another branch, or the view's window starts after it),
//   `result_for_sent_call` (a new tool result belongs to a call of an entry already sent,
//   so it goes between kept messages, not after them), `failed` with the `error`'s name.
// - `tail` alone: the same bytes, with that many messages appended.
// - `tail` and `differ`: the first message that differs, by its place in the request, and
//   whether it is one already sent or one of the appended ones.
export type Joined =
  | { not: string; error?: string }
  | { tail: number; differ?: { at: number; in: "sent" | "appended" } };

// A full render, as the joiner takes it: the view version and rendering rules it used,
// the entries it read in path order, the messages it answered, and the highest number
// any part has after it.
export type FullRender = {
  version: number | null;
  epoch: number;
  rows: readonly Row[];
  messages: readonly AgentMessage[];
  last: number;
};

type Kept = Pick<FullRender, "version" | "epoch" | "messages" | "last"> & { end: string };

function joined(kept: Kept | undefined, full: FullRender, clean: (text: string) => string, toMessages: ToMessages): Joined {
  if (!kept) return { not: "nothing_kept" };
  if (kept.version !== full.version) return { not: "view" };
  if (kept.epoch !== full.epoch) return { not: "epoch" };
  const end = full.rows.findLastIndex((row) => row.id === kept.end);
  if (end < 0) return { not: "end_gone" };
  const fresh = full.rows.slice(end + 1);
  // A result is rendered right after the message holding its call (head/plan.ts). One
  // whose call is in an entry already sent has no place after the kept messages.
  const calls = new Set<string>();
  for (const row of fresh) {
    const message = row.entry.type === "message" ? row.entry.message : undefined;
    if (message?.role === "assistant" && Array.isArray(message.content)) {
      for (const block of message.content as ContentBlock[]) if (block?.type === "toolCall") calls.add(block.id);
    } else if (message?.role === "toolResult" && !calls.has(message.toolCallId)) {
      return { not: "result_for_sent_call" };
    }
  }
  // A plan that keeps nothing and ends at `kept.last` renders every row as a newer one.
  const tail = renderWithPlan(fresh, { items: [], through: null, last_tag: kept.last }, { clean, toMessages, epoch: full.epoch }).messages;
  const sent = kept.messages.length;
  const length = Math.max(sent + tail.length, full.messages.length);
  for (let at = 0; at < length; at += 1) {
    const mine = at < sent ? kept.messages[at] : tail[at - sent];
    const theirs = full.messages[at];
    if (mine === theirs && mine !== undefined) continue;
    if (JSON.stringify(mine) !== JSON.stringify(theirs)) return { tail: tail.length, differ: { at, in: at < sent ? "sent" : "appended" } };
  }
  return { tail: tail.length };
}

// One session's joiner. `take(full, clean)` keeps a full render for the next request and
// answers a function that says how this request, joined from the render kept before it,
// compares with `full`; the caller runs it once the request has gone out. `forget()`
// drops what is kept, after a request that was not rendered from a plan.
export function createJoiner(toMessages: ToMessages) {
  let kept: Kept | undefined;
  return {
    take(full: FullRender, clean: (text: string) => string): () => Joined {
      const before = kept;
      const end = full.rows.at(-1)?.id;
      kept = end === undefined ? undefined
        : { version: full.version, epoch: full.epoch, messages: full.messages, last: full.last, end };
      return () => {
        try {
          return joined(before, full, clean, toMessages);
        } catch (error) {
          return { not: "failed", error: typeof (error as { code?: unknown })?.code === "string" ? (error as { code: string }).code : (error as Error)?.name ?? "Error" };
        }
      };
    },
    forget() { kept = undefined; },
  };
}
