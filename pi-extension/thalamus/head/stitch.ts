// Joining a model request from the one before it.
//
// A session's requests grow by appending: between two changes of its compaction view,
// each request is the last one's messages followed by the messages of the entries Pi
// stored since. So a request can be built from what was sent last time, kept as it was,
// plus a render of only the new entries.
//
// Before a request asks the module, the extension names what it holds (`held`, see
// wire.ts `StepHeld`): the plan generation, view version and render epoch of the kept
// request, the last entry its plan listed, and the numbers it counts for the new
// entries' parts (head/numbered.ts). The module answers whether that still stands, with
// the plan items of the new entries: their numbers, and the messages delivered with
// their tool results (rides). Such an answer carries no plan, and the request that goes
// out is the kept messages plus the new entries rendered from those items. A request the
// module answers in full is rendered from the plan, and its report says why it couldn't
// be joined; the module logs that (`step joined`).
import { numberAfter } from "./numbered.ts";
import { renderWithPlan, stale } from "./plan.ts";
import type { Clean, Row, ToMessages } from "./plan.ts";
import type { AgentMessage, ContentBlock } from "../host.ts";
import type { HostPlan, PlanItem, StepHeld } from "../wire.ts";

// How a request went out, as its report says:
// - `not`: it couldn't be joined, and why. `nothing_kept` (the session's first rendered
//   request, or the one after a request that had no plan), `not_held` (the extension
//   couldn't name what it holds: the kept request's last entry is no longer on Pi's
//   path, an edit of an entry it holds, or a new tool result for a call it holds, which
//   goes between kept messages, not after them), `recorded` (a recorded session renders
//   every request in full), or the module's reason for a held request that no longer
//   stands (`opencode2::short_answer` `Differs`: `view_changed`, `epoch_changed`,
//   `plan_changed`, `through_not_planned`, `tail_edited`, `numbers_differ`, ...).
// - `short` and `tail`: the request went out joined, with that many messages appended.
export type Joined =
  | { not: string; error?: string }
  | { short: true; tail: number };

// A full render, as the joiner takes it: the plan generation, view version and rendering
// rules it went out under, the last entry its plan listed (`through`), the entries it
// read in path order, the messages it answered, and the highest number any part has
// after it.
export type FullRender = {
  generation: number | null;
  version: number | null;
  epoch: number;
  // The plan's `signs_above`: which replies kept their own section signs.
  signsAbove?: number;
  through: string | null;
  rows: readonly Row[];
  messages: readonly AgentMessage[];
  // Where each message came from (head/media.ts `Provenance`), parallel to `messages`.
  sources: readonly (string | undefined)[];
  owners: readonly (string | undefined)[];
  last: number;
  // The entry Pi's path ended at when the request was read (its leaf), whatever its
  // type. It can be an entry the request shows nothing of, such as an edit that hid an
  // earlier reply.
  leaf: string | null;
};

// What the joiner keeps of the session's last request: the messages it went out with
// and what they were rendered under, `end`, the last entry it read that shows in a
// request, and `at`, the leaf the request was read at, where the next request's walk
// stops. The walk stops at `at`, not at `end`, so a request read past an edit is joined
// only while that edit is still on Pi's path: a later branch from the edited entry
// leaves the edit behind, and the entry shows again, so what was sent no longer stands.
// `unlisted` holds the numbers of the entries after `through` that went out in requests
// that didn't ask the module, counted on by the extension: the next request that asks
// names them in its `held`, so the module can still answer it short.
type Kept = Omit<FullRender, "rows" | "leaf"> & { end: string; at: string; unlisted: StepHeld["tail"] };

// What a request holds before it asks: `held`, for the module, the new entries (`fresh`)
// it would render after the kept messages, and the leaf they were read up to.
export type Prepared = { held: StepHeld; fresh: readonly Row[]; leaf: string; kept: Kept };

// The last entry a plan lists, the one a later request's `held` names: entries after it
// are the ones Pi appended since. A plan that lists none (all inserts) has none.
export function lastListed(plan: HostPlan | undefined): string | null {
  const items = plan?.items ?? [];
  for (let at = items.length - 1; at >= 0; at -= 1) {
    const item = items[at]!;
    if (item.item === "entry") return item.mid;
  }
  return null;
}

// Whether a new tool result answers a call of an entry already sent. A result is
// rendered right after the message holding its call (head/plan.ts), so such a result has
// no place after the kept messages.
function resultForSentCall(fresh: readonly Row[]): boolean {
  const calls = new Set<string>();
  for (const row of fresh) {
    const message = row.entry.type === "message" ? row.entry.message : undefined;
    if (message?.role === "assistant" && Array.isArray(message.content)) {
      for (const block of message.content as ContentBlock[]) if (block?.type === "toolCall") calls.add(block.id);
    } else if (message?.role === "toolResult" && !calls.has(message.toolCallId)) {
      return true;
    }
  }
  return false;
}

// The request `prepared` names, joined: the kept messages, then the new entries rendered
// from `tail`, the module's plan items for them (their numbers and rides), numbered on
// from the kept request's last number. Without `tail` (a request that didn't ask the
// module), the new entries are rendered as entries newer than a plan are: numbered by
// counting on from the kept request's last number, each number shown, nothing riding.
function joinedFrom(prepared: Prepared, tail: readonly PlanItem[] | undefined, clean: Clean,
  toMessages: ToMessages, withRides: WithRides): { messages: AgentMessage[]; sources: (string | undefined)[]; owners: (string | undefined)[]; last: number; appended: number } {
  const { kept, fresh, held } = prepared;
  // The items for entries a request that didn't ask already sent (`unlisted`) are in the
  // kept messages as they went out; only the entries after them are rendered here. A
  // send riding one of those, or an item for an entry neither sent nor new, can't be
  // placed without changing a sent message.
  const sent = new Set(kept.unlisted.map((entry) => entry.mid));
  const items = tail?.filter((item) => {
    if (item.item !== "entry" || !sent.has(item.mid)) return true;
    if (item.parts.some((part) => (part.rides ?? []).length > 0)) throw stale();
    return false;
  });
  const plan: HostPlan = {
    ...(items
      ? { items, through: fresh.at(-1)?.id ?? null, last_tag: held.next - 1 }
      : { items: [], through: null, last_tag: kept.last }),
    ...(kept.signsAbove !== undefined ? { signs_above: kept.signsAbove } : {}),
  };
  const rendered = renderWithPlan(fresh, plan, { clean, toMessages, epoch: kept.epoch });
  const appended = items ? withRides(rendered.messages, items, rendered.owners) : rendered.messages;
  return {
    messages: [...kept.messages, ...appended],
    sources: [...kept.sources, ...rendered.sources],
    owners: [...kept.owners, ...rendered.owners],
    last: rendered.last, appended: appended.length,
  };
}

// Places the messages the module delivered with tool results (head/step.ts `withRides`).
export type WithRides = (messages: readonly AgentMessage[], items: readonly PlanItem[] | undefined,
  owners: readonly (string | undefined)[]) => AgentMessage[];

// The entries after `at` on Pi's path, as the renderer reads them (head/step.ts
// `rowsAfter`), and the leaf they were read up to; or why they can't be named.
export type RowsAfter = (at: string) => { rows: Row[]; leaf: string } | { not: string };

// One session's joiner.
// - `prepare(rowsAfter)` names what the session holds, for the request about to ask, or
//   says why it holds nothing.
// - `take(full, prepared, answer)` keeps a full render for the next request and answers
//   why this request couldn't be joined from what `prepared` held.
// - `join(prepared, tail, clean, answer)` builds the request from what is held and keeps
//   it, for an answer without a plan, or with no `tail` for a request that didn't ask.
// - `forget()` drops what is kept, after a request that was not rendered from a plan.
// - `replaced(sent, noted)` keeps `noted` in place of the kept messages when they are
//   still `sent`: a request whose images went out as notes (head/media.ts) is joined
//   from the notes, not from the images.
export function createJoiner(toMessages: ToMessages, withRides: WithRides) {
  let kept: Kept | undefined;
  return {
    prepare(rowsAfter: RowsAfter): Prepared | { not: string } {
      if (!kept) return { not: "nothing_kept" };
      if (kept.generation === null || kept.through === null) return { not: "not_held" };
      const after = rowsAfter(kept.at);
      if ("not" in after) return after;
      if (resultForSentCall(after.rows)) return { not: "not_held" };
      const numbers = numberAfter(kept.last, after.rows.map((row) => row.entry));
      const tail = [...kept.unlisted, ...after.rows.flatMap((row) => {
        const tags = numbers.get(row.id);
        return tags ? [{ mid: row.id, tags: [...tags.values()] }] : [];
      })];
      let next = kept.last + 1;
      for (const tags of numbers.values()) next += tags.size;
      return {
        held: {
          generation: kept.generation, view: kept.version, epoch: kept.epoch, through: kept.through,
          leaf: after.rows.at(-1)?.id ?? kept.end, tail, next, ...(kept.signsAbove !== undefined ? { signs: true as const } : {}),
        },
        fresh: after.rows,
        leaf: after.leaf,
        kept,
      };
    },
    take(full: FullRender, prepared: Prepared | { not: string } | undefined,
      answer: { same: true; tail: PlanItem[] } | { same: false; why: string } | undefined): Joined {
      const end = full.rows.at(-1)?.id;
      kept = end === undefined ? undefined
        : { generation: full.generation, version: full.version, epoch: full.epoch, signsAbove: full.signsAbove, through: full.through, messages: full.messages, sources: full.sources, owners: full.owners, last: full.last, end, at: full.leaf ?? end, unlisted: [] };
      if (!prepared) return { not: "nothing_kept" };
      if ("not" in prepared) return { not: prepared.not };
      if (!answer) return { not: "not_answered" };
      // An answer that still stands leaves the plan out (`opencode2::short_answer`), so a
      // full render with one that stands is no case the module makes.
      return { not: answer.same ? "answered_in_full" : answer.why };
    },
    join(prepared: Prepared, tail: readonly PlanItem[] | undefined, clean: Clean,
      answer: { generation: number | null; version: number | null; epoch: number }): { messages: AgentMessage[]; sources: (string | undefined)[]; owners: (string | undefined)[]; appended: number } {
      const joined = joinedFrom(prepared, tail, clean, toMessages, withRides);
      // An answer's plan items list the entries after `through`; a request that didn't
      // ask lists none, and its entries' numbers are kept to be named next time.
      const listed = tail ? lastListed({ items: [...tail] }) : null;
      kept = {
        generation: answer.generation, version: answer.version, epoch: answer.epoch, signsAbove: prepared.kept.signsAbove,
        through: listed ?? prepared.kept.through,
        messages: joined.messages, sources: joined.sources, owners: joined.owners, last: joined.last, end: prepared.fresh.at(-1)?.id ?? prepared.kept.end,
        at: prepared.leaf,
        unlisted: listed ? [] : prepared.held.tail,
      };
      return { messages: joined.messages, sources: joined.sources, owners: joined.owners, appended: joined.appended };
    },
    forget() { kept = undefined; },
    replaced(sent: readonly AgentMessage[], noted: readonly AgentMessage[]) {
      if (kept && kept.messages === sent) kept = { ...kept, messages: noted };
    },
  };
}
