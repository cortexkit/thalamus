// Plan notes on a Pi head (llm-runner `plan_notes`). A plan change the owner lets wait
// reaches the model as a note: owner-authority text placed right after the user message
// that started the run, and kept at that place on every later request, so the prompt cache
// holds until the change applies. A system message added in a `context` handler can't
// carry it, because the sign-in plugin's converter folds every system message into the
// request's top-level system prompt, which would rewrite the whole cache. So the sign-in
// plugin places it, as it places turn notes, reading it from the routing handle's
// `plan_notes()` (head/routing.ts).
//
// The module names a note's anchor by the Pi entry the run started with. The plugin
// can't see entry ids, so the handle names it by that message's `timestamp`, which Pi
// stores with the message and passes to the plugin even when another extension's
// `context` handler copies or reshapes the messages.
import type { AgentMessage } from "../host.ts";
import type { EntryReader } from "./step.ts";

// A note as the module lists it: the entry it follows and its texts, one system message
// each.
export type ListedPlanNote = { after: string; texts: string[] };
// A note as this session holds it: also the anchor message's timestamp.
export type HeldPlanNote = ListedPlanNote & { after_user_timestamp: number };

export type PlanNotes = {
  // Takes the notes a module answer listed, replacing the ones held. Answers the anchors
  // that name no user message with a timestamp in Pi's entries, which aren't held.
  answered(listed: unknown, manager: Pick<EntryReader, "getEntry">): string[];
  // The anchors of the held notes whose user message `messages` doesn't carry: they are
  // no longer held, and the module is told, as for a view that dropped the anchor.
  missing(messages: readonly AgentMessage[]): string[];
  // The anchor of the held note placed after the user message with `timestamp`.
  anchorOf(timestamp: number): string | undefined;
  // Fresh copies of the held notes, oldest first.
  held(): HeldPlanNote[];
};

export function createPlanNotes(): PlanNotes {
  let held: HeldPlanNote[] = [];
  return {
    answered(listed, manager) {
      const lost: string[] = [];
      held = [];
      for (const note of Array.isArray(listed) ? listed : []) {
        const { after, texts } = (note ?? {}) as Partial<ListedPlanNote>;
        if (typeof after !== "string" || after === "" || !Array.isArray(texts) || !texts.every((text) => typeof text === "string")) continue;
        const entry = manager.getEntry(after) as { type?: string; message?: { role?: string; timestamp?: unknown } } | undefined;
        const timestamp = entry?.type === "message" && entry.message?.role === "user" ? entry.message.timestamp : undefined;
        if (typeof timestamp !== "number" || !Number.isSafeInteger(timestamp)) {
          lost.push(after);
          continue;
        }
        held.push({ after, after_user_timestamp: timestamp, texts: [...texts] });
      }
      return lost;
    },
    missing(messages) {
      const carried = new Set<number>();
      for (const message of messages) {
        const { role, timestamp } = message as { role?: string; timestamp?: unknown };
        if (role === "user" && typeof timestamp === "number") carried.add(timestamp);
      }
      const lost = held.filter((note) => !carried.has(note.after_user_timestamp)).map((note) => note.after);
      if (lost.length > 0) held = held.filter((note) => carried.has(note.after_user_timestamp));
      return lost;
    },
    anchorOf(timestamp) {
      return held.find((note) => note.after_user_timestamp === timestamp)?.after;
    },
    held() {
      return held.map((note) => ({ ...note, texts: [...note.texts] }));
    },
  };
}
