// Numbering the messages a request appends.
//
// The model is shown each numbered part of the conversation under its number (`§N§`).
// Which parts take one is the compaction contract's rule, the same on every runner
// (`cortexkit_compaction_view::tags::is_numbered`): the text parts of user and assistant
// entries, and the tool calls the model provider did not run itself, whose number is
// shown on the call's result. Reasoning, files and system text take none. Numbers are
// given in the order the parts are stored, each one above the last.
//
// The module numbers a message's parts from its stored row. This file gives the same
// numbers from the request alone, so that a request can number what it appends without
// asking anyone. It follows OpenCode 2.2.3's conversion of a stored row into request
// messages (`packages/core/src/session/runner/to-llm-message.ts`), read backwards:
//
// - A stored row that takes numbers is sent as a user or assistant message carrying the
//   row's id. A message without an id (system text, an effort change, a note OpenCode
//   adds) is no stored user or assistant row, and takes none.
// - A user message's text parts are the row's skills, its text and its text or directory
//   attachments: each takes a number. An image or PDF stored with a location on disk is
//   sent as a line naming it, then the file: both are the row's one file part, so that
//   line takes none.
// - An assistant message's text parts are the row's text items, and each tool call is one
//   tool item. A call the provider ran itself (`providerExecuted`) takes no number. Any
//   other call takes the next number, and its result, in the tool message that follows,
//   shows it.
//
// One stored shape can't be told from the request: OpenCode sends the reasoning of a
// reply that failed, or whose reasoning was cut short, as plain text. The module knows it
// as reasoning, which takes no number; here it counts as text. So the numbers given
// here are checked: the module compares them with its own count from the stored rows,
// finds such a reply after the request that first sent it, and has the next request
// render it again from the module's numbers.
import type { Message, Part, Traced } from "./render.ts";
import type { HostPlan } from "./wire.ts";

// The line OpenCode puts in front of an image or PDF that has a location on disk
// (`attachmentContent`).
const NAMING_LINE = "Attached file: ";

// What numbering one message found: for each of its content parts, the number that part
// shows (a text part's own, a tool result's call's), or null for a part that shows none.
// `next` is the first number still free after the message.
export type MessageNumbers = { shown: (number | null)[]; next: number };

// The numbers given to tool calls whose results haven't been numbered yet, by call id. A
// model may use a call id again in a later reply; OpenCode puts each reply's results
// right after the reply, so a result shows the newest number given under its id.
export type OpenCalls = Map<string, number>;

const partsOf = (message: Message): readonly Part[] =>
  typeof message.content === "string" ? [{ type: "text", text: message.content }] : message.content ?? [];

// Whether `message` is one the request numbers at all: a stored user or assistant row.
// `marker` is the id of the compaction marker the request starts from, if any: OpenCode
// sends the marker as a user message with the marker's id, and it takes no numbers.
function takesNumbers(message: Message, marker: string | null) {
  return typeof message.id === "string" && message.id !== marker && (message.role === "user" || message.role === "assistant");
}

// Number `message`, a message the request appends, counting on from `next`. `calls` is
// read for a tool message's results and written for an assistant message's calls.
// Returns undefined for a message that can't be numbered from the request: a tool result
// whose call was never numbered.
export function numberMessage(message: Message, next: number, calls: OpenCalls, marker: string | null = null): MessageNumbers | undefined {
  const content = partsOf(message);
  if (message.role === "tool") {
    const shown: (number | null)[] = [];
    for (const part of content) {
      if (part.type !== "tool-result") {
        shown.push(null);
        continue;
      }
      const number = calls.get(part.id);
      if (number === undefined) return undefined;
      shown.push(number);
    }
    return { shown, next };
  }
  if (!takesNumbers(message, marker)) return { shown: content.map(() => null), next };
  const shown = content.map((part, index): number | null => {
    if (part.type === "text") {
      // A text stored empty is no part of its row.
      if (part.text === "") return null;
      if (message.role === "user" && part.text.startsWith(NAMING_LINE) && content[index + 1]?.type === "media") return null;
      return next++;
    }
    if (part.type === "tool-call" && part.providerExecuted !== true) calls.set(part.id, next++);
    return null;
  });
  return { shown, next };
}

// Where counting on and the module's plan give a part different numbers: the stored
// message, the position and kind of the part in the request message, and each side's
// number (null for none). It names no content.
export type NumbersDiffer = { mid: string; part: number; kind: string; module: number | null; counted: number | null };

// What comparing a request's numbers found: how many parts were compared, and the first
// difference, if any.
export type NumbersCompared = { compared: number; differ?: NumbersDiffer };

// Compare the numbers counting on gives a request's messages with the numbers `plan`,
// the module's render plan, gives the same parts. `traced` is the request's messages from
// its compaction marker on, each traced to its stored row (`trace`), and `marker` that
// marker's id. A request doesn't say where its window's numbers start, so the first
// compared part fixes the start and every later one must follow from it. A message the
// plan no longer keeps has no number to compare with, but still counts. So does a part
// the plan leaves out of a message it keeps (`plan.drop`): its number stays its own and
// is shown nowhere.
export function compareWithPlan(traced: readonly Traced[], plan: HostPlan, marker: string | null): NumbersCompared {
  const numbers = new Map<string, number | null>();
  const kept = new Set<string>();
  for (const item of plan.items) {
    if (item.item !== "entry") continue;
    kept.add(item.mid);
    for (const part of item.parts) numbers.set(`${item.mid}\u0000${part.id}`, part.tag ?? null);
  }
  const dropped = new Set<string>();
  for (const [mid, ids] of Object.entries(plan.drop ?? {})) for (const id of ids) dropped.add(`${mid}\u0000${id}`);
  const calls: OpenCalls = new Map();
  let next = 0;
  let start: number | undefined;
  let compared = 0;
  for (const { message, owner, ids } of traced) {
    const mine = numberMessage(message, next, calls, marker);
    if (!mine) return { compared, differ: { mid: owner ?? "", part: 0, kind: "tool-result", module: null, counted: null } };
    next = mine.next;
    if (owner === null || !kept.has(owner)) continue;
    const content = partsOf(message);
    for (let index = 0; index < content.length; index++) {
      const id = ids[index];
      const kind = content[index]!.type;
      if (typeof id === "string" && dropped.has(`${owner}\u0000${id}`)) continue;
      // The plan gives a call's number to its tool part; a request shows it on the result.
      const theirs = id === null || id === undefined || kind === "tool-call" ? null : numbers.get(`${owner}\u0000${id}`) ?? null;
      const ours = mine.shown[index] ?? null;
      compared++;
      if (theirs !== null && ours !== null) start ??= theirs - ours;
      const counted = ours === null || start === undefined ? ours : ours + start;
      if (theirs !== counted) return { compared, differ: { mid: owner, part: index, kind, module: theirs, counted } };
    }
  }
  return { compared };
}
