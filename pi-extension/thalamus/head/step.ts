import { pathToFileURL } from "node:url";
import { failure, within } from "../shim/deadline.ts";
import { load } from "../vendor/compaction-view/index.mjs";
import { readPiPackage, versionRefusal } from "./bootstrap.ts";
import { blockId, renderWithPlan, UNRECORDED_RENDER_EPOCH } from "./plan.ts";
import type { Clean } from "./plan.ts";
import type { FailedEdit } from "./plan.ts";
import type { Row, ToMessages } from "./plan.ts";
import { exchangeOf, OUTAGE_MS } from "./connect.ts";
import type { HeadConnection } from "./connect.ts";
import { watched } from "./record.ts";
import type { Recorder } from "./record.ts";
import { createJoiner, lastListed } from "./stitch.ts";
import type { Joined, Prepared } from "./stitch.ts";
import type { Asks } from "./asks.ts";
import type { ModelChanges } from "./model-change.ts";
import { added, inventory, limitsKey, measure, overLimits, placedByPath, placedByRender, requestBytes, withNotes } from "./media.ts";
import type { MediaAnswer, MediaLimits, MediaSummary, Provenance } from "./media.ts";
import type { AgentMessage, ContentBlock, EntryOf, SessionEntry, SessionManager, TextBlock, ToolResultMessage } from "../host.ts";
import type { TrustCheck } from "./catalog-trust.ts";
import type { PlanNotes } from "./plan-notes.ts";
import type { HostPlan, PlanItem, Ride, StepAnswer, StepBody, TurnNote } from "../wire.ts";

// Pi's own helpers the renderer uses, from the running Pi.
// `convertToLlm` is Pi's own conversion of a session's messages into what a provider
// receives, which a fork's request (head/forks.ts) goes through as the head's do.
export type PiHelpers = { toMessages: ToMessages; convertToLlm?: (messages: AgentMessage[]) => unknown[] };
// How long a request's render waited on the module, and the view it rendered from.
// `parts_us` says where the time went, in microseconds by part, when the module's answer
// came over a real connection: `headers`, `body` and `parse` of that exchange,
// `answer_chars` (the answer's length), the holder's `holder_body` and `holder_forward`,
// then the extension's own work: `rows` (walking Pi's entries the plan names), `plan`
// (rendering them) and `rides` (placing messages delivered with a tool's result).
export type Timing = { wait_ms?: number; view_version?: number | null; parts_us?: Record<string, number>;
  asked?: { must?: string; bytes: number; unasked_at_ms?: number; generation?: number };
  // The anchors of the plan notes this request couldn't carry (head/plan-notes.ts).
  plan_notes_missing?: string[];
  // Set once the request has asked the module about its images with a ride
  // (`checkMedia`): a request rendered again under the view that ride brought, and still
  // over a limit, asks for the module's last resort instead of riding again.
  media_rode?: true };
// The parts of a session manager the renderer reads.
export type EntryReader = Pick<SessionManager, "getLeafId" | "getEntry">;

// A model request of a session whose plan names a compaction provider, rendered from
// the provider's view (`cortexkit-role-compaction`, whose CONTRACT.md defines views and
// render plans). Before each request the module reads the entries Pi wrote to the
// session's journal since its last read, runs the session's compaction (Setup, a ride
// when the request wouldn't fit) and answers the request's render plan, and the request
// is rendered from Pi's own entries under that plan. A request that can't be rendered is refused: Pi sends a
// context hook's history unmodified when the hook fails, so nothing unreduced may go
// out in its place.
//
// The same answer's plan lists the sends the module delivered with a tool result
// (llm-runner `tool_result` delivery), on the tool part each one rode; a session without
// a compaction provider gets a rides-only plan for them. Each one's text follows that
// call's result, on this request and every later one, so a request's bytes never
// change. Pi's stored result is never changed.
//
// A model request asks the module, unless the module's last answer said that a request
// with nothing to ask for goes out without asking (head/asks.ts). `per_request: false`
// (no compaction provider, no such sends and no senders who could make one) is no reason
// not to ask: that answer still renders the request as Pi built it, so asking changes no
// byte of it, but the request waits for the module: a run whose module went away mid-run
// sends nothing to its model until the module is back. A request
// that doesn't ask doesn't wait.

// How long a request waits for the module's answer. The module reads the session's
// journal, may then wait on its compaction provider's Setup answer (10 s) and on a ride's
// answer (15 s), each bounded by the module, and maps the session's transcript. A module test keeps this
// above the module's own bounds. While the module is away its outage's own deadline
// replaces this one (head/connect.ts `OUTAGE_MS`). Each time the module recovers from an
// outage the step gets a new window of this length, since a module that just started may
// have its compaction Setup to do again, up to the total wait bound in `bounded`.
export const STEP_DEADLINE_MS = 30_000;

// Pi's own conversion of a journal entry to the messages it sends, from the executing
// Pi package: an extension's own copy could drift from the Pi that runs.
export async function loadPiHelpers({ entry }: { entry?: string } = {}): Promise<PiHelpers> {
  try {
    const host = await readPiPackage({ entry });
    const pi = await import(pathToFileURL(host.entry).href);
    if (pi.VERSION !== host.version || versionRefusal(host.version)) throw new Error("pi_version_mismatch");
    if (typeof pi.sessionEntryToContextMessages !== "function") throw new Error("pi_helper_missing");
    return {
      toMessages: pi.sessionEntryToContextMessages,
      ...(typeof pi.convertToLlm === "function" ? { convertToLlm: pi.convertToLlm } : {}),
    };
  } catch {
    throw failure("pi_host_package_unresolved");
  }
}

// The view library's reply cleaning, loaded once: a model reply is sent without the
// tag notation it echoed, by the same rule the module serves replies by.
let library: ReturnType<typeof load> | undefined;
export async function libraryClean(): Promise<Clean> {
  library ??= load();
  const loaded = await library;
  // The library's rule goes by plan version: 6 is the first that keeps a reply's own section signs.
  return (text, keepsSigns) => {
    const answer = loaded.call("clean_reply_for_plan", { plan_version: keepsSigns ? 6 : 5, text }) as { ok?: { text: string } } | undefined;
    if (!answer?.ok) throw failure("thalamus_clean_failed");
    return answer.ok.text;
  };
}

const counted = (entry: SessionEntry | undefined) => entry?.type === "message" || entry?.type === "custom_message" || entry?.type === "branch_summary";

// An entry as the module serves it, under the active path's last context edit of it
// (llm-runner's `pi_served_body`): a removed entry keeps no content, and a replacement
// takes the place of the message's content (one text block for an assistant or tool
// result given as a string) or a custom message's content.
export function servedEntry(entry: SessionEntry, edit: EntryOf<"context_edit"> | undefined): SessionEntry {
  if (!edit) return entry;
  // The copy is changed in place below, through whichever entry kind it is.
  const body = structuredClone(entry) as SessionEntry & {
    summary: string; content: unknown; message: { content: unknown; excludeFromContext?: boolean };
  };
  const role = (entry as { message?: { role?: string } }).message?.role;
  if (edit.replacement === null || edit.replacement === undefined) {
    if (entry.type === "branch_summary") body.summary = "";
    else if (entry.type === "custom_message") body.content = [];
    else if (role === "bashExecution") body.message.excludeFromContext = true;
    else body.message.content = [];
    return body;
  }
  const content = edit.replacement.content;
  if (entry.type === "custom_message") body.content = content;
  else if (["user", "assistant", "toolResult"].includes(role as string)) {
    body.message.content = role !== "user" && typeof content === "string"
      ? [{ type: "text", text: content }]
      : content;
  }
  return body;
}

// The entries a plan names, in active-path order (`{id, entry}`): every message, custom
// message and branch summary from the session's first entry to Pi's leaf, each under the
// path's last context edit of it. Pi's own compaction entries aren't among them: the
// provider's view stands in for what they summarise.
//
// Given the `plan`, the rows start at the oldest entry it names (an entry it keeps, or
// its `through`) instead, so a request reads the plan's window and the entries after
// it, not a journal of many thousands of messages each time. Nothing older changes what
// the plan renders: Pi appends a context edit after the entry it edits, and a tool
// result after the message holding its call, so both are among these rows. A plan whose
// `through` is off the active path is stale. `through` is the newest entry the module
// held when it answered, so the walk meets it within the few entries Pi appended since;
// a walk that goes further without it also walks the entries before `through`, one for
// each of its own steps, and ends once the two meet, short of `through` and of the
// session's first entry, and the plan is refused. Past `through`, the walk goes on until
// it has met every entry the plan names. One the active path doesn't hold (a deleted
// entry, or one on another branch) would take it to the session's first entry: once the
// walk has gone a while without meeting another named entry, it stops at the first entry
// older than every named entry still missing, since an entry's ancestors are all older
// than it. One that covers nothing yet (no `through`) renders every entry.
export function activeRows(manager: EntryReader, plan?: HostPlan): Row[] {
  const through = plan?.through ?? null;
  const named = through === null ? null
    : new Set([through, ...(plan?.items ?? []).filter((item) => item.item !== "insert").map((item) => item.mid)]);
  const path: SessionEntry[] = [];
  const edits = new Map<string, EntryOf<"context_edit">>();
  const visited = new Set<string>();
  // The entries before `through`, as far as walked beside the path: when `through` is on
  // Pi's path, the walk from the leaf meets it before any of them.
  const before = new Set<string>();
  let beside = false;
  let older: string | null = null;
  let met = through === null;
  // How many entries the walk had visited when it last met a named entry, and the oldest
  // time of the named entries still missing once it has gone a while without one (`null`
  // when one of them isn't in the session at all).
  let progress = 0;
  let bounded = false;
  let floor: string | null | undefined;
  let id = manager.getLeafId();
  while (id !== null && id !== undefined && !visited.has(id) && (met || !before.has(id))) {
    visited.add(id);
    const entry = manager.getEntry(id);
    if (!entry) break;
    // Walking back from the leaf, the first edit of a target met is the path's last.
    if (entry.type === "context_edit" && !edits.has(entry.targetId)) edits.set(entry.targetId, entry);
    path.push(entry);
    if (named?.delete(entry.id)) {
      if (named.size === 0) break;
      progress = visited.size;
    }
    if (entry.id === through) met = true;
    id = entry.parentId;
    if (met && named && visited.size - progress >= WALK_BEFORE_THROUGH) {
      if (!bounded) {
        bounded = true;
        floor = oldestOf(manager, named);
      }
      if (floor === null || (floor !== undefined && typeof entry.timestamp === "string" && entry.timestamp < floor)) break;
    }
    if (met || visited.size < WALK_BEFORE_THROUGH) continue;
    if (!beside) {
      beside = true;
      const cut = manager.getEntry(through!);
      // A `through` Pi's session doesn't hold at all: no rows hold it.
      if (!cut) break;
      older = cut.parentId ?? null;
    }
    if (older === null) continue;
    // The entries before `through` reach the path behind the walk: `through` isn't on it.
    if (visited.has(older)) break;
    before.add(older);
    older = manager.getEntry(older)?.parentId ?? null;
  }
  return path.reverse().filter(counted).map((entry) => ({ id: entry.id, entry: servedEntry(entry, edits.get(entry.id)) }));
}

// The oldest creation time among the entries `ids` names: `null` when the session doesn't
// hold one of them, `undefined` when one carries no time to compare (the walk then goes
// on as before). Pi stamps each entry with an ISO time when it appends it, so these
// compare as text and a parent's is never later than its child's.
function oldestOf(manager: EntryReader, ids: Iterable<string>): string | null | undefined {
  let oldest: string | undefined;
  for (const id of ids) {
    const entry = manager.getEntry(id);
    if (!entry) return null;
    if (typeof entry.timestamp !== "string") return undefined;
    if (oldest === undefined || entry.timestamp < oldest) oldest = entry.timestamp;
  }
  return oldest;
}

// How far back from Pi's leaf the entries after a kept request's last one are looked
// for. Pi appends a few entries between two requests of a run; a walk that goes further
// without meeting that entry names nothing, and the request asks in full.
const WALK_AFTER_KEPT = 2_000;

// The custom message the extension sends to start a run again after a restart cut it
// (compose.ts `thalamus-resume`). Its only job is to start Pi's turn: no request carries
// it.
export const RESUME_TYPE = "thalamus_resume";

// The trigger named by the newest hidden resume message a request carries. The extension
// appends that message after the cut step's reply and results, and steers may follow it,
// so only the messages after the request's last assistant reply are read: a step's work
// follows its tail, never its whole window.
export function resumeTrigger(messages: readonly AgentMessage[] | undefined): string | undefined {
  for (let at = (messages?.length ?? 0) - 1; at >= 0; at--) {
    const message = messages![at] as { role?: unknown; customType?: unknown; details?: { trigger?: unknown } };
    if (message?.role === "assistant") return undefined;
    if (message?.role === "custom" && message.customType === RESUME_TYPE) {
      const trigger = message.details?.trigger;
      return typeof trigger === "string" ? trigger : undefined;
    }
  }
  return undefined;
}

// `rows` without what a restart left behind: every resume trigger, and the entries
// `excluded` names (the module's list: the reply a stopped Pi was writing), each with the
// tool results Pi stored right after it. So the request that resumes a run is the request
// the restart cut. Answers `rows` itself when nothing is left out.
export function withoutLeftBehind(rows: Row[], excluded: ReadonlySet<string>): Row[] {
  const out: Row[] = [];
  let resultsLeftOut = false;
  for (const row of rows) {
    const message = row.entry.type === "message" ? row.entry.message : undefined;
    if (message?.role === "toolResult") {
      if (!resultsLeftOut) out.push(row);
      continue;
    }
    resultsLeftOut = excluded.has(row.id) || (row.entry.type === "custom_message" && row.entry.customType === RESUME_TYPE);
    if (!resultsLeftOut) out.push(row);
  }
  return out.length === rows.length ? rows : out;
}

// The same for Pi's own messages, which a context handler gets as copies with no entry
// id: a resume trigger by its type, and a listed reply by its role and the time Pi
// stamped it with, read off its entry (one map lookup each). Answers undefined when
// nothing is left out.
export function withoutLeftBehindMessages(messages: readonly AgentMessage[], excluded: ReadonlySet<string>,
  manager: EntryReader): AgentMessage[] | undefined {
  const stamps = new Set<number>();
  for (const id of excluded) {
    const entry = manager.getEntry(id);
    if (entry?.type === "message" && entry.message?.role === "assistant" && typeof entry.message.timestamp === "number") {
      stamps.add(entry.message.timestamp);
    }
  }
  const out: AgentMessage[] = [];
  let resultsLeftOut = false;
  for (const message of messages) {
    if (message?.role === "toolResult") {
      if (!resultsLeftOut) out.push(message);
      continue;
    }
    const custom = message as { role?: unknown; customType?: unknown; timestamp?: unknown };
    resultsLeftOut = (custom.role === "custom" && custom.customType === RESUME_TYPE)
      || (custom.role === "assistant" && typeof custom.timestamp === "number" && stamps.has(custom.timestamp));
    if (!resultsLeftOut) out.push(message);
  }
  return out.length === messages.length ? undefined : out;
}

// The entries after `at` on Pi's path, in path order, as the renderer reads them, for a
// request joined from the one before it (head/stitch.ts), and the leaf the walk started
// from. The walk from the leaf stops at `at`, so it follows only what Pi appended since.
// Names none when `at` is off the path or out of reach, or when one of those entries
// edits an entry the kept request already sent: the kept messages would no longer be
// what Pi serves.
export function rowsAfter(manager: EntryReader, at: string): { rows: Row[]; leaf: string } | { not: string } {
  const path: SessionEntry[] = [];
  const edits = new Map<string, EntryOf<"context_edit">>();
  const visited = new Set<string>();
  const leaf = manager.getLeafId();
  let id = leaf;
  while (id !== at) {
    if (id === null || id === undefined || visited.has(id) || visited.size >= WALK_AFTER_KEPT) return { not: "not_held" };
    visited.add(id);
    const entry = manager.getEntry(id);
    if (!entry) return { not: "not_held" };
    // Walking back from the leaf, the first edit of a target met is the path's last.
    if (entry.type === "context_edit" && !edits.has(entry.targetId)) edits.set(entry.targetId, entry);
    path.push(entry);
    id = entry.parentId;
  }
  // An edit whose target isn't among the new entries changes one already sent.
  for (const target of edits.keys()) if (!visited.has(target)) return { not: "not_held" };
  // The loop ended on `at`, so the leaf it started from is a string.
  return { leaf: leaf ?? at, rows: path.reverse().filter(counted).map((entry) => ({ id: entry.id, entry: servedEntry(entry, edits.get(entry.id)) })) };
}

// How many entries a plan's walk takes from Pi's leaf before it also walks the entries
// before the plan's `through` (`activeRows`): more than Pi appends between the module's
// answer and the request it renders.
const WALK_BEFORE_THROUGH = 64;

// The sends riding each tool call of a plan's `items`, by the entry holding the call and
// then the call's id (a Pi tool part's contract id): each tool part's `rides`, the sends
// the module delivered with that call's result (llm-runner `tool_result` delivery), in
// delivery order, exactly as the view library planned them. A ride with no text to show
// is left out. A model may reuse a call id in a later step, so the id alone doesn't name
// a call.
function ridesOf(items: readonly PlanItem[] | undefined) {
  const rides = new Map<string, Map<string, Ride[]>>();
  for (const item of Array.isArray(items) ? items : []) {
    if (item?.item !== "entry" || !Array.isArray(item.parts)) continue;
    for (const part of item.parts) {
      const listed = (Array.isArray(part?.rides) ? part.rides : []).filter((ride: Ride) => typeof ride?.text === "string");
      if (listed.length === 0) continue;
      const calls = rides.get(item.mid) ?? new Map<string, Ride[]>();
      rides.set(item.mid, calls);
      calls.set(part.id, listed);
    }
  }
  return rides;
}

// Whether a plan's `items` put any send after a tool result.
export const carriesRides = (items: readonly PlanItem[] | undefined) => ridesOf(items).size > 0;

// The bytes that follow a result for `rides`, in order: two newlines, then the ride's
// text, for each one. This is the llm-runner contract's shared `rides` helper, which
// every runner renders rides with, so every runner sends the same bytes.
export const rideText = (rides: readonly Ride[]) => rides.map((ride) => `\n\n${ride.text}`).join("");

// `messages` with each delivered send's text after the result of the call it rode.
// `items` are plan items, from the request's compaction plan or, for a session without
// one, from the rides-only plan the module answers, so rides reach the model only as a
// plan lists them. `owners` names, for each tool result, the entry holding its call
// (`renderWithPlan`'s, or `contextOwners` for Pi's own messages). The text follows the
// result's last block when that is text, or is a text block of its own after it when the
// result ends in another kind (an image); a result given as a string is one text block.
// Messages that change are copies: Pi's own message objects are never changed.
export function withRides(messages: readonly AgentMessage[], items: readonly PlanItem[] | undefined,
  owners: readonly (string | undefined)[]): AgentMessage[] {
  const byCall = ridesOf(items);
  if (byCall.size === 0) return messages as AgentMessage[];
  return messages.map((message, index) => {
    const owner = owners[index];
    const rides = message?.role === "toolResult" && owner !== undefined
      ? byCall.get(owner)?.get(message.toolCallId) : undefined;
    if (rides === undefined) return message;
    const text = rideText(rides);
    const result = message as ToolResultMessage;
    const stored: unknown = result.content;
    const content: ContentBlock[] = Array.isArray(stored)
      ? (stored as ContentBlock[]).map((block) => ({ ...block }))
      : [{ type: "text", text: String(stored ?? "") }];
    // A ride the module landed before it recorded each ride's forms names no send
    // (`send_id`). Those keep the place Pi gave them then, after the result's last text
    // block even when an image follows it: requests already sent them there, and their
    // bytes sit in the model provider's prompt cache. Every later ride goes where the
    // shared helper puts it.
    const before = rides.some((ride) => ride.send_id === undefined);
    const last = before ? content.findLastIndex((block) => block.type === "text") : content.length - 1;
    if (last >= 0 && content[last]!.type === "text") (content[last] as TextBlock).text += text;
    else content.push({ type: "text", text });
    return { ...result, content } as AgentMessage;
  });
}

// `messages`, Pi's own, without the parts `drop` names: by entry id, the contract part ids
// (a block's tool-call id, else its position) that entry's message leaves out. Once the
// tools a session offers its model change, Anthropic rejects the signed reasoning
// (thinking with a signature) written before the change, so the module names those parts
// this way (the session's "signed floor"), and a session without a compaction plan gets
// them in its rides-only plan (`RidePlan.drop`). A context handler gets copies of Pi's
// messages, so each named entry's message is found among them by its content as the
// module serves the entry, walking Pi's active path back from the leaf: a named message
// holds a thinking block whose signature the provider minted for that one reply, so no
// other message has the same content. Only the
// named blocks go, in a copy; a message left with no block goes out not at all, and an
// entry the request doesn't carry is left alone.
export function withoutParts(messages: readonly AgentMessage[],
  drop: Readonly<Record<string, readonly string[]>> | undefined, manager: EntryReader): AgentMessage[] {
  const wanted = new Set(Object.keys(drop ?? {}));
  if (!drop || wanted.size === 0) return messages as AgentMessage[];
  // The content of each named entry's assistant message, as served, by its body's JSON.
  const named = new Map<string, string[]>();
  const edits = new Map<string, EntryOf<"context_edit">>();
  const visited = new Set<string>();
  let id = manager.getLeafId();
  while (wanted.size > 0 && id !== null && id !== undefined && !visited.has(id)) {
    visited.add(id);
    const entry = manager.getEntry(id);
    if (!entry) break;
    if (entry.type === "context_edit" && !edits.has(entry.targetId)) edits.set(entry.targetId, entry);
    if (wanted.delete(entry.id)) {
      const served = servedEntry(entry, edits.get(entry.id));
      if (served.type === "message" && served.message?.role === "assistant" && Array.isArray(served.message.content)) {
        const key = JSON.stringify(served.message.content);
        named.set(key, [...(named.get(key) ?? []), entry.id]);
      }
    }
    id = entry.parentId;
  }
  if (named.size === 0) return messages as AgentMessage[];
  const out: AgentMessage[] = [];
  for (const message of messages) {
    const blocks = message?.role === "assistant" && Array.isArray(message.content)
      ? message.content as ContentBlock[] : undefined;
    const owner = blocks && named.get(JSON.stringify(blocks))?.shift();
    if (blocks === undefined || owner === undefined) {
      out.push(message);
      continue;
    }
    const dropped = new Set(drop[owner] ?? []);
    const content = blocks.filter((block, index) => !dropped.has(blockId(block, index)));
    if (content.length > 0) out.push({ ...message, content } as AgentMessage);
  }
  return out;
}


// For each of Pi's own messages that is a tool result, the entry holding its call, as far
// as the rides `items` list need it. A context handler gets copies of Pi's messages, so
// only their order ties them to Pi's entries. A result follows the message holding its
// call, so it belongs to the newest message before it holding a call with its id. A call
// id one message holds, ridden under one entry, names that entry. One a later step
// reused, or ridden under several entries, is told apart by counting: the newest message
// holding it stands for the newest entry on Pi's active path holding it, and so on back,
// found walking back from the leaf no further than the entries the rides name.
export function contextOwners(messages: readonly AgentMessage[], items: readonly PlanItem[] | undefined,
  manager: EntryReader): (string | undefined)[] {
  // The entries a ride names, by the id of the call it rode.
  const ridden = new Map<string, Set<string>>();
  for (const [mid, calls] of ridesOf(items)) {
    for (const call of calls.keys()) {
      const mids = ridden.get(call) ?? new Set<string>();
      ridden.set(call, mids);
      mids.add(mid);
    }
  }
  // The messages holding each ridden call, oldest first, and the one each result follows.
  const holders = new Map<string, number[]>();
  const holderOf = new Map<number, number>();
  messages.forEach((message, index) => {
    if (message?.role === "assistant" && Array.isArray(message.content)) {
      for (const block of message.content as ContentBlock[]) {
        if (block?.type !== "toolCall" || !ridden.has(block.id)) continue;
        const list = holders.get(block.id) ?? [];
        holders.set(block.id, list);
        if (list.at(-1) !== index) list.push(index);
      }
    } else if (message?.role === "toolResult") {
      const holder = holders.get(message.toolCallId)?.at(-1);
      if (holder !== undefined) holderOf.set(index, holder);
    }
  });
  const entryOf = new Map<number, string>();
  const counted = new Map<string, number[]>();
  for (const [call, list] of holders) {
    const mids = ridden.get(call)!;
    if (list.length === 1 && mids.size === 1) entryOf.set(list[0]!, [...mids][0]!);
    else counted.set(call, list);
  }
  if (counted.size > 0) {
    const unseen = new Set([...counted.keys()].flatMap((call) => [...ridden.get(call)!]));
    // The entries holding each counted call, newest first, under the path's edits.
    const found = new Map<string, string[]>();
    const edits = new Map<string, EntryOf<"context_edit">>();
    const visited = new Set<string>();
    let id = manager.getLeafId();
    while (unseen.size > 0 && id !== null && id !== undefined && !visited.has(id)) {
      visited.add(id);
      const entry = manager.getEntry(id);
      if (!entry) break;
      // Walking back from the leaf, the first edit of a target met is the path's last.
      if (entry.type === "context_edit" && !edits.has(entry.targetId)) edits.set(entry.targetId, entry);
      const served = servedEntry(entry, edits.get(entry.id));
      if (served.type === "message" && served.message?.role === "assistant" && Array.isArray(served.message.content)) {
        for (const block of served.message.content as ContentBlock[]) {
          if (block?.type !== "toolCall" || !counted.has(block.id)) continue;
          const list = found.get(block.id) ?? [];
          found.set(block.id, list);
          if (list.at(-1) !== entry.id) list.push(entry.id);
        }
      }
      unseen.delete(entry.id);
      id = entry.parentId;
    }
    for (const [call, list] of counted) {
      const entries = found.get(call) ?? [];
      [...list].reverse().forEach((holder, rank) => {
        if (entries[rank] !== undefined) entryOf.set(holder, entries[rank]!);
      });
    }
  }
  return messages.map((_, index) => {
    const holder = holderOf.get(index);
    return holder === undefined ? undefined : entryOf.get(holder);
  });
}

// `connection` is the session's module connection.
// `render(event, manager, timing, model)` answers a promise of the request's messages,
// or of undefined when the request goes out as Pi built it. `model` is the id of the
// model the request goes to, which tells the module whether the request can carry turn
// notes. A rejected promise refuses the request; a refusal the module didn't make itself
// is reported to it, so the run ends with its reason. `onTurnNotes(notes)` gets the
// session's live turn notes from each answer, for the routing accessor's `turn_notes()`,
// and `onCache(policy)` the run's cache policy from each answer, for its `cache()`.
// `planNotes` holds the session's plan notes from each answer, for the accessor's
// `plan_notes()`: a note whose anchor message a request doesn't carry is reported in its
// `plan_notes_missing`.
// With a `recorder` and the Pi `session` id, a render the recorder's switch asks for is
// written to disk as a step record (head/record.ts); such a session's requests are always
// rendered in full. With `asks` and the `session` id, each request works out whether it
// had anything to ask the module for (head/asks.ts); one with nothing goes out without
// asking when the module's last answer said to act on that.
export type StepOptions = {
  connection: Pick<HeadConnection, "step" | "stepRefused" | "stepRendered" | "ackView" | "renderFailed" | "available" | "inOutage" | "outageRecovery">;
  helpers: PiHelpers;
  clean?: () => Promise<Clean>;
  now?: () => number;
  deadlineMs?: number;
  onTurnNotes?: (notes: TurnNote[] | undefined) => void;
  onCache?: (policy: unknown) => void;
  // The run's limits from each answer, for the routing handle's `max_output_tokens()`.
  onLimits?: (limits: unknown) => void;
  // The session's media limits (head/media.ts): `set` takes each full answer's, and
  // `get` answers the ones in effect, which a run's surface can set too.
  media?: { get(): MediaLimits | undefined; set(limits: unknown): void };
  planNotes?: PlanNotes;
  recorder?: Recorder;
  session?: string;
  asks?: Asks;
  // Whether the model list this Pi was started with may still be used; none checks nothing.
  untrusted?: TrustCheck;
  // The model of each request, and what the module says of it (head/model-change.ts).
  models?: Pick<ModelChanges, "selected" | "answered">;
};
// A model request's `context` event, as far as the renderer reads it.
export type StepEvent = { messages?: AgentMessage[] } | undefined;

function renderOwn(messages: readonly AgentMessage[], manager: EntryReader, rides: StepAnswer["ride_plan"], excluded: ReadonlySet<string>) {
  const items = rides?.items;
  const drop = rides?.drop;
  const strips = drop !== undefined && Object.keys(drop).length > 0;
  const left = withoutLeftBehindMessages(messages, excluded, manager);
  if (!carriesRides(items) && !strips && left === undefined) return undefined;
  const own = left ?? messages;
  const stripped = strips ? withoutParts(own, drop, manager) : own;
  return withRides(stripped, items, contextOwners(stripped, items, manager));
}

// `plan` for `rows`, which are `all` its rows without what no request carries. When a turn goes
// on after a wait or a restart, the module reads Pi's file up to the hidden message that starts
// it, so the plan names that one as the newest entry. It then ends at the newest entry before it.
export function planOfKept(plan: HostPlan, all: readonly Row[], rows: readonly Row[]): HostPlan {
  if (rows === all || plan.through == null || rows.some((row) => row.id === plan.through)) return plan;
  const kept = new Set(rows.map((row) => row.id));
  let at = all.findIndex((row) => row.id === plan.through);
  if (at < 0) return plan;
  while (at >= 0 && !kept.has(all[at]!.id)) at -= 1;
  return { ...plan, through: at < 0 ? null : all[at]!.id };
}

function renderFull(manager: EntryReader, plan: HostPlan, excluded: ReadonlySet<string>, helpers: PiHelpers,
  clean: Clean, epoch: number, part: (name: string) => void, unfinished?: string) {
  const all = activeRows(manager, plan);
  const rows = withoutLeftBehind(all, excluded);
  part("rows");
  const rendered = renderWithPlan(rows, planOfKept(plan, all, rows), { clean, toMessages: helpers.toMessages, epoch });
  part("plan");
  // The plan must still find its rows, but a fork leaves out an unfinished final reply.
  const kept = unfinished === undefined ? rendered : {
    messages: rendered.messages.filter((_, i) => rendered.sources[i] !== unfinished),
    sources: rendered.sources.filter((source) => source !== unfinished),
    owners: rendered.owners.filter((_, i) => rendered.sources[i] !== unfinished),
  };
  const messages = withRides(kept.messages, plan.items, kept.owners);
  part("rides");
  return { rows, messages, sources: kept.sources, owners: kept.owners, last: rendered.last };
}

// Render a rebuilt fork base like a full head request, without reporting a step or
// changing the head's window, notes or held request.
export async function renderRestored(manager: SessionManager, answer: StepAnswer, helpers: PiHelpers,
  clean = libraryClean, unfinished?: string): Promise<readonly AgentMessage[]> {
  const excluded = new Set(answer.excluded_message_ids ?? []);
  if (!answer.plan) {
    if (unfinished !== undefined) excluded.add(unfinished);
    const own = manager.buildSessionProjection().messages;
    return renderOwn(own, manager, answer.ride_plan, excluded) ?? own;
  }
  const epoch = Number.isSafeInteger(answer.render_epoch) ? answer.render_epoch! : UNRECORDED_RENDER_EPOCH;
  return renderFull(manager, answer.plan, excluded, helpers, await clean(), epoch, () => {}, unfinished).messages;
}

export function createStep({ connection, helpers, clean = libraryClean, now = Date.now,
  deadlineMs = STEP_DEADLINE_MS, onTurnNotes = () => {}, onCache = () => {}, onLimits = () => {}, media, planNotes, recorder, session, asks, untrusted, models }: StepOptions) {
  // The session's last request rendered from a plan, kept to join the next one from
  // (head/stitch.ts), and how the request now going out was built, for its report. A
  // session's requests come one at a time, so one of each is enough.
  const joiner = createJoiner(helpers.toMessages, withRides);
  let joinedReport: Joined | undefined;
  let unrecordedView: number | undefined;
  // The request the last step rendered from a plan, with where each message came from
  // (head/media.ts `Provenance`), for its media check; unset when Pi's own messages went
  // out.
  let rendered: ({ messages: readonly AgentMessage[] } & Provenance) | undefined;
  // The entries a restart left behind, as the module's latest answer listed them
  // (`StepAnswer.excluded_message_ids`). Requests that go out without asking leave them
  // out too; an extension started anew learns them again from its first answer.
  let excluded: ReadonlySet<string> = new Set();
  let answeredRestart: string | undefined;
  // Each ended outage restarts the module's answer window, while an ongoing outage keeps
  // its own deadline. The total wait is capped at one outage budget plus one answer window
  // so answers to other requests cannot keep a stuck step waiting indefinitely.
  async function bounded<T>(promise: Promise<T>, limit: { at: number; until: number; recovery: number }): Promise<T> {
    for (;;) {
      try {
        return await within(promise, limit.at, now);
      } catch (error) {
        if ((error as { code?: unknown } | null | undefined)?.code !== "deadline" || now() >= limit.until) throw error;
        if (connection.inOutage()) await within(connection.available(), limit.until, now);
        const recovery = connection.outageRecovery();
        if (recovery.count === limit.recovery) throw error;
        limit.recovery = recovery.count;
        // Recovery may have preceded this timer. Keep the window anchored to its end,
        // not to when the old window's timer noticed it, even across different clocks.
        limit.at = Math.min(limit.until, now() + deadlineMs - recovery.elapsedMs);
      }
    }
  }
  // `timing` gets how long the request waited on the module's answer, which includes any
  // wait on the session's compaction provider, and the version of the view it renders.
  // `gathered`, when a record is being made, gets the module's answer. `round` counts the
  // renders of this request after a view edit it couldn't render (`renderFailed`).
  async function step(event: StepEvent, manager: EntryReader, timing: Timing, model: string | undefined,
    gathered?: { answer?: unknown }, round = 0): Promise<AgentMessage[] | undefined> {
    try {
      // What the session holds from its last request: a walk back from Pi's leaf to the
      // leaf that request was read at, so it follows only the entries Pi appended since. A
      // walk that fails names nothing, and the request is answered in full.
      // A recorded session's requests are always rendered in full: the same-bytes replay
      // joins them itself from the full answers its records hold (head/record.ts).
      let prepared: Prepared | { not: string };
      if (recorder && session !== undefined && recorder.wanted(session) !== undefined) {
        prepared = { not: "recorded" };
      } else {
        try {
          prepared = joiner.prepare((at) => {
            const after = rowsAfter(manager, at);
            return "not" in after ? after : { ...after, rows: withoutLeftBehind(after.rows, excluded) };
          });
        } catch {
          prepared = { not: "not_held" };
        }
      }
      // Whether this request has anything to ask the module for, from what the module said
      // ahead.
      const tail = "not" in prepared ? [] : prepared.fresh.map((row) => row.entry.type === "message" ? row.entry.message : row.entry);
      const selected = session === undefined ? undefined : models?.selected(session);
      const route = selected ? JSON.stringify(selected) : typeof model === "string" ? model : "";
      const decided = asks && session !== undefined ? asks.decide(session, tail, !("not" in prepared), route) : undefined;
      if (decided) timing.asked = decided.must === undefined ? { bytes: decided.bytes } : { must: decided.must, bytes: decided.bytes };
      // The hidden resume message identifies the replacement step before rendering
      // removes it. An old request built before the resume cannot carry this trigger.
      const trigger = resumeTrigger(event?.messages);
      const restart = typeof trigger === "string" && !trigger.startsWith("promoted-") && trigger !== answeredRestart
        ? trigger : undefined;
      // Nothing to ask, and the module said to act on that: the request is the one the
      // session holds plus the entries Pi appended since, numbered by counting on, with no
      // call to the module, even while it is away. The report afterwards says when it was
      // rendered and under which plan generation, and the module reads the new entries
      // then.
      if (restart === undefined && decided && decided.must === undefined && !("not" in prepared) && asks!.acts(session!)) {
        const { kept } = prepared;
        const cleaner = await clean();
        const joined = joiner.join(prepared, undefined, cleaner, { generation: kept.generation, version: kept.version, epoch: kept.epoch });
        timing.view_version = kept.version;
        timing.asked = { bytes: decided.bytes, unasked_at_ms: now(), ...(kept.generation !== null ? { generation: kept.generation } : {}) };
        asks!.sent(session!, decided, undefined, route);
        joinedReport = { short: true, tail: joined.appended };
        rendered = joined;
        return joined.messages;
      }
      // Checked before anything else waits: while the module is away the request waits
      // for it here, and fails `thalamus_unavailable` at the outage's deadline.
      await connection.available();
      const asked = now();
      const limit = { at: asked + deadlineMs, until: asked + OUTAGE_MS + deadlineMs, recovery: connection.outageRecovery().count };
      const request: StepBody = { own_signs: true, at_ms: now() };
      if (typeof model === "string" && model) request.model = model;
      if (selected) request.selected = selected;
      if (restart !== undefined) request.restart_trigger = restart;
      else if (!("not" in prepared)) request.held = excluded.size > 0 ? { ...prepared.held, left_out: excluded.size } : prepared.held;
      const answer = await bounded(connection.step(request, Math.max(1, limit.at - now())), limit);
      if (gathered) gathered.answer = answer;
      // Pi goes on to the auth plugin, which gets no account for the request.
      if (session !== undefined && models?.answered(session, answer)) return [];
      timing.wait_ms = now() - asked;
      timing.view_version = Number.isSafeInteger(answer?.view_version) ? answer.view_version : null;
      if (timing.view_version != null) {
        if (answer.ack_view === true) unrecordedView = timing.view_version;
        else if (answer.ack_view === false) unrecordedView = undefined;
      }
      const exchange = exchangeOf(answer);
      if (exchange) {
        timing.parts_us = { headers: exchange.headers_us, body: exchange.body_us, parse: exchange.parse_us, answer_chars: exchange.chars };
        if (exchange.holder) Object.assign(timing.parts_us, { holder_body: exchange.holder.body_us, holder_forward: exchange.holder.forward_us });
      }
      // Ends a part of the extension's own work: its time since the part before it.
      let mark = performance.now();
      const part = (name: string) => {
        const ended = performance.now();
        if (timing.parts_us) timing.parts_us[name] = Math.round((ended - mark) * 1000);
        mark = ended;
      };
      if (typeof answer?.refused === "string") {
        throw Object.assign(failure(answer.refused), { fromModule: true });
      }
      if (restart !== undefined) answeredRestart = restart;
      if (decided && asks && session !== undefined) asks.sent(session, decided, answer?.asks, route);
      const listed = Array.isArray(answer?.excluded_message_ids) ? answer.excluded_message_ids.filter((id) => typeof id === "string") : [];
      const before = excluded;
      excluded = new Set(listed);
      joinedReport = undefined;
      const epoch = Number.isSafeInteger(answer?.render_epoch) ? answer!.render_epoch! : UNRECORDED_RENDER_EPOCH;
      // The module has already taken the notes out of the plan's rides, so none is
      // appended to its tool result here; the auth plugin places them.
      onTurnNotes(answer?.turn_notes);
      onCache(answer?.cache);
      onLimits(answer?.limits);
      const unmapped = planNotes?.answered(answer?.plan_notes, manager) ?? [];
      if (unmapped.length > 0) timing.plan_notes_missing = unmapped;
      const generation = Number.isSafeInteger(answer?.generation) ? answer!.generation! : null;
      // The serving model's media limits stand from each full answer to the next; a short
      // answer leaves them.
      if (answer?.plan || answer?.held?.same !== true || "not" in prepared) media?.set(answer?.media_limits);
      if (!answer?.plan && answer?.held?.same === true && !("not" in prepared)) {
        // The module never answers short over appended entries it lists, since the joined
        // request would carry them; the extension left out only the ones listed before.
        if (prepared.fresh.some((row) => excluded.has(row.id) && !before.has(row.id))) throw failure("thalamus_short_answer_over_excluded");
        // The request the session holds still stands, and the answer leaves out the plan:
        // what goes out is the kept messages, then the new entries rendered from the
        // module's items for them.
        const cleaner = await clean();
        mark = performance.now();
        const joined = joiner.join(prepared, answer.held.tail, cleaner, { generation, version: timing.view_version ?? null, epoch });
        part("plan");
        joinedReport = { short: true, tail: joined.appended };
        rendered = joined;
        return joined.messages;
      }
      if (!answer?.plan) {
        joiner.forget();
        // Signed reasoning written before the session's tools changed, which the provider
        // would now reject, leaves Pi's messages first, on this request and every later one.
        // Pi's own messages lose what a restart left behind before anything else, and the
        // images an earlier last resort replaced go out as their notes again.
        const own = renderOwn(event?.messages ?? [], manager, answer?.ride_plan, excluded);
        const notes = answer?.media_notes;
        if (!notes || notes.length === 0) return own;
        const list = own ?? event?.messages ?? [];
        return withNotes(list, placedByPath(list, manager), notes, true);
      }
      const cleaner = await clean();
      // The parts timed below start here, after the answer's notes were taken.
      mark = performance.now();
      const full = renderFull(manager, answer.plan, excluded, helpers, cleaner, epoch, part);
      const { rows, sources, owners, last } = full;
      // Images an earlier last resort replaced go out as their notes again, as they did
      // then: the notes the module keeps for the session, on every full answer.
      const messages = answer.media_notes && answer.media_notes.length > 0
        ? withNotes(full.messages, placedByRender(full.messages, full, manager), answer.media_notes, true)
        : full.messages;
      joinedReport = joiner.take({
        generation, version: timing.view_version ?? null, epoch, signsAbove: answer.plan.signs_above, through: lastListed(answer.plan),
        rows, messages, sources, owners, last, leaf: manager.getLeafId() ?? null,
      }, prepared, answer.held);
      rendered = { messages, sources, owners };
      return messages;
    } catch (error) {
      // A view edit the request can't render is reported. When the module then serves the
      // view differently (without that part's replaces, or with no view), the request is
      // rendered again in full, with nothing kept to join to. At most twice: the module's
      // record only moves from none to a skip to no view.
      if (round < 2 && await renderFailed(error, timing)) {
        joiner.forget();
        return step(event, manager, timing, model, gathered, round + 1);
      }
      const thrown = error as { fromModule?: boolean; code?: unknown; message?: unknown } | null | undefined;
      if (!thrown?.fromModule) {
        const reason = typeof thrown?.code === "string" && /^[a-z][a-z0-9_]{0,63}$/.test(thrown.code) ? thrown.code : "thalamus_step_failed";
        // Message ids only, never message text.
        const detail = typeof thrown?.message === "string" ? thrown.message.slice(0, 300) : undefined;
        await connection.stepRefused({ reason, detail }).catch(() => {});
      }
      throw error;
    }
  }
  // Tells the module about a view edit the request couldn't render (`FailedEdit`, thrown
  // by head/plan.ts), and answers whether the module now serves the view differently, so
  // the request is worth rendering again. Only a failure one replace caused is reported,
  // with its entry and part: an entry the plan names that Pi doesn't hold must never cost
  // the session its view.
  async function renderFailed(error: unknown, timing: Timing): Promise<boolean> {
    const thrown = error as { code?: unknown; edit?: FailedEdit } | null | undefined;
    const edit = thrown?.edit;
    if (thrown?.code !== "plan_stale" || timing.view_version == null || !edit?.mid || !edit.part) return false;
    try {
      return (await connection.renderFailed({ view_version: timing.view_version, edit }))?.retry === true;
    } catch {
      return false;
    }
  }
  // A plan note whose anchor message the request leaves out (a view dropped it, or the run
  // moved to another branch) can't be placed, so it ends there.
  function carried(messages: AgentMessage[] | undefined, event: StepEvent, timing: Timing) {
    const lost = planNotes?.missing(messages ?? event?.messages ?? []) ?? [];
    if (lost.length > 0) timing.plan_notes_missing = [...(timing.plan_notes_missing ?? []), ...lost];
    return messages;
  }
  // The measure of the request the session sent last (head/media.ts), with the messages
  // it was taken of: a request that starts with those same messages adds only the measure
  // of what follows them.
  let keptMedia: { messages: readonly AgentMessage[]; summary: MediaSummary } | undefined;
  // A request's messages, rendered, checked against the session's media limits. A request
  // under every limit goes out as it is and asks nothing. One over a stated limit first
  // asks the module once to ride for a new view: a view it applied has the request
  // rendered again in full. Still over, or over only an image's own limit, it asks for
  // the module's last resort and sends each image the module names as its note. A
  // request the last resort can't bring under its limits is refused `media_too_large`,
  // with the first limit it breaks as the detail.
  async function checked(event: StepEvent, manager: EntryReader, timing: Timing, model: string | undefined,
    gathered?: { answer?: unknown }): Promise<AgentMessage[] | undefined> {
    const refusal = await untrusted?.();
    if (refusal) await refuse(refusal.code);
    for (;;) {
      const messages = await step(event, manager, timing, model, gathered);
      const limits = media?.get();
      if (!limits) {
        keptMedia = undefined;
        return messages;
      }
      const list = messages ?? event?.messages ?? [];
      const kept = keptMedia;
      const length = kept?.messages.length ?? 0;
      const joined = kept !== undefined && length > 0 && kept.summary.key === limitsKey(limits) && list.length >= length
        && list[0] === kept.messages[0] && list[length - 1] === kept.messages[length - 1]
        ? added(kept.summary, measure(list.slice(length), limits))
        : undefined;
      const summary = joined ?? measure(list, limits);
      const over = overLimits(limits, summary);
      if (over.length === 0 && !summary.item_over) {
        keptMedia = { messages: list, summary };
        return messages;
      }
      keptMedia = undefined;
      // Where the request's images belong: from the render that built it, or, for Pi's own
      // messages, from Pi's path (head/media.ts).
      const placed = rendered !== undefined && rendered.messages === list
        ? placedByRender(list, rendered, manager) : placedByPath(list, manager);
      // A refusal names the limit the request breaks when the error contract can say it: a
      // request-wide limit. One over only an image's own limit is refused with no detail.
      const failed = over[0]?.limit;
      const ask = { ask: "media_over_limit", media_over: over, inventory: inventory(list, placed), request_bytes: requestBytes(summary) };
      if (over.length > 0 && !timing.media_rode) {
        timing.media_rode = true;
        const answer = await askMedia(ask, model, failed);
        if (answer.media_outcome === "view") {
          // The view is applied: the request is rendered again in full under it.
          joiner.forget();
          continue;
        }
        // `nothing`: the compaction provider brought no view, and the last resort follows.
      }
      const answer = await askMedia(timing.media_rode ? { ...ask, phase: "fallback" } : ask, model, failed);
      if (answer.media_outcome !== "replace") return refuse("thalamus_media_unanswered");
      const noted = withNotes(list, placed, answer.media_replacements);
      // The notes must bring the request under every limit, measured as it goes out; a
      // request still over one is refused with the limit it still breaks, never sent.
      const after = measure(noted, limits);
      const still = overLimits(limits, after);
      if (still.length > 0 || after.item_over) return refuseMedia(still[0]?.limit);
      // The session's kept request goes out with the notes from now on, so the next
      // request joined from it carries them unchanged.
      joiner.replaced(list, noted);
      if (rendered?.messages === list) rendered = { ...rendered, messages: noted };
      keptMedia = { messages: noted, summary: after };
      return noted;
    }
  }
  // Asks the module about a request's images: the step route, answered without a render
  // plan. A refusal ends the request here, reported to the module with its reason and the
  // request-wide limit the request breaks (`failed`), when there is one.
  async function askMedia(ask: Record<string, unknown>, model: string | undefined, failed: string | undefined): Promise<MediaAnswer> {
    const body: Record<string, unknown> = { own_signs: true, at_ms: now(), ...ask };
    if (typeof model === "string" && model) body.model = model;
    const answer = await connection.step(body as StepBody, deadlineMs) as unknown as MediaAnswer | { refused?: unknown };
    if ("media_outcome" in answer && answer.media_outcome === "refused") {
      return answer.refused === "media_too_large" ? refuseMedia(failed) : refuse(answer.refused);
    }
    if (!("media_outcome" in answer)) return refuse(typeof answer.refused === "string" ? answer.refused : "thalamus_media_unanswered");
    return answer;
  }
  async function refuse(reason: string, detail: string = reason): Promise<never> {
    await connection.stepRefused({ reason, detail }).catch(() => {});
    throw Object.assign(new Error(detail), { code: reason });
  }
  // A request refused `media_too_large`, with `limit` its detail only when it names a
  // request-wide limit: the error contract has no detail for an image's own limit.
  async function refuseMedia(limit: string | undefined): Promise<never> {
    await connection.stepRefused(limit === undefined ? { reason: "media_too_large" } : { reason: "media_too_large", detail: limit }).catch(() => {});
    throw Object.assign(new Error(limit ?? "media_too_large"), { code: "media_too_large" });
  }
  return {
    render(event: StepEvent, manager: EntryReader, timing: Timing = {}, model: string | undefined = undefined) {
      const dir = recorder && session !== undefined ? recorder.wanted(session) : undefined;
      if (dir === undefined) return checked(event, manager, timing, model).then((messages) => carried(messages, event, timing));
      // The request's messages become text before the render, which never changes them
      // but may answer the very same objects.
      const input = JSON.stringify(event?.messages ?? null);
      const { reader, seen } = watched(manager);
      const gathered: { answer?: unknown } = {};
      return checked(event, reader, timing, model, gathered).then((messages) => {
        recorder!.write(dir, {
          session: session!, at_ms: now(), ...(typeof model === "string" && model ? { model } : {}),
          input, output: messages === undefined ? null : JSON.stringify(messages),
          answer: gathered.answer, leaf: seen.leaf, entries: seen.entries,
        });
        return carried(messages, event, timing);
      });
    },
    // A rendered request's timing, for the module's log, with how it was built
    // (`joined`). Only a view the module hasn't recorded needs an immediate answer.
    rendered(report: import("../wire.ts").StepRenderedBody) {
      const joined = joinedReport;
      joinedReport = undefined;
      const sent = joined ? { ...report, joined } : report;
      const later = () => setTimeout(() => {
        Promise.resolve().then(() => connection.stepRendered(sent)).catch(() => {});
      }, 0);
      if (report.view_version === null || report.view_version !== unrecordedView || !connection.ackView) {
        later();
        return;
      }
      const began = performance.now();
      return connection.ackView(report.view_version).then((reply) => {
        if (reply?.view_recorded !== true) throw failure("view_unrecorded");
        unrecordedView = undefined;
      }).catch(() => {
        console.warn("Thalamus could not acknowledge the rendered view; sending the request anyway.");
      }).finally(() => {
        (sent.parts_us ??= {}).view_ack = Math.round((performance.now() - began) * 1000);
        later();
      });
    },
  };
}
