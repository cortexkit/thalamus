// Render a model request of an OpenCode 2 session from a compaction view's render plan:
// the provider's edits over the session, resolved by the module into what each message
// keeps (`cortexkit-role-compaction`, the crate whose CONTRACT.md defines views).
// The module sends the plan as data (its `neutral::plan::HostPlan`): `items` in render
// order, `drop` (by message id, the contract parts a kept message leaves out),
// `through` (the newest entry the plan covers) and `last_tag`.
//
// OpenCode hands the `context` hook the request's messages, built from the session's
// stored rows by its own conversion (`to-llm-message.ts` in OpenCode 2.2.3). The plan
// names rows and their contract parts, so each request message is first traced back to
// the row it came from, and each of its content parts to the row part it renders. The
// plan is then applied to OpenCode's own message objects: everything kept goes out as
// OpenCode built it, apart from the number prefix and the fields a view replaces, so
// provider signatures and cache bytes stay unchanged.
//
// Contract part ids (the module's `neutral::opencode2`): an assistant row's parts are
// the position of their item in the row's `content`; a user row's are `skill:<i>`,
// `text` and `file:<i>`; every other row's one part is `text`.
//
// A message the trace can't account for throws `plan_stale`: the step is refused rather
// than sent with a number or a drop applied to the wrong part.
import type {
  AssistantItem,
  AssistantRow,
  ContentPart,
  FileAttachment,
  RequestMessage,
  StoredRow,
  TextPart,
  ToolCallPart,
  ToolResultPart,
  ToolResultValue,
  UserRow,
} from "./host.ts";
import type { HostPlan, PlanInsert, PlanItem, PlanNote, PlanPart, Ride } from "./wire.ts";

// A text item of a tool result's content.
type ToolTextContent = Extract<Extract<ToolResultValue, { type: "content" }>["value"][number], { type: "text" }>;

// A failed call's result as `{error, content}`, with no `type`. restore.ts used to
// rebuild failed calls below a compaction marker in this shape, but OpenCode refuses a
// request carrying it, so restore.ts now gives OpenCode's own form. The branches below
// that read this shape are kept as they were.
//
// OpenCode 2.2.3 builds its own failed results as `{type: "error", value: {error,
// content}}` (to-llm-message.ts passes `{error, content}` with `resultType: "error"` to
// `ToolResultPart.make`, whose `ToolResultValue.make` in packages/ai/src/schema/messages.ts
// wraps it): the `type: "error"` member of `ToolResultValue`. How that shape is rendered
// depends on the request's render epoch (`RENDER_EPOCH_ERROR_RESULTS`).
export type RestoredErrorResult = { readonly type?: undefined; readonly error: unknown; readonly content?: unknown };
export type ResultValue = ToolResultValue | RestoredErrorResult;

// The lowering rules a request is rendered by: its compaction view's render epoch, which
// the module records when the view first applies (`neutral::views::RENDER_EPOCH`) and
// keeps for every request rendered from that view. A rule change therefore reaches only
// views applied after it: a request already sent keeps its bytes, and so the model
// provider's prompt cache. A session with no view, or with no compaction plan, renders
// by `UNRECORDED_RENDER_EPOCH`, the rules every request was rendered by before epochs
// were recorded. In that epoch OpenCode's own failed result is left as it is: an output
// replacement turns it into a text result, it takes no number prefix, and the sends
// riding it are dropped.
export const UNRECORDED_RENDER_EPOCH = 1;
// From this epoch on, OpenCode's own failed result is rendered like any other result,
// in its own shape: a replaced output stays a failed result, the number prefix goes in
// front of its text, and the sends riding it follow that text.
export const RENDER_EPOCH_ERROR_RESULTS = 2;
// Output and attachment edits are one edit of the stored result from this epoch on.
export const RENDER_EPOCH_RESULT_EDITS = 3;
// From this epoch on, a failed or cut-off reply kept below a compaction marker is rebuilt
// as OpenCode 2.3.0 converts it, as the rows above the marker are (restore.ts
// `Conversion`). A view first served under an earlier epoch keeps OpenCode 2.2.3's form.
export const RENDER_EPOCH_CUT_REPLIES = 4;
// From this epoch on, OpenCode's effort marker for an effort change (a system message,
// see `isEffortChange`) goes out with the turn it changes: right before that turn's
// prompt when the plan keeps the prompt, as OpenCode itself sends it. Its model switch
// row is no contract entry, so no plan item names it, and under an earlier epoch a
// request rendered from a plan that covers the switch leaves it out: the model then runs
// that turn at the session's earlier effort.
export const RENDER_EPOCH_EFFORT_MARKERS = 5;
// From this epoch on, OpenCode's own notes never go out (`withoutHostNotes`). A session
// without a compaction plan leaves them out under every epoch (`leavesOutHostNotes`).
export const RENDER_EPOCH_HOST_NOTES = 6;
// From this epoch on, a reply that already starts with its number goes out byte for byte
// as the model wrote it when cleaning would change only white space (`numberedReply`).
export const RENDER_EPOCH_OWN_BYTES = 7;

// restore.ts also marks a restored failed call's result part `resultType: "error"`.
export type ResultPart = Omit<ToolResultPart, "result"> & { readonly result: ResultValue; readonly resultType?: "error" };
// A content part as this plugin handles it: OpenCode's own, or a tool result restore.ts
// rebuilt.
export type Part = Exclude<ContentPart, ToolResultPart> | ResultPart;
// A request message as this plugin handles it. OpenCode 2.2.3 always sends a list of
// parts; a message whose content is one string is read as one text part.
export type Message = Omit<RequestMessage, "content"> & { readonly content: string | readonly Part[] };
// A message traced to the row it came from (`trace`).
export type Traced = { message: Message; owner: string | null; ids: (string | null)[] };
// Takes the numbers the model copied out of a reply, and with them every other section sign
// unless the reply keeps its own ("§ 433 BGB").
export type Clean = (text: string, keepsSigns: boolean) => string;

const prefix = (tag: number) => `\u00a7${tag}\u00a7 `;

// A reply's text as a request shows it: its number, then the text cleaned of the numbers
// the model echoed into it. The provider holds a reply's bytes from when the model wrote
// them, so any other form ends the cached prefix there; a text the model already started
// with the right number therefore stays as written unless cleaning removes more than white
// space. A reply numbered above `signsAbove` (`HostPlan.signs_above`) keeps its own section
// signs. The module has the same rule (`neutral::views::numbered_reply`).
export function numberedReply(tag: number, written: string, clean: Clean, epoch: number, signsAbove: number | undefined): string {
  const number = prefix(tag);
  const cleaned = clean(written, signsAbove !== undefined && tag > signsAbove);
  const own = number.trimEnd();
  if (epoch >= RENDER_EPOCH_OWN_BYTES && written.startsWith(own) && written.slice(own.length).trim() === cleaned) return written;
  return number + cleaned;
}
const IMAGE_MIMES = new Set(["image/png", "image/jpeg", "image/gif", "image/webp"]);

// A view edit this request couldn't render: the message and contract part its `replace`
// names, and the field it replaces. A `plan_stale` that one replace caused carries it, so
// the step can tell the module (`/oc2/step/render_failed`), which then serves the view
// without that part's replaces. Any other `plan_stale` has
// none: a message the trace can't account for isn't any one edit's fault.
export type FailedEdit = { mid?: string; part?: string; field?: string };

function stale(why: string, edit?: FailedEdit) {
  return Object.assign(new Error(`plan_stale: ${why}`), edit ? { code: "plan_stale", edit } : { code: "plan_stale" });
}

// A replace's failure names only its field where it is found; the message and part it
// belongs to are added here, where the caller knows them.
function located(error: unknown, mid: string | null, part: string) {
  const edit = (error as { edit?: FailedEdit } | null)?.edit;
  if (edit !== undefined && mid !== null) Object.assign(error as object, { edit: { ...edit, mid, part } });
  return error;
}

const parts = (message: Message): readonly Part[] =>
  typeof message.content === "string" ? [{ type: "text", text: message.content }] : message.content ?? [];

// Which of a user row's files OpenCode leaves out as a repeat: with two or more inline
// images that carry a mention, an image whose metadata and payload repeat an earlier
// one's (`userAttachmentContent`).
function repeatedFiles(files: readonly FileAttachment[]) {
  const eligible = (file: FileAttachment) => IMAGE_MIMES.has(file.mime) && file.source?.type === "inline" && file.mention?.text;
  const repeated = new Set<number>();
  if (files.filter(eligible).length < 2) return repeated;
  const seen = new Map<string, Set<string>>();
  files.forEach((file, index) => {
    if (!eligible(file)) return;
    const key = JSON.stringify([file.mime, file.name ?? null, file.description ?? null, file.mention!.text]);
    const payloads = seen.get(key) ?? new Set();
    if (payloads.has(file.data)) repeated.add(index);
    payloads.add(file.data);
    seen.set(key, payloads);
  });
  return repeated;
}

// The contract part id of each content part of `message`, built from user row `row`.
function userIds(row: UserRow, message: Message) {
  const content = parts(message);
  const ids: string[] = [];
  let at = 0;
  const take = (id: string, matches: (part: Part) => boolean) => {
    if (at >= content.length || !matches(content[at])) throw stale(`user ${row.id} part ${at}`);
    ids.push(id);
    at++;
  };
  (row.skills ?? []).forEach((skill, index) => {
    if (skill.text !== undefined) take(`skill:${index}`, (part) => part.type === "text" && part.text === skill.text);
  });
  if (row.text !== undefined && row.text !== "") take("text", (part) => part.type === "text" && part.text === row.text);
  const repeated = repeatedFiles(row.files ?? []);
  (row.files ?? []).forEach((file, index) => {
    const id = `file:${index}`;
    if (file.mime === "text/plain" || file.mime === "application/x-directory") {
      take(id, (part) => part.type === "text");
      return;
    }
    if (!(IMAGE_MIMES.has(file.mime) || file.mime === "application/pdf") || repeated.has(index)) return;
    // A file with a location on disk is introduced by a line naming it.
    if (content[at]?.type === "text" && (content[at] as TextPart).text.startsWith("Attached file: ")) take(id, () => true);
    take(id, (part) => part.type !== "text");
  });
  if (at !== content.length) throw stale(`user ${row.id} has ${content.length - at} unaccounted parts`);
  return ids;
}

// The contract part id of each content part of `message`, built from assistant row `row`:
// the position of the row item each part renders. An empty text or reasoning item renders
// nothing; a provider-run tool renders its call and its result from one item.
function assistantIds(row: AssistantRow, message: Message) {
  const items = row.content ?? [];
  const ids: string[] = [];
  let from = 0;
  for (const part of parts(message)) {
    const matches = (item: AssistantItem) => {
      if (part.type === "text") return (item.type === "text" || item.type === "reasoning") && item.text === part.text;
      if (part.type === "reasoning") return item.type === "reasoning" && item.text === part.text;
      if (part.type === "tool-call" || part.type === "tool-result") return item.type === "tool" && item.id === part.id;
      return false;
    };
    // A provider-run tool's result follows its call and comes from the same item.
    const start = part.type === "tool-result" ? Math.max(0, from - 1) : from;
    let index = start;
    while (index < items.length && !matches(items[index])) index++;
    if (index >= items.length) throw stale(`assistant ${row.id} part of type ${part.type}`);
    ids.push(String(index));
    from = index + 1;
  }
  return ids;
}

// An effort marker: a system message whose only item is an effort change.
function isEffortChange(message: Message) {
  return Array.isArray(message.content) && message.content.length === 1 && message.content[0]?.type === "effort";
}

// OpenCode 2.7 gives its system notes and effort markers stored IDs. Only
// effort markers belong in the plan. Our own plan notes are inserted later.
const isHostNote = (message: Message) =>
  message.role === "system" && !isEffortChange(message);

// Whether a request leaves out OpenCode's own notes. A session with a compaction plan
// leaves them out from its view's render epoch `RENDER_EPOCH_HOST_NOTES` on, so a view
// that already went out with a note keeps it. A session without a compaction plan always
// leaves them out: it has no view to wait for. Such a session that already sent a note
// before this rule reached it pays one prompt-cache rewrite from that note on. These are
// short worker and sidekick sessions, and few of them get a note.
export function leavesOutHostNotes(planned: boolean, epoch: number): boolean {
  return !planned || epoch >= RENDER_EPOCH_HOST_NOTES;
}

// `messages` without OpenCode's own notes (`isHostNote`). A session here takes its system
// text and tools from its plan, so these notes describe a harness its model doesn't run.
// An effort marker stays: it is the session's own effort change.
export function withoutHostNotes(messages: readonly Message[]): readonly Message[] {
  if (!Array.isArray(messages) || !messages.some(isHostNote)) return messages;
  return messages.filter((message) => !isHostNote(message));
}

// Where each tool call of a stored assistant row sits: its row's id and the call's
// contract part id, its position in the row's content.
type CallPlace = { owner: string; id: string };
function callsOf(row: AssistantRow, into: Map<string, CallPlace>) {
  (row.content ?? []).forEach((item, index) => {
    if (item.type === "tool") into.set(item.id, { owner: row.id, id: String(index) });
  });
}

// Finds the call a tool result answers. A model may reuse a call id in a later step, so a
// call id alone can name calls in several rows: a result answers the call of the nearest
// assistant message before it that holds that id, as OpenCode puts each step's results
// right after the step's own message. A result with no such message before it (only a
// request built some other way) falls back to the newest row holding the id.
class CallFinder {
  private readonly newest = new Map<string, CallPlace>();
  private readonly seen = new Map<string, CallPlace>();
  private readonly assistants: Map<string, AssistantRow>;

  constructor(rows: readonly StoredRow[]) {
    this.assistants = new Map();
    for (const row of rows) {
      if (row.type !== "assistant") continue;
      this.assistants.set(row.id, row);
      callsOf(row, this.newest);
    }
  }

  // Note a request message: an assistant message built from a stored row makes its
  // row's calls the ones later results answer. One that names no stored row leaves its
  // calls' results to the fallback.
  passed(message: Message) {
    if (message.role !== "assistant") return;
    const row = typeof message.id === "string" ? this.assistants.get(message.id) : undefined;
    if (row) callsOf(row, this.seen);
    else for (const part of parts(message)) if (part.type === "tool-call") this.seen.delete(part.id);
  }

  find(callId: string | undefined): CallPlace | undefined {
    if (callId === undefined) return undefined;
    return this.seen.get(callId) ?? this.newest.get(callId);
  }
}

// For each position in `rows` (and one past the end), the index of the first row of
// `type` at or after it, or -1 when none follows. One backward pass, so searching on from
// every effort change costs no more than reading the rows once.
function nextOfType(rows: readonly StoredRow[], type: string): Int32Array {
  const next = new Int32Array(rows.length + 1);
  next[rows.length] = -1;
  for (let index = rows.length - 1; index >= 0; index--) next[index] = rows[index]!.type === type ? index : next[index + 1]!;
  return next;
}

// Trace each request message to the row it came from: `owner` is that row's id (null
// when no row precedes it), and `ids` the contract part id of each of its parts (null
// for a part that is no contract part).
export function trace(messages: readonly Message[], rows: readonly StoredRow[]): Traced[] {
  const byId = new Map(rows.map((row) => [row.id, row]));
  const calls = new CallFinder(rows);
  const systemRows = rows.filter((row) => row.type === "system");
  const at = new Map(rows.map((row, index) => [row.id, index]));
  let systemSeen = 0;
  let previous: string | null = null;
  // Where the next model switch row is from each row on, read once an effort change needs it.
  let nextSwitch: Int32Array | undefined;
  return messages.map((message, position) => {
    calls.passed(message);
    const count = parts(message).length;
    let owner: string | null;
    let ids: (string | null)[];
    const row = typeof message.id === "string" ? byId.get(message.id) : undefined;
    if (row) {
      owner = row.id;
      if (row.type === "assistant") ids = assistantIds(row, message);
      else if (row.type === "user") ids = userIds(row, message);
      else if (row.type === "compaction" || row.type === "model-switched") ids = new Array(count).fill(null);
      else ids = new Array(count).fill("text");
    } else if (typeof message.id === "string") {
      // OpenCode's own compaction summary leads the request; any other unknown message is
      // one the trace can't place.
      if (position !== 0) throw stale(`message ${message.id} has no stored row`);
      owner = message.id;
      ids = new Array(count).fill(null);
    } else if (message.role === "tool") {
      // A tool message holds only tool results; a part without an id finds no call.
      const found = parts(message).map((part) => calls.find((part as { id?: string }).id));
      if (found.some((call) => !call) || new Set(found.map((call) => call!.owner)).size !== 1) {
        throw stale("a tool result has no stored call");
      }
      owner = found[0]!.owner;
      ids = found.map((call) => call!.id);
    } else if (message.role === "system" && isEffortChange(message)) {
      // Earlier OpenCode versions send an effort marker without an id.
      // It belongs to the next model switch row after the message before it: rows
      // between the two (agent switches, idle markers) render nothing.
      const from = previous === null ? 0 : (at.get(previous) ?? -1) + 1;
      nextSwitch ??= nextOfType(rows, "model-switched");
      const row = rows[nextSwitch[from] ?? -1];
      if (!row) throw stale("an effort change has no model switch row");
      owner = row.id;
      ids = new Array(count).fill(null);
    } else if (message.role === "system") {
      const row = systemRows[systemSeen++];
      if (!row) throw stale("a system message has no stored row");
      owner = row.id;
      ids = new Array(count).fill("text");
    } else {
      // A note OpenCode adds itself, such as an effort change: it goes with the message
      // before it.
      owner = previous;
      ids = new Array(count).fill(null);
    }
    previous = owner;
    return { message, owner, ids };
  });
}

// Whether `result` is a failed call's result as restore.ts rebuilds it. OpenCode's own
// failed result (`{type: "error", value}`) is not one; see `RestoredErrorResult`.
const isRestoredError = (result: ResultValue | undefined): result is RestoredErrorResult => "error" in (result ?? {});

// OpenCode's own failed result (`{type: "error", value}`), when `epoch` renders it like
// any other result.
const isOwnError = (result: ResultValue | undefined, epoch: number): result is Extract<ToolResultValue, { type: "error" }> =>
  epoch >= RENDER_EPOCH_ERROR_RESULTS && result?.type === "error";

// Whether `value` is JSON data, as OpenCode's `Schema.Json` check reads it (effect's
// `isJson`): null, strings, booleans and finite numbers, in arrays and plain objects,
// with no cycle.
function isJson(value: unknown, path = new Set<object>()): boolean {
  if (value === null || typeof value === "string" || typeof value === "boolean") return true;
  if (typeof value === "number") return Number.isFinite(value);
  if (typeof value !== "object" || path.has(value)) return false;
  if (!Array.isArray(value)) {
    const proto = Object.getPrototypeOf(value);
    // A plain object from another realm has another `Object.prototype`, whose own
    // prototype is still null.
    if (proto !== null && proto !== Object.prototype && Object.getPrototypeOf(proto) !== null) return false;
  }
  path.add(value);
  // `Array.from` reads a missing array slot as undefined, which isn't JSON.
  const ok = (Array.isArray(value) ? Array.from(value) : Object.values(value)).every((item) => isJson(item, path));
  path.delete(value);
  return ok;
}

// The text a provider is sent for a failed result's `value`, as OpenCode 2.2.3 lowers it
// for every protocol (`toolResultText` in @opencode/ai's protocols/shared.js): a string
// as it is, a plain object or array holding JSON data as its JSON, anything else as
// `String` writes it. A failed result whose value is this text as a string is sent as
// the same text, so a prefix or a ride can be put on the text itself.
function errorText(value: unknown): string {
  if (typeof value === "string") return value;
  const plain = typeof value === "object" && value !== null
    && (Array.isArray(value) || [Object.prototype, null].includes(Object.getPrototypeOf(value)));
  return plain && isJson(value) ? JSON.stringify(value) : String(value);
}

// A tool result with `instruction` applied: the replaced output, the kept attachments,
// then the number prefix in front of the result text. The instruction is the tool part's
// whole one, so a replaced input field (`input.<name>`) is applied to the call in the
// assistant message instead, and is skipped here. How OpenCode's own failed result is
// rendered depends on `epoch` (see `UNRECORDED_RENDER_EPOCH`).
//
// A view may replace both `output` and `attachments` of one result (a screenshot's text
// summarized and its image left out, say). A replaced output leaves the result as its
// text alone, so an `attachments` replacement that comes after it finds no attachment to
// filter: it puts back the ones it keeps, taken from the result as OpenCode built it,
// and with none kept it changes nothing. This is retained only below epoch 3; newer
// views apply both fields to the stored result together.
function renderResult(part: ResultPart, instruction: PlanPart, epoch: number): ResultPart {
  let result: ResultValue = part.result;
  if (epoch >= RENDER_EPOCH_RESULT_EDITS) result = editedResult(part.result, instruction, epoch);
  for (const { field, value } of epoch >= RENDER_EPOCH_RESULT_EDITS ? [] : instruction.replace ?? []) {
    if (field === "output") {
      result = isRestoredError(result)
        ? { ...result, error: value }
        : isOwnError(result, epoch) ? { type: "error", value } : { type: "text", value };
    } else if (field === "attachments" && result?.type === "content") {
      const keep = new Set(value);
      result = { ...result, value: result.value.filter((item, index) => item.type === "text" || keep.has(String(index))) };
    } else if (field === "attachments") {
      const keep = new Set(value);
      const built = part.result;
      const kept = built?.type === "content"
        ? built.value.filter((item, index) => item.type !== "text" && keep.has(String(index)))
        : [];
      // A kept attachment the result never held, or one that can't follow a result which
      // is no longer text (a failed call's), is a plan this request can't be rendered by.
      if (kept.length !== keep.size || (kept.length > 0 && result?.type !== "text")) throw stale(`tool result field ${field}`, { field });
      if (kept.length > 0 && result?.type === "text") {
        result = { type: "content", value: [{ type: "text", text: result.value } as ToolTextContent, ...kept] };
      }
    } else if (field === "delivered") {
      // Which sends still ride the result: the plan's `rides` already lists only those.
    } else if (!field.startsWith("input.")) {
      throw stale(`tool result field ${field}`, { field });
    }
  }
  if (instruction.prefix && instruction.tag != null) {
    const tag = prefix(instruction.tag);
    if (isRestoredError(result)) result = { ...result, error: tag + String(result.error ?? "") };
    else if (result?.type === "text") result = { ...result, value: tag + result.value };
    else if (isOwnError(result, epoch)) result = { ...result, value: tag + errorText(result.value) };
    else if (result?.type === "content") {
      const first = result.value.findIndex((item) => item.type === "text");
      const value = [...result.value];
      if (first >= 0) value[first] = { ...value[first], text: tag + (value[first] as ToolTextContent).text } as ToolTextContent;
      else value.unshift({ type: "text", text: tag + (instruction.empty_result_label ?? "") });
      result = { ...result, value };
    }
  }
  return { ...part, result };
}

// Select attachments by their stored positions, before removing any text items. Text
// takes the first text item's place; images before it must not move behind it.
function editedResult(stored: ResultValue, instruction: PlanPart, epoch: number): ResultValue {
  const edits = instruction.replace ?? [];
  for (const { field } of edits) {
    if (!["output", "attachments", "delivered"].includes(field) && !field.startsWith("input.")) throw stale(`tool result field ${field}`, { field });
  }
  const output = edits.find((edit) => edit.field === "output");
  const attachments = edits.find((edit) => edit.field === "attachments");
  const keep = attachments ? new Set(attachments.value) : undefined;
  const blocks = stored?.type === "content" ? stored.value : [];
  if (keep && [...keep].some((id) => !blocks.some((item, at) => item.type !== "text" && String(at) === id))) throw stale("tool result field attachments", { field: "attachments" });
  if (stored?.type !== "content") {
    if (!output) return stored;
    return isRestoredError(stored) ? { ...stored, error: output.value }
      : isOwnError(stored, epoch) ? { type: "error", value: output.value } : { type: "text", value: output.value };
  }
  if (!output && !keep) return stored;
  let wrote = false;
  const value = blocks.flatMap<(typeof blocks)[number]>((item, at) => {
    if (item.type !== "text") return !keep || keep.has(String(at)) ? [item] : [];
    if (!output) return [item];
    if (wrote) return [];
    wrote = true;
    return [{ ...item, text: output.value } as ToolTextContent];
  });
  if (output && !wrote) value.unshift({ type: "text", text: output.value } as ToolTextContent);
  // Keep the host's established plain text form when no attachment needs the list.
  if (output && value.every((item) => item.type === "text")) return { type: "text", value: output.value };
  return { ...stored, value };
}

// One message with its parts' instructions applied. Parts the plan drops are left out;
// parts that are no contract part stay as they are. Null when nothing is left.
function renderMessage(
  { message, ids, owner }: Traced,
  instructions: Map<string, PlanPart>,
  dropped: Set<string>,
  clean: Clean,
  epoch: number,
  signsAbove: number | undefined,
): Message | null {
  const assistant = message.role === "assistant";
  const prefixed = new Set<string>();
  const out: Part[] = [];
  parts(message).forEach((part, index) => {
    const id = ids[index];
    if (id == null) return out.push(part);
    if (dropped.has(id)) return;
    const instruction = instructions.get(id);
    if (!instruction) return out.push(part);
    try {
      if (part.type === "tool-result") return out.push(renderResult(part, instruction, epoch));
      let rendered: Part = part;
      for (const { field, value } of instruction.replace ?? []) {
        if (field === "text") rendered = { type: "text", text: value as string };
        else if (field.startsWith("input.") && part.type === "tool-call") {
          const call = rendered as ToolCallPart;
          rendered = withoutThoughtSignature({
            ...call,
            input: { ...(call.input as Record<string, unknown>), [field.slice("input.".length)]: value },
          });
        } else if (field === "output" || field === "attachments" || field === "delivered") {
          // Applied to the call's result, which renders separately.
        } else throw stale(`part field ${field}`, { field });
      }
      if (instruction.prefix && instruction.tag != null && rendered.type === "text" && !prefixed.has(id)) {
        prefixed.add(id);
        rendered = { ...rendered, text: assistant ? numberedReply(instruction.tag, rendered.text, clean, epoch, signsAbove) : prefix(instruction.tag) + rendered.text };
      }
      out.push(rendered);
    } catch (error) {
      throw located(error, owner, id);
    }
  });
  if (out.length === 0) return null;
  if (typeof message.content === "string" && out.length === 1 && out[0]!.type === "text") {
    return out[0]!.text === message.content ? message : { ...message, content: out[0]!.text };
  }
  return { ...message, content: out };
}

// The text a finished tool result with no text of its own is numbered on: `[image]` when
// everything it holds is an image, `[file]` otherwise (the view library's
// `empty_result_label`). None for a result that has text or holds nothing.
function emptyResultLabel(result: ResultValue): string | undefined {
  if (result?.type !== "content" || result.value.length === 0 || result.value.some((item) => item.type === "text")) return undefined;
  const images = result.value.every((item) => {
    const source = (item as { media?: { source?: { mediaType?: unknown } } }).media?.source;
    return typeof source?.mediaType === "string" && source.mediaType.startsWith("image/");
  });
  return images ? "[image]" : "[file]";
}

// `message` with the number each of its parts shows put in front of that part: `shown`
// holds, for each content part, its number or null (`numberMessage`). It is `renderMessage`
// for a message no view has edited: a text gets its prefix (an assistant's text cleaned
// first), a tool result gets it where `renderResult` puts it, and every other part goes
// out as OpenCode built it.
export function renderNumbered(message: Message, shown: readonly (number | null)[], clean: Clean, epoch: number, signsAbove?: number): Message {
  const content = parts(message);
  const ids = content.map((_, index) => (shown[index] == null ? null : String(index)));
  const instructions = new Map<string, PlanPart>();
  content.forEach((part, index) => {
    const tag = shown[index];
    if (tag == null) return;
    const instruction: PlanPart = { id: String(index), tag, prefix: true };
    const label = part.type === "tool-result" ? emptyResultLabel(part.result) : undefined;
    if (label !== undefined) instruction.empty_result_label = label;
    instructions.set(String(index), instruction);
  });
  return renderMessage({ message, owner: null, ids }, instructions, new Set(), clean, epoch, signsAbove) ?? message;
}

// A call whose arguments a view edited, without the thought signature a Gemini model put
// on it. Nobody has seen whether Google checks a signature against the arguments it was
// given with. With none, the call goes out signed `skip_thought_signature_validator`,
// the value Google documents for telling it not to check that call's signature, which
// OpenCode's Gemini lowering and antigravity-auth both put on an unsigned first call of
// a step. Other provider state on the call (an item id, say) stays, under whichever of
// the two provider-state keys (`providerStates`) the call carries.
function withoutThoughtSignature(call: ToolCallPart): ToolCallPart {
  let out = call as ToolCallPart & ProviderStateKeys;
  for (const key of ["native", "providerMetadata"] as const) {
    const metadata = out[key];
    if (!metadata || !Object.values(metadata).some((state) => state && "thoughtSignature" in state)) continue;
    const kept = Object.fromEntries(
      Object.entries(metadata).map(([provider, state]) => {
        if (!state || !("thoughtSignature" in state)) return [provider, state];
        const { thoughtSignature: _signature, ...rest } = state;
        return [provider, rest];
      }),
    );
    out = { ...out, [key]: kept };
  }
  return out;
}

export function inserted(item: PlanInsert): Message {
  return { role: item.role, content: item.texts.map((text) => ({ type: "text", text })) };
}

// A tool result with `text` after it: the text follows the result's own text, its error
// text, or its content's last text item (a new text item when the content ends in
// another kind, such as an image). A JSON result can't carry it and is left as it is.
// OpenCode's own failed result (`{type: "error", value}`) carries it after the text its
// value is sent as when `epoch` renders it like any other result, and is left as it is
// before that epoch (see `UNRECORDED_RENDER_EPOCH`).
function appendTo(result: ResultValue, text: string, epoch: number): ResultValue {
  if (result && "error" in result) return { ...result, error: String(result.error ?? "") + text };
  if (result?.type === "text") return { ...result, value: result.value + text };
  if (isOwnError(result, epoch)) return { ...result, value: errorText(result.value) + text };
  if (result?.type === "content") {
    const value = [...result.value];
    const last = value.length - 1;
    if (last >= 0 && value[last]!.type === "text") value[last] = { ...value[last], text: (value[last] as ToolTextContent).text + text } as ToolTextContent;
    else value.push({ type: "text", text });
    return { ...result, value };
  }
  return result;
}

// `messages` with each ride's text after its tool's result, the result found by its call
// id: `rides` lists, by call id, the sends the module delivered with that call's result.
// It is `withRides` for messages whose calls are known without their stored rows.
export function withRidesByCall(messages: readonly Message[], rides: ReadonlyMap<string, readonly Ride[]>, epoch: number): readonly Message[] {
  if (rides.size === 0) return messages;
  return messages.map((message) => {
    if (message.role !== "tool" || !Array.isArray(message.content)) return message;
    let changed = false;
    const content = (message.content as readonly Part[]).map((part) => {
      const listed = part.type === "tool-result" ? rides.get(part.id) : undefined;
      if (listed === undefined || part.type !== "tool-result") return part;
      changed = true;
      return { ...part, result: appendTo(part.result, rideText(listed), epoch) };
    });
    return changed ? { ...message, content } : message;
  });
}

// Where a plan's items list a tool part: its message id and contract part id.
const placeOf = (mid: string, part: string) => `${mid}\u0000${part}`;

// The sends riding each tool part of a plan's `items`, by `placeOf`: each part's `rides`,
// the sends the module delivered with that tool's result (llm-runner `tool_result`
// delivery), in delivery order, exactly as the view library planned them. A ride with
// no text to show is left out.
function ridesOf(items: readonly PlanItem[] | undefined) {
  const rides = new Map<string, Ride[]>();
  for (const item of Array.isArray(items) ? items : []) {
    if (item?.item !== "entry" || !Array.isArray(item.parts)) continue;
    for (const part of item.parts) {
      const listed = (Array.isArray(part?.rides) ? part.rides : []).filter((ride: Ride) => typeof ride?.text === "string");
      if (listed.length > 0) rides.set(placeOf(item.mid, part.id), listed);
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

// The request's messages with each ride's text after its tool's result. `items` are plan
// items, from the request's compaction plan or, for a session without one, from the
// rides-only plan the module answers, so rides reach the model only as a plan lists
// them. A result is found by its call: the stored assistant row holding the call
// (`rows`, OpenCode's session context) and the call's position in that row's content,
// which is the tool part's contract id. The row is the one whose message the result
// follows (`CallFinder`), so a call id a model used again in a later step takes each
// step's own rides. A ride whose result this request doesn't carry is left out. `epoch`
// is the request's render epoch (see `UNRECORDED_RENDER_EPOCH`).
export function withRides(
  messages: readonly Message[],
  rows: readonly StoredRow[],
  items: readonly PlanItem[] | undefined,
  epoch: number = UNRECORDED_RENDER_EPOCH,
): readonly Message[] {
  const rides = ridesOf(items);
  if (rides.size === 0) return messages;
  const calls = new CallFinder(rows);
  return messages.map((message) => {
    calls.passed(message);
    if (message.role !== "tool" || !Array.isArray(message.content)) return message;
    let changed = false;
    const content = (message.content as readonly Part[]).map((part) => {
      if (part.type !== "tool-result") return part;
      const call = calls.find(part.id);
      const listed = call && rides.get(placeOf(call.owner, call.id));
      if (listed === undefined) return part;
      changed = true;
      return { ...part, result: appendTo(part.result, rideText(listed), epoch) };
    });
    return changed ? { ...message, content } : message;
  });
}

// The request's messages rendered from `plan`. `rows` are the session's stored rows the
// request was built from (OpenCode's session context), and `clean` removes from a reply
// the `§N§` numbers the model wrote into it itself (the view library's `clean_reply`).
// Rows up to `through` that no item names are left out; newer rows go out as OpenCode
// built them. From `RENDER_EPOCH_EFFORT_MARKERS` an effort marker follows the turn it
// changes instead of its own row. `epoch` is the render epoch of the plan's view (see
// `UNRECORDED_RENDER_EPOCH`).
export function renderWithPlan(
  messages: readonly Message[],
  rows: readonly StoredRow[],
  plan: HostPlan,
  clean: Clean,
  epoch: number = UNRECORDED_RENDER_EPOCH,
): Message[] {
  const traced = trace(messages, rows);
  const position = new Map(rows.map((row, index) => [row.id, index]));
  const through = plan.through == null ? -1 : position.get(plan.through);
  if (through === undefined) throw stale(`the plan covers ${plan.through}, which isn't stored`);
  const groups = new Map<string | null, Traced[]>();
  for (const entry of traced) {
    if (!groups.has(entry.owner)) groups.set(entry.owner, []);
    groups.get(entry.owner)!.push(entry);
  }
  // Each effort marker by the prompt row of the turn it changes: the first user row after
  // its model switch row (agent switches and idle markers between them render nothing).
  const markers = new Map<string, Traced[]>();
  const turnAt = new Map<Traced, number>();
  if (epoch >= RENDER_EPOCH_EFFORT_MARKERS) {
    let nextUser: Int32Array | undefined;
    for (const entry of traced) {
      if (entry.owner === null || !isEffortChange(entry.message)) continue;
      const from = position.get(entry.owner)! + 1;
      nextUser ??= nextOfType(rows, "user");
      const index = nextUser[from]!;
      if (index < 0) continue;
      const turn = rows[index]!;
      turnAt.set(entry, index);
      if (!markers.has(turn.id)) markers.set(turn.id, []);
      markers.get(turn.id)!.push(entry);
    }
  }
  const out: Message[] = [];
  for (const entry of groups.get(null) ?? []) out.push(entry.message);
  for (const item of plan.items) {
    if (item.item === "insert") {
      out.push(inserted(item));
      continue;
    }
    if (!position.has(item.mid)) throw stale(`the plan keeps ${item.mid}, which this request didn't load`);
    for (const marker of markers.get(item.mid) ?? []) out.push(marker.message);
    const instructions = new Map(item.parts.map((part) => [part.id, part]));
    const dropped = new Set(plan.drop?.[item.mid] ?? []);
    for (const entry of groups.get(item.mid) ?? []) {
      const rendered = renderMessage(entry, instructions, dropped, clean, epoch, plan.signs_above);
      if (rendered) out.push(rendered);
    }
  }
  for (const entry of traced) {
    if (entry.owner === null) continue;
    // A marker placed by its turn goes out with that turn: after `through` with the rows
    // OpenCode built, or above with the plan item that keeps the prompt.
    const turn = turnAt.get(entry);
    const at = turn ?? position.get(entry.owner);
    if (at !== undefined && at > through) out.push(entry.message);
  }
  return out;
}

// `messages` without the stored messages `excluded` names, by id, and without the tool
// results of a reply left out this way. OpenCode puts a reply's results in the tool
// messages right after it, so those go with it. The module lists the messages a restart
// left behind: the reply a stopped harness was writing, and the prompt the module stored
// to start the run again (`Surface.excluded_message_ids`). The model never sees them, so
// the request that resumes a run is the request the restart cut.
export function withoutMessages(messages: readonly Message[], excluded: ReadonlySet<string> | undefined): readonly Message[] {
  if (!excluded || excluded.size === 0 || !Array.isArray(messages)) return messages;
  const out: Message[] = [];
  let resultsLeftOut = false;
  for (const message of messages) {
    if (message.role === "tool") {
      if (!resultsLeftOut) out.push(message);
      continue;
    }
    resultsLeftOut = typeof message.id === "string" && excluded.has(message.id);
    if (!resultsLeftOut) out.push(message);
  }
  return out.length === messages.length ? messages : out;
}

// `messages` without the parts `drop` names: by stored row id, the contract part ids that
// row's messages leave out. Once the tools a session offers its model change, Anthropic
// rejects the signed reasoning (thinking with a signature) written before the change, so
// the module names those parts this way (the session's "signed floor"), and a session
// without a compaction plan gets them in its rides-only plan (`RidePlan.drop`). Each message is traced to the row it
// renders, as for a plan, and loses only the named parts, so every other byte goes out as
// OpenCode built it; a message left with no part goes out not at all, as a plan leaves it.
export function withoutParts(
  messages: readonly Message[],
  rows: readonly StoredRow[],
  drop: Readonly<Record<string, readonly string[]>> | undefined,
): readonly Message[] {
  if (!drop || Object.keys(drop).length === 0) return messages;
  const out: Message[] = [];
  for (const { message, owner, ids } of trace(messages, rows)) {
    const dropped = new Set(owner === null ? [] : drop[owner] ?? []);
    const all = parts(message);
    const kept = all.filter((_, index) => !(ids[index] != null && dropped.has(ids[index]!)));
    if (kept.length === all.length) out.push(message);
    else if (kept.length > 0) out.push({ ...message, content: kept });
  }
  return out;
}

// `messages` with each plan note placed right after the user message it names: one
// system message per text, notes for the same message in the order listed. A plan note
// tells the model of a plan change that waits for the next prompt-cache rebuild
// (`runner::plan_notes` in the module); it is never stored, so every request places the
// same notes at the same messages and the bytes before them never change. OpenCode sends
// such a system message to the model as the plan owner's words where the route allows it,
// and the module lists notes only for those routes. `missing` names the notes whose
// message the request doesn't carry (a view dropped it): they are left out, and the
// module is told, so the next run places a fresh note.
export function placePlanNotes(messages: readonly Message[], notes: readonly PlanNote[] | undefined) {
  const byMessage = new Map<string, Message[]>();
  for (const note of Array.isArray(notes) ? notes : []) {
    if (typeof note?.after !== "string" || !Array.isArray(note.texts)) continue;
    const placed = byMessage.get(note.after) ?? [];
    for (const text of note.texts) {
      if (typeof text === "string") placed.push({ role: "system", content: [{ type: "text", text }] } as Message);
    }
    byMessage.set(note.after, placed);
  }
  if (byMessage.size === 0) return { messages: messages as Message[], missing: [] as string[] };
  const out: Message[] = [];
  const found = new Set<string>();
  for (const message of messages) {
    out.push(message);
    const id = message.role === "user" && typeof message.id === "string" ? message.id : undefined;
    if (id === undefined || found.has(id) || !byMessage.has(id)) continue;
    found.add(id);
    out.push(...byMessage.get(id)!);
  }
  return { messages: out, missing: [...byMessage.keys()].filter((after) => !found.has(after)) };
}

// A part's provider state, by provider key (`{anthropic: {signature}}`, say). OpenCode
// hands hooks this as `providerMetadata`. From 2.4.6 its own schema names it `native`
// and renames it back for hooks (`SessionHookMessage.toHook`); when a hook's part has
// both keys, OpenCode sends `native`. So `native` is read first, then the older key: a
// reader that knew only the older one would see every signed thinking block as unsigned
// if hooks were ever handed `native`.
type ProviderStates = Record<string, Record<string, unknown> | undefined>;
type ProviderStateKeys = { native?: ProviderStates; providerMetadata?: ProviderStates };
const providerStates = (part: Part): ProviderStates | undefined =>
  (part as ProviderStateKeys).native ?? (part as ProviderStateKeys).providerMetadata;

// OpenCode checks the model and credential before replay. Its Anthropic adapter
// uses the same metadata key for subscriptions and API keys.
function signedReasoning(part: Part): boolean {
  const encrypted = (part as { encrypted?: unknown }).encrypted;
  if (typeof encrypted === "string" && encrypted !== "") return true;
  const state = providerStates(part)?.anthropic;
  return (typeof state?.signature === "string" && state.signature.trim() !== "") || typeof state?.redactedData === "string";
}

// Whether reasoning part `part` is a thinking block that ended without a signature (a
// failed or cut reply), recorded with an explicitly empty one. OpenCode keys that record
// by its API's metadata key, not by the request's provider id: a custom provider id
// served through its Anthropic adapter records it under `anthropic`. OpenCode 2.4.4 left
// such a block out of every later request; 2.4.5 sends it back as thinking with an empty
// signature on every provider id served through that adapter. A part signed, redacted or
// encrypted under any key is never this.
function emptySignature(part: Part): boolean {
  const encrypted = (part as { encrypted?: unknown }).encrypted;
  if (typeof encrypted === "string" && encrypted !== "") return false;
  const states = Object.values(providerStates(part) ?? {});
  const signed = states.some((state) =>
    (typeof state?.signature === "string" && state.signature.trim() !== "") || typeof state?.redactedData === "string");
  return !signed && states.some((state) => typeof state?.signature === "string" && state.signature.trim() === "");
}

/**
 * `messages` for a request to `provider`, with every reasoning part on an Anthropic
 * request that isn't a block Anthropic signed itself left out. OpenCode hands another
 * model's reasoning on without its signature after a model switch, and its Anthropic
 * adapter then sends it as thinking with an empty signature. That copies model reasoning
 * into the prompt, which Anthropic refuses as reasoning extraction (against its terms;
 * repeated, it can get the signed-in account suspended), and the new model couldn't use
 * it anyway. An assistant message left with nothing is left out with it. Reasoning takes
 * no part number, so numbering is unchanged.
 *
 * OpenCode Go passes its Claude models' requests on to Anthropic, so the same holds there.
 *
 * A request to any other provider leaves out only reasoning recorded with an explicitly
 * empty signature: a provider id served through OpenCode's Anthropic adapter (a company
 * gateway, say) would otherwise get it back as unsigned thinking from OpenCode 2.4.5 on,
 * and leaving it out keeps the bytes 2.4.4 sent. Every other part, including another
 * model's signed or unsigned reasoning, keeps OpenCode's own handling.
 *
 * Applied to every message a request renders: the whole request when it is rendered in
 * full, and only the appended tail when it is joined to a kept one, whose own messages
 * passed through here when they were first sent. So both give the same bytes.
 */
export function withoutUnsignedReasoning(messages: readonly Message[], provider: string | undefined, model?: string): readonly Message[] {
  if (provider === undefined) return messages;
  const anthropic = provider === "anthropic" || provider === "anthropic-platform"
    || (provider === "opencode-go" && model?.startsWith("claude-") === true);
  const keep = anthropic
    ? (part: Part) => part.type !== "reasoning" || signedReasoning(part)
    : (part: Part) => part.type !== "reasoning" || !emptySignature(part);
  let changed = false;
  const out: Message[] = [];
  for (const message of messages) {
    if (message.role !== "assistant" || typeof message.content === "string") {
      out.push(message);
      continue;
    }
    const content = message.content.filter(keep);
    if (content.length === message.content.length) {
      out.push(message);
      continue;
    }
    changed = true;
    if (content.length > 0) out.push({ ...message, content });
  }
  return changed ? out : messages;
}

// The id of the newest stored message a model request carries. OpenCode gives a message built
// from a stored row that row's id. A tool result has none and follows its call's message, and
// a system message is OpenCode's own note, whose id (from 2.7.0 on) needn't be a stored row's.
export function newestId(messages: readonly Message[] | undefined): string | undefined {
  for (let at = (messages?.length ?? 0) - 1; at >= 0; at--) {
    const message = messages![at];
    if (message?.role !== "system" && typeof message?.id === "string" && message.id) return message.id;
  }
  return undefined;
}
