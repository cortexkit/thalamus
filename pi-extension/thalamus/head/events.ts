import { randomUUID } from "node:crypto";
import { createEvents as createBatcher } from "../shim/events.ts";
import type { EventsOptions, StreamEvent } from "../shim/events.ts";
import type { Head } from "./window.ts";
import type { HeadSession } from "./bootstrap.ts";
import type { AgentMessage, AnyHook, ExtensionAPI, ExtensionContext } from "../host.ts";
import type { EventsBody } from "../wire.ts";

// One frame of the live stream: a durable lifecycle `control`, `display` text, or a
// reply block's start (`block_started`), with the event it carries and its place in the
// session's one sequence (`seq`). A block start leaves as the runner's flat form
// (`prepare`); like display, it is rebuilt from the stream's state, never journaled.
export type Frame = StreamEvent & {
  kind: "control" | "display" | "block_started";
  event: { type: string; mid?: string; live_id?: string; _arguments?: unknown; _result?: unknown; [field: string]: unknown };
  seq?: number;
  role?: string;
};
// A reply block the stream announced, by content index: its display kind and, for a
// tool call, the call's id and tool.
type BlockStart = { block: string; tool_call_id?: string; name?: string };
// What the stream knows of one message: the entry id Pi stored it under once known, its
// temporary live id, its announced blocks, and its streamed text by content part.
type MessageState = {
  message: AgentMessage;
  mid: string | undefined;
  liveId: string;
  liveUsed: boolean;
  startedSent: boolean;
  ended: boolean;
  blocks: Map<string, BlockStart>;
  parts: Map<string, { type: string; text: string; call?: string; name?: string }>;
};
// Pi's message and tool events, as far as the stream reads them.
type MessageEvent = { message: AgentMessage; assistantMessageEvent?: { type?: string; contentIndex?: number; delta?: string; partial?: AgentMessage } };
// `partialResult` is an update's result so far, which the stream doesn't report.
type ToolEvent = { toolCallId: string; toolName?: string; args?: unknown; isError?: boolean; result?: unknown; partialResult?: unknown };
type TurnEvent = { message?: AgentMessage; messageEntryId?: string; toolResults?: AgentMessage[]; toolResultEntryIds?: string[] };
// The entry id Pi stored a message under, found from the session (compose.ts).
type Identify = (message: AgentMessage, ctx: ExtensionContext) => string | undefined;

const display = (frame: Frame) => frame.kind !== "control";
// Pi's per-block start updates and the display kind each opens. Pi puts each start
// before any content of its slot, at the slot's own `contentIndex`.
const STARTS: Record<string, string> = { text_start: "text", thinking_start: "reasoning", toolcall_start: "tool_call" };
// The block a delta writes into, for a delta whose start the stream missed.
const DELTA_BLOCKS: Record<string, string> = { text_delta: "text", reasoning_delta: "reasoning", tool_input_delta: "tool_call" };
// The display kind of a stored content slot, as the runner's Pi projection shows it.
const SLOT_BLOCKS: Record<string, string> = { text: "text", thinking: "reasoning", toolCall: "tool_call", image: "file" };

// The most a call's arguments may take in its start, encoded as JSON text. A post holds
// 512 KiB with everything around them. Larger ones are left out, and the runner takes them
// from the stored message.
const ARGUMENT_BYTES = 480 * 1024;

// Pi stores the tool's content on the result message. Like the Pi display row,
// count its text blocks concatenated in order, without separators or attachments.
function resultContentBytes(result: unknown): number {
  const content = (result as { content?: unknown } | null | undefined)?.content;
  if (typeof content === "string") return Buffer.byteLength(content, "utf8");
  if (!Array.isArray(content)) return 0;
  const text = (content as ({ type?: unknown; text?: unknown } | null)[])
    .flatMap((part) => part?.type === "text" && typeof part.text === "string" ? [part.text] : [])
    .join("");
  return Buffer.byteLength(text, "utf8");
}

// Pi gives a message its entry id only when it stores it, at the message's end, so
// a reply streams before it has one. Its live text goes out under a temporary
// `live_id` meanwhile, and its `message_started` waits for the stored id, then names
// both so a reader moves the words over (runner contract `live_ids`). Lifecycle
// controls are durable and always carry the stored id; nothing is matched by text.
// Runs aren't reported: the runner starts and ends them from the entries it stores.
// Reply blocks are announced only while the module declares block order (`blockOrder`,
// from its open answer). Until then the stream sends exactly what it sent before block
// starts existed: no `block_started`, and a message counts as having streamed under its
// live id only once it showed words.
export function createEvents({ post, identify = () => undefined, blockOrder = () => false, ...options }: Omit<EventsOptions, "post"> & {
  post: (body: EventsBody) => Promise<{ accepted?: boolean } | null | undefined>;
  identify?: Identify;
  blockOrder?: () => boolean;
}) {
  let sequence = 0;
  let run: boolean | undefined;
  let assistant: MessageState | undefined;
  let messages = new Map<AgentMessage, MessageState>();
  let calls = new Map<string, { state: MessageState; ended: boolean }>();
  let waiting: { item: Frame; state?: MessageState }[] = [];
  let history: { item: Frame; state?: MessageState }[] = [];
  let recoverDisplay = false;
  const unacked = new Map<number, Frame>();
  const frame = (kind: Frame["kind"], event: Frame["event"], extra?: object): Frame => ({ kind, event, ...extra });
  const number = (item: Frame): Frame => ({ ...item, seq: ++sequence });

  function prepare(item: Frame): Frame {
    if (item.kind === "block_started") {
      const { event: { type: _type, ...start }, ...frame } = item;
      return { ...frame, ...start } as unknown as Frame;
    }
    const { _arguments, _result, ...event }: Frame["event"] = item.event;
    if (Object.hasOwn(item.event, "_arguments")) {
      // Pi can report a call's end without its arguments, and its start may have been missed.
      const text = JSON.stringify(_arguments) as string | undefined;
      event.arguments_truncated = text === undefined
        || Buffer.byteLength(JSON.stringify(text), "utf8") > ARGUMENT_BYTES;
      event.arguments = event.arguments_truncated ? "" : text;
    }
    if (Object.hasOwn(item.event, "_result")) {
      event.output_bytes = resultContentBytes(_result);
    }
    return { ...item, event };
  }

  // One state per message, though Pi may hand the same reply over as several objects.
  const states = () => new Set(messages.values());
  const key = (state: MessageState) => {
    if (state.startedSent) return { mid: state.mid };
    state.liveUsed = true;
    return { live_id: state.liveId };
  };
  // The reset, then every block start, then the words: a snapshot too long for one post
  // is sent in pages (shim/events.ts), and no page may carry words ahead of their block.
  function snapshot() {
    const result = [frame("display", { type: "display_reset" })];
    const streaming = [...states()].filter((state) => !state.ended && state.message.role === "assistant");
    for (const state of streaming) {
      result.push(...starts(state).map((item) => ({ ...item, event: { ...item.event, ...key(state) } })));
    }
    for (const state of streaming) {
      for (const [part, value] of state.parts) {
        if (value.text) result.push(frame("display", { ...replayed(part, value), ...key(state) }));
      }
    }
    return result;
  }
  // A reset withdraws every announcement, so a replay announces the message's blocks
  // again, in content order, before any of its text.
  function starts(state: MessageState) {
    return [...state.blocks].sort(([a], [b]) => Number(a) - Number(b))
      .map(([part, start]) => frame("block_started", { type: "block_started", part, ...start }));
  }

  // The batcher carries this stream's frames as its events.
  const queue = createBatcher({ ...options, display: display as unknown as EventsOptions["display"], prepare: prepare as unknown as EventsOptions["prepare"],
    // Recovery replaces the entire incomplete batch. Controls stay in this
    // unacknowledged journal until post accepts them, even if controls alone fill
    // the shared queue. Display is rebuilt from current absolute text instead.
    replaceable: () => true,
    recover: () => {
      recoverDisplay = unacked.size > 0;
      if (unacked.size) return [...unacked.values()].map(prepare);
      return snapshot().map(number).map(prepare);
    },
    post: async ({ batch, gap }) => {
      const frames = batch as Frame[];
      const unique = [...new Map(frames.map((item) => [item.seq!, item])).values()]
        .filter((item) => display(item) || unacked.has(item.seq!))
        .sort((a, b) => a.seq! - b.seq!);
      const reply = await post({ batch: unique, gap });
      if (reply?.accepted !== false) {
        for (const item of unique) if (!display(item)) unacked.delete(item.seq!);
        // The drain's byte bound may have left some recovered controls for the
        // next batch. Re-offer them through the same scheduler, not a second one.
        for (const item of unacked.values()) queue.push(item);
        if (!unacked.size && recoverDisplay) {
          recoverDisplay = false;
          restoreDisplay();
        }
      }
      return reply;
    },
  });

  // Controls go out in order, each once its message has a stored id; one still
  // waiting holds the controls after it. Live text never waits: it is keyed by the
  // stored id once the message's message_started has gone out, by its live_id before.
  function release() {
    const held: typeof waiting = [];
    for (const entry of waiting) {
      const { item, state } = entry;
      if (!display(item)) {
        if (held.length || (state && !state.mid)) { held.push(entry); continue; }
        if (state) {
          item.event.mid = state.mid;
          if (item.event.type === "message_started") {
            if (state.liveUsed) item.event.live_id = state.liveId;
            state.startedSent = true;
          }
        }
      } else if (state && !item.event.mid && !item.event.live_id) {
        Object.assign(item.event, key(state));
      }
      // Assign only at handoff, so the one sequence spans both lanes in send order.
      const ready = number(item);
      if (!display(ready)) unacked.set(ready.seq!, ready);
      queue.push(ready);
    }
    waiting = held;
  }
  function restoreDisplay() {
    for (const item of snapshot()) waiting.push({ item });
    release();
  }
  function emit(kind: Frame["kind"], event: Frame["event"], state?: MessageState, replay = false, extra: object | undefined = undefined) {
    const item = frame(kind, event, extra);
    if (kind === "control" && !replay) history.push({ item, state });
    waiting.push({ item, state });
    release();
  }
  function bind(message: AgentMessage | undefined, mid: string | undefined) {
    const state = messages.get(message!);
    if (!state || typeof mid !== "string" || !mid) return;
    if (state.mid && state.mid !== mid) throw new Error("pi_message_identity_changed");
    // An entry names one message: one found for two (two equal extension messages Pi
    // stored next to each other) is left to the message that has it.
    if (!state.mid && [...states()].some((other) => other !== state && other.mid === mid)) return;
    state.mid = mid;
    release();
  }
  // Pi starts a reply with one object and may update and end it with others (the
  // agent loop starts with a copy and ends with the final message), so an assistant
  // object not seen before belongs to the reply streaming now, unless it starts one.
  function stateFor(message: AgentMessage, ctx: ExtensionContext, starting = false) {
    let state = messages.get(message);
    if (!state && !starting && message.role === "assistant" && assistant && !assistant.ended) {
      state = assistant;
      // Each piece of a reply comes with an object of its own. Only the newest is kept: an
      // earlier one is taken for the reply streaming now, too.
      messages.delete(state.message);
      messages.set(message, state);
      state.message = message;
    }
    if (!state) {
      state = { message, mid: undefined, liveId: `live-${randomUUID()}`, liveUsed: false,
        startedSent: false, ended: false, blocks: new Map(), parts: new Map() };
      messages.set(message, state);
      if (message.role === "assistant") assistant = state;
      // The frame names a user or custom message's role, beside the event: a send stores
      // one of these, and the runner holds its start until it knows that send's sender.
      const role = message.role === "user" || message.role === "custom" ? { role: message.role } : undefined;
      emit("control", { type: "message_started" }, state, false, role);
    }
    bind(message, identify(message, ctx));
    return state;
  }
  // Pi stores a message after its own message_end handlers run, so an id turns up at
  // a later event: look again for every message still without one.
  function bindPending(ctx: ExtensionContext) {
    for (const state of states()) if (!state.mid) bind(state.message, identify(state.message, ctx));
  }
  // Announce a block once, before anything of it is shown. A delta whose start the
  // stream never saw (it attached mid-reply) announces its block from the delta's kind.
  function announce(state: MessageState, index: string | number | undefined, block: string, call?: unknown, name?: unknown) {
    const part = String(index);
    if (!blockOrder() || !/^(0|[1-9][0-9]*)$/.test(part) || state.blocks.has(part)) return;
    const start: BlockStart = { block };
    if (block === "tool_call" && typeof call === "string") {
      start.tool_call_id = call;
      if (typeof name === "string") start.name = name;
    }
    state.blocks.set(part, start);
    emit("block_started", { type: "block_started", part, ...start }, state);
  }
  function blockStart(state: MessageState, index: number | undefined, block: string, partial: AgentMessage | undefined) {
    const slot = typeof index === "number"
      ? ((partial ?? state.message) as { content?: unknown[] }).content?.[index] as { type?: string; id?: unknown; name?: unknown } | undefined
      : undefined;
    if (block === "tool_call" && slot?.type === "toolCall") announce(state, index, block, slot.id, slot.name);
    else announce(state, index, block);
  }
  function announceThrough(state: MessageState, content: readonly { type?: string }[], through: number) {
    for (const [index, slot] of content.slice(0, through + 1).entries()) {
      const block = SLOT_BLOCKS[slot.type ?? ""] ?? "other";
      const call = slot as { id?: unknown; name?: unknown };
      announce(state, index, block, call.id, call.name);
    }
  }
  function delta(state: MessageState, part: string | number | undefined, type: string, text: string) {
    part = String(part);
    const previous = state.parts.get(part)?.text ?? "";
    state.parts.set(part, { type, text: previous + text });
    if (text) {
      announce(state, part, DELTA_BLOCKS[type]);
      emit("display", { type, part, delta: text }, state);
    }
  }
  // A tool call's arguments as the model writes them (`toolcall_delta`), named by the
  // call's id and tool, which Pi's message so far holds at that content index. Every chunk
  // names the tool; the runner keeps the name only on the first a reader gets.
  function toolInput(state: MessageState, index: number | undefined, text: string, partial: AgentMessage | undefined) {
    const content = ((partial ?? state.message) as { content?: unknown[] }).content;
    const call = typeof index === "number" ? content?.[index] as { type?: string; id?: unknown; name?: unknown } | undefined : undefined;
    if (call?.type !== "toolCall" || typeof call.id !== "string" || typeof call.name !== "string" || !text) return;
    const part = String(index);
    const previous = state.parts.get(part)?.text ?? "";
    state.parts.set(part, { type: "tool_input_delta", text: previous + text, call: call.id, name: call.name });
    announce(state, part, "tool_call", call.id, call.name);
    emit("display", { type: "tool_input_delta", part, tool_call_id: call.id, tool_name: call.name, delta: text }, state);
  }
  function replayed(part: string, value: { type: string; text: string; call?: string; name?: string }) {
    return value.type === "tool_input_delta"
      ? { type: value.type, part, tool_call_id: value.call, tool_name: value.name, delta: value.text }
      : { type: value.type, part, delta: value.text };
  }
  function finalText(state: MessageState) {
    if (state.message.role !== "assistant") return;
    const content = state.message.content ?? [];
    for (const [index, part] of content.entries()) {
      const type = part.type === "text" ? "text_delta" : part.type === "thinking" ? "reasoning_delta" : null;
      if (!type) continue;
      const text = part.type === "text" ? part.text : (part as { thinking?: string }).thinking;
      const before = state.parts.get(String(index))?.text ?? "";
      if (typeof text !== "string" || text === before) continue;
      // Words found only in the whole message (no live start for them) show after every
      // earlier block of the message is announced, in the message's own order.
      announceThrough(state, content, index);
      if (!text.startsWith(before)) {
        state.parts.set(String(index), { type, text });
        emit("display", { type: "display_reset" });
        for (const current of states()) {
          if (current.ended) continue;
          for (const item of starts(current)) emit(item.kind, item.event, current);
          for (const [part, value] of current.parts) {
            if (value.text) emit("display", replayed(part, value), current);
          }
        }
      } else delta(state, index, type, text.slice(before.length));
    }
  }

  function toolStart(event: ToolEvent, ctx: ExtensionContext) {
    bindPending(ctx);
    if (!run || !assistant || calls.has(event.toolCallId)) return;
    calls.set(event.toolCallId, { state: assistant, ended: false });
    emit("control", { type: "tool_started", tool_call_id: event.toolCallId,
      name: event.toolName, _arguments: event.args }, assistant);
  }

  return {
    queue, bind,
    // How many message objects are kept, for the tests.
    kept: () => messages.size,
    agentStart() {
      if (run) return;
      // A control can wait here only for a message never named, which nothing reports
      // now: it goes, so a message never named costs its own lifecycle, never the
      // stream's.
      waiting = [];
      run = true;
      messages = new Map(); calls = new Map(); history = []; assistant = undefined;
    },
    messageStart(event: MessageEvent, ctx: ExtensionContext) {
      if (!run) return;
      bindPending(ctx);
      finalText(stateFor(event.message, ctx, true));
    },
    messageUpdate(event: MessageEvent, ctx: ExtensionContext) {
      if (!run) return;
      const state = stateFor(event.message, ctx);
      if (state.message.role !== "assistant") return;
      const update = event.assistantMessageEvent;
      if (update?.type && STARTS[update.type]) {
        blockStart(state, update.contentIndex, STARTS[update.type], update.partial);
      } else if (update?.type === "text_delta" || update?.type === "thinking_delta") {
        delta(state, update.contentIndex, update.type === "text_delta" ? "text_delta" : "reasoning_delta", update.delta!);
      } else if (update?.type === "toolcall_delta") {
        toolInput(state, update.contentIndex, update.delta ?? "", update.partial);
      }
    },
    messageEnd(event: MessageEvent, ctx: ExtensionContext) {
      if (!run) return;
      bindPending(ctx);
      const state = stateFor(event.message, ctx);
      if (state.ended) return;
      finalText(state);
      state.ended = true;
      // The runner can seal the stored reply only after every block start above
      // has passed through the queue. The private flag is replayed with the finish.
      const finish = blockOrder() && state.message.role === "assistant"
        ? { type: "message_finished", display_ended: true }
        : { type: "message_finished" };
      emit("control", finish, state);
    },
    toolStart,
    toolUpdate(event: ToolEvent, ctx: ExtensionContext) {
      // Pi's partialResult is not a finished tool result. There is no canonical
      // tool-output display lane; an update can only establish a missed start.
      toolStart(event, ctx);
    },
    toolEnd(event: ToolEvent, ctx: ExtensionContext) {
      toolStart(event, ctx);
      const call = calls.get(event.toolCallId);
      if (!call || call.ended) return;
      call.ended = true;
      emit("control", { type: "tool_finished", tool_call_id: event.toolCallId,
        outcome: event.isError ? "error" : "ok", _result: event.result }, call.state);
    },
    turnEnd(event: TurnEvent, ctx: ExtensionContext) {
      bind(event.message, event.messageEntryId);
      for (const [index, message] of (event.toolResults ?? []).entries()) bind(message, event.toolResultEntryIds?.[index]);
      // User entries have no turn_end id field. Integration resolves them from
      // persisted entries; it must not match repeated messages by their text.
      bindPending(ctx);
    },
    agentSettled(_event: unknown, ctx: ExtensionContext) {
      if (!run) return;
      bindPending(ctx);
      // A message Pi never stored (an aborted reply it dropped), or one whose entry was
      // never found, has no id to report its lifecycle under: its controls go, from the
      // replay too, those queued behind it go out, and its live text ends with a reset.
      const lost = [...states()].filter((state) => !state.mid);
      if (lost.length) {
        const kept = ({ state }: { state?: MessageState }) => !state || !lost.includes(state);
        waiting = waiting.filter(kept);
        history = history.filter(kept);
        if (lost.some((state) => state.liveUsed)) emit("display", { type: "display_reset" });
      }
      release();
      if (blockOrder()) {
        const mids = [...states()].filter((state) => state.message.role === "assistant")
          .flatMap((state) => state.mid ? [state.mid] : []);
        if (mids.length) emit("control", { type: "display_drained", mids });
      }
      run = undefined;
    },
    attach() {
      // A receiver rebuilds lifecycle first, then resets display and restores live
      // absolute parts. Fresh sequence numbers share the live stream's counter.
      for (const { item, state } of history) emit("control", { ...item.event }, state, true);
      restoreDisplay();
    },
    close() { queue.close(); waiting = []; history = []; messages.clear(); calls.clear(); unacked.clear(); },
  };
}

// Like registerWindow, this registrar admits only attached sessions and lets the
// integration layer bind the opened connection to post and identify.
export type LiveEvents = ReturnType<typeof createEvents>;
type Handler = (event: never, ctx: ExtensionContext) => void;

export function registerEvents(pi: ExtensionAPI, { head, create }: {
  head: Head;
  create: (session: HeadSession & { sessionID: string }) => LiveEvents;
}) {
  const streams = new Map<string, { connection: HeadSession["connection"]; events: LiveEvents }>();
  function active(ctx: ExtensionContext) {
    const sessionID = ctx.sessionManager.getSessionId();
    const session = head.session(sessionID);
    if (!session) return undefined;
    if (streams.get(sessionID)?.connection !== session.connection) {
      streams.get(sessionID)?.events.close();
      streams.set(sessionID, { connection: session.connection,
        events: create({ sessionID, ...session }) });
    }
    return streams.get(sessionID)!.events;
  }
  const hooks = {
    agent_start: "agentStart", message_start: "messageStart", message_update: "messageUpdate",
    message_end: "messageEnd", tool_execution_start: "toolStart", tool_execution_update: "toolUpdate",
    tool_execution_end: "toolEnd", turn_end: "turnEnd", agent_settled: "agentSettled",
  } as const;
  // Each hook calls the stream's method of the same purpose with Pi's event.
  for (const [name, method] of Object.entries(hooks)) {
    (pi.on as AnyHook)(name, (event, ctx) => { (active(ctx) as unknown as Record<string, Handler> | undefined)?.[method](event as never, ctx); });
  }
  pi.on("session_shutdown", (_event, ctx) => {
    const id = ctx.sessionManager.getSessionId();
    streams.get(id)?.events.close();
    streams.delete(id);
  });
  return { events: (id: string) => streams.get(id)?.events };
}
