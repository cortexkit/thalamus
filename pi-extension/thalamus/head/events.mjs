import { randomUUID } from "node:crypto";
import { createEvents as createBatcher } from "../shim/events.mjs";

const display = (frame) => frame.kind === "display";

// Pi gives a message its entry id only when it stores it, at the message's end, so
// a reply streams before it has one. Its live text goes out under a temporary
// `live_id` meanwhile, and its `message_started` waits for the stored id, then names
// both so a reader moves the words over (runner contract `live_ids`). Lifecycle
// controls are durable and always carry the stored id; nothing is matched by text.
// Runs aren't reported: the runner starts and ends them from the entries it stores.
export function createEvents({ post, identify = () => undefined, ...options }) {
  let sequence = 0;
  let run;
  let assistant;
  let messages = new Map();
  let calls = new Map();
  let waiting = [];
  let history = [];
  let recoverDisplay = false;
  const unacked = new Map();
  const frame = (kind, event, extra) => ({ kind, event, ...extra });
  const number = (item) => ({ ...item, seq: ++sequence });

  function prepare(item) {
    const { _arguments, _result, ...event } = item.event;
    if (Object.hasOwn(item.event, "_arguments")) {
      event.arguments = JSON.stringify(_arguments);
      event.arguments_truncated = false;
    }
    if (Object.hasOwn(item.event, "_result")) {
      event.output_bytes = Buffer.byteLength(JSON.stringify(_result ?? null), "utf8");
    }
    return { ...item, event };
  }

  // One state per message, though Pi may hand the same reply over as several objects.
  const states = () => new Set(messages.values());
  const key = (state) => {
    if (state.startedSent) return { mid: state.mid };
    state.liveUsed = true;
    return { live_id: state.liveId };
  };
  function snapshot() {
    const result = [frame("display", { type: "display_reset" })];
    for (const state of states()) {
      if (state.ended || state.message.role !== "assistant") continue;
      for (const [part, value] of state.parts) {
        if (value.text) result.push(frame("display", {
          type: value.type, ...key(state), part, delta: value.text,
        }));
      }
    }
    return result;
  }

  const queue = createBatcher({ ...options, display, prepare,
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
      const unique = [...new Map(batch.map((item) => [item.seq, item])).values()]
        .filter((item) => display(item) || unacked.has(item.seq))
        .sort((a, b) => a.seq - b.seq);
      const reply = await post({ batch: unique, gap });
      if (reply?.accepted !== false) {
        for (const item of unique) if (!display(item)) unacked.delete(item.seq);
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
    const held = [];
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
      if (!display(ready)) unacked.set(ready.seq, ready);
      queue.push(ready);
    }
    waiting = held;
  }
  function restoreDisplay() {
    for (const item of snapshot()) waiting.push({ item });
    release();
  }
  function emit(kind, event, state, replay = false, extra = undefined) {
    const item = frame(kind, event, extra);
    if (kind === "control" && !replay) history.push({ item, state });
    waiting.push({ item, state });
    release();
  }
  function bind(message, mid) {
    const state = messages.get(message);
    if (!state || typeof mid !== "string" || !mid) return;
    if (state.mid && state.mid !== mid) throw new Error("pi_message_identity_changed");
    state.mid = mid;
    release();
  }
  // Pi starts a reply with one object and may update and end it with others (the
  // agent loop starts with a copy and ends with the final message), so an assistant
  // object not seen before belongs to the reply streaming now, unless it starts one.
  function stateFor(message, ctx, starting = false) {
    let state = messages.get(message);
    if (!state && !starting && message.role === "assistant" && assistant && !assistant.ended) {
      state = assistant;
      messages.set(message, state);
      state.message = message;
    }
    if (!state) {
      state = { message, mid: undefined, liveId: `live-${randomUUID()}`, liveUsed: false,
        startedSent: false, ended: false, parts: new Map() };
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
  function bindPending(ctx) {
    for (const state of states()) if (!state.mid) bind(state.message, identify(state.message, ctx));
  }
  function delta(state, part, type, text) {
    part = String(part);
    const previous = state.parts.get(part)?.text ?? "";
    state.parts.set(part, { type, text: previous + text });
    if (text) emit("display", { type, part, delta: text }, state);
  }
  function finalText(state) {
    if (state.message.role !== "assistant") return;
    for (const [index, part] of (state.message.content ?? []).entries()) {
      const type = part.type === "text" ? "text_delta" : part.type === "thinking" ? "reasoning_delta" : null;
      if (!type) continue;
      const text = part.type === "text" ? part.text : part.thinking;
      const before = state.parts.get(String(index))?.text ?? "";
      if (typeof text !== "string" || text === before) continue;
      if (!text.startsWith(before)) {
        state.parts.set(String(index), { type, text });
        emit("display", { type: "display_reset" });
        for (const current of states()) {
          if (current.ended) continue;
          for (const [part, value] of current.parts) {
            if (value.text) emit("display", { type: value.type, part, delta: value.text }, current);
          }
        }
      } else delta(state, index, type, text.slice(before.length));
    }
  }

  function toolStart(event, ctx) {
    bindPending(ctx);
    if (!run || !assistant || calls.has(event.toolCallId)) return;
    calls.set(event.toolCallId, { state: assistant, ended: false });
    emit("control", { type: "tool_started", tool_call_id: event.toolCallId,
      name: event.toolName, _arguments: event.args }, assistant);
  }

  return {
    queue, bind,
    agentStart() {
      if (run) return;
      if (waiting.length) throw new Error("pi_message_identity_missing");
      run = true;
      messages = new Map(); calls = new Map(); history = []; assistant = undefined;
    },
    messageStart(event, ctx) {
      if (!run) return;
      bindPending(ctx);
      finalText(stateFor(event.message, ctx, true));
    },
    messageUpdate(event, ctx) {
      if (!run) return;
      const state = stateFor(event.message, ctx);
      if (state.message.role !== "assistant") return;
      const update = event.assistantMessageEvent;
      if (update?.type === "text_delta" || update?.type === "thinking_delta") {
        delta(state, update.contentIndex, update.type === "text_delta" ? "text_delta" : "reasoning_delta", update.delta);
      }
    },
    messageEnd(event, ctx) {
      if (!run) return;
      bindPending(ctx);
      const state = stateFor(event.message, ctx);
      if (state.ended) return;
      finalText(state);
      state.ended = true;
      emit("control", { type: "message_finished" }, state);
    },
    toolStart,
    toolUpdate(event, ctx) {
      // Pi's partialResult is not a finished tool result. There is no canonical
      // tool-output display lane; an update can only establish a missed start.
      toolStart(event, ctx);
    },
    toolEnd(event, ctx) {
      toolStart(event, ctx);
      const call = calls.get(event.toolCallId);
      if (!call || call.ended) return;
      call.ended = true;
      emit("control", { type: "tool_finished", tool_call_id: event.toolCallId,
        outcome: event.isError ? "error" : "ok", _result: event.result }, call.state);
    },
    turnEnd(event, ctx) {
      bind(event.message, event.messageEntryId);
      for (const [index, message] of (event.toolResults ?? []).entries()) bind(message, event.toolResultEntryIds?.[index]);
      // User entries have no turn_end id field. Integration resolves them from
      // persisted entries; it must not match repeated messages by their text.
      bindPending(ctx);
    },
    agentSettled(_event, ctx) {
      if (!run) return;
      bindPending(ctx);
      // A message Pi never stored (an aborted reply it dropped) has no id to report
      // its lifecycle under: its held controls go, and its live text ends with a reset.
      const lost = [...states()].filter((state) => !state.mid);
      if (lost.length) {
        waiting = waiting.filter(({ state }) => !lost.includes(state));
        if (lost.some((state) => state.liveUsed)) emit("display", { type: "display_reset" });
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
export function registerEvents(pi, { head, create }) {
  const streams = new Map();
  function active(ctx) {
    const sessionID = ctx.sessionManager.getSessionId();
    const session = head.session(sessionID);
    if (!session) return undefined;
    if (streams.get(sessionID)?.connection !== session.connection) {
      streams.get(sessionID)?.events.close();
      streams.set(sessionID, { connection: session.connection,
        events: create({ sessionID, ...session }) });
    }
    return streams.get(sessionID).events;
  }
  const hooks = {
    agent_start: "agentStart", message_start: "messageStart", message_update: "messageUpdate",
    message_end: "messageEnd", tool_execution_start: "toolStart", tool_execution_update: "toolUpdate",
    tool_execution_end: "toolEnd", turn_end: "turnEnd", agent_settled: "agentSettled",
  };
  for (const [name, method] of Object.entries(hooks)) {
    pi.on(name, (event, ctx) => { active(ctx)?.[method](event, ctx); });
  }
  pi.on("session_shutdown", (_event, ctx) => {
    const id = ctx.sessionManager.getSessionId();
    streams.get(id)?.events.close();
    streams.delete(id);
  });
  return { events: (id) => streams.get(id)?.events };
}
