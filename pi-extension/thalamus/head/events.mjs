import { createEvents as createBatcher } from "../shim/events.mjs";

const display = (frame) => frame.kind === "display";

// Pi has no message entry id during message_start/update/end. Keep those events
// behind their message object until bind() receives Pi's persisted id. The caller
// also supplies the runner's run identity; neither identity is made up here.
export function createEvents({ post, beginRun, identify = () => undefined, ...options }) {
  let sequence = 0;
  let run;
  let assistant;
  let messages = new Map();
  let calls = new Map();
  let waiting = [];
  let history = [];
  let recoverDisplay = false;
  const unacked = new Map();
  const frame = (kind, event) => ({ kind, event });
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

  function snapshot() {
    const result = [frame("display", { type: "display_reset" })];
    for (const state of messages.values()) {
      if (!state.mid || state.ended || state.message.role !== "assistant") continue;
      for (const [part, value] of state.parts) {
        if (value.text) result.push(frame("display", {
          type: value.type, mid: state.mid, part, delta: value.text,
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

  function release() {
    while (waiting.length && (!waiting[0].state || waiting[0].state.mid)) {
      const { item, state } = waiting.shift();
      if (state) item.event.mid = state.mid;
      // Assign only at handoff: an id-less message must not reserve a sequence
      // below a display recovery that can be delivered before its id arrives.
      const ready = number(item);
      if (!display(ready)) unacked.set(ready.seq, ready);
      queue.push(ready);
    }
  }
  function restoreDisplay() {
    for (const item of snapshot()) waiting.push({ item });
    release();
  }
  function emit(kind, event, state, replay = false) {
    const item = frame(kind, event);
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
  function stateFor(message, ctx) {
    let state = messages.get(message);
    if (!state) {
      state = { message, mid: undefined, ended: false, parts: new Map() };
      messages.set(message, state);
      if (message.role === "assistant") assistant = state;
      emit("control", { type: "message_started" }, state);
    }
    bind(message, identify(message, ctx));
    return state;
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
        for (const current of messages.values()) {
          if (current.ended) continue;
          for (const [part, value] of current.parts) {
            if (value.text) emit("display", { type: value.type, part, delta: value.text }, current);
          }
        }
      } else delta(state, index, type, text.slice(before.length));
    }
  }

  function toolStart(event) {
    if (!run || !assistant || calls.has(event.toolCallId)) return;
    calls.set(event.toolCallId, { state: assistant, ended: false });
    emit("control", { type: "tool_started", tool_call_id: event.toolCallId,
      name: event.toolName, _arguments: event.args }, assistant);
  }

  return {
    queue, bind,
    agentStart(event, ctx) {
      if (run) return;
      if (waiting.length) throw new Error("pi_message_identity_missing");
      const opened = beginRun(event, ctx);
      if (typeof opened?.run_id !== "string" || !opened.run_id) throw new Error("pi_run_identity_missing");
      run = { ...opened };
      messages = new Map(); calls = new Map(); history = []; assistant = undefined;
      const started = { type: "run_started", run_id: run.run_id };
      if (run.send_id !== undefined) started.send_id = run.send_id;
      emit("control", started);
    },
    messageStart(event, ctx) {
      if (!run) return;
      finalText(stateFor(event.message, ctx));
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
      const state = stateFor(event.message, ctx);
      if (state.ended) return;
      finalText(state);
      state.ended = true;
      emit("control", { type: "message_finished" }, state);
    },
    toolStart,
    toolUpdate(event) {
      // Pi's partialResult is not a finished tool result. There is no canonical
      // tool-output display lane; an update can only establish a missed start.
      toolStart(event);
    },
    toolEnd(event) {
      toolStart(event);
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
      for (const message of messages.keys()) bind(message, identify(message, ctx));
    },
    agentSettled(event, ctx) {
      if (!run) return;
      for (const message of messages.keys()) bind(message, identify(message, ctx));
      emit("control", { type: "run_finished", run_id: run.run_id,
        reason: event.aborted ? "cancelled" : assistant?.message.stopReason === "error" ? "error" : "completed" });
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
// integration layer bind the opened connection to post/beginRun/identify.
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
