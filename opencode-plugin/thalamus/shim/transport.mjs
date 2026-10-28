import { randomUUID } from "node:crypto";
import { failure, within, SHIM_PROTOCOL_VERSION, WINDOW_PROTOCOL_VERSION } from "../transport.mjs";
import { createQueue } from "./queue.mjs";
import { createToolGate } from "./tool-gate.mjs";

export { SHIM_PROTOCOL_VERSION, WINDOW_PROTOCOL_VERSION };
// A view with tens of thousands of edits is several megabytes; the bridge's
// request cap does not bound what the module sends back.
export const MAX_REPLY_BYTES = 64 * 1024 * 1024;

export function shimEnvelope(sessionID) {
  return { protocol_version: SHIM_PROTOCOL_VERSION, request_id: randomUUID(), session_id: sessionID };
}

// One authenticated POST to a shim route. Resolves the parsed reply, or throws a
// failure coded `deadline`, `http_status`, `invalid_reply` or `unreachable`.
// `body` is the already-encoded request text; `request` supplies its request_id.
export async function shimExchange(settings, path, request, body, deadline, now = () => performance.now(), options = {}) {
  const controller = new AbortController();
  const remaining = deadline - now();
  if (remaining <= 0) throw failure("deadline");
  const timer = setTimeout(() => controller.abort(), remaining);
  const abort = () => controller.abort();
  options.signal?.addEventListener("abort", abort, { once: true });
  if (options.signal?.aborted) controller.abort();
  try {
    return await within((async () => {
      const response = await fetch(settings.origin + path, {
        method: options.method ?? "POST",
        redirect: "error",
        signal: controller.signal,
        // Bun, which runs OpenCode, ends any fetch after 300 s by default, but a model
        // step may hold longer (a compaction ride plus a ceiling wait of up to 300 s).
        // The step's own deadline above bounds it instead. Node ignores the member.
        timeout: false,
        headers: {
          Authorization: `Bearer ${settings.token}`,
          "Content-Type": "application/json",
          Accept: "application/json",
        },
        body,
      });
      if (response.status !== 200) {
        await response.body?.cancel();
        throw failure("http_status");
      }
      const reader = response.body?.getReader();
      if (!reader) throw failure("invalid_reply");
      const chunks = [];
      let size = 0;
      try {
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          size += value.byteLength;
          if (size > MAX_REPLY_BYTES) throw failure("invalid_reply");
          chunks.push(value);
        }
      } finally {
        await reader.cancel();
      }
      let reply;
      try {
        reply = JSON.parse(Buffer.concat(chunks).toString("utf8"));
      } catch {
        throw failure("invalid_reply");
      }
      if (!reply || typeof reply !== "object" || reply.protocol_version !== request.protocol_version ||
          reply.request_id !== request.request_id) {
        throw failure("invalid_reply");
      }
      return reply;
    })(), deadline, now);
  } catch (error) {
    if (now() >= deadline || controller.signal.aborted) throw failure("deadline");
    throw failure(error?.code === "http_status" || error?.code === "invalid_reply" ? error.code : "unreachable");
  } finally {
    clearTimeout(timer);
    options.signal?.removeEventListener("abort", abort);
    controller.abort();
  }
}

export function postEvents(settings, sessionID, batch, now = () => performance.now()) {
  const request = { ...shimEnvelope(sessionID), protocol_version: WINDOW_PROTOCOL_VERSION, ...batch };
  // Event delivery is off the model step. Give it the same bounded transport
  // budget as finished-window writes, not the synchronous hook's one second.
  return shimExchange(settings, "/bridge/v4/shim/events", request, JSON.stringify(request), now() + 30_000, now);
}

// A connection is session-scoped. Neither enqueue nor resync performs I/O or
// returns a promise to the model hook; open and watch run outside that hook.
export function connect(settings, sessionID, { push = () => {}, acknowledge = () => {}, cost = null } = {}) {
  // The compaction key on the first message of the window OpenCode gave a head, sent
  // with every open once known: a moved session's key anchors its lineage before
  // Setup reads the session head.
  let openMarker = {};
  let closed = false;
  let opening;
  let watching = false;
  let seq = 0;
  // ACKs fence stale controls, but do not prove that a full view was delivered.
  // Keep the watch cursor at the latest snapshot actually pushed to the shim.
  let watchedSeq = 0;
  let retry;
  let resumeRetry;
  let watchRetryDelay = 100;
  const lifetime = new AbortController();
  const envelope = () => ({ protocol_version: WINDOW_PROTOCOL_VERSION, request_id: randomUUID(), session_id: sessionID });
  // The tool gate record is taken only from a reply to a request sent in the current
  // generation. Closing, reopening or losing the watch withdraws the gate at once and
  // starts a new generation, so a reply that was already on its way cannot restore it.
  const gate = createToolGate(sessionID);
  let generation = 0;
  const fence = () => { generation++; gate.withdraw(); };
  function advance(reply) {
    if (reply.seq === undefined) {
      if (reply.acknowledged_proofs?.length || reply.acknowledged_withdrawals?.length) throw failure("invalid_reply");
      return;
    }
    if (!Number.isSafeInteger(reply.seq) || reply.seq < 0) throw failure("invalid_reply");
    seq = Math.max(seq, reply.seq);
    // An ACK can fence an in-flight watch without carrying its full view. Push the
    // ACK's cut_ready bit so the next model hook can request the native cut marker.
    if (!reply.lineage && typeof reply.cut_ready === "boolean") push({ seq: reply.seq, cut_ready: reply.cut_ready });
  }
  function snapshotDelivered(reply) {
    if (Number.isSafeInteger(reply.seq) && reply.seq >= seq) watchedSeq = Math.max(watchedSeq, reply.seq);
  }
  async function post(route, fields, encoded) {
    const request = { ...envelope(), ...fields };
    const body = encoded ? `${JSON.stringify({ ...request, messages: undefined }).slice(0, -1)},"messages":[${encoded.join(",")}]}`
      : JSON.stringify(request);
    if (Buffer.byteLength(body) > 1024 * 1024) throw failure("body_limit");
    return shimExchange(settings, `/bridge/v4/shim/${route}`, request, body,
      performance.now() + 30_000, undefined, { signal: lifetime.signal });
  }
  const queue = createQueue({ client: {
    async probe() {
      const issued = generation;
      const state = await post("open", { session_id: sessionID, ...openMarker });
      if (state.accepted !== false) {
        if (issued === generation) gate.install(state.tool_gate, { open: true });
        advance(state); queue.configure(state); push(state); snapshotDelivered(state);
      }
      return state;
    },
    batch: (request, encoded) => post("batch", request, encoded),
    chunk: (request) => post("chunk", request),
  }, push, acknowledge: (reply) => { advance(reply); acknowledge(reply); }, cost });
  async function watch() {
    if (watching || closed) return;
    watching = true;
    try {
      while (!closed) {
        try {
          const issued = generation;
          const request = { ...envelope(), after_seq: watchedSeq };
          const query = new URLSearchParams({ ...request, session: sessionID });
          const reply = await shimExchange(settings, `/bridge/v4/shim/watch?${query}`, request,
            undefined, performance.now() + 27_000, undefined, { method: "GET", signal: lifetime.signal });
          if (closed) break;
          if (reply.accepted === false) throw failure(reply.reason ?? "invalid_reply");
          if (!Number.isSafeInteger(reply.seq) || reply.seq < 0) throw failure("invalid_reply");
          // Before the sequence check: a revocation arrives on an unchanged-state reply.
          if (issued === generation) gate.install(reply.tool_gate);
          if (reply.seq < seq || reply.seq <= watchedSeq) continue;
          seq = Math.max(seq, reply.seq);
          watchedSeq = reply.seq;
          watchRetryDelay = 100;
          queue.available();
          push(reply);
          if (reply.reopen) {
            opening = null;
            await open();
          }
        } catch (error) {
          if (closed) break;
          fence();
          push({ error: error.code ?? "unreachable" });
          const delay = watchRetryDelay;
          watchRetryDelay = Math.min(watchRetryDelay * 2, 5000);
          await new Promise((resolve) => { resumeRetry = resolve; retry = setTimeout(resolve, delay); });
          resumeRetry = null;
          // The next watch cannot restore the gate promptly: with the window unchanged
          // the module holds it as a long poll until something changes or its 25 s
          // hold ends. An open answers at once with the current record, so the gate
          // is back one round trip after the backoff; the watch resumes beside it.
          void reinstall();
        }
      }
    } finally { watching = false; }
  }
  // Restores the tool gate after a lost watch from an open reply, which the module
  // answers at once. Only the record is taken; the window state is left to the watch.
  // A failed open is retried on the watch's backoff schedule, because the resumed
  // watch may be held as a long poll and cannot restore the gate itself. It stops
  // once a reply's record is installed, the connection closes, or the generation it
  // serves is replaced without a new request (a reopen installs its own record). One
  // loop runs at a time; a later lost watch hands it the newer generation instead.
  let reinstallFor = null;
  let reinstalling = false;
  function reinstall() {
    if (closed) return;
    reinstallFor = generation;
    if (reinstalling) return;
    reinstalling = true;
    void (async () => {
      let delay = 100;
      try {
        while (!closed && reinstallFor === generation) {
          const issued = generation;
          try {
            const state = await post("open", { session_id: sessionID, ...openMarker });
            if (state.accepted !== false && issued === generation) {
              gate.install(state.tool_gate, { open: true });
              reinstallFor = null;
              return;
            }
          } catch {
            // Retried below while this generation still needs a record.
          }
          if (closed || reinstallFor !== generation || issued !== generation) continue;
          await new Promise((resolve) => setTimeout(resolve, delay));
          delay = Math.min(delay * 2, 5000);
        }
      } finally {
        reinstalling = false;
      }
    })();
  }
  // `fresh` posts a new open even when one already succeeded: the first open can come
  // from the chat hook before any transform has the window, so its marker is sent by a
  // second open once it's known.
  function open(marker, fresh = false) {
    if (marker !== undefined) openMarker = { window_marker: marker };
    if (closed) return Promise.reject(failure("closed"));
    if (fresh) opening = null;
    if (!opening) {
      fence();
      const issued = generation;
      opening = post("open", { session_id: sessionID, ...openMarker }).then((state) => {
        if (state.accepted === false) throw failure(state.reason ?? "invalid_reply");
        if (issued === generation) gate.install(state.tool_gate, { open: true });
        advance(state);
        queue.configure(state);
        watchRetryDelay = 100;
        push(state);
        snapshotDelivered(state);
        void watch();
        return state;
      }).catch((error) => { opening = null; throw error; });
    }
    return opening;
  }
  return {
    open,
    async cut() {
      const request = envelope();
      try {
        const state = await shimExchange(settings, "/bridge/v4/shim/cut", request, JSON.stringify(request), performance.now() + 2100, undefined, { signal: lifetime.signal });
        if (state.lineage) { advance(state); queue.configure(state); push(state); snapshotDelivered(state); }
        return state;
      } catch { return { nothing: true }; }
    },
    async hold(estimate, budget) {
      const deadline = performance.now() + budget;
      await within(queue.idle(), deadline, () => performance.now());
      const request = { ...envelope(), estimate };
      return shimExchange(settings, "/bridge/v4/shim/hold", request, JSON.stringify(request), deadline, undefined, { signal: lifetime.signal });
    },
    enqueue(batch) { queue.enqueue(batch); },
    get pendingRenders() { return queue.pendingRenders; },
    // Whether the newest tool gate record lets this session run a real tool now.
    toolGate: (id) => gate.allows(id),
    resync(report) { queue.resync(report); },
    async synchronize() {
      const issued = generation;
      await queue.idle();
      const state = await post("open", { session_id: sessionID, ...openMarker });
      if (state.accepted === false) throw failure(state.reason ?? "resync_failed");
      if (issued === generation) gate.install(state.tool_gate, { open: true });
      advance(state); queue.configure(state); push(state); snapshotDelivered(state);
      return state;
    },
    close() {
      closed = true;
      fence();
      queue.close();
      lifetime.abort();
      clearTimeout(retry);
      resumeRetry?.();
    },
  };
}
