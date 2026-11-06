import { randomUUID } from "node:crypto";
import { failure, within } from "./deadline.ts";
import { createQueue } from "./queue.ts";
import type { Batch, QueueOptions, QueueReply, QueueState, Report } from "./queue.ts";

export const WINDOW_PROTOCOL_VERSION = 4;
// A view with tens of thousands of edits is several megabytes; the bridge's
// request cap does not bound what the module sends back.
export const MAX_REPLY_BYTES = 64 * 1024 * 1024;

// Where the module listens and the token each request carries.
export type ShimSettings = { origin: string; token: string };
// The envelope every window request carries; the reply must echo it.
export type ShimEnvelope = { protocol_version: number; request_id: string; session_id?: string };
// The module's answer to a window route (bridge::shim_v4 in the module). The window's
// own fields are read by the queue and the host adapter.
export type ShimReply = QueueReply & QueueState & {
  protocol_version?: unknown;
  request_id?: unknown;
  seq?: number;
  cut_ready?: boolean;
  acknowledged_proofs?: unknown[];
  acknowledged_withdrawals?: unknown[];
  nothing?: boolean;
};

export function shimEnvelope(sessionID: string): ShimEnvelope {
  return { protocol_version: WINDOW_PROTOCOL_VERSION, request_id: randomUUID(), session_id: sessionID };
}

// One authenticated POST to a shim route. Resolves the parsed reply, or throws a
// failure coded `deadline`, `http_status`, `invalid_reply` or `unreachable`.
// `body` is the already-encoded request text; `request` supplies its request_id.
export async function shimExchange(settings: ShimSettings, path: string, request: ShimEnvelope, body: string | undefined,
  deadline: number, now: () => number = () => performance.now(),
  options: { method?: string; signal?: AbortSignal } = {}): Promise<ShimReply> {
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
        // Bun ends any fetch after 300 s by default, but a model step may hold
        // longer. The step's own deadline bounds it instead. Node ignores the member.
        timeout: false,
        headers: {
          Authorization: `Bearer ${settings.token}`,
          "Content-Type": "application/json",
          Accept: "application/json",
        },
        body,
        // `timeout` is Bun's own member, which the standard request options don't list.
      } as RequestInit);
      if (response.status !== 200) {
        await response.body?.cancel();
        throw failure("http_status");
      }
      const reader = response.body?.getReader();
      if (!reader) throw failure("invalid_reply");
      const chunks: Uint8Array[] = [];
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
      let reply: ShimReply | null;
      try {
        reply = JSON.parse(Buffer.concat(chunks).toString("utf8")) as ShimReply | null;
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
    const thrown = error as { code?: string } | null | undefined;
    if (now() >= deadline || controller.signal.aborted) throw failure("deadline");
    throw failure(thrown?.code === "http_status" || thrown?.code === "invalid_reply" ? thrown.code : "unreachable");
  } finally {
    clearTimeout(timer);
    options.signal?.removeEventListener("abort", abort);
    controller.abort();
  }
}

export function postEvents(settings: ShimSettings, sessionID: string, batch: Record<string, unknown>, now: () => number = () => performance.now()) {
  const request = { ...shimEnvelope(sessionID), protocol_version: WINDOW_PROTOCOL_VERSION, ...batch };
  // Event delivery is off the model step. Give it the same bounded transport
  // budget as finished-window writes, not the synchronous hook's one second.
  return shimExchange(settings, "/bridge/v4/shim/events", request, JSON.stringify(request), now() + 30_000, now);
}

export type ConnectOptions = {
  // Called with each window state the module answers, and with `{error}` on a failure.
  push?: (state: ShimReply | { error: string } | { seq: number; cut_ready: boolean }) => void;
  acknowledge?: (reply: QueueReply) => void;
  cost?: QueueOptions["cost"];
  queueOptions?: Partial<QueueOptions>;
  // Installs the host controls an answer carries; `open` marks an open's answer.
  control?: (state: ShimReply, how?: { open: boolean }) => void;
  // Withdraws the controls installed so far, when their answer may be stale.
  withdraw?: () => void;
};

// A connection is session-scoped. Neither enqueue nor resync performs I/O or
// returns a promise to the model hook; open and watch run outside that hook.
export function connect(settings: ShimSettings, sessionID: string, { push = () => {}, acknowledge = () => {}, cost = null,
  queueOptions = {}, control = () => {}, withdraw = () => {} }: ConnectOptions = {}) {
  // Retain the host's open fields for probes, retries and reconnects.
  let openMarker: Record<string, unknown> = {};
  let closed = false;
  let opening: Promise<ShimReply> | null | undefined;
  let watching = false;
  let seq = 0;
  // ACKs fence stale controls, but do not prove that a full view was delivered.
  // Keep the watch cursor at the latest snapshot actually pushed to the shim.
  let watchedSeq = 0;
  let retry: ReturnType<typeof setTimeout> | undefined;
  let resumeRetry: ((value?: unknown) => void) | null | undefined;
  let watchRetryDelay = 100;
  const lifetime = new AbortController();
  const envelope = () => ({ protocol_version: WINDOW_PROTOCOL_VERSION, request_id: randomUUID(), session_id: sessionID });
  // Only a reply issued in the current generation can restore withdrawn controls.
  let generation = 0;
  const fence = () => { generation++; withdraw(); };
  function advance(reply: ShimReply) {
    if (reply.seq === undefined) {
      if (reply.acknowledged_proofs?.length || reply.acknowledged_withdrawals?.length) throw failure("invalid_reply");
      return;
    }
    if (!Number.isSafeInteger(reply.seq) || reply.seq < 0) throw failure("invalid_reply");
    seq = Math.max(seq, reply.seq);
    // An ACK can fence an in-flight watch without carrying its full view. Push the
    // ACK's cut_ready bit so the next model hook can request a cut.
    if (!reply.lineage && typeof reply.cut_ready === "boolean") push({ seq: reply.seq!, cut_ready: reply.cut_ready });
  }
  function snapshotDelivered(reply: ShimReply) {
    if (Number.isSafeInteger(reply.seq) && reply.seq! >= seq) watchedSeq = Math.max(watchedSeq, reply.seq!);
  }
  async function post(route: string, fields: Record<string, unknown>, encoded?: string[]) {
    const request = { ...envelope(), ...fields };
    const body = encoded ? `${JSON.stringify({ ...request, messages: undefined }).slice(0, -1)},"messages":[${encoded.join(",")}]}`
      : JSON.stringify(request);
    if (Buffer.byteLength(body) > 1024 * 1024) throw failure("body_limit");
    return shimExchange(settings, `/bridge/v4/shim/${route}`, request, body,
      performance.now() + 30_000, undefined, { signal: lifetime.signal });
  }
  const queue = createQueue({ ...(queueOptions as QueueOptions), client: {
    async probe() {
      const issued = generation;
      const state = await post("open", { session_id: sessionID, ...openMarker });
      if (state.accepted !== false) {
        if (issued === generation) control(state, { open: true });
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
          // URLSearchParams writes each number as its decimal text.
          const query = new URLSearchParams({ ...request, session: sessionID } as unknown as Record<string, string>);
          const reply = await shimExchange(settings, `/bridge/v4/shim/watch?${query}`, request,
            undefined, performance.now() + 27_000, undefined, { method: "GET", signal: lifetime.signal });
          if (closed) break;
          if (reply.accepted === false) throw failure(reply.reason ?? "invalid_reply");
          if (!Number.isSafeInteger(reply.seq) || reply.seq! < 0) throw failure("invalid_reply");
          // Before the sequence check: a revocation arrives on an unchanged-state reply.
          if (issued === generation) control(reply);
          if (reply.seq! < seq || reply.seq! <= watchedSeq) continue;
          seq = Math.max(seq, reply.seq!);
          watchedSeq = reply.seq!;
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
          push({ error: (error as { code?: string }).code ?? "unreachable" });
          const delay = watchRetryDelay;
          watchRetryDelay = Math.min(watchRetryDelay * 2, 5000);
          await new Promise((resolve) => { resumeRetry = resolve; retry = setTimeout(resolve, delay); });
          resumeRetry = null;
          // The next watch cannot restore controls promptly: with the window unchanged
          // the module holds it as a long poll until something changes or its 25 s
          // hold ends. An open answers at once with the current record, so controls
          // are back one round trip after the backoff; the watch resumes beside it.
          void reinstall();
        }
      }
    } finally { watching = false; }
  }
  // Restores host controls after a lost watch using an open reply, which the module
  // answers at once. Only controls are taken; window state is left to the watch.
  // A failed open is retried on the watch's backoff schedule, because the resumed
  // watch may be held as a long poll and cannot restore controls itself. It stops
  // once a reply's record is installed, the connection closes, or the generation it
  // serves is replaced without a new request (a reopen installs its own record). One
  // loop runs at a time; a later lost watch hands it the newer generation instead.
  let reinstallFor: number | null = null;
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
              control(state, { open: true });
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
  function open(fields?: Record<string, unknown>, fresh = false): Promise<ShimReply> {
    if (fields !== undefined) openMarker = fields;
    if (closed) return Promise.reject(failure("closed"));
    if (fresh) opening = null;
    if (!opening) {
      fence();
      const issued = generation;
      opening = post("open", { session_id: sessionID, ...openMarker }).then((state) => {
        if (state.accepted === false) throw failure(state.reason ?? "invalid_reply");
        if (issued === generation) control(state, { open: true });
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
    async hold(estimate: unknown, budget: number) {
      const deadline = performance.now() + budget;
      await within(queue.idle(), deadline, () => performance.now());
      const request = { ...envelope(), estimate };
      return shimExchange(settings, "/bridge/v4/shim/hold", request, JSON.stringify(request), deadline, undefined, { signal: lifetime.signal });
    },
    enqueue(batch: Batch) { queue.enqueue(batch); },
    get pendingRenders() { return queue.pendingRenders; },
    resync(report: Report) { queue.resync(report); },
    async synchronize() {
      const issued = generation;
      await queue.idle();
      const state = await post("open", { session_id: sessionID, ...openMarker });
      if (state.accepted === false) throw failure(state.reason ?? "resync_failed");
      if (issued === generation) control(state, { open: true });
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
