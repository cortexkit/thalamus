import { randomUUID } from "node:crypto";

// One event as an adapter describes it, with the stream's position stamped on it when
// it is pushed (`_source`) and a mark on an adapter's recovered display value
// (`_snapshot`).
export type StreamEvent = {
  [field: string]: unknown;
  _source?: { id: string; seq: number };
  _snapshot?: boolean;
};

// A counter a test or probe passes in to see how often something happens.
export type Counter = { increment(): void };

export type EventsOptions = {
  // Posts one batch; the module's answer refuses it with `accepted: false`.
  post: (body: { batch: StreamEvent[]; gap: boolean }) => Promise<{ accepted?: boolean; reason?: string } | null | undefined | void>;
  // The adapter's current absolute display values, after a delta was lost.
  recover?: () => StreamEvent[] | null | undefined | void;
  cost?: { awaitedInHook?: Counter } | null;
  capacity?: number;
  bytes?: number;
  // The most events one post may carry: the module's events route refuses more.
  limit?: number;
  display?: (event: StreamEvent) => boolean;
  weight?: (event: StreamEvent) => number;
  capture?: (event: StreamEvent) => StreamEvent;
  prepare?: (event: StreamEvent) => StreamEvent;
  merge?: (previous: StreamEvent, event: StreamEvent) => boolean;
  replaceable?: (event: StreamEvent) => boolean;
  schedule?: (fn: () => void) => unknown;
  retry?: (fn: () => void) => unknown;
};

// Event delivery is independent of model steps. Host adapters describe event
// shapes; serialization and HTTP both happen in the scheduled drain.
export function createEvents({ post, recover = () => {}, cost, capacity = 256, bytes = 512 * 1024, limit = 256,
  display = () => false, weight = () => 512, capture = (event) => event, prepare = (event) => event,
  merge = () => false, replaceable = display,
  schedule = (fn) => setTimeout(fn, 50).unref(), retry = (fn) => setTimeout(fn, 100).unref() }: EventsOptions = {} as EventsOptions) {
  let queue: { event: StreamEvent; size: number }[] = [], active = false, scheduled = false, closed = false, overflow = false;
  let used = 0;
  let inHook = false;
  // The rest of a recovered display value that didn't fit one post, already prepared.
  // It goes out, a page at a time, before anything queued after it.
  let continuation: StreamEvent[] = [];
  // Waiters for `flush`. Each resolves when the queue settles (nothing queued, in
  // flight or awaiting a retry), when the stream closes, or at its flush deadline.
  const settledWaiters: (() => void)[] = [];
  const settle = () => {
    if (active || queue.length || overflow || continuation.length) return;
    for (const resolve of settledWaiters.splice(0)) resolve();
  };
  const sourceID = randomUUID();
  let sourceSeq = 0;
  const source = () => ({ id: sourceID, seq: sourceSeq });
  function wake() {
    if (scheduled || active || closed) return;
    scheduled = true;
    schedule(() => { scheduled = false; void drain(); });
  }
  function enqueue(event: StreamEvent) {
    if (closed) return;
    const size = weight(event);
    if (queue.length >= capacity || used + size > bytes) {
      // Prefer controls over display. Mark the gap so the receiver can rebuild
      // missing controls when it next ingests the durable transcript.
      queue = queue.filter((item) => !display(item.event));
      used = queue.reduce((n, item) => n + item.size, 0);
      overflow = true;
      if (display(event) || queue.length >= capacity || used + size > bytes) { wake(); return; }
    }
    event = capture(event);
    queue.push({ event, size });
    used += size;
    wake();
  }
  function push(event: StreamEvent) {
    inHook = true;
    try { enqueue({ ...event, _source: { id: sourceID, seq: ++sourceSeq } }); } finally { inHook = false; }
  }
  // Posts the next page of a recovered display value. Queued events wait for the
  // whole value, so a reader never sees later words before the value they extend.
  async function drainContinuation() {
    const page: StreamEvent[] = [];
    let encoded = 0;
    while (continuation.length && page.length < limit) {
      const size = Buffer.byteLength(JSON.stringify(continuation[0]), "utf8");
      if (page.length && encoded + size > bytes) break;
      encoded += size;
      page.push(continuation.shift()!);
    }
    try {
      const reply = await post({ batch: page, gap: false });
      if (reply?.accepted === false) throw new Error(reply.reason);
    } catch {
      // A refused page leaves the value incomplete: recover a whole one again.
      continuation = [];
      overflow = true;
    }
  }
  async function drain() {
    if (active || closed) return;
    active = true;
    if (continuation.length) {
      try { await drainContinuation(); } finally { active = false; reschedule(); settle(); }
      return;
    }
    const batch = queue;
    const gap = overflow;
    queue = []; used = 0; overflow = false;
    try {
      let dropped = gap;
      const bounded: StreamEvent[] = [];
      let encoded = 0;
      for (const item of batch) {
        const event = prepare(item.event);
        const size = Buffer.byteLength(JSON.stringify(event), "utf8");
        if (encoded + size > bytes) { dropped = true; continue; }
        encoded += size;
        if (display(event)) {
          const previous = bounded.at(-1);
          if (previous && display(previous) && merge(previous, event)) {
            previous._source = event._source; continue;
          }
        }
        bounded.push(event);
      }
      const recovered = dropped ? recover() : [];
      if (recovered?.length) {
        // After a delta is lost, replace display fragments with the adapter's
        // current absolute display values.
        const controls = bounded.filter((event) => !replaceable(event));
        bounded.splice(0, bounded.length, ...controls);
        encoded = controls.reduce((n, event) => n + Buffer.byteLength(JSON.stringify(event), "utf8"), 0);
        // A value larger than one post is paged, in order: the adapter puts its reset
        // and block starts before any words, so no page carries words ahead of them.
        for (let event of recovered) {
          event = { ...event, _source: source(), _snapshot: true };
          const size = Buffer.byteLength(JSON.stringify(event), "utf8");
          if (size > bytes) continue;
          if (continuation.length || bounded.length >= limit || encoded + size > bytes) {
            continuation.push(event);
            continue;
          }
          encoded += size; bounded.push(event);
        }
      }
      if (bounded.length || dropped) {
        if (inHook) cost?.awaitedInHook?.increment();
        const reply = await post({ batch: bounded, gap: dropped });
        if (reply?.accepted === false) throw new Error(reply.reason);
      }
    } catch {
      // Retrying a control is safe: the module records its identity with its event.
      for (const item of batch) if (!display(item.event)) push(item.event);
      continuation = [];
      overflow = true;
    } finally {
      active = false;
      reschedule();
      settle();
    }
  }
  function reschedule() {
    if (queue.length || overflow || continuation.length) {
      if (overflow) retry(wake);
      // A flush is waiting: post what queued during this post now, not after the
      // batching delay.
      else if (settledWaiters.length) void drain();
      else wake();
    }
  }
  // Post what is queued without the batching delay (at once, or as soon as a post in
  // flight finishes), and resolve once the queue settles. The waiter is released at
  // `limitMs` even if a post is still pending or failed and awaits a retry: a caller
  // orders other work after these events, and a slow or unavailable module must
  // delay that work by at most this long.
  function flush(limitMs = 1000) {
    if (closed) return Promise.resolve();
    return new Promise<void>((resolve) => {
      const done = () => { clearTimeout(timer); const at = settledWaiters.indexOf(done); if (at >= 0) settledWaiters.splice(at, 1); resolve(); };
      const timer = setTimeout(done, limitMs);
      timer.unref?.();
      settledWaiters.push(done);
      if (!active && (queue.length || continuation.length)) void drain();
      else settle();
    });
  }
  return { push, source, flush, close() { closed = true; queue = []; continuation = []; used = 0; for (const resolve of settledWaiters.splice(0)) resolve(); },
    stats: () => ({ queued: queue.length, bytes: used, active, overflow }) };
}
