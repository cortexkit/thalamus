import { randomUUID } from "node:crypto";

// Event delivery is independent of model steps. OpenCode invokes the event hook
// without awaiting it; serialization and HTTP both happen in the scheduled drain.
export function createEvents({ post, recover = () => {}, cost, capacity = 256, bytes = 512 * 1024,
  schedule = (fn) => setTimeout(fn, 50).unref(), retry = (fn) => setTimeout(fn, 100).unref() } = {}) {
  let queue = [], active = false, scheduled = false, closed = false, overflow = false;
  let used = 0;
  let inHook = false;
  // Waiters for `flush`. Each resolves when the queue settles (nothing queued, in
  // flight or awaiting a retry), when the stream closes, or at its flush deadline.
  const settledWaiters = [];
  const settle = () => {
    if (active || queue.length || overflow) return;
    for (const resolve of settledWaiters.splice(0)) resolve();
  };
  const sourceID = randomUUID();
  let sourceSeq = 0;
  const source = () => ({ id: sourceID, seq: sourceSeq });
  const display = (event) => event.type === "message.part.delta";
  const weight = (event) => display(event) ? Buffer.byteLength(event.properties?.delta ?? "", "utf8") + 256 : 512;
  function wake() {
    if (scheduled || active || closed) return;
    scheduled = true;
    schedule(() => { scheduled = false; void drain(); });
  }
  function enqueue(event) {
    if (closed) return;
    const size = weight(event);
    if (queue.length >= capacity || used + size > bytes) {
      // Prefer controls over display. Missing controls are rebuilt by the normal
      // finished-window ingest, not by a history read in the event POST handler.
      queue = queue.filter((item) => !display(item.event));
      used = queue.reduce((n, item) => n + item.size, 0);
      overflow = true;
      if (display(event) || queue.length >= capacity || used + size > bytes) { wake(); return; }
    }
    // OpenCode and the window tracker may later mutate a part's text in place.
    // Copy the small envelope, keeping large tool input/output objects by reference.
    if (event.type === "message.part.updated") event = { ...event, properties: { ...event.properties,
      part: { ...event.properties.part, state: event.properties.part.state && { ...event.properties.part.state } } } };
    queue.push({ event, size });
    used += size;
    wake();
  }
  function push(event) {
    inHook = true;
    try { enqueue({ ...event, _source: { id: sourceID, seq: ++sourceSeq } }); } finally { inHook = false; }
  }
  async function drain() {
    if (active || closed) return;
    active = true;
    const batch = queue;
    const gap = overflow;
    queue = []; used = 0; overflow = false;
    try {
      let dropped = gap;
      const bounded = [];
      let encoded = 0;
      for (const item of batch) {
        let event = item.event;
        if (event.type === "message.part.updated" && event.properties.part.type === "tool") {
          const part = event.properties.part, state = part.state;
          const output = state?.status === "completed" ? state.output : state?.error;
          let error = typeof state?.error === "string" ? state.error.slice(0, 1024) : undefined;
          // A UTF-16 cut must not leave a lone surrogate that the Rust JSON decoder rejects.
          const last = error?.charCodeAt(error.length - 1);
          if (last >= 0xd800 && last <= 0xdbff) error = error.slice(0, -1);
          event = { ...event, properties: { part: { ...part, state: { ...state,
            output_bytes: typeof output === "string" ? Buffer.byteLength(output, "utf8") : 0,
            output: undefined, attachments: undefined, error } } } };
        }
        const size = Buffer.byteLength(JSON.stringify(event), "utf8");
        if (encoded + size > bytes) { dropped = true; continue; }
        encoded += size;
        if (display(event)) {
          const p = event.properties, previous = bounded.at(-1);
          if (previous && display(previous) && previous.properties.messageID === p.messageID && previous.properties.partID === p.partID && previous.properties.field === p.field) {
            previous.properties.delta += p.delta; previous._source = event._source; continue;
          }
          event = { ...event, properties: { ...p } };
        }
        bounded.push(event);
      }
      const recovered = dropped ? recover() : [];
      if (recovered?.length) {
        // A lost delta also invalidates the module's attach snapshot. Replace
        // display fragments with the plugin's current absolute part values.
        const controls = bounded.filter((event) => !display(event) && !(event.type === "message.part.updated" && ["text", "reasoning"].includes(event.properties.part.type)));
        bounded.splice(0, bounded.length, ...controls);
        encoded = controls.reduce((n, event) => n + Buffer.byteLength(JSON.stringify(event), "utf8"), 0);
        for (let event of recovered) {
          event = { ...event, _source: source(), _snapshot: true };
          const size = Buffer.byteLength(JSON.stringify(event), "utf8");
          if (encoded + size > bytes) continue;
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
      overflow = true;
    } finally {
      active = false;
      if (queue.length || overflow) {
        if (overflow) retry(wake);
        // A flush is waiting: post what queued during this post now, not after the
        // batching delay.
        else if (settledWaiters.length) void drain();
        else wake();
      }
      settle();
    }
  }
  // Post what is queued without the batching delay (at once, or as soon as a post in
  // flight finishes), and resolve once the queue settles. The waiter is released at
  // `limitMs` even if a post is still pending or failed and awaits a retry: a caller
  // orders other work after these events, and a slow or unavailable module must
  // delay that work by at most this long.
  function flush(limitMs = 1000) {
    if (closed) return Promise.resolve();
    return new Promise((resolve) => {
      const done = () => { clearTimeout(timer); const at = settledWaiters.indexOf(done); if (at >= 0) settledWaiters.splice(at, 1); resolve(); };
      const timer = setTimeout(done, limitMs);
      timer.unref?.();
      settledWaiters.push(done);
      if (!active && queue.length) void drain();
      else settle();
    });
  }
  return { push, source, flush, close() { closed = true; queue = []; used = 0; for (const resolve of settledWaiters.splice(0)) resolve(); },
    stats: () => ({ queued: queue.length, bytes: used, active, overflow }) };
}
