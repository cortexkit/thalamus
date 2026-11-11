import { createHash, randomUUID } from "node:crypto";
import type { Counter } from "./events.ts";

export const QUEUE_BYTES = 64 * 1024 * 1024;
export const QUEUE_MESSAGES = 1024;
export const MAX_MESSAGE_BYTES = 256 * 1024 * 1024;
export const CHUNK_BYTES = 1024 * 1024 - 4096;
// The chunk route binds every upload to a message id. An uploaded steps array is
// bound to this fixed id, which the module requires when it resolves the batch.
export const STEPS_UPLOAD_MID = "steps";
// The transport's own refusal of a request over its body limit (transport.ts).
const BODY_LIMIT = "body_limit";
// Refusals the module answers when a request could not get the session lock or its
// storage within the module's own deadline. Nothing was written, so the request is
// retried on the queue's backoff like an unreachable module, never kept as a refusal.
export const RETRYABLE_REFUSALS: ReadonlySet<string | undefined> = new Set(["session_busy", "store_busy"]);
// Refusals the module answers for the request's own content, which fails the same way on
// every retry. `invalid_message` names a message the module can't store (one whose id its
// codec can't read, say).
const TERMINAL_REFUSALS: ReadonlySet<string | undefined> = new Set(["message_too_large", "invalid_request", "invalid_message"]);

// A message's place in the stored window, as the module acknowledged it.
export type Cursor = { mid: string; ordinal: number };
// One window message as the host hands it over: an entry wrapping the host message with
// what the window knows of it, or the host message itself.
export type QueueEntry = {
  [field: string]: unknown;
  mid?: string;
  message?: unknown;
  parent_mid?: string | null;
  live?: boolean;
  point_read?: boolean;
  digest?: string;
  tags?: unknown[];
  tag_rendered?: boolean;
};
// A model step's report to the module.
export type Step = { [field: string]: unknown; included_through_mid?: string; cut_declined?: boolean; model_input?: unknown };
// A resync: the host's current messages, which replace the stored window's.
export type Report = { [field: string]: unknown; id?: string; lineage?: unknown; reason?: unknown; native?: boolean; messages: unknown[] };
// What the window hands the queue: new messages and steps, and how to replay the
// unacknowledged suffix after an overflow.
export type Batch = {
  lineage?: unknown;
  messages?: QueueEntry[];
  steps?: Step[];
  refusal?: unknown;
  replay?: (cursor: Cursor | null) => Batch;
  renderThrough?: number;
  snapshot?: Report;
};
// The module's answer to a window request (bridge::shim_v4 in the module).
export type QueueReply = {
  [field: string]: unknown;
  accepted?: boolean;
  reason?: string;
  staged?: boolean;
  assigned?: Cursor[];
  reopen?: boolean;
  upload_id?: string;
};
// The window's limits, which the module's open answer may lower.
export type Bounds = { queue_bytes: number; queue_messages: number; chunk_bytes: number; max_message_bytes: number };
// The fields of an open or watch answer the queue reads.
export type QueueState = {
  lineage?: unknown;
  acked?: Cursor | null;
  bounds?: Partial<Bounds>;
  reason?: string;
  refusal?: { reason?: string } | null;
};
export type QueueClient = {
  probe(): Promise<QueueReply>;
  batch(request: Record<string, unknown>, encoded?: string[]): Promise<QueueReply>;
  chunk(request: Record<string, unknown>): Promise<QueueReply>;
};
export type QueueOptions = {
  client: QueueClient;
  acknowledge?: (reply: QueueReply) => void;
  push?: (reply: QueueReply | { error: string }) => void;
  cost?: { serialized: Counter } | null;
  // A message's id, its parent's id, and the edit in force for it.
  messageID: (message: unknown) => string;
  parentMid?: (message: unknown) => string | null | undefined;
  editOf?: (message: unknown) => unknown;
  schedule?: (fn: () => void) => unknown;
  retryMs?: number;
};
// One message as a batch sends it.
type Item = {
  mid: string;
  parent_mid?: string | null;
  live?: true;
  point_read?: true;
  digest?: string;
  tags?: unknown[];
  tag_rendered?: boolean;
  edit?: unknown;
  message?: unknown;
  message_bytes?: number;
  upload_id?: string;
};

// Evidence filtering copies Steps. Keep their identity out of the payload while
// retaining it across those copies, so a replay is not another model render.
const renderIdentities = new WeakMap<Step, object>();
export function stampRender(step: Step, copy: Step = step) {
  if (step.included_through_mid) {
    const id = renderIdentities.get(step) ?? {};
    renderIdentities.set(step, id);
    renderIdentities.set(copy, id);
  }
  return copy;
}

// The hook hands over references, not copies. Only the drain measures messages,
// builds bounded batches, or asks the window to replay a discarded suffix.
export function createQueue({ client, acknowledge = () => {}, push = () => {}, cost = null,
  messageID, parentMid, editOf, schedule = setImmediate, retryMs = 100 }: QueueOptions) {
  // A harness whose journal edits earlier messages (Pi's context_edit) names the edit in
  // force for each message it reports; the module applies it before storing the message.
  const editField = (message: unknown) => {
    const edit = editOf?.(message);
    return edit ? { edit } : {};
  };
  let bounds: Bounds = { queue_bytes: QUEUE_BYTES, queue_messages: QUEUE_MESSAGES,
    chunk_bytes: CHUNK_BYTES, max_message_bytes: MAX_MESSAGE_BYTES };
  let cursor: Cursor | null = null;
  let lineage: unknown;
  let generation = 0;
  let latest: Batch | null | undefined;
  let replay: Batch["replay"];
  let report: Report | null | undefined;
  let stepRefusal: unknown;
  let overflow = false;
  let running = false;
  let scheduled = false;
  let closed = false;
  let refusal: string | null | undefined;
  // A body_limit refusal waiting to be reported to the module.
  let bodyLimit: { reason: string; detail: string } | null = null;
  let retry: ReturnType<typeof setTimeout> | null | undefined;
  let retryDelay = retryMs;
  let needsProbe = false;
  let queuedBytes = 0;
  let queuedMessages = 0;
  let peakBytes = 0;
  let peakMessages = 0;
  const waiters: (() => void)[] = [];
  let renderGeneration = 0;
  const renderReports = new Map<object, { step: Step; resynced: boolean; generation: number }>();
  const acknowledgedRenders = new WeakSet<object>();
  const renderOnly = (step: Step) => stampRender(step, { included_through_mid: step.included_through_mid,
    ...(step.cut_declined ? { cut_declined: true } : {}) });
  const withRenders = (batch: Batch): Batch => {
    for (const step of batch.steps ?? []) {
      const id = renderIdentities.get(stampRender(step));
      if (!id || acknowledgedRenders.has(id)) continue;
      const existing = renderReports.get(id);
      if (existing) existing.step = existing.resynced ? renderOnly(step) : step;
      else renderReports.set(id, { step: report ? renderOnly(step) : step, resynced: !!report, generation: ++renderGeneration });
    }
    return { ...batch, renderThrough: renderGeneration };
  };
  const wake = () => { for (const resolve of waiters.splice(0)) resolve(); };
  const serialize = (message: unknown) => {
    cost?.serialized.increment();
    return Buffer.from(JSON.stringify(message));
  };
  const kick = () => {
    if (scheduled || running || retry || closed || refusal || !lineage) return;
    scheduled = true;
    schedule(() => { scheduled = false; void drain(); });
  };
  const available = () => {
    needsProbe = false;
    retryDelay = retryMs;
    clearTimeout(retry ?? undefined);
    retry = null;
    kick();
  };
  const replayNow = () => {
    if (!replay) throw Object.assign(new Error("replay_required"), { code: "replay_required" });
    overflow = false;
    return withRenders(replay(cursor));
  };
  async function upload(item: { mid: string }, raw: Buffer): Promise<QueueReply> {
    const upload_id = randomUUID();
    const sha256 = createHash("sha256").update(raw).digest("hex");
    // Base64 expansion counts against the request cap, not the message cap.
    const size = Math.floor(bounds.chunk_bytes / 4) * 3;
    for (let offset = 0; offset < raw.length; offset += size) {
      const reply = await client.chunk({ upload_id, mid: item.mid, offset,
        data: raw.subarray(offset, offset + size).toString("base64"),
        final: offset + size >= raw.length, sha256 });
      if (reply.accepted === false) return reply;
    }
    return { upload_id };
  }
  async function drain() {
    if (running || closed || refusal) return;
    running = true;
    try {
      // Replaying can encode a full queue. Probe with a small request first so
      // a module outage costs retry requests, not repeated message serialization.
      if (needsProbe) {
        const reply = await client.probe();
        if (reply.accepted === false) throw new Error(reply.reason ?? "unreachable");
        // A reachable module is not an accepted batch: the backoff resets only when a
        // batch is accepted, or a batch the module keeps refusing retries every 100 ms.
        needsProbe = false;
      }
      if (bodyLimit) {
        // Report the refusal in a batch that carries nothing else, so the module
        // ends the waiting run by name. Then stop, as for message_too_large.
        const reply = await client.batch({ lineage, base: cursor, messages: [], steps: [], refusal: bodyLimit });
        if (reply.accepted !== true) throw Object.assign(new Error(reply.reason ?? "invalid_ack"), { code: reply.reason });
        bodyLimit = null;
        refusal = BODY_LIMIT;
        acknowledge(reply);
        push({ accepted: false, reason: BODY_LIMIT });
        return;
      }
      let pending: Batch | null | undefined = overflow ? replayNow() : latest;
      latest = null;
      while (!closed && pending) {
        if (report) for (const entry of renderReports.values()) { entry.resynced = true; entry.step = renderOnly(entry.step); }
        if (report) pending = { lineage: report.lineage, snapshot: report, messages: report.messages.map((message) => ({ mid: messageID(message), message, tags: [],
          ...(parentMid ? { parent_mid: parentMid(message) } : {}) })),
          // Resync must not confirm old delivery controls, but its diagnostic
          // window still describes a real request and must survive this replay.
          steps: (pending.steps ?? []).filter((step) => step.model_input).map((step) => ({ model_input: step.model_input })) };
        const snapshot = pending.snapshot;
        const source: QueueEntry[] = pending.messages ?? [];
        let position = 0;
        let sent = 0;
        do {
          const startedGeneration = generation;
          const bounded: { item: Item; raw: Buffer | null }[] = [];
          queuedBytes = 0;
          queuedMessages = 0;
          while (position < source.length && bounded.length < bounds.queue_messages) {
            const entry = source[position];
            const message = entry.message ?? entry;
            const raw = serialize(message);
            const item: Item = { mid: entry.mid ?? messageID(message),
              ...(Object.hasOwn(entry, "parent_mid") ? { parent_mid: entry.parent_mid }
                : parentMid ? { parent_mid: parentMid(message) } : {}),
              ...(entry.live === true ? { live: true } : {}),
              ...(entry.point_read === true ? { point_read: true } : {}),
              digest: entry.digest ?? createHash("sha256").update(raw).digest("hex"),
              tags: entry.tags ?? [],
              ...(typeof entry.tag_rendered === "boolean" ? { tag_rendered: entry.tag_rendered } : {}),
              ...editField(message), message };
            if (raw.length > bounds.max_message_bytes) {
              if (bounded.length) break;
              bounded.push({ item: { ...item, message: undefined, message_bytes: raw.length }, raw: null });
              position++;
              break;
            }
            if (queuedBytes + raw.length > bounds.queue_bytes && bounded.length) break;
            if (raw.length > bounds.queue_bytes) {
              // One oversize message travels alone, outside the bounded queue.
              bounded.push({ item, raw });
              position++;
              break;
            }
            queuedBytes += raw.length;
            queuedMessages++;
            bounded.push({ item, raw });
            position++;
          }
          peakBytes = Math.max(peakBytes, queuedBytes);
          peakMessages = Math.max(peakMessages, queuedMessages);
          // Set when the last messages went out without their step confirmations,
          // which then follow in a batch of their own (see the steps upload below).
          let stepsAfter = false;
          while (bounded.length || !source.length || stepsAfter) {
            const messages: Item[] = [];
            const encoded: string[] = [];
            let bytes = 4096;
            const stepsOnly = stepsAfter;
            stepsAfter = false;
            while (bounded.length && !stepsOnly) {
              const { item, raw } = bounded[0];
              const metadataBytes = Buffer.byteLength(JSON.stringify({ ...item, message: undefined }));
              const size = (raw?.length ?? 0) + metadataBytes + 16;
              if (messages.length && bytes + size > bounds.chunk_bytes) break;
              if (size + 4096 > bounds.chunk_bytes) {
                if (messages.length) break;
                const uploaded = await upload(item, raw!);
                if (uploaded.accepted === false && RETRYABLE_REFUSALS.has(uploaded.reason)) {
                  throw Object.assign(new Error(uploaded.reason), { code: uploaded.reason });
                }
                if (uploaded.accepted === false) {
                  refusal = uploaded.reason;
                  push(uploaded);
                  return;
                }
                delete item.message;
                item.upload_id = uploaded.upload_id;
              }
              bounded.shift();
              messages.push(item);
              const metadata = JSON.stringify({ ...item, message: undefined });
              encoded.push(item.message ? `${metadata.slice(0, -1)},"message":${raw!.toString("utf8")}}` : metadata);
              bytes += size;
              if (item.upload_id) break;
            }
            // An open/reopen may supersede a batch while its chunks or reply
            // are in flight. Its old cursor must not overwrite the new lineage.
            if (generation !== startedGeneration) { overflow = true; break; }
            let last = !bounded.length && position === source.length;
            let rendered = last ? [...renderReports.values()].filter(({ generation }) => generation <= (pending!.renderThrough ?? 0)).map(({ step }) => step) : [];
            let steps = last ? [...(pending.steps ?? []).filter((step) => !step.included_through_mid), ...rendered] : [];
            // Step confirmations ride the last batch, but their size is not bounded:
            // a model_input step may contain the whole rendered window.
            // Steps that would push the request past the chunk bound are
            // uploaded through the chunk route and named by the batch instead. The
            // module keeps one upload per session, so when this batch already names
            // an uploaded message the steps follow in a batch of their own.
            let stepsRaw: Buffer | null = steps.length ? Buffer.from(JSON.stringify(steps)) : null;
            let stepsUpload: string | null | undefined = null;
            if (stepsRaw && bytes + stepsRaw.length > bounds.chunk_bytes) {
              if (messages.some((message) => message.upload_id)) {
                stepsAfter = true;
                last = false; rendered = []; steps = []; stepsRaw = null;
              } else {
                const uploaded = await upload({ mid: STEPS_UPLOAD_MID }, stepsRaw);
                if (uploaded.accepted === false) {
                  refusal = uploaded.reason;
                  push(uploaded);
                  return;
                }
                if (generation !== startedGeneration) { overflow = true; break; }
                stepsUpload = uploaded.upload_id;
              }
            }
            const resync = snapshot ? { id: snapshot.id, reason: snapshot.reason, offset: sent, final: last,
              ...(snapshot.native ? { native: true } : {}) } : null;
            const sentRefusal = last ? stepRefusal ?? pending.refusal : null;
            const reply = await client.batch({ lineage: pending.lineage ?? lineage, base: cursor,
              messages, steps: stepsUpload ? [] : steps, ...(stepsUpload ? { steps_upload_id: stepsUpload } : {}),
              ...(sentRefusal ? { refusal: sentRefusal } : {}), ...(resync ? { resync } : {}) }, encoded);
            // The module took the report's last chunk: the resync is done, even when a reopen
            // moved the generation while the reply was on its way. That reopen is most often
            // the resync's own new line, which the window watch can report before this reply
            // arrives. Kept, the report would go out again under the new line and replace it
            // again, so on a long history each resync would start the next one.
            if (reply.accepted === true && snapshot && last && report?.id === snapshot.id) report = null;
            if (generation !== startedGeneration) { overflow = true; break; }
            if (reply.accepted !== true) {
              push(reply);
              // The module refuses these for the request's own content, so the same
              // bytes fail on every retry: stop and keep the refusal by name.
              if (TERMINAL_REFUSALS.has(reply.reason)) { refusal = reply.reason; return; }
              throw Object.assign(new Error(reply.reason ?? "invalid_ack"), { code: reply.reason });
            }
            const finished = messages.filter((message) => message.live !== true);
            if (!reply.staged && messages.length && (reply.assigned?.length !== finished.length ||
                reply.assigned.some((assigned, index) => assigned.mid !== finished[index]!.mid))) {
              throw new Error("invalid_ack");
            }
            available();
            if (!reply.staged && reply.assigned?.length) cursor = reply.assigned.at(-1)!;
            sent += messages.length;
            // The snapshot predates events enqueued while its reply was in flight.
            // Retire only the report; the acknowledged cursor now bounds their replay.
            if (snapshot && last && report === snapshot) { report = null; }
            if (stepRefusal === sentRefusal) stepRefusal = null;
            if (!reply.staged) {
              for (const step of rendered) { const id = renderIdentities.get(step)!; renderReports.delete(id); acknowledgedRenders.add(id); }
              acknowledge(reply);
            }
            if (snapshot?.native && reply.reopen) {
              // A native resync replaced the stored window and lineage.
              // client.probe() installs a fresh open reply before old-branch events replay.
              const opened = await client.probe();
              if (opened.accepted === false) throw new Error(opened.reason ?? "resync_failed");
              available();
            }
            // New events do not invalidate the report's message list.
            // Finish its pages before replaying the unacknowledged suffix.
            if (overflow && (!snapshot || report !== snapshot)) break;
            if (!source.length) break;
          }
          queuedBytes = 0;
          queuedMessages = 0;
          // A new generation or replacement report invalidates this source.
          // Otherwise finish report pages before replaying concurrent events.
          if (generation !== startedGeneration || (overflow && (!snapshot || report !== snapshot))) break;
        } while (position < source.length);
        pending = overflow ? replayNow() : latest;
        latest = null;
        // A resync acknowledges data, not render reports. Send any remaining
        // render-only reports once, even if replay has no messages or steps.
        if (!pending && snapshot && !report && renderReports.size) pending = withRenders({ messages: [], steps: [] });
      }
    } catch (error) {
      const thrown = error as { code?: string } | null | undefined;
      // The transport refuses an over-limit request before sending it. The same
      // bytes fail on every retry, so it is not an outage to wait out: messages and
      // steps above the chunk bound are already uploaded, and anything still too
      // large ends the run by name instead of retrying it forever.
      if (thrown?.code === BODY_LIMIT && !bodyLimit) {
        bodyLimit = { reason: BODY_LIMIT, detail: "a window batch exceeded the shim request limit" };
      }
      if (!closed) {
        overflow = true;
        needsProbe = true;
        push({ error: thrown!.code ?? "unreachable" });
        const delay = retryDelay;
        retryDelay = Math.min(retryDelay * 2, 5000);
        retry = setTimeout(() => { retry = null; kick(); }, delay);
      }
    } finally {
      queuedBytes = 0;
      queuedMessages = 0;
      running = false;
      wake();
    }
  }
  return {
    configure(state: QueueState) {
      if (lineage && state.lineage !== lineage) {
        for (const id of renderReports.keys()) acknowledgedRenders.add(id);
        renderReports.clear();
      }
      if (report && report.lineage !== state.lineage) {
        // A native report describes current host state, so retain it under the new
        // lineage. Other reports are snapshots of the old lineage and are stale.
        if (report.native) {
          report = { ...report, lineage: state.lineage };
          latest = { messages: [], steps: [] };
        } else { report = null; latest = null; }
        overflow = false;
      }
      if (lineage && replay) overflow = true;
      generation++;
      lineage = state.lineage;
      cursor = state.acked ? { mid: state.acked.mid, ordinal: state.acked.ordinal } : null;
      bounds = { ...bounds, ...state.bounds };
      refusal = state.reason === "message_too_large" ? state.reason
        : state.refusal?.reason === BODY_LIMIT ? BODY_LIMIT : null;
      available();
    },
    available,
    enqueue(batch: Batch) {
      if (closed) return;
      // Replacing an unmeasured batch is an overflow too: measuring here would
      // put a large JSON.stringify back on the model's critical path.
      if (latest || running) overflow = true;
      latest = withRenders(batch);
      if (batch.refusal) stepRefusal = batch.refusal;
      replay = batch.replay ?? replay;
      kick();
    },
    resync(value: Report) {
      report = { ...value, ...(value.native && lineage ? { lineage } : {}), id: randomUUID() };
      overflow = !!replay;
      latest ??= { messages: [], steps: [] };
      kick();
    },
    get cursor() { return cursor; },
    get pendingRenders() { return renderReports.size > 0; },
    get refusal() { return refusal; },
    get stats() { return { queuedBytes, queuedMessages, peakBytes, peakMessages }; },
    async idle() {
      while (scheduled || running || retry) await new Promise<void>((resolve) => waiters.push(resolve));
    },
    close() { closed = true; clearTimeout(retry ?? undefined); retry = null; wake(); },
  };
}
