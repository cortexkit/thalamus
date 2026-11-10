import { digest } from "../shim/digest.ts";
import { ordinalMap, ordinalRanges } from "../shim/persist.ts";
import type { OrdinalRange } from "../shim/persist.ts";
import { createQueue } from "../shim/queue.ts";
import type { Batch, QueueClient, QueueOptions, QueueReply, QueueState } from "../shim/queue.ts";
import type { HeadSession } from "./bootstrap.ts";
import type { EntryReader, Timing } from "./step.ts";
import type { AgentMessage, EntryOf, ExtensionAPI, ExtensionContext, SessionEntry, SessionManager } from "../host.ts";
import type { StepRenderedBody, WindowState } from "../wire.ts";
import { unmarked } from "./mark.ts";

// These entries take ordinals even when their Pi projection has no parts.
export function counted(entry: SessionEntry | null | undefined) {
  return entry?.type === "message" || entry?.type === "custom_message" || entry?.type === "branch_summary";
}

// The renderer a window renders model requests with (head/step.ts `createStep`).
export type Renderer = {
  render(event: { messages?: AgentMessage[] } | undefined, manager: EntryReader, timing?: Timing, model?: string):
    Promise<AgentMessage[] | undefined> | undefined;
  rendered(report: StepRenderedBody): void;
};
// A model request's or a turn end's handoff: why the window was resent whole, if it was,
// and the entries handed over.
export type Handoff = { reason: string | null; entries: SessionEntry[] };
export type WindowOptions = {
  client: QueueClient;
  initial: WindowState;
  persist?: (state: WindowState) => void;
  queueOptions?: Partial<QueueOptions>;
  step?: (queue: ReturnType<typeof createQueue>) => Renderer;
};

// The client implements the shared queue's batch/chunk/probe interface. The
// connector adapter supplies it; this module neither opens nor writes Pi files.
// `step`, when given, renders a model request from the module's answer (head/step.ts):
// `step(queue)` makes the session's renderer, whose `render(manager)` answers undefined
// for a request that goes out as Pi built it.
export function createWindow({ client, initial, persist = () => {}, queueOptions = {}, step }: WindowOptions) {
  let state: WindowState = initial;
  let ranges = ordinalRanges(ordinalMap(initial.ordinals));
  let ordinals = ordinalMap(ranges);
  let initialized = false;
  let tailId: string | null = null;
  let cursor: { mid: string; digest: string } | null = null;
  let parentAnchor: string | null = null;
  let branchChanged = false;
  let seen = new Set<string>();
  let entries: SessionEntry[] = [];
  let positions = new Map<string, number>();
  let parents = new Map<string, string | null>();
  // Target id to the active path's last context_edit of it, from the latest snapshot.
  let edits = new Map<string, EntryOf<"context_edit">>();
  const parentMid = (entry: unknown) => parents.get((entry as SessionEntry).id) ?? null;

  function acknowledge(reply: QueueReply) {
    for (const { mid, ordinal } of reply.assigned ?? []) {
      const previous = ordinals.get(mid);
      if (previous !== undefined) {
        if (previous !== ordinal) throw new Error("ordinal_changed_without_lineage");
        continue;
      }
      if (!Number.isSafeInteger(ordinal) || ordinal < 0) throw new Error("invalid_ordinal");
      const last = ranges.at(-1);
      if (last && last.from + last.mids.length === ordinal) last.mids.push(mid);
      else if (!last || last.from + last.mids.length < ordinal) ranges.push({ from: ordinal, mids: [mid] });
      else throw new Error("ordinal_out_of_order");
      ordinals.set(mid, ordinal);
    }
    state = { ...state, acked: queue.cursor };
    queueOptions.acknowledge?.(reply);
  }

  // The queue carries Pi's session entries as its messages.
  const queue = createQueue({ ...queueOptions, client, messageID: (entry) => (entry as SessionEntry).id,
    parentMid, editOf: (entry) => edits.get((entry as SessionEntry).id), acknowledge });
  queue.configure(initial);

  function replay(acked: { mid: string } | null): Batch {
    const from = acked ? (positions.get(acked.mid) ?? -1) + 1 : 0;
    return { lineage: state.lineage, messages: entries.slice(from).map(envelope), steps: [], replay };
  }
  function envelope(entry: SessionEntry) {
    return { message: entry, parent_mid: parentMid(entry), tags: [] };
  }

  // A resync walks the whole active path back to the session's first entry: the runner
  // numbers every entry from 1 (llm-runner 0.8), whatever a compaction hides from the
  // model, and a resync lists every entry it numbers.
  function snapshot(manager: EntryReader) {
    const reverse: SessionEntry[] = [];
    const nextEdits = new Map<string, EntryOf<"context_edit">>();
    const visited = new Set<string>();
    let id = manager.getLeafId();
    while (id !== null && id !== undefined) {
      if (visited.has(id)) break;
      visited.add(id);
      const entry = manager.getEntry(id);
      if (!entry) break;
      reverse.push(entry);
      // Walking back from the leaf, the first edit of a target met is the path's last.
      if (entry.type === "context_edit" && !nextEdits.has(entry.targetId)) nextEdits.set(entry.targetId, entry);
      id = entry.parentId;
    }
    const ordered = reverse.reverse();
    // parent_mid follows counted entries, not metadata nodes in Pi's tree.
    let parent: string | null = null;
    let before = ordered[0]?.parentId;
    while (before !== null && before !== undefined && !visited.has(before)) {
      visited.add(before);
      const entry = manager.getEntry(before);
      if (!entry) break;
      if (counted(entry)) { parent = entry.id; break; }
      before = entry.parentId;
    }
    parents = new Map();
    edits = nextEdits;
    parentAnchor = parent;
    entries = [];
    positions = new Map();
    seen = new Set(ordered.map((entry) => entry.id));
    for (const entry of ordered) {
      if (!counted(entry)) continue;
      parents.set(entry.id, parent);
      positions.set(entry.id, entries.length);
      entries.push(entry);
      parent = entry.id;
    }
    tailId = manager.getLeafId();
    const last = entries.at(-1);
    cursor = last ? { mid: last.id, digest: digest(last) } : null;
    initialized = true;
    branchChanged = false;
  }

  // Start the window at `acked`, the newest entry the runner's line holds, when that
  // entry is on Pi's active path: the walk back from Pi's leaf ends there, so a head the
  // module already holds costs its newest entries, not its history, and nothing before
  // `acked` is kept. Answers the entries after it, newest first, or why the line must
  // be rewritten instead: `initial` when `acked` isn't on the active path, `context_edit`
  // when an edit was appended after it, since its target may be older than `acked` and
  // the runner's line doesn't hold it edited.
  function resume(manager: EntryReader, acked: string): SessionEntry[] | string {
    const anchor = manager.getEntry(acked);
    if (!anchor || !counted(anchor)) return "initial";
    const newer: SessionEntry[] = [];
    const visited = new Set<string>();
    let id = manager.getLeafId();
    while (id !== acked) {
      if (id === null || id === undefined || visited.has(id)) return "initial";
      visited.add(id);
      const entry = manager.getEntry(id);
      if (!entry) return "initial";
      if (entry.type === "context_edit") return "context_edit";
      newer.push(entry);
      id = entry.parentId;
    }
    parents = new Map();
    edits = new Map();
    entries = [];
    positions = new Map();
    seen = new Set([acked]);
    parentAnchor = acked;
    tailId = acked;
    cursor = { mid: acked, digest: digest(anchor) };
    initialized = true;
    branchChanged = false;
    return newer;
  }

  function handoff(manager: EntryReader, step: boolean): Handoff {
    let reason: string | null = initialized ? null : "initial";
    let next: SessionEntry[] = [];
    if (!reason && branchChanged) reason = "branch_changed";
    if (!reason && cursor) {
      const entry = manager.getEntry(cursor.mid);
      if (!entry) reason = "cursor_not_found";
      else if (digest(entry) !== cursor.digest) reason = "cursor_digest_mismatch";
    }
    if (!reason) {
      const visited = new Set<string>();
      let id = manager.getLeafId();
      while (id !== tailId) {
        if (id === null || id === undefined || visited.has(id)) { reason = "cursor_not_found"; break; }
        // Re-entering the known path anywhere except its leaf is a pointer move,
        // including /tree moves that leave event.messages byte-for-byte equal.
        if (seen.has(id) || ordinals.has(id)) { reason = "branch_changed"; break; }
        visited.add(id);
        const entry = manager.getEntry(id);
        if (!entry) { reason = "cursor_not_found"; break; }
        if (entry.type === "context_edit") { reason = "context_edit"; break; }
        next.push(entry);
        id = entry.parentId;
      }
    }
    let walked = false;
    if (reason === "initial") {
      // A first walk only rewrites the runner's line when the line disagrees with the
      // journal. A line that holds nothing yet takes every entry on the path as appended
      // entries; one whose newest acknowledged entry is on the active path takes the
      // entries after it.
      const acked = state.acked?.mid ?? null;
      if (acked === null) {
        snapshot(manager);
        walked = true;
        next = entries.slice();
        reason = null;
      } else {
        const resumed = resume(manager, acked);
        if (typeof resumed === "string") reason = resumed;
        else {
          next = resumed;
          reason = null;
        }
      }
    }
    if (reason) {
      if (!walked) snapshot(manager);
      queue.resync({ lineage: state.lineage, reason, native: true, messages: entries });
      next = [];
    } else if (!walked) {
      next.reverse();
      let parent = cursor?.mid ?? parentAnchor;
      for (const entry of next) {
        seen.add(entry.id);
        if (!counted(entry)) continue;
        parents.set(entry.id, parent);
        positions.set(entry.id, entries.length);
        entries.push(entry);
        parent = entry.id;
      }
      tailId = manager.getLeafId();
      const last = next.findLast(counted);
      if (last) cursor = { mid: last.id, digest: digest(last) };
    }
    // Serialization and transport are deferred by the shared queue. Replay is
    // mandatory: a second hook may replace an undrained batch under backpressure.
    queue.enqueue({ lineage: state.lineage, messages: next.filter(counted).map(envelope),
      steps: step && cursor ? [{ included_through_mid: cursor.mid }] : [], replay });
    return { reason, entries: reason ? entries : next.filter(counted) };
  }

  // Acknowledgements extend the in-memory ranges only. Disk snapshots belong
  // to control changes, never the per-step or per-message path.
  function install(update: WindowState) {
    const lineage = update.lineage ?? state.lineage;
    const changedLineage = lineage !== state.lineage;
    const changed = changedLineage;
    if (changedLineage || Object.hasOwn(update, "ordinals")) {
      ranges = ordinalRanges(ordinalMap(update.ordinals));
      ordinals = ordinalMap(ranges);
    }
    state = { ...state, ...update, lineage };
    if (changedLineage) initialized = false;
    queue.configure(state as QueueState);
    if (changed) persist({ ...state, ordinals: ranges.map(({ from, mids }) => ({ from, mids: [...mids] })) });
  }

  const renderer = step?.(queue);
  return {
    context: (_event: unknown, manager: EntryReader) => handoff(manager, true),
    // The request's messages from the module's answer, or undefined when it goes out as
    // Pi built it; see head/step.ts. `timing` gets how long the render waited on the
    // module and the view it rendered from; `model` is the id of the request's model.
    render: (event: { messages?: AgentMessage[] } | undefined, manager: EntryReader, timing?: Timing, model?: string) =>
      renderer?.render(event, manager, timing, model),
    // A rendered request's timing, reported to the module without waiting on it.
    rendered: (report: StepRenderedBody) => renderer?.rendered(report),
    turnEnd: (_event: unknown, manager: EntryReader) => handoff(manager, false),
    branchChanged() { branchChanged = true; },
    parentMid,
    queue,
    install,
  };
}

// head.session(id) admits only attached sessions. The caller supplies a factory
// that binds the opened connection to a shared-queue client; the transport
// adapter owns those routes. Unattached sessions remain entirely unmanaged.
export type HeadWindow = ReturnType<typeof createWindow>;
// The attached sessions a registrar acts for (head/bootstrap.ts `registerHead`).
export type Head = { session(id: string | undefined): HeadSession | undefined };
// What the registrar calls on a session's window.
export type ActiveWindow = {
  context(event: unknown, manager: SessionManager): unknown;
  render(event: { messages?: AgentMessage[] } | undefined, manager: SessionManager, timing?: Timing, model?: string):
    Promise<AgentMessage[] | undefined> | undefined;
  rendered?(report: StepRenderedBody): void;
  turnEnd(event: unknown, manager: SessionManager): unknown;
  branchChanged(): void;
  queue: { close(): void };
};

export function registerWindow(pi: ExtensionAPI,
  { head, create, onError = () => {}, now = Date.now }: {
    head: Head;
    create: (session: HeadSession & { sessionID: string }) => ActiveWindow | undefined;
    onError?: (error: unknown) => void;
    now?: () => number;
  }) {
  const windows = new Map<string, { connection: HeadSession["connection"]; window: ActiveWindow | undefined }>();
  function active(ctx: ExtensionContext) {
    const sessionID = ctx.sessionManager.getSessionId();
    const session = head.session(sessionID);
    if (!session) return undefined;
    if (windows.get(sessionID)?.connection !== session.connection) {
      windows.get(sessionID)?.window!.queue.close();
      windows.set(sessionID, { connection: session.connection,
        window: create({ sessionID, ...session }) });
    }
    return windows.get(sessionID)!.window;
  }
  // Pi logs a context handler's error and sends the history unmodified, so a step this
  // window can't render is refused by aborting it: the request never goes out. The
  // empty list keeps history out of it should the abort come too late. The person sees
  // the refusal's fixed code, never an error's text.
  // A step of a session that doesn't compact waits for the module's answer too, which
  // renders it as Pi built it (head/step.ts).
  // Each request's render is timed from the handler's entry to its return, and reported
  // once the request is rendered, never awaited, so the report holds no request up.
  pi.on("context", (event, ctx) => {
    const window = active(ctx);
    if (!window) return undefined;
    const started = now();
    const timing: Timing = { wait_ms: 0, view_version: null };
    const report = (messages: AgentMessage[] | undefined) => {
      window.rendered?.({
        elapsed_ms: now() - started, wait_ms: timing.wait_ms!,
        entries: (messages ?? event?.messages ?? []).length,
        // The renderer renders each request afresh; it never reuses an earlier one.
        view_version: timing.view_version!, cached: false,
      });
      // A message the module gave Pi with its command mark goes to the model without it,
      // in a request rendered from a plan and in one Pi built alike (head/mark.ts).
      const sent = messages ?? event?.messages;
      if (!sent) return undefined;
      const clean = unmarked(sent);
      return messages || clean !== sent ? { messages: clean } : undefined;
    };
    const refuse = (error: unknown) => {
      onError(error);
      ctx.abort();
      const thrown = error as { code?: unknown } | null | undefined;
      const code = typeof thrown?.code === "string" && /^[A-Za-z][A-Za-z0-9_]{0,63}$/.test(thrown.code) ? ` (${thrown.code})` : "";
      ctx.ui?.notify?.(`Thalamus refused this model step${code}; nothing was sent to the model.`, "error");
      return { messages: [] };
    };
    let rendered: Promise<AgentMessage[] | undefined> | undefined;
    try {
      window.context(event, ctx.sessionManager);
      rendered = window.render(event, ctx.sessionManager, timing, ctx.model?.id);
    } catch (error) {
      return refuse(error);
    }
    if (rendered === undefined) return report(undefined);
    return rendered.then(report, refuse);
  });
  pi.on("turn_end", (event, ctx) => { active(ctx)?.turnEnd(event, ctx.sessionManager); });
  pi.on("session_tree", (_event, ctx) => { active(ctx)?.branchChanged(); });
  pi.on("session_shutdown", (_event, ctx) => {
    const id = ctx.sessionManager.getSessionId();
    windows.get(id)?.window!.queue.close();
    windows.delete(id);
  });
  // A resumed Pi may have stored the previous turn's final reply after the module's
  // last intake. Hand it over before waiting for the next prompt: without that evidence
  // the module must keep the previous run open and cannot give Pi another one. The
  // ordinary handoff resumes at the acknowledged entry, or performs the first intake
  // when nothing was indexed. Rendering waits for this same queue in createStep.
  return {
    attached(ctx: ExtensionContext) {
      const window = active(ctx);
      window?.turnEnd(undefined, ctx.sessionManager);
      return window;
    },
    window: (id: string) => windows.get(id)?.window,
  };
}
