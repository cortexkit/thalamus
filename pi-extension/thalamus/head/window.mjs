import { digest } from "../shim/digest.mjs";
import { ordinalMap, ordinalRanges } from "../shim/persist.mjs";
import { createQueue } from "../shim/queue.mjs";
import { cleanReply } from "./tags.mjs";

// These entries take ordinals even when their Pi projection has no parts.
export function counted(entry) {
  return entry?.type === "message" || entry?.type === "custom_message" || entry?.type === "branch_summary";
}

// The client implements the shared queue's batch/chunk/probe interface. The
// connector adapter supplies it; this module neither opens nor writes Pi files.
export function createWindow({ client, initial, persist = () => {}, isOwnCompaction = () => false,
  queueOptions = {}, renderer }) {
  let state = initial;
  let ranges = ordinalRanges(ordinalMap(initial.ordinals));
  let ordinals = ordinalMap(ranges);
  let initialized = false;
  let tailId = null;
  let cursor = null;
  let parentAnchor = null;
  let branchChanged = false;
  let seen = new Set();
  let entries = [];
  let positions = new Map();
  let parents = new Map();
  let renderEvidence = new Map();
  // Target id to the active path's last context_edit of it, from the latest snapshot.
  let edits = new Map();
  let run = { rendered: false };
  const writers = new WeakMap();
  renderer?.install(initial);
  const parentMid = (entry) => parents.get(entry.id) ?? null;

  function acknowledge(reply) {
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

  const queue = createQueue({ ...queueOptions, client, messageID: (entry) => entry.id,
    modelDigest: digest, parentMid, editOf: (entry) => edits.get(entry.id), acknowledge });
  queue.configure(initial);

  function replay(acked) {
    const from = acked ? (positions.get(acked.mid) ?? -1) + 1 : 0;
    return { lineage: state.lineage, messages: entries.slice(from).map(envelope), steps: [], replay };
  }
  function envelope(entry) {
    return { message: entry, parent_mid: parentMid(entry), tags: renderEvidence.get(entry.id) ?? [] };
  }

  // Only recovery walks behind the local handoff cursor. The latest compaction
  // names the retained start, so an old session's discarded prefix stays cold.
  function snapshot(manager) {
    const reverse = [];
    const nextEdits = new Map();
    const visited = new Set();
    let id = manager.getLeafId();
    let kept;
    while (id !== null && id !== undefined) {
      if (visited.has(id)) break;
      visited.add(id);
      const entry = manager.getEntry(id);
      if (!entry) break;
      reverse.push(entry);
      // Walking back from the leaf, the first edit of a target met is the path's last.
      if (entry.type === "context_edit" && !nextEdits.has(entry.targetId)) nextEdits.set(entry.targetId, entry);
      if (kept === undefined && entry.type === "compaction") {
        kept = entry.firstKeptEntryId;
        if (kept === null) break;
      }
      if (kept !== undefined && entry.id === kept) break;
      id = entry.parentId;
    }
    const ordered = reverse.reverse();
    // parent_mid follows counted entries, not metadata nodes in Pi's tree.
    let parent = null;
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
    renderer?.reset(ordered);
  }

  function handoff(manager, step) {
    let reason = initialized ? null : "initial";
    let next = [];
    if (!reason && branchChanged) reason = "branch_changed";
    if (!reason && cursor) {
      const entry = manager.getEntry(cursor.mid);
      if (!entry) reason = "cursor_not_found";
      else if (digest(entry) !== cursor.digest) reason = "cursor_digest_mismatch";
    }
    if (!reason) {
      const visited = new Set();
      let id = manager.getLeafId();
      while (id !== tailId) {
        if (id === null || id === undefined || visited.has(id)) { reason = "cursor_not_found"; break; }
        // Re-entering the known path anywhere except its leaf is a pointer move,
        // including /tree moves that leave event.messages byte-for-byte equal.
        if (seen.has(id) || ordinals.has(id)) { reason = "branch_changed"; break; }
        visited.add(id);
        const entry = manager.getEntry(id);
        if (!entry) { reason = "cursor_not_found"; break; }
        if (entry.type === "compaction" && !isOwnCompaction(entry)) { reason = "foreign_compaction"; break; }
        if (entry.type === "context_edit") { reason = "context_edit"; break; }
        next.push(entry);
        id = entry.parentId;
      }
    }
    let walked = false;
    if (reason === "initial") {
      // A first walk only rewrites the runner's line when the line disagrees with the
      // journal. A line that holds nothing yet, or whose newest acknowledged entry is
      // on the active path, just takes the entries after what it holds.
      snapshot(manager);
      walked = true;
      const acked = state.acked?.mid ?? null;
      const from = acked === null ? -1 : positions.get(acked);
      if (from !== undefined) {
        next = entries.slice(from + 1);
        reason = null;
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
      renderer?.append(next);
    }
    const rendered = step ? renderer?.context(ordinals) : undefined;
    if (rendered) {
      renderEvidence = rendered.tags;
      run.rendered ||= rendered.renderTags;
    }
    // Serialization and transport are deferred by the shared queue. Replay is
    // mandatory: a second hook may replace an undrained batch under backpressure.
    queue.enqueue({ lineage: state.lineage, messages: next.filter(counted).map(envelope),
      steps: step && cursor ? [{ included_through_mid: cursor.mid }] : [], replay });
    return { reason, entries: reason ? entries : next.filter(counted),
      ...(rendered ? { messages: rendered.messages } : {}) };
  }

  return {
    context: (_event, manager) => handoff(manager, true),
    turnEnd: (_event, manager) => handoff(manager, false),
    startRun() { run = { rendered: false }; },
    messageStart({ message }) { if (message?.role === "assistant") writers.set(message, run); },
    messageEnd({ message }) {
      const writer = writers.get(message) ?? run;
      writers.delete(message);
      return cleanReply(message, writer.rendered);
    },
    branchChanged() { branchChanged = true; },
    parentMid,
    queue,
    // Acknowledgements extend the in-memory ranges only. Disk snapshots belong
    // to control changes, never the per-step or per-message path.
    install(update) {
      const lineage = update.lineage ?? state.lineage;
      const changedLineage = lineage !== state.lineage;
      const changed = changedLineage || Object.hasOwn(update, "view") || Object.hasOwn(update, "cut");
      if (changedLineage || Object.hasOwn(update, "ordinals")) {
        ranges = ordinalRanges(ordinalMap(update.ordinals));
        ordinals = ordinalMap(ranges);
      }
      state = { ...state, ...update, lineage };
      if (changedLineage) initialized = false;
      queue.configure(state);
      if (changed || Object.hasOwn(update, "render_tags") || Object.hasOwn(update, "checkpoint")) renderer?.install(state);
      if (changed) persist({ ...state, ordinals: ranges.map(({ from, mids }) => ({ from, mids: [...mids] })) });
    },
  };
}

// head.session(id) admits only attached sessions. The caller supplies a factory
// that binds the opened connection to a shared-queue client; the transport
// adapter owns those routes. Unattached sessions remain entirely unmanaged.
export function registerWindow(pi, { head, create }) {
  const windows = new Map();
  function active(ctx) {
    const sessionID = ctx.sessionManager.getSessionId();
    const session = head.session(sessionID);
    if (!session) return undefined;
    if (windows.get(sessionID)?.connection !== session.connection) {
      windows.get(sessionID)?.window.queue.close();
      windows.set(sessionID, { connection: session.connection,
        window: create({ sessionID, ...session }) });
    }
    return windows.get(sessionID).window;
  }
  pi.on("context", (event, ctx) => {
    const result = active(ctx)?.context(event, ctx.sessionManager);
    if (result?.messages) return { messages: result.messages };
  });
  pi.on("turn_end", (event, ctx) => { active(ctx)?.turnEnd(event, ctx.sessionManager); });
  pi.on("agent_start", (_event, ctx) => { active(ctx)?.startRun(); });
  pi.on("message_start", (event, ctx) => { active(ctx)?.messageStart(event); });
  pi.on("message_end", (event, ctx) => active(ctx)?.messageEnd(event));
  pi.on("session_tree", (_event, ctx) => { active(ctx)?.branchChanged(); });
  pi.on("session_shutdown", (_event, ctx) => {
    const id = ctx.sessionManager.getSessionId();
    windows.get(id)?.window.queue.close();
    windows.delete(id);
  });
  return { window: (id) => windows.get(id)?.window };
}
