// Pi's native cut, extension side. Pi is the only writer of its journal, so a cut the
// module prepared becomes Pi's own compaction entry in two phases:
// 1. At a turn boundary (`turn_end`, or `agent_before_settle` at a run's end), when the
//    module's watch says a cut is ready, the extension asks the module to activate it
//    and returns the module's compaction draft for Pi to append.
// 2. At the next hook that reads the journal, the extension finds that entry on the
//    leaf path by its `details.thalamus_cut.cut_id`, confirms it to the module before
//    anything later is handed over, and installs the module's prepared successor line.
// A cut that is not activated within the boundary's deadline is declined: the hook
// returns nothing and the old line continues. A restart in between is settled by the
// next open, which reports the newest such entry on the leaf path.

const CUT_DEADLINE_MS = 2000;

const within = (promise, ms) => Promise.race([promise,
  new Promise((resolve) => setTimeout(() => resolve(undefined), ms).unref?.())]);

// The newest compaction entry this extension's module asked Pi to write, on Pi's
// current leaf path, as the open route's reconciliation report wants it.
export function newestCompaction(manager) {
  const visited = new Set();
  let id = manager.getLeafId();
  while (id !== null && id !== undefined && !visited.has(id)) {
    visited.add(id);
    const entry = manager.getEntry(id);
    if (!entry) break;
    const cutId = entry.type === "compaction" ? entry.details?.thalamus_cut?.cut_id : undefined;
    if (typeof cutId === "string" && cutId) return { cut_id: cutId, entry_id: entry.id };
    id = entry.parentId;
  }
  return null;
}

// `details.cortexkit_checkpoint` on the in-effect compaction entry (the newest on Pi's
// current leaf path), whoever wrote it. A head Magic Context moved in from standalone
// carries its adoption cut there; the module starts the head's numbering at it.
export function movedCheckpoint(manager) {
  const visited = new Set();
  let id = manager.getLeafId();
  while (id !== null && id !== undefined && !visited.has(id)) {
    visited.add(id);
    const entry = manager.getEntry(id);
    if (!entry) break;
    if (entry.type === "compaction") {
      const checkpoint = entry.details?.cortexkit_checkpoint;
      return checkpoint && typeof checkpoint === "object" ? checkpoint : null;
    }
    id = entry.parentId;
  }
  return null;
}

export function createCut({ connection, window, deadlineMs = CUT_DEADLINE_MS, onError = () => {} }) {
  let ready = null;
  let activated = null;
  const own = new Set();

  return {
    // The module's watch reports a prepared cut as `cut_ready` with its `cut_id`.
    install(update) {
      if (!Object.hasOwn(update, "cut_ready")) return;
      ready = update.cut_ready === true && typeof update.cut_id === "string" && update.cut_id ? update.cut_id : null;
    },
    // Whether a compaction entry is one this extension had Pi write, so the window
    // does not take it for someone else's compaction.
    isOwnCompaction(entry) {
      const cutId = entry?.details?.thalamus_cut?.cut_id;
      return typeof cutId === "string" && (own.has(cutId) || activated?.cut_id === cutId);
    },
    // A turn boundary: activate a ready cut and add its draft to the boundary's
    // entries, keeping drafts other extensions returned before this one.
    async boundary(event) {
      if (!ready || activated) return undefined;
      const cutId = ready;
      const deadline = Date.now() + deadlineMs;
      try {
        // The module checks the prepared tail is still the journal's, so the turn's
        // entries must reach it first.
        await within(window.queue.idle(), Math.max(0, deadline - Date.now()));
        const reply = await within(connection.cutActivate({ cut_id: cutId }), Math.max(0, deadline - Date.now()));
        if (reply?.go !== true || reply.cut_id !== cutId || reply.draft?.type !== "compaction") return undefined;
        activated = { cut_id: cutId, successor: reply.successor };
        ready = null;
        return { entries: [...(event?.entries ?? []), reply.draft] };
      } catch (error) {
        onError(error);
        return undefined;
      }
    },
    // Before the window hands anything newer over: confirm an appended cut, then
    // move the window to the module's successor line.
    async settle(manager) {
      if (!activated) return;
      const found = newestCompaction(manager);
      if (found?.cut_id !== activated.cut_id) return;
      await within(window.queue.idle(), deadlineMs);
      const reply = await connection.cutConfirm(found);
      if (reply?.confirmed !== true) throw Object.assign(new Error("cut_not_confirmed"), { code: "cut_not_confirmed" });
      own.add(found.cut_id);
      const { successor } = activated;
      activated = null;
      window.install(successor);
    },
  };
}
