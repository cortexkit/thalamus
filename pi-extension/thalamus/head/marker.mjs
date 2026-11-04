import { within } from "../shim/deadline.mjs";

// Pi's own compaction marker at a compaction view's cut (`cortexkit-role-compaction`).
// Pi is the only writer of its journal, so when the module asks for a marker (the
// watch's `marker`), the extension adds the marker's compaction entry to the entries Pi
// appends at the next turn boundary (`turn_end`, or `agent_before_settle` at a run's
// end). The entry keeps every entry after the cut, holds the module's text and
// numbering checkpoint, and names the marker in `details.thalamus_marker`, which is how
// the module recognises it in the journal. Pi makes no model call for it.
//
// Pi's own compactions (the person's `/compact`, or Pi's automatic one) are refused:
// they would summarise history with Pi's model instead of the provider's view.

const MARKER_DEADLINE_MS = 2000;
export const MARKER_DETAIL = "thalamus_marker";

const counted = (entry) => entry?.type === "message" || entry?.type === "custom_message" || entry?.type === "branch_summary";

// The active path from the session's first entry to Pi's leaf.
function activePath(manager) {
  const path = [];
  const visited = new Set();
  let id = manager.getLeafId();
  while (id !== null && id !== undefined && !visited.has(id)) {
    visited.add(id);
    const entry = manager.getEntry(id);
    if (!entry) break;
    path.push(entry);
    id = entry.parentId;
  }
  return path.reverse();
}

export function createMarker({ queue, connection, deadlineMs = MARKER_DEADLINE_MS, onError = () => {} }) {
  let pending = null;
  return {
    // The module's watch names the marker it waits for.
    install(update) {
      if (!Object.hasOwn(update, "marker")) return;
      pending = typeof update.marker === "string" && update.marker ? update.marker : null;
    },
    // A turn boundary: add the awaited marker's entry to what Pi appends, keeping any
    // entries other extensions returned before this one.
    async boundary(event, manager) {
      if (!pending) return undefined;
      const id = pending;
      const path = activePath(manager);
      if (path.some((entry) => entry.type === "compaction" && entry.details?.[MARKER_DETAIL] === id)) {
        pending = null;
        return undefined;
      }
      const deadline = Date.now() + deadlineMs;
      try {
        // The marker's cut is checked against the entries the module holds.
        await within(queue.idle(), deadline, Date.now);
        const marker = await within(connection.marker({}), deadline, Date.now);
        // An empty answer: the module no longer waits for this marker.
        if (marker?.id !== id || typeof marker.summary !== "string") {
          pending = null;
          return undefined;
        }
        const through = marker.checkpoint?.through;
        const at = path.findIndex((entry) => entry.id === through);
        if (at < 0) return undefined;
        const kept = path.slice(at + 1).find(counted);
        // Pi's compaction entry records the tokens it replaced; the provider's view, not
        // this entry, decides what is sent, so none are counted here.
        const draft = {
          type: "compaction",
          summary: marker.summary,
          firstKeptEntryId: kept?.id ?? null,
          tokensBefore: 0,
          details: { cortexkit_checkpoint: marker.checkpoint, [MARKER_DETAIL]: id },
        };
        pending = null;
        return { entries: [...(event?.entries ?? []), draft] };
      } catch (error) {
        onError(error);
        return undefined;
      }
    },
  };
}

// Refuse Pi's own compaction of a managed session.
export function refuseOwnCompaction() {
  return { cancel: true };
}
