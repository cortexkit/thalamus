import { within } from "../shim/deadline.ts";
import type { EntryReader } from "./step.ts";
import type { BoundaryDraft, BoundaryResult, SessionEntry } from "../host.ts";
import type { MarkerAnswer, WindowState } from "../wire.ts";

// Pi's own compaction marker at a compaction view's cut (`cortexkit-role-compaction`).
// Pi is the only writer of its journal, so when the module asks for a marker (the
// watch's `marker`), the extension adds the marker's compaction entry to the entries Pi
// appends at the next turn boundary (`turn_end`, or `agent_before_settle` at a run's
// end). The entry keeps every entry after the cut, holds the module's text and
// numbering checkpoint, and names the marker in `details.thalamus_marker`, which is how
// the module recognises it in the journal. Pi makes no model call for it.
//
// Pi's own compactions of a managed session (the person's `/compact`, or Pi's automatic
// one) are refused: they would summarise history with Pi's model instead of the provider's
// view. A chat in a person's own Pi has the same entry as their result (../own/chat.ts).

const MARKER_DEADLINE_MS = 2000;
export const MARKER_DETAIL = "thalamus_marker";

const counted = (entry: SessionEntry | undefined) => entry?.type === "message" || entry?.type === "custom_message" || entry?.type === "branch_summary";

// The entries on Pi's active path after `through`, oldest first: the walk back from the
// leaf ends at `through`, so a marker's check costs the entries since its cut, not the
// session's history. Undefined when `through` isn't on the active path.
function pathAfter(manager: EntryReader, through: unknown) {
  if (typeof through !== "string") return undefined;
  const path: SessionEntry[] = [];
  const visited = new Set<string>();
  let id = manager.getLeafId();
  while (id !== through) {
    if (id === null || id === undefined || visited.has(id)) return undefined;
    visited.add(id);
    const entry = manager.getEntry(id);
    if (!entry) return undefined;
    path.push(entry);
    id = entry.parentId;
  }
  return path.reverse();
}

// Where a marker stands on Pi's active path: the entries after its cut, and the first of
// them that a request carries. Undefined when the cut isn't on the path.
export function afterMarker(manager: EntryReader, marker: MarkerAnswer) {
  const after = pathAfter(manager, marker.checkpoint?.through);
  return after && { after, kept: after.find(counted)?.id };
}

export const markerDetails = (marker: MarkerAnswer) => ({ cortexkit_checkpoint: marker.checkpoint, [MARKER_DETAIL]: marker.id });

// A turn boundary's event: the entries Pi will append there, which other extensions may
// have added to already.
export type BoundaryEvent = { entries?: BoundaryDraft[] } | undefined;

export function createMarker({ connection, deadlineMs = MARKER_DEADLINE_MS, onError = () => {} }: {
  connection: { marker(payload: Record<string, never>): Promise<MarkerAnswer> };
  deadlineMs?: number;
  onError?: (error: unknown) => void;
}) {
  let pending: string | null = null;
  return {
    // The module's watch names the marker it waits for.
    install(update: WindowState) {
      if (!Object.hasOwn(update, "marker")) return;
      pending = typeof update.marker === "string" && update.marker ? update.marker : null;
    },
    // A turn boundary: add the awaited marker's entry to what Pi appends, keeping any
    // entries other extensions returned before this one. The module's answer names the
    // marker's cut, and Pi appends the marker after the cut, so only the entries after
    // the cut are looked at: for the marker, already written by an earlier boundary, and
    // for the first entry the marker keeps.
    async boundary(event: BoundaryEvent, manager: EntryReader): Promise<BoundaryResult | undefined> {
      if (!pending) return undefined;
      const id = pending;
      const deadline = Date.now() + deadlineMs;
      try {
        // The module reads what Pi wrote this turn before it answers, so the marker's
        // cut is checked against the entries it holds.
        const marker = await within(connection.marker({}), deadline, Date.now);
        // An empty answer: the module no longer waits for this marker.
        if (marker?.id !== id || typeof marker.summary !== "string") {
          pending = null;
          return undefined;
        }
        const place = afterMarker(manager, marker);
        if (!place) return undefined;
        if (place.after.some((entry) => entry.type === "compaction" && (entry.details as Record<string, unknown> | undefined)?.[MARKER_DETAIL] === id)) {
          pending = null;
          return undefined;
        }
        // Pi's compaction entry records the tokens it replaced; the provider's view, not
        // this entry, decides what is sent, so none are counted here.
        // Pi 1.5.0's draft type doesn't list `tokensBefore`; Pi's stored compaction
        // entries carry it, so it is written as before.
        const draft: Extract<BoundaryDraft, { type: "compaction" }> & { tokensBefore: number } = {
          type: "compaction",
          summary: marker.summary,
          firstKeptEntryId: place.kept ?? null,
          tokensBefore: 0,
          details: markerDetails(marker),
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
