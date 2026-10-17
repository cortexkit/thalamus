import { failure } from "./transport.mjs";

// Magic Context writes Pi's native compaction entries through one owner per bridged session.
// Its adapter calls `reload(sessionId)` and receives a reader and an appender cut from the same
// moment of the live journal. While an owner holds a session, no second owner can be created
// for it, so no other appender path exists for that session inside this extension.
const owners = new Set();

const plain = (value) => value !== null && typeof value === "object" && !Array.isArray(value);

// Entries that put a message into Pi 1.3.0's model context (sessionEntryToContextMessages,
// dist/core/session-manager.js:166-192); only one of them can be the first entry a compaction
// keeps.
function contributes(entry) {
  return (entry?.type === "message" && entry.message?.role !== "system") || entry?.type === "custom_message" ||
    (entry?.type === "branch_summary" && Boolean(entry.summary));
}

// Pi's `appendCompaction` fills a missing argument with a default instead of refusing it: no
// `firstKeptEntryId` keeps nothing (session-manager.js:880-898). So every argument is checked
// here, before Pi is asked to write, and an entry Pi would complete with a guess is refused.
function completeCompaction(entries, summary, firstKeptEntryId, tokensBefore, details, fromHook) {
  if (typeof summary !== "string" || !summary.trim() || !Number.isSafeInteger(tokensBefore) || tokensBefore < 0 ||
      (details !== undefined && !plain(details)) || (fromHook !== undefined && typeof fromHook !== "boolean")) {
    return false;
  }
  if (typeof firstKeptEntryId !== "string" || !contributes(entries.find((entry) => entry?.id === firstKeptEntryId))) return false;
  try {
    // Pi writes the entry as one JSON line; details that cannot be serialized would fail
    // after Pi had already added the entry in memory.
    JSON.stringify(details);
    return true;
  } catch {
    return false;
  }
}

function liveManager(sessionManager, sessionID) {
  if (typeof sessionManager?.getSessionId !== "function" || typeof sessionManager.getBranch !== "function" ||
    typeof sessionManager.getLeafId !== "function") {
    throw failure("journal_unavailable");
  }
  if (sessionManager.getSessionId() !== sessionID) throw failure("journal_session_mismatch");
  return sessionManager;
}

export function createJournalOwner(sessionID) {
  if (typeof sessionID !== "string" || !sessionID) throw failure("journal_session_mismatch");
  if (owners.has(sessionID)) throw failure("journal_owner_taken");
  owners.add(sessionID);
  let manager = null;
  let released = false;
  return {
    sessionID,
    // The extension context hands the live session manager to each model step. Pi keeps the
    // `/tree`-selected entry as that manager's leaf, which is why the owner reads through it
    // instead of reopening the session file, whose last line can belong to an abandoned branch.
    attach(sessionManager) {
      if (released) throw failure("journal_owner_released");
      manager = liveManager(sessionManager, sessionID);
    },
    // One fresh snapshot per call: the branch is read now, from the current leaf, and the
    // appender refuses once that leaf has moved, so an entry is never appended to a branch
    // other than the one Magic Context just read.
    reload(requestedID) {
      if (released) throw failure("journal_owner_released");
      if (requestedID !== sessionID) throw failure("journal_session_mismatch");
      const live = liveManager(manager, sessionID);
      const leaf = live.getLeafId();
      const branch = live.getBranch();
      if (!Array.isArray(branch)) throw failure("journal_unavailable");
      const entries = branch.slice();
      let used = false;
      return {
        readBranchEntries: () => entries.slice(),
        appendCompaction(summary, firstKeptEntryId, tokensBefore, details, fromHook) {
          if (released) throw failure("journal_owner_released");
          if (used) throw failure("journal_snapshot_used");
          if (manager !== live || live.getSessionId() !== sessionID || live.getLeafId() !== leaf) {
            throw failure("journal_snapshot_stale");
          }
          if (typeof live.appendCompaction !== "function" || typeof live.branch !== "function") {
            throw failure("journal_append_unavailable");
          }
          if (!completeCompaction(entries, summary, firstKeptEntryId, tokensBefore, details, fromHook)) {
            throw failure("journal_compaction_incomplete");
          }
          used = true;
          let id;
          try {
            id = live.appendCompaction(summary, firstKeptEntryId, tokensBefore, details, fromHook);
          } catch (error) {
            // Pi adds the entry and moves the leaf before it writes the line
            // (session-manager.js:815-820). A failed write must not leave the selected branch
            // running through an entry the file may not hold, so the leaf goes back.
            if (live.getLeafId() !== leaf && leaf !== null) live.branch(leaf);
            throw error;
          }
          const written = live.getBranch().at(-1);
          if (typeof id !== "string" || live.getLeafId() !== id || written?.id !== id || written.type !== "compaction" ||
              written.parentId !== leaf || written.summary !== summary || written.firstKeptEntryId !== firstKeptEntryId ||
              written.tokensBefore !== tokensBefore) {
            // Not the entry that was asked for: leave the branch where it was.
            if (live.getLeafId() !== leaf && leaf !== null) live.branch(leaf);
            throw failure("journal_compaction_incomplete");
          }
          return id;
        },
      };
    },
    release() {
      if (released) return;
      released = true;
      manager = null;
      owners.delete(sessionID);
    },
  };
}
