import { failure } from "./transport.mjs";

// Magic Context writes Pi's native compaction entries through one owner per bridged session.
// Its adapter calls `reload(sessionId)` and receives a reader and an appender cut from the same
// moment of the live journal. While an owner holds a session, no second owner can be created
// for it, so no other appender path exists for that session inside this extension.
const owners = new Set();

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
          if (typeof live.appendCompaction !== "function") throw failure("journal_append_unavailable");
          used = true;
          return live.appendCompaction(summary, firstKeptEntryId, tokensBefore, details, fromHook);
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
