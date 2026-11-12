//! The host messages a restored store didn't hold when a held session was repaired
//! (design §6, restore step 6). A held host outlives a restart, so its history can hold
//! messages the restored copy of the store lost, or that the host wrote while the module
//! was away. A tool call in one of them may have been sent to its provider before the
//! restore, and the record that would say so went with it. So an `execute` whose key names
//! one of these messages, and that the restored store has no record of, is answered that
//! the call may have run, and is never sent.
//!
//! The newest reply of the model's that the restored store does hold is kept with them when
//! it holds tool calls: a backup taken after that reply was stored but before one of its
//! calls was recorded leaves no record of a call the host may already have sent, and the
//! host retries it after the restart (`Runner::restore_frontier`). A call with a record is
//! answered from its record before any of this is asked.
//!
//! The ids are written in the transaction that settles the session's repair, so a restart
//! at any point either repairs the session again or finds them. A session's ids go once
//! it stores a reply of the model's that isn't among them, after all of them: that reply
//! came after the model was given every earlier call's result, so no call of those
//! messages is still waiting to run. They go with the session's other rows when its
//! retention ends it.
//!
//! Its own namespace, so a build without it still opens the store and never reads it.
use super::*;

pub(crate) const NAMESPACE: &str = "runner_restore_calls";
pub(crate) const VERSION: u32 = 1;
pub(crate) const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_runner_restore_calls (session_ref TEXT NOT NULL, message_id TEXT NOT NULL CHECK(length(message_id) BETWEEN 1 AND 512), stored_at INTEGER NOT NULL, PRIMARY KEY(session_ref,message_id)) WITHOUT ROWID;",
}];

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("runner restore-calls schema ahead".into());
    }
    Ok(())
}

/// The id of the message a call key names, for the keys hosts give their calls: OpenCode
/// 2's `<message id>/<call id>`, Pi's `<session id>/<entry id>/<call id>`, and the
/// `<entry id>/<call id>` a moved Pi session's calls keep. The message is the segment
/// before the call id.
pub(crate) fn message_of_key(key: &str) -> Option<&str> {
    let mut segments = key.rsplitn(3, '/');
    let _call = segments.next()?;
    segments.next().filter(|message| !message.is_empty())
}

impl Tx<'_> {
    /// Keep `messages` as host messages the session's store lacked when it was repaired
    /// after a restore.
    pub(crate) fn keep_restore_messages(
        &self,
        messages: &[String],
        now: u64,
    ) -> rusqlite::Result<()> {
        for message in messages {
            self.tx.execute(
                "INSERT OR IGNORE INTO harness_runner_restore_calls(session_ref,message_id,stored_at) VALUES (?1,?2,?3)",
                params![self.session_ref, message, now as i64],
            )?;
        }
        Ok(())
    }

    /// Whether call key `key` names a message the session's store lacked when it was
    /// repaired after a restore.
    pub(crate) fn restore_message_call(&self, key: &str) -> rusqlite::Result<bool> {
        let Some(message) = message_of_key(key) else {
            return Ok(false);
        };
        self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_restore_calls WHERE session_ref=?1 AND message_id=?2)",
            params![self.session_ref, message],
            |r| r.get(0),
        )
    }

    /// The newest reply of the model's the host stored on `lineage` at or before its
    /// stored message `through`, as its index row: its body is there only when the runner
    /// holds it, and the caller reads the rest back from the harness after its
    /// transaction. `None` when `through` isn't on the line or no reply precedes it.
    pub(crate) fn newest_reply_through(
        &self,
        lineage: &str,
        through: &str,
    ) -> rusqlite::Result<Option<super::entries::Entry>> {
        self.tx
            .query_row(
                &format!(
                    "SELECT {} FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2
                     AND role='assistant' AND origin='host' AND ordinal<=(
                       SELECT ordinal FROM harness_runner_entry
                       WHERE session_ref=?1 AND lineage=?2 AND mid=?3)
                     ORDER BY ordinal DESC LIMIT 1",
                    super::entries::COLUMNS
                ),
                params![self.session_ref, lineage, through],
                super::entries::extract,
            )
            .optional()
    }

    /// The session stored the model's reply `mid` at `ordinal`. Once a reply that isn't one
    /// of the kept messages is stored after every kept message, all their calls are behind
    /// it, and the session's kept ids go. A kept message not stored yet (a session moved to
    /// a new history line stores its host's messages again, oldest first) keeps them all.
    pub(super) fn reply_stored_past_restore(
        &self,
        mid: &str,
        ordinal: u64,
    ) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_restore_calls WHERE session_ref=?1 AND NOT EXISTS (\
               SELECT 1 FROM harness_runner_restore_calls kept WHERE kept.session_ref=?1 AND (kept.message_id=?2 OR NOT EXISTS (\
                 SELECT 1 FROM harness_runner_message_index stored WHERE stored.session_ref=?1 AND stored.mid=kept.message_id AND stored.ordinal<?3)))",
            params![self.session_ref, mid, ordinal as i64],
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::message_of_key;

    #[test]
    fn a_call_key_names_the_message_before_its_call_id() {
        assert_eq!(message_of_key("msg_1/call_1"), Some("msg_1"));
        assert_eq!(message_of_key("ses-1/ab12cd34/call_1"), Some("ab12cd34"));
        assert_eq!(message_of_key("ab12cd34/call_1"), Some("ab12cd34"));
        assert_eq!(message_of_key("call_1"), None);
        assert_eq!(message_of_key("/call_1"), None);
    }
}
