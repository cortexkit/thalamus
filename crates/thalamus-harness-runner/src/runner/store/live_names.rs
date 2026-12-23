//! The id under which a message's words streamed before its host named it.
//!
//! Pi gives a message its id when it writes it, so the words of a reply go out under an id of
//! the runner's own (`live_id`), and `message_started` then names both. A reader that keeps
//! what it showed under the first name needs that name again after a restart, when the events
//! are gone, so every read of the message gives it.
//!
//! The names stay with this computer: a chat that moves to another one is read anew there.

use super::{params, OptionalExtension, Tx};

impl Tx<'_> {
    /// Keep that message `mid` streamed as `live_id`. The first name holds: a host that says it
    /// again after a reconnect doesn't change it.
    pub(crate) fn keep_live_id(&mut self, mid: &str, live_id: &str) -> rusqlite::Result<()> {
        self.tx
            .prepare_cached(
                "INSERT INTO harness_runner_live_name(session_ref,mid,live_id) VALUES(?1,?2,?3)
                 ON CONFLICT(session_ref,mid) DO NOTHING",
            )?
            .execute(params![self.session_ref, mid, live_id])?;
        Ok(())
    }

    /// The id under which message `mid` streamed, if it was another one.
    pub(crate) fn live_id_of(&self, mid: &str) -> rusqlite::Result<Option<String>> {
        self.tx
            .prepare_cached(
                "SELECT live_id FROM harness_runner_live_name WHERE session_ref=?1 AND mid=?2",
            )?
            .query_row(params![self.session_ref, mid], |row| row.get(0))
            .optional()
    }
}
