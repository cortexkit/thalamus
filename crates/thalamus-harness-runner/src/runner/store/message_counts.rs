//! Whether each chat's index holds as many messages as its record says.
//!
//! The store refuses to open when a chat's first or last message isn't where its record says,
//! because every read starts from these two. Counting what lies between them reads the whole
//! index from the disk, seconds of it with millions of messages, so that is done after the
//! start, a chat at a time. A wrong count is no reason to stop anybody: it is logged.
use super::*;
use crate::runner::Runner;

/// A chat's lines of messages that a read can still ask for. A line without a window belongs to
/// an earlier life of the chat and waits to be deleted.
pub(super) const READ_LINES: &str =
    "FROM harness_runner_lineage l LEFT JOIN harness_runner_window w USING(session_ref,lineage)
     WHERE (w.session_ref IS NOT NULL
         OR NOT EXISTS(SELECT 1 FROM harness_runner_session s WHERE s.session_ref=l.session_ref))";

/// The rest after each chat. A start has more urgent reads and writes than this count.
const PAUSE: std::time::Duration = std::time::Duration::from_millis(5);

struct Miscounted {
    session_ref: String,
    recorded: u64,
    stored: u64,
}

impl Store {
    fn read_lines(&self) -> Result<Vec<(String, String)>, Error> {
        Ok(self.db.with_read(|conn| {
            conn.prepare(&format!("SELECT l.session_ref,l.lineage {READ_LINES}"))?
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect()
        })?)
    }

    /// Both numbers come from one statement, so a message that arrives meanwhile is in both or
    /// in neither.
    fn miscounted(&self, session_ref: &str, line: &str) -> Result<Option<Miscounted>, Error> {
        let counts = self.db.with_read(|conn| {
            conn.prepare_cached(&format!(
                "SELECT COALESCE(w.row_count,l.entry_count),(SELECT COUNT(*) FROM harness_runner_entry e
                     WHERE e.session_ref=l.session_ref AND e.lineage=l.lineage)
                 {READ_LINES} AND l.session_ref=?1 AND l.lineage=?2"
            ))?
            .query_row([session_ref, line], |row| {
                Ok((read_u64(row, 0)?, read_u64(row, 1)?))
            })
            .optional()
        })?;
        Ok(counts
            .filter(|(recorded, stored)| recorded != stored)
            .map(|(recorded, stored)| Miscounted {
                session_ref: session_ref.to_owned(),
                recorded,
                stored,
            }))
    }
}

impl Runner {
    /// Count every chat's messages once, after a start.
    pub(in crate::runner) async fn check_message_counts(&self) {
        let store = self.store.clone();
        let lines = match tokio::task::spawn_blocking(move || store.read_lines()).await {
            Ok(Ok(lines)) => lines,
            Ok(Err(error)) => {
                tracing::warn!(target: "runner", %error, "the chats' message counts can't be checked");
                return;
            }
            Err(_) => return,
        };
        for (session_ref, line) in lines {
            let store = self.store.clone();
            let found =
                tokio::task::spawn_blocking(move || store.miscounted(&session_ref, &line)).await;
            match found {
                Ok(Ok(Some(chat))) => {
                    tracing::error!(target: "runner", session_ref = %chat.session_ref,
                        recorded = chat.recorded, stored = chat.stored,
                        "a chat's index doesn't hold as many messages as its record says");
                }
                Ok(Ok(None)) => {}
                Ok(Err(error)) => {
                    tracing::warn!(target: "runner", %error, "the chats' message counts can't be checked");
                    return;
                }
                Err(_) => return,
            }
            tokio::time::sleep(PAUSE).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::dead_lines::tests::{database, fill, session, CURRENT, S};
    use super::*;
    use crate::StoreAssembly;

    /// A chat with a hole in its index doesn't keep the module from starting; one whose first
    /// or last message is gone does.
    #[test]
    fn a_hole_is_found_after_the_start_and_a_missing_end_stops_it() {
        for (missing, opens) in [(2, true), (1, false), (4, false)] {
            let (_, db, store) = database(&format!("message-counts-{missing}"));
            session(&db, S, serde_json::json!({"lineage": CURRENT}));
            fill(&db, S, CURRENT, 4);
            assert!(store.miscounted(S, CURRENT).unwrap().is_none());
            db.with_conn_fenced(|tx| {
                tx.execute(
                    "DELETE FROM harness_runner_entry WHERE session_ref=?1 AND ordinal=?2",
                    params![S, missing],
                )
            })
            .unwrap();
            let found = store.miscounted(S, CURRENT).unwrap().unwrap();
            assert_eq!((found.recorded, found.stored), (4, 3), "{missing}");
            assert_eq!(Store::open(db).is_ok(), opens, "{missing}");
        }
    }
}
