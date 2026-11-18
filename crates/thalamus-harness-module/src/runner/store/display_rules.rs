//! A reader's copy of a session's history is good only while the runner shows that
//! session's stored messages the same way. When a build changes how already-stored
//! messages are shown (for example, model replies cleaned of the tag the model echoed),
//! every live session's history version is raised once, at that build's first start,
//! so apps drop the pages they cached and read the session again.
use super::*;
use std::collections::BTreeSet;

pub(crate) const NAMESPACE: &str = "runner_display_rules";
pub(crate) const VERSION: u32 = 1;
pub(crate) const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_runner_display_rules (applied INTEGER NOT NULL);
INSERT INTO harness_runner_display_rules(applied) VALUES (0);
CREATE TABLE harness_runner_resealed_replies (session_ref TEXT PRIMARY KEY) WITHOUT ROWID;",
}];

/// How this build shows stored messages. Raise it with every change to how an
/// already-stored message is shown:
/// 1. Model replies are shown without the tag the model echoed.
/// 2. Read display facts carry each message's creation time (`created_at`).
/// 3. Apps no longer show the entries earlier builds stored for sends delivered with a
///    tool result (`delivered_as.mode: "tool_result"`); the send's text rides inside the
///    tool result instead. Only sessions holding such an entry change ([`raised_by`]).
/// 4. A descriptors read serves an OpenCode 2 tool result's inline image as a
///    `media_ref`. Which sessions hold one is known only once their messages are read
///    back from the OpenCode 2 server, so this rule raises no session at start: it puts
///    every live OpenCode 2 session on the media backfill's list, and that pass raises
///    each session it changes once, when it puts the session's new records in place
///    ([`super::media_backfill`]).
/// 5. A descriptors read lists a part digest for every part the runner contract counts
///    in an OpenCode 2 message: the one part of a synthetic, system, skill,
///    location-switched or foreground shell row, and a user row's skills and text
///    besides its files. Which stored records list too few is told from the records,
///    but each message must be read back to describe it again, so this rule raises no
///    session at start either: it names the messages whose records may be short and
///    puts their sessions on the media backfill's list, which raises a session once,
///    only when it replaces one of its records.
/// 6. A model reply is shown without the space that removing an echoed tag from the
///    middle of it used to leave (the view library's reply cleaning at plan version 4).
///    Very few stored replies hold such a tag, and which sessions hold one is known only
///    by reading their replies back, so this rule raises no session at start and puts
///    none on a list. Such a reply is shown as before, space and all, until a read of
///    it has the session's sweep move it to the digest of its new text
///    (`Runner::reseal_found`); the session is raised in that same write, so the text
///    never changes under a history version a reader already holds.
pub(crate) const DISPLAY_RULES: u64 = 6;

/// The first display rules whose change a start leaves to the media backfill.
const MEDIA_BACKFILL_RULES: u64 = 4;

/// The first display rules under which a descriptors read lists every OpenCode 2 part.
const PART_DIGEST_RULES: u64 = 5;

/// Whether moving a store from display rules `applied` to this build's changes how
/// `session_ref`'s stored messages are shown. `with_rides` lists the sessions holding an
/// entry stored for a send delivered with a tool result.
fn raised_by(applied: u64, session_ref: &str, with_rides: &BTreeSet<String>) -> bool {
    // Rules 1 and 2 change how every session is shown; rule 3 only those with such an
    // entry. A store behind rule 2 is raised everywhere anyway.
    // Rules 4 to 6 raise no session here: each raises the sessions it changes later,
    // when it finds them.
    applied < 2 || (applied < 3 && with_rides.contains(session_ref))
}

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("runner display rules schema ahead".into());
    }
    Ok(())
}

impl Store {
    /// At start: when the store was last served under older display rules than this
    /// build's, raise every live session's history version once and record the rules.
    /// Returns how many sessions were raised. A start that stops partway raises them
    /// all again next time; history versions only ever go up, so that is harmless.
    #[track_caller]
    pub fn raise_history_for_display_rules(&self, now: u64) -> Result<usize, Error> {
        let _timing = super::WriterTiming::at_open();
        let applied: i64 = self.db.with_read(|c| {
            c.query_row(
                "SELECT applied FROM harness_runner_display_rules",
                [],
                |r| r.get(0),
            )
        })?;
        let applied = u64::try_from(applied).unwrap_or(0);
        if applied >= DISPLAY_RULES {
            return Ok(0);
        }
        let with_rides: BTreeSet<String> = self.db.with_read(|c| {
            c.prepare(
                "SELECT DISTINCT session_ref FROM harness_runner_entry
                 WHERE delivered_as IS NOT NULL
                   AND json_extract(delivered_as, '$.mode') = 'tool_result'",
            )?
            .query_map([], |r| r.get(0))?
            .collect()
        })?;
        let mut raised = 0;
        for reference in self.session_refs()? {
            if !raised_by(applied, &reference, &with_rides) {
                continue;
            }
            if self.write(&reference, |tx| tx.raise_history_version(now))? {
                raised += 1;
            }
        }
        // The list is filled in the same transaction that records the rules, so a start
        // that stops before it fills the list again next time.
        let (queued, named) = self.db.with_conn_fenced(|tx| {
            let queued = if applied < MEDIA_BACKFILL_RULES {
                super::media_backfill::queue(tx)?
            } else {
                0
            };
            let named = if applied < PART_DIGEST_RULES {
                super::media_backfill::queue_part_digests(tx)?
            } else {
                0
            };
            tx.execute(
                "UPDATE harness_runner_display_rules SET applied=?1",
                [i64::try_from(DISPLAY_RULES).unwrap_or(i64::MAX)],
            )?;
            Ok((queued, named))
        })?;
        if queued > 0 {
            tracing::info!(target: "runner", queued, "OpenCode 2 sessions to check for tool-result images stored without media records");
        }
        if named > 0 {
            tracing::info!(target: "runner", messages = named, "OpenCode 2 messages to check for descriptor records listing too few part digests");
        }
        Ok(raised)
    }
}

impl Tx<'_> {
    /// Whether every model reply this session had stored when it was last checked is on
    /// the digest of its cleaned served form ([`Tx::reseal_replies`]).
    pub(crate) fn replies_resealed(&self) -> rusqlite::Result<bool> {
        self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_resealed_replies WHERE session_ref=?1)",
            [self.session_ref],
            |r| r.get(0),
        )
    }

    pub(crate) fn mark_replies_resealed(&self) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_resealed_replies(session_ref) VALUES (?1)",
            [self.session_ref],
        )?;
        Ok(())
    }

    /// Have the session's reseal pass run again: its replies start being served cleaned
    /// now (an applied plan change gave it a compaction item), and those stored before
    /// were sealed over their uncleaned form.
    pub(crate) fn unmark_replies_resealed(&self) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_resealed_replies WHERE session_ref=?1",
            [self.session_ref],
        )?;
        Ok(())
    }

    /// Raise this session's history version by one without starting a new history
    /// line. Like every history change, it is counted in the store's high-water record,
    /// so a backup restored from before the raise is recognised and its sessions move to
    /// a fresh history line instead of reusing this version.
    /// `false` for a session with no record, or one already expired.
    pub(crate) fn raise_history_version(&self, now: u64) -> rusqlite::Result<bool> {
        let Some(mut record) = self.session::<Value>()? else {
            return Ok(false);
        };
        if !record["expired_at"].is_null() {
            return Ok(false);
        }
        let version = record["history_version"]
            .as_u64()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or(rusqlite::Error::InvalidQuery)?;
        record["history_version"] = version.into();
        if let Some(handle) = self.high_water {
            handle
                .admit(self.tx, thalamus_high_water::LINEAGES.name, 1)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        }
        self.change_session_record(
            self.session_ref,
            "UPDATE harness_runner_session SET record=?2, updated_at=?3 WHERE session_ref=?1",
            &[&encode(&record)?, &(now as i64)],
        )?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_new_display_rule_raises_each_live_sessions_history_version_once() {
        let dir = tempfile::tempdir().unwrap();
        let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
        let store = Store::open(db).unwrap();
        let session = |reference: &str, expired: bool| {
            json!({"lineage": format!("lin_{reference}"),
                "expired_at": if expired { json!(9) } else { Value::Null }})
        };
        store
            .write("live", |tx| tx.put_session(&session("live", false), 1))
            .unwrap();
        store
            .write("gone", |tx| tx.put_session(&session("gone", true), 1))
            .unwrap();
        let version = |reference: &str| {
            store
                .read(reference, |tx| tx.session::<Value>())
                .unwrap()
                .unwrap()["history_version"]
                .as_u64()
                .unwrap()
        };
        let (before, expired) = (version("live"), version("gone"));
        assert_eq!(store.raise_history_for_display_rules(2).unwrap(), 1);
        assert_eq!(
            version("live"),
            before + 1,
            "a cached page must not match any more"
        );
        assert_eq!(version("gone"), expired, "an expired session is left alone");
        assert_eq!(
            store.raise_history_for_display_rules(3).unwrap(),
            0,
            "the same rules raise nothing at the next start"
        );
        assert_eq!(version("live"), before + 1);
    }

    /// From rules 2 to 3, only a session holding an entry stored for a send delivered with
    /// a tool result is raised: no other session's messages are shown differently.
    #[test]
    fn rule_three_raises_only_sessions_with_a_ride_entry() {
        let dir = tempfile::tempdir().unwrap();
        let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
        let store = Store::open(db).unwrap();
        for reference in ["rides", "plain"] {
            store
                .write(reference, |tx| {
                    tx.put_session(
                        &json!({"lineage": format!("lin_{reference}"), "expired_at": null}),
                        1,
                    )
                })
                .unwrap();
        }
        store
            .db
            .with_conn(|c| {
                c.execute("UPDATE harness_runner_display_rules SET applied=2", [])?;
                c.execute(
                    "INSERT INTO harness_runner_entry(session_ref, lineage, ordinal, mid, \
                     written_at, role, origin, host_semantic_digest, entry_digest, \
                     delivered_as, tag_rendered, raw_bytes, raw) VALUES ('rides', \
                     'lin_rides', 1, 'm1', 1, 'user', 'runner', 'd', 'd', \
                     '{\"mode\":\"tool_result\",\"call_key\":\"a/b\"}', 0, 2, '{}')",
                    [],
                )
                .map(drop)
            })
            .unwrap();
        let version = |reference: &str| {
            store
                .read(reference, |tx| tx.session::<Value>())
                .unwrap()
                .unwrap()["history_version"]
                .as_u64()
                .unwrap()
        };
        let before = (version("rides"), version("plain"));
        assert_eq!(store.raise_history_for_display_rules(2).unwrap(), 1);
        assert_eq!(
            version("rides"),
            before.0 + 1,
            "a cached page still shows the ride"
        );
        assert_eq!(
            version("plain"),
            before.1,
            "nothing changed in this session's pages"
        );
    }
}

#[cfg(test)]
mod reseal_tests {
    use crate::runner::Reseal;
    use std::time::{Duration, Instant};

    /// A session first recorded by this build stores its replies on the digest of their
    /// served form, so it needs no reseal: its record is written already marked, and the
    /// pass never reads its replies back from the host.
    #[test]
    fn a_new_session_needs_no_reseal() {
        let dir = tempfile::tempdir().unwrap();
        let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
        let store = super::Store::open(db).unwrap();
        let resealed = |reference: &str| store.read(reference, |tx| tx.replies_resealed()).unwrap();
        assert!(!resealed("new"), "no record, no mark");
        store
            .write("new", |tx| {
                tx.put_session(&serde_json::json!({"lineage": "lin_new"}), 1)
            })
            .unwrap();
        assert!(
            resealed("new"),
            "a new session's replies would all be read back"
        );
    }

    /// A failed batch makes the pass wait before it reads from the harness again, and
    /// it then resumes after the last batch that committed, never from the first reply.
    #[test]
    fn a_failed_reseal_waits_and_then_resumes_where_it_stopped() {
        let now = Instant::now();
        assert_eq!(Reseal::start(None, now), Some(None));
        let failed = Reseal {
            after: Some(("lin".into(), 128)),
            retry_at: Some(now + Duration::from_secs(60)),
        };
        assert_eq!(
            Reseal::start(Some(&failed), now),
            None,
            "it tried again at once"
        );
        assert_eq!(
            Reseal::start(Some(&failed), now + Duration::from_secs(61)),
            Some(Some(("lin".into(), 128))),
            "it didn't resume where it stopped"
        );
    }
}
