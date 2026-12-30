//! A reader's copy of a session's history is good only while the runner shows that
//! session's stored messages the same way. When a build changes how already-stored
//! messages are shown (for example, model replies cleaned of the tag the model echoed),
//! the affected sessions' history versions rise so apps drop cached pages. Depending
//! on the rule, the bump happens at startup or when a later pass fixes the affected rows.
use super::*;
use std::collections::BTreeSet;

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
/// 7. An assistant reply stored with a server fallback marker shows `model_fallback` and
///    its host parts. Very few sessions hold such a reply, and which do is known only by
///    reading their replies, so this rule raises no session at start either. A session
///    recorded before it serves no such facts until a read finds one of its replies
///    carrying them; the session's sweep then raises its history version and marks it
///    in one write ([`Tx::serve_server_fallback`]), and only from that write on do reads
///    serve the facts. A session first recorded under this rule starts marked
///    ([`SERVES_SERVER_FALLBACK`]).
/// 8. An Antigravity reply is shown without a turn that the model made up after it
///    ([`crate::neutral::antigravity::next_turn`]). Every Antigravity session is raised at
///    start.
/// 9. A hosted Pi's call is served under the key that its tool's provider got
///    ([`super::pi_call_names`]). Raised at start: the Pi sessions whose journal has a name of
///    its own, and those that such a session's calls went to with a change of harness.
pub(crate) const DISPLAY_RULES: u64 = 9;

/// The first display rules that show an Antigravity reply without a made-up turn.
const NEXT_TURN_RULES: u64 = 8;

/// The first display rules under which a Pi call has its provider's key.
const PI_CALL_RULES: u64 = 9;

/// The first display rules whose change a start leaves to the media backfill.
const MEDIA_BACKFILL_RULES: u64 = 4;

/// The first display rules under which a descriptors read lists every OpenCode 2 part.
const PART_DIGEST_RULES: u64 = 5;

/// The session record member that says reads serve the session's server fallback facts
/// (rule 7 of [`DISPLAY_RULES`]; `SessionRecord::serves_server_fallback`).
pub(crate) const SERVES_SERVER_FALLBACK: &str = "serves_server_fallback";

/// Whether moving a store from display rules `applied` to this build's changes how
/// `session_ref`'s stored messages are shown. `with_rides` lists the sessions holding an
/// entry stored for a send delivered with a tool result, `antigravity` those on that harness,
/// and `pi_calls` those showing a call of a renamed Pi session.
fn raised_by(
    applied: u64,
    session_ref: &str,
    with_rides: &BTreeSet<String>,
    antigravity: &BTreeSet<String>,
    pi_calls: &BTreeSet<String>,
) -> bool {
    // Rules 1 and 2 change how every session is shown; rule 3 only those with such an
    // entry. A store behind rule 2 is raised everywhere anyway.
    // Rules 4 to 7 raise no session here: each raises the sessions it changes later,
    // when it finds them.
    applied < 2
        || (applied < 3 && with_rides.contains(session_ref))
        || (applied < NEXT_TURN_RULES && antigravity.contains(session_ref))
        || pi_calls.contains(session_ref)
}

impl Store {
    /// At startup, bump the history version of each session covered by the immediate
    /// rules and return the number bumped. Queue any required media backfill in the same
    /// transaction that records the new rules. If startup stops before that transaction
    /// commits, the next startup can repeat bumps; versions only move forward.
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
        let antigravity: BTreeSet<String> = self.db.with_read(|c| {
            c.prepare(
                "SELECT session_ref FROM harness_runner_session
                 WHERE json_extract(record, '$.harness') = ?1",
            )?
            .query_map([crate::runner::host::ANTIGRAVITY], |r| r.get(0))?
            .collect()
        })?;
        let pi_calls = if applied < PI_CALL_RULES {
            self.rename_pi_calls()?
        } else {
            BTreeSet::new()
        };
        let mut raised = 0;
        for reference in self.session_refs()? {
            if !raised_by(applied, &reference, &with_rides, &antigravity, &pi_calls) {
                continue;
            }
            if self.change_at_open(&reference, |tx| tx.raise_history_version(now)) == Some(true) {
                raised += 1;
            }
        }
        // Record the rules and fill the lists together. If the write doesn't commit,
        // the next startup still sees the older rules and tries again.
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

    /// Raise this session's history version by one and mark its record to serve server
    /// fallback facts, in this one write: reads serve the facts only under the raised
    /// version (rule 7 of [`DISPLAY_RULES`]). `false`, writing nothing, for a session
    /// already marked, one with no record, or one already expired.
    pub(crate) fn serve_server_fallback(&self, now: u64) -> rusqlite::Result<bool> {
        let marked: Option<bool> = self
            .tx
            .query_row(
                "SELECT json_extract(record, '$.serves_server_fallback') IS 1
                 FROM harness_runner_session WHERE session_ref=?1",
                [self.session_ref],
                |r| r.get(0),
            )
            .optional()?;
        if marked != Some(false) || !self.raise_history_version(now)? {
            return Ok(false);
        }
        self.change_session_record(
            self.session_ref,
            "UPDATE harness_runner_session SET record=json_set(record,'$.serves_server_fallback',json('true')) WHERE session_ref=?1",
            &[],
        )?;
        Ok(true)
    }

    /// Take the mark [`Self::serve_server_fallback`] sets, as a record written before
    /// rule 7 lacks it.
    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) fn forget_server_fallback_for_test(&self) -> rusqlite::Result<()> {
        self.change_session_record(
            self.session_ref,
            "UPDATE harness_runner_session SET record=json_remove(record,'$.serves_server_fallback') WHERE session_ref=?1",
            &[],
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StoreAssembly;
    use serde_json::json;

    #[test]
    fn a_new_display_rule_raises_each_live_sessions_history_version_once() {
        let dir = tempfile::tempdir().unwrap();
        let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
        db.with_conn_fenced(|tx| {
            tx.execute("UPDATE harness_runner_display_rules SET applied=0", [])
        })
        .unwrap();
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

    /// From rules 7 to 8, only the Antigravity sessions are raised.
    #[test]
    fn rule_eight_raises_only_antigravity_sessions() {
        let dir = tempfile::tempdir().unwrap();
        let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
        let store = Store::open(db).unwrap();
        for harness in ["antigravity", "opencode2"] {
            store
                .write(harness, |tx| {
                    tx.put_session(
                        &json!({"lineage": format!("lin_{harness}"), "harness": harness}),
                        1,
                    )
                })
                .unwrap();
        }
        store
            .db
            .with_conn(|c| c.execute("UPDATE harness_runner_display_rules SET applied=7", []))
            .unwrap();
        assert_eq!(store.raise_history_for_display_rules(2).unwrap(), 1);
        for (harness, version) in [("antigravity", 1), ("opencode2", 0)] {
            let record: Value = store
                .read(harness, |tx| tx.session())
                .unwrap()
                .expect("the session");
            let raised = record["history_version"].as_u64().unwrap_or(0);
            assert_eq!(raised, version, "{harness}");
        }
        assert_eq!(store.raise_history_for_display_rules(3).unwrap(), 0);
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

    /// Rule 7's mark: a new record starts with it, a typed rewrite from a copy without it
    /// keeps it, and on a record from before rule 7 the write that sets it raises the
    /// history version once, in the same transaction. A raise of the display rules
    /// raises no session for rule 7.
    #[test]
    fn rule_seven_marks_new_sessions_and_raises_an_older_one_once_when_asked() {
        let dir = tempfile::tempdir().unwrap();
        let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
        db.with_conn_fenced(|tx| {
            tx.execute("UPDATE harness_runner_display_rules SET applied=6", [])
        })
        .unwrap();
        let store = Store::open(db).unwrap();
        let record = |reference: &str| {
            store
                .read(reference, |tx| tx.session::<Value>())
                .unwrap()
                .unwrap()
        };
        let marked = |reference: &str| record(reference)[SERVES_SERVER_FALLBACK] == true;
        let version = |reference: &str| record(reference)["history_version"].as_u64().unwrap();
        for reference in ["older", "gone"] {
            let expired = if reference == "gone" {
                json!(9)
            } else {
                Value::Null
            };
            store
                .write(reference, |tx| {
                    tx.put_session(
                        &json!({"lineage": format!("lin_{reference}"), "expired_at": expired}),
                        1,
                    )
                })
                .unwrap();
            assert!(marked(reference), "a new record starts marked");
        }
        let stale = record("older");
        store
            .write("older", |tx| tx.put_session(&stale, 2))
            .unwrap();
        assert!(marked("older"), "a rewrite keeps the mark");
        assert!(
            !store
                .write("older", |tx| tx.serve_server_fallback(3))
                .unwrap(),
            "a marked session is not raised"
        );
        assert_eq!(store.raise_history_for_display_rules(3).unwrap(), 0);
        for reference in ["older", "gone"] {
            store
                .write(reference, |tx| tx.forget_server_fallback_for_test())
                .unwrap();
        }
        let (before, expired) = (version("older"), version("gone"));
        let stale = record("older");
        assert!(store
            .write("older", |tx| tx.serve_server_fallback(4))
            .unwrap());
        assert!(marked("older"));
        assert_eq!(version("older"), before + 1);
        store
            .write("older", |tx| tx.put_session(&stale, 5))
            .unwrap();
        assert!(
            marked("older"),
            "a copy read before the raise took the facts away again"
        );
        assert!(!store
            .write("older", |tx| tx.serve_server_fallback(6))
            .unwrap());
        assert_eq!(version("older"), before + 1, "raised once");
        assert!(!store
            .write("gone", |tx| tx.serve_server_fallback(6))
            .unwrap());
        assert_eq!(version("gone"), expired, "an expired session is left alone");
        assert!(!marked("gone"));
    }
}

#[cfg(test)]
mod reseal_tests {
    use crate::runner::Reseal;
    use crate::StoreAssembly;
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
