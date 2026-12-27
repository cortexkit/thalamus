//! Keeping the runner's numbers unused after a restore of an older store.
//!
//! Two runner families hand out numbers that are seen outside the store: tag numbers
//! (the model reads them, and Magic Context addresses parts by them) and compaction
//! notice sequence numbers (the event bus deduplicates on them, and the provider treats
//! one at or below the highest it processed as a duplicate). Both are counted on a
//! [`thalamus_high_water`] clock inside the transaction that exposes or hands them out:
//! [`crate::TagStore::expose`] counts the rise of a session's highest exposed tag
//! number, and [`crate::compaction::Engine::record_notice`] each notice.
//!
//! When the open check finds the store rewound, the module passes [`repair`] to
//! [`thalamus_high_water::Opening::finish`], which runs it inside the scrub's
//! transaction. It moves every session's counters past anything they could have handed
//! out, raises the floors new sessions start from, drops the restored notices and
//! queued events (re-sending events from an older state could only confuse the
//! provider; the contract's gap rules cover what they carried), and discards every
//! applied or pending view, since the model may already have seen a newer one.
//!
//! Each session the store knew then has to continue under a fresh lineage with no
//! `descends_from`: every compaction provider treats a lineage it cannot descend into
//! as "drop your state and resync", which is what a runner that lost its own tag and
//! view state must ask for. That transition belongs to the module, so the module
//! implements [`RunnerStateLost`] and calls [`settle_lost_sessions`] at every open,
//! before it serves.

use cortexkit_store::SqliteStore;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use thalamus_high_water::{Affected, Family, HighWater, Scrub, Unbounded};

/// Tag numbers, counted as each session's highest exposed number rises. The 1,024-number
/// block bounds how far tags jump after a crash followed by a restore, and tags cost
/// tokens, so that jump stays at four digits. Without evidence of the loss, tags jump
/// by a million: about a month of heavy use, still seven digits.
pub const TAGS: Family = Family {
    name: "runner_tags",
    block: 1_024,
    unbounded: Unbounded::Jump(1_000_000),
};

/// Compaction notice sequence numbers. Never shown to the model and gaps are legal, so
/// a larger block only saves writes, and an unbounded loss takes the wall clock.
pub const NOTICES: Family = Family {
    name: "compaction_notice",
    block: 4_096,
    unbounded: Unbounded::WallClock,
};

/// The owner name under which a scrub lists the sessions that still need a new lineage.
pub const OWNER: &str = "runner";

fn table_exists(conn: &Connection, name: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
        [name],
        |row| row.get(0),
    )
}

fn sql_value(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn stored(value: i64) -> u64 {
    u64::try_from(value).unwrap_or(0)
}

fn decimal(column: usize, text: String) -> rusqlite::Result<u64> {
    text.parse().map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(
            column,
            rusqlite::types::Type::Text,
            Box::new(error),
        )
    })
}

/// The parts of a session's compaction state the scrub reads.
struct StateRow {
    session: String,
    high_water: u64,
    seq: u64,
    applied: Option<u64>,
    pending: Option<u64>,
}

/// Whether retention retired `session`. Nothing of it is served again, and its fence
/// refuses every write to its rows, so a repair leaves them as they are.
fn retired(tx: &Transaction<'_>, session: &str) -> rusqlite::Result<bool> {
    if !table_exists(tx, "runner_retention")? {
        return Ok(false);
    }
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_retention WHERE session=?1 AND retired=1)",
        [session],
        |row| row.get(0),
    )
}

/// The runner's part of a scrub, run by [`thalamus_high_water::Opening::finish`] inside
/// the scrub's transaction. A table this store has never created holds nothing to
/// repair; the floors are raised all the same, so sessions created later start above
/// anything the family could have handed out.
pub fn repair(tx: &Transaction<'_>, scrub: &Scrub) -> rusqlite::Result<()> {
    repair_preserving(tx, scrub, &std::collections::BTreeSet::new())
}

pub(super) fn repair_preserving(
    tx: &Transaction<'_>,
    scrub: &Scrub,
    kept: &std::collections::BTreeSet<String>,
) -> rusqlite::Result<()> {
    let mut sessions = std::collections::BTreeSet::new();
    let tags = scrub.raise(TAGS.name);
    let mut highest_tag = 0;
    if table_exists(tx, "runner_tag_session")? {
        let mut query = tx.prepare("SELECT session_id, high_water FROM runner_tag_session")?;
        let rows: Vec<(String, i64)> = query
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        drop(query);
        for (session, high_water) in rows {
            let high_water = stored(high_water);
            highest_tag = highest_tag.max(high_water);
            if kept.contains(&session) {
                continue;
            }
            // A retired session's tag row stays until its cleanup runs, and its retention
            // fence refuses every write to it; its counter still bounds the floor.
            if !tags.is_noop() && !retired(tx, &session)? {
                tx.execute(
                    "UPDATE runner_tag_session SET high_water = ?2 WHERE session_id = ?1",
                    params![session, sql_value(tags.apply(high_water))],
                )?;
            }
            sessions.insert(session);
        }
    }
    scrub.lift_floor(tx, TAGS.name, highest_tag)?;

    let notices = scrub.raise(NOTICES.name);
    let mut highest_seq = 0;
    if table_exists(tx, "runner_compaction_state")? {
        let mut query = tx.prepare(
            "SELECT session, high_water, seq, applied_version, pending_version \
             FROM runner_compaction_state",
        )?;
        let rows: Vec<StateRow> = query
            .query_map([], |row| {
                Ok(StateRow {
                    session: row.get(0)?,
                    high_water: decimal(1, row.get(1)?)?,
                    seq: decimal(2, row.get(2)?)?,
                    applied: row
                        .get::<_, Option<String>>(3)?
                        .map(|v| decimal(3, v))
                        .transpose()?,
                    pending: row
                        .get::<_, Option<String>>(4)?
                        .map(|v| decimal(4, v))
                        .transpose()?,
                })
            })?
            .collect::<rusqlite::Result<_>>()?;
        drop(query);
        for StateRow {
            session,
            high_water,
            seq,
            applied,
            pending,
        } in rows
        {
            highest_seq = highest_seq.max(seq);
            if kept.contains(&session) {
                continue;
            }
            // A discarded view's version must never apply again, so the staleness
            // floor takes the highest version this store applied or staged.
            let high_water = high_water
                .max(applied.unwrap_or(0))
                .max(pending.unwrap_or(0));
            tx.execute(
                "UPDATE runner_compaction_state SET high_water = ?2, seq = ?3, \
                 applied_version = NULL, pending_version = NULL, marker_done = 0 \
                 WHERE session = ?1",
                params![
                    session,
                    high_water.to_string(),
                    notices.apply(seq).to_string()
                ],
            )?;
            sessions.insert(session);
        }
        // The views go: the model may have seen a newer one than the store remembers,
        // and the new lineage starts from Setup's initial message. Restored notices and
        // queued events are dropped rather than re-sent.
        let kept = serde_json::to_string(kept)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        for table in [
            "runner_compaction_notice",
            "runner_compaction_event",
            "runner_compaction_applied",
            "runner_compaction_pending",
            "runner_compaction_view",
        ] {
            tx.execute(
                &format!(
                    "DELETE FROM {table} WHERE session NOT IN (SELECT value FROM json_each(?1))"
                ),
                [&kept],
            )?;
        }
    }
    scrub.lift_floor(tx, NOTICES.name, highest_seq)?;

    for session in &sessions {
        scrub.mark_affected(tx, OWNER, session)?;
    }
    Ok(())
}

/// One session whose runner state a scrub repaired, which must now continue under a
/// fresh lineage with no `descends_from`, with the runner's recovery floors.
///
/// Each floor is the higher of the session's repaired counter and the family's
/// store-wide floor, read when the transition runs. Usable sidecar evidence bounds
/// the loss; without it the configured jump is best-effort and can overlap vanished
/// history. New allocations always exceed the chosen floor. The module adds its own
/// floors, such as its lineage generation, from its own families.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LostSession {
    /// The session id as the tag store and the compaction engine record it.
    pub session: String,
    /// The generation of the open whose scrub repaired this session: the scrub that
    /// raised its counters past every number it could have handed out before the restore.
    pub generation: u64,
    /// Bounds every tag number the session may have exposed before the loss: its next
    /// lineage numbers from a checkpoint at least this high.
    pub tag_floor: u64,
    /// Every notice published from now on carries a sequence number above this.
    pub notice_seq_floor: u64,
}

/// What [`RunnerStateLost::runner_state_lost`] did with a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lost {
    /// The transition ran: the session is recorded settled.
    Settled,
    /// The transition waits for something only a later step of the start can read (the
    /// history of a host its holder kept across the restart). The session stays listed, so
    /// a start that stops first finds it again, and whoever finishes it settles it
    /// ([`thalamus_high_water::HighWater::settle`]).
    Deferred,
}

/// The module's transition for a session whose runner state was lost: a new lineage
/// without descent, Setup's initial message, and tags above the repaired high water.
pub trait RunnerStateLost {
    type Error;

    /// Called at open for each session a scrub repaired, until it succeeds. It may run
    /// more than once for the same session if the module stops before the success is
    /// recorded, so starting yet another fresh lineage must be harmless.
    fn runner_state_lost(&mut self, lost: &LostSession) -> Result<Lost, Self::Error>;
}

/// Why [`settle_lost_sessions`] stopped. Sessions settled before it stay settled.
#[derive(Debug)]
pub enum SettleError<E> {
    HighWater(thalamus_high_water::Error),
    Store(cortexkit_store::StoreError),
    Transition { session: String, error: E },
}

impl<E: std::fmt::Display> std::fmt::Display for SettleError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::HighWater(error) => write!(f, "{error}"),
            Self::Store(error) => write!(f, "runner state store: {error}"),
            Self::Transition { session, error } => {
                write!(f, "runner state lost for session {session}: {error}")
            }
        }
    }
}

impl<E: std::fmt::Debug + std::fmt::Display> std::error::Error for SettleError<E> {}

/// A move brought `session` to this computer. What the restore lost was of the copy here, which
/// the arriving one has replaced, so no transition is due.
pub(crate) fn forget_lost(conn: &Connection, session: &str) -> rusqlite::Result<()> {
    if table_exists(conn, "high_water_affected")? {
        conn.execute(
            "DELETE FROM high_water_affected WHERE owner=?1 AND subject=?2",
            params![OWNER, session],
        )?;
    }
    Ok(())
}

/// Run the module's transition for every session a scrub left listed, and record each
/// one done unless its transition deferred it ([`Lost::Deferred`]). Call it at every open,
/// after [`thalamus_high_water::Opening::finish`] and before serving: a session listed by
/// an earlier open that stopped first is still listed. Returns how many sessions were
/// settled.
pub fn settle_lost_sessions<T: RunnerStateLost>(
    store: &SqliteStore,
    high_water: &HighWater,
    transition: &mut T,
) -> Result<usize, SettleError<T::Error>> {
    let listed = high_water.affected(OWNER).map_err(SettleError::HighWater)?;
    let mut settled = 0;
    for Affected {
        subject,
        generation,
    } in &listed
    {
        let (tags, seq) = store
            .with_read(|conn| {
                let tags = if table_exists(conn, "runner_tag_session")? {
                    conn.query_row(
                        "SELECT high_water FROM runner_tag_session WHERE session_id = ?1",
                        [subject],
                        |row| row.get::<_, i64>(0),
                    )
                    .optional()?
                    .map_or(0, stored)
                } else {
                    0
                };
                let seq = if table_exists(conn, "runner_compaction_state")? {
                    conn.query_row(
                        "SELECT seq FROM runner_compaction_state WHERE session = ?1",
                        [subject],
                        |row| row.get::<_, String>(0),
                    )
                    .optional()?
                    .map(|text| decimal(0, text))
                    .transpose()?
                    .unwrap_or(0)
                } else {
                    0
                };
                Ok((tags, seq))
            })
            .map_err(SettleError::Store)?;
        let lost = LostSession {
            session: subject.clone(),
            generation: *generation,
            tag_floor: tags.max(high_water.floor(TAGS.name)),
            notice_seq_floor: seq.max(high_water.floor(NOTICES.name)),
        };
        let outcome =
            transition
                .runner_state_lost(&lost)
                .map_err(|error| SettleError::Transition {
                    session: subject.clone(),
                    error,
                })?;
        if outcome == Lost::Deferred {
            continue;
        }
        settled += 1;
        high_water
            .settle(
                OWNER,
                &Affected {
                    subject: subject.clone(),
                    generation: *generation,
                },
            )
            .map_err(SettleError::HighWater)?;
    }
    Ok(settled)
}
