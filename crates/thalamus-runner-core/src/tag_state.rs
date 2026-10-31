//! The durable side of computed tags: each session's anchor and its restore bound.
//!
//! Tag numbers are computed from the transcript ([`crate::computed`]), so no part's
//! number is stored. What a runner keeps in its own leased store, by host session:
//!
//! - the anchor numbering starts from: a checkpoint (how many counted parts came
//!   before the cut) and the cut, the first retained message. A new session starts at
//!   the store's tag floor (zero until a restore) with no cut, meaning its first
//!   message. A fold moves the cut forward and adds the counted parts it passed to the
//!   checkpoint, so the parts it keeps keep their numbers;
//! - the highest number the session has exposed, a coarse bound counted on the store's
//!   high-water clock. It is never used to pick a number. It exists so that a restore
//!   of an older copy of the store can start the session's next lineage above every
//!   number the model may have seen.
//!
//! Earlier builds stored one number per part in this namespace's first tables. Those
//! tables stay so that a store still holding such rows is recognised and the session
//! refused by name, rather than silently numbered again under the computed rules.

use std::fmt;
use std::sync::Arc;

use cortexkit_store::{Migration, SqliteStore, StoreError};
use rusqlite::{params, Connection, OptionalExtension};
use sha2::{Digest, Sha256};

use crate::computed::AnchorSource;

/// The migration namespace for runner tags.
///
/// cortexkit-store records a migration version per namespace. Giving tags their own
/// namespace lets them share a store with a runner's other tables while a binary that
/// predates them still opens that store: such a binary ignores namespaces it does not
/// know, but refuses a store where a namespace it does know is recorded above its own
/// highest migration, which is what adding these tables to an existing namespace would
/// cause.
pub const NAMESPACE: &str = "runner_tags";

pub const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        statements: "
        CREATE TABLE runner_tag_session (
            session_id        TEXT PRIMARY KEY,
            -- The highest number ever handed out in this session (0 before the first).
            -- Only ever raised, and the next number is always one above it.
            high_water        INTEGER NOT NULL,
            -- The position the next new message in this session takes.
            next_ordinal      INTEGER NOT NULL,
            -- Set when the session was created by a fork, so a retried fork can be
            -- recognised as the same one.
            fork_parent       TEXT,
            fork_through_mid  TEXT
        );
        CREATE TABLE runner_tag_message (
            session_id  TEXT NOT NULL,
            mid         TEXT NOT NULL,
            ordinal     INTEGER NOT NULL,
            lineage     TEXT NOT NULL,
            PRIMARY KEY (session_id, mid),
            UNIQUE (session_id, ordinal)
        );
        CREATE TABLE runner_tag_part (
            session_id  TEXT NOT NULL,
            mid         TEXT NOT NULL,
            part        INTEGER NOT NULL,
            tag         INTEGER NOT NULL,
            kind        TEXT NOT NULL,
            digest      TEXT NOT NULL,
            content     TEXT NOT NULL,
            PRIMARY KEY (session_id, mid, part),
            UNIQUE (session_id, tag),
            FOREIGN KEY (session_id, mid) REFERENCES runner_tag_message (session_id, mid)
        );
    ",
    },
    // Numbers are computed from now on. runner_tag_session.high_water keeps its name
    // and becomes the highest number the session exposed; the per-part tables above
    // are only read, to refuse a session they still hold rows for.
    Migration {
        version: 2,
        statements: "
        CREATE TABLE runner_tag_anchor (
            session_id  TEXT PRIMARY KEY,
            checkpoint  INTEGER NOT NULL,
            cut_mid     TEXT
        );
    ",
    },
];

/// A SHA-256 digest of a part's text as lowercase hex: the digest a runner uses when
/// the part's identity is its text alone. A runner whose host part carries more than
/// the text (tool arguments, attachment metadata) digests that instead, so a change to
/// any of it is caught.
pub fn part_digest(content: &str) -> String {
    Sha256::digest(content.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Why a tag operation was refused. A refusal wrote nothing.
#[derive(Debug)]
pub enum TagError {
    Store(StoreError),
    /// The store's high-water handle does not count tag numbers.
    TagsNotCounted,
    /// An id was empty.
    EmptyField {
        field: &'static str,
    },
    /// The store still holds per-part tag rows an earlier build assigned for this
    /// session. Numbering it again under the computed rules could change numbers the
    /// model saw without a new lineage, so the session is refused instead.
    LegacyTagRows {
        session: String,
    },
    /// No part of the current lineage shows this number.
    UnknownTag {
        session: String,
        number: u64,
    },
    /// The range is reversed or runs past the part's end.
    RangeOutOfBounds,
    /// The anchor's cut message is not in the transcript the numbering was given.
    CutMissing {
        session: String,
        cut: String,
    },
    /// One part identity appeared twice in the transcript.
    DuplicatePart {
        session: String,
        mid: String,
        part: String,
    },
    /// The checkpoint plus the counted parts does not fit a number.
    NumbersExhausted {
        session: String,
    },
    /// Numbering the transcript would pass `u64::MAX`: adding one number for each of
    /// the `counted` parts to `checkpoint` overflows. The contract's numbering refuses
    /// this rather than give two parts one number.
    NumberingOverflow {
        session: String,
        checkpoint: u64,
        counted: u64,
    },
    /// A fold or restart would move the checkpoint below the stored one.
    CheckpointBackwards {
        session: String,
        stored: u64,
        offered: u64,
    },
    /// A Setup checkpoint arrived for a session that already showed numbers counted
    /// without it.
    NumberedBeforeCheckpoint {
        session: String,
    },
}

impl fmt::Display for TagError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Store(error) => write!(f, "runner tag store: {error}"),
            Self::TagsNotCounted => write!(f, "runner_tags family is not registered"),
            Self::EmptyField { field } => write!(f, "{field} is empty"),
            Self::LegacyTagRows { session } => write!(
                f,
                "session {session} holds per-part tag rows from an earlier build; \
                 it cannot be numbered under computed tags"
            ),
            Self::UnknownTag { session, number } => {
                write!(f, "no part of session {session}'s current lineage shows §{number}§")
            }
            Self::RangeOutOfBounds => write!(f, "range is outside the part"),
            Self::CutMissing { session, cut } => {
                write!(f, "session {session}'s tag cut {cut} is not in its transcript")
            }
            Self::DuplicatePart { session, mid, part } => {
                write!(f, "part {part} of message {mid} appears twice in session {session}")
            }
            Self::NumbersExhausted { session } => {
                write!(f, "session {session} has no tag numbers left")
            }
            Self::NumberingOverflow {
                session,
                checkpoint,
                counted,
            } => write!(
                f,
                "numbering_overflow: session {session}'s tag numbering from checkpoint \
                 {checkpoint} over {counted} counted parts would pass u64::MAX"
            ),
            Self::CheckpointBackwards {
                session,
                stored,
                offered,
            } => write!(
                f,
                "session {session}'s tag checkpoint is {stored}; refusing to move it back to {offered}"
            ),
            Self::NumberedBeforeCheckpoint { session } => write!(
                f,
                "session {session} showed tag numbers before its Setup checkpoint arrived"
            ),
        }
    }
}

impl std::error::Error for TagError {}

impl From<StoreError> for TagError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

fn require(field: &'static str, value: &str) -> Result<(), TagError> {
    if value.is_empty() {
        return Err(TagError::EmptyField { field });
    }
    Ok(())
}

/// SQLite integers are signed; numbers above `i64::MAX` cannot be stored.
fn sql_number(session: &str, number: u64) -> Result<i64, TagError> {
    i64::try_from(number).map_err(|_| TagError::NumbersExhausted {
        session: session.to_owned(),
    })
}

fn stored_number(value: i64) -> u64 {
    u64::try_from(value).unwrap_or(0)
}

/// The session's stored anchor row, or `Err(())` when it still has tag rows from
/// before anchors were stored, which [`TagStore::anchor`] refuses by name.
#[allow(clippy::type_complexity)]
fn stored_anchor(
    conn: &Connection,
    session: &str,
) -> rusqlite::Result<Result<Option<(i64, Option<String>)>, ()>> {
    if legacy_rows(conn, session)? {
        return Ok(Err(()));
    }
    conn.query_row(
        "SELECT checkpoint, cut_mid FROM runner_tag_anchor WHERE session_id = ?1",
        [session],
        |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Option<String>>(1)?)),
    )
    .optional()
    .map(Ok)
}

fn legacy_rows(conn: &Connection, session: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_tag_part WHERE session_id = ?1)",
        [session],
        |row| row.get(0),
    )
}

/// Each session's tag anchor and restore bound, in a runner's shared store.
#[derive(Clone)]
pub struct TagStore {
    store: Arc<SqliteStore>,
    high_water: Arc<thalamus_high_water::HighWater>,
}

impl TagStore {
    /// Attach to a store, applying the namespace's migration chain.
    ///
    /// Refuses a store whose recorded chain is ahead of this binary, and a handle that
    /// does not count tags: exposed numbers are counted on the store's clock so that a
    /// restore of an older copy can be detected and bounded.
    pub fn from_shared(
        store: Arc<SqliteStore>,
        high_water: Arc<thalamus_high_water::HighWater>,
    ) -> Result<Self, TagError> {
        if !high_water.has_family(crate::high_water::TAGS.name) {
            return Err(TagError::TagsNotCounted);
        }
        let outcome = store.migrate(NAMESPACE, MIGRATIONS)?;
        if outcome.store_ahead() {
            return Err(TagError::Store(StoreError::Migration(format!(
                "runner tag schema version {} is ahead of this binary's chain {}",
                outcome.recorded, outcome.chain_max
            ))));
        }
        Ok(Self { store, high_water })
    }

    /// Where the session's numbering starts. A session with no stored anchor starts at
    /// the store's tag floor, which is zero unless a restore was detected: a session
    /// this restored store does not know may have exposed numbers before the restore.
    pub fn anchor(&self, session: &str) -> Result<AnchorSource, TagError> {
        require("session", session)?;
        let found = self.store.with_read(|conn| stored_anchor(conn, session))?;
        self.resolve_anchor(session, found)
    }

    /// [`Self::anchor`] read on `conn`, a connection of the same store inside the
    /// caller's transaction. A cut moves a session's lineage and its anchor in one
    /// commit, so a caller that reads the lineage too must read the anchor in the same
    /// transaction: separate reads can pair the new lineage with the old anchor. Store
    /// errors stay `rusqlite` errors so they fail the caller's transaction.
    pub fn anchor_on(
        &self,
        conn: &Connection,
        session: &str,
    ) -> rusqlite::Result<Result<AnchorSource, TagError>> {
        if let Err(error) = require("session", session) {
            return Ok(Err(error));
        }
        Ok(self.resolve_anchor(session, stored_anchor(conn, session)?))
    }

    fn resolve_anchor(
        &self,
        session: &str,
        found: Result<Option<(i64, Option<String>)>, ()>,
    ) -> Result<AnchorSource, TagError> {
        let floor = self.high_water.floor(crate::high_water::TAGS.name);
        let Ok(found) = found else {
            return Err(TagError::LegacyTagRows {
                session: session.to_owned(),
            });
        };
        Ok(match found {
            Some((checkpoint, cut)) => AnchorSource::Stored {
                checkpoint: stored_number(checkpoint),
                cut,
            },
            None => AnchorSource::Stored {
                checkpoint: floor,
                cut: None,
            },
        })
    }

    /// Move the session's cut forward to `cut` with `checkpoint`, the value
    /// [`crate::computed::Numbering::checkpoint_at`] gave for it, so every retained
    /// part keeps its number. A checkpoint below the stored one is refused: a fold
    /// only ever passes counted parts.
    pub fn fold(&self, session: &str, checkpoint: u64, cut: &str) -> Result<(), TagError> {
        require("session", session)?;
        require("cut", cut)?;
        self.set_anchor(session, checkpoint, Some(cut))
    }

    /// Start the session's numbering again from its first retained message at
    /// `checkpoint`, for a new lineage after a restore of an older store: `checkpoint`
    /// must bound every number the session may have exposed before it.
    pub fn restart(&self, session: &str, checkpoint: u64) -> Result<(), TagError> {
        require("session", session)?;
        self.set_anchor(session, checkpoint, None)?;
        self.raise_floor(session, checkpoint)?;
        Ok(())
    }

    /// Restore a surviving cut's numbering only after the caller has minted a new
    /// lineage. Reverting a later cut may lower its anchor, but never a restore floor.
    pub fn lineage_checkpoint(&self, session: &str, checkpoint: u64) -> Result<(), TagError> {
        require("session", session)?;
        let checkpoint = checkpoint.max(self.high_water.floor(crate::high_water::TAGS.name));
        let value = sql_number(session, checkpoint)?;
        self.store.with_conn_fenced(|tx| {
            tx.execute("INSERT INTO runner_tag_anchor(session_id,checkpoint,cut_mid) VALUES (?1,?2,NULL) ON CONFLICT(session_id) DO UPDATE SET checkpoint=excluded.checkpoint,cut_mid=NULL", params![session,value])?;
            Ok(())
        })?;
        Ok(())
    }

    /// Anchor a session that has no anchor yet at a compaction provider's Setup
    /// checkpoint: numbering starts after `checkpoint` at `cut`, or at the session's
    /// first message when `cut` is `None`. Answers whether it wrote the anchor.
    ///
    /// A session that already has an anchor keeps it: a provider sends the same
    /// checkpoint on every Setup, and an anchor a restore wrote ([`Self::restart`])
    /// already starts above every number the session may have shown, the provider's
    /// checkpoint included. A session that exposed numbers without an anchor is
    /// refused, since anchoring it now would change numbers the model saw. The
    /// checkpoint is raised to the store's tag floor, which bounds every number shown
    /// before a detected restore.
    pub fn setup_checkpoint(
        &self,
        session: &str,
        checkpoint: u64,
        cut: Option<&str>,
    ) -> Result<bool, TagError> {
        require("session", session)?;
        if let Some(cut) = cut {
            require("cut", cut)?;
        }
        let floor = self.high_water.floor(crate::high_water::TAGS.name);
        let checkpoint = checkpoint.max(floor);
        let value = sql_number(session, checkpoint)?;
        let mut refused = None;
        let outcome = self.store.with_conn_fenced(|tx| {
            if legacy_rows(tx, session)? {
                refused = Some(TagError::LegacyTagRows {
                    session: session.to_owned(),
                });
                return Err(rusqlite::Error::InvalidQuery);
            }
            let anchored: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM runner_tag_anchor WHERE session_id = ?1)",
                [session],
                |row| row.get(0),
            )?;
            if anchored {
                return Ok(false);
            }
            let exposed: Option<i64> = tx
                .query_row(
                    "SELECT high_water FROM runner_tag_session WHERE session_id = ?1",
                    [session],
                    |row| row.get(0),
                )
                .optional()?;
            if exposed.is_some_and(|exposed| stored_number(exposed) > floor) {
                refused = Some(TagError::NumberedBeforeCheckpoint {
                    session: session.to_owned(),
                });
                return Err(rusqlite::Error::InvalidQuery);
            }
            tx.execute(
                "INSERT INTO runner_tag_anchor (session_id, checkpoint, cut_mid) VALUES (?1, ?2, ?3)",
                params![session, value, cut],
            )?;
            Ok(true)
        });
        if let Some(error) = refused {
            return Err(error);
        }
        Ok(outcome?)
    }

    fn set_anchor(
        &self,
        session: &str,
        checkpoint: u64,
        cut: Option<&str>,
    ) -> Result<(), TagError> {
        let AnchorSource::Stored {
            checkpoint: stored, ..
        } = self.anchor(session)?;
        if checkpoint < stored {
            return Err(TagError::CheckpointBackwards {
                session: session.to_owned(),
                stored,
                offered: checkpoint,
            });
        }
        let value = sql_number(session, checkpoint)?;
        self.store.with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO runner_tag_anchor (session_id, checkpoint, cut_mid) VALUES (?1, ?2, ?3) \
                 ON CONFLICT(session_id) DO UPDATE SET checkpoint = excluded.checkpoint, \
                 cut_mid = excluded.cut_mid",
                params![session, value, cut],
            )?;
            Ok(())
        })?;
        Ok(())
    }

    /// Record that the session may now expose numbers up to `highest`, before any of
    /// them is exposed. Only a raise writes, and it counts the raise on the store's
    /// clock in the same transaction, so a later restore of an older copy knows the
    /// session may have shown numbers this high. Answers the stored bound.
    pub fn expose(&self, session: &str, highest: u64) -> Result<u64, TagError> {
        require("session", session)?;
        if highest <= self.exposed(session)? {
            return self.exposed(session);
        }
        let mut refused = None;
        let outcome =
            self.store
                .with_conn_fenced(|tx| match self.expose_in(tx, session, highest) {
                    Ok(Ok(bound)) => Ok(bound),
                    Ok(Err(error)) => {
                        refused = Some(error);
                        Err(rusqlite::Error::InvalidQuery)
                    }
                    Err(error) => Err(error),
                });
        if let Some(error) = refused {
            return Err(error);
        }
        Ok(outcome?)
    }

    /// [`Self::expose`] inside a caller's fenced transaction on the same store.
    pub fn expose_in(
        &self,
        tx: &Connection,
        session: &str,
        highest: u64,
    ) -> rusqlite::Result<Result<u64, TagError>> {
        let value = match sql_number(session, highest) {
            Ok(value) => value,
            Err(error) => return Ok(Err(error)),
        };
        let floor = self.high_water.floor(crate::high_water::TAGS.name);
        tx.execute(
            "INSERT OR IGNORE INTO runner_tag_session (session_id, high_water, next_ordinal) \
             VALUES (?1, ?2, 1)",
            params![session, i64::try_from(floor).unwrap_or(i64::MAX)],
        )?;
        let stored: i64 = tx.query_row(
            "SELECT high_water FROM runner_tag_session WHERE session_id = ?1",
            [session],
            |row| row.get(0),
        )?;
        if value <= stored {
            return Ok(Ok(stored_number(stored)));
        }
        if let Err(error) = self.high_water.admit(
            tx,
            crate::high_water::TAGS.name,
            stored_number(value) - stored_number(stored),
        ) {
            return Err(rusqlite::Error::ToSqlConversionFailure(Box::new(error)));
        }
        tx.execute(
            "UPDATE runner_tag_session SET high_water = ?2 WHERE session_id = ?1",
            params![session, value],
        )?;
        Ok(Ok(stored_number(value)))
    }

    /// The highest number the session may have exposed, or the store's floor for a
    /// session with none recorded.
    pub fn exposed(&self, session: &str) -> Result<u64, TagError> {
        let high: Option<i64> = self.store.with_read(|conn| {
            conn.query_row(
                "SELECT high_water FROM runner_tag_session WHERE session_id = ?1",
                params![session],
                |row| row.get(0),
            )
            .optional()
        })?;
        Ok(high.map_or_else(
            || self.high_water.floor(crate::high_water::TAGS.name),
            stored_number,
        ))
    }

    /// Raise the session's exposed bound to at least `floor`, a bound the caller
    /// proved from evidence outside this store (a restore sidecar, a session record).
    /// Not counted on the clock: the caller's evidence already bounds it.
    pub fn raise_floor(&self, session: &str, floor: u64) -> Result<u64, TagError> {
        require("session", session)?;
        let floor = sql_number(session, floor)?;
        let high: i64 = self.store.with_conn_fenced(|tx| {
            tx.execute(
                "INSERT OR IGNORE INTO runner_tag_session (session_id, high_water, next_ordinal) \
                  VALUES (?1, ?2, 1)",
                params![
                    session,
                    i64::try_from(self.high_water.floor(crate::high_water::TAGS.name))
                        .unwrap_or(i64::MAX)
                ],
            )?;
            tx.execute(
                "UPDATE runner_tag_session SET high_water=MAX(high_water, ?2) WHERE session_id=?1",
                params![session, floor],
            )?;
            tx.query_row(
                "SELECT high_water FROM runner_tag_session WHERE session_id=?1",
                params![session],
                |row| row.get(0),
            )
        })?;
        Ok(stored_number(high))
    }

    /// Forget the session's anchor and any per-part rows an earlier build left, for a
    /// session whose content is erased. The exposed bound stays, so a later lineage of
    /// the same session starts above every number it showed.
    pub fn erase_session(&self, session: &str) -> Result<(), TagError> {
        self.store.with_conn_fenced(|tx| {
            for table in ["runner_tag_part", "runner_tag_message", "runner_tag_anchor"] {
                tx.execute(
                    &format!("DELETE FROM {table} WHERE session_id=?1"),
                    params![session],
                )?;
            }
            Ok(())
        })?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "tag_state/tests.rs"]
mod tests;
