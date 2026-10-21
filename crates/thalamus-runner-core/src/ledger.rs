//! The durable tag ledger.
//!
//! Every part a runner sends gets one number, assigned at the runner's first ingest of
//! that part and kept forever after. The ledger holds three tables in the runner's
//! leased store:
//!
//! - one row per session with the highest number it has ever handed out, so a number
//!   is never reused after a restart, a reset (a new lineage in the same session) or a
//!   fork, even if every part using it were gone;
//! - one row per message with its lineage and its position in the session, which
//!   decides what a fork keeps;
//! - one row per part with its tag, kind, digest and exact text.
//!
//! A part's assignment never changes. Offering the same part again with the same
//! digest answers the tag it already has; offering it with anything else is a typed
//! refusal, never a new number, because consumers address the part by that number.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use cortexkit_store::{Migration, SqliteStore, StoreError};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::kind::PartKind;
use crate::tag::Tag;

/// The migration namespace for runner tags.
///
/// cortexkit-store records a migration version per namespace. Giving the ledger its own
/// namespace lets it share a store with a runner's other tables while a binary that
/// predates the ledger still opens that store: such a binary ignores namespaces it does
/// not know, but refuses a store where a namespace it does know is recorded above its
/// own highest migration, which is what adding these tables to an existing namespace
/// would cause.
pub const NAMESPACE: &str = "runner_tags";

pub const MIGRATIONS: &[Migration] = &[Migration {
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
}];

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

/// One part as the runner first ingests it.
#[derive(Debug, Clone, Copy)]
pub struct NewPart<'a> {
    /// The host's message id.
    pub mid: &'a str,
    /// The part's index within the message.
    pub part: u32,
    pub kind: &'a PartKind,
    /// The runner's digest of the part, such as [`part_digest`] of its text.
    pub digest: &'a str,
    /// The part's exact text, kept so [`TagLedger::resolve`] returns these bytes.
    pub content: &'a str,
}

/// The ledger's record of one tagged part.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TagRow {
    pub mid: String,
    pub part: u32,
    pub tag: Tag,
    pub kind: PartKind,
    pub digest: String,
}

impl TagRow {
    /// This row reduced to the `{part, tag}` form a compaction notification's side
    /// table carries for each part.
    pub fn wire(&self) -> WireTagRow {
        WireTagRow {
            part: self.part,
            tag: self.tag,
        }
    }
}

/// One side-table row of a compaction notification: a part index and its tag. The
/// notification already groups parts under their message, so the row names no
/// message, and the part's kind and digest stay in the runner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WireTagRow {
    pub part: u32,
    pub tag: Tag,
}

/// A resolved tag: the part's stored text, or the requested character range of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolved {
    pub row: TagRow,
    pub lineage: String,
    /// The exact stored bytes, or the slice the range named.
    pub text: String,
    /// The range that was asked for, in Unicode scalar values; `None` for the whole.
    pub range: Option<Range<usize>>,
    /// The whole part's length in Unicode scalar values.
    pub len_chars: usize,
}

/// The result of [`TagLedger::fork`]: the child's starting high-water mark, how many
/// parts it kept from the parent, and whether this call created it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ForkOutcome {
    /// The child's highest number: the parent's at the time of the fork.
    pub high_water: u64,
    /// Parts the child kept from the parent, with their tags.
    pub inherited_parts: u64,
    /// False when the child already existed as this same fork (a retry).
    pub created: bool,
}

/// Why the ledger refused an operation. A refusal wrote nothing.
#[derive(Debug)]
pub enum TagError {
    Store(StoreError),
    /// The ledger must share the checked store's tag reservation before allocating.
    TagsNotCounted,
    /// An id was empty.
    EmptyField {
        field: &'static str,
    },
    /// The part already has a tag and was offered with a different digest. The part
    /// keeps its tag; a changed part is a new part, not a retag.
    DigestChanged {
        mid: String,
        part: u32,
        tag: Tag,
        recorded: String,
        offered: String,
    },
    /// The part already has a tag and was offered as a different kind.
    KindChanged {
        mid: String,
        part: u32,
        tag: Tag,
        recorded: PartKind,
        offered: PartKind,
    },
    /// The part already has a tag and was offered with the same digest but different
    /// text: the digest no longer describes the bytes `resolve` would return.
    ContentChanged {
        mid: String,
        part: u32,
        tag: Tag,
    },
    /// The message is recorded under a different lineage of the session.
    LineageChanged {
        mid: String,
        recorded: String,
        offered: String,
    },
    UnknownSession {
        session: String,
    },
    UnknownMessage {
        session: String,
        mid: String,
    },
    UnknownTag {
        session: String,
        tag: Tag,
    },
    /// The range is reversed or runs past the part's end.
    RangeOutOfBounds {
        tag: Tag,
        range: Range<usize>,
        len_chars: usize,
    },
    /// The child session already exists and is not this same fork.
    ForkTargetExists {
        child: String,
    },
    ForkIntoSelf {
        session: String,
    },
    /// The session has handed out every number the store can hold.
    NumbersExhausted {
        session: String,
    },
}

impl fmt::Display for TagError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Store(error) => write!(f, "runner tag store: {error}"),
            Self::TagsNotCounted => write!(f, "runner_tags family is not registered"),
            Self::EmptyField { field } => write!(f, "{field} is empty"),
            Self::DigestChanged {
                mid,
                part,
                tag,
                recorded,
                offered,
            } => write!(
                f,
                "part {part} of message {mid} is tagged {tag} with digest {recorded}; \
                 offered digest {offered}"
            ),
            Self::KindChanged {
                mid,
                part,
                tag,
                recorded,
                offered,
            } => write!(
                f,
                "part {part} of message {mid} is tagged {tag} as {recorded}; offered as {offered}"
            ),
            Self::ContentChanged { mid, part, tag } => write!(
                f,
                "part {part} of message {mid} is tagged {tag}; same digest offered with different text"
            ),
            Self::LineageChanged {
                mid,
                recorded,
                offered,
            } => write!(
                f,
                "message {mid} is recorded in lineage {recorded}; offered in {offered}"
            ),
            Self::UnknownSession { session } => write!(f, "no tags recorded for session {session}"),
            Self::UnknownMessage { session, mid } => {
                write!(f, "message {mid} is not recorded in session {session}")
            }
            Self::UnknownTag { session, tag } => {
                write!(f, "tag {tag} is not assigned in session {session}")
            }
            Self::RangeOutOfBounds {
                tag,
                range,
                len_chars,
            } => write!(
                f,
                "range {}..{} is outside {tag}, which is {len_chars} characters long",
                range.start, range.end
            ),
            Self::ForkTargetExists { child } => {
                write!(f, "session {child} already exists and is not this fork")
            }
            Self::ForkIntoSelf { session } => write!(f, "session {session} cannot fork into itself"),
            Self::NumbersExhausted { session } => {
                write!(f, "session {session} has no tag numbers left")
            }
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

/// A stored value this build cannot read, reported as a decode failure of its column.
fn corrupt(column: usize, what: &str, value: &str) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(
        column,
        rusqlite::types::Type::Text,
        Box::new(std::io::Error::other(format!("stored {what} {value:?}"))),
    )
}

/// SQLite integers are signed; tag numbers and ordinals are stored as positive i64.
fn stored_tag(column: usize, number: i64) -> rusqlite::Result<Tag> {
    u64::try_from(number)
        .ok()
        .and_then(|number| Tag::new(number).ok())
        .ok_or_else(|| corrupt(column, "tag", &number.to_string()))
}

fn stored_kind(column: usize, text: String) -> rusqlite::Result<PartKind> {
    PartKind::new(text.clone()).map_err(|_| corrupt(column, "kind", &text))
}

/// A recorded part, read for the idempotency comparison.
struct RecordedPart {
    tag: Tag,
    kind: PartKind,
    digest: String,
    content: String,
}

/// The first way an offered part differs from its recorded assignment, if any.
fn changed(recorded: &RecordedPart, part: &NewPart<'_>) -> Option<TagError> {
    if recorded.digest != part.digest {
        return Some(TagError::DigestChanged {
            mid: part.mid.to_string(),
            part: part.part,
            tag: recorded.tag,
            recorded: recorded.digest.clone(),
            offered: part.digest.to_string(),
        });
    }
    if &recorded.kind != part.kind {
        return Some(TagError::KindChanged {
            mid: part.mid.to_string(),
            part: part.part,
            tag: recorded.tag,
            recorded: recorded.kind.clone(),
            offered: part.kind.clone(),
        });
    }
    if recorded.content != part.content {
        return Some(TagError::ContentChanged {
            mid: part.mid.to_string(),
            part: part.part,
            tag: recorded.tag,
        });
    }
    None
}

/// The byte span of a range given in Unicode scalar values, or `None` when the range
/// is reversed or runs past the end.
fn byte_span(text: &str, range: &Range<usize>) -> Option<Range<usize>> {
    if range.start > range.end {
        return None;
    }
    let mut boundaries = text
        .char_indices()
        .map(|(offset, _)| offset)
        .chain(std::iter::once(text.len()));
    let start = boundaries.nth(range.start)?;
    let end = if range.end == range.start {
        start
    } else {
        boundaries.nth(range.end - range.start - 1)?
    };
    Some(start..end)
}

const ROW_COLUMNS: &str = "p.mid, p.part, p.tag, p.kind, p.digest";

fn read_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<TagRow> {
    Ok(TagRow {
        mid: row.get(0)?,
        part: row.get(1)?,
        tag: stored_tag(2, row.get(2)?)?,
        kind: stored_kind(3, row.get(3)?)?,
        digest: row.get(4)?,
    })
}

/// The tag ledger over a runner's shared store.
#[derive(Clone)]
pub struct TagLedger {
    store: Arc<SqliteStore>,
    high_water: Arc<thalamus_high_water::HighWater>,
    #[cfg(test)]
    read_queries: Arc<std::sync::atomic::AtomicUsize>,
}

impl TagLedger {
    /// Attach the ledger to a store, applying its migration chain.
    ///
    /// Refuses a store whose recorded chain is ahead of this binary: a newer layout
    /// could track numbers in a way this build would not honour, and handing out a
    /// number twice would give two parts one address.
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
        Ok(Self {
            store,
            high_water,
            #[cfg(test)]
            read_queries: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        })
    }

    /// The tag of one part, assigning the session's next number on its first ingest.
    ///
    /// Idempotent: the same part offered again with the same digest, kind, text and
    /// lineage answers its existing tag. A different digest, kind or text for an
    /// assigned part, or a different lineage for a recorded message, is refused and
    /// nothing changes.
    pub fn assign(&self, session: &str, lineage: &str, part: NewPart<'_>) -> Result<Tag, TagError> {
        require("session", session)?;
        require("lineage", lineage)?;
        require("mid", part.mid)?;
        require("digest", part.digest)?;
        self.store
            .with_conn_fenced(|conn| self.assign_on(conn, session, lineage, part, false, false))?
    }

    /// Assign inside the source ledger's existing fenced transaction on the same
    /// leased store. A retained MID may keep an identical existing part across a
    /// lineage change; new parts cannot be added to that old message.
    pub fn assign_in_transaction(
        &self,
        conn: &Connection,
        session: &str,
        lineage: &str,
        part: NewPart<'_>,
        existing_only: bool,
    ) -> Result<Tag, TagError> {
        require("session", session)?;
        require("lineage", lineage)?;
        require("mid", part.mid)?;
        require("digest", part.digest)?;
        self.assign_on(conn, session, lineage, part, true, existing_only)
            .map_err(|e| TagError::Store(StoreError::Backend(e.to_string())))?
    }
    fn assign_on(
        &self,
        tx: &Connection,
        session: &str,
        lineage: &str,
        part: NewPart<'_>,
        retained: bool,
        existing_only: bool,
    ) -> rusqlite::Result<Result<Tag, TagError>> {
        let message: Option<String> = tx
            .query_row(
                "SELECT lineage FROM runner_tag_message WHERE session_id = ?1 AND mid = ?2",
                params![session, part.mid],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(recorded_lineage) = &message {
            if recorded_lineage != lineage && !retained {
                return Ok(Err(TagError::LineageChanged {
                    mid: part.mid.to_string(),
                    recorded: recorded_lineage.clone(),
                    offered: lineage.to_string(),
                }));
            }
        }
        let recorded_part = tx
            .query_row(
                "SELECT tag, kind, digest, content FROM runner_tag_part \
                     WHERE session_id = ?1 AND mid = ?2 AND part = ?3",
                params![session, part.mid, part.part],
                |row| {
                    Ok(RecordedPart {
                        tag: stored_tag(0, row.get(0)?)?,
                        kind: stored_kind(1, row.get(1)?)?,
                        digest: row.get(2)?,
                        content: row.get(3)?,
                    })
                },
            )
            .optional()?;
        if let Some(recorded) = recorded_part {
            return Ok(match changed(&recorded, &part) {
                Some(refusal) => Err(refusal),
                None => Ok(recorded.tag),
            });
        }
        if existing_only {
            return Ok(Err(TagError::UnknownMessage {
                session: session.into(),
                mid: part.mid.into(),
            }));
        }
        if let Some(recorded_lineage) = &message {
            if recorded_lineage != lineage {
                return Ok(Err(TagError::LineageChanged {
                    mid: part.mid.into(),
                    recorded: recorded_lineage.clone(),
                    offered: lineage.into(),
                }));
            }
        }
        tx.execute(
            "INSERT OR IGNORE INTO runner_tag_session (session_id, high_water, next_ordinal) \
                  VALUES (?1, ?2, 1)",
            params![session, self.high_water.floor(crate::high_water::TAGS.name)],
        )?;
        let (high_water, next_ordinal): (i64, i64) = tx.query_row(
            "SELECT high_water, next_ordinal FROM runner_tag_session WHERE session_id = ?1",
            params![session],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        if message.is_none() {
            tx.execute(
                "INSERT INTO runner_tag_message (session_id, mid, ordinal, lineage) \
                     VALUES (?1, ?2, ?3, ?4)",
                params![session, part.mid, next_ordinal, lineage],
            )?;
            tx.execute(
                "UPDATE runner_tag_session SET next_ordinal = ?2 WHERE session_id = ?1",
                params![session, next_ordinal + 1],
            )?;
        }
        let Some(number) = high_water.checked_add(1) else {
            return Ok(Err(TagError::NumbersExhausted {
                session: session.to_string(),
            }));
        };
        self.high_water
            .admit(tx, crate::high_water::TAGS.name, 1)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        tx.execute(
            "INSERT INTO runner_tag_part (session_id, mid, part, tag, kind, digest, content) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                session,
                part.mid,
                part.part,
                number,
                part.kind.as_str(),
                part.digest,
                part.content
            ],
        )?;
        tx.execute(
            "UPDATE runner_tag_session SET high_water = ?2 WHERE session_id = ?1",
            params![session, number],
        )?;
        stored_tag(0, number).map(Ok)
    }

    /// Create `child` as a fork of `parent` that keeps the parent's messages up to and
    /// including `through_mid`, each part with the tag it has in the parent.
    ///
    /// The child continues from the parent's highest number, including numbers the
    /// parent handed out after `through_mid`, so no number the parent used can come
    /// back in the child. Retrying the same fork answers its existing outcome; any
    /// other existing child session is refused.
    pub fn fork(
        &self,
        child: &str,
        parent: &str,
        through_mid: &str,
    ) -> Result<ForkOutcome, TagError> {
        require("child", child)?;
        require("parent", parent)?;
        require("through_mid", through_mid)?;
        if child == parent {
            return Err(TagError::ForkIntoSelf {
                session: child.to_string(),
            });
        }
        let outcome = self.store.with_conn_fenced(|tx| {
            let parent_high: Option<i64> = tx
                .query_row(
                    "SELECT high_water FROM runner_tag_session WHERE session_id = ?1",
                    params![parent],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(parent_high) = parent_high else {
                return Ok(Err(TagError::UnknownSession {
                    session: parent.to_string(),
                }));
            };
            let through: Option<i64> = tx
                .query_row(
                    "SELECT ordinal FROM runner_tag_message WHERE session_id = ?1 AND mid = ?2",
                    params![parent, through_mid],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(through) = through else {
                return Ok(Err(TagError::UnknownMessage {
                    session: parent.to_string(),
                    mid: through_mid.to_string(),
                }));
            };
            let existing: Option<(i64, Option<String>, Option<String>)> = tx
                .query_row(
                    "SELECT high_water, fork_parent, fork_through_mid FROM runner_tag_session \
                     WHERE session_id = ?1",
                    params![child],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?;
            if let Some((high_water, fork_parent, fork_through)) = existing {
                if fork_parent.as_deref() != Some(parent)
                    || fork_through.as_deref() != Some(through_mid)
                {
                    return Ok(Err(TagError::ForkTargetExists {
                        child: child.to_string(),
                    }));
                }
                return Ok(Ok(ForkOutcome {
                    high_water: high_water as u64,
                    inherited_parts: inherited_parts(tx, child, through)?,
                    created: false,
                }));
            }
            tx.execute(
                "INSERT INTO runner_tag_session \
                     (session_id, high_water, next_ordinal, fork_parent, fork_through_mid) \
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![child, parent_high, through + 1, parent, through_mid],
            )?;
            tx.execute(
                "INSERT INTO runner_tag_message (session_id, mid, ordinal, lineage) \
                 SELECT ?1, mid, ordinal, lineage FROM runner_tag_message \
                 WHERE session_id = ?2 AND ordinal <= ?3",
                params![child, parent, through],
            )?;
            tx.execute(
                "INSERT INTO runner_tag_part (session_id, mid, part, tag, kind, digest, content) \
                 SELECT ?1, p.mid, p.part, p.tag, p.kind, p.digest, p.content \
                 FROM runner_tag_part p JOIN runner_tag_message m \
                   ON m.session_id = p.session_id AND m.mid = p.mid \
                 WHERE p.session_id = ?2 AND m.ordinal <= ?3",
                params![child, parent, through],
            )?;
            let high_water: i64 = tx.query_row(
                "SELECT high_water FROM runner_tag_session WHERE session_id = ?1",
                params![child],
                |row| row.get(0),
            )?;
            Ok(Ok(ForkOutcome {
                high_water: high_water as u64,
                inherited_parts: inherited_parts(tx, child, through)?,
                created: true,
            }))
        })?;
        outcome
    }

    /// The exact stored text of a tagged part, or the characters `range` names (by
    /// Unicode scalar index, end exclusive), with its kind and digest.
    pub fn resolve(
        &self,
        session: &str,
        tag: Tag,
        range: Option<Range<usize>>,
    ) -> Result<Resolved, TagError> {
        let found = self.store.with_read(|conn| {
            conn.query_row(
                &format!(
                    "SELECT {ROW_COLUMNS}, p.content, m.lineage \
                     FROM runner_tag_part p JOIN runner_tag_message m \
                       ON m.session_id = p.session_id AND m.mid = p.mid \
                     WHERE p.session_id = ?1 AND p.tag = ?2"
                ),
                params![session, tag.number() as i64],
                |row| {
                    Ok((
                        read_row(row)?,
                        row.get::<_, String>(5)?,
                        row.get::<_, String>(6)?,
                    ))
                },
            )
            .optional()
        })?;
        let Some((row, content, lineage)) = found else {
            return Err(TagError::UnknownTag {
                session: session.to_string(),
                tag,
            });
        };
        let len_chars = content.chars().count();
        let text = match &range {
            None => content,
            Some(range) => match byte_span(&content, range) {
                Some(span) => content[span].to_string(),
                None => {
                    return Err(TagError::RangeOutOfBounds {
                        tag,
                        range: range.clone(),
                        len_chars,
                    })
                }
            },
        };
        Ok(Resolved {
            row,
            lineage,
            text,
            range,
            len_chars,
        })
    }

    /// The ledger rows of one message, in part order. [`TagRow::wire`] reduces each
    /// row to the `{part, tag}` form a notification's side table carries.
    pub fn message_rows(&self, session: &str, mid: &str) -> Result<Vec<TagRow>, TagError> {
        #[cfg(test)]
        self.read_queries
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(self.store.with_read(|conn| {
            let mut statement = conn.prepare(&format!(
                "SELECT {ROW_COLUMNS} FROM runner_tag_part p \
                 WHERE p.session_id = ?1 AND p.mid = ?2 ORDER BY p.part"
            ))?;
            let rows = statement.query_map(params![session, mid], read_row)?;
            rows.collect()
        })?)
    }

    /// One indexed query for a batch of host ids, independent of SQLite's
    /// parameter limit. Rendering reads only the tag projection, not host content.
    pub fn message_tags(
        &self,
        session: &str,
        mids: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<std::collections::HashMap<String, Vec<(u32, Tag)>>, TagError> {
        let mids: Vec<String> = mids
            .into_iter()
            .map(|mid| mid.as_ref().to_owned())
            .collect();
        if mids.is_empty() {
            return Ok(Default::default());
        }
        self.read_tags(
            session,
            Some(&serde_json::to_string(&mids).expect("message ids are JSON strings")),
        )
    }

    /// Read assignments only from the requested lineage. A replacement cannot lend
    /// an old part's tag to a new transcript that reuses its message ID and index.
    pub fn lineage_tags(
        &self,
        session: &str,
        lineage: &str,
        mids: Option<&[String]>,
    ) -> Result<std::collections::HashMap<String, Vec<(u32, Tag)>>, TagError> {
        if mids.is_some_and(<[String]>::is_empty) {
            return Ok(Default::default());
        }
        #[cfg(test)]
        self.read_queries
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mids = mids.map(|mids| serde_json::to_string(mids).expect("message ids are strings"));
        Ok(self.store.with_read(|conn| {
            let mut query = conn.prepare_cached(
                "SELECT p.mid,p.part,p.tag FROM runner_tag_part p JOIN runner_tag_message m
                 ON p.session_id=m.session_id AND p.mid=m.mid
                 WHERE p.session_id=?1 AND m.lineage=?2
                 AND (?3 IS NULL OR p.mid IN (SELECT value FROM json_each(?3))) ORDER BY p.mid,p.part",
            )?;
            let mut rows = query.query(params![session, lineage, mids])?;
            let mut tags: std::collections::HashMap<String, Vec<(u32, Tag)>> = Default::default();
            while let Some(row) = rows.next()? {
                tags.entry(row.get(0)?).or_default().push((row.get(1)?, stored_tag(2, row.get(2)?)?));
            }
            Ok(tags)
        })?)
    }

    /// Fetch complete tag rows for this message, restricted to its requested lineage.
    pub fn lineage_rows(
        &self,
        session: &str,
        lineage: &str,
        mid: &str,
    ) -> Result<Vec<TagRow>, TagError> {
        Ok(self.store.with_read(|conn| {
            let mut query = conn.prepare(&format!(
                "SELECT {ROW_COLUMNS} FROM runner_tag_part p JOIN runner_tag_message m
                 ON p.session_id=m.session_id AND p.mid=m.mid
                 WHERE p.session_id=?1 AND m.lineage=?2 AND p.mid=?3 ORDER BY p.part"
            ))?;
            let rows = query.query_map(params![session, lineage, mid], read_row)?;
            rows.collect()
        })?)
    }
    /// A full rebuild streams the session's rows directly; constructing a large
    /// SQL IN set would add a second index traversal for every historical message.
    pub fn all_message_tags(
        &self,
        session: &str,
    ) -> Result<std::collections::HashMap<String, Vec<(u32, Tag)>>, TagError> {
        self.read_tags(session, None)
    }
    fn read_tags(
        &self,
        session: &str,
        mids: Option<&str>,
    ) -> Result<std::collections::HashMap<String, Vec<(u32, Tag)>>, TagError> {
        #[cfg(test)]
        self.read_queries
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(self.store.with_read(|conn| {
            let sql=if mids.is_some() {"SELECT mid,part,tag FROM runner_tag_part WHERE session_id=?1 AND mid IN (SELECT value FROM json_each(?2))"} else {"SELECT mid,part,tag FROM runner_tag_part WHERE session_id=?1"};
            let mut query=conn.prepare_cached(sql)?;
            let mut rows=if let Some(mids)=mids {query.query(params![session,mids])?} else {query.query([session])?};
            let mut tags:std::collections::HashMap<String,Vec<(u32,Tag)>>=Default::default();
            while let Some(row)=rows.next()? {tags.entry(row.get(0)?).or_default().push((row.get(1)?,stored_tag(2,row.get(2)?)?));}
            for parts in tags.values_mut() {parts.sort_unstable_by_key(|row|row.0);}Ok(tags)
        })?)
    }

    #[cfg(test)]
    pub(crate) fn take_read_queries(&self) -> usize {
        self.read_queries
            .swap(0, std::sync::atomic::Ordering::Relaxed)
    }

    /// Move a session to a new lineage. Messages in `keep` were byte-identical in both
    /// lineages, so they and their parts keep their tags under the new lineage; every
    /// other message of the old lineage is forgotten with its parts and stored text.
    /// The session's high-water mark is untouched, so no forgotten number comes back.
    pub fn reset_lineage(
        &self,
        session: &str,
        old_lineage: &str,
        new_lineage: &str,
        keep: &[String],
    ) -> Result<(), TagError> {
        require("session", session)?;
        require("lineage", new_lineage)?;
        self.store.with_conn_fenced(|tx| {
            Self::reset_lineage_in(tx, session, old_lineage, new_lineage, keep)
        })?;
        Ok(())
    }

    /// The transaction-aware reset used when replacement history and retained part
    /// identities must become visible together. Call inside `with_conn_fenced` so
    /// the reset commits or rolls back with the replacement history.
    pub fn reset_lineage_in(
        tx: &Connection,
        session: &str,
        old_lineage: &str,
        new_lineage: &str,
        keep: &[String],
    ) -> rusqlite::Result<()> {
        let keep = serde_json::to_string(keep).expect("message ids are JSON strings");
        tx.execute(
            "DELETE FROM runner_tag_part WHERE session_id=?1 AND mid IN \
                 (SELECT mid FROM runner_tag_message WHERE session_id=?1 AND lineage=?2 \
                  AND mid NOT IN (SELECT value FROM json_each(?3)))",
            params![session, old_lineage, keep],
        )?;
        tx.execute(
            "DELETE FROM runner_tag_message WHERE session_id=?1 AND lineage=?2 \
                 AND mid NOT IN (SELECT value FROM json_each(?3))",
            params![session, old_lineage, keep],
        )?;
        tx.execute(
            "UPDATE runner_tag_message SET lineage=?3 WHERE session_id=?1 AND lineage=?2",
            params![session, old_lineage, new_lineage],
        )?;
        Ok(())
    }

    /// A whole-store restore retains byte-identical parts. Move their ownership to
    /// the fresh history line without changing addresses the model already saw.
    pub fn retain_after_restore(
        &self,
        session: &str,
        lineage: &str,
        floor: u64,
    ) -> Result<(), TagError> {
        self.raise_floor(session, floor)?;
        self.store.with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE runner_tag_message SET lineage=?2 WHERE session_id=?1",
                params![session, lineage],
            )?;
            Ok(())
        })?;
        Ok(())
    }

    /// Raise the session's high-water mark to at least `floor`, so the next number it
    /// hands out is above every number it may have used before its records were lost.
    pub fn raise_floor(&self, session: &str, floor: u64) -> Result<u64, TagError> {
        require("session", session)?;
        let floor = i64::try_from(floor).map_err(|_| TagError::NumbersExhausted {
            session: session.to_string(),
        })?;
        let high: i64 = self.store.with_conn_fenced(|tx| {
            tx.execute(
                "INSERT OR IGNORE INTO runner_tag_session (session_id, high_water, next_ordinal) \
                  VALUES (?1, ?2, 1)",
                params![session, self.high_water.floor(crate::high_water::TAGS.name)],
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
        Ok(high as u64)
    }

    /// Forget every tagged part of a session with its stored text, for a session whose
    /// content is erased at retention expiry. The high-water mark stays, so a later
    /// lineage of the same session never hands out a number used before.
    pub fn erase_session(&self, session: &str) -> Result<(), TagError> {
        self.store.with_conn_fenced(|tx| {
            for table in ["runner_tag_part", "runner_tag_message"] {
                tx.execute(
                    &format!("DELETE FROM {table} WHERE session_id=?1"),
                    params![session],
                )?;
            }
            Ok(())
        })?;
        Ok(())
    }

    /// The highest number the session has handed out, or 0 for a session with none.
    pub fn high_water(&self, session: &str) -> Result<u64, TagError> {
        let high: Option<i64> = self.store.with_read(|conn| {
            conn.query_row(
                "SELECT high_water FROM runner_tag_session WHERE session_id = ?1",
                params![session],
                |row| row.get(0),
            )
            .optional()
        })?;
        Ok(high.unwrap_or(0) as u64)
    }

    /// Recover lost tag state under a caller-proven upper bound on every number
    /// previously exposed. Existing addresses become unknown, never reassigned;
    /// the next assignment is above both the supplied floor and the stored one.
    /// Stop session reads and writes before calling. Resume under a different
    /// lineage ID without claiming ancestry, so the provider re-reads every part.
    pub fn reset_after_state_loss(&self, session: &str, floor: u64) -> Result<(), TagError> {
        require("session", session)?;
        let floor = i64::try_from(floor).map_err(|_| TagError::NumbersExhausted {
            session: session.into(),
        })?;
        self.store.with_conn_fenced(|conn| {
            conn.execute("DELETE FROM runner_tag_part WHERE session_id=?1", [session])?;
            conn.execute("DELETE FROM runner_tag_message WHERE session_id=?1", [session])?;
            conn.execute("INSERT INTO runner_tag_session(session_id,high_water,next_ordinal) VALUES (?1,?2,1) ON CONFLICT(session_id) DO UPDATE SET high_water=MAX(high_water,excluded.high_water),next_ordinal=1", params![session,floor])?;
            Ok(())
        })?;
        Ok(())
    }
}

/// Parts of `session` in messages at or before `through`: what a fork kept.
fn inherited_parts(conn: &Connection, session: &str, through: i64) -> rusqlite::Result<u64> {
    conn.query_row(
        "SELECT COUNT(*) FROM runner_tag_part p JOIN runner_tag_message m \
           ON m.session_id = p.session_id AND m.mid = p.mid \
         WHERE p.session_id = ?1 AND m.ordinal <= ?2",
        params![session, through],
        |row| row.get::<_, i64>(0),
    )
    .map(|count| count as u64)
}

#[cfg(test)]
#[path = "ledger/tests.rs"]
mod tests;
