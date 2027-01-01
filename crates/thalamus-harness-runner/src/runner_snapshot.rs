//! The history indexes, numbering and render state of a head session whose writes
//! have been paused for a move. The harness stream restores the native conversation;
//! admission on the receiver supplies its own host and plan.

pub(crate) mod display;
mod media;
mod rides;
mod rows;
mod session;
mod translation;
pub use translation::{stage_import, stage_moved_view, stage_translation, Translation};
#[cfg(test)]
mod tests;
mod validate;

use crate::move_sessions::{self, SnapshotTreatment, TABLES};
use crate::runner::store::{
    client_messages, closed_parts::carried::SealedHistory, retention::past_run_fences,
};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

const VERSION: u64 = 1;
const TRANSLATED_SEED_VERSION: u64 = 2;
// Old receivers refuse this runner-state version before importing the native data.
const LANDED_RIDES_VERSION: u64 = 3;
/// The chat has older messages in sealed parts. A receiver that doesn't know their list would
/// take the chat in without those messages, so it has to refuse.
const SEALED_HISTORY_VERSION: u64 = 4;
/// Bound the receiver's buffer for one session while its pending import is one SQLite value.
pub(crate) const MAX_MOVE_STATE: usize = 1024 * 1024 * 1024;

#[derive(Debug)]
pub enum Error {
    Refused { code: &'static str, detail: String },
    Sql(rusqlite::Error),
    Json(serde_json::Error),
}

impl Error {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Refused { code, .. } => code,
            Self::Sql(_) => "runner_state_store",
            Self::Json(_) => "invalid_runner_state",
        }
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused { code, detail } => write!(fmt, "{code}: {detail}"),
            Self::Sql(error) => error.fmt(fmt),
            Self::Json(error) => error.fmt(fmt),
        }
    }
}

impl std::error::Error for Error {}

impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sql(error)
    }
}

impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}

fn refuse(code: &'static str, detail: impl Into<String>) -> Error {
    Error::Refused {
        code,
        detail: detail.into(),
    }
}

fn invalid(detail: impl Into<String>) -> Error {
    refuse("invalid_runner_state", detail)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    version: u64,
    session_ref: String,
    session: Map<String, Value>,
    tables: BTreeMap<String, rows::Table>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source: Option<Source>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    landed_rides: Vec<rides::Record>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sealed_history: Option<SealedHistory>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Source {
    pub agent_id: String,
    pub harness: String,
    pub host_version: String,
}

pub fn snapshot_treatment(table: &str) -> Option<SnapshotTreatment> {
    TABLES
        .iter()
        .find_map(|&(name, _, _, kind)| (name == table).then_some(kind))
}

/// Read a deterministic JSON document in the caller's read transaction. The caller
/// must freeze the session and rule out in-memory work before taking the snapshot.
pub fn snapshot(tx: &Transaction<'_>, session_ref: &str) -> Result<Vec<u8>, Error> {
    snapshot_with_source(tx, session_ref, None)
}

pub fn snapshot_with_source(
    tx: &Transaction<'_>,
    session_ref: &str,
    source: Option<Source>,
) -> Result<Vec<u8>, Error> {
    snapshot_with_parts(tx, session_ref, source, None, false)
}

/// [`snapshot_with_source`] of a chat that takes its list of sealed parts along.
pub(crate) fn snapshot_with_parts(
    tx: &Transaction<'_>,
    session_ref: &str,
    source: Option<Source>,
    sealed_history: Option<SealedHistory>,
    turn_end_stamps: bool,
) -> Result<Vec<u8>, Error> {
    let raw =
        session::read(tx, session_ref)?.ok_or_else(|| refuse("session_not_found", session_ref))?;
    let record = session::traveling(&raw);
    session::check_identity(session_ref, &record)?;
    let host = record["session"].as_str().unwrap_or_default().to_owned();
    validate::idle(tx, session_ref, &raw)?;
    let mut snapshot = Snapshot {
        version: VERSION,
        session_ref: session_ref.into(),
        session: record,
        tables: BTreeMap::new(),
        source,
        landed_rides: rides::collect(tx, session_ref, &raw)?,
        sealed_history,
    };
    for table in move_sessions::tables_of(tx)? {
        match snapshot_treatment(&table) {
            Some(
                SnapshotTreatment::Keep
                | SnapshotTreatment::Entry
                | SnapshotTreatment::OutputContent,
            ) => {
                let data = rows::read(tx, session_ref, &table)?;
                if !data.rows.is_empty() {
                    snapshot.tables.insert(table, data);
                }
            }
            Some(SnapshotTreatment::Busy(reason)) => {
                if move_sessions::rows_naming(tx, &table, session_ref, &host)? != 0 {
                    return Err(refuse(reason, table));
                }
            }
            None if move_sessions::rows_naming(tx, &table, session_ref, &host)? != 0 => {
                return Err(refuse("unclassified_runner_table", table));
            }
            _ => {}
        }
    }
    display::collect(tx, &mut snapshot, turn_end_stamps)?;
    display::remove_beside_stamps(tx, &mut snapshot)?;
    media::collect(tx, &mut snapshot)?;
    snapshot.version = validate::expected_version(&snapshot)?;
    validate::document(tx, &snapshot)?;
    Ok(serde_json::to_vec(&snapshot)?)
}

fn decode(bytes: &[u8]) -> Result<Snapshot, Error> {
    #[derive(Deserialize)]
    struct Header {
        version: u64,
    }
    let header: Header = serde_json::from_slice(bytes)?;
    if !matches!(
        header.version,
        VERSION | TRANSLATED_SEED_VERSION | LANDED_RIDES_VERSION | SEALED_HISTORY_VERSION
    ) {
        return Err(refuse(
            "unknown_runner_state_version",
            header.version.to_string(),
        ));
    }
    Ok(serde_json::from_slice(bytes)?)
}

/// The list of sealed parts that the chat in `bytes` brings along.
pub(crate) fn sealed_history(bytes: &[u8]) -> Result<Option<SealedHistory>, Error> {
    #[derive(Deserialize)]
    struct Brings {
        #[serde(default)]
        sealed_history: Option<SealedHistory>,
    }
    Ok(serde_json::from_slice::<Brings>(bytes)?.sealed_history)
}

/// Only the identities of entries on the arriving applied line are needed to check
/// whether it contains a restored copy. Other lines can contain abandoned messages.
pub(crate) struct MoveIndex(BTreeMap<i64, MoveEntry>);

struct MoveEntry {
    mid: String,
    digest: String,
    native_digest: Option<String>,
}

impl MoveIndex {
    fn read(snapshot: &Snapshot) -> Result<Self, Error> {
        let lineage = snapshot.session["lineage"]
            .as_str()
            .ok_or_else(|| invalid("the cut has no applied line"))?;
        let mut index = BTreeMap::new();
        if let Some(entries) = snapshot.tables.get("harness_runner_entry") {
            let line = entries.column("lineage")?;
            let ordinal = entries.column("ordinal")?;
            let mid = entries.column("mid")?;
            let digest = entries.column("entry_digest")?;
            let native_digest = entries.column("host_semantic_digest")?;
            let origin = entries.column("origin")?;
            for row in &entries.rows {
                if row[line].text() != Some(lineage) {
                    continue;
                }
                let unreadable = || invalid("the cut has an unreadable message index");
                let at = row[ordinal].integer().ok_or_else(unreadable)?;
                let text = |at: usize| row[at].text().map(str::to_owned).ok_or_else(unreadable);
                if index
                    .insert(
                        at,
                        MoveEntry {
                            mid: text(mid)?,
                            digest: text(digest)?,
                            native_digest: (row[origin].text() == Some("host"))
                                .then(|| text(native_digest))
                                .transpose()?,
                        },
                    )
                    .is_some()
                {
                    return Err(invalid("the cut repeats a message ordinal"));
                }
            }
        }
        Ok(Self(index))
    }

    pub(crate) fn contains(&self, ordinal: i64, mid: &str, digest: &str) -> bool {
        self.0
            .get(&ordinal)
            .is_some_and(|entry| entry.mid == mid && entry.digest == digest)
    }

    pub(crate) fn contains_native(&self, mid: &str, digest: Option<&str>) -> bool {
        self.0.values().any(|entry| {
            entry.mid == mid
                && entry
                    .native_digest
                    .as_deref()
                    .is_some_and(|native| digest.is_none_or(|digest| digest == native))
        })
    }
}

pub(crate) struct MoveInspection {
    pub source: Source,
    pub newest: Option<String>,
    pub index: Option<Result<MoveIndex, Error>>,
}

/// Verify that the portable runner records belong to the requested head, and find its
/// latest indexed native entry on the current lineage (runner-only entries have no host id).
pub(crate) fn inspect_move(
    tx: &Connection,
    bytes: &[u8],
    reference: &str,
    compare_index: bool,
) -> Result<MoveInspection, Error> {
    let snapshot = decode(bytes)?;
    validate::document(tx, &snapshot)?;
    if snapshot.session_ref != reference {
        return Err(invalid("runner state belongs to another session reference"));
    }
    let newest = match snapshot.tables.get("harness_runner_entry") {
        Some(entries) => {
            let (line, origin, ordinal, mid) = (
                entries.column("lineage")?,
                entries.column("origin")?,
                entries.column("ordinal")?,
                entries.column("mid")?,
            );
            entries
                .rows
                .iter()
                .filter(|row| {
                    row[line].text() == snapshot.session["lineage"].as_str()
                        && row[origin].text() == Some("host")
                })
                .max_by_key(|row| row[ordinal].integer())
                .and_then(|row| row[mid].text().map(str::to_owned))
        }
        None => None,
    };
    let index = compare_index.then(|| MoveIndex::read(&snapshot));
    let source = snapshot.source.ok_or_else(|| {
        refuse(
            "runner_move_source_missing",
            "the cut does not name its agent and host version",
        )
    })?;
    if source.agent_id.is_empty()
        || source.host_version.is_empty()
        || snapshot.session["harness"].as_str() != Some(&source.harness)
    {
        return Err(invalid(
            "the move source has no agent, version, or matching harness",
        ));
    }
    Ok(MoveInspection {
        source,
        newest,
        index,
    })
}

/// Validate and stage the snapshot in the caller's write transaction. No session
/// record becomes visible until admission on the receiver takes the pending import.
pub fn apply(tx: &Transaction<'_>, bytes: &[u8]) -> Result<(), Error> {
    let snapshot = decode(bytes)?;
    let reference = &snapshot.session_ref;
    let (existing, pending): (bool, bool) = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_session WHERE session_ref=?1),
                EXISTS(SELECT 1 FROM harness_runner_pending_import WHERE session_ref=?1)",
        [reference],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    if existing {
        return Err(refuse("session_already_exists", reference));
    }
    if pending {
        return Err(refuse("runner_import_already_pending", reference));
    }
    validate::document(tx, &snapshot)?;
    let reference = snapshot.session_ref.clone();
    drop(snapshot);
    tx.execute(
        "INSERT INTO harness_runner_pending_import(session_ref,snapshot) VALUES (?1,?2)",
        params![reference, bytes],
    )?;
    Ok(())
}

/// Keep the local admission and native attachment, updating only portable rows
/// that differ. Display facts from the cut replace the old live receipts.
pub fn reopen(tx: &Transaction<'_>, bytes: &[u8]) -> Result<(), Error> {
    let snapshot = decode(bytes)?;
    past_run_fences(tx, || reopen_with(tx, &snapshot))
}

fn reopen_with(tx: &Transaction<'_>, snapshot: &Snapshot) -> Result<(), Error> {
    validate::document(tx, snapshot)?;
    let reference = &snapshot.session_ref;
    let record =
        session::read(tx, reference)?.ok_or_else(|| refuse("session_not_admitted", reference))?;
    if session::portable(&record) != snapshot.session {
        session::merge(tx, snapshot)?;
    }
    crate::runner::from_backup::forget_local_folders(tx, Some(reference))?;
    for (table, _, _, treatment) in move_sessions::TABLES {
        match treatment {
            SnapshotTreatment::Keep
            | SnapshotTreatment::Entry
            | SnapshotTreatment::OutputContent => {
                let current = rows::read(tx, reference, table)?;
                let incoming = snapshot.tables.get(*table);
                if incoming.map_or(current.rows.is_empty(), |data| data == &current) {
                    continue;
                }
                rows::remove(tx, reference, table)?;
                if let Some(data) = incoming {
                    rows::insert(tx, reference, table, data)?;
                }
            }
            SnapshotTreatment::Display => rows::remove(tx, reference, table)?,
            _ => {}
        }
    }
    rows::remove(tx, reference, "harness_runner_adopt")?;
    rides::restore(tx, snapshot)?;
    name_client_messages(tx, snapshot)
}

/// The staged rows are the session's now: note which of its messages a caller can still repeat.
/// Only a cut for another computer names its source.
fn name_client_messages(tx: &Transaction<'_>, snapshot: &Snapshot) -> Result<(), Error> {
    let lineage = snapshot.session["lineage"].as_str().unwrap_or_default();
    let moved_here = snapshot.source.is_some();
    client_messages::fill(tx, &snapshot.session_ref, lineage, moved_here)?;
    Ok(())
}

pub(crate) fn clear_portable(tx: &Transaction<'_>, reference: &str) -> Result<(), Error> {
    for (table, _, _, treatment) in move_sessions::TABLES {
        if matches!(
            treatment,
            SnapshotTreatment::Keep | SnapshotTreatment::Entry | SnapshotTreatment::OutputContent
        ) {
            rows::remove(tx, reference, table)?;
        }
    }
    Ok(())
}

/// Consume the pending import in the same transaction that inserts the receiver's
/// session record, after writing that record but before ingesting any history. The
/// caller must roll back admission if this returns an error.
pub fn take_pending(tx: &Transaction<'_>, session_ref: &str) -> Result<bool, Error> {
    let snapshot = {
        let mut query =
            tx.prepare("SELECT snapshot FROM harness_runner_pending_import WHERE session_ref=?1")?;
        let mut found = query.query([session_ref])?;
        let Some(row) = found.next()? else {
            return Ok(false);
        };
        let bytes = row
            .get_ref(0)?
            .as_blob()
            .map_err(|_| invalid("pending import is not a blob"))?;
        if bytes.len() > MAX_MOVE_STATE {
            return Err(invalid("pending import exceeds 1 GiB"));
        }
        decode(bytes)?
    };
    if snapshot.session_ref != session_ref {
        return Err(invalid("pending import belongs to another session"));
    }
    session::merge(tx, &snapshot)?;
    past_run_fences(tx, || {
        let mut tables = snapshot.tables.iter();
        tables.try_for_each(|(table, data)| rows::insert(tx, session_ref, table, data))
    })?;
    rides::restore(tx, &snapshot)?;
    name_client_messages(tx, &snapshot)?;
    abort(tx, session_ref)?;
    Ok(true)
}

/// The border that the chat staged for `session_ref` brings, when it left closed messages in
/// sealed files. Its first start asks before the session has a record.
pub(crate) fn pending_border(
    conn: &Connection,
    session_ref: &str,
) -> rusqlite::Result<Option<thalamus_harness_archive::SealedThrough>> {
    let table: Option<String> = conn
        .query_row(
            "SELECT json_extract(CAST(snapshot AS TEXT),'$.tables.runner_compaction_session')
             FROM harness_runner_pending_import WHERE session_ref=?1 AND length(snapshot)<=?2",
            params![session_ref, MAX_MOVE_STATE as i64],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    let Some(table) = table else {
        return Ok(None);
    };
    let border = || -> Result<_, Error> {
        let table: rows::Table = serde_json::from_str(&table)?;
        let column = table.column("views")?;
        for views in table.rows.iter().filter_map(|row| row.get(column)?.text()) {
            let views: crate::neutral::views::Views = serde_json::from_str(views)?;
            if views.border.is_some() {
                return Ok(views.border);
            }
        }
        Ok(None)
    };
    border().map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

/// Drop a pending import without touching any admitted session. Repeating abort
/// after a successful abort or admission has no effect.
pub fn abort(tx: &Transaction<'_>, session_ref: &str) -> Result<(), Error> {
    tx.execute(
        "DELETE FROM harness_runner_pending_import WHERE session_ref=?1",
        [session_ref],
    )?;
    Ok(())
}
