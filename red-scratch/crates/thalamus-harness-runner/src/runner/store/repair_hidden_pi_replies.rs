//! Repair of Pi's historical failed replies. Pi already serves the hidden
//! body; only the old seal and derived parts in the runner's index need changing.

use super::{entries::MAX_ENTRY_BYTES, entry_codec, harness_content, Tx};
use crate::{
    neutral::{
        notices::Outbox,
        views::{cut_through, Views},
    },
    runner::SessionRecord,
    sqlite_integer::{read_u64, read_usize, sql_i64},
};
use harness_content::{ContentAdapters, ContentLocator, ContentSources, PiFound, PiJournalFile};
use rusqlite::{params, Connection, Row};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{path::Path, sync::Arc};

mod online;
pub use online::{validate_ordinals, OnlineReport, MAX_ORDINALS};

const PAGE: usize = 64;

#[derive(Debug)]
pub struct Report {
    pub ordinals: Vec<u64>,
    pub already_hidden: Vec<u64>,
    pub blocked: Vec<(u64, &'static str)>,
    pub part_rows: usize,
    pub history_before: u64,
    pub history_after: u64,
}

pub struct Repair {
    report: Report,
    lineage: String,
    window_start: u64,
    candidates: Vec<Candidate>,
}

#[derive(PartialEq)]
struct Candidate {
    ordinal: u64,
    mid: String,
    before: String,
    semantic_before: String,
    hidden: Value,
    part_rows: usize,
}

struct Indexed {
    ordinal: u64,
    mid: String,
    origin: String,
    role: String,
    no_raw: bool,
    no_run: bool,
    tag_rendered: bool,
    digest: String,
    semantic: String,
}

const INDEX_COLUMNS: &str = "ordinal,mid,origin,role,raw IS NULL,run_id IS NULL,tag_rendered,entry_digest,host_semantic_digest";

impl Indexed {
    fn read(r: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            ordinal: read_u64(r, 0)?,
            mid: r.get(1)?,
            origin: r.get(2)?,
            role: r.get(3)?,
            no_raw: r.get(4)?,
            no_run: r.get(5)?,
            tag_rendered: r.get(6)?,
            digest: r.get(7)?,
            semantic: r.get(8)?,
        })
    }
}

fn refused(reason: impl Into<String>) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(reason.into().into())
}

impl Repair {
    pub fn report(&self) -> &Report {
        &self.report
    }

    pub fn inspect(
        conn: &Connection,
        session_ref: &str,
        adapters: &'static dyn ContentAdapters,
    ) -> rusqlite::Result<Self> {
        let txn = conn.unchecked_transaction()?;
        let sources = ContentSources::new(adapters);
        let mut tx = Tx::detached(&txn, session_ref);
        tx.content = Some(&sources);
        Self::inspect_tx(&tx, adapters)
    }

    fn inspect_tx(tx: &Tx<'_>, adapters: &dyn ContentAdapters) -> rusqlite::Result<Self> {
        let (record, file, session) = pi_session(tx)?;
        let mut journal = adapters.pi_journal_file(&file, &session);
        let mut repair = Self::scan(tx, &record, &mut *journal)?;
        repair.check_window(tx, &record, &mut *journal)?;
        repair.sort_blocks();
        Ok(repair)
    }

    fn check_window(
        &mut self,
        tx: &Tx<'_>,
        record: &SessionRecord,
        journal: &mut dyn PiJournalFile,
    ) -> rusqlite::Result<()> {
        if self.candidates.is_empty() {
            return Ok(());
        }
        let (views, outbox) = compaction_state(tx)?;
        let cut = if record.compaction.is_some() {
            window_cut(tx, &record.lineage, &views, journal)?
        } else {
            None
        };
        if let Some(at) = cut {
            self.window_start = at + 1;
        }
        for row in &self.candidates {
            let reason = if cut.is_none_or(|cut| row.ordinal >= cut) {
                Some("reply is in the current window or is its cut")
            } else if outbox.tracks_entry(&row.mid) {
                Some("the provider's notice cursor still tracks the reply")
            } else {
                None
            };
            if let Some(reason) = reason {
                self.report.blocked.push((row.ordinal, reason));
            }
        }
        Ok(())
    }

    fn sort_blocks(&mut self) {
        self.report
            .blocked
            .sort_unstable_by_key(|(ordinal, _)| *ordinal);
    }

    fn empty(record: &SessionRecord, first_ordinal: u64) -> Self {
        Self {
            report: Report {
                ordinals: Vec::new(),
                already_hidden: Vec::new(),
                blocked: Vec::new(),
                part_rows: 0,
                history_before: record.history_version,
                history_after: record.history_version,
            },
            lineage: record.lineage.clone(),
            window_start: first_ordinal,
            candidates: Vec::new(),
        }
    }

    fn select(&mut self, ordinal: u64, selection: Selection) {
        match selection {
            Selection::Unrelated => {}
            Selection::AlreadyHidden => self.report.already_hidden.push(ordinal),
            Selection::Blocked(reason) => self.report.blocked.push((ordinal, reason)),
            Selection::Repair(candidate) => {
                self.report.ordinals.push(ordinal);
                self.report.part_rows += candidate.part_rows;
                self.candidates.push(candidate);
            }
        }
    }

    fn scan(
        tx: &Tx<'_>,
        record: &SessionRecord,
        journal: &mut dyn PiJournalFile,
    ) -> rusqlite::Result<Self> {
        let lineage = &record.lineage;
        let catalog = tx.entry_catalog(lineage)?;
        let mut repair = Self::empty(record, catalog.first_ordinal);
        let mut query = tx.tx.prepare(&format!(
            "SELECT {INDEX_COLUMNS}
             FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal>=?3
             ORDER BY ordinal LIMIT ?4",
        ))?;
        let mut start = catalog.first_ordinal;
        while start < catalog.end {
            let rows = query
                .query_map(
                    params![tx.session_ref, lineage, sql_i64(start)?, PAGE as i64],
                    Indexed::read,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if rows.is_empty() {
                return Err(refused("the current line's index is not contiguous"));
            }
            let mids: Vec<_> = rows.iter().map(|row| row.mid.as_str()).collect();
            let mut found = journal.entries(&mids).map_err(refused)?;
            for row in rows {
                if row.ordinal != start || start >= catalog.end {
                    return Err(refused("the current line's index is not contiguous"));
                }
                start += 1;
                let Some(found) = found.remove(&row.mid) else {
                    continue;
                };
                repair.select(row.ordinal, candidate(tx, lineage, &row, found)?);
            }
        }
        Ok(repair)
    }

    /// Apply under the caller's store lease. Verification uses the normal body reader
    /// on the new rows before commit, so a failed read leaves the old index in place.
    pub fn apply(
        self,
        db: Arc<cortexkit_store::SqliteStore>,
        path: &Path,
        session_ref: &str,
        adapters: &'static dyn ContentAdapters,
    ) -> Result<Report, crate::Error> {
        if !self.report.blocked.is_empty() {
            return Err("repair blocked; no index rows were changed".into());
        }
        if self.candidates.is_empty() {
            return Ok(self.report);
        }
        let high_water = thalamus_high_water::check(
            &db,
            &thalamus_high_water::Config::new(crate::MODULE_ID, path, crate::high_water::FAMILIES),
        )?
        .finish(db.clone(), |_, _| {
            // A restore scrub can change other sessions, views and numbers. This
            // command repairs only the requested index rows on a consistent store.
            Err(refused(
                "the store needs a high-water restore scrub before this repair",
            ))
        })?;
        let result = db.with_conn_fenced(|txn| {
            let sources = ContentSources::new(adapters);
            let mut tx = Tx::detached(txn, session_ref);
            tx.content = Some(&sources);
            tx.high_water = Some(&high_water);
            let mut current = Self::inspect_tx(&tx, adapters)?;
            if self.report.ordinals != current.report.ordinals || !current.report.blocked.is_empty()
            {
                return Err(refused("repair selection changed; run the check again"));
            }
            current.rewrite(&tx, crate::now().0)?;
            quick_check(&tx)?;
            Ok(current.report)
        });
        let closed = high_water.close();
        let report = result?;
        closed?;
        Ok(report)
    }

    fn rewrite(&mut self, tx: &Tx<'_>, now: u64) -> rusqlite::Result<()> {
        let line = &self.lineage;
        let before_window = window_hash(tx, line, self.window_start)?;
        let codec = entry_codec::for_harness("pi")?;
        for row in &self.candidates {
            let ordinal = sql_i64(row.ordinal)?;
            let decoded = codec.decode(&row.hidden);
            let (desc, parts, _) = codec.describe(&row.hidden, false).map_err(refused)?;
            let bytes = row.hidden.to_string();
            exactly(1, tx.tx.execute(
                "UPDATE harness_runner_entry SET entry_digest=?4,host_semantic_digest=?5,raw_bytes=?6
                 WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3 AND mid=?8
                 AND entry_digest=?7 AND host_semantic_digest=?9 AND origin='host' AND role='assistant'
                 AND raw IS NULL AND run_id IS NULL AND tag_rendered=0",
                params![tx.session_ref, line, ordinal, decoded.content_digest, decoded.semantic_digest, sql_i64(bytes.len())?, row.before, row.mid, row.semantic_before],
            )?, "entry update")?;
            exactly(
                1,
                tx.tx.execute(
                    "DELETE FROM harness_runner_entry_media WHERE session_ref=?1 AND lineage=?2
                 AND ordinal=?3 AND digest=?4 AND payloads='[]'",
                    params![tx.session_ref, line, ordinal, row.before],
                )?,
                "old media row removal",
            )?;
            tx.put_entry_media(line, row.ordinal, &desc, &parts)?;
            // These are derived part facts, not the lifetime records reserving numbers.
            exactly(row.part_rows, tx.tx.execute(
                "DELETE FROM harness_runner_entry_part WHERE session_ref=?1 AND lineage=?2 AND mid=?3",
                params![tx.session_ref, line, row.mid],
            )?, "old part row removal")?;

            let served = tx
                .entry_by_mid(line, &row.mid)?
                .ok_or_else(|| refused("repaired reply is missing"))?;
            let described = tx.described_entry(codec, line, row.ordinal, false, Some(&served))?;
            if served.raw != bytes
                || described
                    .is_none_or(|desc| desc.digest != served.entry_digest || !desc.parts.is_empty())
            {
                return Err(refused(format!(
                    "repaired reply at ordinal {ordinal} did not read back as hidden"
                )));
            }
        }
        // The sealed body catches up to Pi's existing journal; this is not a new edit
        // for the compaction provider. Its summaries still refer to the same history.
        if !tx.raise_history_version(now)? {
            return Err(refused("could not raise the session's history version"));
        }
        if window_hash(tx, line, self.window_start)? != before_window {
            return Err(refused("the current window's served bytes changed"));
        }
        self.report.history_after = tx
            .session::<SessionRecord>()?
            .ok_or_else(|| refused("repaired session is missing"))?
            .history_version;
        Ok(())
    }
}

fn quick_check(tx: &Tx<'_>) -> rusqlite::Result<()> {
    let mut stmt = tx.tx.prepare("PRAGMA quick_check")?;
    let check = stmt
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if check != ["ok"] {
        return Err(refused(format!("quick_check failed: {}", check.join("; "))));
    }
    Ok(())
}

fn pi_session(tx: &Tx<'_>) -> rusqlite::Result<(SessionRecord, std::path::PathBuf, String)> {
    let record = tx
        .session::<SessionRecord>()?
        .ok_or_else(|| refused("session not found"))?;
    if record.harness != "pi" || record.expired_at.is_some() {
        return Err(refused("session must be an unexpired Pi session"));
    }
    let Some(ContentLocator::Pi { file, session }) = tx.content_locator()? else {
        return Err(refused("session has no Pi journal locator"));
    };
    if record.session != session || !file.is_absolute() || !file.is_file() {
        return Err(refused("session has no matching local Pi journal"));
    }
    Ok((record, file, session))
}

enum Selection {
    Unrelated,
    AlreadyHidden,
    Blocked(&'static str),
    Repair(Candidate),
}

fn candidate(
    tx: &Tx<'_>,
    line: &str,
    row: &Indexed,
    found: PiFound,
) -> rusqlite::Result<Selection> {
    use Selection::*;
    let Some(edit) = found.last_edit else {
        return Ok(Unrelated);
    };
    if edit["type"] != "context_edit" || edit.get("replacement") != Some(&Value::Null) {
        return Ok(Unrelated);
    }
    let codec = entry_codec::for_harness("pi")?;
    let original = codec.decode(&found.entry);
    if row.role != "assistant" && original.role != Some("assistant") {
        return Ok(Unrelated);
    }
    if edit["targetId"] != row.mid
        || original.mid != Some(row.mid.as_str())
        || original.origin != "host"
        || original.role != Some("assistant")
        || row.origin != "host"
        || row.role != "assistant"
        || !row.no_raw
    {
        return Ok(Blocked(
            "hidden reply does not have the expected host assistant identity",
        ));
    }
    if !found.entry["message"]["content"].is_array() {
        return Ok(Blocked("original reply's content is not an array"));
    }
    let mut expected = found.entry.clone();
    expected["message"]["content"] = Value::Array(Vec::new());
    let hidden = tx
        .content_reader()?
        .messages(&[&row.mid])
        .map_err(refused)?
        .remove(&row.mid);
    if hidden.as_ref() != Some(&expected) {
        return Ok(Blocked(
            "journal no longer serves exactly the original reply with empty content",
        ));
    }
    let new = codec.decode(&expected);
    if row.digest == new.content_digest && row.semantic == new.semantic_digest {
        return Ok(AlreadyHidden);
    }
    if !row.no_run || row.tag_rendered {
        return Ok(Blocked("reply belongs to a run or was tag-rendered"));
    }
    if found.entry["message"]["stopReason"] != "error" {
        return Ok(Blocked("hidden reply's stopReason is not error"));
    }
    if row.digest != original.content_digest
        || row.semantic != original.semantic_digest
        || row.digest == new.content_digest
        || row.semantic == new.semantic_digest
    {
        return Ok(Blocked("stored digests do not match the pre-hide reply"));
    }
    let (desc, parts, media) = codec.describe(&expected, false).map_err(refused)?;
    if desc.digest != new.content_digest || !parts.is_empty() || !media.is_empty() {
        return Ok(Blocked("hidden reply still has derived parts or media"));
    }
    let media_ok: bool = tx.tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_entry_media WHERE session_ref=?1 AND lineage=?2
                       AND ordinal=?3 AND digest=?4 AND payloads='[]')
        AND NOT EXISTS(SELECT 1 FROM harness_runner_media WHERE session_ref=?1 AND lineage=?2 AND mid=?5)",
        params![tx.session_ref, line, sql_i64(row.ordinal)?, row.digest, row.mid], |r| r.get(0),
    )?;
    if !media_ok {
        return Ok(Blocked(
            "the old media row is missing, disagrees, or references stored media",
        ));
    }
    let part_rows = tx.tx.query_row(
        "SELECT count(*) FROM harness_runner_entry_part WHERE session_ref=?1 AND lineage=?2 AND mid=?3",
        params![tx.session_ref, line, row.mid], |r| read_usize(r, 0),
    )?;
    Ok(Repair(Candidate {
        ordinal: row.ordinal,
        mid: row.mid.clone(),
        before: row.digest.clone(),
        semantic_before: row.semantic.clone(),
        hidden: expected,
        part_rows,
    }))
}

fn compaction_state(tx: &Tx<'_>) -> rusqlite::Result<(Views, Outbox)> {
    // Older builds stored their outbox beside the view. Newer builds leave that
    // column behind and write notice progress separately, even with no view row.
    let (views, outbox): (Option<String>, Option<String>) = tx.tx.query_row(
        "SELECT v.views,COALESCE(p.outbox,v.outbox)
         FROM (SELECT ?1 AS session_ref) AS k
         LEFT JOIN runner_compaction_session v ON v.session_ref=k.session_ref
         LEFT JOIN runner_compaction_progress p ON p.session_ref=k.session_ref",
        [tx.session_ref],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    Ok((
        serde_json::from_str(views.as_deref().unwrap_or("{}"))
            .map_err(|e| refused(format!("invalid stored views: {e}")))?,
        serde_json::from_str(outbox.as_deref().unwrap_or("{\"seq\":0}"))
            .map_err(|e| refused(format!("invalid stored outbox: {e}")))?,
    ))
}

fn window_cut(
    tx: &Tx<'_>,
    line: &str,
    views: &Views,
    journal: &mut dyn PiJournalFile,
) -> rusqlite::Result<Option<u64>> {
    // As in the compaction read, an earlier view can widen a stored base's window.
    // Without a base, the applied cut comes first; absent a cut, use the anchor
    // or move. Unlike the live read, an unproved cut is cause to stop, not drop a view.
    let applied = views.rendered().and_then(cut_through);
    let pending = views.pending.as_ref().and_then(cut_through);
    let cuts: Vec<&str> = match &views.base {
        Some(base) => [Some(&base.through), applied, pending]
            .into_iter()
            .flatten()
            .map(String::as_str)
            .collect(),
        None => applied
            .or(pending)
            .or(views.anchor.as_ref())
            .or(views.moved.as_ref().map(|moved| &moved.through))
            .map(String::as_str)
            .into_iter()
            .collect(),
    };
    let active = journal.entries(&cuts).map_err(refused)?;
    let mut earliest = None;
    for mid in cuts {
        let ordinal = tx
            .entry_ordinal(line, mid)?
            .filter(|_| active.contains_key(mid))
            .ok_or_else(|| {
                refused("could not establish the compaction window's cut on the indexed Pi path")
            })?;
        earliest = Some(earliest.map_or(ordinal, |at: u64| at.min(ordinal)));
    }
    Ok(earliest)
}

fn window_hash(tx: &Tx<'_>, line: &str, mut at: u64) -> rusqlite::Result<[u8; 32]> {
    let end = tx.entry_catalog(line)?.end;
    let mut hash = Sha256::new();
    while at < end {
        let entries = tx.hydrate(
            tx.entry_page_index(line, at, PAGE, MAX_ENTRY_BYTES)?
                .entries,
        )?;
        if entries.is_empty() {
            return Err(refused("the current window is missing index rows"));
        }
        for entry in entries {
            if entry.ordinal != at || at >= end {
                return Err(refused(
                    "the current window's ordinal range is not contiguous",
                ));
            }
            hash.update(at.to_le_bytes());
            hash.update((entry.mid.len() as u64).to_le_bytes());
            hash.update(entry.mid.as_bytes());
            hash.update((entry.raw.len() as u64).to_le_bytes());
            hash.update(entry.raw.as_bytes());
            at += 1;
        }
    }
    Ok(hash.finalize().into())
}

fn exactly(expected: usize, actual: usize, action: &str) -> rusqlite::Result<()> {
    if expected != actual {
        return Err(refused(format!(
            "{action}: expected {expected} rows, got {actual}"
        )));
    }
    Ok(())
}
