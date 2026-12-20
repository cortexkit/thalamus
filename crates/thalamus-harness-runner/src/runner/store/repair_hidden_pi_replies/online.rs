use super::{
    candidate, pi_session, refused, Indexed, PiJournalFile, Repair, Selection, Tx, INDEX_COLUMNS,
};
use crate::{
    runner::{Refusal, Runner, SessionRecord},
    sqlite_integer::sql_i64,
};
use rusqlite::{params, OptionalExtension};
use serde::Serialize;
use std::{cell::Cell, path::PathBuf, sync::Arc, time::Instant};

pub const MAX_ORDINALS: usize = 256;

#[derive(Debug, Serialize)]
pub struct OnlineReport {
    eligible: Vec<u64>,
    repaired: Vec<u64>,
    already_hidden: Vec<u64>,
    blocked: Vec<Blocked>,
    part_rows_to_remove: usize,
    part_rows_removed: usize,
    history_before: u64,
    history_after: u64,
    writer_hold_ms: f64,
}

#[derive(Debug, Serialize)]
struct Blocked {
    ordinal: u64,
    reason: &'static str,
}

struct Inspection {
    repair: Repair,
    file: PathBuf,
    session: String,
    journal: Box<dyn PiJournalFile>,
}

impl Repair {
    fn listed(
        tx: &Tx<'_>,
        record: &SessionRecord,
        journal: &mut dyn PiJournalFile,
        ordinals: &[u64],
    ) -> rusqlite::Result<Self> {
        let line = &record.lineage;
        let mut repair = Self::empty(record, tx.entry_catalog(line)?.first_ordinal);
        let mut query = tx.tx.prepare(&format!(
            "SELECT {INDEX_COLUMNS} FROM harness_runner_entry
             WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3"
        ))?;
        let mut indexed = Vec::new();
        for &ordinal in ordinals {
            match query
                .query_row(
                    params![tx.session_ref, line, sql_i64(ordinal)?],
                    Indexed::read,
                )
                .optional()?
            {
                Some(row) => indexed.push(row),
                None => repair.select(
                    ordinal,
                    Selection::Blocked("ordinal is not indexed on the current line"),
                ),
            }
        }
        if !indexed.is_empty() {
            let mids: Vec<_> = indexed.iter().map(|row| row.mid.as_str()).collect();
            let mut found = journal.entries(&mids).map_err(refused)?;
            for row in indexed {
                let selection = match found.remove(&row.mid) {
                    Some(found) => match candidate(tx, line, &row, found)? {
                        Selection::Unrelated => {
                            Selection::Blocked("not a reply hidden by a null context edit")
                        }
                        other => other,
                    },
                    None => Selection::Blocked("message id is not on the active Pi journal path"),
                };
                repair.select(row.ordinal, selection);
            }
        }
        repair.check_window(tx, record, journal)?;
        repair.sort_blocks();
        Ok(repair)
    }

    fn online_report(self, applied: bool, writer_hold_ms: f64) -> OnlineReport {
        let report = self.report;
        let eligible = report
            .ordinals
            .into_iter()
            .filter(|ordinal| !report.blocked.iter().any(|(blocked, _)| ordinal == blocked))
            .collect::<Vec<_>>();
        let part_rows = self
            .candidates
            .into_iter()
            .filter(|row| eligible.contains(&row.ordinal))
            .map(|row| row.part_rows)
            .sum();
        OnlineReport {
            repaired: if applied {
                eligible.clone()
            } else {
                Vec::new()
            },
            eligible,
            already_hidden: report.already_hidden,
            blocked: report
                .blocked
                .into_iter()
                .map(|(ordinal, reason)| Blocked { ordinal, reason })
                .collect(),
            part_rows_to_remove: if applied { 0 } else { part_rows },
            part_rows_removed: if applied { part_rows } else { 0 },
            history_before: report.history_before,
            history_after: report.history_after,
            writer_hold_ms,
        }
    }
}

impl Runner {
    /// Inspect explicit Pi ordinals, then, if confirmed by the operator surface, recheck
    /// and repair them in one transaction on the live store.
    pub async fn repair_hidden_pi_replies(
        self: &Arc<Self>,
        session_ref: String,
        mut ordinals: Vec<u64>,
        apply: bool,
    ) -> Result<OnlineReport, Refusal> {
        validate_ordinals(&ordinals)?;
        ordinals.sort_unstable();
        let runner = self.clone();
        let inspected_ref = session_ref.clone();
        let (mut inspected, ordinals) = tokio::task::spawn_blocking(move || {
            let inspected = runner.store.read(&inspected_ref, |tx| {
                let (record, file, session) = pi_session(tx)?;
                let mut journal = runner
                    .store
                    .content
                    .adapters
                    .pi_journal_file(&file, &session);
                let repair = Repair::listed(tx, &record, &mut *journal, &ordinals)?;
                Ok(Inspection {
                    repair,
                    file,
                    session,
                    journal,
                })
            })?;
            Ok::<_, crate::Error>((inspected, ordinals))
        })
        .await
        .map_err(|error| Refusal::transient(&error.to_string()))??;

        let report = if !apply
            || !inspected.repair.report.blocked.is_empty()
            || inspected.repair.candidates.is_empty()
        {
            inspected.repair.online_report(false, 0.0)
        } else {
            let guard = self.lock(&session_ref).await;
            let runner = self.clone();
            let session_ref = session_ref.clone();
            tokio::task::spawn_blocking(move || {
                let entered = Cell::new(None::<Instant>);
                let hold_ms = || {
                    entered
                        .get()
                        .map_or(0.0, |at| at.elapsed().as_secs_f64() * 1000.0)
                };
                let result = runner.store.write_then(
                    &session_ref,
                    |tx| {
                        entered.set(Some(Instant::now()));
                        let (record, file, session) = pi_session(tx)?;
                        if record.lineage != inspected.repair.lineage
                            || file != inspected.file
                            || session != inspected.session
                        {
                            return Err(refused(
                                "session line or journal changed; run the check again",
                            ));
                        }
                        // Reuse the journal index warmed by the read, refreshing it from disk
                        // so a new edit or branch cannot slip past the checks under the lock.
                        let mut current =
                            Repair::listed(tx, &record, &mut *inspected.journal, &ordinals)?;
                        let changed = current.report.blocked.is_empty();
                        if changed {
                            if current.candidates != inspected.repair.candidates {
                                return Err(refused(
                                    "repair selection changed; run the check again",
                                ));
                            }
                            current.rewrite(tx, runner.now())?;
                        }
                        Ok((current, changed))
                    },
                    |(current, changed)| {
                        let writer_hold_ms = hold_ms();
                        drop(guard);
                        if changed {
                            // Wake display subscriptions so their next poll sees the new version.
                            runner.store.window_changed(&session_ref);
                        }
                        current.online_report(changed, writer_hold_ms)
                    },
                );
                result.map_err(|error| {
                    let report = inspected.repair.online_report(false, hold_ms());
                    report.log(&session_ref);
                    let mut refusal = Refusal::from(error);
                    if refusal.detail.is_none() {
                        refusal.detail = Some(serde_json::json!(report));
                    }
                    refusal
                })
            })
            .await
            .map_err(|error| Refusal::transient(&error.to_string()))??
        };
        report.log(&session_ref);
        if apply && !report.blocked.is_empty() {
            return Err(Refusal::new(
                "repair_blocked",
                "repair blocked; no index rows were changed",
                Some(serde_json::json!(report)),
            ));
        }
        Ok(report)
    }
}

pub fn validate_ordinals(ordinals: &[u64]) -> Result<(), Refusal> {
    if ordinals.is_empty()
        || ordinals.len() > MAX_ORDINALS
        || ordinals
            .iter()
            .any(|&ordinal| ordinal == 0 || i64::try_from(ordinal).is_err())
    {
        return Err(Refusal::invalid("ordinals"));
    }
    let distinct = ordinals.iter().collect::<std::collections::BTreeSet<_>>();
    if distinct.len() != ordinals.len() {
        return Err(Refusal::invalid("ordinals"));
    }
    Ok(())
}

impl OnlineReport {
    fn log(&self, session_ref: &str) {
        tracing::info!(target: "runner", session = session_ref, repaired = ?self.repaired,
            already_hidden = ?self.already_hidden, blocked = ?self.blocked, part_rows_removed = self.part_rows_removed,
            history_before = self.history_before, history_after = self.history_after,
            writer_hold_ms = self.writer_hold_ms, "hidden Pi reply index repair");
    }
}
