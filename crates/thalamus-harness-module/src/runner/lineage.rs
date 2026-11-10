//! Exceptional window replacement uses only the array supplied by the plugin.
use super::*;
use crate::bridge::shim_v4::{Assigned, Batch, BatchAck};
use store::entries::EntryError;
use store::window::WindowCut;

use super::window::unreadable;

pub(super) struct ResyncWindow {
    id: String,
    lineage: String,
    messages: Vec<Value>,
    touched: std::time::Instant,
}

/// A session's history line id for its `generation`th line. A line is the runner's own
/// key for the stored entries of one history version; ids never repeat for a session.
pub(super) fn lineage_id(session_ref: &str, generation: u64) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(format!("{session_ref}:lineage:{generation}"));
    let hex: String = digest[..8].iter().map(|b| format!("{b:02x}")).collect();
    format!("lin_g{generation}_{hex}")
}

/// The id `codec`, the entry codec of the session's host, reads from `row`, the row at
/// `position` of a resync (counted from 0: among the rows the host sent for a cut marker,
/// among the rows the resync stores otherwise). The codec is what knows where each host's
/// rows keep their id, as it is for every batch the runner takes in.
fn resync_row_mid<'a>(
    codec: &dyn store::entry_codec::EntryCodec,
    row: &'a Value,
    position: usize,
) -> Result<&'a str, EntryError> {
    codec
        .decode(row)
        .mid
        .filter(|mid| !mid.is_empty())
        .ok_or(EntryError::IdUnreadable {
            position,
            reason: if codec.ids_from_index() {
                "this host's rows name no id of their own, so a resync can't carry them"
            } else {
                "the host's entry codec reads no id from it"
            },
        })
}

impl Runner {
    pub(super) async fn resync_window(
        &self,
        session_ref: &str,
        mut session: SessionRecord,
        batch: &Batch,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<BatchAck, &'static str> {
        let report = batch.resync.as_ref().ok_or("resync_missing")?;
        let staged = report.get("messages").is_none();
        let incoming;
        // A resync describes the host's current state: Pi's extension walks the journal
        // itself and stages every entry with the report, since no one else reads Pi's
        // file.
        let values = if let Some(values) = report["messages"].as_array() {
            values
        } else {
            let id = report["id"]
                .as_str()
                .filter(|id| uuid::Uuid::parse_str(id).is_ok())
                .ok_or("invalid_resync")?;
            let offset = report["offset"]
                .as_u64()
                .and_then(|offset| usize::try_from(offset).ok())
                .ok_or("invalid_resync")?;
            let mut windows = self.resync_windows.lock().map_err(unreadable!())?;
            windows
                .retain(|_, window| window.touched.elapsed() < std::time::Duration::from_secs(60));
            if windows
                .get(session_ref)
                .is_none_or(|window| window.id != id)
            {
                if offset != 0 {
                    return Err("resync_restart");
                }
                if windows.len() >= 128 && !windows.contains_key(session_ref) {
                    return Err("resync_capacity");
                }
                windows.insert(
                    session_ref.into(),
                    ResyncWindow {
                        id: id.into(),
                        lineage: session.lineage.clone(),
                        messages: Vec::new(),
                        touched: std::time::Instant::now(),
                    },
                );
            }
            let window = windows.get_mut(session_ref).ok_or("resync_restart")?;
            if window.lineage != session.lineage || offset > window.messages.len() {
                return Err("resync_restart");
            }
            for (position, message) in batch.messages.iter().enumerate() {
                let at = offset + position;
                if let Some(prior) = window.messages.get(at) {
                    if prior != &message.message {
                        return Err("resync_conflict");
                    }
                } else {
                    window.messages.push(message.message.clone());
                }
            }
            window.touched = std::time::Instant::now();
            if report["final"] != true {
                return Ok(BatchAck {
                    staged: true,
                    ..Default::default()
                });
            }
            let window = windows.remove(session_ref).ok_or("resync_restart")?;
            incoming = window.messages;
            &incoming
        };
        let codec = store::entry_codec::for_session(&session).map_err(unreadable!())?;
        // A row the runner can't use is refused, with the row and the reason in the module
        // log. The host sent that row, so sending it again fails the same way.
        let refuse = |error: EntryError| {
            tracing::warn!(target: "runner", %error, "a resync carried a row the runner can't use");
            "invalid_message"
        };
        let mut cut = None;
        // Only a compaction-only row is a native cut's marker. A moved session's
        // standalone marker also carries real parts, so it is a counted message.
        for (at, value) in values.iter().enumerate() {
            if !crate::compaction::opencode::compaction_only(value) {
                continue;
            }
            let mid = resync_row_mid(codec, value, at).map_err(refuse)?;
            let summary = values
                .get(at + 1)
                .filter(|row| row["info"]["summary"] == true)
                .ok_or("cut_summary_missing")?;
            let first_mid = values
                .get(at + 2)
                .and_then(|first| codec.decode(first).mid)
                .unwrap_or_default();
            cut = Some(
                self.store
                    .snapshot(session_ref, |tx| {
                        let mut saved = tx.cut_at_marker(mid)?;
                        if let Some(cut) = saved.as_mut() {
                            cut.first_mid = first_mid.into();
                            cut.marker_written_at.get_or_insert_with(|| {
                                super::read::written_at(&value["info"]["time"], self.now())
                            });
                        }
                        Ok(saved.unwrap_or(WindowCut {
                            marker_written_at: Some(super::read::written_at(
                                &value["info"]["time"],
                                self.now(),
                            )),
                            first_ordinal: tx
                                .message_assignment(first_mid)?
                                .map_or(0, |a| a.ordinal),
                            mid: mid.into(),
                            summary_mid: codec.decode(summary).mid.unwrap_or_default().into(),
                            first_mid: first_mid.into(),
                            digest: store::transcript::digest(value),
                            head: None,
                        }))
                    })
                    .map_err(unreadable!())?,
            );
            break;
        }
        let native: Vec<_> = values
            .iter()
            .map(|row| {
                serde_json::value::RawValue::from_string(row.to_string()).expect("batch JSON")
            })
            .collect();
        let crash_edits = self
            .store
            .snapshot(session_ref, |tx| tx.crash_edits())
            .map_err(unreadable!())?;
        // The host's own bytes, kept as they are: entries are stored and checked by them.
        let (visible, values): (Vec<String>, Vec<Value>) =
            super::recovery::visible_rows(&crash_edits, native.clone())
                .into_iter()
                .map(|raw| {
                    let value: Value = serde_json::from_str(raw.get()).expect("batch JSON");
                    (raw.get().to_owned(), value)
                })
                .take_while(|(_, value)| {
                    value["info"]["role"] != "assistant"
                        || value["info"]["time"]["completed"].is_number()
                        || value["info"]["error"].is_object()
                })
                .unzip();
        let counted = crate::compaction::opencode::counted_rows(&values);
        let mut raws: Vec<String> = visible
            .into_iter()
            .zip(counted)
            .filter(|(_, counted)| *counted)
            .map(|(raw, _)| raw)
            .collect();
        // A surviving cut keeps its lower bound; without a cut the line starts
        // at its first ordinal, 1. Native deletion can expose an intermediate suffix
        // snapshot, which must not become a lineage with a missing prefix.
        let first_ordinal = cut.as_ref().map_or(1, |cut| cut.first_ordinal);
        // The id of each row the resync stores, position for position with `raws`.
        let mids: Vec<String> = raws
            .iter()
            .enumerate()
            .map(|(position, raw)| {
                let row: Value = serde_json::from_str(raw).expect("batch JSON");
                resync_row_mid(codec, &row, position)
                    .map(str::to_owned)
                    .map_err(refuse)
            })
            .collect::<Result<_, _>>()?;
        if let Some(first) = mids.first() {
            let assigned = self
                .store
                .snapshot(session_ref, |tx| tx.message_assignment(first))
                .map_err(unreadable!())?;
            if assigned.is_some_and(|assigned| assigned.ordinal != first_ordinal) {
                return Err("native_window_incomplete");
            }
        }
        let old_lineage = session.lineage.clone();
        let (retired, surviving_live) = self
            .session_io(
                session_ref,
                guard,
                self.revert_sources(session_ref, &session, &mids),
            )
            .await
            .map_err(|_| "reopen")??;
        let (mut entries, previous_cut) = self
            .store
            .snapshot(session_ref, |tx| {
                Ok((
                    tx.full_entry_index(&old_lineage)?.entries,
                    tx.window_cut(&old_lineage)?,
                ))
            })
            .map_err(unreadable!())?;
        // A body the runner doesn't hold can't be read back from the harness here: a
        // removal has already deleted messages from its store. A surviving message is
        // the same one exactly when its served form in the host's current window has
        // the digest taken at intake, so that form stands in for its body; a message
        // that is gone or changed keeps no body and matches nothing.
        if let Some(profile) = crate::compaction::serializer_profile(&session.harness) {
            let current: std::collections::BTreeMap<_, _> = mids
                .iter()
                .zip(&raws)
                .map(|(mid, raw)| {
                    let row = serde_json::from_str::<Value>(raw).expect("batch JSON");
                    (mid.as_str(), row)
                })
                .collect();
            for entry in entries.iter_mut().filter(|entry| entry.raw.is_empty()) {
                let cleans = session.cleans_replies();
                if let Some(served) = current.get(entry.mid.as_str()).and_then(|row| {
                    store::harness_content::served_if_unchanged(
                        profile,
                        cleans,
                        row,
                        &entry.entry_digest,
                    )
                    .ok()
                    .flatten()
                }) {
                    entry.raw = served.to_string();
                }
            }
        }
        // OpenCode may add summaries or usage metadata after an entry finished.
        // Surviving messages keep their first-seen info across a removal; changed
        // parts still participate in prefix comparison and rewriting. Only a stored row
        // that has an `info` member has such metadata; other rows are kept as sent.
        let mut first_seen = std::collections::BTreeMap::new();
        for entry in entries.iter().filter(|entry| !entry.raw.is_empty()) {
            let row: Value = serde_json::from_str(&entry.raw).map_err(unreadable!())?;
            if let Some(info) = row.get("info") {
                first_seen.insert(entry.mid.as_str(), info.clone());
            }
        }
        for (mid, raw) in mids.iter().zip(&mut raws) {
            if let Some(info) = first_seen.get(mid.as_str()) {
                let mut row: Value = serde_json::from_str(raw).expect("batch JSON");
                row["info"] = info.clone();
                *raw = row.to_string();
            }
        }
        let prefix = entries
            .iter()
            .zip(&raws)
            .take_while(|(entry, raw)| {
                serde_json::from_str::<Value>(&entry.raw).ok()
                    == serde_json::from_str::<Value>(raw).ok()
            })
            .count();
        if prefix == entries.len()
            && prefix == raws.len()
            && cut == previous_cut
            && retired.is_empty()
            && report["reason"] != "removed"
        {
            return Ok(BatchAck {
                assigned: entries
                    .iter()
                    .map(|e| Assigned {
                        mid: e.mid.clone(),
                        ordinal: e.ordinal,
                    })
                    .collect(),
                ..Default::default()
            });
        }
        session.lineage_generation = session
            .lineage_generation
            .max(self.store.lineage_floor())
            .saturating_add(1);
        session.lineage = lineage_id(session_ref, session.lineage_generation);
        let mut owners: std::collections::BTreeMap<_, _> = entries
            .iter()
            .filter_map(|entry| {
                entry
                    .run_id
                    .as_ref()
                    .map(|owner| (entry.mid.clone(), owner.clone()))
            })
            .collect();
        let parsed = super::read::parse_rows(
            raws.iter()
                .map(|raw| {
                    serde_json::value::RawValue::from_string(raw.clone()).expect("batch JSON")
                })
                .collect(),
        );
        self.store
            .snapshot(session_ref, |tx| {
                for row in &parsed {
                    let mid = if row.role == "user" {
                        Some(row.id.as_str())
                    } else {
                        row.parent.as_deref()
                    };
                    if let Some(mid) = mid {
                        if let Some((owner, _)) = tx.mid_owner(mid)? {
                            owners.insert(mid.into(), owner);
                        }
                    }
                }
                Ok(())
            })
            .map_err(unreadable!())?;
        let attribution = super::read::attribute(&parsed, &owners);
        let now = self.now();
        // Each row the resync stores, with its id.
        let rows: Vec<(&str, Value)> = mids
            .iter()
            .zip(&raws)
            .map(|(mid, raw)| (mid.as_str(), serde_json::from_str(raw).expect("batch JSON")))
            .collect();
        let snapshot = store::transcript::FullSnapshot {
            cut: cut.clone(),
            written_at: raws
                .iter()
                .map(|raw| serde_json::from_str::<Value>(raw).expect("batch JSON"))
                .map(|row| super::read::written_at(&row["info"]["time"], now))
                .collect(),
            history: raws,
            // The rows name their own ids: `resync_row_mid` refused any row whose
            // codec reads none.
            mids: Vec::new(),
            entries,
            lineage: old_lineage.clone(),
        };
        let assigned = self
            .store
            .write(session_ref, |tx| {
                let (_, previous_transport) = tx.transport()?;
                let fresh: Vec<bool> = rows
                    .iter()
                    .map(|(mid, _)| Ok(tx.message_assignment(mid)?.is_none()))
                    .collect::<rusqlite::Result<_>>()?;
                let run_ids: std::collections::BTreeSet<_> = attribution.iter().flatten().collect();
                let mut runs = Vec::<RunRecord>::new();
                for id in run_ids {
                    if let Some(run) = tx.run_state(id)? {
                        runs.push(run);
                    }
                }
                tx.retarget_lineage(&old_lineage, &session.lineage)?;
                tx.refresh_crash_positions(&native)?;
                tx.retire_sources(&retired)?;
                let kept: std::collections::BTreeSet<&str> =
                    rows.iter().map(|(mid, _)| *mid).collect();
                tx.finish_output_ref_request("")?;
                for entry in &snapshot.entries {
                    if entry.ordinal >= first_ordinal && !kept.contains(entry.mid.as_str()) {
                        tx.remove_output_refs(&entry.mid)?;
                    }
                }
                tx.put_transcript(&session, &snapshot, &attribution, &runs, None)?;
                for (mid, value) in &rows {
                    tx.clear_live_message(mid)?;
                    tx.note_pending_native(mid, value)?;
                }
                tx.set_window_cut(&session.lineage, cut.as_ref())?;
                tx.put_session(&session, now)?;
                let mut transport = json!({"lineage":session.lineage,"view_dirty":true});
                let refusal = &previous_transport["refusal"];
                let keep_refusal = match refusal["mid"].as_str() {
                    Some(mid) if refusal["reason"] == "message_too_large" => {
                        tx.entry_ordinal(&session.lineage, mid)?.is_some()
                    }
                    _ => false,
                };
                if keep_refusal {
                    // Rewriting the lineage does not remove an oversized message
                    // that is still present in the replacement transcript.
                    transport["refusal"] = refusal.clone();
                }
                tx.put_transport(&transport)?;
                // The new line's first stream event: a subscription `from: "start"`
                // begins here, so no event of a removed message replays to it.
                tx.event(json!({"event":"lineage_changed","lineage_id":session.lineage}));
                for ((_, value), fresh) in rows.iter().zip(&fresh) {
                    if *fresh {
                        super::subscribe::record_message(tx, value, true, None)?;
                    }
                }
                for (mid, value) in &surviving_live {
                    if value["info"]["role"] == "user" && tx.message_assignment(mid)?.is_none() {
                        tx.defer_native_input(mid, value, true)?;
                    } else {
                        super::subscribe::record_message(tx, value, false, None)?;
                    }
                }
                rows.iter()
                    .enumerate()
                    .map(|(position, (mid, _))| {
                        // The write is undone, so nothing is stored for a row the host
                        // couldn't be told the number of.
                        let a = tx.message_assignment(mid)?.ok_or_else(|| {
                            store::entries::refusal(EntryError::Unnumbered {
                                position,
                                mid: (*mid).to_owned(),
                            })
                        })?;
                        Ok(Assigned {
                            mid: a.mid,
                            ordinal: a.ordinal,
                        })
                    })
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(unreadable!())?;
        for mid in retired {
            self.finish_display(session_ref, &mid, &Value::Null);
        }
        self.store
            .write(session_ref, |tx| tx.put_session(&session, now))
            .map_err(unreadable!())?;
        self.observe_locked(session_ref, guard).await;
        self.store.window_changed(session_ref);
        Ok(BatchAck {
            staged,
            reopen: staged,
            assigned,
            ..Default::default()
        })
    }

    /// Unfinished sources have no ordinal. Point reads validate only those sources; the
    /// replacement history still comes only from the rows the resync carries. `kept`
    /// are the ids of the rows the resync stores. Each live source still unfinished is
    /// returned with the id it was read back under.
    async fn revert_sources(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        kept: &[String],
    ) -> Result<(Vec<String>, Vec<(String, Value)>), &'static str> {
        let kept: std::collections::BTreeSet<&str> = kept.iter().map(String::as_str).collect();
        let sources = self
            .store
            .snapshot(session_ref, |tx| {
                tx.live_source_mids()?
                    .into_iter()
                    .map(|mid| Ok((tx.message_assignment(&mid)?.is_some(), mid)))
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(unreadable!())?;
        let mut retired = Vec::new();
        let mut live = Vec::new();
        for (assigned, mid) in sources {
            if kept.contains(mid.as_str()) {
                continue;
            }
            if assigned {
                retired.push(mid);
                continue;
            }
            let host = session.host.as_ref().ok_or("host_missing")?;
            match self
                .host_for(session)
                .map_err(|_| "host_missing")?
                .message(&session.key, &host.id, &mid)
                .await
                .map_err(|_| "live_source_unreadable")?
            {
                Some(raw) => live.push((
                    mid,
                    serde_json::from_str(raw.get()).map_err(|_| "invalid_message")?,
                )),
                None => retired.push(mid),
            }
        }
        Ok((retired, live))
    }
}

/// What the host's server says about an undo's candidate cut: the driver answers from the
/// server's API, a test from its fixture. See [`Runner::undo_in_place`].
#[async_trait::async_trait]
pub(crate) trait UndoWitness: Send + Sync {
    /// Whether the server still holds message `mid`.
    async fn holds(&self, mid: &str) -> Result<bool, String>;
    /// The ids the server lists right after the survivor in its newest-first order, that
    /// is, the messages just older than it: about one page of them. The flag is `true`
    /// when they run to the session's first message.
    async fn listed_older(&self) -> Result<(Vec<String>, bool), String>;
}

/// How [`Runner::undo_in_place`] dealt with an undo.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Undo {
    /// The removed entries were cut from the end of the session's history line.
    Cut,
    /// The line changed while the cut was being checked: a later pass tries again.
    Retry,
    /// The cut isn't a clean cut of the line's newest entries, or can't be made in place,
    /// for the reason named: the survivors are kept by copying them to a new line
    /// ([`Runner::keep_surviving_history`]).
    Copy(&'static str),
}

impl Runner {
    /// The host removed the session's newest messages (a person undid turns), and
    /// `survivor` is the first message the runner stored that a walk of the host's
    /// messages, newest first, met (`None` when the walk met none). When the runner's
    /// entries after the kept ones are exactly the ones removed, they are cut from the end
    /// of the session's current history line, with everything stored only about them, and
    /// the history version rises in place (`store::truncate`). The work is proportional to
    /// what was removed.
    ///
    /// The runner can store messages in another order than the host lists them (a prompt
    /// delivered while its reply was being written), so the survivor alone doesn't say
    /// where the removal starts. The cut keeps every entry up to the highest-numbered
    /// stored message among the survivor and the host's messages just older than it (about
    /// a page of them, from `witness`), and is then checked against the host: every host
    /// message the runner numbered after the cut must be gone from the host and the
    /// survivor still there, and every host message the runner numbered from the lowest
    /// of those stored messages up to the cut (from the first, when the host's page runs
    /// to the session's start) must be among them. Anything else is [`Undo::Copy`].
    pub(crate) async fn undo_in_place(
        &self,
        session_ref: &str,
        survivor: Option<&str>,
        witness: &dyn UndoWitness,
    ) -> Result<Undo, &'static str> {
        let session = self
            .session(session_ref)
            .map_err(unreadable!())?
            .ok_or("session_missing")?;
        let lineage = session.lineage;
        let unchecked = |_| "undo_check_unreadable";
        let plan = match survivor {
            Some(survivor) => {
                let (listed, complete) = witness.listed_older().await.map_err(unchecked)?;
                self.store
                    .snapshot(session_ref, |tx| {
                        plan_cut(tx, &lineage, survivor, &listed, complete)
                    })
                    .map_err(unreadable!())?
            }
            // The walk read the host's whole list and met no message the runner stored:
            // every entry is gone, which the walk already checked one by one.
            None => self
                .store
                .snapshot(session_ref, |tx| {
                    let catalog = tx.entry_catalog(&lineage)?;
                    let keep_end = catalog.first_ordinal;
                    if keep_end >= catalog.end {
                        return Ok(Err("nothing_removed"));
                    }
                    if let Some(reason) = tx.line_cut_unfit(&lineage, keep_end)? {
                        return Ok(Err(reason));
                    }
                    let cut = store::truncate::LineCut {
                        lineage: lineage.clone(),
                        end: catalog.end,
                        keep_end,
                    };
                    Ok(Ok((cut, Vec::new())))
                })
                .map_err(unreadable!())?,
        };
        let (cut, above) = match plan {
            Ok(plan) => plan,
            Err(reason) => return Ok(Undo::Copy(reason)),
        };
        if let Some(survivor) = survivor {
            for entry in above.iter().filter(|entry| entry.host) {
                if witness.holds(&entry.mid).await.map_err(unchecked)? {
                    return Ok(Undo::Copy("kept_message_after_cut"));
                }
            }
            // The host has changed again since the walk: the next pass looks again.
            if !witness.holds(survivor).await.map_err(unchecked)? {
                return Ok(Undo::Retry);
            }
        }
        let mut guard = Some(self.bridge_lock(session_ref).await?);
        let now = self.now();
        let outcome = self
            .store
            .write(session_ref, |tx| {
                let outcome = tx.truncate_line(&cut, now)?;
                if matches!(outcome, store::truncate::CutOutcome::Cut(_)) {
                    // The cut raised the history version and changed nothing before
                    // `keep_end`: a history cursor anchored before it still holds.
                    tx.note_history_rewrite(Some(cut.keep_end))?;
                }
                Ok(outcome)
            })
            .map_err(unreadable!())?;
        match outcome {
            store::truncate::CutOutcome::Cut(_) => {}
            store::truncate::CutOutcome::Moved => return Ok(Undo::Retry),
            store::truncate::CutOutcome::Unfit(reason) => return Ok(Undo::Copy(reason)),
        }
        self.observe_locked(session_ref, &mut guard).await;
        self.store.window_changed(session_ref);
        Ok(Undo::Cut)
    }
}

/// The cut [`Runner::undo_in_place`] makes of `lineage` for `survivor`, and the entries
/// it removes, or why it can't make one. `listed` are the ids the host lists just older
/// than the survivor, and `complete` says whether they run to the session's start.
fn plan_cut(
    tx: &store::Tx<'_>,
    lineage: &str,
    survivor: &str,
    listed: &[String],
    complete: bool,
) -> rusqlite::Result<
    Result<(store::truncate::LineCut, Vec<store::truncate::LineEntry>), &'static str>,
> {
    let catalog = tx.entry_catalog(lineage)?;
    let Some(at) = tx.line_ordinal(lineage, survivor)? else {
        return Ok(Err("survivor_not_on_line"));
    };
    let (mut top, mut lowest, mut stored) = (at, at, 1usize);
    for mid in listed {
        if let Some(ordinal) = tx.line_ordinal(lineage, mid)? {
            top = top.max(ordinal);
            lowest = lowest.min(ordinal);
            stored += 1;
        }
    }
    let keep_end = top + 1;
    if keep_end >= catalog.end {
        return Ok(Err("nothing_removed"));
    }
    if let Some(reason) = tx.line_cut_unfit(lineage, keep_end)? {
        return Ok(Err(reason));
    }
    // Messages the runner and the host order differently sit close together, so the page
    // just older than the survivor holds every one the cut could split off. A page that
    // holds no stored message says nothing about them.
    let from = match (complete, stored) {
        (true, _) => catalog.first_ordinal,
        (false, 1) => return Ok(Err("no_stored_message_listed_before_survivor")),
        (false, _) => lowest,
    };
    let kept: std::collections::BTreeSet<&str> = listed
        .iter()
        .map(String::as_str)
        .chain([survivor])
        .collect();
    // A host entry numbered in that range but not listed was removed, though the cut
    // keeps it. More of them than were listed means at least one wasn't.
    let numbered = tx.host_entries_between(lineage, from, keep_end, kept.len() + 1)?;
    if numbered.len() > kept.len()
        || numbered
            .iter()
            .any(|entry| !kept.contains(entry.mid.as_str()))
    {
        return Ok(Err("stored_message_missing_before_cut"));
    }
    let above = tx.line_entries_from(lineage, keep_end)?;
    let cut = store::truncate::LineCut {
        lineage: lineage.to_owned(),
        end: catalog.end,
        keep_end,
    };
    Ok(Ok((cut, above)))
}

/// The messages that survived a host's rewrite of a session's history: the rows the host
/// still holds, or the session's first so many entries as the runner holds them.
enum Survivors {
    Rows(Vec<Value>),
    Prefix(usize),
}

/// A host's rewrite of a session's history after its first `count` entries, taken in
/// with the messages that follow ([`Runner::replace_after_prefix`]).
pub(super) struct PrefixRewrite {
    pub(super) count: usize,
    /// The id each message was stored under before the host's ids changed, by its id now.
    pub(super) earlier_ids: std::collections::BTreeMap<String, String>,
}

/// The steps of [`Runner::replace_after_prefix`]'s one write, after each of which a test
/// can interrupt it ([`rewrite_step`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum RewriteStep {
    /// The session moved to a line holding only the survivors.
    Moved,
    /// Steps counted under their earlier ids were marked counted under their ids now.
    Rekeyed,
    /// The messages after the survivors were stored.
    Stored,
    /// Everything else the intake records was written; the commit comes next.
    Finished,
}

/// For tests: rewrites to interrupt, by session and step. An interrupted write fails
/// there, as a module stopped mid-write does, and its transaction commits nothing.
#[cfg(test)]
pub(crate) static INTERRUPT_REWRITE: std::sync::Mutex<
    std::collections::BTreeSet<(String, RewriteStep)>,
> = std::sync::Mutex::new(std::collections::BTreeSet::new());

/// For tests: how many times each session's rewrite reached each step.
#[cfg(test)]
pub(crate) static REWRITE_STEPS: std::sync::Mutex<
    std::collections::BTreeMap<(String, RewriteStep), u64>,
> = std::sync::Mutex::new(std::collections::BTreeMap::new());

/// A rewrite's write reached `step`: a test may stop it there.
pub(super) fn rewrite_step(session_ref: &str, step: RewriteStep) -> rusqlite::Result<()> {
    let _ = (session_ref, step);
    #[cfg(test)]
    {
        let key = (session_ref.to_owned(), step);
        *REWRITE_STEPS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(key.clone())
            .or_default() += 1;
        if INTERRUPT_REWRITE
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(&key)
        {
            return Err(rusqlite::Error::InvalidParameterName(format!(
                "{INTERRUPTED} {step:?}"
            )));
        }
    }
    Ok(())
}

/// How [`rewrite_step`] names the interruption it makes.
const INTERRUPTED: &str = "rewrite interrupted after";

/// Whether a failed write's `detail` is a test's interruption of a rewrite
/// ([`rewrite_step`]): the module counts as stopped there, as by a crash, so nothing
/// records the failure. Never in a build that isn't a test.
pub(super) fn rewrite_interrupted(detail: &str) -> bool {
    cfg!(test) && detail.contains(INTERRUPTED)
}

/// A session's move to a new history line holding only the messages that survived a
/// host's rewrite, read and planned with no write made: [`SurvivorMove::write`] makes it,
/// in whatever transaction the caller runs it.
pub(super) struct SurvivorMove {
    /// The session as the move leaves it: on its new line, one generation on.
    pub(super) session: SessionRecord,
    /// The line the session leaves, its entries as they were, and the survivors' bodies.
    snapshot: store::transcript::FullSnapshot,
    /// The run each survivor belongs to, position for position.
    attribution: Vec<Option<String>>,
    /// The survivors' ids.
    kept: std::collections::BTreeSet<String>,
    /// The entries the move removes from the line, by id.
    removed: std::collections::BTreeMap<String, RemovedEntry>,
    /// The new line's first retained number: the old line's compaction cut's, else its
    /// first survivor's.
    window_first: u64,
    /// The run of the newest survivor, if it belongs to one.
    newest_kept_run: Option<String>,
    now: u64,
}

/// What an entry a [`SurvivorMove`] removes held that the same message keeps when it is
/// stored again after the survivors.
pub(super) struct RemovedEntry {
    /// The run it belonged to, if any.
    pub(super) run_id: Option<String>,
    /// When the runner first stored it.
    pub(super) written_at: u64,
    /// How it was delivered, as its entry recorded when the runner first stored it.
    pub(super) delivered_as: Option<String>,
}

impl SurvivorMove {
    /// Move the session to its new line: the survivors are copied there under their
    /// numbers, every number the new line doesn't hold is forgotten, and the session
    /// record names the new line, which raises its history version once.
    pub(super) fn write(&self, tx: &mut store::Tx<'_>) -> rusqlite::Result<()> {
        let (session, old) = (&self.session, &self.snapshot.lineage);
        let mut runs = Vec::<RunRecord>::new();
        for id in self
            .attribution
            .iter()
            .flatten()
            .collect::<std::collections::BTreeSet<_>>()
        {
            if let Some(run) = tx.run_state(id)? {
                runs.push(run);
            }
        }
        tx.retarget_lineage(old, &session.lineage)?;
        tx.finish_output_ref_request("")?;
        for entry in &self.snapshot.entries {
            if !self.kept.contains(&entry.mid) {
                tx.remove_output_refs(&entry.mid)?;
            }
        }
        tx.put_transcript(session, &self.snapshot, &self.attribution, &runs, None)?;
        // The removed entries' numbers are unknown from here on, as after a cut in
        // place: a host that sends one of them again gets it stored as a new entry.
        tx.forget_numbers_off_line(&session.lineage)?;
        tx.put_session(session, self.now)?;
        // The new line's first stream event: a subscription `from: "start"`
        // begins here, so no event of a removed message replays to it.
        tx.event(json!({"event":"lineage_changed","lineage_id":session.lineage}));
        Ok(())
    }

    /// The entry `mid` the move removes from the line, or `None` when it removes none.
    pub(super) fn removed(&self, mid: &str) -> Option<&RemovedEntry> {
        self.removed.get(mid)
    }

    /// The run of the newest entry the new line holds, as
    /// [`store::Tx::newest_entry_run`] reads it once the move is written.
    pub(super) fn newest_kept_run(&self) -> Option<String> {
        self.newest_kept_run.clone()
    }

    /// Whether the move forgets the number `ordinal` the lifetime index holds for `mid`
    /// ([`store::Tx::forget_numbers_off_line`]): `mid` isn't a survivor, and the number
    /// is at or above the new line's retained window. Such a message is new again once
    /// the move is written.
    pub(super) fn forgets(&self, mid: &str, ordinal: u64) -> bool {
        !self.kept.contains(mid) && ordinal >= self.window_first
    }
}

impl Runner {
    /// The host removed messages the runner held (a person undid turns), and `rows` are
    /// the session's messages that survived, oldest first: each one a message the runner
    /// already stored, ending with the newest survivor. The session moves to a new history
    /// line holding only those, under their numbers, which raises its history version, so
    /// a reader's pages and cursors from before the removal expire and a removed message's
    /// number is unknown until a new message takes it. Messages newer than the survivors
    /// are stored afterwards by the usual intake.
    pub(crate) async fn keep_surviving_history(
        &self,
        session_ref: &str,
        rows: Vec<Value>,
    ) -> Result<(), &'static str> {
        self.keep_survivors(session_ref, Survivors::Rows(rows))
            .await
    }

    /// [`Self::keep_surviving_history`] for a host that rewrote its history after the
    /// session's first `count` entries: those survive, the rest are gone. Claude Code
    /// does this when it merges an interrupted prompt with the record of the interruption
    /// into one message, and its follower takes the messages after the survivors in with
    /// the same write ([`Self::replace_after_prefix`]); this move alone is the reference
    /// the undo tests compare a cut in place with. The survivors are the entries the
    /// runner holds, read back with the ids they are indexed under, so a session whose
    /// bodies name no id keeps them.
    #[cfg(test)]
    pub(crate) async fn keep_surviving_prefix(
        &self,
        session_ref: &str,
        count: usize,
    ) -> Result<(), &'static str> {
        self.keep_survivors(session_ref, Survivors::Prefix(count))
            .await
    }

    /// [`Self::keep_surviving_prefix`] and the intake of `batch`, the messages that now
    /// follow the survivors, in one write ([`Self::batch_locked_after_prefix`]): a reader
    /// sees either the history as it was or the whole history the host now holds, never
    /// the survivors alone, and an interrupted attempt changes nothing.
    ///
    /// `earlier_ids` maps the id of each message in `batch` that the host once named
    /// otherwise to that earlier id: Claude Code's answers were stored under their content
    /// hash before they were stored under their provider message id. A message stored
    /// again keeps the run its removed entry had, and a model step counted under its
    /// earlier id isn't counted again. `read_at` is where the hand-outs of calls stood when
    /// the host began reading the rows ([`Self::batch_read_at`]).
    pub(crate) async fn replace_after_prefix(
        &self,
        session_ref: &str,
        count: usize,
        batch: Batch,
        earlier_ids: std::collections::BTreeMap<String, String>,
        read_at: super::DispatchMark,
    ) -> Result<BatchAck, &'static str> {
        let mut guard = Some(self.bridge_lock(session_ref).await?);
        self.batch_locked_after_prefix(
            session_ref,
            PrefixRewrite { count, earlier_ids },
            batch,
            &mut guard,
            read_at,
        )
        .await
    }

    async fn keep_survivors(
        &self,
        session_ref: &str,
        survivors: Survivors,
    ) -> Result<(), &'static str> {
        let mut guard = Some(self.bridge_lock(session_ref).await?);
        let session = self
            .session(session_ref)
            .map_err(unreadable!())?
            .ok_or("session_missing")?;
        let moving = self.plan_survivors(session_ref, session, survivors).await?;
        self.store
            .write(session_ref, |tx| moving.write(tx))
            .map_err(unreadable!())?;
        self.observe_locked(session_ref, &mut guard).await;
        self.store.window_changed(session_ref);
        Ok(())
    }

    /// Plan the move of `session` to a new history line holding only its first `count`
    /// entries, for a write that also stores the messages after them
    /// ([`Self::batch_locked_after_prefix`]). The caller holds the session's bridge lock.
    pub(super) async fn plan_surviving_prefix(
        &self,
        session_ref: &str,
        session: SessionRecord,
        count: usize,
    ) -> Result<SurvivorMove, &'static str> {
        self.plan_survivors(session_ref, session, Survivors::Prefix(count))
            .await
    }

    /// Read what moving `session` to a new line holding only `survivors` needs, with no
    /// write made yet: [`SurvivorMove::write`] makes the move.
    async fn plan_survivors(
        &self,
        session_ref: &str,
        mut session: SessionRecord,
        survivors: Survivors,
    ) -> Result<SurvivorMove, &'static str> {
        let old = session.lineage.clone();
        let (entries, cut) = self
            .store
            .snapshot(session_ref, |tx| {
                Ok((tx.full_entry_index(&old)?.entries, tx.window_cut(&old)?))
            })
            .map_err(unreadable!())?;
        let now = self.now();
        let (raws, mids, written_at): (Vec<String>, Vec<String>, Vec<u64>) = match survivors {
            Survivors::Rows(rows) => (
                rows.iter().map(Value::to_string).collect(),
                Vec::new(),
                rows.iter()
                    .map(|row| super::read::written_at(&row["time"], now))
                    .collect(),
            ),
            Survivors::Prefix(count) => {
                // Read from the harness with no store connection held; each body is
                // checked against the digest its index row took at intake.
                let ((), kept) = self
                    .store
                    .entries_later(session_ref, false, |tx| {
                        let index = tx.full_entry_index(&old)?.entries;
                        Ok(((), index.into_iter().take(count).collect()))
                    })
                    .await
                    .map_err(unreadable!())?;
                (
                    kept.iter().map(|entry| entry.raw.clone()).collect(),
                    kept.iter().map(|entry| entry.mid.clone()).collect(),
                    kept.iter().map(|entry| entry.written_at).collect(),
                )
            }
        };
        let parsed = if mids.is_empty() {
            super::read::parse_rows(
                raws.iter()
                    .map(|raw| {
                        serde_json::value::RawValue::from_string(raw.clone()).expect("batch JSON")
                    })
                    .collect(),
            )
        } else {
            super::read::parse_indexed(
                mids.iter()
                    .zip(&raws)
                    .map(|(mid, raw)| {
                        (
                            mid.clone(),
                            serde_json::value::RawValue::from_string(raw.clone())
                                .expect("stored JSON"),
                        )
                    })
                    .collect(),
            )
        };
        // A surviving message keeps the run it belonged to.
        let owners: std::collections::BTreeMap<_, _> = entries
            .iter()
            .filter_map(|entry| Some((entry.mid.clone(), entry.run_id.clone()?)))
            .collect();
        let attribution = super::read::attribute(&parsed, &owners);
        let kept: std::collections::BTreeSet<String> =
            parsed.iter().map(|row| row.id.clone()).collect();
        let survivors = entries.iter().filter(|entry| kept.contains(&entry.mid));
        let window_first = match &cut {
            Some(cut) => cut.first_ordinal,
            None => survivors
                .clone()
                .map(|entry| entry.ordinal)
                .min()
                .unwrap_or(1),
        };
        let newest_kept_run = survivors
            .max_by_key(|entry| entry.ordinal)
            .and_then(|entry| entry.run_id.clone());
        let removed = entries
            .iter()
            .filter(|entry| !kept.contains(&entry.mid))
            .map(|entry| {
                (
                    entry.mid.clone(),
                    RemovedEntry {
                        run_id: entry.run_id.clone(),
                        written_at: entry.written_at,
                        delivered_as: entry.delivered_as.clone(),
                    },
                )
            })
            .collect();
        session.lineage_generation = session
            .lineage_generation
            .max(self.store.lineage_floor())
            .saturating_add(1);
        session.lineage = lineage_id(session_ref, session.lineage_generation);
        Ok(SurvivorMove {
            session,
            snapshot: store::transcript::FullSnapshot {
                cut,
                written_at,
                history: raws,
                mids,
                entries,
                lineage: old,
            },
            attribution,
            kept,
            removed,
            window_first,
            newest_kept_run,
            now,
        })
    }

    /// A restore of an older store: the session moves to a new history line, which
    /// raises its history version, so a reader's pages from before the restore reload.
    pub(crate) fn continue_after_restore(
        &self,
        lost: &crate::high_water::runner_state::LostSession,
    ) -> Result<(), Error> {
        let Some(mut session) = self.session(&lost.session).map_err(|e| e.message)? else {
            return Ok(());
        };
        // An expired session's content is erased and its line retired, and its next
        // send starts a fresh line anyway. There is nothing to continue, and a write to
        // the retired line would be refused, stopping the module at every start.
        if session.expired_at.is_some() {
            return Ok(());
        }
        let generation = session
            .lineage_generation
            .max(self.store.lineage_floor())
            .saturating_add(1);
        session.lineage_generation = generation;
        session.restore_recovery = true;
        self.move_lineage(
            &lost.session,
            &mut session,
            lineage_id(&lost.session, generation),
        )
    }

    /// Move the session to a new history line id, keeping its stored entries. The
    /// store raises the session's history version with the move.
    pub(super) fn move_lineage(
        &self,
        session_ref: &str,
        session: &mut SessionRecord,
        lineage: String,
    ) -> Result<(), Error> {
        let old = std::mem::replace(&mut session.lineage, lineage);
        let now = self.now();
        let new = session.lineage.clone();
        self.store.write(session_ref, |tx| {
            tx.copy_lineage(&old, &new)?;
            // Every send and run of the old line, and every tool-result landing still
            // waiting on it, moves with it in SQL: no record is decoded, however many the
            // session gathered over its life.
            tx.retarget_lineage(&old, &new)?;
            tx.put_session(&*session, now)?;
            Ok(())
        })?;
        Ok(())
    }

    /// Erase the session's window bookkeeping and compaction state with its content. The
    /// session's history-version floor is raised past every version it served, so a
    /// session that comes back under the same id never reuses one.
    pub(super) fn erase_compaction(&self, session_ref: &str, served: u64) -> bool {
        self.resync_windows
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref);
        if let Some(compaction) = self.compaction() {
            if let Err(error) = compaction.sessions.erase(session_ref, served) {
                tracing::warn!(target: "runner", reason = "erase_failed", error = %error, "compaction records were not erased");
                return false;
            }
        }
        true
    }

    /// The first history version a newly created record of `session_ref` takes: past
    /// every version an earlier record under that id served.
    pub(super) fn history_floor(&self, session_ref: &str) -> u64 {
        self.compaction()
            .and_then(|compaction| compaction.sessions.history_floor(session_ref).ok())
            .unwrap_or(0)
    }
}

#[cfg(test)]
mod cursor_tests {
    use super::*;
    use crate::runner::tests::{fixture, owner};

    /// The host's answers to an undo's checks: it lists the message ids it holds, oldest
    /// first with the survivor last, and holds nothing else.
    struct Listed(Vec<String>);

    #[async_trait::async_trait]
    impl UndoWitness for Listed {
        async fn holds(&self, mid: &str) -> Result<bool, String> {
            Ok(self.0.iter().any(|id| id == mid))
        }
        async fn listed_older(&self) -> Result<(Vec<String>, bool), String> {
            Ok((self.0.iter().rev().skip(1).cloned().collect(), true))
        }
    }

    /// An undo cut in place raises the history version but changes nothing before the
    /// cut, so a history cursor anchored there still pages on.
    #[tokio::test]
    async fn an_undo_cut_in_place_keeps_a_cursor_anchored_before_the_cut() {
        let f = fixture();
        let key = owner().session_ref().unwrap();
        for id in ["first", "second", "third"] {
            f.call(
                &owner(),
                "session.send",
                json!({"prompt": id, "send_id": id,
                    "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
            )
            .await
            .unwrap();
            f.host.answer(&f.host.only(), &format!("{id} answer"));
            f.observe(&key).await;
        }
        let first = f
            .call(
                &owner(),
                "session.history",
                json!({"from_ordinal": 1, "limit": 2}),
            )
            .await
            .unwrap();
        let newer = first["newer"].clone();
        let all = f
            .call(&owner(), "session.history", json!({"limit": 50}))
            .await
            .unwrap();
        let mids: Vec<String> = all["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["mid"].as_str().unwrap().to_owned())
            .collect();
        assert!(mids.len() >= 6, "{all}");
        let kept = mids[..mids.len() - 2].to_vec();
        let survivor = kept.last().unwrap().clone();
        assert_eq!(
            f.runner
                .undo_in_place(&key, Some(&survivor), &Listed(kept))
                .await
                .unwrap(),
            Undo::Cut
        );
        let page = f
            .call(
                &owner(),
                "session.history",
                json!({"cursor": newer, "limit": 2}),
            )
            .await
            .unwrap();
        let ordinals: Vec<u64> = page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["ordinal"].as_u64().unwrap())
            .collect();
        assert_eq!(ordinals, [3, 4], "{page}");
    }
}

#[cfg(test)]
mod move_tests {
    use super::*;
    use crate::runner::tests::{fixture, owner};

    /// Moving a session to a new history line (as a restored store's sessions are)
    /// moves every send and run with it in SQL, without decoding the record of each
    /// send and run the session ever had.
    #[tokio::test]
    async fn a_move_to_a_new_line_decodes_no_send_or_run() {
        let f = fixture();
        let key = owner().session_ref().unwrap();
        for id in ["first", "second", "third"] {
            f.call(
                &owner(),
                "session.send",
                json!({"prompt": id, "send_id": id,
                    "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
            )
            .await
            .unwrap();
            f.host.answer(&f.host.only(), &format!("{id} answer"));
            f.observe(&key).await;
        }
        let mut session = f.runner.session(&key).unwrap().unwrap();
        let line = format!("{}-moved", session.lineage);
        crate::runner::store::records::take_cost();
        f.runner
            .move_lineage(&key, &mut session, line.clone())
            .unwrap();
        let cost = crate::runner::store::records::take_cost();
        assert_eq!(
            cost.decoded,
            [0, 0, 0],
            "send, run and call records decoded"
        );
        let (sends, runs): (Vec<SendRecord>, Vec<RunRecord>) = f
            .runner
            .store
            .snapshot(&key, |tx| Ok((tx.sends()?, tx.runs()?)))
            .unwrap();
        assert_eq!(sends.len(), 3);
        assert!(!runs.is_empty());
        assert!(sends.iter().all(|send| send.lineage == line), "{sends:?}");
        assert!(runs.iter().all(|run| run.lineage == line));
    }
}
