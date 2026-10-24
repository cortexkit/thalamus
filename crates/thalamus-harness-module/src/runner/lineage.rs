//! Exceptional window replacement uses only the array supplied by the plugin.
use super::*;
use crate::bridge::shim_v4::{Assigned, Batch, BatchAck};
use store::window::{CutHead, WindowCut};

const UNREADABLE: &str = "window_unreadable";

pub(super) struct ResyncWindow {
    id: String,
    lineage: String,
    messages: Vec<Value>,
    touched: std::time::Instant,
}

struct PreparingCut<'a> {
    active: &'a Mutex<std::collections::BTreeSet<String>>,
    session: String,
}
impl Drop for PreparingCut<'_> {
    fn drop(&mut self) {
        self.active
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.session);
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct PreparedCut {
    parent: String,
    version: u64,
    cut_id: String,
    session: SessionRecord,
    cut: WindowCut,
    pair: [Value; 2],
    view: Value,
    ready: bool,
}

impl Runner {
    /// Prepare the next lineage without changing what an in-flight request sees.
    /// Provider calls finish here, before a transform can attempt marker installation.
    pub(super) async fn prepare_cut(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        rendered: &crate::compaction::service::Rendered,
    ) -> Result<(), &'static str> {
        let Some(compaction) = self.compaction() else {
            return Ok(());
        };
        let Some((version, cut_id, through)) =
            compaction.marker_due(session_ref).map_err(|_| UNREADABLE)?
        else {
            return Ok(());
        };
        if !self
            .preparing_cuts
            .lock()
            .map_err(|_| UNREADABLE)?
            .insert(session_ref.into())
        {
            return Ok(());
        }
        let _preparing = PreparingCut {
            active: &self.preparing_cuts,
            session: session_ref.into(),
        };
        let guard = self.lock(session_ref).await;
        if self
            .session(session_ref)
            .map_err(|_| UNREADABLE)?
            .is_none_or(|current| current.lineage != session.lineage)
        {
            return Ok(());
        }
        let prior = self
            .store
            .snapshot(session_ref, |tx| tx.prepared_cut::<PreparedCut>())
            .map_err(|_| UNREADABLE)?;
        if prior
            .as_ref()
            .is_some_and(|pending| pending.parent == session.lineage && pending.version == version)
        {
            let mut pending = prior.expect("matching prepared cut");
            if pending.ready
                || pending.session.setup_lineage.as_deref() == Some(&pending.session.lineage)
            {
                return Ok(());
            }
            drop(guard);
            return self.finish_cut_setup(session_ref, &mut pending).await;
        }
        let source = self
            .compaction_source(session_ref, session)
            .map_err(|_| UNREADABLE)?;
        let Some(host) = &session.host else {
            return Ok(());
        };
        let tail = source.host_after(through).map_err(|_| UNREADABLE)?;
        let Some((marker, summary)) = source
            .marker_pair(&host.native_id.0, tail.as_deref(), self.now())
            .map_err(|_| UNREADABLE)?
        else {
            return Ok(());
        };
        let first_mid = tail.unwrap_or_default();
        let (entry, first) = self
            .store
            .snapshot(session_ref, |tx| {
                Ok((
                    tx.entry_at(&session.lineage, through)?
                        .ok_or(rusqlite::Error::InvalidQuery)?,
                    tx.message_assignment(&first_mid)?
                        .map_or(through + 1, |entry| entry.ordinal),
                ))
            })
            .map_err(|_| UNREADABLE)?;
        let checkpoint = compaction
            .numbering(
                &super::compaction::lineage_of(session_ref, session, source.as_ref()),
                true,
            )
            .map_err(|_| UNREADABLE)?
            .map_or(0, |numbers| numbers.highest());
        let cut = WindowCut {
            first_ordinal: first,
            first_mid,
            mid: marker["info"]["id"]
                .as_str()
                .ok_or("marker_id_missing")?
                .into(),
            summary_mid: summary["info"]["id"]
                .as_str()
                .ok_or("marker_id_missing")?
                .into(),
            digest: store::transcript::digest(&marker),
            head: Some(CutHead {
                mid: entry.mid,
                digest: {
                    let raw: Value = serde_json::from_str(&entry.raw).map_err(|_| UNREADABLE)?;
                    let exposed = crate::compaction::opencode::exposed(&raw, entry.tag_rendered)
                        .unwrap_or(raw);
                    thalamus_runner_core::compaction::notice::message_digest(&exposed)
                },
                written_at: entry.written_at,
                lineage: session.lineage.clone(),
                through_ordinal: through,
                checkpoint,
            }),
        };
        let mut next = session.clone();
        next.lineage_generation = next
            .lineage_generation
            .max(self.store.lineage_floor())
            .max(
                prior
                    .as_ref()
                    .map_or(0, |pending| pending.session.lineage_generation),
            )
            .saturating_add(1);
        next.lineage = super::compaction::lineage_id(session_ref, next.lineage_generation);
        next.descends_from = Some(crate::compaction::contract::lineage::DescendsFrom::new(
            &session.lineage,
            through,
        ));
        self.store
            .write(session_ref, |tx| {
                tx.copy_lineage(&session.lineage, &next.lineage)?;
                if let Some(prior) = &prior {
                    tx.discard_prepared_lineage(&prior.session.lineage)?;
                }
                tx.advance_window(&next.lineage, &cut)
            })
            .map_err(|_| UNREADABLE)?;
        let mut edits = rendered.edits.clone();
        for edit in &mut edits {
            match edit {
                crate::bridge::shim::Edit::Replace { from, to, .. }
                | crate::bridge::shim::Edit::Drop { from, to } => {
                    *from = (*from).max(cut.first_ordinal);
                    *to = (*to).max(cut.first_ordinal);
                }
                _ => {}
            }
        }
        let mut pending = PreparedCut {
            parent: session.lineage.clone(),
            version,
            cut_id,
            session: next,
            cut,
            pair: [marker, summary],
            view: json!({"view_version":super::tool_result::version(&edits),"edits":edits}),
            ready: false,
        };
        self.store
            .write(session_ref, |tx| tx.put_prepared_cut(&pending))
            .map_err(|_| UNREADABLE)?;
        drop(guard);
        self.finish_cut_setup(session_ref, &mut pending).await
    }

    async fn finish_cut_setup(
        &self,
        session_ref: &str,
        pending: &mut PreparedCut,
    ) -> Result<(), &'static str> {
        pending.ready = self
            .ensure_setup(session_ref, &mut pending.session)
            .await
            .is_ok();
        let _guard = self.lock(session_ref).await;
        if self
            .session(session_ref)
            .map_err(|_| UNREADABLE)?
            .is_none_or(|current| current.lineage != pending.parent)
        {
            return Ok(());
        }
        self.store
            .write(session_ref, |tx| {
                tx.put_prepared_cut(&pending)?;
                let (_, mut state) = tx.transport()?;
                state["cut_ready"] = json!(pending.ready);
                state["view_dirty"] = json!(!pending.ready);
                tx.put_transport(&state)
            })
            .map_err(|_| UNREADABLE)?;
        Ok(())
    }

    /// The caller is paused in the transform hook. Failure leaves the current
    /// lineage and its rendered view intact so the request can proceed uncut.
    pub(super) async fn activate_cut(&self, session_ref: &str) -> Result<Value, &'static str> {
        let Some(_guard) = self.try_lock(session_ref) else {
            return Ok(json!({"nothing":true}));
        };
        let current = self
            .session(session_ref)
            .map_err(|_| UNREADABLE)?
            .ok_or("session_missing")?;
        let Some(mut pending) = self
            .store
            .snapshot(session_ref, |tx| tx.prepared_cut::<PreparedCut>())
            .map_err(|_| UNREADABLE)?
        else {
            return Ok(json!({"nothing":true}));
        };
        if !pending.ready || pending.parent != current.lineage {
            return Ok(json!({"nothing":true}));
        }
        let host = current.host.as_ref().ok_or("host_missing")?;
        let written = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            self.host
                .write_marker(&current.key, &host.id, &pending.pair),
        )
        .await;
        if !matches!(written, Ok(Ok(()))) {
            return Ok(json!({"nothing":true}));
        }
        let compaction = self.compaction().ok_or("compaction_missing")?;
        if let Some(numbers) = compaction.current_numbering(session_ref, &current.lineage) {
            if let Some(head) = pending.cut.head.as_mut() {
                head.checkpoint = numbers.highest();
            }
        }
        let checkpoint = pending
            .cut
            .head
            .as_ref()
            .ok_or("cut_head_missing")?
            .checkpoint;
        compaction
            .restart_numbering(session_ref, checkpoint)
            .map_err(|_| UNREADABLE)?;
        self.store
            .write(session_ref, |tx| {
                tx.copy_lineage_tail(&current.lineage, &pending.session.lineage)?;
                tx.set_window_cut(&pending.session.lineage, Some(&pending.cut))?;
                tx.retarget_lineage(&current.lineage, &pending.session.lineage)?;
                tx.begin_cut_transition(&current.lineage, &pending.session.lineage)?;
                tx.put_cut_session(&pending.session, self.now())?;
                tx.put_transport(&json!({"lineage":pending.session.lineage,"cut_ready":false}))?;
                tx.put_view(&pending.session.lineage, &pending.view)?;
                tx.clear_prepared_cut()?;
                tx.event(json!({"event":"lineage_changed","lineage_id":pending.session.lineage}));
                Ok(())
            })
            .map_err(|_| UNREADABLE)?;
        compaction
            .marker_written(
                session_ref,
                pending.version,
                &pending.cut_id,
                Some(crate::compaction::opencode::WrittenMarker {
                    through_ordinal: pending.cut.head.as_ref().unwrap().through_ordinal,
                    compaction_mid: pending.cut.mid,
                    summary_mid: pending.cut.summary_mid,
                    tail_mid: Some(pending.cut.first_mid),
                }),
            )
            .map_err(|_| UNREADABLE)?;
        drop(_guard);
        let runner = self.self_ref.clone();
        let changed = session_ref.to_owned();
        tokio::spawn(async move {
            if let Some(runner) = runner.upgrade() {
                runner.observe(&changed).await;
            }
        });
        self.store.window_changed(session_ref);
        self.window_state(session_ref, Some(None))
            .map(|(_, state)| {
                let mut state = serde_json::to_value(state).expect("window state");
                state["native_pair"] = json!(pending.pair);
                state
            })
    }

    pub(super) async fn resync_window(
        &self,
        session_ref: &str,
        mut session: SessionRecord,
        batch: &Batch,
    ) -> Result<BatchAck, &'static str> {
        let report = batch.resync.as_ref().ok_or("resync_missing")?;
        let staged = report.get("messages").is_none();
        let incoming;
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
            let mut windows = self.resync_windows.lock().map_err(|_| UNREADABLE)?;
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
            incoming = windows
                .remove(session_ref)
                .ok_or("resync_restart")?
                .messages;
            &incoming
        };
        let mut cut = None;
        for (at, value) in values.iter().enumerate() {
            if !crate::compaction::opencode::marker(value) {
                continue;
            }
            let mid = value["info"]["id"].as_str().ok_or("invalid_message")?;
            let summary = values
                .get(at + 1)
                .filter(|row| row["info"]["summary"] == true)
                .ok_or("cut_summary_missing")?;
            let first_mid = values
                .get(at + 2)
                .and_then(|first| first["info"]["id"].as_str())
                .unwrap_or_default();
            cut = Some(
                self.store
                    .snapshot(session_ref, |tx| {
                        let mut saved = tx.cut_at_marker(mid)?;
                        if let Some(cut) = saved.as_mut() {
                            cut.first_mid = first_mid.into();
                        }
                        Ok(saved.unwrap_or(WindowCut {
                            first_ordinal: tx
                                .message_assignment(first_mid)?
                                .map_or(0, |a| a.ordinal),
                            mid: mid.into(),
                            summary_mid: summary["info"]["id"].as_str().unwrap_or_default().into(),
                            first_mid: first_mid.into(),
                            digest: store::transcript::digest(value),
                            head: None,
                        }))
                    })
                    .map_err(|_| UNREADABLE)?,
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
            .map_err(|_| UNREADABLE)?;
        let raws: Vec<String> = super::recovery::visible_rows(&crash_edits, native.clone())
            .into_iter()
            .filter(|raw| {
                !crate::compaction::opencode::marker(
                    &serde_json::from_str(raw.get()).expect("batch JSON"),
                )
            })
            .map(|raw| raw.get().to_owned())
            .collect();
        let old_lineage = session.lineage.clone();
        let (entries, previous_cut) = self
            .store
            .snapshot(session_ref, |tx| {
                Ok((
                    tx.full_entry_snapshot(&old_lineage)?.entries,
                    tx.window_cut(&old_lineage)?,
                ))
            })
            .map_err(|_| UNREADABLE)?;
        let prefix = entries
            .iter()
            .zip(&raws)
            .take_while(|(entry, raw)| {
                serde_json::from_str::<Value>(&entry.raw).ok()
                    == serde_json::from_str::<Value>(raw).ok()
            })
            .count();
        if prefix == entries.len() && prefix == raws.len() && cut == previous_cut {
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
        let same_cut =
            cut.as_ref().map(|cut| &cut.mid) == previous_cut.as_ref().map(|cut| &cut.mid);
        let previous_checkpoint = self
            .compaction()
            .and_then(|compaction| compaction.tags().anchor(session_ref).ok())
            .map_or(0, |anchor| match anchor {
                thalamus_runner_core::computed::AnchorSource::Stored { checkpoint, .. } => {
                    checkpoint
                }
            });
        session.descends_from = if same_cut && prefix > 0 {
            Some(crate::compaction::contract::lineage::DescendsFrom::new(
                &old_lineage,
                entries[prefix - 1].ordinal,
            ))
        } else {
            cut.as_ref().and_then(|cut| cut.head.as_ref()).map(|head| {
                crate::compaction::contract::lineage::DescendsFrom::new(
                    &head.lineage,
                    head.through_ordinal,
                )
            })
        };
        session.lineage_generation = session
            .lineage_generation
            .max(self.store.lineage_floor())
            .max(
                self.store
                    .snapshot(session_ref, |tx| tx.prepared_cut::<PreparedCut>())
                    .map_err(|_| UNREADABLE)?
                    .map_or(0, |pending| pending.session.lineage_generation),
            )
            .saturating_add(1);
        session.lineage = super::compaction::lineage_id(session_ref, session.lineage_generation);
        let owners: std::collections::BTreeMap<_, _> = entries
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
        let attribution = super::read::attribute(&parsed, &owners);
        let now = self.now();
        let snapshot = store::transcript::FullSnapshot {
            written_at: raws
                .iter()
                .map(|raw| serde_json::from_str::<Value>(raw).expect("batch JSON"))
                .map(|row| super::read::written_at(&row["info"]["time"], now))
                .collect(),
            history: raws,
            entries,
            lineage: old_lineage.clone(),
        };
        let assigned = self
            .store
            .write(session_ref, |tx| {
                let mut runs: Vec<RunRecord> = tx.runs()?;
                for run in runs.iter_mut().filter(|run| run.lineage == old_lineage) {
                    run.lineage = session.lineage.clone();
                    tx.put_run(&run.run_id, run)?;
                }
                for mut send in tx
                    .sends::<SendRecord>()?
                    .into_iter()
                    .filter(|send| send.lineage == old_lineage)
                {
                    send.lineage = session.lineage.clone();
                    tx.put_send(&send.send_id, &send)?;
                }
                tx.refresh_crash_positions(&native)?;
                tx.put_transcript(&session, &snapshot, &attribution, &runs, None)?;
                tx.set_window_cut(&session.lineage, cut.as_ref())?;
                tx.put_session(&session, now)?;
                tx.clear_prepared_cut()?;
                tx.put_transport(&json!({"lineage":session.lineage,"view_dirty":true}))?;
                tx.event(json!({"event":"lineage_changed","lineage_id":session.lineage}));
                snapshot
                    .history
                    .iter()
                    .map(|raw| {
                        let value: Value =
                            serde_json::from_str(raw).map_err(|_| rusqlite::Error::InvalidQuery)?;
                        let a = tx
                            .message_assignment(
                                value["info"]["id"]
                                    .as_str()
                                    .ok_or(rusqlite::Error::InvalidQuery)?,
                            )?
                            .ok_or(rusqlite::Error::InvalidQuery)?;
                        Ok(Assigned {
                            mid: a.mid,
                            ordinal: a.ordinal,
                        })
                    })
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(|_| UNREADABLE)?;
        if let Some(compaction) = self.compaction() {
            let checkpoint = if same_cut {
                previous_checkpoint
            } else {
                cut.as_ref()
                    .and_then(|cut| cut.head.as_ref())
                    .map_or(0, |head| head.checkpoint)
            };
            compaction
                .tags()
                .lineage_checkpoint(session_ref, checkpoint)
                .map_err(|_| UNREADABLE)?;
        }
        if let Err(failure) = self.ensure_setup(session_ref, &mut session).await {
            self.store
                .write(session_ref, |tx| {
                    tx.put_session(&session, now)?;
                    let (_, mut state) = tx.transport()?;
                    state["refusal"] = json!({"reason":failure.reason});
                    tx.put_transport(&state)
                })
                .map_err(|_| UNREADABLE)?;
            return Err("compaction_setup_failed");
        }
        self.store
            .write(session_ref, |tx| tx.put_session(&session, now))
            .map_err(|_| UNREADABLE)?;
        self.observe_locked(session_ref).await;
        self.store.window_changed(session_ref);
        Ok(BatchAck {
            staged,
            reopen: staged,
            assigned,
            ..Default::default()
        })
    }
}
