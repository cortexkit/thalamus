//! Exceptional window replacement uses only the array supplied by the plugin.
use super::*;
use crate::bridge::shim_v4::{Assigned, Batch, BatchAck};
use store::window::{CutHead, WindowCut};

use super::window::unreadable;

pub(super) struct ResyncWindow {
    id: String,
    lineage: String,
    messages: Vec<Value>,
    /// The model-view digests the plugin reported with those messages, by message id.
    digests: Vec<(String, String)>,
    touched: std::time::Instant,
}

struct PreparingCut<'a> {
    active: &'a Mutex<std::collections::BTreeSet<String>>,
    store: &'a store::Store,
    session: String,
}
impl Drop for PreparingCut<'_> {
    fn drop(&mut self) {
        self.active
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.session);
        self.store.window_changed(&self.session);
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct PreparedCut {
    pub(super) parent: String,
    pub(super) version: u64,
    pub(super) cut_id: String,
    pub(super) session: SessionRecord,
    pub(super) cut: WindowCut,
    pub(super) pair: [Value; 2],
    pub(super) view: Value,
    pub(super) ready: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) abandoned: bool,
    #[serde(default)]
    pub(super) render_seq: Option<u64>,
    #[serde(default)]
    pub(super) marker_at_cut: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) empty_notice: Option<crate::compaction::service::CutNotice>,
    #[serde(default)]
    pub(super) acked: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) pi: Option<super::pi_cut::PreparedPiCut>,
}

impl PreparedCut {
    fn log_id(&self) -> String {
        format!("{}:{}:{}", self.parent, self.version, self.cut_id)
    }
}

impl Runner {
    pub(super) fn fence_prepared_render(
        tx: &store::Tx<'_>,
        state: &mut Value,
        render_seq: u64,
    ) -> rusqlite::Result<()> {
        if let Some(mut pending) = tx.prepared_cut::<PreparedCut>()? {
            if pending.pi.as_ref().is_some_and(|pi| pi.activating) {
                return Ok(());
            }
            if pending.render_seq != Some(render_seq) {
                pending.ready = false;
                tx.put_prepared_cut(&pending)?;
                state["cut_ready"] = json!(false);
                state["view_dirty"] = json!(true);
            }
        }
        Ok(())
    }

    pub(super) fn catch_up_prepared_cut(&self, reference: &str) -> Result<(), &'static str> {
        let Some(current) = self.session(reference).map_err(unreadable!())? else {
            return Ok(());
        };
        let Some(mut pending) = self
            .store
            .snapshot(reference, |tx| tx.prepared_cut::<PreparedCut>())
            .map_err(unreadable!())?
        else {
            return Ok(());
        };
        if pending.parent != current.lineage {
            return Ok(());
        }
        if pending.pi.is_some() {
            return self.catch_up_pi_cut(reference, &current, &mut pending);
        }
        let rendered = self
            .store
            .snapshot(reference, |tx| tx.render_seq())
            .map_err(unreadable!())?;
        if pending.render_seq != Some(rendered) {
            pending.ready = false;
            self.store
                .write(reference, |tx| {
                    tx.put_prepared_cut(&pending)?;
                    let (_, mut state) = tx.transport()?;
                    state["cut_ready"] = json!(false);
                    state["view_dirty"] = json!(true);
                    tx.put_transport(&state)?;
                    Ok(())
                })
                .map_err(unreadable!())?;
            return Ok(());
        }
        if !pending.ready {
            return Ok(());
        }
        let changed = self
            .store
            .snapshot(reference, |tx| {
                Ok(tx.entry_catalog(&current.lineage)?.entry_count
                    != tx.entry_catalog(&pending.session.lineage)?.entry_count)
            })
            .map_err(unreadable!())?;
        if !changed {
            return Ok(());
        }
        // Ordinary ingestion already owns the mutation guard. Copy only its new
        // suffix and extend the staged tagger; the native hook never reads bodies.
        self.store
            .write(reference, |tx| {
                tx.copy_lineage_tail(&current.lineage, &pending.session.lineage)
            })
            .map_err(unreadable!())?;
        let source = self
            .compaction_source(reference, &pending.session)
            .map_err(unreadable!())?;
        if pending.cut.first_mid.is_empty() {
            let through = pending
                .cut
                .head
                .as_ref()
                .ok_or("cut_head_missing")?
                .through_ordinal;
            let tail = source
                .host_after(through)
                .map_err(unreadable!())?
                .ok_or("cut_tail_missing")?;
            pending.cut.first_mid = tail.clone();
            if !pending.marker_at_cut {
                pending.pair[0]["parts"][0]["tail_start_id"] = json!(tail);
            }
            pending.cut.digest = store::transcript::digest(&pending.pair[0]);
        }
        let compaction = self.compaction().ok_or("compaction_missing")?;
        let checkpoint = pending
            .cut
            .head
            .as_ref()
            .ok_or("cut_head_missing")?
            .checkpoint;
        if !compaction
            .extend_cut_numbering(
                super::compaction::lineage_of(reference, &pending.session, source.as_ref()),
                checkpoint,
            )
            .map_err(unreadable!())?
        {
            pending.ready = false;
        }
        let count = self
            .store
            .snapshot(reference, |tx| {
                Ok(tx.entry_catalog(&pending.session.lineage)?.entry_count)
            })
            .map_err(unreadable!())?;
        let last = source
            .message(count - 1)
            .map_err(unreadable!())?
            .ok_or_else(|| unreadable!(missing))?;
        pending.acked = json!({"mid":last["info"]["id"],"ordinal":count-1,"last_part_id":last["parts"].as_array().and_then(|parts|parts.last()).map(|part|&part["id"]),"last_digest":store::transcript::digest(&last)});
        pending.empty_notice = None;
        self.store
            .write(reference, |tx| {
                tx.set_window_cut(&pending.session.lineage, Some(&pending.cut))?;
                tx.put_prepared_cut(&pending)?;
                if !pending.ready {
                    let (_, mut state) = tx.transport()?;
                    state["cut_ready"] = json!(false);
                    state["view_dirty"] = json!(true);
                    tx.put_transport(&state)?;
                }
                Ok(())
            })
            .map_err(unreadable!())?;
        Ok(())
    }

    pub(super) fn note_cut_decline(&self, reference: &str, cut: Option<&str>, reason: &str) {
        self.cut_declines
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut logs = self
            .cut_decline_logs
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let entry = logs
            .entry(reference.into())
            .or_insert_with(|| (cut.unwrap_or("unprepared").into(), false));
        if let Some(cut) = cut {
            if entry.0 != cut {
                *entry = (cut.into(), false);
            }
        }
        if !entry.1 {
            entry.1 = true;
            tracing::info!(target:"thalamus-harness.compaction",session=reference,cut=%entry.0,reason,"native cut declined; a later step can use a fresh preparation");
        }
    }

    /// A Setup is called at most once per run (compaction-provider §4, §10). One the
    /// provider refused ends the run that needed it; a prepared cut's Setup that failed
    /// for any reason, such as the provider not answering, leaves the run on its current
    /// line (see `finish_cut_setup`). Either way the next run calls it once more. A send
    /// made while no run is active therefore clears those failures from the session and
    /// from a prepared cut's line, so the run it starts calls Setup again; a send into a
    /// running run, such as a steer, leaves them settled. Failures no retry fixes (a
    /// checkpoint on descent, an unknown cut, an adoption mismatch, an incomplete
    /// checkpoint) stay settled for their line.
    pub(super) fn retry_refused_setup(
        &self,
        session_ref: &str,
        session: &mut SessionRecord,
    ) -> Result<(), Refusal> {
        let refused = |session: &SessionRecord| {
            session.setup_failure.as_ref().is_some_and(|failure| {
                failure.code != "unknown_cut"
                    && (failure.reason == crate::compaction::service::SETUP_REFUSED_BY_PROVIDER
                        || !super::compaction::terminal_setup_reason(&failure.reason))
            })
        };
        let running = self.store.snapshot(session_ref, |tx| {
            Ok(tx
                .live_runs::<super::RunRecord>()?
                .iter()
                .any(|run| run.state == "active" || run.state == "pending"))
        })?;
        if running {
            return Ok(());
        }
        if refused(session) {
            session.setup_lineage = None;
            session.setup_failure = None;
        }
        let now = self.now();
        self.store.write(session_ref, |tx| {
            // Setup reads the stored record again before it runs, so clear it there too.
            let stored: Option<SessionRecord> = tx.session()?;
            if let Some(mut stored) =
                stored.filter(|stored| stored.lineage == session.lineage && refused(stored))
            {
                stored.setup_lineage = None;
                stored.setup_failure = None;
                tx.put_session(&stored, now)?;
            }
            if let Some(mut pending) = tx.prepared_cut::<PreparedCut>()? {
                if refused(&pending.session) {
                    pending.session.setup_lineage = None;
                    pending.session.setup_failure = None;
                    tx.put_prepared_cut(&pending)?;
                }
            }
            Ok(())
        })?;
        Ok(())
    }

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
        let pi_guard = if session.harness == "pi" {
            Some(self.lock(session_ref).await)
        } else {
            None
        };
        if session.harness == "pi" {
            if self
                .session(session_ref)
                .map_err(unreadable!())?
                .is_none_or(|current| current.lineage != session.lineage)
            {
                return Ok(());
            }
            self.restage_pi_cut(session_ref, session)?;
        }
        let Some((version, cut_id, through)) =
            compaction.marker_due(session_ref).map_err(unreadable!())?
        else {
            return Ok(());
        };
        if !self
            .preparing_cuts
            .lock()
            .map_err(unreadable!())?
            .insert(session_ref.into())
        {
            return Ok(());
        }
        let _preparing = PreparingCut {
            active: &self.preparing_cuts,
            store: &self.store,
            session: session_ref.into(),
        };
        let guard = match pi_guard {
            Some(guard) => guard,
            None => self.lock(session_ref).await,
        };
        if self
            .session(session_ref)
            .map_err(unreadable!())?
            .is_none_or(|current| current.lineage != session.lineage)
        {
            return Ok(());
        }
        let prior = self
            .store
            .snapshot(session_ref, |tx| tx.prepared_cut::<PreparedCut>())
            .map_err(unreadable!())?;
        if session.harness == "pi" {
            return self
                .prepare_pi_cut(
                    session_ref,
                    session,
                    rendered,
                    version,
                    cut_id,
                    through,
                    prior,
                    guard,
                )
                .await;
        }
        if prior.as_ref().is_some_and(|pending| {
            pending.parent == session.lineage && pending.version == version && !pending.abandoned
        }) {
            let mut pending = prior.expect("matching prepared cut");
            if pending.ready
                && compaction.cut_numbering_ready(session_ref, &pending.session.lineage)
            {
                return Ok(());
            }
            if pending.session.setup_failure.is_some()
                && pending.session.setup_lineage.as_deref() == Some(&pending.session.lineage)
            {
                return Ok(());
            }
            drop(guard);
            return self.finish_cut_setup(session_ref, &mut pending).await;
        }
        let source = self
            .compaction_source(session_ref, session)
            .map_err(unreadable!())?;
        let Some(host) = &session.host else {
            return Ok(());
        };
        let tail = source.host_after(through).map_err(unreadable!())?;
        let Some((mut marker, mut summary)) = source
            .marker_pair(&host.native_id.0, tail.as_deref(), self.now())
            .map_err(unreadable!())?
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
            .map_err(unreadable!())?;
        if first != through + 1 {
            return Ok(());
        }
        let checkpoint = compaction
            .cut_numbering_checkpoint(
                &super::compaction::lineage_of(session_ref, session, source.as_ref()),
                (!first_mid.is_empty()).then_some(first_mid.as_str()),
            )
            .map_err(unreadable!())?;
        marker["parts"][0]["checkpoint"] = json!(checkpoint);
        let head_cut = cortexkit_role_llm_runner::read::HeadCut::new(
            entry.mid.clone(),
            {
                let raw: Value = serde_json::from_str(&entry.raw).map_err(unreadable!())?;
                let exposed =
                    crate::compaction::opencode::exposed(&raw, entry.tag_rendered).unwrap_or(raw);
                thalamus_runner_core::compaction::notice::message_digest(&exposed)
            },
            entry.written_at,
        );
        // The marker key (llm-runner §9.6): written with the marker, never sent to the
        // model, so a restart or reload restores the lineage's start and cut from the
        // newest in-effect marker without reading history below it.
        marker["parts"][0]["cortexkit"] = json!(
            cortexkit_role_llm_runner::tags::MarkerCheckpoint::new(checkpoint, &host.native_id.0)
                .with_message_checkpoint(
                    cortexkit_role_llm_runner::tags::next_message_count(through)
                        .ok_or("message_count_overflow")?,
                    head_cut.clone()
                )
        );
        let mut cut = WindowCut {
            marker_written_at: Some(super::read::written_at(&marker["info"]["time"], self.now())),
            fold_seed: self
                .store
                .snapshot(session_ref, |tx| {
                    tx.export_window_fold_seed(&session.lineage, through)
                })
                .map_err(unreadable!())?,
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
                digest: head_cut.digest.clone(),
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
        let cut_message: Value = serde_json::from_str(&entry.raw).map_err(unreadable!())?;
        let tail_message = if cut.first_mid.is_empty() {
            None
        } else {
            Some(
                source
                    .message(first)
                    .map_err(unreadable!())?
                    .ok_or_else(|| unreadable!(missing))?,
            )
        };
        crate::compaction::opencode::place_marker_pair_at_cut(
            &mut marker,
            &mut summary,
            &cut_message,
            &next.lineage,
            tail_message.as_ref(),
        )?;
        cut.marker_written_at = marker["info"]["time"]["created"].as_u64();
        cut.mid = marker["info"]["id"]
            .as_str()
            .ok_or("marker_id_missing")?
            .into();
        cut.summary_mid = summary["info"]["id"]
            .as_str()
            .ok_or("marker_id_missing")?
            .into();
        cut.digest = store::transcript::digest(&marker);
        self.store
            .write(session_ref, |tx| {
                tx.copy_lineage(&session.lineage, &next.lineage)?;
                if let Some(prior) = &prior {
                    tx.discard_prepared_lineage(&prior.session.lineage)?;
                }
                tx.advance_window(&next.lineage, &cut)
            })
            .map_err(unreadable!())?;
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
            abandoned: false,
            render_seq: Some(
                self.store
                    .snapshot(session_ref, |tx| tx.render_seq())
                    .map_err(unreadable!())?,
            ),
            marker_at_cut: true,
            empty_notice: None,
            acked: Value::Null,
            pi: None,
        };
        {
            let mut logs = self
                .cut_decline_logs
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let id = pending.log_id();
            let entry = logs
                .entry(session_ref.into())
                .or_insert_with(|| (id.clone(), false));
            if entry.0 != id {
                *entry = (id, false);
            }
        }
        self.store
            .write(session_ref, |tx| tx.put_prepared_cut(&pending))
            .map_err(unreadable!())?;
        drop(guard);
        self.finish_cut_setup(session_ref, &mut pending).await
    }

    async fn finish_cut_setup(
        &self,
        session_ref: &str,
        pending: &mut PreparedCut,
    ) -> Result<(), &'static str> {
        let mut guard = Some(self.lock(session_ref).await);
        if self
            .session(session_ref)
            .map_err(unreadable!())?
            .is_none_or(|current| current.lineage != pending.parent)
        {
            return Ok(());
        }
        // Rendering the currently active lineage does not change the cut boundary
        // or accepted Setup. Re-prepare that candidate with the new render sequence.
        pending.render_seq = Some(
            self.store
                .snapshot(session_ref, |tx| tx.render_seq())
                .map_err(unreadable!())?,
        );
        pending.ready = match self
            .ensure_setup_guarded(session_ref, &mut pending.session, &mut guard)
            .await
        {
            Ok(result) => result.is_ok(),
            Err(_) => {
                pending.ready = false;
                pending.abandoned = true;
                self.store
                    .write(session_ref, |tx| {
                        let current: Option<SessionRecord> = tx.session()?;
                        let stored = tx.prepared_cut::<PreparedCut>()?;
                        if current.is_some_and(|session| session.lineage == pending.parent)
                            && stored.is_some_and(|slot| {
                                slot.parent == pending.parent && slot.version == pending.version
                            })
                        {
                            tx.put_prepared_cut(pending)?;
                            let (_, mut state) = tx.transport()?;
                            state["cut_ready"] = json!(false);
                            state["view_dirty"] = json!(true);
                            tx.put_transport(&state)?;
                        }
                        Ok(())
                    })
                    .map_err(unreadable!())?;
                self.store.window_changed(session_ref);
                return Ok(());
            }
        };
        if let Some(failure) = &pending.session.setup_failure {
            tracing::warn!(target: "thalamus-harness.compaction", code = %failure.code, reason = %failure.reason, "cut Setup not ready");
            // The run stays on its current line, so a failed cut Setup is called at most
            // once per run: every view render reaches this path, and a transient failure
            // retried here called the provider again as soon as the last call failed.
            // The next run's send clears it (`retry_refused_setup`).
            pending.session.setup_lineage = Some(pending.session.lineage.clone());
        }
        let Some(current) = self.session(session_ref).map_err(unreadable!())? else {
            return Ok(());
        };
        if current.lineage != pending.parent {
            return Ok(());
        }
        // A cut's Setup answered with a checkpoint, or naming a cut the provider doesn't
        // know, is a failed Setup that no retry fixes (compaction-provider §4): no model
        // call follows, and the run ends naming the reason, as a revert's failed Setup
        // does. Staying on the old line would send it to the model all the same.
        if let Some(failure) = pending.session.setup_failure.as_ref().filter(|failure| {
            failure.code == "unknown_cut" || failure.reason == "checkpoint_on_descent"
        }) {
            // The plugin refuses the next model step, and the run waiting for it ends
            // with the Setup's reason at the next observation, since OpenCode records
            // nothing for a step the shim refused.
            let run = self
                .store
                .write(session_ref, |tx| {
                    let (_, mut state) = tx.transport()?;
                    state["refusal"] = json!({"reason": failure.reason});
                    tx.put_transport(&state)?;
                    Ok(tx
                        .live_runs::<super::RunRecord>()?
                        .into_iter()
                        .rev()
                        .find(|run| run.state == "active" || run.state == "pending")
                        .map(|run| run.run_id))
                })
                .map_err(unreadable!())?;
            if let (Some(run_id), Some(compaction)) = (run, self.compaction()) {
                compaction.set_step_refusal(
                    session_ref,
                    Some(crate::compaction::service::StepRefusal {
                        run_id,
                        reason: failure.reason.clone(),
                    }),
                );
            }
            self.store.window_changed(session_ref);
            return Ok(());
        }
        if pending.render_seq
            != Some(
                self.store
                    .snapshot(session_ref, |tx| tx.render_seq())
                    .map_err(unreadable!())?,
            )
        {
            pending.ready = false;
            self.store
                .write(session_ref, |tx| {
                    tx.put_prepared_cut(pending)?;
                    let (_, mut state) = tx.transport()?;
                    state["cut_ready"] = json!(false);
                    state["view_dirty"] = json!(true);
                    tx.put_transport(&state)?;
                    Ok(())
                })
                .map_err(unreadable!())?;
            self.store.window_changed(session_ref);
            return Ok(());
        }
        let prepared = &pending.session;
        let mut next = current.clone();
        next.lineage = prepared.lineage.clone();
        next.lineage_generation = prepared.lineage_generation;
        next.descends_from = prepared.descends_from.clone();
        next.setup_lineage = prepared.setup_lineage.clone();
        next.setup_failure = prepared.setup_failure.clone();
        if let (Some(record), Some(setup)) = (&mut next.compaction, &prepared.compaction) {
            record.setup = setup.setup.clone();
        }
        pending.session = next;
        if pending.ready {
            let compaction = self.compaction().ok_or("compaction_missing")?;
            let old_source = self
                .compaction_source(session_ref, &current)
                .map_err(unreadable!())?;
            let through = pending
                .cut
                .head
                .as_ref()
                .ok_or("cut_head_missing")?
                .through_ordinal;
            let tail = old_source.host_after(through).map_err(unreadable!())?;
            let representable = self
                .store
                .snapshot(session_ref, |tx| {
                    let end = tx.entry_catalog(&current.lineage)?.entry_count;
                    Ok(
                        match tail
                            .as_ref()
                            .map(|mid| tx.message_assignment(mid))
                            .transpose()?
                            .flatten()
                        {
                            Some(first) => first.ordinal == through + 1,
                            None => end == through + 1,
                        },
                    )
                })
                .map_err(unreadable!())?;
            if !representable {
                pending.ready = false;
            } else {
                let checkpoint = pending
                    .cut
                    .head
                    .as_ref()
                    .ok_or("cut_head_missing")?
                    .checkpoint;
                pending.cut.first_mid = tail.clone().unwrap_or_default();
                if pending.marker_at_cut {
                    pending.pair[0]["parts"][0]
                        .as_object_mut()
                        .ok_or("marker_part_missing")?
                        .remove("tail_start_id");
                } else if let Some(tail) = tail {
                    pending.pair[0]["parts"][0]["tail_start_id"] = json!(tail);
                } else if let Some(part) = pending.pair[0]["parts"][0].as_object_mut() {
                    part.remove("tail_start_id");
                }
                pending.cut.digest = store::transcript::digest(&pending.pair[0]);
                self.store
                    .write(session_ref, |tx| {
                        tx.copy_lineage_tail(&current.lineage, &pending.session.lineage)?;
                        tx.set_window_cut(&pending.session.lineage, Some(&pending.cut))
                    })
                    .map_err(unreadable!())?;
                let source = self
                    .compaction_source(session_ref, &pending.session)
                    .map_err(unreadable!())?;
                if !compaction
                    .extend_cut_numbering(
                        super::compaction::lineage_of(
                            session_ref,
                            &pending.session,
                            source.as_ref(),
                        ),
                        checkpoint,
                    )
                    .map_err(unreadable!())?
                {
                    compaction
                        .prepare_cut_numbering(
                            super::compaction::lineage_of(
                                session_ref,
                                &pending.session,
                                source.as_ref(),
                            ),
                            checkpoint,
                        )
                        .map_err(unreadable!())?;
                }
                pending.acked = if source.is_empty() {
                    Value::Null
                } else {
                    let ordinal = self
                        .store
                        .snapshot(session_ref, |tx| {
                            Ok(tx.entry_catalog(&pending.session.lineage)?.entry_count - 1)
                        })
                        .map_err(unreadable!())?;
                    let message = source
                        .message(ordinal)
                        .map_err(unreadable!())?
                        .ok_or_else(|| unreadable!(missing))?;
                    json!({"mid":message["info"]["id"],"ordinal":ordinal,"last_part_id":message["parts"].as_array().and_then(|parts|parts.last()).map(|part|&part["id"]),"last_digest":store::transcript::digest(&message)})
                };
                pending.empty_notice = if source.is_empty() {
                    Some(
                        compaction
                            .prepare_cut_notice(
                                super::compaction::lineage_of(
                                    session_ref,
                                    &current,
                                    old_source.as_ref(),
                                ),
                                through,
                                &pending.cut.head.as_ref().ok_or("cut_head_missing")?.digest,
                            )
                            .map_err(unreadable!())?,
                    )
                } else {
                    None
                };
                if let Some(record) = pending.session.compaction.as_mut() {
                    record.tag_floor = compaction
                        .tags()
                        .exposed(session_ref)
                        .map_err(unreadable!())?;
                }
            }
        }
        self.store
            .write(session_ref, |tx| {
                tx.put_prepared_cut(&pending)?;
                let (_, mut state) = tx.transport()?;
                state["cut_ready"] = json!(pending.ready);
                state["view_dirty"] = json!(!pending.ready);
                tx.put_transport(&state)
            })
            .map_err(unreadable!())?;
        Ok(())
    }

    /// The caller is paused in the transform hook. Failure leaves the current
    /// lineage and its rendered view intact so the request can proceed uncut.
    pub(super) async fn activate_cut(&self, session_ref: &str) -> Result<Value, &'static str> {
        self.activate_cut_named(session_ref, None).await
    }

    pub(super) async fn activate_cut_named(
        &self,
        session_ref: &str,
        cut_id: Option<&str>,
    ) -> Result<Value, &'static str> {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        let _guard = match self.try_lock(session_ref) {
            Some(guard) => guard,
            None => match tokio::time::timeout_at(deadline, self.lock(session_ref)).await {
                Ok(guard) => guard,
                Err(_) => {
                    self.note_cut_decline(session_ref, None, "cut_deadline");
                    return Ok(json!({"nothing":true,"reason":"cut_deadline"}));
                }
            },
        };
        let current = self
            .session(session_ref)
            .map_err(unreadable!())?
            .ok_or("session_missing")?;
        let Some(mut pending) = self
            .store
            .snapshot(session_ref, |tx| tx.prepared_cut::<PreparedCut>())
            .map_err(unreadable!())?
        else {
            self.note_cut_decline(session_ref, None, "cut_not_prepared");
            return Ok(json!({"nothing":true,"reason":"cut_not_prepared"}));
        };
        if cut_id.is_some_and(|id| id != pending.cut_id) {
            return Ok(json!({"nothing":true,"reason":"cut_not_ready"}));
        }
        if pending.pi.as_ref().is_some_and(|pi| pi.activating) {
            return self.pi_cut_go(session_ref, &pending);
        }
        // batch_locked commits this session counter with every conversation render
        // confirmation (including repeated last_step payloads). An append alone
        // cannot stale the checkpoint; a rendered old line always does.
        let rendered = self
            .store
            .snapshot(session_ref, |tx| tx.render_seq())
            .map_err(unreadable!())?;
        if pending.render_seq != Some(rendered) {
            pending.ready = false;
            self.store
                .write(session_ref, |tx| {
                    tx.put_prepared_cut(&pending)?;
                    let (_, mut state) = tx.transport()?;
                    state["cut_ready"] = json!(false);
                    state["view_dirty"] = json!(true);
                    tx.put_transport(&state)?;
                    Ok(())
                })
                .map_err(unreadable!())?;
            self.note_cut_decline(
                session_ref,
                Some(&pending.log_id()),
                "stale_cut_preparation",
            );
            self.store.window_changed(session_ref);
            return Ok(json!({"nothing":true,"reason":"stale_cut_preparation"}));
        }
        if !pending.ready || pending.parent != current.lineage {
            self.note_cut_decline(session_ref, Some(&pending.log_id()), "cut_not_ready");
            return Ok(json!({"nothing":true,"reason":"cut_not_ready"}));
        }
        let compaction = self.compaction().ok_or("compaction_missing")?;
        pending.cut.head.as_ref().ok_or("cut_head_missing")?;
        let fresh = self
            .store
            .snapshot(session_ref, |tx| {
                Ok(tx.entry_catalog(&current.lineage)?.entry_count
                    == tx.entry_catalog(&pending.session.lineage)?.entry_count)
            })
            .map_err(unreadable!())?;
        if !fresh {
            self.note_cut_decline(session_ref, Some(&pending.log_id()), "cut_catchup_pending");
            return Ok(json!({"nothing":true,"reason":"cut_catchup_pending"}));
        }
        if compaction
            .marker_due(session_ref)
            .map_err(unreadable!())?
            .is_none_or(|(version, id, _)| version != pending.version || id != pending.cut_id)
            || (pending.pi.is_none()
                && !compaction.cut_numbering_ready(session_ref, &pending.session.lineage))
        {
            pending.ready = false;
            self.store
                .write(session_ref, |tx| {
                    tx.put_prepared_cut(&pending)?;
                    let (_, mut state) = tx.transport()?;
                    state["cut_ready"] = json!(false);
                    state["view_dirty"] = json!(true);
                    tx.put_transport(&state)
                })
                .map_err(unreadable!())?;
            self.store.window_changed(session_ref);
            self.note_cut_decline(
                session_ref,
                Some(&pending.log_id()),
                "stale_cut_preparation",
            );
            return Ok(json!({"nothing":true,"reason":"stale_cut_preparation"}));
        }
        let host = current.host.as_ref().ok_or("host_missing")?;
        if tokio::time::Instant::now() >= deadline {
            self.note_cut_decline(session_ref, Some(&pending.log_id()), "cut_deadline");
            return Ok(json!({"nothing":true,"reason":"cut_deadline"}));
        }
        let written = tokio::time::timeout_at(
            deadline,
            self.host_for(&current)
                .map_err(|_| "host_missing")?
                .write_marker_or_draft(
                    &current.key,
                    &host.id,
                    &pending.pair,
                    pending.pi.as_ref().map(|pi| &pi.draft),
                ),
        )
        .await;
        if !matches!(written, Ok(Ok(_))) {
            let reason = if written.is_err() {
                "cut_deadline"
            } else {
                "marker_write_failed"
            };
            self.note_cut_decline(session_ref, Some(&pending.log_id()), reason);
            tracing::warn!(target: "thalamus-harness.compaction", outcome = ?written, "native cut marker write failed");
            return Ok(json!({"nothing":true,"reason":reason}));
        }
        if let Ok(Ok(host::MarkerWrite::Deferred(draft))) = written {
            if tokio::time::Instant::now() >= deadline {
                self.note_cut_decline(session_ref, Some(&pending.log_id()), "cut_deadline");
                return Ok(json!({"nothing":true,"reason":"cut_deadline"}));
            }
            return self.pi_cut_activating(session_ref, &mut pending, draft);
        }
        self.commit_prepared_cut(session_ref, current, pending, _guard)
    }

    pub(super) fn commit_prepared_cut(
        &self,
        session_ref: &str,
        current: SessionRecord,
        mut pending: PreparedCut,
        _guard: super::session_lock::SessionGuard,
    ) -> Result<Value, &'static str> {
        let compaction = self.compaction().ok_or("compaction_missing")?;
        let checkpoint = pending
            .cut
            .head
            .as_ref()
            .ok_or("cut_head_missing")?
            .checkpoint;
        let marker = crate::compaction::opencode::WrittenMarker {
            through_ordinal: pending
                .cut
                .head
                .as_ref()
                .ok_or("cut_head_missing")?
                .through_ordinal,
            compaction_mid: pending.cut.mid.clone(),
            summary_mid: pending.cut.summary_mid.clone(),
            tail_mid: (!pending.cut.first_mid.is_empty()).then(|| pending.cut.first_mid.clone()),
        };
        // Only lineage and Setup were staged. A send may have changed retention,
        // activity or the resumed host after preparation; do not roll those back.
        let prepared = &pending.session;
        let mut next = current.clone();
        next.lineage = prepared.lineage.clone();
        next.lineage_generation = prepared.lineage_generation;
        next.descends_from = prepared.descends_from.clone();
        next.setup_lineage = prepared.setup_lineage.clone();
        next.setup_failure = prepared.setup_failure.clone();
        if let (Some(record), Some(setup)) = (&mut next.compaction, &prepared.compaction) {
            record.setup = setup.setup.clone();
            record.tag_floor = record.tag_floor.max(setup.tag_floor);
            record.notice_floor = record.notice_floor.max(setup.notice_floor);
            record.applied_floor = record.applied_floor.max(setup.applied_floor);
        }
        pending.session = next;
        let committed = compaction
            .native_cut_commit(
                session_ref,
                pending.version,
                &pending.cut_id,
                marker,
                &pending.session.lineage,
                pending.empty_notice.as_ref(),
            )
            .map_err(unreadable!())?;
        if let Some(record) = pending.session.compaction.as_mut() {
            record.applied_floor = record.applied_floor.max(pending.version);
        }
        let retired = self
            .store
            .write(session_ref, |tx| {
                tx.copy_lineage_tail(&current.lineage, &pending.session.lineage)?;
                tx.set_window_cut(&pending.session.lineage, Some(&pending.cut))?;
                let retired: Vec<_> = tx
                    .live_source_mids()?
                    .into_iter()
                    .filter_map(|mid| match tx.message_assignment(&mid) {
                        Ok(Some(entry)) if entry.ordinal < pending.cut.first_ordinal => {
                            Some(Ok(mid))
                        }
                        Ok(_) => None,
                        Err(error) => Some(Err(error)),
                    })
                    .collect::<rusqlite::Result<_>>()?;
                tx.retire_sources(&retired)?;
                tx.retarget_lineage(&current.lineage, &pending.session.lineage)?;
                tx.begin_cut_transition(&current.lineage, &pending.session.lineage)?;
                tx.cut_part_state(&current.lineage, &pending.session.lineage)?;
                tx.cut_numbering_anchor(checkpoint)?;
                tx.put_cut_session(&pending.session, self.now())?;
                if pending.pi.is_some() {
                    let (_, mut state) = tx.transport()?;
                    state["lineage"] = json!(pending.session.lineage);
                    state["cut_ready"] = json!(false);
                    state["pi_cut_confirmed"] =
                        json!({"cut_id":pending.cut_id,"entry_id":pending.cut.mid});
                    tx.put_transport(&state)?;
                } else {
                    tx.put_transport(
                        &json!({"lineage":pending.session.lineage,"cut_ready":false}),
                    )?;
                }
                tx.put_view(&pending.session.lineage, &pending.view)?;
                tx.activate_compaction_cut(&committed)?;
                tx.clear_prepared_cut()?;
                tx.event(json!({"event":"lineage_changed","lineage_id":pending.session.lineage}));
                Ok(retired)
            })
            .map_err(unreadable!())?;
        committed.committed().map_err(unreadable!())?;
        for mid in retired {
            self.finish_display(session_ref, &mid, &Value::Null);
        }
        if pending.pi.is_none() {
            compaction
                .activate_cut_numbering(session_ref, &pending.session.lineage)
                .map_err(unreadable!())?;
        }
        self.window_inputs
            .lock()
            .map_err(unreadable!())?
            .remove(session_ref);
        compaction
            .finish_cut_notice(session_ref)
            .map_err(unreadable!())?;
        drop(_guard);
        let runner = self.self_ref.clone();
        let changed = session_ref.to_owned();
        tokio::spawn(async move {
            if let Some(runner) = runner.upgrade() {
                runner.observe(&changed).await;
            }
        });
        self.store.window_changed(session_ref);
        self.window_state_with_cursor(session_ref, Some(None), Some(pending.acked))
            .map(|(_, state)| {
                let mut state = serde_json::to_value(state).expect("window state");
                if pending.pi.is_none() {
                    state["native_pair"] = json!(pending.pair);
                }
                state
            })
    }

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
        let native;
        // What the model will see of each message the resync keeps, as the plugin
        // reported it with the staged messages. A native or inline resync supplies none;
        // if it starts a new lineage, the next host start has nothing to compare for
        // those messages.
        let mut digests = Vec::new();
        // A native resync describes the host's current state. OpenCode's plugin asks the
        // module to read that state from the host; Pi's extension walks the journal
        // itself and stages every entry with the report, since no one else reads Pi's
        // file.
        let values = if report["native"] == true && session.harness != "pi" {
            native = self.session_io(session_ref, guard, self.native_window(&session)).await.map_err(|_|"reopen")?.map_err(|error| {
                tracing::warn!(target: "thalamus-harness.compaction", error = %error.message, "native removal window unavailable");
                "native_window_unreadable"
            })?;
            &native
        } else if let Some(values) = report["messages"].as_array() {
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
                        digests: Vec::new(),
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
                    if let Some(digest) = message
                        .model_digest
                        .as_deref()
                        .filter(|digest| store::model_digest::valid(digest))
                    {
                        window.digests.push((message.mid.clone(), digest.into()));
                    }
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
            digests = window.digests;
            incoming = window.messages;
            &incoming
        };
        let mut cut = None;
        // Only a compaction-only row is a native cut's marker. A moved session's
        // standalone marker also carries real parts, so it is a counted message.
        for (at, value) in values.iter().enumerate() {
            if !crate::compaction::opencode::compaction_only(value) {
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
                            cut.marker_written_at.get_or_insert_with(|| {
                                super::read::written_at(&value["info"]["time"], self.now())
                            });
                        }
                        Ok(saved.unwrap_or(WindowCut {
                            marker_written_at: Some(super::read::written_at(
                                &value["info"]["time"],
                                self.now(),
                            )),
                            fold_seed: None,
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
        let mut raws: Vec<String> = super::recovery::visible_rows(&crash_edits, native.clone())
            .into_iter()
            .take_while(|raw| {
                let value: Value = serde_json::from_str(raw.get()).expect("batch JSON");
                value["info"]["role"] != "assistant"
                    || value["info"]["time"]["completed"].is_number()
                    || value["info"]["error"].is_object()
            })
            .filter(|raw| {
                crate::compaction::opencode::counted(
                    &serde_json::from_str(raw.get()).expect("batch JSON"),
                )
            })
            .map(|raw| raw.get().to_owned())
            .collect();
        // A surviving cut keeps its lower bound; without a cut the line starts
        // at zero. Native deletion can expose an intermediate suffix snapshot,
        // which must not become a lineage with a missing prefix.
        let first_ordinal = cut.as_ref().map_or(0, |cut| cut.first_ordinal);
        if let Some(first) = raws.first() {
            let first: Value = serde_json::from_str(first).expect("batch JSON");
            let assigned = self
                .store
                .snapshot(session_ref, |tx| {
                    tx.message_assignment(first["info"]["id"].as_str().unwrap_or_default())
                })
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
                self.revert_sources(session_ref, &session, &raws),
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
            let current: std::collections::BTreeMap<_, _> = raws
                .iter()
                .map(|raw| serde_json::from_str::<Value>(raw).expect("batch JSON"))
                .filter_map(|row| Some((row["info"]["id"].as_str()?.to_owned(), row)))
                .collect();
            for entry in entries.iter_mut().filter(|entry| entry.raw.is_empty()) {
                if let Some(served) = current.get(&entry.mid).and_then(|row| {
                    store::harness_content::served_message(profile, row)
                        .ok()
                        .filter(|served| store::transcript::digest(served) == entry.entry_digest)
                }) {
                    entry.raw = served.to_string();
                }
            }
        }
        // OpenCode may add summaries or usage metadata after an entry finished.
        // Surviving messages keep their first-seen info across a removal; changed
        // parts still participate in prefix comparison and rewriting.
        let first_seen: std::collections::BTreeMap<_, _> = entries
            .iter()
            .filter(|entry| !entry.raw.is_empty())
            .map(|entry| {
                let row: Value = serde_json::from_str(&entry.raw).map_err(unreadable!())?;
                Ok((entry.mid.as_str(), row["info"].clone()))
            })
            .collect::<Result<_, &'static str>>()?;
        for raw in &mut raws {
            let mut row: Value = serde_json::from_str(raw).expect("batch JSON");
            if let Some(info) = row["info"]["id"]
                .as_str()
                .and_then(|mid| first_seen.get(mid))
            {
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
            // Nothing the runner keeps changed, but the plugin's digests describe the
            // host's current copies; keep them, so the next start doesn't resync again.
            if !digests.is_empty() {
                self.store
                    .write(session_ref, |tx| {
                        tx.clear_model_digests()?;
                        for (mid, digest) in &digests {
                            tx.put_model_digest(mid, digest)?;
                        }
                        Ok(())
                    })
                    .map_err(unreadable!())?;
            }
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
        let abandoned = self
            .store
            .snapshot(session_ref, |tx| tx.prepared_cut::<PreparedCut>())
            .map_err(unreadable!())?;
        session.lineage_generation = session
            .lineage_generation
            .max(self.store.lineage_floor())
            .max(
                abandoned
                    .as_ref()
                    .map_or(0, |pending| pending.session.lineage_generation),
            )
            .saturating_add(1);
        session.lineage = super::compaction::lineage_id(session_ref, session.lineage_generation);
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
        let snapshot = store::transcript::FullSnapshot {
            cut: cut.clone(),
            seed: cut.as_ref().and_then(|cut| cut.fold_seed.clone()),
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
                let (_, previous_transport) = tx.transport()?;
                let fresh: Vec<_> = snapshot
                    .history
                    .iter()
                    .map(|raw| {
                        let value: Value =
                            serde_json::from_str(raw).map_err(|_| rusqlite::Error::InvalidQuery)?;
                        Ok((
                            tx.message_assignment(
                                value["info"]["id"]
                                    .as_str()
                                    .ok_or(rusqlite::Error::InvalidQuery)?,
                            )?
                            .is_none(),
                            value,
                        ))
                    })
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
                let kept: std::collections::BTreeSet<_> = fresh
                    .iter()
                    .filter_map(|(_, value)| value["info"]["id"].as_str())
                    .collect();
                tx.finish_output_ref_request("")?;
                for entry in &snapshot.entries {
                    if entry.ordinal >= first_ordinal && !kept.contains(entry.mid.as_str()) {
                        tx.remove_output_refs(&entry.mid)?;
                    }
                }
                tx.put_transcript(&session, &snapshot, &attribution, &runs, None)?;
                for (_, value) in &fresh {
                    let mid = value["info"]["id"]
                        .as_str()
                        .ok_or(rusqlite::Error::InvalidQuery)?;
                    tx.clear_live_message(mid)?;
                    tx.note_pending_native(mid, value)?;
                }
                tx.set_window_cut(&session.lineage, cut.as_ref())?;
                // The resynced window replaces what the model saw: keep only the
                // digests the plugin reported for it.
                tx.clear_model_digests()?;
                for (mid, digest) in &digests {
                    tx.put_model_digest(mid, digest)?;
                }
                tx.put_session(&session, now)?;
                if let Some(pending) = &abandoned {
                    tx.discard_prepared_lineage(&pending.session.lineage)?;
                }
                tx.clear_prepared_cut()?;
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
                tx.event(json!({"event":"lineage_changed","lineage_id":session.lineage}));
                for (fresh, value) in &fresh {
                    if *fresh {
                        super::subscribe::record_message(tx, value, true)?;
                    }
                }
                for value in &surviving_live {
                    let mid = value["info"]["id"]
                        .as_str()
                        .ok_or(rusqlite::Error::InvalidQuery)?;
                    if value["info"]["role"] == "user" && tx.message_assignment(mid)?.is_none() {
                        tx.defer_native_input(mid, value, true)?;
                    } else {
                        super::subscribe::record_message(tx, value, false)?;
                    }
                }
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
            .map_err(unreadable!())?;
        for mid in retired {
            self.finish_display(session_ref, &mid, &Value::Null);
        }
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
                .map_err(unreadable!())?;
        }
        self.remember_window_input(session_ref, &session, &snapshot.history)?;
        if let Err(failure) = self
            .ensure_setup_guarded(session_ref, &mut session, guard)
            .await
            .map_err(|_| "reopen")?
        {
            self.store
                .write(session_ref, |tx| {
                    tx.put_session(&session, now)?;
                    if failure.code == "unknown_cut" || failure.reason == "checkpoint_on_descent" {
                        tx.complete_transition(&session.lineage)?;
                    }
                    let (_, mut state) = tx.transport()?;
                    state["refusal"] = json!({"reason":failure.reason});
                    tx.put_transport(&state)
                })
                .map_err(unreadable!())?;
            return Err("compaction_setup_failed");
        }
        self.store
            .write(session_ref, |tx| tx.put_session(&session, now))
            .map_err(unreadable!())?;
        if let Some(compaction) = self.compaction() {
            let source = self
                .compaction_source(session_ref, &session)
                .map_err(unreadable!())?;
            compaction
                .numbering(
                    &super::compaction::lineage_of(session_ref, &session, source.as_ref()),
                    false,
                )
                .map_err(unreadable!())?;
        }
        self.observe_locked(session_ref, guard).await;
        self.store.window_changed(session_ref);
        Ok(BatchAck {
            staged,
            reopen: staged,
            assigned,
            ..Default::default()
        })
    }

    /// Unfinished sources have no ordinal. Point reads validate only those sources;
    /// the replacement transcript still comes exclusively from the plugin array.
    async fn revert_sources(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        raws: &[String],
    ) -> Result<(Vec<String>, Vec<Value>), &'static str> {
        let kept: std::collections::BTreeSet<_> = raws
            .iter()
            .filter_map(|raw| {
                serde_json::from_str::<Value>(raw).ok()?["info"]["id"]
                    .as_str()
                    .map(str::to_owned)
            })
            .collect();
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
            if kept.contains(&mid) {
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
                Some(raw) => {
                    live.push(serde_json::from_str(raw.get()).map_err(|_| "invalid_message")?)
                }
                None => retired.push(mid),
            }
        }
        Ok((retired, live))
    }

    fn remember_window_input(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        raws: &[String],
    ) -> Result<(), &'static str> {
        let mut messages: std::collections::BTreeMap<String, Value> = raws
            .iter()
            .map(|raw| {
                let value: Value = serde_json::from_str(raw).map_err(unreadable!())?;
                Ok((
                    value["info"]["id"]
                        .as_str()
                        .ok_or_else(|| unreadable!(missing))?
                        .to_owned(),
                    value,
                ))
            })
            .collect::<Result<_, &'static str>>()?;
        let (head, writers) = self
            .store
            .snapshot(session_ref, |tx| {
                Ok((
                    tx.entry_catalog(&session.lineage)?,
                    tx.window_writers(&session.lineage)?,
                ))
            })
            .map_err(unreadable!())?;
        let entries = writers
            .into_iter()
            .map(|(ordinal, mid, writer)| {
                Ok((
                    ordinal,
                    (
                        messages.remove(&mid).ok_or_else(|| unreadable!(missing))?,
                        writer,
                    ),
                ))
            })
            .collect::<Result<_, &'static str>>()?;
        self.window_inputs.lock().map_err(unreadable!())?.insert(
            session_ref.into(),
            Arc::new(super::compaction_source::WindowInput {
                lineage: session.lineage.clone(),
                first: head.first_ordinal,
                end: head.entry_count,
                entries,
            }),
        );
        Ok(())
    }
}
