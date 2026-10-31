//! The durable window transport adapter. Rendering and ingest happen outside the
//! model hook; a watcher wakes on committed runner or compaction changes.
use super::{store, Runner, SessionRecord};
use crate::bridge::shim_v4::{Batch, BatchAck, OpenState, RewriteRide, WatchState, WindowIngest};
use async_trait::async_trait;
use serde_json::{json, Value};

pub(super) const UNREADABLE: &str = "window_unreadable";

/// A `map_err` closure that answers `window_unreadable` and logs the error it replaces with
/// the call site, so a refused window read always names its cause in the module log.
macro_rules! unreadable {
    () => {
        |error| {
            tracing::warn!(target: "runner", at = concat!(file!(), ":", line!()), error = ?error,
                "a window read failed");
            $crate::runner::window::UNREADABLE
        }
    };
    // For an Option: the value that should be there is missing.
    (missing) => {{
        tracing::warn!(target: "runner", at = concat!(file!(), ":", line!()),
            "a window read found nothing where a value was expected");
        $crate::runner::window::UNREADABLE
    }};
}
pub(super) use unreadable;

// A manager owns its bridge and a runner owns its manager. The bridge must not
// complete that ownership cycle; only an in-flight ingest may retain the runner.
#[async_trait]
impl WindowIngest for std::sync::Weak<Runner> {
    fn record_call_dispatch(
        &self,
        session: &str,
        key: &str,
        module: &str,
        pin: &str,
    ) -> Result<(), &'static str> {
        self.upgrade()
            .ok_or("shim_unavailable")?
            .record_call_dispatch(session, key, module, pin)
    }
    async fn events(
        &self,
        session: &str,
        batch: crate::bridge::shim_v4::EventBatch,
    ) -> Result<(), &'static str> {
        self.upgrade()
            .ok_or("shim_unavailable")?
            .events(session, batch)
            .await
    }
    async fn cut(&self, session: &str) -> Result<Value, &'static str> {
        self.upgrade().ok_or("runner_stopped")?.cut(session).await
    }
    async fn open(&self, session: &str) -> Result<OpenState, &'static str> {
        self.upgrade()
            .ok_or("shim_unavailable")?
            .open(session)
            .await
    }
    async fn window_marker(&self, session: &str, key: Option<Value>) -> Result<(), &'static str> {
        self.upgrade()
            .ok_or("shim_unavailable")?
            .window_marker(session, key)
            .await
    }

    async fn batch(&self, session: &str, batch: Batch) -> Result<BatchAck, &'static str> {
        self.upgrade()
            .ok_or("shim_unavailable")?
            .batch(session, batch)
            .await
    }

    async fn refuse_message(
        &self,
        session: &str,
        mid: &str,
        reason: &'static str,
    ) -> Result<(), &'static str> {
        self.upgrade()
            .ok_or("shim_unavailable")?
            .refuse_message(session, mid, reason)
            .await
    }

    async fn watch(&self, session: &str, after_seq: u64) -> Result<WatchState, &'static str> {
        let mut changes = self
            .upgrade()
            .ok_or("shim_unavailable")?
            .store
            .changes(session);
        let lifetime = self.lifetime(session).ok();
        let mut force = false;
        loop {
            let update = self
                .upgrade()
                .ok_or("shim_unavailable")?
                .window_update(session, after_seq, force)
                .await?;
            if let Some(update) = update {
                return Ok(update);
            }
            changes.changed().await.map_err(|_| "runner_gone")?;
            force = self.lifetime(session).ok() != lifetime;
        }
    }

    fn lifetime(
        &self,
        session: &str,
    ) -> Result<Option<crate::bridge::shim_v4::Lifetime>, &'static str> {
        WindowIngest::lifetime(&*self.upgrade().ok_or("shim_unavailable")?, session)
    }

    async fn ride(&self, session: &str, request: RewriteRide) -> Result<Value, &'static str> {
        self.upgrade()
            .ok_or("shim_unavailable")?
            .ride(session, request)
            .await
    }

    async fn pre_user(
        &self,
        session: &str,
        blocks: Vec<String>,
    ) -> Result<Vec<String>, &'static str> {
        WindowIngest::pre_user(&*self.upgrade().ok_or("shim_unavailable")?, session, blocks).await
    }

    async fn hold(&self, session: &str, estimate: u64) -> Result<Value, &'static str> {
        self.upgrade()
            .ok_or("shim_unavailable")?
            .hold(session, estimate)
            .await
    }
}

impl Runner {
    /// The session lock for a bridge OPEN or BATCH, then the store's writer, each
    /// within its bridge deadline ([`crate::bridge::shim_v4::SESSION_LOCK_WAIT`],
    /// [`crate::bridge::shim_v4::STORE_WAIT`]), or the named retryable refusal. The lock
    /// comes first so the writer is checked right before the request's own writes.
    async fn bridge_lock(
        &self,
        session_ref: &str,
    ) -> Result<super::session_lock::SessionGuard, &'static str> {
        use crate::bridge::shim_v4::{SESSION_BUSY, SESSION_LOCK_WAIT};
        let guard = tokio::time::timeout(SESSION_LOCK_WAIT, self.lock(session_ref))
            .await
            .map_err(|_| {
                tracing::warn!(target: "thalamus-harness.window", session = session_ref,
                    refusal = SESSION_BUSY, "bridge request refused: session lock not free in time");
                SESSION_BUSY
            })?;
        self.store_writer_ready().await?;
        Ok(guard)
    }

    /// Waits up to [`crate::bridge::shim_v4::STORE_WAIT`] for the store's single writer
    /// to be free, refusing [`crate::bridge::shim_v4::STORE_BUSY`] otherwise. Store
    /// calls are synchronous and cannot be abandoned midway, so this checks the writer
    /// once before a bridge request starts writing; it bounds a wait behind a writer
    /// that is stuck, not each later write of the request.
    async fn store_writer_ready(&self) -> Result<(), &'static str> {
        use crate::bridge::shim_v4::{store_wait, STORE_BUSY};
        if self.store.writer_free_within(store_wait()).await {
            return Ok(());
        }
        tracing::warn!(target: "thalamus-harness.window", refusal = STORE_BUSY,
            "bridge request refused: store writer not free in time");
        Err(STORE_BUSY)
    }

    /// A hold or ride can apply a cut after the delivery-time render deferred it.
    /// Wake the window watcher to prepare its lineage off the transform hook;
    /// applying the view must not wait for the next lineage's provider Setup.
    pub(super) fn queue_cut_preparation(&self, session_ref: &str) -> Result<(), &'static str> {
        let Some(compaction) = self.compaction() else {
            return Ok(());
        };
        if compaction
            .marker_due(session_ref)
            .map_err(unreadable!())?
            .is_some()
        {
            let changed = self
                .store
                .write(session_ref, |tx| {
                    let (_, mut state) = tx.transport()?;
                    if state["cut_ready"] == true {
                        return Ok(false);
                    }
                    state["view_dirty"] = json!(true);
                    tx.put_transport(&state)?;
                    Ok(true)
                })
                .map_err(unreadable!())?;
            if changed {
                self.store.window_changed(session_ref);
            }
        }
        Ok(())
    }

    /// Read the current watch answer separately from waiting for a change: no strong
    /// Runner reference may be retained across the idle wait by the bridge adapter.
    /// `force` answers even when no new state was committed: the session's lifetime
    /// changed, and the reply's tool gate record must reach the plugin now.
    async fn window_update(
        &self,
        session: &str,
        after_seq: u64,
        force: bool,
    ) -> Result<Option<WatchState>, &'static str> {
        let lineage_changed = self
            .store
            .snapshot(session, |tx| {
                let record: SessionRecord = tx.session()?.ok_or(rusqlite::Error::InvalidQuery)?;
                let state = tx.transport()?.1;
                Ok(state["lineage"] != record.lineage || state["view_dirty"] == true)
            })
            .map_err(unreadable!())?;
        if lineage_changed {
            self.prepare_window(session).await?;
        }
        let (seq, state) = self.window_state(session, Some(Some(after_seq)))?;
        Ok((force || seq > after_seq).then_some(WatchState {
            seq,
            render_tags: state.render_tags,
            fields: state.fields,
        }))
    }

    /// Prepare a replacement render when a view is committed or a lineage moves.
    /// Batches do not call this: ordinary appends reuse the shim's rendered prefix.
    pub(super) async fn prepare_window(&self, session_ref: &str) -> Result<(), &'static str> {
        let guard = self.lock(session_ref).await;
        self.prepare_window_guarded(session_ref, guard).await
    }

    /// [`Runner::prepare_window`] under a session lock the caller already holds.
    async fn prepare_window_guarded(
        &self,
        session_ref: &str,
        guard: super::session_lock::SessionGuard,
    ) -> Result<(), &'static str> {
        let mut _guard = Some(guard);
        let mut session = self
            .session(session_ref)
            .map_err(unreadable!())?
            .ok_or("session_missing")?;
        let setup = self
            .ensure_setup_guarded(session_ref, &mut session, &mut _guard)
            .await
            .map_err(|_| "reopen")?;
        session = self
            .session(session_ref)
            .map_err(unreadable!())?
            .ok_or("session_missing")?;
        if setup.is_err() {
            self.store
                .write(session_ref, |tx| tx.put_session(&session, self.now()))
                .map_err(unreadable!())?;
            return Err("compaction_setup_failed");
        }
        let mut rendered = crate::compaction::service::Rendered {
            version: 0,
            edits: Vec::new(),
        };
        // A head's Setup waits until its plugin names where its window starts, which
        // an open from the chat hook (before the first transform) can't do. Until then
        // there's no view to render: the open answers without one, and the plugin's
        // next open, carrying the window's marker, runs Setup and renders it.
        let setup_held = session.compaction.is_some()
            && session.setup_lineage.as_ref() != Some(&session.lineage);
        // A head holds no messages in the store until its plugin's first step batch
        // reports the history OpenCode held, so a view's edits name messages the store
        // can't find yet. The open answers without a view and says it is pending; the
        // plugin sends that batch, opens again, and renders the view before the step.
        let mut view_pending = session.compaction.is_some()
            && !setup_held
            && session.head
            && !self.host_captured(session_ref, &session);
        // A view Setup named as due must be applied before any render: without it the
        // window would render only Setup's initial view in front of the whole history.
        // The fetch runs without the session's lock, because the provider may read this
        // session through `session.read` while it builds the view; the answer is applied
        // under the lock against the session as it is then.
        if let (Some(compaction), Some(record), false, false) = (
            self.compaction(),
            session.compaction.as_ref(),
            setup_held,
            view_pending,
        ) {
            let project_root = super::canonical_root(std::path::Path::new(&session.project_root))
                .map_err(|_| "project_root_unresolved")?;
            let pending = compaction
                .pending_due_view(
                    session_ref,
                    record,
                    crate::compaction::service::Project {
                        root: &project_root,
                        id: session.project_id(),
                        scope: session.launch.scope.as_ref(),
                    },
                )
                .map_err(unreadable!())?;
            if let Some((due, client)) = pending {
                let fetched = self
                    .session_io_identity(
                        session_ref,
                        &mut _guard,
                        crate::compaction::service::fetch_due_view(session_ref, &client, &due),
                    )
                    .await;
                let applied = match fetched {
                    Ok(Some(view)) => {
                        session = self
                            .session(session_ref)
                            .map_err(unreadable!())?
                            .ok_or("session_missing")?;
                        let source = self
                            .compaction_source(session_ref, &session)
                            .map_err(unreadable!())?;
                        compaction
                            .intake_due_view(
                                &super::compaction::lineage_of(
                                    session_ref,
                                    &session,
                                    source.as_ref(),
                                ),
                                &view,
                                &due,
                            )
                            .map_err(unreadable!())?
                    }
                    Ok(None) => false,
                    // The session moved on while the view was fetched; the plugin's next
                    // open fetches it again for the session as it is then.
                    Err(error) if super::io_phase::stale(&error) => false,
                    Err(error) => return Err((unreadable!())(error)),
                };
                if !applied {
                    tracing::warn!(target: "thalamus-harness.compaction", session = session_ref,
                        "the view Setup named as due is not applied; the window waits for it");
                    view_pending = true;
                }
            }
        }
        if let (Some(compaction), Some(mut record), false, false) = (
            self.compaction(),
            session.compaction.clone(),
            setup_held,
            view_pending,
        ) {
            let source = self
                .compaction_source(session_ref, &session)
                .map_err(unreadable!())?;
            rendered = compaction
                .prepare_window_view(
                    super::compaction::lineage_of(session_ref, &session, source.as_ref()),
                    &mut record,
                )
                .map_err(|error| {
                    tracing::warn!(target: "thalamus-harness.compaction", error = %error, "window view rendering failed");
                    "window_render_failed"
                })?;
            session.compaction = Some(record);
        }
        #[cfg(feature = "runner-crash-hooks")]
        let capture_source = crate::compaction::model_capture::source_token(
            session_ref,
            &session.lineage,
            rendered.version,
        );
        if self
            .compaction()
            .is_some_and(|compaction| compaction.marker_due(session_ref).ok().flatten().is_some())
        {
            self.store
                .write(session_ref, |tx| tx.put_session(&session, self.now()))
                .map_err(unreadable!())?;
            drop(_guard);
            self.prepare_cut(session_ref, &session, &rendered).await?;
            self.store.window_changed(session_ref);
            return Ok(());
        }
        self.store
            .write(session_ref, |tx| {
                let sends: Vec<super::SendRecord> = tx.window_landings(&session.lineage)?;
                rendered
                    .edits
                    .extend(super::tool_result::appends(&sends, &session.lineage, tx)?);
                if !rendered.edits.is_empty() {
                    rendered.version = super::tool_result::version(&rendered.edits);
                }
                super::recovery::hide_dropped(&tx.crash_edits()?, &mut rendered);
                let (_, mut state) = tx.transport()?;
                if state["lineage"] != session.lineage {
                    state = json!({});
                }
                state["lineage"] = json!(session.lineage);
                state["view_dirty"] = json!(false);
                state["view_pending"] = json!(view_pending);
                #[cfg(feature = "runner-crash-hooks")]
                {
                    state["capture_source"] = json!(capture_source);
                }
                tx.put_session(&session, self.now())?;
                tx.put_transport(&state)?;
                tx.put_view(
                    &session.lineage,
                    &json!({"view_version":rendered.version,"edits":rendered.edits}),
                )
            })
            .map_err(unreadable!())?;
        drop(_guard);
        self.prepare_cut(session_ref, &session, &rendered).await?;
        self.store.window_changed(session_ref);
        Ok(())
    }

    #[cfg(feature = "runner-crash-hooks")]
    pub(super) fn capture_window_steps(
        &self,
        session_ref: &str,
        steps: &[crate::bridge::shim_v4::Step],
    ) {
        let _ = self.store.snapshot(session_ref, |tx| {
            crate::compaction::model_capture::record_window_inputs(
                session_ref,
                steps.iter().filter_map(|step| step.model_input.as_ref()),
                |mid| {
                    tx.message_assignment(mid)
                        .ok()
                        .flatten()
                        .map(|entry| entry.ordinal)
                },
            );
            Ok(())
        });
    }

    pub(super) fn window_state(
        &self,
        session_ref: &str,
        view_after: Option<Option<u64>>,
    ) -> Result<(u64, OpenState), &'static str> {
        self.window_state_with_cursor(session_ref, view_after, None)
    }

    pub(super) fn window_state_with_cursor(
        &self,
        session_ref: &str,
        view_after: Option<Option<u64>>,
        acked_override: Option<Value>,
    ) -> Result<(u64, OpenState), &'static str> {
        let cache_ttl = self
            .compaction()
            .map(|c| c.cache_ttl_state(session_ref))
            .transpose()
            .map_err(unreadable!())?
            .flatten();
        // The delivery ledger shares the store connection. Resolve ids before
        // opening the window transaction, rather than nesting a ledger read in it.
        let sends: Vec<super::SendRecord> = self
            .store
            .read(session_ref, |tx| tx.live_sends())
            .map_err(unreadable!())?;
        let steer_mids = {
            let ledger = self.ledger.lock().map_err(unreadable!())?;
            let mut mids = std::collections::BTreeMap::new();
            for send in sends.iter().filter(|send| send.delivery == "steer") {
                if let Some(ids) = ledger
                    .record(&thalamus_harness::contract::DeliveryId(
                        send.delivery_id.clone(),
                    ))
                    .map_err(unreadable!())?
                    .and_then(|r| r.host_metadata)
                {
                    mids.insert(send.send_id.clone(), ids.message_id.0);
                }
            }
            mids
        };
        let compaction = self.compaction();
        #[cfg(test)]
        if let Some((reached, resume)) = WINDOW_STATE_PAUSE.with(std::cell::Cell::take) {
            reached.send(()).ok();
            resume.recv().ok();
        }
        self.store.write(session_ref, |tx| {
            let session: SessionRecord = tx.session()?.ok_or(rusqlite::Error::InvalidQuery)?;
            // Read with the session's lineage in one transaction: a cut moves both in one
            // commit, and a checkpoint read before it beside a lineage read after it gave
            // the plugin the new lineage with the old line's numbering.
            let checkpoint = match &compaction {
                Some(compaction) => tx.tag_checkpoint(compaction.tags())?,
                None => 0,
            };
            let head = tx.window_head(&session.lineage)?;
            let (_, mut state) = tx.transport()?;
            // A refusal is attached to its lineage; a rewrite is the only way to
            // discard the oversized message that made later model sends unsafe.
            if state["lineage"] != session.lineage {
                state = json!({"lineage": session.lineage});
            }
            let acked = if let Some(acked) = &acked_override { acked.clone() } else { json!(tx.newest_host_entry(&session.lineage)?.map(|entry| {
                let message: Value = serde_json::from_str(&entry.raw).unwrap_or(Value::Null);
                json!({"mid":entry.mid,"ordinal":entry.ordinal,
                    "last_part_id":message["parts"].as_array().and_then(|p| p.last()).map(|p| &p["id"]),
                    "last_digest":store::transcript::digest(&message)})
            })) };
            let limits = super::run_params::of_session(&session.frozen);
            let mut sends = tx.live_sends::<super::SendRecord>()?;
            let has_active_run = tx.has_active_run(&session.lineage)?;
            let mut pending = std::collections::BTreeMap::new();
            let mut withdrawals = Vec::new();
            let mut steers = Vec::new();
            let mut latest = std::collections::BTreeMap::new();
            let eligible = |send: &&super::SendRecord| send.lineage == session.lineage && send.state == super::SendState::Accepted && send.delivered.as_ref().is_none_or(|d| d.r#as == "pending");
            for send in sends.iter().filter(eligible) {
                let Some(order) = &send.ordered else { continue };
                if order.withdraw_requested { withdrawals.push(json!({"id":order.proof_id,"mid":steer_mids.get(&send.send_id)})); continue; }
                let slot = super::tool_result::slot(send).ok_or(rusqlite::Error::InvalidQuery)?;
                if matches!(send.delivery.as_str(), "" | "steer") { latest.insert(slot.clone(), order.proof_id.clone()); }
                if send.delivery == "steer" && !send.delivered.as_ref().is_some_and(|d| d.is_delivered()) {
                    if let Some(mid) = steer_mids.get(&send.send_id) {
                        steers.push(json!({"id":order.proof_id,"mid":mid,"slot":slot}));
                    }
                }
                if !send.delivery.is_empty() || send.prompt.is_none() { continue; }
                // An idle tool-result offer would defer fallback until the next
                // owner's model step, racing that step's final response.
                if has_active_run && !order.tool_result_passed && order.modes.first() == Some(&cortexkit_role_llm_runner::delivery_order::Mode::ToolResult) {
                    let files = tx.delivery_files(&send.delivery_id)?;
                    let file_message = if files.is_empty() { Value::Null } else {
                        let native = session.host.as_ref().map_or("", |host| host.native_id.0.as_str());
                        let raw = super::tool_result::entry(&send.send_id, native, &super::tool_result::entry_mid(&send.send_id), "", "", send.accepted_at, files);
                        let mut message: Value = serde_json::from_str(&raw).map_err(|_| rusqlite::Error::InvalidQuery)?;
                        message["parts"].as_array_mut().ok_or(rusqlite::Error::InvalidQuery)?.retain(|part| part["type"] == "file");
                        message
                    };
                    pending.insert(slot.clone(), json!({"id":order.proof_id,"slot":slot,"text":send.prompt,"fallback":order.modes.len()>1,
                        "file_message":file_message}));
                }
            }
            let swap_masks: Vec<_> = steers.iter().filter(|steer| latest.get(steer["slot"].as_str().unwrap()).is_some_and(|id| steer["id"] != *id)).filter_map(|steer| steer["mid"].as_str().map(str::to_owned)).collect();
            steers.retain(|steer| latest.get(steer["slot"].as_str().unwrap()).is_some_and(|id| steer["id"] == *id));
            pending.retain(|slot, value| latest.get(slot).is_some_and(|id| value["id"] == *id));
            let offered: std::collections::BTreeSet<_> = pending.values().chain(&steers).filter_map(|value| value["id"].as_str().map(str::to_owned)).collect();
            for send in &mut sends {
                if send.ordered.as_ref().is_some_and(|order|offered.contains(&order.proof_id)) {
                    if let Some(order) = send.ordered.as_mut().filter(|order| !order.offered) { order.offered = true; tx.put_send(&send.send_id, send)?; }
                }
            }
            let prior_masks: std::collections::BTreeSet<_> = state["withdrawal_masks"].as_array().into_iter().flatten().filter_map(Value::as_str).map(str::to_owned).collect();
            let masks: Vec<_> = withdrawals.iter().filter_map(|withdrawal| withdrawal["mid"].as_str().map(str::to_owned)).chain(swap_masks).collect();
            if masks.iter().cloned().collect::<std::collections::BTreeSet<_>>() != prior_masks {
                let permanent: std::collections::BTreeSet<_> = tx.crash_edits()?.into_iter().filter(|edit| edit.part_key == "*").map(|edit| edit.mid).collect();
                let view=tx.stored_view(&session.lineage)?.unwrap_or_else(|| json!({"view_version":0,"edits":[]}));
                let mut edits=view["edits"].as_array().cloned().unwrap_or_default();
                edits.retain(|edit| !(edit["op"] == "remove_message" && edit["mid"].as_str().is_some_and(|mid| prior_masks.contains(mid) && !permanent.contains(mid))));
                for mid in &masks {
                    if !edits.iter().any(|edit| edit["op"] == "remove_message" && edit["mid"] == *mid) { edits.push(json!({"op":"remove_message","mid":mid})); }
                }
                let typed: Vec<crate::bridge::shim::Edit> = serde_json::from_value(json!(edits)).map_err(|_| rusqlite::Error::InvalidQuery)?;
                tx.put_view(&session.lineage,&json!({"view_version":super::tool_result::version(&typed),"edits":typed}))?;
                let (_,updated)=tx.transport()?;
                state["view_seq"]=updated["view_seq"].clone();
                state["view_version"]=updated["view_version"].clone();
            }
            state["withdrawal_masks"] = json!(masks);
            let setup = session.compaction.as_ref().and_then(|c| c.setup.as_ref());
            let wait = setup.and_then(|s| s.ceiling.as_ref()).map_or(0, |c| c.wait_ms);
            state["first_ordinal"] = json!(head.first_ordinal);
            state["cut_ready"] = json!(state["cut_ready"] == true);
            state["cut"] = json!(head.cut);
            state["render_tags"] = json!(head.render_tags);
            // A session answering its structured output as final text records its replies
            // as never cleaned, so every exposure keeps that text as the model wrote it.
            state["raw_replies"] = json!(super::structured::raw_final_text(&session.frozen));
            state["checkpoint"] = json!(checkpoint);
            state["acked"] = json!(acked);
            let newest = tx.newest_entry_run(&session.lineage)?.flatten();
            let mut run: Option<super::read::RunMeta> = match newest.as_deref() { Some(id) => tx.run_state(id)?, None => None };
            if run.is_none() {run=tx.live_runs::<super::read::RunMeta>()?.into_iter().rev().find(|run|run.state=="active");}
            if state["native_unlimited"]==true {run=None;}
            let facts=match &run {Some(run)=>tx.run_facts(&session.lineage,&run.run_id)?,None=>None};
            let steps=facts.as_ref().map_or(0,|facts|facts.completed_steps);
            // Wire limits must be exact JavaScript integers. OpenCode still applies
            // the model's smaller output limit; the frozen contract value is unchanged.
            state["limits"] = json!({"max_output_tokens":limits.max_output_tokens.map(|cap|cap.min((1<<53)-1)),"max_steps":limits.max_steps.map(|max|max.min((1<<53)-1)),"run_id":run.as_ref().map(|r| &r.run_id),"start_mid":run.as_ref().and_then(|run|run.start_message.as_deref()),"completed_steps":steps,"completed_through_ordinal":facts.as_ref().and_then(|facts|facts.final_assistant),"final_step":limits.max_steps.is_some_and(|max| steps + 1 >= max)});
            state["native_run_ids"] = json!(true);
            // A head carries on history OpenCode held before this module served it, and a
            // relaunched host may hold messages written while it was stopped; no event
            // announces either. Until a model step has captured OpenCode's array, the plugin
            // holds event-learned messages, so none is numbered ahead of that history.
            state["capture_first"] = json!(session.head || state["host_captured"] == false);
            let mut ordered_pending=Vec::new();
            for send in &sends {if let Some(slot)=super::tool_result::slot(send) {if let Some(landing)=pending.remove(&slot) {ordered_pending.push(landing);}}}
            state["pending_landings"] = json!(ordered_pending);
            state["withdrawals"] = json!(withdrawals);
            state["pending_steers"] = json!(steers);
            state["ceiling"] = json!(setup.and_then(|s| s.ceiling.as_ref()));
            state["cache_ttl"] = json!(cache_ttl.clone().unwrap_or_else(|| setup.and_then(|s| s.cache_ttl.clone())));
            state["system_digest"] = json!(crate::compaction::service::system_digest(session.launch.bootstrap.system.as_deref()));
            state["surface_changed"] = json!(session.change.ride_due);
            state["step_budget_ms"] = json!(crate::compaction::service::STEP_BASE_MS + crate::compaction::contract::ride::MAX_REWRITE_RIDE_DEADLINE_MS + wait);
            let seq = tx.put_transport(&state)?;
            let mut fields = state.as_object().cloned().ok_or(rusqlite::Error::InvalidQuery)?;
            #[cfg(feature = "runner-crash-hooks")]
            fields.insert("capture_steps".into(), json!(std::env::var_os(super::crash_hook::CRASH_DIR_ENV).is_some()));
            fields.remove("render_tags");
            fields.remove("last_step");
            fields.remove("render_seq");
            if view_after==Some(None) {fields.insert("seq".into(),json!(seq));}
            if let Some(after)=view_after { if let Some(view)=tx.view_for_send(&session.lineage,after)? { fields.insert("view".into(),view); fields.insert("owned_ranges".into(),json!(tx.owned_ranges(&session.lineage)?)); } }
            Ok((seq, OpenState { render_tags: head.render_tags, fields }))
        }).map_err(unreadable!())
    }
}

#[cfg(test)]
type Pause = (std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>);

#[cfg(test)]
thread_local! {
    /// A test parks this thread's next window-state build here, just before its
    /// transaction, and resumes it with the sender: anything the build read before its
    /// transaction can then be overtaken by a commit made while it waits.
    pub(super) static WINDOW_STATE_PAUSE: std::cell::Cell<Option<Pause>> = const { std::cell::Cell::new(None) };
}

#[async_trait]
impl WindowIngest for Runner {
    fn record_call_dispatch(
        &self,
        session: &str,
        key: &str,
        module: &str,
        pin: &str,
    ) -> Result<(), &'static str> {
        self.store
            .write(session, |tx| tx.record_call_dispatch(key, module, pin))
            .map_err(unreadable!())
    }
    async fn events(
        &self,
        session: &str,
        batch: crate::bridge::shim_v4::EventBatch,
    ) -> Result<(), &'static str> {
        self.ingest_events(session, batch).await
    }
    async fn cut(&self, session: &str) -> Result<Value, &'static str> {
        self.activate_cut(session).await
    }
    async fn pre_user(
        &self,
        session_ref: &str,
        blocks: Vec<String>,
    ) -> Result<Vec<String>, &'static str> {
        self.pre_user_typed(session_ref, blocks)
            .await
            .map_err(|refusal| {
                if refusal.code == "pre_user_unavailable" {
                    "pre_user_unavailable"
                } else {
                    "shim_unavailable"
                }
            })
    }
    async fn ride(
        &self,
        session_ref: &str,
        request: crate::bridge::shim_v4::RewriteRide,
    ) -> Result<Value, &'static str> {
        let mut guard = Some(self.lock(session_ref).await);
        let mut session = self
            .session(session_ref)
            .map_err(unreadable!())?
            .ok_or("session_missing")?;
        // The ride an applied plan change asked for has arrived.
        if session.change.ride_due
            && matches!(
                request.cause,
                crate::compaction::contract::ride::RideCause::SurfaceChange
            )
        {
            session.change.ride_due = false;
            let now = self.now();
            self.store
                .write(session_ref, |tx| tx.put_session(&session, now))
                .map_err(unreadable!())?;
            self.store.window_changed(session_ref);
        }
        let (Some(compaction), Some(mut record)) = (self.compaction(), session.compaction.clone())
        else {
            return Ok(json!({"nothing":true}));
        };
        compaction
            .begin_rewrite(session_ref, &record, &request)
            .map_err(|_| "ride_unavailable")?;
        let fetched = match self
            .session_io(
                session_ref,
                &mut guard,
                compaction.fetch_rewrite(
                    session_ref,
                    &record,
                    crate::compaction::service::Project {
                        root: &session.project_root,
                        id: session.project_id(),
                        scope: session.launch.scope.as_ref(),
                    },
                    &request,
                ),
            )
            .await
        {
            Ok(result) => result.map_err(|_| "ride_unavailable")?,
            Err(_) => return Ok(json!({"nothing":true,"reason":"stale_ride"})),
        };
        session = self
            .session(session_ref)
            .map_err(unreadable!())?
            .ok_or("session_missing")?;
        record = session.compaction.clone().ok_or("compaction_missing")?;
        let source = self
            .compaction_source(session_ref, &session)
            .map_err(unreadable!())?;
        let mut answer = compaction
            .finish_rewrite(
                super::compaction::lineage_of(session_ref, &session, source.as_ref()),
                &mut record,
                fetched,
            )
            .map_err(|_| "ride_unavailable")?;
        session.compaction = Some(record);
        self.store
            .write(session_ref, |tx| {
                let (_, mut state) = tx.transport()?;
                if let Some(view) = answer.get_mut("view") {
                    let mut rendered = crate::compaction::service::Rendered {
                        version: view["view_version"]
                            .as_u64()
                            .ok_or(rusqlite::Error::InvalidQuery)?,
                        edits: serde_json::from_value(view["edits"].clone())
                            .map_err(|_| rusqlite::Error::InvalidQuery)?,
                    };
                    super::recovery::hide_dropped(&tx.crash_edits()?, &mut rendered);
                    *view = json!({"view_version":rendered.version,"edits":rendered.edits});
                    tx.put_view(&session.lineage, view)?;
                    state = tx.transport()?.1;
                }
                tx.put_session(&session, self.now())?;
                tx.put_transport(&state)
            })
            .map_err(unreadable!())?;
        self.queue_cut_preparation(session_ref)?;
        self.store.window_changed(session_ref);
        if self
            .session_io(session_ref, &mut guard, compaction.republish(session_ref))
            .await
            .is_err()
        {
            return Ok(json!({"nothing":true,"reason":"stale_ride"}));
        }
        Ok(answer)
    }

    async fn hold(&self, session: &str, _estimate: u64) -> Result<Value, &'static str> {
        if self
            .store
            .snapshot(session, |tx| {
                Ok(tx.transport()?.1["refusal"]["reason"] == "transcript_unreadable")
            })
            .map_err(unreadable!())?
        {
            return Err("transcript_unreadable");
        }
        match self.compaction_hold(session).await {
            crate::compaction::service::StepOutcome::Send(mut rendered) => {
                self.store
                    .snapshot(session, |tx| {
                        let record: SessionRecord =
                            tx.session()?.ok_or(rusqlite::Error::InvalidQuery)?;
                        rendered.edits.extend(super::tool_result::appends(
                            &tx.window_landings(&record.lineage)?,
                            &record.lineage,
                            tx,
                        )?);
                        super::recovery::hide_dropped(&tx.crash_edits()?, &mut rendered);
                        Ok(())
                    })
                    .map_err(unreadable!())?;
                if !rendered.edits.is_empty() {
                    rendered.version = super::tool_result::version(&rendered.edits);
                }
                Ok(
                    json!({"send":true,"view":{"view_version":rendered.version,"edits":rendered.edits}}),
                )
            }
            crate::compaction::service::StepOutcome::Ceiling(detail) => {
                Ok(json!({"ceiling":detail}))
            }
            crate::compaction::service::StepOutcome::Unavailable(reason) => Err(reason),
        }
    }
    async fn window_marker(&self, session: &str, key: Option<Value>) -> Result<(), &'static str> {
        let _guard = self.bridge_lock(session).await?;
        let record = self
            .session(session)
            .map_err(unreadable!())?
            .ok_or("session_missing")?;
        let native = record.host.as_ref().map(|host| host.native_id.0.clone());
        self.store
            .write(session, |tx| {
                if let Some(adoption) = key
                    .as_ref()
                    .zip(native.as_deref())
                    .and_then(|(key, native)| super::window_ingest::key_adoption(key, native))
                {
                    super::window_ingest::adopt(tx, &record, &adoption)?;
                }
                tx.set_anchor_checked(&record.lineage)
            })
            .map_err(unreadable!())?;
        Ok(())
    }
    async fn open(&self, session: &str) -> Result<OpenState, &'static str> {
        let guard = self.bridge_lock(session).await?;
        self.prepare_window_guarded(session, guard).await?;
        let (_, mut state) = self.window_state(session, Some(None))?;
        // What the model saw of each message in the window, so the plugin can check
        // before its first model call that none changed while the host was stopped
        //. Read once per open.
        if let Some(lineage) = state.fields.get("lineage").and_then(Value::as_str) {
            let digests = self
                .store
                .snapshot(session, |tx| tx.window_model_digests(lineage))
                .map_err(unreadable!())?;
            if !digests.is_empty() {
                state
                    .fields
                    .insert("frozen_digests".into(), Value::Object(digests));
            }
        }
        Ok(state)
    }

    async fn batch(&self, session_ref: &str, batch: Batch) -> Result<BatchAck, &'static str> {
        let guard = self.bridge_lock(session_ref).await?;
        let mut guard = Some(guard);
        self.batch_locked(session_ref, batch, true, &mut guard)
            .await
    }

    async fn refuse_message(
        &self,
        session: &str,
        mid: &str,
        reason: &'static str,
    ) -> Result<(), &'static str> {
        self.store_writer_ready().await?;
        self.store
            .write(session, |tx| {
                let (_, mut state) = tx.transport()?;
                tx.refuse_window(reason, self.now())?;
                state["refusal"] = json!({"mid":mid,"reason":reason});
                tx.put_transport(&state)
            })
            .map_err(unreadable!())?;
        self.store.window_changed(session);
        Ok(())
    }

    async fn watch(&self, session: &str, after_seq: u64) -> Result<WatchState, &'static str> {
        let mut changes = self.store.changes(session);
        let lifetime = WindowIngest::lifetime(self, session).ok();
        let mut force = false;
        loop {
            if let Some(update) = self.window_update(session, after_seq, force).await? {
                return Ok(update);
            }
            changes.changed().await.map_err(|_| "runner_gone")?;
            // An end or retirement commits without a new window state; answer anyway
            // so the plugin's tool gate learns of it before the long poll times out.
            force = WindowIngest::lifetime(self, session).ok() != lifetime;
        }
    }

    fn lifetime(
        &self,
        session: &str,
    ) -> Result<Option<crate::bridge::shim_v4::Lifetime>, &'static str> {
        self.store
            .snapshot(session, |tx| tx.lifetime())
            .map_err(unreadable!())
    }
}
