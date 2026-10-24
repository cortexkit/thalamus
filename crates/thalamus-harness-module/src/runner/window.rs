//! The durable window transport adapter. Rendering and ingest happen outside the
//! model hook; a watcher wakes on committed runner or compaction changes.
use super::{store, Runner, SessionRecord};
use crate::bridge::shim_v4::{
    Assigned, Batch, BatchAck, OpenState, ProofAck, RewriteRide, WatchState, WindowIngest,
};
use async_trait::async_trait;
use serde_json::{json, Value};

const UNREADABLE: &str = "window_unreadable";

// A manager owns its bridge and a runner owns its manager. The bridge must not
// complete that ownership cycle; only an in-flight ingest may retain the runner.
#[async_trait]
impl WindowIngest for std::sync::Weak<Runner> {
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
        loop {
            let update = self
                .upgrade()
                .ok_or("shim_unavailable")?
                .window_update(session, after_seq)
                .await?;
            if let Some(update) = update {
                return Ok(update);
            }
            changes.changed().await.map_err(|_| "runner_gone")?;
        }
    }

    async fn ride(&self, session: &str, request: RewriteRide) -> Result<Value, &'static str> {
        self.upgrade()
            .ok_or("shim_unavailable")?
            .ride(session, request)
            .await
    }

    async fn hold(&self, session: &str, estimate: u64) -> Result<Value, &'static str> {
        self.upgrade()
            .ok_or("shim_unavailable")?
            .hold(session, estimate)
            .await
    }
}

impl Runner {
    /// Read the current watch answer separately from waiting for a change: no strong
    /// Runner reference may be retained across the idle wait by the bridge adapter.
    async fn window_update(
        &self,
        session: &str,
        after_seq: u64,
    ) -> Result<Option<WatchState>, &'static str> {
        let lineage_changed = self
            .store
            .snapshot(session, |tx| {
                let record: SessionRecord = tx.session()?.ok_or(rusqlite::Error::InvalidQuery)?;
                let state = tx.transport()?.1;
                Ok(state["lineage"] != record.lineage || state["view_dirty"] == true)
            })
            .map_err(|_| UNREADABLE)?;
        if lineage_changed {
            self.prepare_window(session).await?;
        }
        let (seq, state) = self.window_state(session, Some(Some(after_seq)))?;
        Ok((seq > after_seq).then_some(WatchState {
            seq,
            render_tags: state.render_tags,
            fields: state.fields,
        }))
    }

    /// Prepare a replacement render when a view is committed or a lineage moves.
    /// Batches do not call this: ordinary appends reuse the shim's rendered prefix.
    pub(super) async fn prepare_window(&self, session_ref: &str) -> Result<(), &'static str> {
        let _guard = self.lock(session_ref).await;
        let mut session = self
            .session(session_ref)
            .map_err(|_| UNREADABLE)?
            .ok_or("session_missing")?;
        if self.ensure_setup(session_ref, &mut session).await.is_err() {
            self.store
                .write(session_ref, |tx| tx.put_session(&session, self.now()))
                .map_err(|_| UNREADABLE)?;
            return Err("compaction_setup_failed");
        }
        let mut rendered = crate::compaction::service::Rendered {
            version: 0,
            edits: Vec::new(),
        };
        if let (Some(compaction), Some(mut record)) =
            (self.compaction(), session.compaction.clone())
        {
            let source = self
                .compaction_source(session_ref, &session)
                .map_err(|_| UNREADABLE)?;
            rendered = compaction
                .window_view(
                    super::compaction::lineage_of(session_ref, &session, source.as_ref()),
                    &mut record,
                )
                .map_err(|_| "window_render_failed")?;
            session.compaction = Some(record);
        }
        if self
            .compaction()
            .is_some_and(|compaction| compaction.marker_due(session_ref).ok().flatten().is_some())
        {
            self.store
                .write(session_ref, |tx| tx.put_session(&session, self.now()))
                .map_err(|_| UNREADABLE)?;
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
                tx.put_session(&session, self.now())?;
                tx.put_transport(&state)?;
                tx.put_view(
                    &session.lineage,
                    &json!({"view_version":rendered.version,"edits":rendered.edits}),
                )
            })
            .map_err(|_| UNREADABLE)?;
        drop(_guard);
        self.prepare_cut(session_ref, &session, &rendered).await?;
        self.store.window_changed(session_ref);
        Ok(())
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
            .map_err(|_| UNREADABLE)?
            .flatten();
        // The delivery ledger shares the store connection. Resolve ids before
        // opening the window transaction, rather than nesting a ledger read in it.
        let sends: Vec<super::SendRecord> = self
            .store
            .read(session_ref, |tx| tx.live_sends())
            .map_err(|_| UNREADABLE)?;
        let steer_mids = {
            let ledger = self.ledger.lock().map_err(|_| UNREADABLE)?;
            let mut mids = std::collections::BTreeMap::new();
            for send in sends.iter().filter(|send| send.delivery == "steer") {
                if let Some(ids) = ledger
                    .record(&thalamus_harness::contract::DeliveryId(
                        send.delivery_id.clone(),
                    ))
                    .map_err(|_| UNREADABLE)?
                    .and_then(|r| r.host_metadata)
                {
                    mids.insert(send.send_id.clone(), ids.message_id.0);
                }
            }
            mids
        };
        let checkpoint = self
            .compaction()
            .map(|c| c.tags().anchor(session_ref))
            .transpose()
            .map_err(|_| UNREADABLE)?
            .map_or(0, |a| match a {
                thalamus_runner_core::computed::AnchorSource::Stored { checkpoint, .. } => {
                    checkpoint
                }
            });
        self.store.write(session_ref, |tx| {
            let session: SessionRecord = tx.session()?.ok_or(rusqlite::Error::InvalidQuery)?;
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
                if !order.tool_result_passed && order.modes.first() == Some(&cortexkit_role_llm_runner::delivery_order::Mode::ToolResult) {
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
            state["cut"] = json!(head.cut);
            state["render_tags"] = json!(head.render_tags);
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
            let mut ordered_pending=Vec::new();
            for send in &sends {if let Some(slot)=super::tool_result::slot(send) {if let Some(landing)=pending.remove(&slot) {ordered_pending.push(landing);}}}
            state["pending_landings"] = json!(ordered_pending);
            state["withdrawals"] = json!(withdrawals);
            state["pending_steers"] = json!(steers);
            state["ceiling"] = json!(setup.and_then(|s| s.ceiling.as_ref()));
            state["cache_ttl"] = json!(cache_ttl.clone().unwrap_or_else(|| setup.and_then(|s| s.cache_ttl.clone())));
            state["system_digest"] = json!(crate::compaction::service::system_digest(session.launch.bootstrap.system.as_deref()));
            state["step_budget_ms"] = json!(crate::compaction::service::STEP_BASE_MS + crate::compaction::contract::ride::MAX_REWRITE_RIDE_DEADLINE_MS + wait);
            let seq = tx.put_transport(&state)?;
            let mut fields = state.as_object().cloned().ok_or(rusqlite::Error::InvalidQuery)?;
            #[cfg(feature = "runner-crash-hooks")]
            fields.insert("capture_steps".into(), json!(std::env::var_os(super::crash_hook::CRASH_DIR_ENV).is_some()));
            fields.remove("render_tags");
            fields.remove("last_step");
            if view_after==Some(None) {fields.insert("seq".into(),json!(seq));}
            if let Some(after)=view_after { if let Some(view)=tx.view_for_send(&session.lineage,after)? { fields.insert("view".into(),view); fields.insert("owned_ranges".into(),json!(tx.owned_ranges(&session.lineage)?)); } }
            Ok((seq, OpenState { render_tags: head.render_tags, fields }))
        }).map_err(|_| UNREADABLE)
    }
}

#[async_trait]
impl WindowIngest for Runner {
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
    async fn ride(
        &self,
        session_ref: &str,
        request: crate::bridge::shim_v4::RewriteRide,
    ) -> Result<Value, &'static str> {
        let _guard = self.lock(session_ref).await;
        let mut session = self
            .session(session_ref)
            .map_err(|_| UNREADABLE)?
            .ok_or("session_missing")?;
        let (Some(compaction), Some(mut record)) = (self.compaction(), session.compaction.clone())
        else {
            return Ok(json!({"nothing":true}));
        };
        let source = self
            .compaction_source(session_ref, &session)
            .map_err(|_| UNREADABLE)?;
        let mut answer = compaction
            .rewrite_ride(
                crate::compaction::service::StepInput {
                    lin: super::compaction::lineage_of(session_ref, &session, source.as_ref()),
                    project: crate::compaction::service::Project {
                        root: &session.project_root,
                        id: session.project_id(),
                    },
                },
                &mut record,
                &request,
            )
            .await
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
            .map_err(|_| UNREADABLE)?;
        self.store.window_changed(session_ref);
        Ok(answer)
    }

    async fn hold(&self, session: &str, _estimate: u64) -> Result<Value, &'static str> {
        if self
            .store
            .snapshot(session, |tx| {
                Ok(tx.transport()?.1["refusal"]["reason"] == "transcript_unreadable")
            })
            .map_err(|_| UNREADABLE)?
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
                    .map_err(|_| UNREADABLE)?;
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
    async fn open(&self, session: &str) -> Result<OpenState, &'static str> {
        self.prepare_window(session).await?;
        self.window_state(session, Some(None))
            .map(|(_, state)| state)
    }

    async fn batch(&self, session_ref: &str, mut batch: Batch) -> Result<BatchAck, &'static str> {
        let _guard = self.lock(session_ref).await;
        let session = self
            .session(session_ref)
            .map_err(|_| UNREADABLE)?
            .ok_or("session_missing")?;
        if session.lineage != batch.lineage {
            return Err("reopen");
        }
        if session.expired_at.is_some() {
            return Err("session_expired");
        }
        if batch.resync.is_some() {
            return self.resync_window(session_ref, session, &batch).await;
        }
        // Live payloads use the same bounded chunk transport, but never acquire
        // a transcript ordinal. Only a later finished message can enter history.
        let (live, finished): (Vec<_>, Vec<_>) = std::mem::take(&mut batch.messages)
            .into_iter()
            .partition(|message| message.live);
        batch.messages = finished;
        for message in live {
            if self
                .store
                .snapshot(session_ref, |tx| tx.source_retired(&message.mid))
                .map_err(|_| UNREADABLE)?
            {
                continue;
            }
            if message.message["info"]["id"] != message.mid
                || message.message["info"]["role"] != "assistant"
            {
                return Err("invalid_message");
            }
            batch.steps.push(crate::bridge::shim_v4::Step {
                live: Some(message.message),
                ..Default::default()
            });
        }
        for message in &mut batch.messages {
            if !message.point_read
                || self
                    .store
                    .snapshot(session_ref, |tx| tx.message_assignment(&message.mid))
                    .map_err(|_| UNREADABLE)?
                    .is_some()
            {
                continue;
            }
            let host = session.host.as_ref().ok_or("host_missing")?;
            let raw = self
                .host
                .message(&session.key, &host.id, &message.mid)
                .await
                .map_err(|_| "final_message_unavailable")?
                .ok_or("final_message_missing")?;
            let value: Value = serde_json::from_str(raw.get()).map_err(|_| "invalid_message")?;
            if !value["info"]["time"]["completed"].is_number()
                || value["parts"].as_array().into_iter().flatten().any(|part| {
                    part["type"] == "tool"
                        && !matches!(
                            part["state"]["status"].as_str(),
                            Some("completed" | "error")
                        )
                })
            {
                return Err("final_message_unfinished");
            }
            message.digest = store::transcript::digest(&value);
            message.message = value;
        }
        // A restart can replay a persisted landing before the queued carrier batch
        // reached the module. Recover that one named message, never the host list.
        if let Some(mid) = batch
            .steps
            .iter()
            .flat_map(|s| &s.landings)
            .map(|l| &l.mid)
            .find(|mid| {
                !batch.messages.iter().any(|m| &m.mid == *mid)
                    && self
                        .store
                        .snapshot(session_ref, |tx| tx.message_assignment(mid))
                        .ok()
                        .flatten()
                        .is_none()
            })
            .cloned()
        {
            let host = session.host.as_ref().ok_or("host_missing")?;
            let raw = self
                .host
                .message(&session.key, &host.id, &mid)
                .await
                .map_err(|_| "carrier_unavailable")?
                .ok_or("carrier_missing")?;
            let message: Value = serde_json::from_str(raw.get()).map_err(|_| "invalid_message")?;
            batch.messages.push(crate::bridge::shim_v4::Message {
                live: false,
                point_read: false,
                mid,
                digest: store::transcript::digest(&message),
                message,
                tags: vec![],
                tag_rendered: None,
            });
        }
        let now = self.now();
        let raw: Vec<_> = batch
            .messages
            .iter()
            .map(|m| m.message.to_string())
            .collect();
        let tags: Vec<Vec<store::window::RenderedTag>> = batch
            .messages
            .iter()
            .map(|m| {
                m.tags
                    .iter()
                    .map(|t| store::window::RenderedTag {
                        part_id: t.part_id.clone(),
                        n: t.n,
                    })
                    .collect()
            })
            .collect();
        if batch
            .messages
            .iter()
            .any(|m| m.message["info"]["id"] != m.mid)
        {
            let run = self
                .store
                .write(session_ref, |tx| {
                    let (_, mut state) = tx.transport()?;
                    state["lineage"] = json!(session.lineage);
                    state["ingest_error"] = json!("invalid_message");
                    state["refusal"] = json!({"reason":"transcript_unreadable"});
                    tx.put_transport(&state)?;
                    Ok(tx
                        .live_runs::<super::RunRecord>()?
                        .into_iter()
                        .rev()
                        .find(|run| run.state == "active")
                        .map(|run| run.run_id))
                })
                .map_err(|_| UNREADABLE)?;
            if let (Some(run_id), Some(compaction)) = (run, self.compaction()) {
                compaction.set_step_refusal(
                    session_ref,
                    Some(crate::compaction::service::StepRefusal {
                        run_id,
                        reason: "transcript_unreadable".into(),
                    }),
                );
            }
            return Err("invalid_message");
        }
        let mut sends: Vec<super::SendRecord> = self
            .store
            .read(session_ref, |tx| tx.live_sends())
            .map_err(|_| UNREADABLE)?;
        let mut known: std::collections::BTreeSet<_> = sends
            .iter()
            .filter_map(|send| super::tool_result::proof_id(send).map(str::to_owned))
            .collect();
        let proof_ids: std::collections::BTreeSet<_> = batch
            .steps
            .iter()
            .flat_map(|step| {
                step.steers
                    .iter()
                    .chain(step.landings.iter().map(|proof| &proof.id))
            })
            .cloned()
            .collect();
        let withdrawals: std::collections::BTreeSet<_> = batch
            .steps
            .iter()
            .flat_map(|step| &step.withdrawn)
            .cloned()
            .collect();
        for id in proof_ids.iter().chain(&withdrawals) {
            if known.insert(id.clone()) {
                if let Some(send) = self
                    .store
                    .read(session_ref, |tx| tx.send_by_proof(id))
                    .map_err(|_| UNREADABLE)?
                {
                    sends.push(send);
                }
            }
        }
        let (mut messages, steer_receipts) = {
            let ledger = self.ledger.lock().map_err(|_| UNREADABLE)?;
            let mut messages = std::collections::BTreeMap::new();
            let mut steers = std::collections::BTreeMap::new();
            for send in &sends {
                if let Some(receipt) = ledger
                    .record(&thalamus_harness::contract::DeliveryId(
                        send.delivery_id.clone(),
                    ))
                    .map_err(|_| UNREADABLE)?
                {
                    if let Some(ids) = receipt.host_metadata {
                        steers.insert(send.send_id.clone(), ids.message_id.0.clone());
                        messages.insert(ids.message_id.0, send.run_id.clone());
                    }
                }
            }
            (messages, steers)
        };
        let mut deliveries = self.entry_deliveries(&sends).map_err(|_| UNREADABLE)?;
        let (mut current, mut last_user_mid, fresh_users) = self
            .store
            .snapshot(session_ref, |tx| {
                let state = tx.transport()?.1;
                let current = match state.get("last_user_run") {
                    Some(value) => value.as_str().map(str::to_owned),
                    None => tx.newest_entry_run(&session.lineage)?.flatten(),
                };
                let mut fresh = std::collections::BTreeSet::new();
                for message in &batch.messages {
                    let user = message.message["info"]["role"] == "user";
                    let parent = if user {
                        Some(message.mid.as_str())
                    } else {
                        message.message["info"]["parentID"].as_str()
                    };
                    if let Some(mid) = parent {
                        if let Some((owner, delivery)) = tx.mid_owner(mid)? {
                            messages.insert(mid.into(), owner);
                            if let Some(delivery) = delivery {
                                deliveries.insert(mid.into(), delivery);
                            }
                        }
                    }
                    if user && tx.message_assignment(&message.mid)?.is_none() {
                        fresh.insert(message.mid.clone());
                    }
                }
                Ok((
                    current,
                    state["last_user_mid"].as_str().map(str::to_owned),
                    fresh,
                ))
            })
            .map_err(|_| UNREADABLE)?;
        let owners: Vec<_> = batch
            .messages
            .iter()
            .map(|m| {
                let info = &m.message["info"];
                if info["role"] == "user" {
                    let owner = messages.get(&m.mid).cloned().or_else(|| {
                        (thalamus_harness_opencode::runner::native_run_start(&m.mid) == Some(false))
                            .then(|| current.clone())
                            .flatten()
                    });
                    if fresh_users.contains(&m.mid) {
                        current = owner.clone();
                        last_user_mid = Some(m.mid.clone());
                    }
                    owner
                } else if let Some(parent) = info["parentID"].as_str() {
                    messages.get(parent).cloned()
                } else {
                    current.clone()
                }
            })
            .collect();
        let policy = self
            .store
            .snapshot(session_ref, |tx| {
                let mut policy = std::collections::BTreeMap::new();
                for owner in owners.iter().flatten() {
                    if !policy.contains_key(owner) {
                        if let Some(run) = tx.run_state::<super::RunRecord>(owner)? {
                            policy.insert(owner.clone(), run.tag_rendered);
                        }
                    }
                }
                Ok(policy)
            })
            .map_err(|_| UNREADABLE)?;
        let inputs: Vec<_> = raw
            .iter()
            .zip(&tags)
            .zip(&batch.messages)
            .zip(&owners)
            .map(
                |(((raw, tags), message), owner)| store::window::WindowInput {
                    entry: store::transcript::NewEntry {
                        raw,
                        written_at: super::read::written_at(&message.message["info"]["time"], now),
                        run_id: owner.as_deref(),
                        delivered_as: deliveries.get(&message.mid).map(String::as_str),
                        tag_rendered: message.tag_rendered.unwrap_or_else(|| {
                            owner
                                .as_ref()
                                .and_then(|owner| policy.get(owner))
                                .copied()
                                .unwrap_or(session.render_tags)
                        }),
                    },
                    tags,
                },
            )
            .collect();
        let mut landed = false;
        let mut closed_result = false;
        let (assigned, commit_seq) = self
            .store
            .write(session_ref, |tx| {
                if let Some(base) = &batch.base {
                    if !tx
                        .message_assignment(&base.mid)?
                        .is_some_and(|a| a.ordinal == base.ordinal)
                    {
                        return Err(rusqlite::Error::InvalidParameterName(
                            "cursor_mismatch".into(),
                        ));
                    }
                }
                let mut seen = std::collections::BTreeSet::new();
                let fresh: Vec<_> = batch
                    .messages
                    .iter()
                    .map(|message| {
                        tx.message_assignment(&message.mid)
                            .map(|a| a.is_none() && seen.insert(message.mid.clone()))
                    })
                    .collect::<rusqlite::Result<_>>()?;
                let assigned = tx.ingest_window(&session, &inputs, None)?;
                for message in &batch.messages {
                    tx.note_pending_native(&message.mid, &message.message)?;
                }
                for ((message, owner), fresh) in batch.messages.iter().zip(&owners).zip(&fresh) {
                    if *fresh && message.message["info"]["role"] == "user" {
                        if let Some(owner) = owner {
                            tx.bind_mid_owner(
                                &message.mid,
                                owner,
                                deliveries.get(&message.mid).map(String::as_str),
                            )?;
                        }
                    }
                }
                if batch
                    .messages
                    .iter()
                    .zip(&fresh)
                    .any(|(message, fresh)| *fresh && message.message["info"]["role"] == "user")
                {
                    let (_, mut state) = tx.transport()?;
                    state["lineage"] = json!(session.lineage);
                    state["last_user_mid"] = json!(last_user_mid);
                    state["last_user_run"] = json!(current);
                    for (message, fresh) in batch.messages.iter().zip(&fresh) {
                        if *fresh && message.message["info"]["role"] == "user" {
                            state["last_native_user_mid"] = json!(message.mid);
                            match thalamus_harness_opencode::runner::native_run_start(&message.mid)
                            {
                                Some(true) => state["native_unlimited"] = json!(false),
                                Some(false) => {
                                    if state.get("native_unlimited").is_none() {
                                        state["native_unlimited"] = json!(current.is_none());
                                    }
                                }
                                None => state["native_unlimited"] = json!(true),
                            }
                        }
                    }
                    tx.put_transport(&state)?;
                }
                for (message, fresh) in batch.messages.iter().zip(&fresh) {
                    if *fresh {
                        super::subscribe::record_message(tx, &message.message, true)?;
                    }
                }
                for live in batch.steps.iter().filter_map(|step| step.live.as_ref()) {
                    let Some(mid) = live["info"]["id"].as_str() else {
                        continue;
                    };
                    tx.note_pending_native(mid, live)?;
                    if tx.message_assignment(mid)?.is_some() {
                        continue;
                    }
                    super::subscribe::record_message(tx, live, false)?;
                    let owner = match live["info"]["parentID"].as_str() {
                        Some(parent) => messages
                            .get(parent)
                            .cloned()
                            .or(tx.mid_owner(parent)?.map(|(owner, _)| owner)),
                        None => current.clone(),
                    };
                    let Some(owner) = owner else { continue };
                    let Some(run) = tx.run_state::<super::RunRecord>(&owner)? else {
                        continue;
                    };
                    if run.terminal() || run.calls_lineage_changed {
                        continue;
                    }
                    let row =
                        super::read::parse_rows(vec![serde_json::value::RawValue::from_string(
                            live.to_string(),
                        )
                        .expect("batch JSON")]);
                    for call in super::tool_calls::unfinished_calls(
                        &row[0],
                        tx.entry_catalog(&session.lineage)?.entry_count,
                        &session.registrations,
                    ) {
                        tx.put_live_call(&owner, mid, &call)?;
                        closed_result |= tx.upsert_call(&owner, mid, &call)?;
                    }
                }
                for (((message, assigned), owner), fresh) in batch
                    .messages
                    .iter()
                    .zip(&assigned)
                    .zip(&owners)
                    .zip(&fresh)
                {
                    tx.clear_live_message(&message.mid)?;
                    if !fresh {
                        continue;
                    }
                    let Some(owner) = owner else { continue };
                    let Some(run) = tx.run_state::<super::RunRecord>(owner)? else {
                        continue;
                    };
                    if run.calls_lineage_changed {
                        continue;
                    }
                    let rows =
                        super::read::parse_rows(vec![serde_json::value::RawValue::from_string(
                            message.message.to_string(),
                        )
                        .expect("batch JSON")]);
                    for call in
                        super::tool_calls::calls(&rows[0], assigned.ordinal, &session.registrations)
                    {
                        closed_result |= tx.upsert_call(owner, &message.mid, &call)?;
                    }
                }
                landed =
                    self.window_step_evidence(tx, &session, &batch.steps, &steer_receipts, now)?;
                let (_, mut state) = tx.transport()?;
                if landed {
                    state["view_dirty"] = json!(true);
                }
                state["ingest_error"] = Value::Null;
                if state["refusal"]["reason"] == "window_ingest_failed" {
                    state["refusal"] = Value::Null;
                }
                if let Some(step) = batch
                    .steps
                    .iter()
                    .rev()
                    .find(|s| s.included_through_mid.is_some())
                {
                    state["last_step"] = json!(step);
                }
                let confirmed: Vec<_> = batch
                    .steps
                    .iter()
                    .flat_map(|s| s.landings.iter().map(|l| &l.id))
                    .collect();
                if !confirmed.is_empty() {
                    state["confirmed_landings"] = json!(confirmed);
                }
                if let Some(refusal) = batch.refusal {
                    tx.refuse_window(&refusal.reason, now)?;
                    state["refusal"] = json!(refusal);
                }
                if let Some(resync) = batch.resync {
                    state["resync"] = resync;
                }
                let seq = tx.put_transport(&state)?;
                Ok((
                    assigned
                        .into_iter()
                        .map(|a| Assigned {
                            mid: a.mid,
                            ordinal: a.ordinal,
                        })
                        .collect(),
                    seq,
                ))
            })
            .map_err(|error| {
                let detail = error.to_string();
                self.observation_errors
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(session_ref.into(), detail.clone());
                let _ = self.store.write(session_ref, |tx| {
                    let (_, mut state) = tx.transport()?;
                    state["ingest_error"] = json!(detail);
                    state["refusal"] = json!({"reason":"window_ingest_failed"});
                    tx.put_transport(&state)
                });
                self.store.window_changed(session_ref);
                "window_ingest_failed"
            })?;
        for message in &batch.messages {
            self.finish_display(session_ref, &message.mid, &message.message);
        }
        for live in batch.steps.iter().filter_map(|step| step.live.as_ref()) {
            if !batch
                .messages
                .iter()
                .any(|message| message.mid == live["info"]["id"])
            {
                self.restore_live_display(session_ref, live);
            }
        }
        if closed_result {
            #[cfg(feature = "runner-crash-hooks")]
            super::crash_hook::reached(cortexkit_role_llm_runner::points::TOOL_RESULT_RECORDED);
        }
        self.observe_locked(session_ref).await;
        #[cfg(feature = "runner-crash-hooks")]
        {
            let _ = self.store.snapshot(session_ref, |tx| {
                crate::compaction::model_capture::record_window_inputs(
                    session_ref,
                    batch
                        .steps
                        .iter()
                        .filter_map(|step| step.model_input.as_ref()),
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
        let (acknowledged_proofs, acknowledged_withdrawals) = self
            .store
            .snapshot(session_ref, |tx| {
                let mut proofs = Vec::new();
                let mut hidden = Vec::new();
                for id in &proof_ids {
                    let Some(send) = tx.send_by_proof::<super::SendRecord>(id)? else {
                        continue;
                    };
                    if !send.delivered.as_ref().is_some_and(|delivered| {
                        matches!(delivered.r#as.as_str(), "step" | "unknown")
                    }) {
                        continue;
                    }
                    let mid = send
                        .ordered
                        .as_ref()
                        .and_then(|order| order.tool_result.as_ref())
                        .map(|landing| landing.entry_mid.as_str())
                        .or_else(|| steer_receipts.get(&send.send_id).map(String::as_str));
                    let entry = mid
                        .map(|mid| tx.message_assignment(mid))
                        .transpose()?
                        .flatten()
                        .map(|assigned| Assigned {
                            mid: assigned.mid,
                            ordinal: assigned.ordinal,
                        });
                    proofs.push(ProofAck {
                        id: id.clone(),
                        entry,
                    });
                }
                for id in &withdrawals {
                    if let Some(send) = tx.send_by_proof::<super::SendRecord>(id)? {
                        if matches!(
                            send.state,
                            super::SendState::Retracted
                                | super::SendState::Superseded
                                | super::SendState::Expired
                        ) {
                            hidden.push(id.clone());
                        }
                    }
                }
                Ok((proofs, hidden))
            })
            .map_err(|_| UNREADABLE)?;
        drop(_guard);
        self.store.window_changed(session_ref);
        Ok(BatchAck {
            staged: false,
            reopen: false,
            assigned,
            acknowledged_proofs,
            acknowledged_withdrawals,
            seq: Some(commit_seq),
        })
    }

    async fn refuse_message(
        &self,
        session: &str,
        mid: &str,
        reason: &'static str,
    ) -> Result<(), &'static str> {
        self.store
            .write(session, |tx| {
                let (_, mut state) = tx.transport()?;
                tx.refuse_window(reason, self.now())?;
                state["refusal"] = json!({"mid":mid,"reason":reason});
                tx.put_transport(&state)
            })
            .map_err(|_| UNREADABLE)?;
        self.store.window_changed(session);
        Ok(())
    }

    async fn watch(&self, session: &str, after_seq: u64) -> Result<WatchState, &'static str> {
        let mut changes = self.store.changes(session);
        loop {
            if let Some(update) = self.window_update(session, after_seq).await? {
                return Ok(update);
            }
            changes.changed().await.map_err(|_| "runner_gone")?;
        }
    }
}
