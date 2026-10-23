//! The durable window transport adapter. Rendering and ingest happen outside the
//! model hook; a watcher wakes on committed runner or compaction changes.
use super::{store, Runner, SessionRecord};
use crate::bridge::shim_v4::{Assigned, Batch, OpenState, RewriteRide, WatchState, WindowIngest};
use async_trait::async_trait;
use serde_json::{json, Value};

const UNREADABLE: &str = "window_unreadable";

// A manager owns its bridge and a runner owns its manager. The bridge must not
// complete that ownership cycle; only an in-flight ingest may retain the runner.
#[async_trait]
impl WindowIngest for std::sync::Weak<Runner> {
    async fn open(&self, session: &str) -> Result<OpenState, &'static str> {
        self.upgrade()
            .ok_or("shim_unavailable")?
            .open(session)
            .await
    }

    async fn batch(&self, session: &str, batch: Batch) -> Result<Vec<Assigned>, &'static str> {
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
                Ok(tx.transport()?.1["lineage"] != record.lineage)
            })
            .map_err(|_| UNREADABLE)?;
        if lineage_changed {
            self.prepare_window(session).await?;
        }
        let (seq, state) = self.window_state(session)?;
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
        self.store
            .write(session_ref, |tx| {
                super::recovery::hide_dropped(&tx.crash_edits()?, &mut rendered);
                let (_, mut state) = tx.transport()?;
                if state["lineage"] != session.lineage {
                    state = json!({});
                }
                state["lineage"] = json!(session.lineage);
                state["view"] = json!({"view_version": rendered.version, "edits": rendered.edits});
                tx.put_session(&session, self.now())?;
                tx.put_transport(&state)
            })
            .map_err(|_| UNREADABLE)?;
        self.store.window_changed(session_ref);
        Ok(())
    }

    fn window_state(&self, session_ref: &str) -> Result<(u64, OpenState), &'static str> {
        let cache_ttl = self
            .compaction()
            .map(|c| c.cache_ttl_state(session_ref))
            .transpose()
            .map_err(|_| UNREADABLE)?
            .flatten();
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
                state = json!({"lineage": session.lineage, "view": {"view_version":0,"edits":[]}});
            }
            let acked = tx.newest_entry(&session.lineage)?.map(|entry| {
                let message: Value = serde_json::from_str(&entry.raw).unwrap_or(Value::Null);
                json!({"mid":entry.mid,"ordinal":entry.ordinal,
                    "last_part_id":message["parts"].as_array().and_then(|p| p.last()).map(|p| &p["id"]),
                    "last_digest":store::transcript::digest(&message)})
            });
            let limits = super::run_params::of_session(&session.frozen);
            let sends = tx.sends::<super::SendRecord>()?;
            let landings: Vec<_> = super::tool_result::landings(&sends, &session.lineage).into_iter()
                .map(|(_, landing)| landing).collect();
            let setup = session.compaction.as_ref().and_then(|c| c.setup.as_ref());
            let wait = setup.and_then(|s| s.ceiling.as_ref()).map_or(0, |c| c.wait_ms);
            state["first_ordinal"] = json!(head.first_ordinal);
            state["cut"] = json!(head.cut);
            state["render_tags"] = json!(head.render_tags);
            state["checkpoint"] = json!(checkpoint);
            state["acked"] = json!(acked);
            state["limits"] = json!({"max_output_tokens":limits.max_output_tokens,"final_step":false});
            state["pending_landings"] = json!(landings);
            state["ceiling"] = json!(setup.and_then(|s| s.ceiling.as_ref()));
            state["cache_ttl"] = json!(cache_ttl.clone().unwrap_or_else(|| setup.and_then(|s| s.cache_ttl.clone())));
            state["system_digest"] = json!(crate::compaction::service::system_digest(session.launch.bootstrap.system.as_deref()));
            state["step_budget_ms"] = json!(crate::compaction::service::STEP_BASE_MS + crate::compaction::contract::ride::MAX_REWRITE_RIDE_DEADLINE_MS + wait);
            let seq = tx.put_transport(&state)?;
            let mut fields = state.as_object().cloned().ok_or(rusqlite::Error::InvalidQuery)?;
            fields.remove("render_tags");
            fields.remove("last_step");
            Ok((seq, OpenState { render_tags: head.render_tags, fields }))
        }).map_err(|_| UNREADABLE)
    }
}

#[async_trait]
impl WindowIngest for Runner {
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
                    project_root: &session.project_root,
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
                    state["view"] = view.clone();
                }
                tx.put_session(&session, self.now())?;
                tx.put_transport(&state)
            })
            .map_err(|_| UNREADABLE)?;
        self.store.window_changed(session_ref);
        Ok(answer)
    }

    async fn open(&self, session: &str) -> Result<OpenState, &'static str> {
        self.prepare_window(session).await?;
        self.window_state(session).map(|(_, state)| state)
    }

    async fn batch(&self, session_ref: &str, batch: Batch) -> Result<Vec<Assigned>, &'static str> {
        let _guard = self.lock(session_ref).await;
        let session = self
            .session(session_ref)
            .map_err(|_| UNREADABLE)?
            .ok_or("session_missing")?;
        if session.lineage != batch.lineage {
            return Err("reopen");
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
            return Err("invalid_message");
        }
        let inputs: Vec<_> = raw
            .iter()
            .zip(&tags)
            .zip(&batch.messages)
            .map(|((raw, tags), message)| store::window::WindowInput {
                entry: store::transcript::NewEntry {
                    raw,
                    written_at: now,
                    run_id: None,
                    delivered_as: None,
                    tag_rendered: message.tag_rendered.unwrap_or(session.render_tags),
                },
                tags,
            })
            .collect();
        let assigned = self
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
                let assigned = tx.ingest_window(&session, &inputs, None)?;
                let (_, mut state) = tx.transport()?;
                if let Some(step) = batch.steps.last() {
                    state["last_step"] = json!(step);
                }
                if let Some(refusal) = batch.refusal {
                    tx.refuse_window(&refusal.reason, now)?;
                    state["refusal"] = json!(refusal);
                }
                if let Some(resync) = batch.resync {
                    state["resync"] = resync;
                }
                tx.put_transport(&state)?;
                Ok(assigned
                    .into_iter()
                    .map(|a| Assigned {
                        mid: a.mid,
                        ordinal: a.ordinal,
                    })
                    .collect())
            })
            .map_err(|_| "window_ingest_failed")?;
        self.store.window_changed(session_ref);
        Ok(assigned)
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
