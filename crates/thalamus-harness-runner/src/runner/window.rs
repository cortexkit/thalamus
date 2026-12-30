//! The durable window transport adapter. Rendering and ingest happen outside the
//! model hook; a watcher wakes on committed runner or compaction changes.
use super::{Runner, SessionRecord};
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
        mid: Option<&str>,
        blocks: Vec<String>,
    ) -> Result<Vec<String>, &'static str> {
        let ingest = self.upgrade().ok_or("shim_unavailable")?;
        WindowIngest::pre_user(&*ingest, session, mid, blocks).await
    }
    fn message_hook_must_answer(&self, session: &str) -> bool {
        self.upgrade()
            .is_none_or(|runner| runner.message_hook_must_answer(session))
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
    pub async fn bridge_lock(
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

    /// Read the current watch answer separately from waiting for a change: no strong
    /// Runner reference may be retained across the idle wait by the bridge adapter.
    /// `force` answers even when no new state was committed: the session's lifetime
    /// changed, and the reply's tool gate record must reach the plugin now.
    pub async fn window_update(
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
    ///
    /// The window's view holds only the edits the runner makes itself: sends delivered
    /// with a tool result, and calls a restart cut off, which crash recovery removes.
    /// Compaction views reach the host as a render plan instead.
    async fn prepare_window_guarded(
        &self,
        session_ref: &str,
        guard: super::session_lock::SessionGuard,
    ) -> Result<(), &'static str> {
        let session = self
            .session(session_ref)
            .map_err(unreadable!())?
            .ok_or("session_missing")?;
        // A host that renders each model request from the session's plan (Pi, OpenCode 2)
        // gets a send delivered with a tool result on that request's answer, so the
        // window's view holds none: it never reads the view, and its tool parts aren't
        // keyed by call id, so the lookup below finds no carrier there.
        let rides_per_request = self
            .host_for(&session)
            .map(|host| host.renders_compaction())
            .unwrap_or(false);
        self.store
            .write(session_ref, |tx| {
                let edits = if rides_per_request {
                    Vec::new()
                } else {
                    let sends: Vec<super::SendRecord> = tx.window_landings(&session.lineage)?;
                    super::tool_result::appends(&sends, &session.lineage, tx)?
                };
                let version = if edits.is_empty() {
                    0
                } else {
                    super::tool_result::version(&edits)
                };
                let (_, mut state) = tx.transport()?;
                if state["lineage"] != session.lineage {
                    state = json!({});
                }
                state["lineage"] = json!(session.lineage);
                state["view_dirty"] = json!(false);
                tx.put_transport(&state)?;
                tx.put_view(
                    &session.lineage,
                    &json!({"view_version": version, "edits": edits}),
                )
            })
            .map_err(unreadable!())?;
        drop(guard);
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
        self.read_or_write_window_state(session_ref, view_after, acked_override, true)
    }

    #[cfg(any(unix, windows))]
    pub fn pi_open_window(&self, session_ref: &str) -> Result<Value, &'static str> {
        let (_, state) = self.read_or_write_window_state(session_ref, Some(None), None, false)?;
        serde_json::to_value(state).map_err(|_| "shim_unavailable")
    }

    fn read_or_write_window_state(
        &self,
        session_ref: &str,
        view_after: Option<Option<u64>>,
        acked_override: Option<Value>,
        persist: bool,
    ) -> Result<(u64, OpenState), &'static str> {
        let state = |tx: &super::store::Tx<'_>| {
            let session: SessionRecord = tx.session()?.ok_or(rusqlite::Error::InvalidQuery)?;
            let head = tx.window_head(&session.lineage)?;
            let (seq, mut state) = tx.transport()?;
            // A refusal is attached to its lineage; a rewrite is the only way to
            // discard the oversized message that made later model sends unsafe.
            if state["lineage"] != session.lineage {
                state = json!({"lineage": session.lineage});
            }
            let acked = if let Some(acked) = &acked_override {
                acked.clone()
            } else {
                json!(tx.newest_host_ack(&session.lineage)?.map(|ack| {
                json!({"mid":ack.mid,"ordinal":ack.ordinal,"last_part_id":ack.last_part_id,"last_digest":ack.digest})
            }))
            };
            let limits = super::run_params::of_session(&session.frozen);
            state["first_ordinal"] = json!(head.first_ordinal);
            state["cut_ready"] = json!(state["cut_ready"] == true);
            state["cut"] = json!(head.cut);
            // A session answering its structured output as final text records its replies
            // as never cleaned, so every exposure keeps that text as the model wrote it.
            state["acked"] = json!(acked);
            let newest = tx.newest_entry_run(&session.lineage)?.flatten();
            let mut run: Option<super::read::RunMeta> = match newest.as_deref() {
                Some(id) => tx.run_state(id)?,
                None => None,
            };
            if run.is_none() {
                run = tx
                    .live_runs::<super::read::RunMeta>()?
                    .into_iter()
                    .rev()
                    .find(|run| run.state == "active");
            }
            state["raw_replies"] = json!(run
                .as_ref()
                .and_then(|run| run.structured_request.as_ref())
                .is_some_and(
                    |r| r.mode == cortexkit_role_llm_runner::structured_output::Mode::FinalText
                ));
            let facts = match &run {
                Some(run) => tx.run_facts(&session.lineage, &run.run_id)?,
                None => None,
            };
            let steps = facts.as_ref().map_or(0, |facts| facts.completed_steps);
            // Wire limits must be exact JavaScript integers. OpenCode still applies
            // the model's smaller output limit; the frozen contract value is unchanged.
            state["limits"] = json!({"max_output_tokens":limits.max_output_tokens.map(|cap|cap.min((1<<53)-1)),"max_steps":limits.max_steps.map(|max|max.min((1<<53)-1)),"run_id":run.as_ref().map(|r| &r.run_id),"start_mid":run.as_ref().and_then(|run|run.start_message.as_deref()),"completed_steps":steps,"completed_through_ordinal":facts.as_ref().and_then(|facts|facts.final_assistant),"final_step":limits.max_steps.is_some_and(|max| steps + 1 >= max)});
            state["native_run_ids"] = json!(true);
            // A head carries on history OpenCode held before this module served it, and a
            // relaunched host may hold messages written while it was stopped; no event
            // announces either. Until a model step has captured OpenCode's array, the plugin
            // holds event-learned messages, so none is numbered ahead of that history.
            state["capture_first"] = json!(session.head || state["host_captured"] == false);
            state["surface_changed"] = json!(session.change.ride_due);
            let seq = if persist {
                tx.put_transport(&state)?
            } else {
                seq
            };
            let mut fields = state
                .as_object()
                .cloned()
                .ok_or(rusqlite::Error::InvalidQuery)?;
            #[cfg(feature = "runner-crash-hooks")]
            fields.insert(
                "capture_steps".into(),
                json!(std::env::var_os(super::crash_hook::CRASH_DIR_ENV).is_some()),
            );
            fields.remove("last_step");
            fields.remove("render_seq");
            fields.remove(super::block_order::PENDING_DISPLAY);
            if view_after == Some(None) {
                fields.insert("seq".into(), json!(seq));
            }
            if let Some(after) = view_after {
                let view = if !persist && after.is_none() {
                    // A reconnect can precede the first watch's prepared view.
                    // Answer the stored window without creating a view from open.
                    tx.stored_view(&session.lineage)?
                } else {
                    tx.view_for_send(&session.lineage, after)?
                };
                if let Some(view) = view {
                    fields.insert("view".into(), view);
                    fields.insert(
                        "owned_ranges".into(),
                        json!(tx.owned_ranges(&session.lineage)?),
                    );
                }
            }
            Ok((seq, OpenState { fields }))
        };
        if persist {
            self.store.write(session_ref, |tx| state(tx))
        } else {
            self.store.snapshot(session_ref, state)
        }
        .map_err(unreadable!())
    }
}

impl Runner {
    /// Whether the runner has stored the host message `mid` in `session_ref`.
    pub fn message_stored(&self, session_ref: &str, mid: &str) -> Result<bool, crate::Error> {
        Ok(self
            .store
            .snapshot(session_ref, |tx| tx.message_assignment(mid))?
            .is_some())
    }

    /// Whether the runner never stored a message of `session_ref`, on any history line.
    pub fn never_stored_a_message(&self, session_ref: &str) -> Result<bool, crate::Error> {
        self.store.snapshot(session_ref, |tx| {
            tx.tx.query_row(
                "SELECT NOT EXISTS(SELECT 1 FROM harness_runner_message_index WHERE session_ref=?1)",
                [session_ref],
                |row| row.get(0),
            )
        })
    }

    /// The first of `mids` that the runner has stored in `session_ref`, by its place among
    /// them, read in one snapshot.
    pub fn first_stored<'a>(
        &self,
        session_ref: &str,
        mids: impl IntoIterator<Item = &'a str>,
    ) -> Result<Option<usize>, crate::Error> {
        self.store.snapshot(session_ref, |tx| {
            for (at, mid) in mids.into_iter().enumerate() {
                if tx.message_assignment(mid)?.is_some() {
                    return Ok(Some(at));
                }
            }
            Ok(None)
        })
    }

    /// Whether a session hosted on `harness` is recorded and not expired.
    pub fn holds_live_session(&self, harness: &str) -> Result<bool, crate::Error> {
        self.store.holds_live_session(harness)
    }

    /// The ids of the entries on `session_ref`'s current history line, oldest first, read
    /// from the index alone: no message body is read. Empty for a session not recorded.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn stored_mids(&self, session_ref: &str) -> Result<Vec<String>, crate::Error> {
        Ok(self
            .stored_entry_index(session_ref)?
            .into_iter()
            .map(|entry| entry.mid)
            .collect())
    }

    pub fn stored_entry_index(
        &self,
        session_ref: &str,
    ) -> Result<Vec<super::store::entries::Entry>, crate::Error> {
        let Some(session) = self
            .session(session_ref)
            .map_err(|refusal| refusal.message)?
        else {
            return Ok(Vec::new());
        };
        let entries = self
            .store
            .snapshot(session_ref, |tx| tx.full_entry_index(&session.lineage))?
            .entries;
        #[cfg(any(test, feature = "test-seams"))]
        count_index_rows(session_ref, entries.len());
        Ok(entries)
    }

    /// Which of `names` are ids under which the runner stored messages of `session_ref`'s
    /// history, each with the message's ordinal. Looks up these ids alone.
    pub fn stored_ordinals(
        &self,
        session_ref: &str,
        names: &[String],
    ) -> Result<Vec<(String, u64)>, crate::Error> {
        Ok(self
            .store
            .snapshot(session_ref, |tx| match tx.session::<SessionRecord>()? {
                Some(session) => tx.ordinals_on_line(&session.lineage, names),
                None => Ok(Vec::new()),
            })?)
    }

    /// Up to `count` entries of `session_ref`'s current history line just before ordinal
    /// `before` (the newest ones when `None`), oldest first, read from the index alone: no
    /// message body is read. No entries for a session not recorded, or past the line's
    /// start.
    pub fn stored_entries_before(
        &self,
        session_ref: &str,
        before: Option<u64>,
        count: usize,
    ) -> Result<StoredRows, crate::Error> {
        let Some(session) = self
            .session(session_ref)
            .map_err(|refusal| refusal.message)?
        else {
            return Ok(StoredRows::default());
        };
        let rows = self.store.snapshot(session_ref, |tx| {
            let catalog = tx.entry_catalog(&session.lineage)?;
            Ok(StoredRows {
                first_ordinal: catalog.first_ordinal,
                host_count: catalog.host_count,
                entries: tx.entry_index_before(&session.lineage, before, count)?,
            })
        })?;
        #[cfg(any(test, feature = "test-seams"))]
        count_index_rows(session_ref, rows.entries.len());
        Ok(rows)
    }

    /// For tests: how many index rows [`Self::stored_entry_index`] and
    /// [`Self::stored_entries_before`] have read for `session_ref`.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn index_rows_read(&self, session_ref: &str) -> u64 {
        INDEX_ROWS_READ
            .lock()
            .unwrap()
            .get(session_ref)
            .copied()
            .unwrap_or_default()
    }

    /// Whether `session_ref`'s history holds message `mid`, read from the index alone.
    pub fn holds_message(&self, session_ref: &str, mid: &str) -> Result<bool, crate::Error> {
        Ok(self
            .store
            .snapshot(session_ref, |tx| tx.message_assignment(mid))?
            .is_some())
    }

    /// The id of the newest host message the runner holds in `session_ref`'s history,
    /// read from the index alone: the message itself may already be gone from the host.
    /// An entry the runner wrote itself (a send delivered with a tool result) is never
    /// the host's, so it is passed over.
    pub fn newest_stored_mid(&self, session_ref: &str) -> Result<Option<String>, crate::Error> {
        let Some(session) = self
            .session(session_ref)
            .map_err(|refusal| refusal.message)?
        else {
            return Ok(None);
        };
        self.store
            .snapshot(session_ref, |tx| tx.newest_host_mid(&session.lineage))
    }

    /// The newest host entry's index row and seal, without reading any native body.
    pub fn newest_stored_entry(
        &self,
        session_ref: &str,
    ) -> Result<Option<super::store::entries::Entry>, crate::Error> {
        let Some(session) = self
            .session(session_ref)
            .map_err(|refusal| refusal.message)?
        else {
            return Ok(None);
        };
        self.store.snapshot(session_ref, |tx| {
            let Some(mid) = tx.newest_host_mid(&session.lineage)? else {
                return Ok(None);
            };
            tx.entry_index_by_mid(&session.lineage, &mid)
        })
    }

    /// An exact host message's stored index row, without hydrating its body.
    pub fn stored_entry_by_mid(
        &self,
        session_ref: &str,
        mid: &str,
    ) -> Result<Option<super::store::entries::Entry>, crate::Error> {
        let Some(session) = self
            .session(session_ref)
            .map_err(|refusal| refusal.message)?
        else {
            return Ok(None);
        };
        self.store.snapshot(session_ref, |tx| {
            tx.entry_index_by_mid(&session.lineage, mid)
        })
    }

    /// The pictures kept with the stored step `mid`, `Some(None)` for a step without any and
    /// `None` for one that isn't stored.
    pub fn pictures_of_stored_step(
        &self,
        session_ref: &str,
        mid: &str,
    ) -> Result<Option<Option<super::step_pictures::StepPictures>>, crate::Error> {
        let Some(session) = self
            .session(session_ref)
            .map_err(|refusal| refusal.message)?
        else {
            return Ok(None);
        };
        self.store.snapshot(session_ref, |tx| {
            match tx.entry_index_by_mid(&session.lineage, mid)? {
                Some(entry) => Ok(Some(tx.step_pictures(mid, &entry.entry_digest)?)),
                None => Ok(None),
            }
        })
    }

    /// The newest prompt of the run that the stored host message `mid` belongs to: the
    /// prompt whose turn `mid` is part of, as the runner reads a run's latest prompt when
    /// it decides how the run ended. `None` when `mid` isn't stored or belongs to no run
    /// (a person's own turn, say). Read from the index alone.
    pub fn turn_prompt(
        &self,
        session_ref: &str,
        mid: &str,
    ) -> Result<Option<String>, crate::Error> {
        let Some(session) = self
            .session(session_ref)
            .map_err(|refusal| refusal.message)?
        else {
            return Ok(None);
        };
        self.store.snapshot(session_ref, |tx| {
            let Some(run) = tx
                .entry_index_by_mid(&session.lineage, mid)?
                .and_then(|entry| entry.run_id)
            else {
                return Ok(None);
            };
            tx.latest_native_user_mid(&session.lineage, &run)
        })
    }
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
            .write(session, |tx| {
                tx.record_timed_call_dispatch(key, module, pin, crate::now().0)
            })
            .map_err(unreadable!())
    }
    async fn events(
        &self,
        session: &str,
        batch: crate::bridge::shim_v4::EventBatch,
    ) -> Result<(), &'static str> {
        self.ingest_events(session, batch).await
    }
    async fn pre_user(
        &self,
        session_ref: &str,
        mid: Option<&str>,
        blocks: Vec<String>,
    ) -> Result<Vec<String>, &'static str> {
        self.pre_user_typed(session_ref, mid, blocks)
            .await
            .map_err(|refusal| {
                if refusal.code == "pre_user_unavailable" {
                    "pre_user_unavailable"
                } else {
                    "shim_unavailable"
                }
            })
    }
    fn message_hook_must_answer(&self, session_ref: &str) -> bool {
        Runner::message_hook_must_answer(self, session_ref)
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
                crate::bridge::shim_v4::HostRideCause::SurfaceChange
            )
        {
            session.change.ride_due = false;
            let now = self.now();
            self.store
                .write(session_ref, |tx| tx.put_session(&session, now))
                .map_err(unreadable!())?;
            self.store.window_changed(session_ref);
        }
        drop(guard.take());
        Ok(json!({"nothing":true}))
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
        let view = self
            .store
            .snapshot(session, |tx| {
                let record: SessionRecord = tx.session()?.ok_or(rusqlite::Error::InvalidQuery)?;
                super::tool_result::appends(
                    &tx.window_landings(&record.lineage)?,
                    &record.lineage,
                    tx,
                )
            })
            .map_err(unreadable!())?;
        let version = if view.is_empty() {
            0
        } else {
            super::tool_result::version(&view)
        };
        Ok(json!({"send":true,"view":{"view_version":version,"edits":view}}))
    }
    async fn open(&self, session: &str) -> Result<OpenState, &'static str> {
        let guard = self.bridge_lock(session).await?;
        self.prepare_window_guarded(session, guard).await?;
        // The reply carries the window's state, never a list with one item per stored
        // message: a head arrives with tens of thousands of them, and the Pi extension
        // refuses a reply over 1 MiB.
        let (_, state) = self.window_state(session, Some(None))?;
        Ok(state)
    }

    /// Rows handed over here were read by the host before it called: in another process
    /// (the Pi extension, the OpenCode plugin), or by a host that doesn't say when it
    /// began. Where the hand-outs of calls stand on arrival, before the wait for the
    /// session's lock, is the earliest point the runner itself knows
    /// ([`Runner::batch_read_at`]).
    async fn batch(&self, session_ref: &str, batch: Batch) -> Result<BatchAck, &'static str> {
        let read_at = self.dispatch_mark();
        self.batch_read_at(session_ref, batch, read_at).await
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
        let mut lifetime = self
            .store
            .snapshot(session, |tx| tx.lifetime())
            .map_err(unreadable!())?;
        if self.takes_mid_run_model() {
            if let (Some(lifetime), Ok(Some(record))) = (&mut lifetime, self.session(session)) {
                if self.model_plan_waits(session, &record) {
                    lifetime.removed.clear();
                    lifetime.withheld.clear();
                }
            }
        }
        Ok(lifetime)
    }
}

/// For tests: index rows read per session ([`Runner::index_rows_read`]).
#[cfg(any(test, feature = "test-seams"))]
static INDEX_ROWS_READ: std::sync::Mutex<std::collections::BTreeMap<String, u64>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

#[cfg(any(test, feature = "test-seams"))]
fn count_index_rows(session_ref: &str, rows: usize) {
    *INDEX_ROWS_READ
        .lock()
        .unwrap()
        .entry(session_ref.to_owned())
        .or_default() += rows as u64;
}

/// A page of a session's stored entries ([`Runner::stored_entries_before`]), with the
/// counts of the line it was read from.
#[derive(Debug, Default)]
pub struct StoredRows {
    /// The ordinal the line's retained window starts at.
    pub first_ordinal: u64,
    /// How many of the line's retained entries are the host's.
    pub host_count: u64,
    /// The page, oldest first.
    pub entries: Vec<super::store::entries::Entry>,
}
