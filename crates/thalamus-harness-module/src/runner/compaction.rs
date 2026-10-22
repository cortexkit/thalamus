//! The runner's half of hosting a compaction provider for OpenCode sessions: Setup
//! before the first model call, tags and advance notices after each transcript
//! write, `view_ready` intake, the model-step boundary the shim calls, OpenCode's
//! native marker, lost runner state, and provider reads.
use super::*;
use crate::compaction::{
    opencode::WrittenMarker,
    service::{
        Lineage, LostFloors, SetupFailure, SetupInput, StepInput, StepOutcome, StepRefusal,
        Transition,
    },
    source::EntrySource,
};

/// A lineage id that names its generation, so a session continued above a proven
/// generation floor can never repeat an id announced before.
pub(super) fn lineage_id(session_ref: &str, generation: u64) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(format!("{session_ref}:lineage:{generation}"));
    let hex: String = digest[..8].iter().map(|b| format!("{b:02x}")).collect();
    format!("lin_g{generation}_{hex}")
}
use cortexkit_role_llm_runner::tags::{ResolveReply, ResolveRequest};

/// The `role_versions` entry every provider's read route must declare for this role.
pub const RUNNER_ROLE: &str = "llm-runner";
pub const RUNNER_ROLE_VERSION: &str = "v1";

/// The ops a compaction provider may call on its `runner`-bound route.
const PROVIDER_OPS: &[&str] = &[
    ops::ROLE_DESCRIBE,
    ops::SESSION_READ,
    ops::SESSION_HEAD,
    ops::SESSION_RESOLVE,
];

/// A stored transcript entry that cannot be read back as an OpenCode message with an
/// id, a role and a parts array. Tags, advance notices and views address entries by
/// message id and part index, so such an entry is never replaced by a placeholder: the
/// read, step or notice that needed it is refused, and a later attempt retries.
#[derive(Debug)]
pub struct UnreadableEntry {
    pub ordinal: u64,
    pub problem: &'static str,
}

impl std::fmt::Display for UnreadableEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "stored transcript entry {} is unreadable: {}",
            self.ordinal, self.problem
        )
    }
}

impl std::error::Error for UnreadableEntry {}

/// One stored entry, checked: the host message the runner first saw at `ordinal`.
pub(super) fn entry(ordinal: u64, text: &str) -> Result<Value, UnreadableEntry> {
    let unreadable = |problem| UnreadableEntry { ordinal, problem };
    let message: Value = serde_json::from_str(text).map_err(|_| unreadable("not_json"))?;
    if message["info"]["id"].as_str().is_none_or(str::is_empty) {
        return Err(unreadable("message_id_missing"));
    }
    if !message["info"]["role"].is_string() {
        return Err(unreadable("role_missing"));
    }
    if !message["parts"].is_array() {
        return Err(unreadable("parts_missing"));
    }
    Ok(message)
}

/// The model the session's host runs its prompts with: the model the send named,
/// else the one the host reported at launch.
fn running_model(session: &SessionRecord) -> Option<&crate::management::OpenModel> {
    session
        .launch
        .model
        .as_ref()
        .or(session.host_model.as_ref())
}

/// The session's lineage as the compaction service reads it.
pub(super) fn lineage_of<'a>(
    session_ref: &'a str,
    session: &'a SessionRecord,
    source: &'a dyn EntrySource,
) -> Lineage<'a> {
    Lineage {
        session_ref,
        lineage: &session.lineage,
        source,
        model: running_model(session).map(|m| (m.provider.as_str(), m.id.as_str())),
    }
}

impl Runner {
    /// The session's current lineage as compaction reads it: pinned at its present
    /// entry count, reading bodies only where a question needs them.
    pub(super) fn compaction_source(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<Box<dyn EntrySource + '_>, Error> {
        #[cfg(test)]
        if self
            .full_slice_compaction
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            let page = self
                .store
                .snapshot(session_ref, |tx| tx.full_entry_snapshot(&session.lineage))?;
            let mut entries = Vec::with_capacity(page.entries.len());
            for stored in page.entries {
                entries.push((stored.ordinal, entry(stored.ordinal, &stored.raw)?));
            }
            return Ok(Box::new(crate::compaction::source::FullSlice::new(entries)));
        }
        Ok(Box::new(super::compaction_source::StoredLineage::open(
            &self.store,
            session_ref,
            &session.lineage,
        )?))
    }
    /// Admit the caller before recovery, observation, or operation-specific store reads.
    /// Provider authority comes from the recorded principal, never the bind harness.
    /// Modules named as senders in the frozen plan may send and read their own send.status.
    pub(super) fn admit_session(&self, binding: &Binding, method: &str) -> Result<(), Refusal> {
        if method == ops::ROLE_DESCRIBE {
            return Ok(());
        }
        let module = match binding.attested() {
            Some(Principal::Reserved { module_id }) => module_id,
            _ => return Err(Refusal::not_owner(None)),
        };
        // Admission needs only the frozen identity and grants, not host/tag state.
        let session = self
            .store
            .snapshot(&binding.session_ref()?, |tx| tx.admission())?;
        let Some(session) = session else {
            return Ok(());
        };
        if session.owner.admits(binding) {
            return Ok(());
        }
        // Person-only command replies belong to the owner, never a plan sender or provider.
        match method {
            ops::SESSION_USER_COMMAND | ops::SESSION_USER_COMMAND_STATUS => {
                return Err(Refusal::not_owner(Some(&session.owner)));
            }
            _ => {}
        }
        if matches!(method, ops::SESSION_SEND | ops::SEND_STATUS)
            && session
                .senders
                .iter()
                .any(|sender| &sender.module == module)
        {
            return Ok(());
        }
        let declared = binding
            .role_versions
            .as_ref()
            .and_then(|v| v.get(RUNNER_ROLE))
            .is_some_and(|v| v == RUNNER_ROLE_VERSION);
        let provider = session.provider.as_deref();
        if !PROVIDER_OPS.contains(&method) || !declared || provider != Some(module.as_str()) {
            return Err(Refusal::not_owner(Some(&session.owner)));
        }
        Ok(())
    }

    /// Run Setup when the session has a compaction provider and no recorded answer.
    /// The answer is written with the session in the caller's transaction.
    pub(super) async fn ensure_setup(
        &self,
        session_ref: &str,
        session: &mut SessionRecord,
    ) -> Result<(), SetupFailure> {
        let Some(record) = session.compaction.as_ref().filter(|c| c.setup.is_none()) else {
            return Ok(());
        };
        let Some(compaction) = self.compaction() else {
            return Err(SetupFailure {
                code: errors::provider_codes::COMPACTION_UNAVAILABLE.into(),
                reason: "the compaction service is not running".into(),
                provider_code: None,
            });
        };
        let refused = |reason: &str, detail: &str| {
            tracing::warn!(target: "compaction", reason = detail, "Setup not sent: {reason}");
            SetupFailure {
                code: errors::provider_codes::COMPACTION_UNAVAILABLE.into(),
                reason: reason.into(),
                provider_code: None,
            }
        };
        // The model Setup names is the one OpenCode runs: the send's own model, else
        // the host's configured default (`Manager::effective_model`, which the host's
        // private config names and the OpenCode 1 runner puts on every prompt).
        let Some(running) = running_model(session).cloned() else {
            return Err(refused(
                "the session's model is unknown: the send named none and the host has no configured default",
                "setup_model_unknown",
            ));
        };
        let model = format!("{}/{}", running.provider, running.id);
        // The window and output limit Setup reports are OpenCode's own for that model,
        // the same `limit` the shim later reports at each step. A host that knows no
        // window leaves Setup without one; the provider decides what that means.
        if let Some(host) = &session.host {
            match self
                .host
                .model_limits(&session.key, &host.id, &running)
                .await
            {
                Ok(Some((window, output))) => compaction.limits(session_ref, Some(window), output),
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(target: "compaction", reason = "setup_limits_unreadable", error = %error, "model limits not read");
                    return Err(refused(
                        "the host's model limits cannot be read",
                        "setup_limits_unreadable",
                    ));
                }
            }
        }
        let newest = self
            .store
            .read(session_ref, |tx| {
                if tx.session::<Value>()?.is_none() {
                    return Ok(None);
                }
                let catalog = tx.entry_catalog(&session.lineage)?;
                Ok(catalog
                    .last_mid
                    .map(|mid| crate::compaction::contract::lineage::MessageRef {
                        ordinal: catalog.entry_count - 1,
                        mid,
                    }))
            })
            .map_err(|error| refused(&error.to_string(), "setup_newest_unreadable"))?;
        let project_root = canonical_root(std::path::Path::new(&session.project_root))
            .map_err(|refusal| refused(&refusal.message, "setup_project_root_unresolved"))?;
        let setup = compaction
            .setup(
                record,
                SetupInput {
                    session_ref,
                    session: &session.session,
                    project_root: &project_root,
                    model: &model,
                    variant: session.launch.variant.as_deref(),
                    // The runner mints the lineage at admission and its reads report it
                    // from then on, so it exists before anything is written: Setup names
                    // the lineage every notice will carry.
                    lineage: Some(session.lineage.as_str()),
                    newest,
                },
            )
            .await?;
        if let Some(record) = session.compaction.as_mut() {
            record.setup = Some(setup);
        }
        Ok(())
    }

    /// After the transcript moved: carry tags across a lineage change, detect lost
    /// runner state, tag and announce new entries, and write a due native marker.
    /// Callers hold the session's lock.
    pub(super) async fn compaction_observed(&self, session_ref: &str) -> Result<(), Error> {
        let Some(compaction) = self.compaction() else {
            return Ok(());
        };
        let Some(mut session) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(());
        };
        if session.expired_at.is_some() {
            return Ok(());
        }
        let mut source = self.compaction_source(session_ref, &session)?;
        // After the host's history changed, the replaced lineage's leading entries that
        // stayed identical keep their tags. The transition row recorded how many there
        // are when the new lineage was written, so neither lineage is read again here.
        let changed = self.store.snapshot(session_ref, |tx| {
            tx.pending_transition_prefix(&session.lineage)
        })?;
        if let Some((old_lineage, kept)) = &changed {
            let kept = (*kept).min(source.len() as u64);
            let keep = self
                .store
                .snapshot(session_ref, |tx| tx.entry_mids(&session.lineage, 0, kept))?;
            compaction.lineage_changed(session_ref, old_lineage, &session.lineage, &keep)?;
        }
        let transition = changed.as_ref().map(|(from, kept)| Transition {
            from: from.as_str(),
            kept: *kept,
        });
        let Some(mut record) = session.compaction.clone() else {
            // Every session's parts carry tags, compacted or not.
            compaction.tag_session(
                &lineage_of(session_ref, &session, source.as_ref()),
                transition.as_ref(),
            )?;
            self.store
                .write(session_ref, |tx| tx.complete_transition(&session.lineage))?;
            return Ok(());
        };
        let mut lineage_moved = false;
        if changed.is_none() && compaction.state_lost(session_ref, &record)? {
            // The runner's own session record proves these floors. One ingest may have
            // handed out tags after the tag floor was last recorded, hence the jump.
            let floors = LostFloors {
                tag: record
                    .tag_floor
                    .saturating_add(crate::compaction::service::LOST_TAG_JUMP),
                notice_seq: record.notice_floor,
                lineage_generation: session.lineage_generation,
            };
            self.lost(session_ref, &mut session, &mut record, &floors)?;
            lineage_moved = true;
            // The same entries, under the new lineage id.
            source = self.compaction_source(session_ref, &session)?;
        }
        compaction
            .ingest(
                lineage_of(session_ref, &session, source.as_ref()),
                &mut record,
                transition.as_ref(),
            )
            .await?;
        if let Some(host) = &session.host {
            if matches!(
                self.host.state(&session.key, &host.id).await,
                Ok((host::HostState::Idle, _))
            ) {
                self.write_marker(session_ref, &session, source.as_ref())
                    .await?;
            }
        }
        if lineage_moved || session.compaction.as_ref() != Some(&record) {
            session.compaction = Some(record);
            let now = self.now();
            self.store
                .write(session_ref, |tx| tx.put_session(&session, now))?;
        }
        self.store
            .write(session_ref, |tx| tx.complete_transition(&session.lineage))?;
        Ok(())
    }

    /// Continue a session whose runner records were lost or rolled back, strictly above
    /// floors the caller proved were published before: tag numbers, notice sequence
    /// numbers (so no `<session_ref>:advanced:<seq>` id repeats), and the lineage
    /// generation (so no lineage id repeats). The new lineage claims no descent and no
    /// truncation; the session renders Setup's initial message until a newer view.
    pub async fn continue_after_loss(
        &self,
        session_ref: &str,
        floors: LostFloors,
    ) -> Result<(), Error> {
        let _guard = self.lock(session_ref).await;
        let Some(mut session) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(());
        };
        let Some(mut record) = session.compaction.clone() else {
            return Ok(());
        };
        self.lost(session_ref, &mut session, &mut record, &floors)?;
        session.compaction = Some(record);
        let now = self.now();
        self.store
            .write(session_ref, |tx| tx.put_session(&session, now))?;
        self.compaction_observed(session_ref).await
    }

    fn lost(
        &self,
        session_ref: &str,
        session: &mut SessionRecord,
        record: &mut crate::compaction::service::SessionCompaction,
        floors: &LostFloors,
    ) -> Result<(), Error> {
        let compaction = self.compaction().ok_or("compaction service missing")?;
        compaction.continue_after_loss(session_ref, floors, record)?;
        let generation = session
            .lineage_generation
            .max(floors.lineage_generation)
            .saturating_add(1);
        session.lineage_generation = generation;
        self.move_lineage(session_ref, session, lineage_id(session_ref, generation))
    }

    /// Restore repair differs from missing/corrupt tag state: surviving parts still
    /// have the exact addresses already rendered, and must not be re-tagged.
    pub(crate) fn continue_after_restore(
        &self,
        lost: &thalamus_runner_core::high_water::LostSession,
    ) -> Result<(), Error> {
        let Some(mut session) = self.session(&lost.session).map_err(|e| e.message)? else {
            return Ok(());
        };
        let generation = session
            .lineage_generation
            .max(self.store.lineage_floor())
            .saturating_add(1);
        let lineage = lineage_id(&lost.session, generation);
        let compaction = self
            .compaction()
            .ok_or("compaction service missing at restore barrier")?;
        compaction
            .ledger()
            .retain_after_restore(&lost.session, &lineage, lost.tag_floor)?;
        if let Some(record) = &mut session.compaction {
            record.setup = None;
            record.tag_floor = record.tag_floor.max(lost.tag_floor);
            record.notice_floor = record.notice_floor.max(lost.notice_seq_floor);
            record.applied_floor = 0;
        }
        session.lineage_generation = generation;
        self.move_lineage(&lost.session, &mut session, lineage)?;
        Ok(())
    }

    /// Move the session to a new lineage id, keeping its stored entries: the host's
    /// history did not change, only the runner's records of it were lost.
    fn move_lineage(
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
            for mut send in tx.sends::<SendRecord>()? {
                if send.lineage == old {
                    send.lineage = new.clone();
                    tx.put_send(&send.send_id.clone(), &send)?;
                }
            }
            for mut run in tx.runs::<RunRecord>()? {
                if run.lineage == old {
                    run.lineage = new.clone();
                    tx.put_run(&run.run_id.clone(), &run)?;
                }
            }
            tx.put_session(&*session, now)?;
            tx.event(json!({"event": "lineage_changed", "lineage_id": new}));
            Ok(())
        })?;
        Ok(())
    }

    /// Write OpenCode's native compaction marker once the view naming the cut applied,
    /// and record its outcome for the next notice.
    async fn write_marker(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        source: &dyn EntrySource,
    ) -> Result<(), Error> {
        let Some(compaction) = self.compaction() else {
            return Ok(());
        };
        let Some((version, cut_id, through)) = compaction.marker_due(session_ref)? else {
            return Ok(());
        };
        let Some(host) = &session.host else {
            return Ok(());
        };
        // The tail is the first host message after the cut. A send delivered with a
        // tool result is the runner's own entry, which OpenCode does not store, so it
        // can never be OpenCode's tail.
        let tail = source.host_after(through)?;
        let Some(mut record) = session.compaction.clone() else {
            return Ok(());
        };
        let pair = source.marker_pair(&host.native_id.0, tail.as_deref(), self.now())?;
        // A marker that could not be built or stored is reported as not written; the
        // provider's view still applies through the shim either way.
        let written = match pair {
            Some((compaction_message, summary)) => {
                let written = WrittenMarker {
                    through_ordinal: through,
                    compaction_mid: compaction_message["info"]["id"]
                        .as_str()
                        .expect("marker_pair writes the compaction id")
                        .to_owned(),
                    summary_mid: summary["info"]["id"]
                        .as_str()
                        .expect("marker_pair writes the summary id")
                        .to_owned(),
                    tail_mid: tail,
                };
                match self
                    .host
                    .write_marker(&session.key, &host.id, &[compaction_message, summary])
                    .await
                {
                    Ok(()) => Some(written),
                    Err(error) => {
                        tracing::warn!(target: "compaction", reason = "marker_write_failed", error = %error, "native compaction marker not written");
                        None
                    }
                }
            }
            None => {
                tracing::warn!(target: "compaction", reason = "marker_unbuildable", "the transcript names no agent, model or path for a native marker");
                None
            }
        };
        compaction.marker_written(session_ref, version, &cut_id, written)?;
        compaction
            .ingest(lineage_of(session_ref, session, source), &mut record, None)
            .await
    }

    /// The model-step boundary for a runner-managed shim step. The session lock is
    /// held only to bring the transcript up to date; a ceiling hold waits without it,
    /// so reads and status calls continue during the hold.
    pub async fn compaction_step(&self, session_ref: &str, message_ids: &[String]) -> StepOutcome {
        // OpenCode records nothing for a model step the shim refused, so its run would
        // stay active. The refusal is recorded with the run the step belongs to, for the
        // next observation to end that run and no other. The inner step records
        // `step_abandoned` before it starts, too: a step whose caller went away (the
        // plugin's connection closed during a hold, or the module stopped) is dropped
        // mid-way and never returns.
        let mut run_id = None;
        let mut outcome = self.compaction_step_inner(session_ref, &mut run_id).await;
        if let StepOutcome::Send(rendered) = outcome {
            // Sends riding this step's tool results, and every earlier one replayed.
            outcome = match self.tool_result_step(session_ref, rendered).await {
                Ok(rendered) => StepOutcome::Send(rendered),
                Err(reason) => StepOutcome::Unavailable(reason),
            };
        }
        if let StepOutcome::Send(rendered) = &mut outcome {
            if let Ok(Some(_session)) = self.session(session_ref) {
                let edits = match self.store.read(session_ref, |tx| tx.crash_edits()) {
                    Ok(edits) => edits,
                    Err(_) => return StepOutcome::Unavailable("crash_edits_unreadable"),
                };
                super::recovery::hide_dropped(&edits, rendered);
            } else {
                return StepOutcome::Unavailable("session_unreadable");
            }
        }
        if matches!(outcome, StepOutcome::Send(_)) {
            if let Err(error) = self.confirm_ordered_steers(session_ref, message_ids).await {
                tracing::warn!(target: "runner", reason = "steer_step_unrecorded", error = %error, "model step refused");
                outcome = StepOutcome::Unavailable("steer_step_unrecorded");
            }
        }
        if let (Some(compaction), Some(run_id)) = (self.compaction(), run_id) {
            let refused = match &outcome {
                StepOutcome::Unavailable(reason) => Some(StepRefusal {
                    run_id,
                    reason: (*reason).to_owned(),
                }),
                // A sent step needs no refusal; a ceiling refusal ends the run itself.
                StepOutcome::Send(_) | StepOutcome::Ceiling(_) => None,
            };
            compaction.set_step_refusal(session_ref, refused);
        }
        outcome
    }

    /// The run a model step of `session` belongs to: the newest of its lineage that
    /// has started or is about to. `None` when no run is waiting for a model answer.
    fn stepping_run(&self, session_ref: &str, session: &SessionRecord) -> Option<String> {
        let runs: Vec<RunRecord> = match self.store.read(session_ref, |tx| tx.runs()) {
            Ok(runs) => runs,
            Err(error) => {
                tracing::warn!(target: "compaction", reason = "runs_unreadable", error = %error, "the stepping run is unknown");
                return None;
            }
        };
        runs.into_iter()
            .rev()
            .find(|r| {
                r.lineage == session.lineage && matches!(r.state.as_str(), "active" | "pending")
            })
            .map(|r| r.run_id)
    }

    async fn compaction_step_inner(
        &self,
        session_ref: &str,
        run_id: &mut Option<String>,
    ) -> StepOutcome {
        let Some(compaction) = self.compaction() else {
            return StepOutcome::Unavailable("compaction_service_missing");
        };
        self.drain_views().await;
        let session = {
            let _guard = self.lock(session_ref).await;
            self.observe_locked(session_ref).await;
            if self.observed(session_ref).is_err() {
                if let Ok(Some(session)) = self.session(session_ref) {
                    *run_id = self.stepping_run(session_ref, &session);
                }
                return StepOutcome::Unavailable("transcript_unreadable");
            }
            match self.session(session_ref) {
                Ok(Some(session)) => session,
                Ok(None) => return StepOutcome::Unavailable("session_missing"),
                Err(refusal) => {
                    tracing::warn!(target: "compaction", reason = "session_unreadable", error = %refusal.message, "model step refused");
                    return StepOutcome::Unavailable("session_unreadable");
                }
            }
        };
        if session.ended_reason.is_some() {
            return StepOutcome::Unavailable("session_ended");
        }
        *run_id = self.stepping_run(session_ref, &session);
        let source = match self.compaction_source(session_ref, &session) {
            Ok(source) => source,
            Err(_) => return StepOutcome::Unavailable("transcript_unreadable"),
        };
        if compaction
            .ready(&lineage_of(session_ref, &session, source.as_ref()))
            .is_err()
        {
            return StepOutcome::Unavailable("tag_assignments_not_ready");
        }
        if let Some(run_id) = run_id.clone() {
            compaction.set_step_refusal(
                session_ref,
                Some(StepRefusal {
                    run_id,
                    reason: "step_abandoned".into(),
                }),
            );
        }
        if session.compaction.is_none() && !session.render_tags {
            // No provider and no rendered tags: the history goes out as written.
            #[cfg(feature = "runner-crash-hooks")]
            if let Ok(entries) = source.messages(0) {
                crate::compaction::model_capture::record_step(
                    session_ref,
                    &entries,
                    &thalamus_runner_core::compaction::Plan::default(),
                    None,
                );
            }
            return StepOutcome::Send(crate::compaction::service::Rendered {
                version: 0,
                edits: vec![],
            });
        }
        let Some(mut record) = session.compaction.clone() else {
            // No provider, but the plan renders tags: the views engine renders them
            // over an empty plan, as it would under a view.
            let lin = lineage_of(session_ref, &session, source.as_ref());
            return match compaction.render_tags_only(&lin) {
                Ok(rendered) => StepOutcome::Send(rendered),
                Err(error) => {
                    tracing::warn!(target: "compaction", reason = "tag_render_failed", error = %error, "model step refused");
                    StepOutcome::Unavailable("tag_render_failed")
                }
            };
        };
        let project_root = match canonical_root(std::path::Path::new(&session.project_root)) {
            Ok(root) => root,
            Err(_) => return StepOutcome::Unavailable("project_root_unresolved"),
        };
        let outcome = compaction
            .step(
                StepInput {
                    lin: lineage_of(session_ref, &session, source.as_ref()),
                    project_root: &project_root,
                },
                &mut record,
            )
            .await;
        if session.compaction.as_ref() != Some(&record) {
            let _guard = self.lock(session_ref).await;
            if let Ok(Some(mut latest)) = self.session(session_ref) {
                if let Some(stored) = latest.compaction.as_mut() {
                    stored.applied_floor = stored.applied_floor.max(record.applied_floor);
                    let now = self.now();
                    // The floor only sharpens lost-state detection; the view itself is
                    // already durable in the engine, so a failed write costs no view.
                    if let Err(error) = self
                        .store
                        .write(session_ref, |tx| tx.put_session(&latest, now))
                    {
                        tracing::warn!(target: "compaction", reason = "applied_floor_unrecorded", error = %error, "applied view floor not recorded");
                    }
                }
            }
        }
        if matches!(outcome, StepOutcome::Ceiling(_)) {
            // The service recorded the ceiling refusal; observing now ends the run
            // `context_ceiling` without waiting for the next poll.
            self.observe(session_ref).await;
        }
        outcome
    }

    /// The ceiling refusal recorded for the session, if one stands.
    pub(super) fn compaction_ceiling(
        &self,
        session_ref: &str,
    ) -> Option<cortexkit_role_llm_runner::errors::ContextCeilingDetail> {
        self.compaction()?.ceiling(session_ref)
    }

    /// The model's limits, as the host's system hook reported them.
    pub fn compaction_limits(&self, session_ref: &str, window: Option<u64>, output: Option<u64>) {
        if let Some(compaction) = self.compaction() {
            compaction.limits(session_ref, window, output);
        }
    }

    /// `session.resolve`: a tag's exact stored content.
    pub(super) async fn resolve(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Value, Refusal> {
        use cortexkit_role_llm_runner::tags::{RANGE_FIELD, TAG_FIELD};
        let request: ResolveRequest = decode_strict(params, &["tag", "range", "media"])?;
        // A malformed tag is refused by field; a well-formed one the session never
        // assigned is `unknown_tag`, terminal, since tags are never reused.
        let tag = request
            .number()
            .ok()
            .and_then(|number| thalamus_runner_core::Tag::new(number).ok())
            .ok_or_else(|| Refusal::invalid(TAG_FIELD))?;
        let unknown = || {
            Refusal::new(
                errors::UNKNOWN_TAG,
                "the session never assigned this tag",
                None,
            )
        };
        let Some(session) = self.readable(binding).await? else {
            return Err(unknown());
        };
        let compaction = self
            .compaction()
            .ok_or_else(|| Refusal::transient("tags are unavailable"))?;
        let range = request
            .range
            .as_ref()
            .map(|r| r.start as usize..r.end as usize);
        let resolved = match compaction
            .ledger()
            .resolve(&binding.session_ref()?, tag, range)
        {
            Ok(resolved) => resolved,
            Err(thalamus_runner_core::TagError::UnknownTag { .. }) => return Err(unknown()),
            Err(thalamus_runner_core::TagError::RangeOutOfBounds { .. }) => {
                return Err(Refusal::invalid(RANGE_FIELD))
            }
            Err(error) => {
                tracing::warn!(target: "runner", reason = "tag_ledger_unreadable", error = %error, "session.resolve refused");
                return Err(Refusal::transient(
                    "the tag ledger cannot be read right now",
                ));
            }
        };
        // A tag of a replaced lineage names no part of the transcript the session now
        // reads, so there is no ordinal to answer with.
        if resolved.lineage != session.lineage {
            return Err(unknown());
        }
        let ordinal = self
            .store
            .read(&binding.session_ref()?, |tx| {
                tx.entry_ordinal(&session.lineage, &resolved.row.mid)
            })?
            .ok_or_else(unknown)?;
        let mut reply = ResolveReply::new(
            request.tag.clone(),
            ordinal,
            resolved.row.mid.clone(),
            resolved.row.part.to_string(),
            resolved.text,
        );
        if request.media == Some(cortexkit_role_llm_runner::read::MediaMode::Descriptors) {
            // Every part this runner tags is text (a text part or a tool's output), so a
            // descriptors answer is the same string unless it is over the inline
            // threshold, when it is a text reference carrying the part's key. The range
            // was applied to the text first, so the reference describes that slice.
            let reference = reply
                .content
                .as_str()
                .filter(|text| text.len() > thalamus_runner_core::media::PART_INLINE_MAX)
                .map(|text| {
                    thalamus_runner_core::media::Reference::text(Some(reply.part.clone()), text)
                });
            if let Some(reference) = reference {
                reply.content = serde_json::to_value(reference).expect("a reference is JSON");
            }
        }
        if let Some(range) = request.range {
            reply = reply.with_range(range);
        }
        Ok(serde_json::to_value(reply).expect("resolve reply is JSON"))
    }

    /// Erase the session's compaction records with its content.
    pub(super) fn erase_compaction(&self, session_ref: &str) -> bool {
        if let Some(compaction) = self.compaction() {
            if let Err(error) = compaction.erase(session_ref) {
                tracing::warn!(target: "compaction", reason = "erase_failed", error = %error, "compaction records were not erased");
                return false;
            }
        }
        true
    }

    /// Take one `view_ready` event: fetch and store its view for the session the event
    /// names, against the transcript the runner holds. The session lock is not needed:
    /// the engine re-checks the prefix at the boundary that applies the view.
    pub async fn compaction_deliver(&self, delivery: &dyn crate::compaction::consumer::Delivery) {
        let Some(compaction) = self.compaction() else {
            return;
        };
        let session_ref = delivery.ready().session_ref.clone();
        // Only a session the runner positively does not hold drops the event. A session
        // it cannot read right now leaves the event unacknowledged for redelivery.
        let held = match self.session(&session_ref) {
            Ok(session) => session.filter(|s| s.compaction.is_some()),
            Err(refusal) => {
                tracing::warn!(target: "compaction", reason = "view_ready_session_unreadable", error = %refusal.message, "view_ready left for redelivery");
                return;
            }
        };
        let result = match &held {
            Some(session) => {
                let provider = &session
                    .compaction
                    .as_ref()
                    .expect("filtered on a compaction record")
                    .item
                    .provider;
                let source = match self.compaction_source(&session_ref, session) {
                    Ok(source) => source,
                    Err(error) => {
                        tracing::warn!(target: "compaction", reason = "view_ready_transcript_unreadable", error = %error, "view_ready left for redelivery");
                        return;
                    }
                };
                let project_root = match canonical_root(std::path::Path::new(&session.project_root))
                {
                    Ok(root) => root,
                    Err(_) => return,
                };
                compaction
                    .receive(
                        delivery,
                        Some((
                            lineage_of(&session_ref, session, source.as_ref()),
                            provider.as_str(),
                            &project_root,
                        )),
                    )
                    .await
            }
            None => compaction.receive(delivery, None).await,
        };
        if let Err(error) = result {
            tracing::warn!(target: "compaction", reason = "view_ready_failed", error = %error, "view_ready left for redelivery");
        }
    }

    /// Take every `view_ready` event already waiting, so a step boundary renders the
    /// newest announced view even if the background consumer missed or lags it.
    async fn drain_views(&self) {
        let consumer = self.views.read().unwrap_or_else(|p| p.into_inner()).clone();
        let Some(consumer) = consumer else {
            return;
        };
        for _ in 0..64 {
            match consumer.next().await {
                Ok(Some(delivery)) => self.compaction_deliver(delivery.as_ref()).await,
                _ => return,
            }
        }
    }

    /// Republish every recorded notice, after a restart or a bus reconnect.
    pub async fn compaction_republish(&self) {
        let Some(compaction) = self.compaction() else {
            return;
        };
        // Every write also publishes what is recorded, so a store that cannot list
        // its sessions now only delays republication until the next write or reconnect.
        let session_refs = match self.store.session_refs() {
            Ok(session_refs) => session_refs,
            Err(error) => {
                tracing::warn!(target: "compaction", reason = "republish_sessions_unreadable", error = %error, "recorded notices not republished");
                return;
            }
        };
        for session_ref in session_refs {
            compaction.republish(&session_ref).await;
        }
    }

    /// Consume `view_ready` events until the runner is gone. A failed pull reconnects
    /// after a pause; the broker redelivers anything unacknowledged, and every step
    /// boundary also drains, so a missed event costs latency, never correctness.
    pub fn spawn_view_consumer(
        self: &Arc<Self>,
        consumer: Arc<dyn crate::compaction::consumer::Consumer>,
    ) -> tokio::task::JoinHandle<()> {
        *self.views.write().unwrap_or_else(|p| p.into_inner()) = Some(consumer.clone());
        let runner = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut reconnect = true;
            loop {
                let Some(runner) = runner.upgrade() else {
                    return;
                };
                if reconnect {
                    runner.compaction_republish().await;
                    reconnect = false;
                }
                match consumer.next().await {
                    Ok(Some(delivery)) => runner.compaction_deliver(delivery.as_ref()).await,
                    Ok(None) => {}
                    Err(_) => {
                        reconnect = true;
                        drop(runner);
                        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                    }
                }
            }
        })
    }
}

/// The shim's step hook over a runner it does not keep alive.
pub struct Steps(pub std::sync::Weak<Runner>);

#[async_trait::async_trait]
impl crate::bridge::shim::StepHook for Steps {
    async fn run_limits(
        &self,
        session_ref: &str,
    ) -> Result<crate::bridge::shim::StepLimits, &'static str> {
        let runner = self.0.upgrade().ok_or("runner_gone")?;
        runner.step_limits(session_ref).await
    }
    fn enforces_run_limits(&self) -> bool {
        self.0.strong_count() > 0
    }
    async fn step(
        &self,
        session_ref: &str,
        message_ids: &[String],
    ) -> Result<crate::bridge::shim::View, &'static str> {
        let runner = self.0.upgrade().ok_or("runner_gone")?;
        match runner.compaction_step(session_ref, message_ids).await {
            StepOutcome::Send(rendered) => Ok((rendered.version, Arc::new(rendered.edits))),
            StepOutcome::Ceiling(_) => Err("context_ceiling"),
            StepOutcome::Unavailable(reason) => Err(reason),
        }
    }
    fn limits(&self, session_ref: &str, window: Option<u64>, output: Option<u64>) {
        if let Some(runner) = self.0.upgrade() {
            runner.compaction_limits(session_ref, window, output);
        }
    }
    fn budget_ms(&self, session_ref: &str) -> u64 {
        // A session the runner cannot read gets the longest hold the contract allows:
        // a budget shorter than the hold would end the step before the hold does.
        let wait = match self.0.upgrade().map(|runner| runner.session(session_ref)) {
            Some(Ok(session)) => session
                .and_then(|session| session.compaction)
                .and_then(|c| c.setup)
                .and_then(|setup| setup.ceiling)
                .map_or(0, |ceiling| ceiling.wait_ms),
            Some(Err(_)) => crate::compaction::contract::ceiling::MAX_CEILING_WAIT_MS,
            None => 0,
        };
        // A model-change ride may precede the hold; both fit inside the budget.
        crate::compaction::service::STEP_BASE_MS
            + crate::compaction::contract::ride::MAX_REWRITE_RIDE_DEADLINE_MS
            + wait
    }
}
