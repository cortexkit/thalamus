//! Private-host parking and the idle-run watchdog. Neither timer runs on a model step.
use super::record_patch::RecordPatch;
use super::*;

const IDLE_MS: u64 = 60_000;
const RUN_IDLE_MS: u64 = 300_000;

pub(super) struct Lifecycle {
    idle_ms: u64,
    run_idle_ms: u64,
    sessions: Mutex<BTreeMap<String, Activity>>,
}

#[derive(Default)]
struct Activity {
    event_at: u64,
    version: u64,
    entries: u64,
    idle_since: Option<u64>,
    /// A dead step was retired with the host idle, and the host hasn't been busy since:
    /// its loop for the open run is over, so the run's stall is due now, not after the
    /// idle backstop's wait. Messages the module takes in afterwards (catching up on what
    /// the host stored before the step died) don't revive the loop; only a busy host does.
    dead_step: bool,
}

impl Lifecycle {
    pub(super) fn from_env() -> Result<Self, Error> {
        fn setting(name: &str, default: u64) -> Result<u64, Error> {
            match std::env::var(name) {
                Ok(value) => value.parse::<u64>().ok().filter(|n| *n > 0).ok_or_else(|| {
                    format!("{name} must be a positive number of milliseconds").into()
                }),
                Err(std::env::VarError::NotPresent) => Ok(default),
                Err(error) => Err(error.into()),
            }
        }
        Ok(Self {
            idle_ms: setting("THALAMUS_OPENCODE_IDLE_MS", IDLE_MS)?,
            run_idle_ms: setting("THALAMUS_OPENCODE_RUN_IDLE_MS", RUN_IDLE_MS)?,
            sessions: Mutex::new(BTreeMap::new()),
        })
    }
}

impl Runner {
    /// Apply a head's installation plan before attaching its external host. The
    /// session gate spans selection and fetch, so concurrent opens cannot refetch.
    pub(crate) async fn open_pi_head(
        &self,
        host: &crate::pi_head::PiHeadHost,
        source: &dyn plan::HeadPlanSource,
        request: &crate::pi_head::OpenRequest,
    ) -> Result<(String, Value), Refusal> {
        if !self.hosts.contains_key(crate::pi_head::HARNESS) {
            return Err(Refusal::invalid("harness"));
        }
        let reference =
            cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
                runner: crate::MODULE_ID,
                harness: crate::pi_head::HARNESS,
                session: &request.session_id,
            });
        let _gate = self.send_gate(&reference).await;
        // Other operations read and write this session's record under its lock, so an
        // attach that read and wrote it without the lock could lose their write, or have
        // its own lost to theirs.
        let mut guard = Some(self.lock(&reference).await);
        let record = match self.session(&reference)? {
            Some(record) => {
                if record.project_root != request.cwd
                    || record.expired_at.is_some()
                    || record.ended_reason.is_some()
                {
                    return Err(Refusal::invalid("session_id"));
                }
                let mut attached = record.clone();
                // Pi may have restarted on another model since the session froze one.
                self.record_pi_model(&mut attached, &request.model);
                self.seed_pi_selection(&mut attached, &request.model);
                record_pi_journal(&mut attached, request);
                let patch = RecordPatch::between(&record, &attached);
                if patch.is_empty() {
                    attached
                } else {
                    self.write_patch(&reference, &patch, |_, _| Ok(()))?
                        .ok_or_else(|| Refusal::invalid("session_id"))?
                        .0
                }
            }
            None => {
                // A first attach writes a new record, after a fetch that can take seconds;
                // the send gate keeps every other admission of the session out meanwhile.
                drop(guard.take());
                let fetch = async {
                    let selected = source.plan(request).await?;
                    let spec = plan::PlanSpec::decode(
                        &selected.plan,
                        self.implements_compaction_for("pi"),
                        super::GROUPS_PI,
                    )?;
                    // Only the scope owner's own sender entry may carry `yields`
                    // (`notice_yield`), refused before the plan is fetched or stored.
                    super::delivery::check_yields_owner(
                        &selected.plan,
                        super::GROUPS_PI,
                        Some(&selected.scope.owner),
                    )?;
                    let provider = self.plans.clone().ok_or_else(|| {
                        Refusal::new(
                            errors::FETCH_UNAVAILABLE,
                            "plan providers are unavailable",
                            None,
                        )
                    })?;
                    let admitted = plan::fetch(&spec, &provider, &selected.scope).await?;
                    self.admit_step_items(&spec, &request.cwd, None).await?;
                    Ok::<_, Refusal>((selected, spec, admitted))
                };
                let (selected, spec, admitted) =
                    tokio::time::timeout(plan::ADMISSION_DEADLINE, fetch)
                        .await
                        .map_err(|_| {
                            Refusal::new(
                                errors::FETCH_UNAVAILABLE,
                                "head admission timed out",
                                None,
                            )
                        })??;
                let lineage_no = self.store.lineage_floor().saturating_add(1);
                let lineage = format!("lin_{}", uuid::Uuid::new_v4().simple());
                let key = format!("runner:{reference}:{lineage_no}");
                // Core's plan names the modules that may send to and read this head, as it
                // does for a session a send creates.
                let senders = super::delivery::validate_senders(&selected.plan, super::GROUPS_PI)?;
                let mut frozen = Map::new();
                frozen.insert("plan".into(), Value::Object(selected.plan));
                frozen.insert(
                    super::session_change::HOST_TOOLS.into(),
                    json!(admitted.tool_definitions),
                );
                let tools_digest = admitted.tools_digest.clone();
                // Core records the attach's model and repeats it on every send.
                frozen.insert("model".into(), request.recorded_model());
                super::rich_ui::freeze(&mut frozen, admitted.rich_ui.as_ref());
                let record = SessionRecord {
                    content: pi_journal(request),
                    harness: "pi".into(),
                    project_root: request.cwd.clone(),
                    session: request.session_id.clone(),
                    lineage,
                    lineage_no,
                    history_version: self.history_floor(&reference),
                    owner: Owner {
                        principal: Principal::Reserved {
                            module_id: crate::MODULE_ID.into(),
                        },
                        scope_owner: Some(selected.scope.owner.clone()),
                    },
                    key,
                    launch: host::Launch {
                        session_ref: reference.clone(),
                        project_root: request.cwd.clone(),
                        model: Some(request.model.model.clone()),
                        variant: None,
                        bootstrap: Shared::new(crate::management::Bootstrap {
                            system: admitted.system,
                            ..Default::default()
                        }),
                        selections: admitted.selections.into(),
                        scope: Some(selected.scope),
                        native_id: Some(thalamus_harness::contract::NativeSessionId(
                            request.session_id.clone(),
                        )),
                        open_id: uuid::Uuid::new_v4(),
                        no_tools: false,
                        submit: None,
                        agent: None,
                        host_text_rules: None,
                    },
                    host: Some(thalamus_harness::contract::SessionHandle {
                        id: thalamus_harness::contract::SessionId(request.session_id.clone()),
                        native_id: thalamus_harness::contract::NativeSessionId(
                            request.session_id.clone(),
                        ),
                        host: thalamus_harness::contract::HostHandle {
                            id: thalamus_harness::contract::HostId("pi-head".into()),
                            harness: thalamus_harness::contract::HarnessIdentity::Pi,
                        },
                    }),
                    parked: false,
                    parked_recovery: false,
                    restore_recovery: false,
                    registrations: vec![],
                    plan_identity: Some(spec.identity),
                    senders: senders.into(),
                    readers: spec.readers.clone(),
                    baseline: admitted.baseline,
                    admission_send_id: String::new(),
                    frozen: frozen.into(),
                    retention: None,
                    last_activity: self.now(),
                    launches: 1,
                    expired_at: None,
                    compaction: spec.compaction,
                    lineage_generation: self.store.lineage_floor(),
                    host_model: Some(request.model.model.clone()),
                    head_selection: pi_selection(&request.model, self.now()),
                    render_tags: false,
                    awaiting_adopt: true,
                    ended_reason: None,
                    relaunch_failure: None,
                    tool_result_step: None,
                    turn_notes: Default::default(),
                    incarnation: super::new_incarnation(),
                    head: true,
                    hosted_since: Some(self.now()),
                    change: Box::new(super::session_change::ChangeState {
                        tools_digest: Some(tools_digest),
                        ..Default::default()
                    }),
                    step_items: spec.step_items.clone(),
                    imported_calls: Vec::new(),
                    signed_floor: None,
                };
                self.store.write(&reference, |tx| {
                    tx.activate_setup_lifetime(&record.lineage)?;
                    tx.put_session(&record, self.now())?;
                    tx.put_output_ref_catalog(
                        record.plan_identity.as_deref().unwrap_or_default(),
                        &admitted.reference_slots,
                    )?;
                    tx.reset_user_commands(spec.interactive)?;
                    tx.event(json!({"event":"host_started", "lineage_id":record.lineage}));
                    Ok(())
                })?;
                record
            }
        };
        drop(guard);
        let native = thalamus_harness::contract::SessionId(request.session_id.clone());
        host.attach(&record.key, &reference, native, request.model.clone())
            .map_err(|_| {
                Refusal::new(
                    errors::FETCH_UNAVAILABLE,
                    "head attachment unavailable",
                    None,
                )
            })?;
        Ok((reference, super::session_change::surface(&record)))
    }

    /// A session attached before Pi took per-run models has no selection yet: the model
    /// its Pi reports now becomes it. A selection already recorded stays, since a Pi
    /// started again resumes the model of its last run, which may have been a send's
    /// own choice.
    fn seed_pi_selection(&self, record: &mut SessionRecord, model: &crate::pi_head::Model) {
        if record.head_selection.current.is_none() {
            record.head_selection = pi_selection(model, self.now());
        }
    }

    fn record_pi_model(&self, record: &mut SessionRecord, model: &crate::pi_head::Model) {
        let recorded = json!({"provider": model.model.provider, "model": model.model.id});
        if record.frozen.get("model") == Some(&recorded) {
            return;
        }
        record.frozen.make_mut().insert("model".into(), recorded);
        record.launch.model = Some(model.model.clone());
        record.host_model = Some(model.model.clone());
    }

    /// Events already delivered off-step reset the watchdog, including streaming deltas.
    pub(super) fn host_activity(&self, reference: &str) {
        let mut sessions = self
            .lifecycle
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let activity = sessions.entry(reference.into()).or_default();
        activity.event_at = self.now();
        activity.idle_since = None;
    }

    pub(super) fn idle_run_due(
        &self,
        reference: &str,
        session: &SessionRecord,
        state: host::HostState,
    ) -> Option<u64> {
        let now = self.now();
        // History versions change on rewrites, not appends. The stored entry count
        // also records progress when the independent display-event queue is late.
        let entries = match self
            .store
            .snapshot(reference, |tx| tx.entry_catalog(&session.lineage))
        {
            Ok(catalog) => catalog.end,
            Err(_) => {
                self.host_activity(reference);
                return None;
            }
        };
        let mut sessions = self
            .lifecycle
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let activity = sessions.entry(reference.into()).or_default();
        if activity.version != session.history_version || activity.entries != entries {
            activity.version = session.history_version;
            activity.entries = entries;
            activity.event_at = now;
            activity.idle_since = None;
        }
        if state != host::HostState::Idle {
            activity.idle_since = None;
            if state == host::HostState::Busy {
                activity.dead_step = false;
            }
            return None;
        }
        let since = *activity.idle_since.get_or_insert(now);
        let stall_ms = now.saturating_sub(since.max(activity.event_at).max(session.last_activity));
        (activity.dead_step || stall_ms >= self.lifecycle.run_idle_ms).then_some(stall_ms)
    }

    /// A dead step was retired on an idle host: a still-open run will get no further step
    /// from it, so the next stall check ends that run without the idle backstop's wait,
    /// unless the host has been busy since.
    pub(super) fn dead_step_retired(&self, reference: &str) {
        let mut sessions = self
            .lifecycle
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        sessions.entry(reference.into()).or_default().dead_step = true;
    }

    pub(super) fn forget_host_activity(&self, reference: &str) {
        self.lifecycle
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(reference);
    }

    /// Late proof attempts are diagnostics, never a rewrite of a terminal answer.
    /// A send has no general terminal timestamp, so its lateness is unknown unless
    /// its run ended or its recorded expiry supplies that timestamp.
    /// Returns true when the proof must be ignored.
    pub(super) fn late_landing_proof(
        &self,
        tx: &store::Tx<'_>,
        reference: &str,
        send: &SendRecord,
        owner: &str,
        now: u64,
    ) -> rusqlite::Result<bool> {
        let run: Option<RunRecord> = tx.run_state(owner)?;
        // A proof can name a different run, but delayed evidence must not move
        // work out of the send's already-ended run.
        let bound: Option<RunRecord> = if !send.run_id.is_empty() && send.run_id != owner {
            tx.run_state(&send.run_id)?
        } else {
            None
        };
        let ended = bound
            .as_ref()
            .filter(|run| run.terminal())
            .or_else(|| run.as_ref().filter(|run| run.terminal()));
        let send_ended = send.state != SendState::Accepted
            || send.delivered.as_ref().is_some_and(|delivered| {
                delivered.is_delivered()
                    || (delivered.r#as == "unknown" && send.reconcile_deadline_ms.is_none())
            });
        if !send_ended && ended.is_none() {
            return Ok(false);
        }
        let ended_at = ended.and_then(|run| run.ended_at).or_else(|| {
            if send.state == SendState::Expired {
                send.ordered.as_ref().and_then(|order| order.expires_at_ms)
            } else {
                None
            }
        });
        let late_ms = ended_at.map(|at| now.saturating_sub(at));
        self.late_landing_proofs
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let owner = ended.map_or(owner, |run| run.run_id.as_str());
        if let Some(late_ms) = late_ms {
            tracing::warn!(target: "runner", reason = "late_landing_proof_for_ended_run",
                session = reference, run = owner, send_id = %send.send_id,
                late_ms = late_ms, late_ms_known = true, "late landing proof ignored");
        } else {
            tracing::warn!(target: "runner", reason = "late_landing_proof_for_ended_run",
                session = reference, run = owner, send_id = %send.send_id,
                late_ms_known = false, "late landing proof ignored");
        }
        Ok(true)
    }

    /// Acquire the mutation lock so first-need crash reconciliation uses the same
    /// guarded I/O path as watcher and native-history awakening.
    pub(super) async fn awaken(&self, reference: &str) -> Result<Option<SessionRecord>, Refusal> {
        let mut guard = Some(self.lock(reference).await);
        self.awaken_guarded(reference, &mut guard).await
    }

    /// Resume the host without discarding its result for unrelated window or transport updates.
    /// Only the members the relaunch set are written onto the session after I/O.
    pub(super) async fn awaken_for_read(
        &self,
        reference: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<Option<SessionRecord>, Refusal> {
        let Some(mut session) = self.readable_snapshot(reference)? else {
            return Ok(None);
        };
        if session.parked && session.ended_reason.is_none() {
            let previous = session.clone();
            self.host_uncaptured(reference)?;
            drop(guard.take());
            let resumed = self.relaunch(reference, &mut session).await;
            *guard = Some(self.lock(reference).await);
            let Some(mut current) = self.readable_snapshot(reference)? else {
                return Ok(None);
            };
            if !current.parked || current.ended_reason.is_some() {
                self.finish_parked_recovery(reference, &mut current, guard)
                    .await?;
                return Ok(Some(current));
            }
            if current.lineage_no != previous.lineage_no
                || current.launches != previous.launches
                || current.host.as_ref().map(|h| &h.id) != previous.host.as_ref().map(|h| &h.id)
            {
                return Err(Refusal::transient("session host changed; retry"));
            }
            if let Err(failure) = resumed {
                if failure.permanent {
                    self.relaunch_failed(reference, &mut current, &failure.reason, None)?;
                    return Ok(Some(current));
                }
                return Err(Refusal::transient("parked host could not be resumed"));
            }
            session.relaunch_failure = None;
            session.parked = false;
            session.last_activity = self.now();
            session = self
                .write_patch(
                    reference,
                    &RecordPatch::between(&previous, &session),
                    |_, _| Ok(()),
                )?
                .ok_or_else(|| Refusal::transient("session vanished while its host resumed"))?
                .0;
        }
        self.finish_parked_recovery(reference, &mut session, guard)
            .await?;
        self.host_activity(reference);
        Ok(Some(session))
    }

    pub(super) async fn awaken_guarded(
        &self,
        reference: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<Option<SessionRecord>, Refusal> {
        let Some(mut session) = self.session(reference)? else {
            return Ok(None);
        };
        if session.parked
            && session.ended_reason.is_none()
            && session.expired_at.is_none()
            && self.expiry(reference, &session).is_none()
        {
            self.host_uncaptured(reference)?;
            // The relaunch runs without the session's lock, and an operation that commits
            // meanwhile (a plan change accepted, say) changes members the relaunch never
            // touches: only the members the wake set are written back.
            let read = Box::new(session.clone());
            if let Err(failure) = self
                .session_io_identity(reference, guard, self.relaunch(reference, &mut session))
                .await?
            {
                if failure.permanent {
                    self.relaunch_failed(reference, &mut session, &failure.reason, None)?;
                    return Ok(Some(session));
                }
                return Err(Refusal::transient("parked host could not be resumed"));
            }
            session.relaunch_failure = None;
            session.parked = false;
            session.last_activity = self.now();
            session = self
                .write_patch(reference, &RecordPatch::between(&read, &session), |_, _| {
                    Ok(())
                })?
                .ok_or_else(|| Refusal::transient("session vanished while its host resumed"))?
                .0;
        }
        self.finish_parked_recovery(reference, &mut session, guard)
            .await?;
        self.host_activity(reference);
        Ok(Some(session))
    }

    /// Record that `session`'s host could not be relaunched for `reason`, in a way
    /// retrying the same launch can't fix. The session stays, parked: llm-runner never
    /// lets a runner end a session for a failed relaunch. A later send tries the relaunch
    /// again, and its run ends `error` with `host_relaunch_failed` if that fails too.
    /// When the relaunch followed a runner restart or the host's own exit, a run that cut
    /// off can't go on without a host: it ends `interrupted` with `cut_off` as its
    /// reason (`runner_crash` or `host_exited`), and its prompt is never handed over
    /// later. A parked session woken for a send or a read has no run open.
    pub(super) fn relaunch_failed(
        &self,
        reference: &str,
        session: &mut SessionRecord,
        reason: &str,
        cut_off: Option<&str>,
    ) -> Result<(), Error> {
        if reason == "resume_unsupported" {
            // A host that is never launched by the runner, such as a Pi head whose Pi
            // attaches itself: after a module restart this is how every such session
            // starts, until its host attaches again. Expected, so not a warning.
            tracing::info!(target: "runner", reason, session_ref = reference,
                "a session waits for its host to attach again; its next send resumes it then");
        } else {
            tracing::warn!(target: "runner", reason, session_ref = reference,
                "a session's host could not be relaunched; the session stays, and its next run ends host_relaunch_failed unless a relaunch then succeeds");
        }
        // The caller's copy may have been read before a wait on the host: only the two
        // members recording the failure are written, onto the record as stored.
        let read = session.clone();
        session.relaunch_failure = Some(reason.to_owned());
        session.parked = true;
        let now = self.now();
        let written = self.write_patch(reference, &RecordPatch::between(&read, session), |tx, _| {
            if let Some(cut_off) = cut_off {
                let runs: Vec<RunRecord> = tx.runs()?;
                for mut run in runs.into_iter().filter(|run| !run.terminal()) {
                    run.state = "interrupted".into();
                    run.reason = Some(cut_off.into());
                    run.ended_at = Some(now);
                    tx.event(json!({"event":"run_ended", "run_id":run.run_id, "state":run.state, "reason":run.reason}));
                    tx.put_run(&run.run_id.clone(), &run)?;
                }
                let sends: Vec<SendRecord> = tx.sends()?;
                for mut send in sends {
                    if send.prompt.take().is_some() {
                        send.delivered.get_or_insert_with(|| Delivered::new("not_sent"));
                        tx.put_send(&send.send_id.clone(), &send)?;
                    }
                }
            }
            Ok(())
        })?;
        if let Some((written, ())) = written {
            *session = written;
        }
        Ok(())
    }

    pub(super) async fn finish_parked_recovery(
        &self,
        reference: &str,
        session: &mut SessionRecord,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<(), Error> {
        if session.parked_recovery && !session.parked && session.ended_reason.is_none() {
            self.seal_cut(reference, session, guard).await?;
            *session = self
                .store
                .write(reference, |tx| tx.clear_parked_recovery())?
                .ok_or("session vanished during crash reconciliation")?;
        }
        Ok(())
    }

    /// Only durable window and run metadata can authorize skipping a relaunch.
    /// Missing or unreadable evidence keeps the ordinary eager recovery path.
    pub(super) fn quiescent(&self, reference: &str) -> bool {
        let proven = || -> Result<bool, Error> {
            if self.cut_work_pending(reference)? {
                return Ok(false);
            }
            self.store.snapshot(reference, |tx| {
                let no_entries = |value: &Value| {
                    value.is_null() || value.as_object().is_some_and(|entries| entries.is_empty())
                };
                let (_, transport) = tx.transport()?;
                let runs: Vec<super::read::RunMeta> = tx.run_summaries()?;
                let restored = tx
                    .session::<Value>()?
                    .is_some_and(|session| session["restore_recovery"] == true);
                Ok(!restored
                    && transport.is_object()
                    && transport["ingest_error"].is_null()
                    && transport["refusal"].is_null()
                    && tx.window_is_open()?
                    && !tx.window_session_is_legacy()?
                    && runs.iter().all(|run| {
                        matches!(
                            run.state.as_str(),
                            "completed"
                                | "interrupted"
                                | "cancelled"
                                | "error"
                                | "max_steps"
                                | "context_ceiling"
                                | "retracted"
                        ) && run.held_calls.is_empty()
                    })
                    && !tx.has_unsettled_sends()?
                    && !tx.commands_pending()?
                    && !tx.sources_in_flight()?
                    && tx.pending_call_mids()?.is_empty()
                    && tx.prepared_cut::<Value>()?.is_none()
                    && no_entries(&transport["native_pending"])
                    && transport["cut_ready"] != true)
            })
        };
        proven().unwrap_or(false)
    }

    /// Whether a cut's marker is still to be written for the session, which holds its
    /// host up. Compaction writes no markers yet, so none is.
    pub(super) fn cut_work_pending(&self, _reference: &str) -> Result<bool, Error> {
        Ok(false)
    }

    /// Stop only the manager's owned launch, keeping native data and runner
    /// records intact. A failed stop leaves the session eligible for recovery.
    pub(super) async fn park_quiescent(
        &self,
        reference: &str,
        session: &mut SessionRecord,
        guard: &mut Option<super::session_lock::SessionGuard>,
        recovering: bool,
    ) -> Result<bool, Error> {
        // A head's host is the one a person attaches to; it is never stopped for idling.
        if session.parked || session.head || session.host.is_none() || !self.quiescent(reference) {
            return Ok(false);
        }
        if !self
            .session_io(
                reference,
                guard,
                self.host_for(session)?.held_calls(&session.key),
            )
            .await?
            .is_empty()
            || !self.quiescent(reference)
        {
            return Ok(false);
        }
        let runner = self.self_ref.upgrade().ok_or("runner is shutting down")?;
        let reference_owned = reference.to_owned();
        let owned_guard = guard.take().ok_or("parking needs a guarded session")?;
        let stopping = session.clone();
        let stopping_host = self.host_for(&stopping)?.clone();
        // Stop is the destructive transition: keep this session's guard through
        // its outcome write. An owned task keeps that fence if its waiter is cancelled.
        let operation = tokio::spawn(async move {
            use futures_util::FutureExt;
            let host = stopping.host.as_ref().expect("host checked above");
            let stopped = std::panic::AssertUnwindSafe(stopping_host.stop(&stopping.key, &host.id))
                .catch_unwind()
                .await;
            let result: Result<bool, Error> = async {
                match stopped {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => return Err(error),
                    Err(_) => return Err("private host stop panicked".into()),
                }
                if !runner.quiescent(&reference_owned) {
                    return Err(
                        super::recovery::Failure::transient("host_cleanup_unavailable").into(),
                    );
                }
                runner
                    .store
                    .write(&reference_owned, |tx| {
                        tx.set_parking_flags(true, recovering)
                    })?
                    .ok_or("session vanished during parking")?;
                runner.forget_host_activity(&reference_owned);
                Ok(true)
            }
            .await;
            if result.is_err() {
                // A failed or superseded stop cannot be treated as a live host.
                let _ = runner
                    .store
                    .write(&reference_owned, |tx| tx.set_parking_flags(false, true));
                let unavailable: Error =
                    super::recovery::Failure::transient("host_cleanup_unavailable").into();
                runner.defer_recovery(&reference_owned, &unavailable);
            }
            (owned_guard, result)
        });
        let result = match operation.await {
            Ok((returned_guard, result)) => {
                *guard = Some(returned_guard);
                result
            }
            Err(_) => {
                *guard = Some(self.lock(reference).await);
                let _ = self
                    .store
                    .write(reference, |tx| tx.set_parking_flags(false, true));
                let unavailable: Error =
                    super::recovery::Failure::transient("host_cleanup_unavailable").into();
                self.defer_recovery(reference, &unavailable);
                Err(unavailable)
            }
        };
        if let Some(current) = self
            .store
            .snapshot(reference, |tx| tx.session::<SessionRecord>())?
        {
            *session = current;
        }
        result
    }

    /// A watcher-only check over indexed live records and the bounded transport
    /// state, never the transcript or the list of historical runs and deliveries.
    pub(super) async fn park_if_idle(
        &self,
        reference: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<(), Error> {
        let Some(mut session) = self
            .store
            .snapshot(reference, |tx| tx.session::<SessionRecord>())?
        else {
            return Ok(());
        };
        // An owner's change waiting for a run boundary applies at the first idle check,
        // heads included, and before this session could be parked. Boxed, so its restart
        // path doesn't enlarge every idle check's future.
        if session.change.pending.is_some() || session.change.flush_requested {
            Box::pin(self.apply_change(reference, guard)).await?;
            let Some(current) = self
                .store
                .snapshot(reference, |tx| tx.session::<SessionRecord>())?
            else {
                return Ok(());
            };
            session = current;
        }
        if session.parked
            || session.head
            || session.ended_reason.is_some()
            || session.host.is_none()
        {
            return Ok(());
        }
        let event_at = self
            .lifecycle
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(reference)
            .map_or(0, |activity| activity.event_at);
        if self
            .now()
            .saturating_sub(session.last_activity.max(event_at))
            < self.lifecycle.idle_ms
        {
            return Ok(());
        }
        let pending = self.store.snapshot(reference, |tx| {
            let runs: Vec<RunRecord> = tx.live_runs()?;
            let sends: Vec<SendRecord> = tx.live_sends()?;
            let (_, transport) = tx.transport()?;
            Ok(runs
                .iter()
                .any(|run| run.lineage == session.lineage && !run.terminal())
                || sends.iter().any(|send| {
                    send.lineage == session.lineage
                        && send.state == SendState::Accepted
                        && (send.delivered.as_ref().is_none_or(|d| d.r#as == "pending")
                            || send.reconcile_deadline_ms.is_some())
                })
                || transport["native_pending"]
                    .as_object()
                    .is_some_and(|m| !m.is_empty())
                || tx.commands_pending()?)
        })?;
        if !pending
            && matches!(
                self.session_io(
                    reference,
                    guard,
                    self.host_for(&session)?
                        .state(&session.key, &session.host.as_ref().unwrap().id)
                )
                .await?,
                Ok((host::HostState::Idle, _))
            )
        {
            self.park_quiescent(reference, &mut session, guard, false)
                .await?;
        }
        Ok(())
    }
}

/// Record where Pi keeps this session's entries, when the attach names another file than
/// the one recorded (Pi moved or the session was resumed from a copy).
fn record_pi_journal(record: &mut SessionRecord, request: &crate::pi_head::OpenRequest) {
    let journal = pi_journal(request);
    if journal.is_some() && record.content != journal {
        record.content = journal;
    }
}

/// Where Pi keeps an attached session's entries: the journal the extension reported, when
/// it names an absolute file.
/// A Pi head's selection (`head_selection`) seeded from the model its Pi reports at
/// attach: a run whose send names no model runs under it, as a host switch would make
/// it on OpenCode 2.
fn pi_selection(model: &crate::pi_head::Model, now: u64) -> super::head_selection::HeadSelection {
    let mut selection = super::head_selection::HeadSelection::default();
    selection.host_switched(&model.model.provider, &model.model.id, None, now);
    selection
}

fn pi_journal(
    request: &crate::pi_head::OpenRequest,
) -> Option<super::store::harness_content::ContentLocator> {
    let file = std::path::PathBuf::from(&request.session_file);
    file.is_absolute()
        .then(|| super::store::harness_content::ContentLocator::Pi {
            file,
            session: request.session_id.clone(),
        })
}
