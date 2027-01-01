//! Shared permanent-deletion path for expiry and explicit deletion.
use super::*;
use crate::management::SessionScope;
use cortexkit_role_llm_runner::{
    describe::SessionRetention,
    read::HeadMeta,
    send::delivered_as,
    session_retention::{
        check_policy, Keep, ReleaseReply, ReleaseRequest, ReleaseState, Released, RetentionPolicy,
        RetentionSource, RetentionState, RevisionChangedDetail, RunActiveDetail, RunActiveState,
        SessionReleasedDetail,
    },
};
pub use store::retention::erase::resume as resume_content_erasure;
use store::tool_call_records::AwaitedCall;

pub mod apply;
mod identity;
#[cfg(test)]
pub(super) mod release_expect_tests;

const MAX_DAYS: u32 = 365;
const UNRELEASED_HOLD_MS: u64 = 300_000;
const DAY_MS: u64 = 86_400_000;
const POLICY_RELEASE_REASON: &str = "policy_released";
const POLICY_EXPIRY_REASON: &str = "policy_expired";

#[cfg(any(test, feature = "test-support", feature = "test-seams"))]
pub const TEST_CLOCK_FILE_ENV: &str = "THALAMUS_TEST_RETENTION_CLOCK_FILE";

/// The conformance adapter writes the latest request for the watcher to acknowledge.
/// Its per-session timeline lets a fresh retention window ignore advances made before
/// the activity that started it, without shifting the stored activity timestamp.
#[cfg(feature = "test-support")]
#[derive(Deserialize)]
pub(super) struct TestClockRequest {
    offset_ms: u64,
    pub(super) sequence: u64,
    pub(super) session_ref: String,
    #[serde(default)]
    timeline: BTreeMap<String, Vec<TestClockAdvance>>,
}

#[cfg(feature = "test-support")]
#[derive(Deserialize)]
struct TestClockAdvance {
    at_ms: u64,
    offset_ms: u64,
}

#[cfg(feature = "test-support")]
impl TestClockRequest {
    pub(super) fn path() -> Option<std::path::PathBuf> {
        std::env::var_os(TEST_CLOCK_FILE_ENV).map(std::path::PathBuf::from)
    }

    fn read(path: &std::path::Path) -> Option<Self> {
        serde_json::from_slice(&std::fs::read(path).ok()?).ok()
    }

    fn offset_since(&self, session_ref: &str, since: u64) -> u64 {
        let Some(advances) = self.timeline.get(session_ref) else {
            // A one-off request without a timeline can still advance its named session.
            return if self.session_ref == session_ref {
                self.offset_ms
            } else {
                0
            };
        };
        let latest = advances.last().map_or(0, |advance| advance.offset_ms);
        let at_start = advances
            .iter()
            .rev()
            .find(|advance| advance.at_ms <= since)
            .map_or(0, |advance| advance.offset_ms);
        latest.saturating_sub(at_start)
    }

    pub(super) fn pending(path: &std::path::Path) -> Option<Self> {
        let request = Self::read(path)?;
        let applied = std::fs::read_to_string(path.with_extension("applied"))
            .ok()
            .and_then(|text| text.parse::<u64>().ok());
        (applied != Some(request.sequence)).then_some(request)
    }
}

#[cfg(feature = "test-support")]
impl Runner {
    pub(super) fn acknowledge_test_retention_clock(
        &self,
        path: &std::path::Path,
        request: &TestClockRequest,
    ) -> Result<(), Refusal> {
        if let Some(session) = self.session(&request.session_ref)? {
            let still_due = if session.expired_at.is_some() {
                !self.cleanup_complete(&request.session_ref, &session.lineage)?
            } else {
                self.expiry(&request.session_ref, &session).is_some()
            };
            if still_due {
                return Ok(());
            }
        }
        let temporary = path.with_extension("applied-next");
        std::fs::write(&temporary, request.sequence.to_string())
            .map_err(|error| Refusal::transient(&error.to_string()))?;
        std::fs::rename(temporary, path.with_extension("applied"))
            .map_err(|error| Refusal::transient(&error.to_string()))?;
        Ok(())
    }
}

fn limits() -> SessionRetention {
    SessionRetention::new(MAX_DAYS, UNRELEASED_HOLD_MS, false).with_deletion_waits_for_readers()
}

pub(super) fn describe_limits(release_expect: bool) -> SessionRetention {
    if release_expect {
        limits().with_release_expect()
    } else {
        limits()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrozenPolicy {
    pub(super) policy: RetentionPolicy,
    pub(super) source: RetentionSource,
}

impl FrozenPolicy {
    pub fn starter(policy: RetentionPolicy) -> Self {
        Self {
            policy,
            source: RetentionSource::Starter,
        }
    }

    fn runner_default(session: &SessionRecord) -> Self {
        Self {
            policy: RetentionPolicy::new(
                Keep::forever(),
                0,
                crate::agent_streams::backs_up(session),
                false,
            ),
            source: RetentionSource::Runner,
        }
    }

    pub(super) fn report(self, meta: HeadMeta) -> HeadMeta {
        let mut state = RetentionState::new(self.source);
        if self.policy.request_dumps {
            state = state.with_request_dumps_unsupported();
        }
        meta.with_retention_policy(self.policy, state)
    }
}

pub(super) fn decode_policy(
    binding: &Binding,
    object: &Map<String, Value>,
) -> Result<Option<RetentionPolicy>, Refusal> {
    let Some(value) = object.get("retention_policy") else {
        return Ok(None);
    };
    if object.contains_key("retention")
        || !declares_group(binding.harness(), groups::SESSION_RETENTION)
    {
        return Err(Refusal::invalid("retention_policy"));
    }
    decode_policy_value(value).map(Some)
}

fn decode_policy_value(value: &Value) -> Result<RetentionPolicy, Refusal> {
    let policy = RetentionPolicy::from_value(value).map_err(Refusal::invalid)?;
    policy.check(MAX_DAYS).map_err(Refusal::invalid)?;
    Ok(policy)
}

pub(super) fn admit_policy(
    requested: Option<&RetentionPolicy>,
    record: Option<&SessionRecord>,
    caller: Option<&Principal>,
    harness: &str,
    head: bool,
) -> Result<(), Refusal> {
    let Some(requested) = requested else {
        return Ok(());
    };
    let frozen = record.and_then(|record| record.retention_policy.as_ref());
    if let Some(record) = record {
        if !record.awaiting_adopt
            && frozen.is_none_or(|frozen| frozen.source == RetentionSource::Runner)
            && !caller.is_some_and(|caller| {
                crate::module_identity::same_principal(caller, &record.owner.principal)
            })
        {
            return Err(Refusal::not_owner(Some(&record.owner)));
        }
    }
    let backed_up = crate::agent_streams::streams(harness, head, requested.backup);
    check_policy(
        Some(requested),
        false,
        Some(&limits()),
        record.is_none(),
        frozen.map(|frozen| (&frozen.policy, frozen.source.clone())),
        (!backed_up).then_some("message_bodies_not_backed_up"),
    )
    .map_err(|refusal| {
        Refusal::new(
            &refusal.code,
            "the runner cannot accept this session retention policy",
            Some(refusal.detail),
        )
    })
}

pub(super) fn admit_start_policy(
    binding: &Binding,
    policy: Option<&RetentionPolicy>,
) -> Result<(), Refusal> {
    let scope = binding.stamp.as_ref().map(|stamp| SessionScope {
        owner: stamp.owner.clone(),
        scope_ref: stamp.scope_ref.clone(),
        epoch: stamp.scope_epoch,
        project_id: stamp.project_id.clone(),
    });
    let agent = crate::session_events::session_agent(scope.as_ref(), binding.stamp.as_ref());
    let head = binding
        .attested()
        .is_some_and(|caller| crate::agent_streams::agent_head_identity(caller, agent.as_deref()));
    admit_policy(policy, None, binding.attested(), binding.harness(), head)
}

impl SessionRecord {
    pub(super) fn reported_policy(&self) -> Option<FrozenPolicy> {
        if !declares_group(&self.harness, groups::SESSION_RETENTION) {
            return None;
        }
        self.retention_policy.clone().or_else(|| {
            (self.head || self.retention.is_none()).then(|| FrozenPolicy::runner_default(self))
        })
    }

    /// Whether the session's starter asked for a backup. A policy that the runner filled in
    /// says only what is so.
    pub(crate) fn asks_for_backup(&self) -> bool {
        self.retention_policy
            .as_ref()
            .is_some_and(|frozen| frozen.source == RetentionSource::Starter && frozen.policy.backup)
    }

    /// Whether the session's policy keeps nothing of it once its run has ended.
    pub(crate) fn keeps_nothing(&self) -> bool {
        self.retention_policy
            .as_ref()
            .is_some_and(|frozen| frozen.policy.keep == Keep::None)
    }

    pub(super) fn has_session_retention(&self) -> bool {
        self.released.is_some() || self.retention_policy.is_some()
    }

    pub(super) fn check_released(&self) -> Result<(), Refusal> {
        let Some(released) = self.released.filter(|_| self.expired_at.is_none()) else {
            return Ok(());
        };
        Err(Refusal::new(
            errors::SESSION_RELEASED,
            "the owner has released this session",
            Some(json!(SessionReleasedDetail::new(
                released.delete_after_ms.max(self.last_activity)
            ))),
        ))
    }

    pub fn exempts_host_from_retirement(&self) -> bool {
        (self.head
            || self
                .host
                .as_ref()
                .is_some_and(|host| host.host.id.0.starts_with("launch-head-")))
            && self.released.is_none()
            && self.retention_policy.as_ref().is_none_or(|policy| {
                policy.source == RetentionSource::Runner && policy.policy.keep == Keep::Forever
            })
    }
}

/// What [`Runner::still_wanted`] answers.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Wanted {
    Yes,
    No,
    AskAgain(u64),
}

/// The earliest due time, before the run, queue and reader checks. A fallback hold
/// uses a terminal run's time, not the time of a later read or maintenance write.
#[derive(Clone, Copy)]
pub struct Deadline {
    pub at: u64,
    /// The owner asked for the deletion; no time limit decides it.
    released: bool,
    #[cfg(feature = "test-support")]
    since: u64,
}

impl Deadline {
    pub fn after(since: u64, delay: u64) -> Self {
        Self {
            at: since.saturating_add(delay),
            released: false,
            #[cfg(feature = "test-support")]
            since,
        }
    }

    /// When the watcher should visit on its wall clock. Expiry still reports `at`,
    /// the original deadline calculated from stored activity.
    pub(super) fn wall_due(self, _session_ref: &str) -> u64 {
        #[cfg(feature = "test-support")]
        if let Some(request) = TestClockRequest::path()
            .as_deref()
            .and_then(TestClockRequest::read)
        {
            return self
                .at
                .saturating_sub(request.offset_since(_session_ref, self.since));
        }
        self.at
    }
}

pub fn deadline(
    legacy: Option<u64>,
    frozen: Option<&FrozenPolicy>,
    released: Option<Released>,
    last_activity: u64,
    last_run_end: impl FnOnce() -> Option<u64>,
) -> Option<Deadline> {
    if let Some(released) = released {
        return Some(Deadline {
            released: true,
            ..Deadline::after(released.delete_after_ms.max(last_activity), 0)
        });
    }
    match frozen.map(|f| &f.policy.keep) {
        Some(Keep::None) => last_run_end().map(|end| Deadline::after(end, UNRELEASED_HOLD_MS)),
        Some(Keep::Days { days }) => {
            Some(Deadline::after(last_activity, u64::from(*days) * DAY_MS))
        }
        Some(_) => None,
        None => legacy.map(|seconds| Deadline::after(last_activity, seconds.saturating_mul(1000))),
    }
}

impl Runner {
    /// When the lineage expires: wall-clock last activity plus its retention, and never
    /// while a run has not ended. `None` while it has not expired.
    pub fn expiry(&self, session_ref: &str, session: &SessionRecord) -> Option<u64> {
        let deadline = self.retention_deadline(
            session_ref,
            &session.lineage,
            session.retention,
            session.retention_policy.as_ref(),
            session.released,
            session.last_activity,
        );
        self.expiry_for(session_ref, &session.lineage, deadline)
    }

    pub(super) fn retention_deadline(
        &self,
        session_ref: &str,
        lineage: &str,
        legacy: Option<u64>,
        policy: Option<&FrozenPolicy>,
        released: Option<cortexkit_role_llm_runner::session_retention::Released>,
        last_activity: u64,
    ) -> Option<Deadline> {
        deadline(legacy, policy, released, last_activity, || {
            self.store
                .snapshot(session_ref, |tx| {
                    tx.newest_run_summary::<RunRecord>(lineage, None)
                })
                .ok()??
                .1
                .ended_at
        })
    }

    /// From here on, a time limit erases a chat only once the module has seen the date run
    /// evenly for an hour ([`super::steady_clock`]).
    pub fn wait_for_steady_clock(&self) {
        // The conformance rig moves the time of single sessions itself.
        #[cfg(feature = "test-support")]
        if TestClockRequest::path().is_some() {
            return;
        }
        let _ = self
            .steady_clock
            .set(super::steady_clock::SteadyClock::new(self.now()));
    }

    /// How many milliseconds the date must still run evenly before `deadline` counts.
    fn unsteady_ms(&self, deadline: Deadline) -> u64 {
        match self.steady_clock.get() {
            Some(clock) if !deadline.released => clock.remaining(|| self.now()).as_millis() as u64,
            _ => 0,
        }
    }

    /// When the watcher should look at `deadline` again, on its wall clock.
    pub(super) fn expiry_visit(&self, session_ref: &str, deadline: Deadline) -> u64 {
        let due = deadline.wall_due(session_ref);
        match self.unsteady_ms(deadline) {
            0 => due,
            wait => due.max(self.now().saturating_add(wait)),
        }
    }

    /// Whether a chat whose harness data are missing is still to be brought back. One that
    /// is over isn't. For one whose time limit has passed only by a date that isn't trusted
    /// yet, the time to look again ([`Self::wait_for_steady_clock`]).
    pub(crate) fn still_wanted(&self, session_ref: &str, session: &SessionRecord) -> Wanted {
        if session.expired_at.is_some() || session.released.is_some() {
            return Wanted::No;
        }
        let deadline = self.retention_deadline(
            session_ref,
            &session.lineage,
            session.retention,
            session.retention_policy.as_ref(),
            session.released,
            session.last_activity,
        );
        let Some(deadline) = deadline else {
            return Wanted::Yes;
        };
        if self
            .expiry_for(session_ref, &session.lineage, Some(deadline))
            .is_some()
        {
            return Wanted::No;
        }
        let passed = self.now() >= deadline.wall_due(session_ref);
        if passed && self.unsteady_ms(deadline) > 0 {
            return Wanted::AskAgain(self.expiry_visit(session_ref, deadline));
        }
        Wanted::Yes
    }

    pub fn expiry_for(
        &self,
        session_ref: &str,
        lineage: &str,
        deadline: Option<Deadline>,
    ) -> Option<u64> {
        let deadline = deadline?;
        if self.now() < deadline.wall_due(session_ref) || self.unsteady_ms(deadline) > 0 {
            return None;
        }
        // Its chat went on in another session and still reads the messages it wrote.
        if self.is_left_and_kept(session_ref) {
            return None;
        }
        if !self
            .store
            .snapshot(session_ref, |tx| tx.deferred_interrupts())
            .ok()?
            .is_empty()
        {
            return None;
        }
        let runs: Vec<RunRecord> = self.store.snapshot(session_ref, |tx| tx.live_runs()).ok()?;
        if runs
            .iter()
            .any(|r| r.lineage == lineage && matches!(r.state.as_str(), "pending" | "active"))
        {
            return None;
        }
        let sends: Vec<SendRecord> = self
            .store
            .snapshot(session_ref, |tx| tx.live_sends())
            .ok()?;
        if sends.iter().any(|s| {
            s.lineage == lineage
                && s.state == SendState::Accepted
                && s.delivery.is_empty()
                && s.ordered
                    .as_ref()
                    .is_some_and(|o| !o.expires_at_ms.is_some_and(|at| self.now() >= at))
        }) {
            return None;
        }
        Some(deadline.at)
    }

    /// Tombstone an expired lineage, then delete its transcript and every runner-held
    /// copy. The tombstone is written first and survives, so a crash mid-deletion is
    /// finished by the watcher and expiry stays distinguishable from a session never
    /// written.
    pub async fn expire(
        &self,
        session_ref: &str,
        mut session: SessionRecord,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<(), Error> {
        let harness_release = session.released.is_some()
            && self.store.cuts.gate.check(session_ref).is_err()
            && self.is_releasable_harness_source(session_ref)?;
        let _move_activity = if harness_release {
            None
        } else {
            Some(
                self.store
                    .cuts
                    .gate
                    .enter(session_ref, crate::agent_data::freeze::Work::Write)?,
            )
        };
        self.forget_display(session_ref);
        self.forget_host_activity(session_ref);
        self.cancel_history_intake(session_ref);
        let expired_at = session
            .expired_at
            .or_else(|| self.expiry(session_ref, &session))
            .unwrap_or_else(|| self.now());
        // A pre-upgrade tombstone may not yet have a resumable cleanup receipt.
        let starting = !self
            .store
            .snapshot(session_ref, |tx| tx.cleanup_started(&session.lineage))?;
        if starting {
            if harness_release || session.has_session_retention() {
                if !harness_release
                    && !session.parked
                    && !self.names_nothing_here(&session)
                    && !self.harness_is_off(&session)
                    && self
                        .host_for(&session)?
                        .parks_before_retirement(&session.launch)
                {
                    let Some(parked) = self
                        .store
                        .write(session_ref, |tx| tx.set_parking_flags(true, false))?
                    else {
                        return Ok(());
                    };
                    session = parked;
                }
                // Of a harness that is switched off, only the runner's own part goes now. The
                // reader reads the harness's copy, which stays until the harness is back.
                if !self.harness_is_off(&session)
                    && !self
                        .retirement_reader_ready(session_ref, &session, guard)
                        .await?
                {
                    return Ok(());
                }
                let Some(current) = self
                    .store
                    .snapshot(session_ref, |tx| tx.session::<SessionRecord>())?
                else {
                    return Ok(());
                };
                if current.lineage != session.lineage
                    || self.expiry(session_ref, &current) != Some(expired_at)
                {
                    return Ok(());
                }
                session = current;
            }
            self.retire_live(session_ref, &mut session, expired_at, guard)
                .await?;
        }
        self.finish_content_erase(session_ref, &session, false)
            .await?;
        self.erase_deleted_import(session_ref).await;
        #[cfg(feature = "runner-crash-hooks")]
        if starting {
            // The tombstone and runner content erase are durable; the host's own copy
            // has not yet been deleted.
            super::crash_hook::reached(cortexkit_role_llm_runner::points::RETENTION_TOMBSTONED);
        }
        self.finish_cleanup_with(session_ref, &session, guard, false)
            .await?;
        // Its records are kept until the harness's copy is gone too.
        self.erase_deleted_import(session_ref).await;
        if harness_release && self.cleanup_complete(session_ref, &session.lineage)? {
            self.cleanup_released_harness_source(session_ref)
                .map_err(|why| why.message)?;
        }
        Ok(())
    }

    pub(super) async fn release_session(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Value, Refusal> {
        if !self.release_expect_enabled() && params.get("expect").is_some() {
            return Err(Refusal::invalid("expect"));
        }
        let request: ReleaseRequest = decode_strict(params, &["expect"])?;
        let caller = binding.attested().ok_or_else(|| Refusal::not_owner(None))?;
        let session_ref = binding.session_ref()?;
        let _gate = self.send_gate(&session_ref).await;
        let mut guard = Some(self.lock(&session_ref).await);
        let answer = |state| json!(ReleaseReply::new(state));
        let Some(mut session) = self.session(&session_ref)? else {
            if request.expect.is_none()
                && self.release_pending_import(binding, &session_ref).await?
            {
                return Ok(json!({"state": "released"}));
            }
            return Ok(answer(ReleaseState::Absent));
        };
        if session.expired_at.is_some() {
            return Ok(answer(ReleaseState::Absent));
        }
        if session.awaiting_adopt
            || !crate::module_identity::same_principal(caller, &session.owner.principal)
        {
            return Err(Refusal::not_owner(Some(&session.owner)));
        }
        // A chat that lives elsewhere keeps its name held after its copy here is deleted.
        let held = self.store.cuts.gate.closed(&session_ref);
        if session.released.is_none() {
            // What the owner expects is about the chat, and this computer knows only an old copy
            // of one that lives elsewhere. Without `expect` that copy is deleted.
            if let Some(elsewhere) = self.store.cuts.gate.elsewhere(&session_ref) {
                if request.expect.is_some() {
                    return Err(elsewhere.into());
                }
            }
            if held {
                self.check_not_staged(&session_ref)?;
            }
            if let Some(expect) = request.expect {
                let (head, waiting) = self.project_head(
                    binding,
                    &session_ref,
                    &session,
                    self.local_model_input(&session),
                )?;
                if !expect.matches(&head) {
                    let mut model_change = Value::Null;
                    self.put_model_change(&session_ref, &session, None, &mut model_change)?;
                    drop(guard.take());
                    let mut detail = json!(RevisionChangedDetail::new(head.clone()));
                    detail["head"] =
                        Box::pin(self.whole_head(&session_ref, head, waiting, model_change)).await;
                    return Err(Refusal::new(
                        errors::REVISION_CHANGED,
                        "the session head changed; read it again before deciding whether to release",
                        Some(detail),
                    ));
                }
                if let Some(state) = self.release_busy(&session_ref, &session.lineage)? {
                    return Err(Refusal::new(
                        errors::RUN_ACTIVE,
                        "a run is active or paused, or a send is queued",
                        Some(json!(RunActiveDetail::new(state))),
                    ));
                }
            }
            let waits = self.stop_returning(&session_ref)?;
            let waited = waits.is_some();
            let now = self.now();
            session.released = Some(Released::new(now, now.max(session.last_activity)));
            let harness_release = !held && self.is_releasable_harness_source(&session_ref)?;
            // Whether the agent was deleted is asked for a closed copy since its move.
            let agent = session.launch.agent.as_deref().filter(|_| {
                !harness_release && !held && crate::agent_streams::is_agent_head(&session)
            });
            let write = |tx: &mut store::Tx<'_>| {
                if let Some(agent) = agent {
                    crate::agent_streams::discard::enqueue(
                        tx.tx,
                        &session_ref,
                        agent,
                        crate::agent_data::STREAM_NAMING,
                        now,
                    )?;
                }
                tx.put_session(&session, now)?;
                Ok(waited && crate::agent_streams::bring_back::park(tx.tx, &session_ref)?)
            };
            let elsewhere = if harness_release {
                self.store.write_harness_release(&session_ref, write)?
            } else if held {
                self.store.write_held_elsewhere(&session_ref, write)?
            } else {
                self.store.write(&session_ref, write)?
            };
            self.cancel_history_intake(&session_ref);
            match waits {
                Some(waits) if !elsewhere => waits.end_wait(),
                // The name is held before the wait's own writes are over.
                Some(_waits) => self.deleted_elsewhere(&session_ref),
                None => {}
            }
            if agent.is_some() {
                self.stream_discard_wake.notify_one();
            }
            self.wake.notify_one();
        }
        let held = self.store.cuts.gate.closed(&session_ref);
        if held || self.expiry(&session_ref, &session).is_some() {
            let lineage = session.lineage.clone();
            let erased = if held {
                Box::pin(self.erase_held_copy(&session_ref, &mut guard))
                    .await
                    .map(drop)
            } else {
                self.expire(&session_ref, session, &mut guard).await
            };
            if let Err(error) = erased {
                tracing::warn!(target: "runner", %error, session = %session_ref, "released session cleanup will retry");
            }
            // The tombstone commits the wire-visible removal. External cleanup is
            // still owed if the host could not erase its own copy on this attempt.
            if self
                .store
                .snapshot(&session_ref, |tx| tx.cleanup_started(&lineage))?
            {
                return Ok(answer(ReleaseState::Deleted));
            }
        }
        #[cfg(feature = "runner-crash-hooks")]
        super::crash_hook::release_pending();
        Ok(answer(ReleaseState::Pending))
    }

    /// An admitted but unhanded run is queued. A handed prompt counts as
    /// active even before its first host observation changed the run record.
    fn release_busy(
        &self,
        session_ref: &str,
        lineage: &str,
    ) -> Result<Option<RunActiveState>, Refusal> {
        let runs = self
            .store
            .snapshot(session_ref, |tx| tx.live_runs_on::<read::RunMeta>(lineage))?;
        for run in runs.iter().rev() {
            if run.pause_wait().is_some() || self.run_wait(session_ref, &run.run_id).0 {
                return Ok(Some(RunActiveState::Paused));
            }
            if run.state == "active"
                || self
                    .store
                    .snapshot(session_ref, |tx| tx.send::<SendRecord>(&run.send_id))?
                    .is_some_and(|send| self.handed(&send))
            {
                return Ok(Some(RunActiveState::Active));
            }
        }
        if !runs.is_empty() {
            return Ok(Some(RunActiveState::Queued));
        }
        // A selected steer can still be waiting after its previous run ends.
        // The outstanding-send query also keeps final receipts for reconciliation.
        let sends = self
            .store
            .snapshot(session_ref, |tx| tx.live_sends_on::<SendRecord>(lineage))?;
        Ok(sends
            .iter()
            .any(|send| {
                send.not_delivered.is_none()
                    && send
                        .delivered
                        .as_ref()
                        .is_none_or(|delivery| delivery.r#as == delivered_as::PENDING)
            })
            .then_some(RunActiveState::Queued))
    }

    pub(super) async fn retire_live(
        &self,
        session_ref: &str,
        session: &mut SessionRecord,
        expired_at: u64,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<(), Error> {
        let calls = self
            .store
            .snapshot(session_ref, |tx| tx.awaited_at_retirement(&self.ledger))?;
        if !calls.is_empty() {
            self.session_io(
                session_ref,
                guard,
                crate::head_tools::withdraw_retiring_calls(
                    self,
                    session,
                    &calls,
                    crate::native_tools::Stop::Other,
                ),
            )
            .await?;
        }
        self.retire_with_calls(session_ref, session, expired_at, &calls, false)
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn retire(
        &self,
        session_ref: &str,
        session: &mut SessionRecord,
        expired_at: u64,
    ) -> Result<(), Error> {
        self.retire_with_calls(session_ref, session, expired_at, &[], false)?;
        while !self.write_cleanup(session_ref, false, |tx| tx.erase_content_step())? {}
        Ok(())
    }

    /// Journal the removal, then commit the tombstone, late-result fence and cleanup
    /// receipts together. The lifetime is retired before bounded content erasure begins.
    pub fn retire_with_calls(
        &self,
        session_ref: &str,
        session: &mut SessionRecord,
        expired_at: u64,
        calls: &[AwaitedCall],
        closed: bool,
    ) -> Result<(), Error> {
        let reason = if closed
            || session.released.is_some()
            || session.ended_reason.as_deref() == Some("deleted")
        {
            "deleted"
        } else {
            "expired"
        };
        let journal_reason = match (session.has_session_retention(), reason) {
            (true, "deleted") => POLICY_RELEASE_REASON,
            (true, _) => POLICY_EXPIRY_REASON,
            (false, _) => reason,
        };
        let now = self.now();
        let harness_release = !closed
            && session.released.is_some()
            && self.is_releasable_harness_source(session_ref)?;
        self.dispatched_calls.forget(session_ref);
        self.forget_cache_facts(session_ref);
        // A restored copy with the lifetime still in it replays the journaled removal.
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let remove = |retirement: Option<&crate::routing::account_release::Retirement>| {
            self.store.remove(
                session_ref,
                crate::removals::RUNNER_SESSION,
                removal_ids(session_ref, &session.lineage, expired_at, journal_reason),
                move |tx| {
                    if tx.cleanup_started(&session.lineage)? {
                        return Ok(0);
                    }
                    let conn = tx.tx;
                    let mut releases = 0;
                    let mut retire = || {
                        tx.retire_late_results(calls, now)?;
                        releases = retire_lifetime(
                            tx,
                            session,
                            expired_at,
                            reason,
                            now,
                            retirement,
                            harness_release,
                        )?;
                        Ok(())
                    };
                    if closed {
                        crate::agent_data::cuts::retiring_held(conn, session_ref, retire)
                    } else if harness_release {
                        super::harness_move::retiring_source(conn, session_ref, retire)
                    } else {
                        retire()
                    }?;
                    Ok(releases)
                },
            )
        };
        if let Some(relay) = relay {
            relay.commit_account_retirement(session_ref, remove)?;
        } else {
            remove(None)?;
        }
        crate::routing::Relay::session_retired(&self.store, session_ref);
        Ok(())
    }

    pub(super) async fn retirement_reader_ready(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<bool, Error> {
        let Some(id) = recorded_host_id(session) else {
            return Ok(true);
        };
        if self.names_nothing_here(session) {
            return Ok(true);
        }
        self.session_io(
            session_ref,
            guard,
            self.host_for(session)?
                .retirement_reader_ready(self, session_ref, &session.key, &id),
        )
        .await?
    }

    /// Whether the chat's host has nothing of it, because its record came with the backup of
    /// another computer ([`super::host::Host::names_nothing_here`]).
    fn names_nothing_here(&self, session: &SessionRecord) -> bool {
        self.hosts
            .get(&session.harness)
            .is_some_and(|host| host.names_nothing_here(session))
    }

    /// Whether the person switched the chat's harness off, so that nothing here can stop it,
    /// read it or delete its copy of the chat.
    fn harness_is_off(&self, session: &SessionRecord) -> bool {
        !self.hosts.contains_key(&session.harness)
    }

    /// Whether everything of a retired chat is erased that can be now. The copy of a harness
    /// that is switched off goes once it is switched on again.
    pub(crate) fn erased_as_far_as_possible(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<bool, Error> {
        if !self.harness_is_off(session) {
            return self.cleanup_complete(session_ref, &session.lineage);
        }
        self.store.read(session_ref, |tx| {
            let [compaction, shim, _] = tx.cleanup_pending(&session.lineage)?;
            Ok(tx.cleanup_started(&session.lineage)?
                && !tx.content_erase_pending()?
                && !compaction
                && !shim)
        })
    }

    pub fn cleanup_complete(&self, session_ref: &str, lineage: &str) -> Result<bool, Error> {
        self.store.read(session_ref, |tx| {
            Ok(tx.cleanup_started(lineage)?
                && !tx.content_erase_pending()?
                && tx.cleanup_pending(lineage)? == [false; 3])
        })
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub(super) async fn finish_cleanup(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<(), Error> {
        self.finish_cleanup_with(session_ref, session, guard, false)
            .await
    }

    /// Delete a closed copy whose chat is over, as nobody but this module noticed. The discard
    /// worker runs this only after the agent registry confirmed deletion twice, or for a chat
    /// without an agent, after Engram said that the chat is this computer's.
    pub(crate) async fn erase_closed_move(&self, session_ref: &str) -> Result<bool, Error> {
        let _gate = self.send_gate(session_ref).await;
        let mut guard = Some(self.lock(session_ref).await);
        if !self.store.cuts.gate.closed(session_ref) || !self.store.cuts.db.with_read(|conn| {
            conn.query_row("SELECT EXISTS(SELECT 1 FROM harness_runner_stream_discard WHERE session_ref=?1 AND (confirmed=1 OR agent_id=''))",
                [session_ref], |row| row.get::<_, bool>(0))
        })? {
            return Ok(true);
        }
        if self
            .session(session_ref)
            .map_err(|why| why.message)?
            .is_none()
        {
            return Err("the retired move has no runner record".into());
        }
        self.erase_held_copy(session_ref, &mut guard).await
    }

    pub(super) fn write_cleanup<T>(
        &self,
        key: &str,
        closed: bool,
        write: impl FnOnce(&store::Tx<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, Error> {
        if closed {
            Ok(self.store.cuts.db.with_conn_fenced(|tx| {
                if !crate::agent_data::cuts::is_held(tx, key)? {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                write(&self.store.reading(tx, key))
            })?)
        } else if self.store.cuts.gate.check(key).is_err()
            && self.is_releasable_harness_source(key)?
        {
            self.store.write_harness_release(key, |tx| write(tx))
        } else {
            self.store.write(key, |tx| write(tx))
        }
    }

    /// Erase the content of the retired `session`, and then its saved tool outputs.
    pub(super) async fn finish_content_erase(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        closed: bool,
    ) -> Result<(), Error> {
        if self
            .store
            .snapshot(session_ref, |tx| tx.content_erase_pending())?
        {
            while !self.write_cleanup(session_ref, closed, |tx| tx.erase_content_step())? {
                tokio::task::yield_now().await;
            }
            if let Some(outputs) = self.saved_outputs.get() {
                let bind = session.session_bind().identity;
                outputs.forget(&bind.harness, &bind.session).await;
            }
        }
        Ok(())
    }

    pub(super) async fn finish_cleanup_with(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        guard: &mut Option<super::session_lock::SessionGuard>,
        closed: bool,
    ) -> Result<(), Error> {
        self.cleanup_current(session_ref, session)?;
        let pending = self
            .store
            .snapshot(session_ref, |tx| tx.cleanup_pending(&session.lineage))?;
        let exempt = !closed && session.exempts_host_from_retirement();
        // Stop native writers before removing external copies. A failed stop leaves
        // those cleanup receipts pending; the watcher will try again.
        let elsewhere = self.names_nothing_here(session);
        let off = !elsewhere && self.harness_is_off(session);
        if pending[2] && !exempt && !elsewhere && !off {
            if let Some(host) = &session.host {
                self.session_io(
                    session_ref,
                    guard,
                    self.host_for(session)?.stop(&session.key, &host.id),
                )
                .await??;
                self.cleanup_current(session_ref, session)?;
            }
        }
        if pending[0] && self.erase_compaction(session_ref, session.history_version) {
            self.write_cleanup(session_ref, closed, |tx| {
                tx.cleanup_done(&session.lineage, "compaction")
            })?;
        }
        if pending[1] {
            let erased = self
                .store
                .erase_shim(session.host.as_ref().map(|host| host.native_id.0.as_str()));
            if erased.is_ok() {
                self.write_cleanup(session_ref, closed, |tx| {
                    tx.cleanup_done(&session.lineage, "shim")
                })?;
            } else if let Err(error) = erased {
                tracing::warn!(target: "runner", %error, "shim journal erasure will retry");
            }
        }
        if off && !exempt {
            // The backup's copy doesn't wait for a harness that may never be switched on again.
            self.stream_discard_wake.notify_one();
            return Ok(());
        }
        if pending[2] {
            // Keep the native history of an agent's long-lived head only while its
            // keep-forever policy comes from the runner.
            if exempt {
                self.store
                    .write(session_ref, |tx| tx.cleanup_done(&session.lineage, "host"))?;
                self.publish_billing(None)?;
                return Ok(());
            }
            // The session can no longer write: a private server has exited, and a shared
            // one no longer takes its prompts. Publish its final state before asking
            // whether Astrocyte committed a read covering that publication.
            let permitted = if elsewhere {
                true
            } else if closed
                || session.has_session_retention()
                || (session.released.is_some() && self.is_releasable_harness_source(session_ref)?)
            {
                self.retirement_reader_ready(session_ref, session, guard)
                    .await?
            } else {
                self.session_io(
                    session_ref,
                    guard,
                    self.billing_permits_delete(session_ref, session),
                )
                .await??
            };
            self.cleanup_current(session_ref, session)?;
            if !permitted {
                return Ok(());
            }
            if !self.erase_pi_forks(session_ref, closed)? {
                return Ok(());
            }
            let deleted = match recorded_host_id(session).as_ref() {
                Some(_) if elsewhere => true,
                Some(id) => {
                    self.session_io(
                        session_ref,
                        guard,
                        self.host_for(session)?
                            .delete_recorded(&session.key, id, &session.launch),
                    )
                    .await?
                }
                None => true,
            };
            if deleted {
                self.cleanup_current(session_ref, session)?;
                self.write_cleanup(session_ref, closed, |tx| {
                    tx.tombstone_deleted(&session.lineage)?;
                    tx.cleanup_done(&session.lineage, "host")
                })?;
                self.publish_billing(None)?;
                // The chat is gone from this computer, so its stream can go too.
                self.stream_discard_wake.notify_one();
            }
        }
        Ok(())
    }

    /// Only mark the expired lifetime whose host was called as cleaned up.
    /// A new admission while external work was in flight must keep its own content.
    fn cleanup_current(&self, session_ref: &str, expired: &SessionRecord) -> Result<(), Error> {
        if self
            .store
            .read(session_ref, |tx| tx.session::<SessionRecord>())?
            .is_some_and(|current| {
                current.lineage == expired.lineage && current.expired_at.is_some()
            })
        {
            Ok(())
        } else {
            Err(Box::new(super::io_phase::Stale))
        }
    }
}

/// Apply one `restore-from-backup` removal while the module has the store lease and
/// before any host, reader or recovery task can see the restored session.
pub fn remove_restored_session(
    db: &cortexkit_store::SqliteStore,
    reference: &str,
    lineage: &str,
    now: u64,
) -> Result<(), Error> {
    let eligible = db.with_read(|conn| {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_session WHERE session_ref=?1
             AND json_extract(record, '$.lineage')=?2
             AND json_extract(record, '$.retention_policy.source')='starter'
             AND json_type(record, '$.retention_policy.policy.backup')='false'
             AND json_extract(record, '$.expired_at') IS NULL)",
            [reference, lineage],
            |row| row.get::<_, bool>(0),
        )
    })?;
    if eligible {
        db.remove(
            crate::removals::BACKUP_RESTORE_SESSION,
            removal_ids(reference, lineage, now, "deleted"),
            |tx, removal| replay_backup_removal(tx, &removal.ids, removal.at_ms),
        )?;
        resume_content_erasure(db)?;
    }
    Ok(())
}

fn recorded_host_id(session: &SessionRecord) -> Option<thalamus_harness::contract::SessionId> {
    session
        .host
        .as_ref()
        .map(|host| host.id.clone())
        .or_else(|| {
            session
                .launch
                .native_id
                .as_ref()
                .map(|native| thalamus_harness::contract::SessionId(native.0.clone()))
        })
}

/// What a retired lifetime's removals-journal record names, in this order: the
/// session, the lineage that was retired, when it expired (milliseconds) and why.
/// All four are needed to repeat the erase on an older copy of the store.
pub fn removal_ids(session_ref: &str, lineage: &str, expired_at: u64, reason: &str) -> Vec<String> {
    vec![
        session_ref.to_owned(),
        lineage.to_owned(),
        expired_at.to_string(),
        reason.to_owned(),
    ]
}

/// Tombstone a session, scrub the records retained after retirement, and enqueue
/// erasure of the session-owned tables before any external copy is deleted. `session`
/// is left as written, for the cleanup that follows.
///
/// The live expiry and deletion run this through `SqliteStore::remove`, which journals
/// the removal first. On this build, both replay and a restart finish pending erasure.
/// A rollback build can open a part-erased store and still refuses access to the
/// retired session, but only a build that knows the worklist finishes its erasure.
pub(crate) fn retire_lifetime(
    tx: &mut store::Tx<'_>,
    session: &mut SessionRecord,
    expired_at: u64,
    reason: &str,
    now: u64,
    retirement: Option<&crate::routing::account_release::Retirement>,
    chat_continues_under_another_session: bool,
) -> rusqlite::Result<usize> {
    let owes_discard = crate::agent_streams::ends_with_its_session(session)
        && !lives_elsewhere(tx.tx, tx.session_ref)?;
    // A tombstone written before cleanup receipts existed may already record that the
    // host's copy is gone.
    let host_deleted = tx.tombstone_host_deleted(&session.lineage)?;
    session.expired_at = Some(expired_at);
    session.ended_reason = Some(reason.into());
    identity::forget_session_content(session);
    tx.put_session(session, now)?;
    let mut sends: Vec<SendRecord> = tx.sends()?;
    // A chat can begin again after its deletion. What it sent before that was scrubbed then,
    // and is fenced.
    let ended = tx.tombstoned_lineages()?;
    for send in sends
        .iter_mut()
        .filter(|send| !ended.contains(&send.lineage))
    {
        identity::forget_send_content(send);
        tx.put_send(&send.send_id.clone(), send)?;
    }
    // Erasure removes the run that owns the hold. Decide before the tombstone while
    // the last step can still show that the provider began its reply.
    for run in tx.live_runs_on::<RunRecord>(&session.lineage)? {
        if let Some((owner, request_id)) = run.restart.as_ref().and_then(|pause| pause.open_card())
        {
            tx.owe_card_withdrawal(owner, request_id, run.scope.as_ref())?;
        }
        let Some(hold) = &run.budget_hold else {
            continue;
        };
        if !tx.last_step_stopped_after_reply(&session.lineage, &run.run_id)? {
            tx.owe_ended_budget_release(hold, run.scope.as_ref(), &run.run_id)?;
        }
    }
    let releases = crate::routing::account_release::retire_questions(
        tx.tx,
        tx.session_ref,
        &session.lineage,
        retirement,
    )?;
    // The tombstone comes after the scrubbed sends are written: once any session has
    // retired, triggers refuse every write to a tombstoned lineage's rows, sends
    // included, so a tombstone written first aborted every expiry after the first.
    tx.tombstone(&session.lineage, expired_at)?;
    tx.payer_retire()?;
    tx.erase_delivery_content(session.host.as_ref().map(|host| host.id.0.as_str()))?;
    tx.remove_unfinished_upload_headers()?;
    tx.remove_outstanding_routing_admissions()?;
    if let Some(host) = &session.host {
        tx.erase_held_inbox(&host.id.0)?;
    }
    tx.start_cleanup(
        &session.lineage,
        session.host.as_ref().map(|host| host.native_id.0.as_str()),
    )?;
    if host_deleted {
        tx.cleanup_done(&session.lineage, "host")?;
    }
    tx.start_content_erase()?;
    // The restored record of a chat that another computer has goes, and its name stays held.
    crate::agent_streams::bring_back::park(tx.tx, tx.session_ref)?;
    if owes_discard {
        // What this store knows isn't enough to say that the chat is here: it can be an older
        // copy, from before the chat went to another computer.
        if chat_continues_under_another_session && !session.release_kept_history {
            // Removing an old harness's stream doesn't delete the continuing chat.
            crate::agent_streams::discard::owe(tx.tx, tx.session_ref, false, now)?;
        } else {
            crate::agent_streams::discard::owe_chat(
                tx.tx,
                tx.session_ref,
                &session.incarnation(),
                now,
            )?;
        }
    }
    Ok(releases)
}

/// Whether the session went on on another computer, which now writes its stream.
fn lives_elsewhere(conn: &rusqlite::Connection, session_ref: &str) -> rusqlite::Result<bool> {
    if crate::agent_streams::bring_back::is_elsewhere(conn, session_ref)? {
        return Ok(true);
    }
    let moves: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='runner_move_freeze')",
        [],
        |row| row.get(0),
    )?;
    Ok(moves && crate::agent_data::cuts::is_closed(conn, session_ref)?)
}

/// Replay one journaled retirement onto `tx`'s database: the same [`retire_lifetime`]
/// the live path ran, against the session record this copy holds.
///
/// - A copy without the runner's tables, or without this session, holds nothing of it.
/// - A copy that already started cleanup has the tombstone and any remaining erase
///   work on disk; the open path drains the worklist without retiring it twice.
/// - A legacy record also retires an older lineage under the name, as legacy expiry
///   erased all its content. Policy records and backup removals match the exact lineage.
pub fn replay_removal(
    tx: &rusqlite::Transaction<'_>,
    ids: &[String],
    at_ms: u64,
) -> rusqlite::Result<()> {
    replay_removal_with_scope(tx, ids, at_ms, false)
}

pub fn replay_backup_removal(
    tx: &rusqlite::Transaction<'_>,
    ids: &[String],
    at_ms: u64,
) -> rusqlite::Result<()> {
    replay_removal_with_scope(tx, ids, at_ms, true)
}

fn replay_removal_with_scope(
    tx: &rusqlite::Transaction<'_>,
    ids: &[String],
    at_ms: u64,
    backup_restore: bool,
) -> rusqlite::Result<()> {
    let malformed = || {
        rusqlite::Error::ToSqlConversionFailure(
            format!("runner session removal ids {ids:?} are not [session_ref, lineage, expired_at, reason]").into(),
        )
    };
    let [session_ref, lineage, expired_at, reason] = ids else {
        return Err(malformed());
    };
    let expired_at: u64 = expired_at.parse().map_err(|_| malformed())?;
    let exists: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='harness_runner_session')",
        [],
        |r| r.get(0),
    )?;
    if !exists {
        return Ok(());
    }
    let mut handle = store::Tx::detached(tx, session_ref);
    let Some(mut session) = handle.session::<SessionRecord>()? else {
        return Ok(());
    };
    let exact = backup_restore
        || matches!(
            reason.as_str(),
            POLICY_RELEASE_REASON | POLICY_EXPIRY_REASON
        );
    // The copy can hold the same lifetime on an earlier line, from before a restore or a rewrite
    // moved it, or a lifetime that ended before it. Only a later one stays.
    if exact && !super::lineage::is_or_precedes(session_ref, &session, lineage) {
        return Ok(());
    }
    if handle.cleanup_started(&session.lineage)? {
        return Ok(());
    }
    let reason = match reason.as_str() {
        POLICY_RELEASE_REASON => "deleted",
        POLICY_EXPIRY_REASON => "expired",
        reason => reason,
    };
    let has_move_chain = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='runner_move_freeze')",
        [], |row| row.get::<_, bool>(0),
    )?;
    let closed = has_move_chain && crate::agent_data::cuts::is_closed(tx, session_ref)?;
    let harness_release =
        has_move_chain && reason == "deleted" && super::harness_move::is_left(tx, session_ref)?;
    let retire = || {
        store::retention::erase::prepare_replay(tx)?;
        if closed || harness_release {
            session.released = Some(Released::new(expired_at, expired_at));
        }
        retire_lifetime(
            &mut handle,
            &mut session,
            expired_at,
            reason,
            at_ms,
            None,
            harness_release,
        )?;
        if session.lineage != *lineage {
            handle.tombstone(lineage, expired_at)?;
        }
        Ok(())
    };
    if closed {
        crate::agent_data::cuts::retiring_held(tx, session_ref, retire)
    } else if harness_release {
        super::harness_move::retiring_source(tx, session_ref, retire)
    } else {
        // A journaled removal is newer than the backup's freeze. The restore sweep
        // comes later, so replay must be able to write through that freeze now.
        crate::agent_data::fences::lifted(tx, retire)
    }
}

/// One journal record per lifetime retired before the store kept a removals journal:
/// each tombstone, with the reason its session record gives when it is still that
/// lineage's record, `expired` otherwise.
pub fn backfill_removals(
    conn: &rusqlite::Connection,
) -> rusqlite::Result<Vec<(String, Vec<String>)>> {
    let exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='harness_runner_tombstone')",
        [],
        |r| r.get(0),
    )?;
    if !exists {
        return Ok(Vec::new());
    }
    let sessions: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='harness_runner_session')",
        [],
        |r| r.get(0),
    )?;
    let query = if sessions {
        "SELECT t.session_ref, t.lineage, t.expired_at,
                CASE WHEN json_extract(s.record,'$.lineage') = t.lineage
                     AND json_extract(s.record,'$.ended_reason') = 'deleted'
                     THEN 'deleted' ELSE 'expired' END
         FROM harness_runner_tombstone t
         LEFT JOIN harness_runner_session s ON s.session_ref = t.session_ref
         ORDER BY t.expired_at, t.session_ref, t.lineage"
    } else {
        "SELECT session_ref, lineage, expired_at, 'expired' FROM harness_runner_tombstone
         ORDER BY expired_at, session_ref, lineage"
    };
    let mut statement = conn.prepare(query)?;
    let rows = statement.query_map([], |r| {
        let session_ref: String = r.get(0)?;
        let lineage: String = r.get(1)?;
        let expired_at: i64 = r.get(2)?;
        let reason: String = r.get(3)?;
        Ok(removal_ids(
            &session_ref,
            &lineage,
            expired_at.max(0) as u64,
            &reason,
        ))
    })?;
    rows.map(|ids| ids.map(|ids| (crate::removals::RUNNER_SESSION.to_owned(), ids)))
        .collect()
}
