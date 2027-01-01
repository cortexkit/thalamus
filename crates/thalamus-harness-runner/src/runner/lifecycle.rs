//! Private-host parking and the idle-run watchdog. Neither timer runs on a model step.
use super::idle_processes::IdleStop;
use super::pi_attach::{Model, OpenRequest, PiAttachment};
use super::record_patch::RecordPatch;
use super::*;
use std::collections::BTreeSet;
use std::{future::Future, pin::Pin};

const IDLE_MS: u64 = 60_000;
const RUN_IDLE_MS: u64 = 300_000;
/// How long the reads of a chat don't repeat a launch that was refused for good.
const REFUSED_LAUNCH_REST_MS: u64 = 60_000;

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
    /// When a launch of the session's host was last refused for good.
    launch_refused_at: Option<u64>,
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

/// How long the start of a move waits for a chat's lock. Whoever has it for longer is at work
/// on the chat, and the caller of the move should hear that soon.
const MOVE_LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// Why a session's process is stopped while the session goes on.
#[derive(Clone, Copy)]
enum Parking<'a> {
    /// It stood idle for long enough.
    Idle,
    /// Its room is needed for another one. Names the process, so that a later one isn't stopped.
    Generation(&'a str),
    /// The session is about to be moved, however short it has been idle.
    BeforeMove,
    /// Its program is about to be removed, however short it has been idle. Names the process,
    /// so that a later one isn't stopped.
    ForRemoval(&'a str),
}

/// The refusal of an operation whose chat's program couldn't be started again now, for the
/// host's own `reason`. A withdrawn model list is named as on every other host, so that an app
/// can say what the chat waits for.
fn not_resumed(reason: &str) -> Refusal {
    super::catalog_trust::TrustRefusal::from_reason(reason).map_or_else(
        || {
            Refusal::new(
                cortexkit_role_llm_runner::errors::TRANSIENT,
                "parked host could not be resumed",
                Some(json!({"host_error": reason})),
            )
        },
        super::catalog_trust::TrustRefusal::refusal,
    )
}

impl Runner {
    #[cfg(any(unix, windows))]
    pub fn private_host_launches(
        &self,
        harness: &str,
    ) -> Result<std::collections::BTreeMap<String, super::host::Launch>, Error> {
        let mut launches = std::collections::BTreeMap::new();
        for reference in self.store.session_refs()? {
            if let Some(record) = self
                .store
                .snapshot(&reference, |tx| tx.session::<SessionRecord>())?
            {
                if record.harness == harness && record.launch.private_host_paths.is_some() {
                    launches.insert(record.key, record.launch);
                }
            }
        }
        Ok(launches)
    }

    /// An already running private process may survive a restart only if the
    /// current lineage still has a turn or a message to finish on it.
    #[cfg(any(unix, windows))]
    pub fn private_host_has_work(
        &self,
        reference: &str,
        key: &str,
        generation: &str,
    ) -> Result<bool, Error> {
        self.store.snapshot(reference, |tx| {
            let Some(record) = tx.session::<SessionRecord>()? else {
                return Ok(false);
            };
            if record.key != key
                || record.parked
                || record.ended_reason.is_some()
                || record.expired_at.is_some()
                || !record
                    .host
                    .as_ref()
                    .is_some_and(|host| host.host.id.0 == generation)
            {
                return Ok(false);
            }
            let runs: Vec<super::read::RunMeta> = tx.run_summaries()?;
            Ok(runs
                .iter()
                .any(|run| matches!(run.state.as_str(), "active" | "paused"))
                || tx.has_unsettled_sends()?)
        })
    }

    #[cfg(any(unix, windows))]
    pub fn pi_took_nothing(&self, reference: &str) -> Result<bool, Error> {
        self.store.snapshot(reference, |tx| {
            let Some(record) = tx.session::<SessionRecord>()? else {
                return Ok(false);
            };
            if record.launch.private_host_paths.is_none()
                || tx.line_holds_entries(&record.lineage)?
            {
                return Ok(false);
            }
            let (_, state) = tx.transport()?;
            Ok(state["last_step"].is_null()
                && tx.step_refusal()?.is_none()
                && !tx.holds_pi_step_answer()?)
        })
    }

    #[cfg(any(unix, windows, test))]
    pub fn seed_pi_session_files(&self, host: &impl PiAttachment) -> Result<usize, Error> {
        let sessions = self.store.pi_session_files()?;
        let rows = sessions.len();
        for (key, file) in sessions {
            host.associate_session_file(&key, file);
        }
        Ok(rows)
    }

    /// Snapshot the session record and newest indexed host entry before host I/O.
    /// Recheck the session identity, journal locator and intake position before applying
    /// the tail read.
    pub async fn recover_pi_handoffs(
        &self,
        host: &Arc<impl PiAttachment>,
        reference: &str,
    ) -> Result<(), String> {
        let snapshot = || {
            self.store
                .snapshot(reference, |tx| {
                    let Some(record) = tx.session::<super::SessionRecord>()? else {
                        return Ok(None);
                    };
                    let after = tx.newest_host_mid(&record.lineage)?;
                    Ok(Some((record, after)))
                })
                .map_err(|error| error.to_string())
        };
        let Some((record, after)) = snapshot()? else {
            return Ok(());
        };
        let Some(super::store::harness_content::ContentLocator::Pi { file, session }) =
            record.content.clone()
        else {
            return Err("the Pi session has no journal locator".into());
        };
        host.recover_handed(
            &record.key,
            &thalamus_harness::contract::SessionId(session),
            file,
            after.clone(),
            |ids| {
                self.first_on_line(reference, ids)
                    .map(|shared| shared.map(|(mid, _)| mid))
                    .map_err(str::to_owned)
            },
            || {
                let unchanged = snapshot()?.is_some_and(|(current, now)| {
                    current.incarnation == record.incarnation
                        && current.key == record.key
                        && current.session == record.session
                        && current.lineage == record.lineage
                        && current.history_version == record.history_version
                        && current.content == record.content
                        && now == after
                });
                unchanged.then_some(()).ok_or_else(|| {
                    "the session changed while its Pi journal tail was read".to_owned()
                })
            },
        )
        .await
    }

    /// Apply a head's installation plan before attaching its external host. The
    /// session gate spans selection and fetch, so concurrent opens cannot refetch.
    pub async fn open_pi_head(
        &self,
        host: &Arc<impl PiAttachment>,
        source: &dyn plan::HeadPlanSource,
        request: &OpenRequest,
    ) -> Result<(String, Value), Refusal> {
        if !self.hosts.contains_key(crate::runner::host::PI) {
            return Err(Refusal::invalid("harness"));
        }
        let native_model = &request.model;
        let canonical;
        let request = if super::pi_model::fleet_provider(&native_model.model.provider)
            != native_model.model.provider
        {
            canonical = OpenRequest {
                model: Model {
                    model: super::pi_model::fleet_model(native_model.model.clone()),
                    ..native_model.clone()
                },
                ..request.clone()
            };
            &canonical
        } else {
            request
        };
        let reference =
            cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
                runner: crate::MODULE_ID,
                harness: crate::runner::host::PI,
                session: &request.session_id,
            });
        let _gate = self.send_gate(&reference).await;
        // Other operations read and write this session's record under its lock, so an
        // attach that read and wrote it without the lock could lose their write, or have
        // its own lost to theirs.
        let mut guard = Some(self.lock(&reference).await);
        // A released chat its owner adopts again starts as a new one, read from its journal.
        let existing = match self.session(&reference)? {
            Some(record)
                if record.expired_at.is_some()
                    && host.adopting_again(&reference)
                    && self.cleanup_complete(&reference, &record.lineage)? =>
            {
                None
            }
            existing => existing,
        };
        let record = match existing {
            Some(record) => {
                if !record.head
                    || record.project_root != request.cwd
                    || record.expired_at.is_some()
                    || record.ended_reason.is_some()
                {
                    return Err(Refusal::invalid("session_id"));
                }
                use super::store::harness_content::ContentLocator::Pi;
                let Some(Pi { file, session }) = &record.content else {
                    return Err(Refusal::invalid("session_file"));
                };
                let requested = std::path::Path::new(&request.session_file);
                if session != &request.session_id
                    || !requested.is_absolute()
                    || (file != requested
                        && !std::fs::canonicalize(file).is_ok_and(|recorded| {
                            std::fs::canonicalize(requested).is_ok_and(|named| named == recorded)
                        }))
                {
                    return Err(Refusal::invalid("session_file"));
                }
                if let Some(token) = &request.launch {
                    host.check_bind(token, &record.key).map_err(|code| {
                        Refusal::new(
                            code,
                            "another Pi is bound to the session",
                            Some(json!({"field":"session_id"})),
                        )
                    })?;
                }
                let mut attached = record.clone();
                // Pi may have restarted on another model since the session froze one.
                self.record_pi_model(&mut attached, &request.model);
                self.seed_pi_selection(&mut attached, &request.model);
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
                    // A plan's `cache` is taken while Pi declares `cache_policy`, and
                    // refused by name otherwise, as on a send.
                    let spec = plan::PlanSpec::decode_with(
                        &selected.plan,
                        self.implements_compaction_for("pi"),
                        &super::declared_host_groups(crate::runner::host::PI),
                        self.cache_declared(crate::runner::host::PI),
                    )?;
                    // Check the scoped plan's `yields` grants before fetching or storing
                    // the plan.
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
                    let bind = crate::native_tools::SessionBind::new(
                        crate::runner::host::PI,
                        &request.session_id,
                    );
                    let admitted =
                        plan::fetch(&spec, &provider, &bind.identity, &selected.scope).await?;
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
                let serving_model =
                    super::head_selection::named(&Value::Object(selected.plan.clone()))
                        .unwrap_or_else(|| {
                            (
                                request.model.model.provider.clone(),
                                request.model.model.id.clone(),
                            )
                        });
                let mut frozen = Map::new();
                frozen.insert("plan".into(), Value::Object(selected.plan));
                frozen.insert(
                    super::session_change::HOST_TOOLS.into(),
                    json!(admitted.tool_definitions),
                );
                crate::native_tools::tool_routes::freeze(&mut frozen, &admitted.routes);
                let tools_digest = admitted.tools_digest.clone();
                // Core records the attach's model and repeats it on every send.
                frozen.insert("model".into(), request.recorded_model());
                super::cache_policy::accept(&mut frozen, spec.cache.as_ref());
                super::rich_ui::freeze(&mut frozen, admitted.rich_ui.as_ref());
                super::rich_ui::freeze_answers(
                    &mut frozen,
                    &admitted.rich_ui_answers,
                    Some(&spec.identity),
                    admitted.baseline.applied_generation,
                );
                // Pi installs the plan's tools itself, so the module runs each on the
                // provider whose catalog answered it.
                let registrations =
                    super::send::in_place_registrations(&admitted.tools, &admitted.selections);
                let mut baseline = admitted.baseline;
                baseline.rungs = Some(super::session_change::supported_rungs(host::PI));
                let record = SessionRecord {
                    content: pi_journal(request),
                    harness: "pi".into(),
                    project_root: request.cwd.clone(),
                    live_folder: None,
                    session: request.session_id.clone(),
                    lineage,
                    lineage_no,
                    history_version: self.history_floor(&reference),
                    hold: None,
                    head_scope: false,
                    billing_owner: None,
                    billing_owner_changed: false,
                    owner: Owner {
                        principal: Principal::Reserved {
                            module_id: crate::MODULE_ID.into(),
                        },
                        scope_owner: Some(selected.scope.owner.clone()),
                    },
                    key,
                    launch_commit: Default::default(),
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
                        private_host_paths: None,
                        open_surface: None,
                        server: None,
                        owner_session: None,
                        owner_principal: None,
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
                    registrations,
                    registrations_generation: Some(baseline.applied_generation),
                    plan_identity: Some(spec.identity),
                    senders: senders.into(),
                    readers: spec.readers.clone(),
                    turn_end_word: spec.turn_end_word.clone(),
                    reply_method: spec.reply_method,
                    answer_check: spec.answer_check,
                    baseline,
                    admission_send_id: String::new(),
                    frozen: frozen.into(),
                    retention: None,
                    retention_policy: None,
                    released: None,
                    release_kept_history: false,
                    last_activity: self.now(),
                    launches: 1,
                    expired_at: None,
                    compaction: spec.compaction,
                    serving_facts: self.cached_serving_facts(&serving_model.0, &serving_model.1),
                    lineage_generation: self.store.lineage_floor(),
                    host_model: Some(request.model.model.clone()),
                    head_selection: pi_selection(&request.model, self.now()),
                    render_tags: false,
                    awaiting_adopt: true,
                    history_intake_open: false,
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
                    user_grants: spec.user_grants.clone(),
                    imported_calls: Vec::new(),
                    excluded_message_ids: Default::default(),
                    stopped_message_ids: Default::default(),
                    // Set by the store when it writes a new record (`Tx::put_session`).
                    serves_server_fallback: false,
                    changed_messages: false,
                    signs_after: None,
                    own_signs: false,
                };
                // Publish the key/file association before a new session row can
                // be seen by a concurrent admission. A failed insert publishes no session.
                if let Some(super::store::harness_content::ContentLocator::Pi { file, .. }) =
                    &record.content
                {
                    host.associate_session_file(&record.key, file.clone());
                }
                self.store.write(&reference, |tx| {
                    tx.activate_setup_lifetime(&record.lineage)?;
                    tx.put_session(&record, self.now())?;
                    tx.save_tool_catalogs(
                        self.discovers_tools_on(&record.harness),
                        record.baseline.applied_generation,
                        record.baseline.applied_generation,
                        &admitted.tool_catalogs,
                        self.now(),
                    )?;
                    tx.put_output_ref_catalog(
                        record.plan_identity.as_deref().unwrap_or_default(),
                        &admitted.reference_slots,
                    )?;
                    tx.reset_user_commands(spec.interactive)?;
                    tx.event(json!({"event":"host_started", "lineage_id":record.lineage}));
                    Ok(())
                })?;
                self.publish_billing_change(None, &record).await?;
                record
            }
        };
        if let Some(super::store::harness_content::ContentLocator::Pi { file, .. }) =
            &record.content
        {
            host.associate_session_file(&record.key, file.clone());
        }
        drop(guard);
        let native = thalamus_harness::contract::SessionId(request.session_id.clone());
        // The host checks limits and replays forks using Pi's own provider name.
        host.attach(&record.key, &reference, native, native_model.clone())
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
    fn seed_pi_selection(&self, record: &mut SessionRecord, model: &Model) {
        if record.head_selection.current.is_none() {
            record.head_selection = pi_selection(model, self.now());
        }
        // A reattach keeps the existing selection, including its timestamp, even if an
        // earlier build recorded Pi's native provider instead of the fleet name.
        if let Some(choice) = &mut record.head_selection.current {
            super::pi_model::normalize_provider(&mut choice.provider);
        }
        if let Some(asked) = &mut record.head_selection.asked {
            super::pi_model::normalize_provider(&mut asked.provider);
        }
    }

    fn record_pi_model(&self, record: &mut SessionRecord, model: &Model) {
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
            return None;
        }
        let since = *activity.idle_since.get_or_insert(now);
        let stall_ms = now.saturating_sub(since.max(activity.event_at).max(session.last_activity));
        (stall_ms >= self.lifecycle.run_idle_ms).then_some(stall_ms)
    }

    fn launch_refused_lately(&self, reference: &str) -> bool {
        let sessions = &self.lifecycle.sessions;
        let refused = sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(reference)
            .and_then(|activity| activity.launch_refused_at);
        refused.is_some_and(|at| self.now().saturating_sub(at) < REFUSED_LAUNCH_REST_MS)
    }

    pub(super) fn forget_host_activity(&self, reference: &str) {
        self.lifecycle
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(reference);
    }

    /// Acquire the mutation lock so first-need crash reconciliation uses the same
    /// guarded I/O path as watcher and native-history awakening.
    pub async fn awaken(&self, reference: &str) -> Result<Option<SessionRecord>, Refusal> {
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
        if super::recovery_reads::local_only() {
            return self.readable_snapshot(reference);
        }
        let Some(mut session) = self.readable_snapshot(reference)? else {
            return Ok(None);
        };
        let stored = session.parked && !session.parked_recovery && !session.restore_recovery;
        if stored && self.host_resumes_with_a_process(&session.harness) {
            return Ok(Some(session));
        }
        // An open chat is read every second. The stored messages answer without the host, and
        // the next message to the chat tries the launch at once.
        if session.parked
            && session.relaunch_failure.is_some()
            && self.launch_refused_lately(reference)
        {
            return Ok(Some(session));
        }
        if session.parked
            && session.ended_reason.is_none()
            && !(session.has_session_retention() && self.expiry(reference, &session).is_some())
        {
            let _move_activity =
                self.move_activity(reference, crate::agent_data::freeze::Work::Write)?;
            let previous = session.clone();
            self.host_uncaptured(reference)?;
            drop(guard.take());
            let resumed = self.relaunch(reference, &mut session).await;
            *guard = Some(self.lock(reference).await);
            let Some(mut current) = self.readable_snapshot(reference)? else {
                return Ok(None);
            };
            if !current.parked || current.ended_reason.is_some() {
                self.finish_parked_recovery(reference, &mut current)?;
                self.finish_restore_recovery(reference, &mut current, guard)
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
                return Err(not_resumed(&failure.reason));
            }
            session.relaunch_failure = None;
            session.parked = false;
            // A read is not activity for the session's expiry (llm-runner §9.1): its
            // `last_activity` stays, so reads that wake a parked host can't keep it from
            // expiring. The host's own idle clock, which decides when it parks again,
            // restarts below ([`Self::host_activity`]).
            session = self
                .write_patch(
                    reference,
                    &RecordPatch::between(&previous, &session),
                    |_, _| Ok(()),
                )?
                .ok_or_else(|| Refusal::transient("session vanished while its host resumed"))?
                .0;
            self.publish_billing_change(Some(billing::declared_part(&previous)), &session)
                .await?;
        }
        self.finish_parked_recovery(reference, &mut session)?;
        self.finish_restore_recovery(reference, &mut session, guard)
            .await?;
        self.host_activity(reference);
        Ok(Some(session))
    }

    /// Boxed in a frame of its own, like [`Runner::observe_locked`].
    pub(super) fn awaken_guarded<'a>(
        &'a self,
        reference: &'a str,
        guard: &'a mut Option<super::session_lock::SessionGuard>,
    ) -> Pin<Box<dyn Future<Output = Result<Option<SessionRecord>, Refusal>> + Send + 'a>> {
        Box::pin(self.awaken_locked(reference, guard))
    }

    async fn awaken_locked(
        &self,
        reference: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<Option<SessionRecord>, Refusal> {
        self.host_waiting(reference, None)?;
        let Some(mut session) = self.session(reference)? else {
            return Ok(None);
        };
        if session.parked
            && session.ended_reason.is_none()
            && session.expired_at.is_none()
            && self.expiry(reference, &session).is_none()
        {
            let _move_activity =
                self.move_activity(reference, crate::agent_data::freeze::Work::Write)?;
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
                self.host_waiting(reference, Some("host_start_failed"))?;
                return Err(not_resumed(&failure.reason));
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
            self.publish_billing_change(Some(billing::declared_part(&read)), &session)
                .await?;
        }
        self.finish_parked_recovery(reference, &mut session)?;
        self.finish_restore_recovery(reference, &mut session, guard)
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
    /// later. A send the lost host never took, whose run hasn't started, stays queued
    /// for the session's next host instead. A parked session woken for a send or a read
    /// has no run open.
    pub fn relaunch_failed(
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
        self.lifecycle
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(reference.to_owned())
            .or_default()
            .launch_refused_at = Some(now);
        let written = self.write_patch(reference, &RecordPatch::between(&read, session), |tx, _| {
            if let Some(cut_off) = cut_off {
                // A send whose words provably never reached a host (no ledger receipt, or
                // one the ledger still holds, never handed over) and whose own run, if it
                // has one, hasn't started stays queued with its prompt and run: llm-runner
                // keeps such a send while its session is parked and runs it once the
                // session can run again. Only what the lost host had taken is cut off.
                let sends: Vec<SendRecord> = tx.sends()?;
                let runs: Vec<RunRecord> = tx.runs()?;
                let by_id: std::collections::HashMap<&str, &RunRecord> =
                    runs.iter().map(|run| (run.run_id.as_str(), run)).collect();
                let mut queued = std::collections::BTreeSet::new();
                for send in &sends {
                    let unhanded = match tx.delivery_receipt(&send.delivery_id)? {
                        None => send.prompt.is_some(),
                        Some(receipt) => {
                            receipt.state == thalamus_harness::ledger::ReceiptState::Accepted
                        }
                    };
                    let not_started = by_id
                        .get(send.run_id.as_str())
                        .map_or(send.ordered.is_some(), |run| {
                            run.send_id == send.send_id && run.state == "pending"
                        });
                    if unhanded && not_started && send.delivered.is_none() {
                        queued.insert(send.send_id.clone());
                    }
                }
                for mut run in runs.into_iter().filter(|run| !run.terminal()) {
                    if run.is_spend_paused() || run.is_plan_paused() {
                        continue;
                    }
                    if run.state == "pending" && queued.contains(&run.send_id) {
                        continue;
                    }
                    run.state = "interrupted".into();
                    run.reason = Some(cut_off.into());
                    run.ended_at = Some(now);
                    tx.event(json!({"event":"run_ended", "run_id":run.run_id, "state":run.state, "reason":run.reason}));
                    tx.put_run(&run.run_id.clone(), &run)?;
                }
                for mut send in sends {
                    if queued.contains(&send.send_id) {
                        continue;
                    }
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

    pub(super) fn finish_parked_recovery(
        &self,
        reference: &str,
        session: &mut SessionRecord,
    ) -> Result<(), Error> {
        if session.parked_recovery && !session.parked && session.ended_reason.is_none() {
            *session = self
                .store
                .write(reference, |tx| tx.clear_parked_recovery())?
                .ok_or("session vanished during crash reconciliation")?;
        }
        Ok(())
    }

    /// A live Pi fork needs the head's host even when the head has no unsettled runs.
    /// Otherwise, only durable window and run metadata can authorize skipping a relaunch.
    ///
    /// A pending restore repair (`SessionRecord::restore_recovery`) doesn't count: it waits
    /// for the session's next use, so it neither starts a parked host nor keeps an idle one
    /// from being stopped.
    pub fn quiescent(&self, reference: &str) -> bool {
        let proven = || -> Result<bool, Error> {
            if self.pi_fork_in_flight(reference) || self.cut_work_pending(reference)? {
                return Ok(false);
            }
            #[cfg(any(test, feature = "test-seams"))]
            super::tests_sweep_cost::count("standalone quiescence snapshot", 1);
            self.store.snapshot(reference, |tx| {
                Self::quiescent_in(tx, tx.commands_pending()?, &BTreeSet::new())
            })
        };
        proven().unwrap_or(false)
    }

    /// Parking needs more than an empty set of current-lineage live runs and sends:
    /// older lineages may still have unresolved work, and the window must be usable.
    /// Only the sweep checking whether to wake an already parked host may skip sends
    /// that wait for an event it cannot produce.
    pub(super) fn quiescent_in(
        tx: &store::Tx<'_>,
        commands_pending: bool,
        boundary_sends: &BTreeSet<&str>,
    ) -> rusqlite::Result<bool> {
        Self::host_quiescent_in(tx, commands_pending, boundary_sends, false)
    }

    fn host_quiescent_in(
        tx: &store::Tx<'_>,
        commands_pending: bool,
        boundary_sends: &BTreeSet<&str>,
        plan_wait: bool,
    ) -> rusqlite::Result<bool> {
        if commands_pending {
            return Ok(false);
        }
        let (_, transport) = tx.transport()?;
        Ok(transport.is_object()
            && transport["ingest_error"].is_null()
            && transport["refusal"].is_null()
            && tx.window_is_open()?
            && !tx.window_session_is_legacy()?
            && (plan_wait
                || (tx.runs_settled()? && !tx.has_unsettled_sends_except(boundary_sends)?))
            && !tx.sources_in_flight()?
            && tx.pending_call_mids()?.is_empty()
            && tx.prepared_cut::<Value>()?.is_none()
            && transport["cut_ready"] != true)
    }

    fn idle_host_quiescent(&self, reference: &str, lineage: &str) -> bool {
        self.quiescent(reference)
            || self
                .store
                .snapshot(reference, |tx| {
                    // Park the program, not the chat. The run and its queued sends still
                    // prevent moving or changing the chat as if it had finished.
                    let plan_wait = tx
                        .live_runs_on::<RunRecord>(lineage)?
                        .iter()
                        .any(RunRecord::is_plan_paused);
                    Ok(plan_wait
                        && tx.drain_counts(lineage)?.0 == 0
                        && tx.deferred_interrupts()?.is_empty()
                        && Self::host_quiescent_in(
                            tx,
                            tx.commands_pending()?,
                            &BTreeSet::new(),
                            true,
                        )?)
                })
                .unwrap_or(false)
    }

    /// When [`Self::park_if_idle_from`] next asks whether the private host may stop:
    /// `None` once its idle wait has passed, else the time of the runner's clock at which
    /// it passes. A host event since moves that time on, so it is a lower bound.
    pub(super) fn idle_wait_ends(
        &self,
        reference: &str,
        last_activity: u64,
        IdleStop(wait_ms): IdleStop,
    ) -> Option<u64> {
        let quiet_since = self.quiet_since(reference, last_activity);
        (self.now().saturating_sub(quiet_since) < wait_ms)
            .then(|| quiet_since.saturating_add(wait_ms))
    }

    /// The wait of [`Self::idle_wait_ends`] that every private host has at least.
    pub(super) fn shortest_idle_ms(&self) -> u64 {
        self.lifecycle.idle_ms
    }

    pub(super) fn quiet_since(&self, reference: &str, last_activity: u64) -> u64 {
        let event_at = self
            .lifecycle
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(reference)
            .map_or(0, |activity| activity.event_at);
        last_activity.max(event_at)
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
        self.park_quiescent_bound(reference, session, guard, recovering, Parking::Idle)
            .await
    }

    /// End the process that a chat has to itself before the chat is moved away. Claude Code
    /// writes a few lines into its session file as it ends. If they came after the cut, the
    /// copy that stays here would no longer be what the cut says, and the chat could never
    /// be moved back to it. A chat that is at work goes on: its move is refused.
    ///
    /// `false` if something else kept the chat's lock for so long that this never came to its turn.
    pub(super) async fn end_process_before_move(&self, reference: &str) -> Result<bool, Error> {
        let session = || self.session(reference).map_err(|error| error.message);
        let has_its_own = |session: &SessionRecord| -> Result<bool, Error> {
            Ok(!session.parked
                && session.host.is_some()
                && self.host_for(session)?.stops_idle_heads_after().is_some())
        };
        match session()? {
            Some(session) if has_its_own(&session)? => {}
            _ => return Ok(true),
        }
        let Ok(guard) = tokio::time::timeout(MOVE_LOCK_WAIT, self.lock(reference)).await else {
            return Ok(false);
        };
        let mut guard = Some(guard);
        let Some(mut session) = session()? else {
            return Ok(true);
        };
        if !has_its_own(&session)? || self.store.cuts.gate.check(reference).is_err() {
            return Ok(true);
        }
        self.park_quiescent_bound(
            reference,
            &mut session,
            &mut guard,
            false,
            Parking::BeforeMove,
        )
        .await?;
        Ok(true)
    }

    /// A scheduling hint only. The claim can lose to a send; the guarded park
    /// checks quiescence again before it stops anything.
    #[cfg(any(unix, windows))]
    pub fn room_idle_since(&self, reference: &str, key: &str, generation: &str) -> Option<u64> {
        let session = self.session(reference).ok()??;
        if session.key != key
            || session.head
            || session.parked
            || session.ended_reason.is_some()
            || session.expired_at.is_some()
            || !self.serves_generation(&session, generation)
            || !self.idle_host_quiescent(reference, &session.lineage)
        {
            return None;
        }
        Some(self.quiet_since(reference, session.last_activity))
    }

    #[cfg(any(unix, windows))]
    fn serves_generation(&self, session: &SessionRecord, generation: &str) -> bool {
        session.host.as_ref().is_some_and(|handle| {
            self.host_for(session)
                .is_ok_and(|host| host.serves_generation(&session.key, &handle.id, generation))
        })
    }

    /// Order a room claim against a send on the same session. No caller-supplied
    /// snapshot can authorize stopping a replacement process.
    #[cfg(any(unix, windows))]
    pub async fn park_host_generation(
        &self,
        reference: &str,
        key: &str,
        generation: &str,
    ) -> Result<bool, Error> {
        self.park_idle_host_generation(reference, key, generation, None)
            .await
    }

    #[cfg(any(unix, windows))]
    pub async fn park_idle_host_generation(
        &self,
        reference: &str,
        key: &str,
        generation: &str,
        quiet_at_or_before: Option<u64>,
    ) -> Result<bool, Error> {
        let parking = Parking::Generation(generation);
        self.park_generation(reference, key, generation, quiet_at_or_before, parking)
            .await
    }

    /// Whether session `reference` has something to do that the end of its process
    /// `generation` would cut off.
    #[cfg(any(unix, windows))]
    pub fn generation_has_work(&self, reference: &str, key: &str, generation: &str) -> bool {
        match self.session(reference) {
            Ok(Some(session)) => {
                session.key == key
                    && !session.parked
                    && session.ended_reason.is_none()
                    && session.expired_at.is_none()
                    && self.serves_generation(&session, generation)
                    && !self.quiescent(reference)
            }
            Ok(None) => false,
            // What can't be read may be at work.
            Err(_) => true,
        }
    }

    /// End the process `generation` of a chat that has nothing to do, because its program is
    /// about to be removed. Unlike [`Self::park_host_generation`] it also ends an agent's own
    /// one. `false` when the chat is at work, or another process serves it by now.
    #[cfg(any(unix, windows))]
    pub async fn end_generation_for_removal(
        &self,
        reference: &str,
        key: &str,
        generation: &str,
    ) -> Result<bool, Error> {
        let parking = Parking::ForRemoval(generation);
        self.park_generation(reference, key, generation, None, parking)
            .await
    }

    #[cfg(any(unix, windows))]
    async fn park_generation(
        &self,
        reference: &str,
        key: &str,
        generation: &str,
        quiet_at_or_before: Option<u64>,
        parking: Parking<'_>,
    ) -> Result<bool, Error> {
        let mut guard = Some(self.lock(reference).await);
        let Some(mut session) = self.session(reference).map_err(|error| error.message)? else {
            return Ok(false);
        };
        if session.key != key
            || session.ended_reason.is_some()
            || session.expired_at.is_some()
            || !self.serves_generation(&session, generation)
            || quiet_at_or_before
                .is_some_and(|due| self.quiet_since(reference, session.last_activity) > due)
        {
            return Ok(false);
        }
        self.park_quiescent_bound(reference, &mut session, &mut guard, false, parking)
            .await
    }

    #[cfg(all(any(test, feature = "test-seams"), unix))]
    pub async fn hold_session_for_room_test(&self, reference: &str) -> impl Send + 'static {
        self.lock(reference).await
    }

    async fn park_quiescent_bound(
        &self,
        reference: &str,
        session: &mut SessionRecord,
        guard: &mut Option<super::session_lock::SessionGuard>,
        recovering: bool,
        parking: Parking<'_>,
    ) -> Result<bool, Error> {
        if session.parked || session.host.is_none() {
            return Ok(false);
        }
        // A person may be waiting for a head's next answer, so its process goes only after
        // the longer wait of its host, also when a start would bring it back.
        if session.head && !matches!(parking, Parking::BeforeMove | Parking::ForRemoval(_)) {
            let Some(stop) = self.idle_stop(reference, &session.harness, true) else {
                return Ok(false);
            };
            if self
                .idle_wait_ends(reference, session.last_activity, stop)
                .is_some()
            {
                return Ok(false);
            }
        }
        let before_move = matches!(parking, Parking::BeforeMove);
        let quiescent = move |runner: &Self, reference: &str, lineage: &str| {
            if before_move {
                runner.quiescent(reference)
            } else {
                runner.idle_host_quiescent(reference, lineage)
            }
        };
        if !quiescent(self, reference, &session.lineage) {
            return Ok(false);
        }
        // Nothing of an idle head is left for its next use to recover, and a record that
        // says otherwise can't be moved.
        let recovering = recovering && !session.head;
        let generation = match parking {
            Parking::Generation(generation) | Parking::ForRemoval(generation) => Some(generation),
            Parking::Idle | Parking::BeforeMove => None,
        };
        if let Some(generation) = generation {
            let host = session.host.as_ref().expect("host checked above");
            if !self
                .host_for(session)?
                .may_park_generation(&session.key, &host.id, generation)
            {
                return Ok(false);
            }
        } else if !quiescent(self, reference, &session.lineage) {
            return Ok(false);
        }
        let runner = self.self_ref.upgrade().ok_or("runner is shutting down")?;
        let reference_owned = reference.to_owned();
        let move_activity = self
            .store
            .cuts
            .gate
            .enter(reference, crate::agent_data::freeze::Work::Write)?;
        let owned_guard = guard.take().ok_or("parking needs a guarded session")?;
        let stopping = session.clone();
        let stopping_host = self.host_for(&stopping)?.clone();
        let generation = generation.map(str::to_owned);
        // Stop is the destructive transition: keep this session's guard through
        // its outcome write. An owned task keeps that fence if its waiter is cancelled.
        let operation = tokio::spawn(async move {
            let _move_activity = move_activity;
            use futures_util::FutureExt;
            let host = stopping.host.as_ref().expect("host checked above");
            let stop = async {
                match generation {
                    Some(generation) => {
                        stopping_host
                            .stop_generation(&stopping.key, &host.id, &generation)
                            .await
                    }
                    None => stopping_host
                        .stop(&stopping.key, &host.id)
                        .await
                        .map(|()| true),
                }
            };
            let stopped = std::panic::AssertUnwindSafe(stop).catch_unwind().await;
            let result: Result<bool, Error> = async {
                match stopped {
                    Ok(Ok(true)) => {}
                    Ok(Ok(false)) => return Ok(false),
                    Ok(Err(error)) => return Err(error),
                    Err(_) => return Err("private host stop panicked".into()),
                }
                if runner.block_order_on(&stopping.harness) {
                    runner.abandon_ordered_display(&reference_owned, |_, _| true)?;
                }
                if !quiescent(&runner, &reference_owned, &stopping.lineage) {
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
    #[cfg(any(test, feature = "test-seams"))]
    pub async fn park_if_idle(
        &self,
        reference: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<(), Error> {
        let Some(session) = self
            .sweep_session(reference)
            .map_err(|error| error.message)?
        else {
            return Ok(());
        };
        self.park_if_idle_from(reference, &session, guard).await?;
        Ok(())
    }

    /// Decide from the visit's facts; only an actual change or park loads a writable
    /// session. After external I/O the action still uses its original guarded rereads.
    pub(super) async fn park_if_idle_from(
        &self,
        reference: &str,
        facts: &super::sweep::SweepSession,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<Option<super::sweep::SweepSession>, Error> {
        let mut updated = None;
        let mut session = facts;
        let has_change =
            session.pending_policy.is_some() || session.flush_requested.unwrap_or(false);
        if has_change
            && session.change_due()
            && !session.parked()
            && session.host.is_some()
            && session.ended_reason.is_none()
            && session.expired_at.is_none()
        {
            let host = self
                .hosts
                .get(&session.harness)
                .ok_or("session harness unavailable")?;
            let can_apply = session.pending_policy.is_none()
                || !host.reinstalls_in_place()
                || host.applies_between_runs();
            if can_apply && self.quiescent(reference) {
                Box::pin(self.apply_change(reference, guard)).await?;
                updated = self
                    .sweep_session(reference)
                    .map_err(|error| error.message)?;
                let Some(current) = updated.as_ref() else {
                    return Ok(None);
                };
                session = current;
            }
        }
        if session.parked() || session.ended_reason.is_some() || session.host.is_none() {
            return Ok(updated);
        }
        let Some(stop) = self.idle_stop(reference, &session.harness, session.head()) else {
            return Ok(updated);
        };
        if self
            .idle_wait_ends(reference, session.last_activity, stop)
            .is_some()
            // A chat that is being moved isn't stopped for idleness before the move ends.
            || self.store.cuts.gate.check(reference).is_err()
        {
            return Ok(updated);
        }
        let pending = self.store.snapshot(reference, |tx| {
            let runs: Vec<RunRecord> = tx.live_runs_on(&session.lineage)?;
            let sends: Vec<SendRecord> = tx.live_sends_on(&session.lineage)?;
            Ok(runs
                .iter()
                .any(|run| run.lineage == session.lineage && !run.terminal())
                || sends.iter().any(|send| {
                    send.lineage == session.lineage
                        && send.state == SendState::Accepted
                        && (send.delivered.as_ref().is_none_or(|d| d.r#as == "pending")
                            || send.reconcile_deadline_ms.is_some())
                })
                || tx.commands_pending()?)
        })?;
        if pending && !self.idle_host_quiescent(reference, &session.lineage) {
            return Ok(updated);
        }
        let Some(mut full) = self.session(reference).map_err(|error| error.message)? else {
            return Ok(updated);
        };
        if matches!(
            self.session_io(
                reference,
                guard,
                self.host_for(&full)?.state(
                    &full.key,
                    &full.host.as_ref().ok_or("session host vanished")?.id
                )
            )
            .await?,
            Ok((host::HostState::Idle, _))
        ) {
            self.park_quiescent(reference, &mut full, guard, false)
                .await?;
        }
        Ok(Some(super::sweep::SweepSession::from(&full)))
    }
}

/// A Pi head's selection (`head_selection`) seeded from the model its Pi reports at
/// attach: a run whose send names no model runs under it, as a host switch would make
/// it on OpenCode 2.
fn pi_selection(model: &Model, now: u64) -> super::head_selection::HeadSelection {
    let mut selection = super::head_selection::HeadSelection::default();
    selection.host_switched(&model.model.provider, &model.model.id, None, now);
    selection
}

/// Where Pi keeps an attached session's entries: the journal the extension reported, when
/// it names an absolute file.
fn pi_journal(request: &OpenRequest) -> Option<super::store::harness_content::ContentLocator> {
    let file = std::path::PathBuf::from(&request.session_file);
    file.is_absolute()
        .then(|| super::store::harness_content::ContentLocator::Pi {
            file,
            session: request.session_id.clone(),
        })
}
