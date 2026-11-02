//! The runner's half of hosting a compaction provider for OpenCode sessions: Setup
//! before the first model call, tags and advance notices after each transcript
//! write, `view_ready` intake, the model-step boundary the shim calls, OpenCode's
//! native marker, lost runner state, and provider reads.
use super::*;
use crate::compaction::{
    service::{
        Lineage, LostFloors, Project, SetupFailure, SetupInput, StepInput, StepOutcome,
        StepRefusal, Transition,
    },
    source::EntrySource,
};

type FetchedSetup = (
    Option<(u64, Option<u64>)>,
    Result<crate::compaction::service::PreparedSetup, SetupFailure>,
);

/// A lineage id that names its generation, so a session continued above a proven
/// generation floor can never repeat an id announced before.
pub(super) fn lineage_id(session_ref: &str, generation: u64) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(format!("{session_ref}:lineage:{generation}"));
    let hex: String = digest[..8].iter().map(|b| format!("{b:02x}")).collect();
    format!("lin_g{generation}_{hex}")
}

/// Whether a model step may be running while the numbering is brought up to date.
/// A renumbering found while a step runs its tool calls waits for that step's
/// boundary, so a tool resolving a number it was given finds the part the model
/// meant. With no step running there is nothing to wait for, and the new numbering
/// applies at once: otherwise a session left idle after its history changed would
/// refuse every read until its next turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum StepState {
    /// A step may be running, or the host's state is not known.
    MayBeRunning,
    /// The host is idle or gone: no step is running.
    NoneRunning,
}

impl StepState {
    /// What the host's reported state says about a running step. A state that could
    /// not be read counts as possibly running, so it never releases a held renumbering.
    pub(super) fn of_host(state: host::HostState) -> Self {
        match state {
            host::HostState::Idle | host::HostState::Ended => Self::NoneRunning,
            host::HostState::Busy | host::HostState::Unknown => Self::MayBeRunning,
        }
    }

    pub(super) fn at_step_boundary(self) -> bool {
        self == Self::NoneRunning
    }
}
use cortexkit_role_llm_runner::tags::{ResolveReply, ResolveRequest};

/// The `role_versions` entry every provider's read route must declare for this role.
pub const RUNNER_ROLE: &str = "llm-runner";
pub const RUNNER_ROLE_VERSION: &str = "v1";

/// The ops a compaction provider may call on its `runner`-bound route. All read:
/// `session.history` serves the host's messages before the first numbered one, which
/// the provider needs to expand a range below the cut.
const PROVIDER_OPS: &[&str] = &[
    ops::SESSION_OUTPUT_REFS,
    ops::SESSION_OUTPUT_REF_READ,
    ops::ROLE_DESCRIBE,
    ops::SESSION_READ,
    ops::SESSION_HISTORY,
    ops::SESSION_MEDIA_READ,
    ops::SESSION_HEAD,
    ops::SESSION_RESOLVE,
];

/// The session reads a plan's `readers` list governs (llm-runner `app_readers`);
/// `role.describe` is admitted before any session check.
const APP_READ_OPS: &[&str] = &[
    ops::SESSION_HEAD,
    ops::SESSION_READ,
    ops::SESSION_HISTORY,
    ops::RUN_STATUS,
    ops::SESSION_SUBSCRIBE,
];

/// The ops that read a session's state rather than act on it. A non-owner refused one
/// of these learns only that it was refused, never who owns the session.
const READ_OPS: &[&str] = &[
    ops::SESSION_OUTPUT_REFS,
    ops::SESSION_OUTPUT_REF_READ,
    ops::SESSION_READ,
    ops::SESSION_HISTORY,
    ops::SESSION_MEDIA_READ,
    ops::SESSION_HEAD,
    ops::SESSION_RESOLVE,
    ops::SESSION_SUBSCRIBE,
    ops::RUN_STATUS,
    ops::RUN_RESULT,
    ops::RUN_TOOL_CALLS,
    ops::SEND_STATUS,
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
    if crate::compaction::pi::is_row(&message) {
        // A Pi journal row: its id is top-level, and the contract's projection names
        // its parts.
        if message["id"].as_str().is_none_or(str::is_empty) {
            return Err(unreadable("message_id_missing"));
        }
        return Ok(message);
    }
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
        // A compaction item carries its own copy of the plan's flag; both must agree
        // that tags render.
        render_tags: session.render_tags
            && session
                .compaction
                .as_ref()
                .is_none_or(|record| record.item.render_tags),
        model: running_model(session).map(|m| (m.provider.as_str(), m.id.as_str())),
    }
}

/// What the in-process app reader may call on a session it doesn't own.
pub(crate) const APP_READER_OPS: [&str; 8] = [
    ops::SESSION_OUTPUT_REFS,
    ops::SESSION_OUTPUT_REF_READ,
    ops::ROLE_DESCRIBE,
    ops::SESSION_HEAD,
    ops::SESSION_READ,
    ops::SESSION_HISTORY,
    ops::RUN_STATUS,
    ops::SESSION_SUBSCRIBE,
];

/// The Setup failure reason for an adoption cut whose `message_count` disagrees with
/// where the lineage's stored messages already start.
pub(crate) const ADOPTION_MISMATCH: &str = "adoption_cut_mismatch";

/// Setup failure reasons no retry fixes: the lineage stays on its Setup, refusing its
/// model calls, rather than calling the provider again.
pub(crate) fn terminal_setup_reason(reason: &str) -> bool {
    matches!(
        reason,
        "checkpoint_on_descent"
            | ADOPTION_MISMATCH
            | crate::compaction::service::MESSAGE_CHECKPOINT_INCOMPLETE
            | crate::compaction::service::SETUP_REFUSED_BY_PROVIDER
    )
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
            let mut tag_rendered = Vec::with_capacity(page.entries.len());
            for stored in page.entries {
                entries.push((stored.ordinal, entry(stored.ordinal, &stored.raw)?));
                tag_rendered.push(stored.tag_rendered);
            }
            return Ok(Box::new(
                crate::compaction::source::FullSlice::with_tag_rendered(entries, tag_rendered),
            ));
        }
        let input = self
            .window_inputs
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .cloned();
        Ok(Box::new(
            super::compaction_source::StoredLineage::open(
                &self.store,
                session_ref,
                &session.lineage,
            )?
            .with_input(input),
        ))
    }
    /// Admit the caller before recovery, observation, or operation-specific store reads.
    /// Provider authority comes from the recorded principal, never the bind harness.
    /// Modules named as senders in the frozen plan may send, upload, read their own
    /// send.status and read the session head.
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
        let window = || -> Result<(), Refusal> {
            if self
                .store
                .snapshot(&binding.session_ref()?, |tx| tx.window_session_is_legacy())?
            {
                return Err(Refusal::new(
                    "runner_session_predates_window_store",
                    "this session predates verified window storage",
                    Some(json!({"reason":"runner_session_predates_window_store"})),
                ));
            }
            Ok(())
        };
        if session.owner.admits(binding) {
            return window();
        }
        // A plan naming readers decides its six session reads (llm-runner `app_readers`):
        // only the listed modules besides the owner, admitted above, and the compaction
        // provider, whose own check below still applies. Thalamus's own app reader is one
        // more module here, read only when listed. Other ops keep their own rules.
        if let Some(readers) = &session.readers {
            if APP_READ_OPS.contains(&method) {
                let plan = json!({"readers": readers,
                    "compaction_item": session.provider.as_ref().map(|provider| json!({"provider": provider}))});
                // The owner was admitted above, so no caller is the owner here.
                let admitted = cortexkit_role_llm_runner::app_readers::admit(
                    plan.as_object().expect("plan is an object"),
                    None,
                    module,
                    "",
                    method,
                    cortexkit_role_llm_runner::app_readers::ReadAdmission::new(false),
                )
                .map_err(Refusal::invalid)?;
                if !admitted {
                    tracing::info!(target: "runner", method, caller = %module,
                        "session read refused: caller is not among the plan's readers");
                    return Err(Refusal::not_owner(None));
                }
                if session.provider.as_deref() != Some(module.as_str()) {
                    return window();
                }
            }
        }
        // A daemon-attested bind under the session's exact scope epoch has already
        // checked the carrier's principal and target grant. ScopeStamp intentionally
        // omits the carrier list; a stamp for any other scope grants no access here.
        if matches!(
            method,
            ops::SESSION_OUTPUT_REFS | ops::SESSION_OUTPUT_REF_READ
        ) && session
            .scope
            .as_ref()
            .zip(binding.stamp.as_ref())
            .is_some_and(|(scope, stamp)| {
                scope.owner == stamp.owner
                    && scope.scope_ref == stamp.scope_ref
                    && scope.epoch == stamp.scope_epoch
            })
        {
            return window();
        }
        // A host-started head has no recorded owner for adopt until its first adoption
        //: any attested caller reaches adopt, which checks the send_id and
        // the plan, and binds the caller only when both pass.
        if method == ops::SESSION_ADOPT && session.awaiting_adopt {
            return window();
        }
        // Thalamus's own app reader observes a session this runner hosts, in process and
        // under this module's own principal, for the apps the reader already admitted.
        // It may only observe: no send, upload, cancel or owner operation.
        if module == crate::MODULE_ID && APP_READER_OPS.contains(&method) {
            return window();
        }
        // Person-only command replies belong to the owner, never a plan sender or provider.
        match method {
            ops::SESSION_USER_COMMAND | ops::SESSION_USER_COMMAND_STATUS => {
                return Err(Refusal::not_owner(Some(&session.owner)));
            }
            _ => {}
        }
        // A plan-named sender whose grant has `interrupt` may cancel this session's run,
        // immediately only (`cancel`): it could already end that turn with an interrupting
        // send, so this lets it stop without starting a new turn (`run_cancel_by_interrupt`).
        if method == ops::RUN_CANCEL
            && session
                .senders
                .iter()
                .any(|sender| &sender.module == module && sender.interrupt)
        {
            return window();
        }
        // A plan-named sender may send, read its own send status, read the head, and
        // upload attachments for its sends. In llm-runner 0.6.4 the head's `sender`
        // member is the calling sender's own grant, and its `input` tells a sender what
        // a send can carry before it uploads. None of these reveal history; every
        // history read stays refused below.
        if matches!(
            method,
            ops::SESSION_SEND
                | ops::SEND_STATUS
                | ops::SESSION_HEAD
                | ops::SESSION_UPLOAD_BEGIN
                | ops::SESSION_UPLOAD_APPEND
                | ops::SESSION_UPLOAD_STATUS
                | ops::SESSION_UPLOAD_COMMIT
        ) && session
            .senders
            .iter()
            .any(|sender| &sender.module == module)
        {
            return window();
        }
        let declared = binding
            .role_versions
            .as_ref()
            .and_then(|v| v.get(RUNNER_ROLE))
            .is_some_and(|v| v == RUNNER_ROLE_VERSION);
        let provider = session.provider.as_deref();
        if !PROVIDER_OPS.contains(&method) || !declared || provider != Some(module.as_str()) {
            // The log names the caller and the op, so a refused provider or sender can be
            // diagnosed; the refusal itself still names nobody.
            tracing::info!(target: "runner", method, caller = %module, runner_role_declared = declared,
                is_provider = provider == Some(module.as_str()), "session operation refused: caller is not the owner");
            // A refused read names nobody: the owner's principal would tell a stranger
            // who runs the session. The owner-only operations the contract lists keep
            // the owner in their refusal's detail.
            let owner = (!READ_OPS.contains(&method)).then_some(&session.owner);
            return Err(Refusal::not_owner(owner));
        }
        window()
    }

    /// Whether `binding` reads this session as its attested compaction provider. Such a
    /// read is served from the store without waiting for the session's recovery: that
    /// recovery may be waiting on this same provider's Setup, and a provider that reads
    /// the session before answering would otherwise wait on it until both time out.
    pub(super) fn reads_as_provider(&self, binding: &Binding, method: &str) -> bool {
        if !PROVIDER_OPS.contains(&method) {
            return false;
        }
        let Some(Principal::Reserved { module_id }) = binding.attested() else {
            return false;
        };
        let Ok(reference) = binding.session_ref() else {
            return false;
        };
        self.store
            .snapshot(&reference, |tx| tx.admission())
            .ok()
            .flatten()
            .is_some_and(|session| session.provider.as_deref() == Some(module_id.as_str()))
    }

    /// Fetch Setup outside the mutation lock, then install it only for the same
    /// session identity. New messages appended to that lineage do not invalidate
    /// the immutable history prefix supplied to Setup.
    pub(super) async fn ensure_setup_guarded(
        &self,
        reference: &str,
        session: &mut SessionRecord,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<Result<(), SetupFailure>, Error> {
        if session.setup_lineage.as_deref() == Some(&session.lineage) {
            return Ok(session.setup_failure.clone().map_or(Ok(()), Err));
        }
        if session.compaction.is_none() {
            return Ok(Ok(()));
        }
        if session.head && !self.head_window_known(reference, session) {
            // Magic Context checks a moved head's `session.head` during Setup, and that
            // head learns its adoption cut from the window its plugin reports. Until the
            // plugin has said where its window starts, Setup waits: the plugin's open
            // runs it before the head's first model call.
            return Ok(Ok(()));
        }
        let _setup = self
            .session_io_identity(reference, guard, self.setup_gate(reference))
            .await?;
        if let Some(current) = self.session(reference).map_err(|error| error.message)? {
            if current.lineage == session.lineage {
                session.compaction = current.compaction;
                session.setup_lineage = current.setup_lineage;
                session.setup_failure = current.setup_failure;
                if session.setup_lineage.as_deref() == Some(&session.lineage) {
                    return Ok(session.setup_failure.clone().map_or(Ok(()), Err));
                }
            }
        }
        let generation = self
            .compaction()
            .map(|service| service.setup_generation(reference))
            .transpose()?
            .unwrap_or(0);
        let fetched = self
            .session_io_identity(
                reference,
                guard,
                self.fetch_setup_data(reference, session, generation),
            )
            .await?;
        let result = self.install_setup_data(reference, session, fetched);
        if let Some(mut current) = self.session(reference).map_err(|error| error.message)? {
            if current.lineage == session.lineage {
                current.setup_lineage = session.setup_lineage.clone();
                current.setup_failure = session.setup_failure.clone();
                if let (Some(current), Some(local)) = (&mut current.compaction, &session.compaction)
                {
                    current.setup = local.setup.clone();
                }
                self.store
                    .write(reference, |tx| tx.put_session(&current, self.now()))?;
                session.compaction = current.compaction;
            }
        }
        Ok(result)
    }

    async fn fetch_setup_data(
        &self,
        reference: &str,
        session: &SessionRecord,
        generation: u64,
    ) -> FetchedSetup {
        let fail = |reason: String| SetupFailure {
            code: errors::provider_codes::COMPACTION_UNAVAILABLE.into(),
            reason,
            provider_code: None,
        };
        let Some(service) = self.compaction() else {
            return (
                None,
                Err(fail("the compaction service is not running".into())),
            );
        };
        let Some(record) = session.compaction.as_ref() else {
            return (None, Err(fail("compaction setup missing".into())));
        };
        let Some(running) = running_model(session).cloned() else {
            return (None,Err(fail("the session's model is unknown: the send named none and the host has no configured default".into())));
        };
        let model = format!("{}/{}", running.provider, running.id);
        let limits = if let Some(host) = &session.host {
            let selected_host = match self.host_for(session) {
                Ok(host) => host,
                Err(error) => return (None, Err(fail(error.to_string()))),
            };
            match selected_host
                .model_limits(&session.key, &host.id, &running)
                .await
            {
                Ok(limits) => limits,
                Err(_) => {
                    return (
                        None,
                        Err(fail("the host's model limits cannot be read".into())),
                    )
                }
            }
        } else {
            None
        };
        let newest = match self.store.read(reference, |tx| {
            if tx.session::<Value>()?.is_none() {
                return Ok(None);
            }
            let catalog = tx.entry_catalog(&session.lineage)?;
            Ok((catalog.entry_count > catalog.first_ordinal)
                .then(|| {
                    catalog
                        .last_mid
                        .map(|mid| crate::compaction::contract::lineage::MessageRef {
                            ordinal: catalog.entry_count - 1,
                            mid,
                        })
                })
                .flatten())
        }) {
            Ok(newest) => newest,
            Err(error) => return (limits, Err(fail(error.to_string()))),
        };
        let root = match canonical_root(std::path::Path::new(&session.project_root)) {
            Ok(root) => root,
            Err(error) => return (limits, Err(fail(error.message))),
        };
        let answer = service
            .fetch_setup(
                record,
                SetupInput {
                    session_ref: reference,
                    harness: &session.harness,
                    session: &session.session,
                    project: Project {
                        root: &root,
                        id: session.project_id(),
                        scope: session.launch.scope.as_ref(),
                    },
                    model: &model,
                    variant: session.launch.variant.as_deref(),
                    lineage: Some(&session.lineage),
                    descends_from: session.descends_from.as_ref(),
                    newest,
                },
                limits,
                generation,
            )
            .await;
        (limits, answer)
    }

    /// Whether a head's window start is known: its plugin named the window's marker key
    /// (or that it has none) on open, an adoption cut is recorded, or the lineage holds
    /// messages already. An unreadable store answers yes, so Setup is never held by it.
    fn head_window_known(&self, reference: &str, session: &SessionRecord) -> bool {
        if session.descends_from.is_some() {
            return true;
        }
        self.store
            .snapshot(reference, |tx| {
                Ok(tx.anchor_checked(&session.lineage)?
                    || tx.adoption(&session.lineage)?.is_some()
                    || tx
                        .entry_catalog(&session.lineage)
                        .is_ok_and(|catalog| catalog.entry_count > catalog.first_ordinal))
            })
            .unwrap_or(true)
    }

    /// Start the lineage at a moved session's adoption cut, the `message_count` its
    /// Setup checkpoint certified (llm-runner §4.3). A lineage already holding
    /// messages that start elsewhere disagrees with the certificate, and its Setup fails
    /// by name rather than renumbering them.
    fn anchor_adoption(
        &self,
        reference: &str,
        session: &SessionRecord,
        setup: crate::compaction::service::Setup,
    ) -> Result<crate::compaction::service::Setup, SetupFailure> {
        let Some(adoption) = setup.adoption.as_ref() else {
            return Ok(setup);
        };
        let fail = |reason: &str| SetupFailure {
            code: errors::provider_codes::COMPACTION_UNAVAILABLE.into(),
            reason: reason.into(),
            provider_code: None,
        };
        // The move's marker key normally anchored the lineage at its first batch; the
        // Setup checkpoint certifies the same boundary, and any difference fails by name.
        let anchored = self
            .store
            .write(reference, |tx| match tx.adoption(&session.lineage)? {
                Some(recorded) => Ok(recorded == *adoption),
                None => {
                    let anchored = tx.anchor_window(&session.lineage, adoption.message_count)?;
                    if anchored {
                        tx.set_adoption(&session.lineage, adoption)?;
                    }
                    Ok(anchored)
                }
            })
            .map_err(|error| fail(&error.to_string()))?;
        if !anchored {
            return Err(fail(ADOPTION_MISMATCH));
        }
        self.store.window_changed(reference);
        Ok(setup)
    }

    fn install_setup_data(
        &self,
        reference: &str,
        session: &mut SessionRecord,
        fetched: FetchedSetup,
    ) -> Result<(), SetupFailure> {
        let service = self
            .compaction()
            .expect("Setup service checked before fetch");
        if let Some((window, output)) = fetched.0 {
            service.limits(reference, Some(window), output);
        }
        match fetched
            .1
            .and_then(|answer| service.apply_setup(answer))
            .and_then(|setup| self.anchor_adoption(reference, session, setup))
        {
            Ok(setup) => {
                session.setup_lineage = Some(session.lineage.clone());
                session.setup_failure = None;
                if let Some(record) = session.compaction.as_mut() {
                    record.setup = Some(setup);
                }
                Ok(())
            }
            Err(failure) => {
                if failure.code == "unknown_cut" || terminal_setup_reason(&failure.reason) {
                    session.setup_lineage = Some(session.lineage.clone());
                }
                session.setup_failure = Some(failure.clone());
                Err(failure)
            }
        }
    }

    /// After the transcript moved: detect lost runner state, bring the numbering up to
    /// date and announce new entries, and write a due native marker. `step` says
    /// whether a model step may be running, which decides whether a renumbering
    /// applies now or waits for that step's boundary.
    /// Callers hold the session's lock.
    fn record_compaction(&self, session_ref: &str, step: StepState) -> Result<(), Error> {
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
        // After the host's history changed, the transition row records how many leading
        // entries the replaced lineage shares with this one, for the notice's descent.
        // Tag numbers need nothing carried: the new lineage computes its own.
        let changed = self.store.snapshot(session_ref, |tx| {
            tx.pending_transition_prefix(&session.lineage)
        })?;
        let transition = changed.as_ref().map(|(from, kept)| Transition {
            from: from.as_str(),
            kept: *kept,
            descent: if *kept == 0 {
                self.store
                    .snapshot(session_ref, |tx| tx.window_cut(&session.lineage))
                    .ok()
                    .flatten()
                    .and_then(|cut| cut.head)
                    .filter(|head| {
                        session.descends_from.as_ref().is_some_and(|descent| {
                            descent.lineage_id == head.lineage
                                && descent.through_ordinal == head.through_ordinal
                        })
                    })
                    .map(|head| {
                        crate::compaction::contract::notice::NoticeDescent::new(
                            head.lineage,
                            head.through_ordinal,
                            head.digest,
                        )
                    })
            } else {
                None
            },
        });
        let Some(mut record) = session.compaction.clone() else {
            // A session without a provider still numbers its parts when its plan
            // renders tags, so reads show the numbers its steps render.
            compaction.numbering(
                &lineage_of(session_ref, &session, source.as_ref()),
                step.at_step_boundary(),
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
        compaction.ingest_record(
            lineage_of(session_ref, &session, source.as_ref()),
            &mut record,
            transition.as_ref(),
            step.at_step_boundary(),
        )?;
        if lineage_moved || session.compaction.as_ref() != Some(&record) {
            session.compaction = Some(record);
            let now = self.now();
            self.store
                .write(session_ref, |tx| tx.put_session(&session, now))?;
        }
        // An empty reverted window cannot emit an advance notice yet. Keep its
        // saved ancestry until the first real message can carry that notice.
        if !source.is_empty() {
            self.store
                .write(session_ref, |tx| tx.complete_transition(&session.lineage))?;
        }
        Ok(())
    }

    pub(super) async fn compaction_observed_guarded(
        &self,
        reference: &str,
        step: StepState,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<(), Error> {
        self.record_compaction(reference, step)?;
        if let Some(service) = self.compaction() {
            self.session_io(reference, guard, service.republish(reference))
                .await?;
        }
        Ok(())
    }

    pub(super) async fn compaction_observed(
        &self,
        reference: &str,
        step: StepState,
    ) -> Result<(), Error> {
        self.record_compaction(reference, step)?;
        if let Some(service) = self.compaction() {
            let reference = reference.to_owned();
            tokio::spawn(async move {
                service.republish(&reference).await;
            });
        }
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
        let mut _guard = Some(self.lock(session_ref).await);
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
        // The host is not asked here; the next observation releases a held renumbering
        // once it finds the host idle.
        self.compaction_observed(session_ref, StepState::MayBeRunning)
            .await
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

    /// A restore of an older store: the session moves to a new lineage numbered from a
    /// checkpoint at the restore's tag bound, so no number the model may have seen
    /// before the restore names another part.
    pub(crate) fn continue_after_restore(
        &self,
        lost: &thalamus_runner_core::high_water::LostSession,
    ) -> Result<(), Error> {
        let Some(mut session) = self.session(&lost.session).map_err(|e| e.message)? else {
            return Ok(());
        };
        // An expired session's content is erased and its lineage retired, and its next
        // send starts a fresh lineage anyway. There is nothing to continue, and a write
        // to the retired lineage would be refused, stopping the module at every start.
        if session.expired_at.is_some() {
            return Ok(());
        }
        let generation = session
            .lineage_generation
            .max(self.store.lineage_floor())
            .saturating_add(1);
        let lineage = lineage_id(&lost.session, generation);
        let compaction = self
            .compaction()
            .ok_or("compaction service missing at restore barrier")?;
        let bound = session
            .compaction
            .as_ref()
            .map_or(0, |record| record.tag_floor)
            .max(lost.tag_floor);
        let exposed = compaction.restart_numbering(&lost.session, bound)?;
        if let Some(record) = &mut session.compaction {
            record.setup = None;
            record.tag_floor = record.tag_floor.max(exposed);
            record.notice_floor = record.notice_floor.max(lost.notice_seq_floor);
            record.applied_floor = 0;
        }
        session.lineage_generation = generation;
        session.restore_recovery = true;
        self.move_lineage(&lost.session, &mut session, lineage)?;
        Ok(())
    }

    /// Move the session to a new lineage, keeping its stored entries, because a number
    /// a part already showed is about to change: within one lineage a number names one
    /// part, so a renumbering is only ever exposed on a new lineage.
    #[cfg(test)]
    pub(super) fn renumber_lineage(
        &self,
        session_ref: &str,
        session: &mut SessionRecord,
    ) -> Result<(), Error> {
        let generation = session
            .lineage_generation
            .max(self.store.lineage_floor())
            .saturating_add(1);
        session.lineage_generation = generation;
        self.move_lineage(session_ref, session, lineage_id(session_ref, generation))
    }

    /// Move the session to a new lineage id, keeping its stored entries: the host's
    /// history did not change, only the runner's records of it, or the numbers its
    /// parts show.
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
            tx.retarget_lineage(&old, &new)?;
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
            // A moved head's window still starts at its adoption cut, so the new lineage
            // names the same cut in `session.head` (llm-runner §4.3).
            if let Some(adoption) = tx.adoption(&old)? {
                tx.set_adoption(&new, &adoption)?;
            }
            tx.event(json!({"event": "lineage_changed", "lineage_id": new}));
            Ok(())
        })?;
        Ok(())
    }

    /// The model-step boundary for a runner-managed shim step. The session lock is
    /// held only to bring the transcript up to date; a ceiling hold waits without it,
    /// so reads and status calls continue during the hold.
    pub async fn compaction_hold(&self, session_ref: &str) -> StepOutcome {
        // OpenCode records nothing for a model step the shim refused, so its run would
        // stay active. The refusal is recorded with the run the step belongs to, for the
        // next observation to end that run and no other. The inner step records
        // `step_abandoned` before it starts, too: a step whose caller went away (the
        // plugin's connection closed during a hold, or the module stopped) is dropped
        // mid-way and never returns.
        let mut run_id = None;
        let outcome = self
            .compaction_step_inner(session_ref, &mut run_id, None)
            .await;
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

    /// Record a shim refusal against the run waiting for this model step.
    pub async fn refuse_compaction_step(
        &self,
        session_ref: &str,
        reason: &'static str,
    ) -> Result<(), &'static str> {
        let compaction = self.compaction().ok_or("compaction_service_missing")?;
        let mut run_id = None;
        let outcome = self
            .compaction_step_inner(session_ref, &mut run_id, Some(reason))
            .await;
        if !matches!(outcome, StepOutcome::Unavailable(found) if found == reason) {
            return Err("step_refusal_not_recorded");
        }
        let run_id = run_id.ok_or("active_run_missing")?;
        compaction.set_step_refusal(
            session_ref,
            Some(StepRefusal {
                run_id,
                reason: reason.to_owned(),
            }),
        );
        Ok(())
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
        forced_refusal: Option<&'static str>,
    ) -> StepOutcome {
        let Some(compaction) = self.compaction() else {
            return StepOutcome::Unavailable("compaction_service_missing");
        };
        self.drain_views().await;
        let session = {
            let mut _guard = Some(self.lock(session_ref).await);
            self.observe_locked(session_ref, &mut _guard).await;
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
        if let Some(reason) = forced_refusal {
            return StepOutcome::Unavailable(reason);
        }
        let source = match self.compaction_source(session_ref, &session) {
            Ok(source) => source,
            Err(_) => return StepOutcome::Unavailable("transcript_unreadable"),
        };
        let lin = lineage_of(session_ref, &session, source.as_ref());
        if compaction
            .numbering(&lin, true)
            .and_then(|_| compaction.ready(&lin))
            .is_err()
        {
            return StepOutcome::Unavailable("tag_numbering_not_ready");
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
            let _ = crate::compaction::model_capture::record_step(
                session_ref,
                || source.messages(0),
                &thalamus_runner_core::compaction::Plan::default(),
                None,
            );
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
                    project: Project {
                        root: &project_root,
                        id: session.project_id(),
                        scope: session.launch.scope.as_ref(),
                    },
                },
                &mut record,
            )
            .await;
        if session.compaction.as_ref() != Some(&record) {
            let mut _guard = Some(self.lock(session_ref).await);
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
        if let Err(reason) = self.queue_cut_preparation(session_ref) {
            return StepOutcome::Unavailable(reason);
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
        // A malformed tag is refused by field; a well-formed one no part of the
        // current lineage shows is `unknown_tag`, terminal: resolve never answers with
        // a part a number named in an earlier lineage.
        let number = request.number().map_err(|_| Refusal::invalid(TAG_FIELD))?;
        let unknown = || {
            Refusal::new(
                errors::UNKNOWN_TAG,
                "no part of the session's current lineage shows this tag",
                None,
            )
        };
        let Some(session) = self.readable(binding).await? else {
            return Err(unknown());
        };
        if !session.render_tags {
            return Err(unknown());
        }
        let compaction = self
            .compaction()
            .ok_or_else(|| Refusal::transient("tags are unavailable"))?;
        let session_ref = binding.session_ref()?;
        let unavailable = |error: &dyn std::fmt::Display| {
            tracing::warn!(target: "runner", reason = "tag_numbering_unavailable", error = %error, "session.resolve refused");
            Refusal::transient("the session's tag numbers cannot be computed right now")
        };
        let source = self
            .compaction_source(&session_ref, &session)
            .map_err(|error| unavailable(&error))?;
        let numbering = compaction
            .numbering(&lineage_of(&session_ref, &session, source.as_ref()), false)
            .map_err(|error| unavailable(&error))?
            .ok_or_else(unknown)?;
        let shown = numbering.resolve(number).map_err(|_| unknown())?;
        let ordinal = self
            .store
            .read(&session_ref, |tx| {
                tx.entry_ordinal(&session.lineage, &shown.mid)
            })?
            .ok_or_else(unknown)?;
        let message = source
            .message(ordinal)
            .map_err(|error| unavailable(&error))?
            .ok_or_else(unknown)?;
        let rendered = if request.media.unwrap_or_default()
            == cortexkit_role_llm_runner::read::MediaMode::Inline
        {
            super::attachments::inline(&message)
        } else {
            None
        };
        let message = rendered.as_ref().unwrap_or(&message);
        let tag_rendered = source
            .tag_rendered(ordinal)
            .map_err(|error| unavailable(&error))?;
        // The part as its harness stores it: a Pi row's projected block by its index, or
        // an OpenCode message's part, with what stands in for it when it has no text (a
        // Pi block itself, an OpenCode tool result's attachments).
        let (content, stand_in) = if crate::compaction::pi::is_row(message) {
            crate::compaction::pi::part_content(message, &shown.part, tag_rendered)
                .ok_or_else(unknown)?
        } else {
            let part = shown
                .part
                .parse::<usize>()
                .ok()
                .and_then(|at| message["parts"].get(at))
                .ok_or_else(unknown)?;
            let role = message["info"]["role"].as_str().unwrap_or_default();
            (
                crate::compaction::opencode::content(role, part),
                part["state"]["attachments"].clone(),
            )
        };
        // The part's exposed content: its text, cleaned when it is the model's and a
        // tag-rendering run wrote it, or the stand-in as stored. A range applies to that
        // exposed text, in Unicode scalar values.
        let classified = thalamus_runner_core::computed::classify(
            content,
            thalamus_runner_core::computed::writer(tag_rendered),
        );
        let content = classified.exposed.unwrap_or_else(|| stand_in.to_string());
        let content = cortexkit_role_llm_runner::tags::slice(&content, request.range.as_ref())
            .map_err(|_| Refusal::invalid(RANGE_FIELD))?;
        let mut reply = ResolveReply::new(
            request.tag.clone(),
            ordinal,
            shown.mid.clone(),
            shown.part.clone(),
            content,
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
        self.window_inputs
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref);
        self.resync_windows
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref);
        if let Some(compaction) = self.compaction() {
            if let Err(error) = compaction.erase(session_ref) {
                tracing::warn!(target: "compaction", reason = "erase_failed", error = %error, "compaction records were not erased");
                return false;
            }
        }
        true
    }

    /// Take one `view_ready` event: fetch and store its view for the session the event
    /// names. Fetch and broker acknowledgement run outside the mutation guard;
    /// only installation is serialized with native-cut activation.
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
        let result: Result<(), crate::Error> = async {
            if let Some(session) = &held {
                let provider = &session
                    .compaction
                    .as_ref()
                    .expect("filtered on a compaction record")
                    .item
                    .provider;
                if provider == delivery.provider() {
                    let project_root = canonical_root(std::path::Path::new(&session.project_root))
                        .map_err(|error| error.message)?;
                    let fetched = compaction
                        .fetch_ready(
                            delivery,
                            provider,
                            Project {
                                root: &project_root,
                                id: session.project_id(),
                                scope: session.launch.scope.as_ref(),
                            },
                        )
                        .await?;
                    if let Some(view) = fetched {
                        let _guard = self.lock(&session_ref).await;
                        if let Some(current) =
                            self.session(&session_ref).map_err(|error| error.message)?
                        {
                            if current
                                .compaction
                                .as_ref()
                                .is_some_and(|record| record.item.provider == *provider)
                            {
                                if current.harness == "pi"
                                    && self.pi_cut_is_activating(&session_ref)?
                                {
                                    // Pi may already have appended the draft returned by
                                    // activation. Leave newer views for broker redelivery
                                    // until confirmation or a reconnect report settles
                                    // whether that native entry exists.
                                    return Err("pi_cut_activating".into());
                                }
                                let source = self.compaction_source(&session_ref, &current)?;
                                compaction.install_ready(
                                    delivery.ready(),
                                    &view,
                                    lineage_of(&session_ref, &current, source.as_ref()),
                                )?;
                            }
                        }
                    }
                }
            }
            delivery.ack().await?;
            Ok(())
        }
        .await;
        if let Err(error) = result {
            tracing::warn!(target: "compaction", reason = "view_ready_failed", error = %error, "view_ready left for redelivery");
        } else if held.is_some()
            && self
                .store
                .snapshot(&session_ref, |tx| tx.window_is_open())
                .unwrap_or(false)
        {
            if let Err(reason) = self.prepare_window(&session_ref).await {
                tracing::warn!(target: "compaction", reason, "window render not published");
            }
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
            {
                let _guard = self.lock(&session_ref).await;
                if let Err(error) = compaction.finish_cut_notice(&session_ref) {
                    tracing::warn!(target: "compaction", %error, "empty cut notice remains pending");
                    continue;
                }
            }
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
    fn enforces_run_limits(&self) -> bool {
        self.0.strong_count() > 0
    }
    async fn hold(&self, session_ref: &str) -> Result<crate::bridge::shim::View, &'static str> {
        let runner = self.0.upgrade().ok_or("runner_gone")?;
        match runner.compaction_hold(session_ref).await {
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
}
