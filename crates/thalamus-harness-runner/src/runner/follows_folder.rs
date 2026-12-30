//! Select the working folder from the newest live scope the runner knows.

use super::{
    session_lock::SessionGuard, Binding, Refusal, RunRecord, Runner, SendRecord, SessionRecord,
};
use crate::{management::SessionScope, module_identity::same_principal};
use cortexkit_role_llm_runner::{
    errors::{WorkdirMissingDetail, INVALID_PARAMS},
    run::RunError,
    send::REASON_START_REFUSED,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    path::Path,
    sync::{atomic::Ordering, Mutex},
};
use subc_protocol::scope::ScopeStamp;
use thalamus_harness::{contract::DeliveryId, ledger::ReceiptState};

tokio::task_local! {
    /// Reads can record what the host reports, without starting a run.
    pub(super) static NO_FOLDER_STARTS: ();
}

/// A seen epoch with no folder still supersedes an earlier epoch that had one.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(super) struct EpochFolder {
    pub(super) scope: SessionScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    workdir: Option<String>,
    /// An owner can withdraw the path while the person chooses a new one.
    /// That does not turn the chat into a folderless automation.
    #[serde(default)]
    needs_folder: bool,
    /// Only the requirement for a folder survives a restore or return.
    #[serde(default)]
    detached: bool,
}

impl EpochFolder {
    pub(super) fn from_stamp(scope: &SessionScope, stamp: &ScopeStamp) -> Option<Self> {
        (same_principal(&scope.owner, &stamp.owner)
            && scope.scope_ref == stamp.scope_ref
            && scope.epoch <= stamp.scope_epoch
            && stamp.attributes.flow_id.is_none()
            && stamp.attributes.run_id.is_none())
        .then(|| Self {
            scope: SessionScope {
                owner: stamp.owner.clone(),
                scope_ref: stamp.scope_ref.clone(),
                epoch: stamp.scope_epoch,
                project_id: stamp.project_id.clone(),
            },
            workdir: stamp.workdir.clone(),
            needs_folder: stamp.kind == subc_protocol::scope::ScopeKind::Head
                || stamp.workdir.is_some(),
            detached: false,
        })
    }

    pub(super) fn from_owner_route(scope: &SessionScope, binding: &Binding) -> Option<Self> {
        let stamp = binding.stamp.as_ref()?;
        if !same_principal(binding.attested()?, &stamp.owner) {
            return None;
        }
        Self::from_stamp(scope, stamp)
    }

    pub(super) fn remember(mut self, slot: &mut Option<Self>) {
        if let Some(old) = slot.as_mut().filter(|old| old.belongs_to(&self.scope)) {
            self.needs_folder |= old.needs_folder || old.workdir.is_some();
            if !old.detached && old.scope.epoch >= self.scope.epoch {
                old.needs_folder = self.needs_folder;
                return;
            }
        }
        *slot = Some(self);
    }

    pub(super) fn remember_in_chat(mut self, slot: &mut Option<Self>) {
        // An existing chat with no recorded epoch predates this rule. Only
        // a first admission can prove it has never had a folder.
        if slot.is_none() {
            self.needs_folder = true;
        }
        self.remember(slot);
    }

    fn belongs_to(&self, scope: &SessionScope) -> bool {
        same_principal(&self.scope.owner, &scope.owner) && self.scope.scope_ref == scope.scope_ref
    }
}

/// The chats that took a newer epoch of their scope, each with that epoch, until their owner
/// has read their head at it. A start that chose its folder before may still be on its way.
#[derive(Default)]
pub(super) struct Changes(Mutex<HashMap<String, u64>>);

impl Changes {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, u64>> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Called before `after` is stored, so that no reader finds the epoch without its mark. The
    /// first folder that a chat is known to have needs none: no start goes ahead before the chat
    /// has a folder on record, so none can be on its way with an earlier one.
    pub(super) fn note(
        &self,
        reference: &str,
        before: Option<&EpochFolder>,
        after: Option<&EpochFolder>,
    ) {
        let epoch = |folder: &EpochFolder| (folder.scope.clone(), folder.detached);
        if let (Some(before), Some(after)) = (before, after) {
            if epoch(before) != epoch(after) {
                self.lock().insert(reference.to_owned(), after.scope.epoch);
            }
        }
    }

    fn waits(&self, reference: &str) -> bool {
        self.lock().contains_key(reference)
    }

    /// No start that chose its folder before `epoch` is on its way any more.
    fn confirmed(&self, reference: &str, epoch: u64) {
        let mut changes = self.lock();
        if changes.get(reference).is_some_and(|new| *new <= epoch) {
            changes.remove(reference);
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum FolderRule {
    NoRule,
    Unknown,
    Ended,
    Here(String),
    Missing(String),
}

pub(super) fn missing(path: &str) -> Refusal {
    Refusal::new(
        INVALID_PARAMS,
        "This chat's working folder cannot be opened on this computer.",
        Some(serde_json::json!(WorkdirMissingDetail::new(path))),
    )
}

fn missing_detail(refusal: &Refusal) -> Option<&serde_json::Value> {
    refusal
        .detail
        .as_ref()
        .filter(|detail| refusal.code == INVALID_PARAMS && detail["problem"] == "workdir_missing")
}

fn refusal_route(send: &str) -> String {
    serde_json::json!([
        "session.send",
        cortexkit_role_llm_runner::capabilities::FOLLOWS_FOLDER,
        send
    ])
    .to_string()
}

const REFUSAL_ANSWER: &str = "folder";

impl Runner {
    /// A successful owner head read acknowledges this epoch. The first one after a change
    /// takes the send gate while the head is sampled: a start can be between choosing a
    /// folder and becoming visible as a run. Never wait for it under the chat lock. Every
    /// later start chooses its folder from the recorded epoch, so later reads need no gate.
    pub(super) fn folder_barrier(
        &self,
        reference: &str,
        binding: &Binding,
        session: Option<&SessionRecord>,
    ) -> Result<Option<tokio::sync::OwnedMutexGuard<()>>, Refusal> {
        if !self.follows_folder() {
            return Ok(None);
        }
        let Some(stamp) = binding.stamp.as_ref().filter(|stamp| {
            binding
                .attested()
                .is_some_and(|p| same_principal(p, &stamp.owner))
                && stamp.attributes.flow_id.is_none()
                && stamp.attributes.run_id.is_none()
        }) else {
            return Ok(None);
        };
        if let Some(session) = session {
            let Some(scope) = session.launch.scope.as_ref().filter(|scope| {
                same_principal(&scope.owner, &stamp.owner) && scope.scope_ref == stamp.scope_ref
            }) else {
                return Ok(None);
            };
            if !session.live_folder.as_ref().is_some_and(|folder| {
                !folder.detached
                    && folder.belongs_to(scope)
                    && folder.scope.epoch >= stamp.scope_epoch
            }) {
                return Err(Refusal::transient(
                    "the scope's folder change is not recorded yet",
                ));
            }
            if !self.folder_changes.waits(reference) {
                return Ok(None);
            }
        }
        let gate = self.send_mutex(reference).try_lock_owned().map_err(|_| {
            Refusal::transient("a message may still be starting in the earlier folder")
        })?;
        if let Some(folder) = session.and_then(|session| session.live_folder.as_ref()) {
            self.folder_changes.confirmed(reference, folder.scope.epoch);
        }
        Ok(Some(gate))
    }

    pub fn set_follows_folder(&self, on: bool) {
        self.follows_folder.store(on, Ordering::Relaxed);
    }

    pub(crate) fn follows_folder(&self) -> bool {
        self.follows_folder.load(Ordering::Relaxed)
    }

    /// Keep a final refusal without creating a send, run or message. Each send has
    /// its own answer key, so removing temporary plugin replies keeps the refusal.
    pub(super) fn keep_folder_refusal(
        &self,
        reference: &str,
        send: &str,
        fields: &BTreeMap<String, String>,
        refusal: Refusal,
    ) -> Result<Refusal, Refusal> {
        if let Some(detail) = missing_detail(&refusal) {
            self.store.write(reference, |tx| {
                tx.keep_request_answer(
                    &refusal_route(send),
                    REFUSAL_ANSWER,
                    &serde_json::json!({"fields": fields, "detail": detail}),
                    None,
                    None,
                    self.now(),
                )
            })?;
        }
        Ok(super::causes::unrecorded_send(refusal))
    }

    pub(super) fn replay_folder_refusal(
        &self,
        reference: &str,
        send: &str,
        fields: &BTreeMap<String, String>,
    ) -> Result<Option<Refusal>, Refusal> {
        let Some(answer) = self.store.snapshot(reference, |tx| {
            tx.request_answer(&refusal_route(send), REFUSAL_ANSWER, None, None)
        })?
        else {
            return Ok(None);
        };
        let recorded = serde_json::from_value(answer["fields"].clone())
            .map_err(|why| Refusal::transient(&why.to_string()))?;
        if let Some(field) = super::send::reused_field(&recorded, fields) {
            return Ok(Some(Refusal::new(
                cortexkit_role_llm_runner::errors::SEND_ID_REUSE,
                "send_id was used for a different send",
                Some(serde_json::json!({"field": field})),
            )));
        }
        Ok(answer["detail"]["path"]
            .as_str()
            .map(|path| super::causes::unrecorded_send(missing(path))))
    }

    /// Ask without a session lock. Only an owner-opened route can replace the daemon question.
    /// Return the live stamp even if its directory cannot be opened. `recorded` is the chat's
    /// folder so far: if the scope only spells that same folder another way, for example through
    /// a link, the answer keeps the recorded spelling, and nothing moves.
    pub(super) async fn folder_at_start(
        &self,
        recorded: Option<&str>,
        scope: Option<&SessionScope>,
        stored: Option<&EpochFolder>,
        owner_route: Option<&Binding>,
    ) -> (FolderRule, Option<EpochFolder>) {
        let Some(scope) = scope.filter(|_| self.follows_folder()) else {
            return (FolderRule::NoRule, None);
        };
        let prior = stored.filter(|stored| stored.belongs_to(scope));
        let known = prior.filter(|old| !old.detached && old.scope.epoch >= scope.epoch);
        let mut seen =
            match owner_route.and_then(|route| EpochFolder::from_owner_route(scope, route)) {
                Some(seen) => Some(seen),
                None => match self
                    .daemon_upgrade
                    .scopes
                    .described(&scope.owner, &scope.scope_ref)
                    .await
                {
                    Ok(answer) if answer.owner_synced && answer.live.is_none() => {
                        return (FolderRule::Ended, None);
                    }
                    Ok(answer) => answer
                        .live
                        .as_ref()
                        .and_then(|stamp| EpochFolder::from_stamp(scope, stamp)),
                    Err(_) => None,
                },
            };
        if let (Some(new), Some(old)) = (&mut seen, prior) {
            new.needs_folder |= old.needs_folder || old.workdir.is_some();
        }
        let epoch = match (&seen, known) {
            (Some(new), Some(old)) if old.scope.epoch >= new.scope.epoch => old,
            (Some(new), _) => new,
            (None, Some(old)) => old,
            (None, None) => return (FolderRule::Unknown, None),
        };
        let rule = match epoch.workdir.as_deref() {
            None if epoch.needs_folder || seen.as_ref().is_some_and(|s| s.needs_folder) => {
                FolderRule::Unknown
            }
            None => FolderRule::NoRule,
            Some(path) => match open_folder(path, recorded).await {
                Some(path) => FolderRule::Here(path),
                None => FolderRule::Missing(path.to_owned()),
            },
        };
        (rule, seen)
    }

    pub(super) fn can_change_folder(
        &self,
        reference: &str,
        session: &SessionRecord,
    ) -> Result<bool, Refusal> {
        if self.check_move_write(reference).is_err()
            || session.history_intake_open
            || self.intake_scheduled(reference)
            || self.host_drain_phase(session).is_some()
        {
            return Ok(false);
        }
        let (runs, sends) = self.store.snapshot(reference, |tx| {
            Ok((
                tx.live_runs_on::<RunRecord>(&session.lineage)?,
                tx.live_sends_on::<SendRecord>(&session.lineage)?,
            ))
        })?;
        if runs.iter().any(|run| {
            run.state == "active" || run.is_waiting_for_restart() || run.is_spend_paused()
        }) {
            return Ok(false);
        }
        for send in sends {
            let resumed = send
                .ordered
                .as_ref()
                .is_some_and(|order| order.pi_resume.is_some());
            if resumed && !runs.iter().any(|run| run.run_id == send.run_id) {
                continue;
            }
            if resumed
                || self.delivery_offer_in_flight(&send.delivery_id)
                || self
                    .receipts
                    .record(&DeliveryId(send.delivery_id))
                    .map_err(|why| Refusal::transient(&why.to_string()))?
                    .is_some_and(|receipt| {
                        matches!(
                            receipt.state,
                            ReceiptState::HandedToHost
                                | ReceiptState::OutcomeUnknown
                                | ReceiptState::Landed { .. }
                        )
                    })
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Called only with the send gate held. An older host observation cannot hand
    /// over a prompt while the file and its recorded locator are being changed.
    pub(super) async fn prepare_workdir(
        &self,
        reference: &str,
        guard: &mut Option<SessionGuard>,
        binding: Option<&Binding>,
        session: &SessionRecord,
        launch: bool,
    ) -> Result<FolderStart, Refusal> {
        if !self.follows_folder() || session.launch.scope.is_none() {
            return Ok(FolderStart::Ready(None));
        }
        let (mut rule, seen) = self
            .session_io_host(
                reference,
                guard,
                self.folder_at_start(
                    Some(&session.launch.project_root),
                    session.launch.scope.as_ref(),
                    session.live_folder.as_ref(),
                    binding,
                ),
            )
            .await?;
        let mut current = Box::new(
            self.session(reference)?
                .ok_or_else(|| Refusal::transient("session record missing"))?,
        );
        if rule == FolderRule::NoRule && session.live_folder.is_none() {
            rule = FolderRule::Unknown;
        }
        if current.live_folder != session.live_folder
            && current.live_folder.as_ref().is_some_and(|latest| {
                seen.as_ref()
                    .is_none_or(|seen| seen.scope.epoch < latest.scope.epoch)
            })
        {
            return Ok(FolderStart::Waiting);
        }
        if let Some(seen) = seen {
            let mut folder = current.live_folder.clone();
            let later = current
                .launch
                .scope
                .as_ref()
                .is_some_and(|scope| scope.epoch < seen.scope.epoch)
                .then(|| seen.scope.clone());
            seen.clone().remember_in_chat(&mut folder);
            if folder != current.live_folder || later.is_some() {
                // A move freezes the record, not what the runner learns about the scope.
                if let Ok(_write) =
                    self.move_activity(reference, crate::agent_data::freeze::Work::Write)
                {
                    self.folder_changes.note(
                        reference,
                        current.live_folder.as_ref(),
                        folder.as_ref(),
                    );
                    current.live_folder = folder;
                    if let Some(later) = &later {
                        current.launch.scope = Some(later.clone());
                    }
                    self.store.write(reference, |tx| {
                        if let Some(later) = &later {
                            for mut run in tx.live_runs_on::<RunRecord>(&current.lineage)? {
                                run.scope = Some(later.clone());
                                tx.put_run(&run.run_id, &run)?;
                            }
                        }
                        tx.put_session(&current, self.now())
                    })?;
                    if later.is_some() {
                        self.rescope_lane(reference);
                    }
                } else {
                    self.note_live_epoch(reference, later.as_ref(), Some(seen));
                }
            }
        }
        match rule {
            FolderRule::NoRule => Ok(FolderStart::NoRule),
            FolderRule::Unknown => Ok(FolderStart::Unknown),
            FolderRule::Ended => Ok(FolderStart::Ended),
            FolderRule::Missing(path) => Err(missing(&path)),
            FolderRule::Here(path) if path == current.launch.project_root => {
                Ok(FolderStart::Ready(None))
            }
            FolderRule::Here(path) => {
                if self.can_change_folder(reference, &current)?
                    && self
                        .replace_workdir(reference, guard, &mut current, &path, launch)
                        .await?
                {
                    Ok(FolderStart::Ready(Some(current)))
                } else {
                    Ok(FolderStart::Waiting)
                }
            }
        }
    }

    async fn replace_workdir(
        &self,
        reference: &str,
        guard: &mut Option<SessionGuard>,
        session: &mut SessionRecord,
        path: &str,
        launch: bool,
    ) -> Result<bool, Refusal> {
        // The empty key is not a run id. It reserves host replacement while the
        // session lock is released to stop the program and place its files.
        let Some(_flight) = self.route_preflight((reference.to_owned(), String::new())) else {
            return Ok(false);
        };
        let _move = self.move_activity(reference, crate::agent_data::freeze::Work::Write)?;
        let host = self.host_for(session)?.clone();
        if let Some(native) = &session.host {
            use super::host::HostState;
            use thalamus_harness::read_surface::ReadError;
            let state = self
                .session_io_host(reference, guard, host.state(&session.key, &native.id))
                .await?;
            let stop = match state {
                Ok((HostState::Busy | HostState::Unknown, _)) => return Ok(false),
                Err(ReadError::SessionGone) => false,
                Err(why) => {
                    tracing::warn!(target: "runner", session = reference, ?why, "could not inspect the host before changing working folders");
                    return Err(Refusal::transient(
                        "the host is not ready to change working folders",
                    ));
                }
                Ok(_) => true,
            };
            if !self.can_change_folder(reference, session)? {
                return Ok(false);
            }
            if stop {
                self.session_io_host(reference, guard, host.stop(&session.key, &native.id))
                    .await?
                    .map_err(|why| placement_failed(reference, why))?;
            }
        }
        let placed = self
            .session_io_host(
                reference,
                guard,
                host.move_workdir(reference, session, Path::new(path)),
            )
            .await?
            .map_err(|why| placement_failed(reference, why))?;
        let now = self.now();
        let old = session.launch.project_root.clone();
        *session = self.store.write(reference, |tx| {
            let mut record = tx
                .session::<SessionRecord>()?
                .ok_or(rusqlite::Error::InvalidQuery)?;
            if record.lineage != session.lineage || record.launch.project_root != old {
                return Err(rusqlite::Error::InvalidQuery);
            }
            record.project_root = path.to_owned();
            record.launch.project_root = path.to_owned();
            if let Some(place) = placed.place {
                record.content = Some(place.content);
                record.launch.private_host_paths = place.private_host_paths;
            }
            tx.put_session(&record, now)?;
            crate::agent_data::receive::replace_folder(
                tx.tx,
                reference,
                path,
                record.launch.private_host_paths.as_ref(),
                placed.journal_header_bytes,
            )?;
            Ok(record)
        })?;
        self.forget_chat(reference, false);
        if let Some(cleanup) = placed.after_commit {
            self.session_io_host(reference, guard, tokio::task::spawn_blocking(cleanup))
                .await?
                .map_err(|_| Refusal::transient("could not finish the working folder change"))?;
        }
        if !launch {
            return Ok(true);
        }
        let before = Box::new(session.clone());
        self.session_io_host(reference, guard, self.relaunch(reference, session))
            .await?
            .map_err(|failure| Refusal::transient(&failure.to_string()))?;
        session.parked = false;
        session.relaunch_failure = None;
        *session = self
            .write_patch(
                reference,
                &super::record_patch::RecordPatch::between(&before, session),
                |_, _| Ok(()),
            )?
            .ok_or_else(|| Refusal::transient("session record missing"))?
            .0;
        Ok(true)
    }

    pub(super) fn replacing_workdir(&self, reference: &str) -> bool {
        self.follows_folder()
            && self
                .route_preflights
                .lock()
                .unwrap()
                .contains(&(reference.to_owned(), String::new()))
    }

    /// Whether a start in this pass may first move the chat to its project's folder, which
    /// needs the send gate.
    pub(super) fn starts_may_move(&self, session: &SessionRecord) -> bool {
        self.follows_folder()
            && session.launch.scope.is_some()
            && NO_FOLDER_STARTS.try_with(|_| ()).is_err()
    }

    pub(super) async fn queued_workdir_ready(
        &self,
        reference: &str,
        guard: &mut Option<SessionGuard>,
        session: &SessionRecord,
        send: &SendRecord,
    ) -> Result<bool, Refusal> {
        if !self.follows_folder() || session.launch.scope.is_none() {
            return Ok(true);
        }
        let run = self
            .store
            .snapshot(reference, |tx| tx.run_state::<RunRecord>(&send.run_id))?;
        if !run.is_some_and(|run| run.state == "pending" && run.send_id == send.send_id) {
            return Ok(true);
        }
        if NO_FOLDER_STARTS.try_with(|_| ()).is_ok() {
            self.wake.notify_one();
            return Ok(false);
        }
        match self
            .prepare_workdir(reference, guard, None, session, true)
            .await
        {
            Ok(FolderStart::Ready(None) | FolderStart::NoRule) => Ok(true),
            Ok(FolderStart::Ready(Some(_))) => {
                // This pass read from the old host. Let the next one build the handover
                // from the replacement host rather than reusing its request.
                self.wake.notify_one();
                Ok(false)
            }
            Ok(FolderStart::Ended) => {
                if let Some(scope) = &session.launch.scope {
                    self.daemon_upgrade.scopes.start_waits_for_live(scope);
                }
                Ok(false)
            }
            Ok(FolderStart::Unknown | FolderStart::Waiting) => Ok(false),
            Err(refusal) => {
                if let Some(detail) = missing_detail(&refusal) {
                    let mut error = RunError::new("permanent", &refusal.message, INVALID_PARAMS)
                        .with_reason("folder_missing");
                    error.detail = Some(detail.clone());
                    self.end_run_before_delivery(
                        reference,
                        &send.run_id,
                        REASON_START_REFUSED,
                        error,
                    )?;
                    self.wake.notify_one();
                } else {
                    self.host_waiting(reference, Some("host_start_failed"))?;
                }
                Ok(false)
            }
        }
    }
}

pub(super) enum FolderStart {
    Ready(Option<Box<SessionRecord>>),
    NoRule,
    Waiting,
    Ended,
    Unknown,
}

/// `path` if it opens as a folder, or `recorded` if that names the same one.
async fn open_folder(path: &str, recorded: Option<&str>) -> Option<String> {
    let (path, recorded) = (path.to_owned(), recorded.map(str::to_owned));
    let open = tokio::task::spawn_blocking(move || {
        std::fs::read_dir(&path).ok()?;
        let same = |recorded: &String| {
            *recorded == path
                || std::fs::canonicalize(&path)
                    .is_ok_and(|place| std::fs::canonicalize(recorded).is_ok_and(|at| at == place))
        };
        Some(recorded.filter(same).unwrap_or(path))
    });
    let looked = tokio::time::timeout(super::send::folder::LOOK_TIME, open).await;
    looked.ok()?.ok()?
}

fn placement_failed(reference: &str, why: crate::Error) -> Refusal {
    tracing::warn!(target: "runner", session = reference, %why, "the host could not change working folders");
    let refusal = Refusal::from(why);
    if refusal.detail.is_some() {
        return refusal;
    }
    Refusal::transient("the host could not start in the working folder")
}

#[cfg(test)]
mod tests;
