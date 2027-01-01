//! Moves whose other side is another module: a chat that comes from its runner, and a chat of
//! this module that went to it.
//!
//! An import from another module reads the package first ([`super::fetch`]) and then goes the way
//! of every import: the same translation, list, staging and start. Only what the source's own
//! records say for a chat of this module comes from the package here ([`Elsewhere`]). Its move is
//! recorded with the new session, because the old one has no record in this store.
//!
//! No session is locked while the other module is asked. What keeps two imports into one new
//! session apart is a lock of their own, and an abort stops a running one through [`Running`].

use super::{
    border, calls, fetch, files::Files, moving, source, state, unavailable, waiting, Border, Chat,
    Direction, Elsewhere, Import, Intent, Leaving, Phase, Refusal, Runner, Served, Setup,
};
use crate::agent_data::cuts;
use crate::management::OpenModel;
use crate::runner::{
    from_backup,
    store::{closed_parts, sealed_moves},
    Binding,
};
use cortexkit_role_compaction::{
    move_list::MoveList, COMPACTION_ENTRY_SPEAKS_FOR_PROVIDES, COMPACTION_HOST_PARTS_PROVIDES,
};
use cortexkit_role_llm_runner::{
    errors::SealedHistoryRefusal,
    harness_move::Header,
    sealed::{check_parts, FreezeThrough, ImportRequest, SealedPart, SealedParts},
};
use serde_json::Value;
use std::{
    collections::HashMap,
    path::Path,
    sync::{Arc, Mutex},
};
use subc_protocol::Principal;
use uuid::Uuid;

/// The imports that read another module's package now, by the new session: the move of each, and
/// how to stop it.
#[derive(Default)]
pub(in crate::runner) struct Running(Mutex<HashMap<String, (String, Arc<tokio::sync::Notify>)>>);

impl Running {
    fn imports(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<String, (String, Arc<tokio::sync::Notify>)>> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn begin(&self, destination: &str, move_id: &str) -> RunningImport<'_> {
        let stop = Arc::new(tokio::sync::Notify::new());
        let import = (move_id.to_owned(), stop.clone());
        self.imports().insert(destination.to_owned(), import);
        RunningImport {
            running: self,
            destination: destination.to_owned(),
            stop,
        }
    }

    fn stop(&self, destination: &str, move_id: &str) {
        if let Some((_, stop)) = self
            .imports()
            .get(destination)
            .filter(|(running, _)| running == move_id)
        {
            stop.notify_one();
        }
    }
}

/// One entry of [`Running`], for as long as its import runs.
struct RunningImport<'a> {
    running: &'a Running,
    destination: String,
    stop: Arc<tokio::sync::Notify>,
}

impl Drop for RunningImport<'_> {
    fn drop(&mut self) {
        self.running.imports().remove(&self.destination);
    }
}

/// The folder, project, agent and owner of the new session, as the import's own route names them.
/// The package has none of them.
struct Place<'a> {
    folder: &'a str,
    project: Option<&'a str>,
    agent: &'a str,
    owner: &'a Principal,
}

impl<'a> Place<'a> {
    fn of(binding: &'a Binding) -> Result<Self, Refusal> {
        let stamp = binding.stamp.as_ref();
        let named = stamp.and_then(|stamp| {
            Some((
                stamp.workdir.as_deref()?,
                stamp.attributes.agent_id.as_deref()?,
                stamp.project_id.as_deref(),
            ))
        });
        let Some((folder, agent, project)) = named else {
            return Err(super::invalid(
                "the route of an import must have the scope of the agent and its folder",
            ));
        };
        Ok(Self {
            folder,
            project,
            agent,
            owner: binding.attested().ok_or_else(calls::not_permitted)?,
        })
    }
}

/// What the package says for the list and for the translation, once it fits the request.
fn facts(
    header: &Header,
    messages: &[(String, u64)],
    sealed: &SealedParts,
) -> Result<(source::ListFacts, u64), Refusal> {
    if header.sealed.as_ref() != Some(sealed) || check_parts(&sealed.parts).is_err() {
        return Err(calls::package_invalid("sealed_mismatch"));
    }
    // The other module may have given numbers to messages that are gone since the chat left
    // this one, so this module's own records can't stand in for a missing number.
    let list = source::ListFacts::of(header)?
        .ok_or_else(|| calls::package_invalid("invalid_tag_floor"))?;
    let border = sealed.parts.last().map(|part| &part.through);
    let cut = match list.cut() {
        None => 0,
        // A cut means that something is closed, and then a part has to say what.
        Some(_) if border.is_none() => return Err(calls::package_invalid("invalid_compaction")),
        Some(mid) => border
            .filter(|border| border.mid == mid)
            .map(|border| border.ordinal)
            .or_else(|| {
                let found = messages.iter().find(|(own, _)| own == mid);
                found.map(|(_, number)| *number)
            })
            // The view cuts at a message that is neither in use nor the last closed one.
            .ok_or_else(|| calls::package_invalid("invalid_compaction"))?,
    };
    Ok((list, cut))
}

impl Runner {
    /// Where imports read the packages of other modules. Without it none can be read.
    pub fn set_package_source(&self, source: Arc<dyn fetch::PackageSource>) {
        let _ = self.package_source.set(source);
    }

    /// One import at a time into a new session, and no abort while it runs.
    async fn import_lock(&self, destination: &str) -> tokio::sync::OwnedMutexGuard<()> {
        self.store.cuts.lock(&format!("import:{destination}")).await
    }

    /// `harness_move.import` of a package that another module wrote.
    pub(super) async fn import_elsewhere(
        &self,
        binding: &Binding,
        request: &ImportRequest,
        sealed: &SealedParts,
    ) -> Result<Value, Refusal> {
        let direction = Direction::for_target(&request.to)?;
        let destination = binding.session_ref()?;
        let place = Place::of(binding)?;
        let target_model = super::move_in::Model {
            provider: request.model.provider.clone(),
            model: request.model.model.clone(),
        };
        self.check_target_model(direction, &target_model)?;
        if !self.hosts.contains_key(direction.target()) {
            return Err(super::disabled_target(direction));
        }
        let root = self.move_root()?.to_owned();

        let _import = self.import_lock(&destination).await;
        let recorded = self.store.read(&destination, |tx| {
            state::at_destination(tx.tx, &destination)
        })?;
        if let Some(staged) = recorded {
            let same = staged.intent.elsewhere.as_ref().is_some_and(|from| {
                from.move_id == request.move_id
                    && from.package_id == request.package.package_id
                    && from.parts == sealed.parts
                    && crate::module_identity::same_principal(place.owner, &from.owner)
            });
            if !same || staged.intent.setup.model != target_model {
                return Err(moving());
            }
            // Everything but an unfinished translation needs nothing from the package.
            if !matches!(staged.phase, Phase::Building) {
                let _destination = self.send_gate(&destination).await;
                let chat = Chat {
                    reference: &destination,
                    leaving: place.leaving(&request.package.runner_module, None, self.now()),
                    newest: None,
                    head: None,
                };
                let recorded = (staged.phase, staged.ready);
                return self
                    .stage_and_publish(&chat, &staged.intent, recorded, None)
                    .await;
            }
        }

        let running = self.imports.begin(&destination, &request.move_id);
        let fetched = tokio::select! {
            fetched = self.fetch_package(&root, request, &binding.identity.session) => fetched?,
            () = running.stop.notified() => {
                return Err(unavailable("the move was aborted while its package was read"));
            }
        };
        let header = &fetched.header;
        let (list, cut) = facts(header, &fetched.messages, sealed)?;
        self.open_parts(&sealed.parts).await?;
        let package = source::Package {
            folder: fetched.folder().to_owned(),
            file: fetched.folder().join(super::package::PACKAGE),
            sha256: request.package.sha256.clone(),
            id: header.package_id.clone(),
            session_ref: header.source.session_ref.clone(),
            through: FreezeThrough::new(header.through.mid.clone(), header.through.source_entry),
            parts: sealed.parts.clone(),
            cut,
        };
        let model = OpenModel {
            provider: header.source.model.provider.clone(),
            id: header.source.model.model.clone(),
        };
        let written = u64::try_from(header.created_at_ms).unwrap_or_default();
        let mut leaving = place.leaving(&header.source.harness, Some(&model), written);
        // The chat's compaction provider knows the old session by this name alone.
        leaving.session = header.source_session().map_err(source::broken)?;
        let provider = list.compaction.clone();
        let provider = provider.as_ref();
        leaving.preset = provider.map(|item| item.preset.as_str());
        let elsewhere = Elsewhere {
            move_id: request.move_id.clone(),
            package_id: header.package_id.clone(),
            owner: place.owner.clone(),
            parts: sealed.parts.clone(),
            provider: provider.map(|item| item.provider.clone()),
        };

        let _destination = self.send_gate(&destination).await;
        let border = border::after_parts(&sealed.parts);
        let (intent, phase, ready) = self.record_elsewhere(
            &destination,
            (direction, &binding.identity.session, &target_model),
            border,
            leaving,
            elsewhere,
        )?;
        let chat = Chat {
            reference: &header.source.session_ref,
            leaving,
            newest: Some(&header.through.mid),
            head: None,
        };
        let import = Import {
            list: Some(list),
            package: Some(package),
        };
        self.stage_and_publish(&chat, &intent, (phase, ready), Some(&import))
            .await
    }

    async fn fetch_package(
        &self,
        root: &Path,
        request: &ImportRequest,
        session: &str,
    ) -> Result<fetch::Fetched, Refusal> {
        let source = self
            .package_source
            .get()
            .ok_or_else(|| fetch::PageError::Away("this runner reaches no other one".into()))?;
        let route = source.open(&request.package.runner_module, session).await?;
        fetch::fetch(route.as_ref(), root, &request.package).await
    }

    /// Record the move with its new session, or find the record of an earlier try that was
    /// stopped while it translated.
    fn record_elsewhere(
        &self,
        destination: &str,
        (direction, name, model): (Direction, &str, &super::move_in::Model),
        border: Border,
        leaving: Leaving<'_>,
        elsewhere: Elsewhere,
    ) -> Result<(Intent, Phase, Option<state::Ready>), Refusal> {
        self.store
            .cuts
            .db
            .with_conn_fenced(|tx| {
                if let Some(staged) = state::at_destination(tx, destination)? {
                    return Ok(Ok((staged.intent, staged.phase, staged.ready)));
                }
                if state::destination_held(tx, direction, destination)? {
                    let mut refusal = super::destination_held();
                    refusal.code = "harness_move_destination_not_fresh".into();
                    return Ok(Err(refusal));
                }
                let intent = Intent::new(
                    Uuid::new_v4(),
                    leaving,
                    direction,
                    Setup::of(leaving, model),
                    Some(name.to_owned()),
                );
                let mut intent = match intent {
                    Ok(intent) => intent,
                    Err(refusal) => return Ok(Err(refusal)),
                };
                intent.border = Some(border);
                intent.elsewhere = Some(elsewhere);
                let refs = super::source_refs(destination, direction.target())?;
                cuts::begin(tx, &intent.cut_id(), &refs, std::iter::empty())?;
                state::begin(
                    tx,
                    &intent,
                    &state::ImportKey {
                        session_ref: destination,
                        to: direction.target(),
                        model,
                        session_name: name,
                        through_mid: None,
                    },
                )?;
                Ok(Ok((intent, Phase::Building, None)))
            })
            .map_err(unavailable)?
    }

    /// Drop what `move_id` staged on `destination` from another module's package, also while
    /// the import still runs. Nothing there is fine.
    pub(super) async fn abort_elsewhere(
        &self,
        binding: &Binding,
        destination: &str,
        move_id: &str,
    ) -> Result<(), Refusal> {
        self.imports.stop(destination, move_id);
        let _import = self.import_lock(destination).await;
        let _destination = self.send_gate(destination).await;
        let staged = self
            .store
            .read(destination, |tx| state::at_destination(tx.tx, destination))?;
        let Some(staged) = staged.filter(|staged| {
            let from = staged.intent.elsewhere.as_ref();
            from.is_some_and(|from| {
                from.move_id == move_id
                    && binding.attested().is_some_and(|caller| {
                        crate::module_identity::same_principal(caller, &from.owner)
                    })
            })
        }) else {
            return Ok(());
        };
        let intent = &staged.intent;
        if matches!(staged.phase, Phase::Committed) || self.session(destination)?.is_some() {
            return Err(calls::started());
        }
        if self.store.read(destination, |tx| {
            state::has_installed_view(tx.tx, &intent.cut_id())
        })? {
            return Err(super::past_no_return());
        }
        let files = Files::new(self.move_root()?, intent, self.move_hosts.as_ref());
        self.remove_translation(
            destination,
            &files,
            intent,
            staged.ready.as_ref(),
            false,
            None,
        )
        .await
    }

    /// Delete the move list of a chat that came from another module and has started: nobody
    /// reads it any more, and no later release would take it along.
    pub(in crate::runner) fn drop_started_list(
        &self,
        intent: &Intent,
        ready: Option<&state::Ready>,
    ) {
        let (Some(_), Some(ready), Ok(root)) = (&intent.elsewhere, ready, self.move_root()) else {
            return;
        };
        let files = Files::new(root, intent, self.move_hosts.as_ref());
        if let Err(refusal) = files.remove_list(&ready.list) {
            tracing::warn!(reason = %refusal.message, "a used move list couldn't be deleted; the next start tries again");
        }
    }

    /// Finish what a stop left of imports from other modules, before the first call.
    pub(super) fn settle_imports(&self) {
        let Ok(root) = self.move_root() else { return };
        if let Err(error) = fetch::clean(root) {
            tracing::warn!(%error, "could not delete a half-read move package at startup");
        }
        let started = self
            .store
            .cuts
            .db
            .with_read(state::started_from_elsewhere)
            .unwrap_or_default();
        for (intent, ready) in started {
            self.drop_started_list(&intent, ready.as_ref());
        }
    }

    /// Refuse a list that gives a message an id which one of the closed messages in `parts`
    /// already has.
    pub(super) async fn check_new_ids(
        &self,
        parts: &[SealedPart],
        list: &MoveList,
    ) -> Result<(), Refusal> {
        let ids: Vec<String> = list
            .messages
            .iter()
            .map(|row| row.entry.mid.clone())
            .collect();
        match self.closed_id(parts, ids).await? {
            Some(mid) => Err(super::message_id_repeated(&mid)),
            None => Ok(()),
        }
    }

    /// The form in which the compaction provider `provider` gets entries, by what it declares
    /// now: the new session has had no Setup yet that would say it. The list is made once, so
    /// it is refused for now while the modules' declarations can't be read.
    pub(super) async fn compact_for(&self, provider: Option<&str>) -> Result<Served, Refusal> {
        let tools = self.plan_provider();
        let declares = async |capability: &str| match (&tools, provider) {
            (Some(tools), Some(provider)) => match tools.modules_providing(capability).await {
                Ok(modules) => Ok(modules.iter().any(|module| module == provider)),
                Err(error) => {
                    tracing::warn!(target: "runner", provider, capability, ?error,
                        "a moved chat's list waits: the modules' declarations can't be read");
                    Err(Refusal::transient(
                        "what the chat's compaction module takes can't be read now",
                    ))
                }
            },
            _ => Ok(false),
        };
        let speaks_for = declares(COMPACTION_ENTRY_SPEAKS_FOR_PROVIDES).await?;
        let host_parts = declares(COMPACTION_HOST_PARTS_PROVIDES).await?;
        Ok(Box::new(move |entry| {
            crate::neutral::session::compact_entry(entry, speaks_for, host_parts)
        }))
    }

    /// Confirm a matching departure, or leave for another module whose start we can't see.
    /// The caller holds the send gate, so replay and abort can't race this decision.
    pub(super) async fn leave_move_source(
        &self,
        reference: &str,
        move_id: &str,
        asked: &calls::Asked,
    ) -> Result<bool, Refusal> {
        let _guard = self.lock(reference).await;
        let Some(session) = self.session(reference)? else {
            return Ok(false);
        };
        let now = self.now();
        let gate = &self.store.cuts.gate;
        let answer = serde_json::json!({});
        let (left, reservation) = self
            .store
            .cuts
            .db
            .with_conn_fenced(|tx| {
                let (cut, last, new) = match sealed_moves::at_source(tx, reference)? {
                    Some(found) if found.move_id == move_id && found.left => {
                        from_backup::forget(tx, reference)?;
                        asked.answered(tx, &answer, now)?;
                        return Ok((true, None));
                    }
                    Some(found) if found.move_id == move_id => {
                        let Some(frozen) = found
                            .frozen
                            .filter(sealed_moves::Frozen::exported_elsewhere)
                        else {
                            return Ok((false, None));
                        };
                        let last = frozen
                            .sealed
                            .as_ref()
                            .and_then(|sealed| sealed.parts.last())
                            .map(|part| part.through.ordinal)
                            .or(frozen.through.map(|through| through.source_entry));
                        (found.cut, last, false)
                    }
                    None if from_backup::unchanged(tx, reference)? => {
                        let last = self
                            .store
                            .reading(tx, reference)
                            .closed_session()?
                            .and_then(|closed| {
                                closed
                                    .part
                                    .through()
                                    .or_else(|| closed.earlier.last().map(|part| &part.through))
                                    .map(|through| through.ordinal)
                            });
                        (Uuid::new_v4().simple().to_string(), last, true)
                    }
                    _ => return Ok((false, None)),
                };
                let busy = if gate.returning(reference).is_some() {
                    super::restored::durably_busy(tx, reference)?
                } else {
                    let hold = (!new).then_some(cut.as_str());
                    self.freeze_blocker(tx, reference, hold, waiting::Waiting::MayStay)?
                        .is_some()
                };
                if busy {
                    return Ok((false, None));
                }
                let Ok(reservation) = gate.reserve_for_left(&cut, &[reference]) else {
                    return Ok((false, None));
                };
                if new {
                    sealed_moves::begin(tx, &cut, move_id, reference)?;
                } else {
                    crate::agent_data::fences::remove(tx, &cut)?;
                }
                if let Some(last) = last {
                    closed_parts::leave(tx, reference, last)?;
                }
                waiting::end(tx, reference, now)?;
                crate::agent_streams::bring_back::forget(tx, reference)?;
                sealed_moves::mark_left(tx, &cut, now)?;
                let native = session.launch.native_id.as_ref();
                let native = native.map_or("", |native| native.0.as_str());
                cuts::begin(
                    tx,
                    &cut,
                    &super::source_refs(reference, &session.harness)?,
                    std::iter::once((reference, session.session.as_str(), native)),
                )?;
                asked.answered(tx, &answer, now)?;
                Ok((true, Some(reservation)))
            })
            .map_err(unavailable)?;
        if let Some(reservation) = reservation {
            reservation.committed();
            gate.returned(reference);
            crate::native_tools::retire_late_session(&self.ledger, reference);
            // The senders of what was still waiting hear that it is never delivered.
            self.wake.notify_one();
        }
        Ok(left)
    }

    /// Forget the move of a released session whose chat went to another module.
    pub(super) fn forget_left(&self, reference: &str) -> Result<(), Refusal> {
        let cut = self.store.read(reference, |tx| {
            let found = sealed_moves::at_source(tx.tx, reference)?;
            Ok(found.filter(|found| found.left).map(|found| found.cut))
        })?;
        let Some(cut) = cut else { return Ok(()) };
        self.remove_package_files(&cut)?;
        self.store
            .cuts
            .db
            .with_conn_fenced(|tx| {
                crate::agent_data::fences::remove(tx, &cut)?;
                tx.execute("DELETE FROM runner_move_cut WHERE cut_id=?1", [&cut])?;
                sealed_moves::forget(tx, &cut)?;
                sealed_moves::forget_replies(tx, reference)
            })
            .map_err(unavailable)?;
        self.store.cuts.gate.thaw(&cut, [reference]);
        self.store.cuts.gate.lift_hold(&cut, reference);
        Ok(())
    }
}

impl<'a> Place<'a> {
    /// The chat as a translation needs it, on `harness` of the other module.
    fn leaving(
        &self,
        harness: &'a str,
        model: Option<&'a OpenModel>,
        last_activity: u64,
    ) -> Leaving<'a> {
        Leaving {
            harness,
            session: "",
            project_root: self.folder,
            project: self.project,
            agent: Some(self.agent),
            owner: self.owner,
            model,
            preset: None,
            last_activity,
        }
    }
}

/// `session_not_frozen`: the session isn't held by this move, or its chat is still here.
pub(super) fn still_here() -> Refusal {
    calls::refusal(
        SealedHistoryRefusal::session_not_frozen(),
        "this move hasn't started a destination for the session",
    )
}
