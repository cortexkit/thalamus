//! Chats whose harness data are being brought back from the backup
//! ([`crate::agent_streams::bring_back`]), as the runner's callers meet them: every read and
//! send is refused with a code that may be repeated, and the chat somebody asks for goes
//! ahead of the others.

use super::SessionRecord;
use super::{ops, Binding, Refusal, Runner};
use crate::agent_data::freeze::{Activity, Frozen, ReturnWrites, Returning, Stage};
use crate::agent_data::receive::named;
use crate::agent_streams::sources::Source;
use cortexkit_role_agent_data::errors::RefusalCode;
use std::path::Path;
use std::sync::{Arc, Mutex};
use subc_protocol::Principal;

mod choose_folder;

/// What a waiting chat still answers: the runner's own records of a send, and its deletion.
const ANSWERED: &[&str] = &[
    ops::ROLE_DESCRIBE,
    ops::SESSION_SEND_STATUS,
    ops::SEND_STATUS,
    ops::SESSION_RELEASE,
];

/// The code of a chat whose data are there but couldn't be taken in.
const INTAKE_FAILED: &str = "session_intake_failed";

/// Where a chat that is brought back belongs.
#[derive(Debug, PartialEq, Eq)]
pub enum Placed {
    /// Its record names its places on this computer.
    Here,
    /// No folder on this computer is known for it. It was in this one.
    NoFolder(String),
}

/// The waiting chats that somebody asked for, in that order.
#[derive(Default)]
pub(super) struct Asked {
    order: Mutex<Vec<String>>,
    wake: Arc<tokio::sync::Notify>,
}

/// The code of a refusal to write back the data of a chat that is over.
pub(crate) const CHAT_DELETED: &str = "agent_stream_chat_deleted";

impl Runner {
    /// Refuse `method` on a chat that is being brought back, and let that chat jump ahead.
    /// Asked before a host is started or a lock is taken. Any other chat pays one look into
    /// memory.
    pub(super) fn check_returning(&self, binding: &Binding, method: &str) -> Result<(), Refusal> {
        if ANSWERED.contains(&method) {
            return Ok(());
        }
        let Ok(reference) = binding.session_ref() else {
            return Ok(());
        };
        let gate = &self.store.cuts.gate;
        if gate.returning(&reference).is_none() {
            return Ok(());
        }
        self.ask_for_returning(&reference);
        gate.check_served(&reference).map_err(Into::into)
    }

    /// Somebody asks for the waiting chat `reference`: it jumps ahead.
    pub(super) fn ask_for_returning(&self, reference: &str) {
        let mut order = self.returning.order.lock().unwrap();
        if !order.iter().any(|asked| asked == reference) {
            order.push(reference.to_owned());
        }
        drop(order);
        self.returning.wake.notify_one();
    }

    /// Whether the chat's harness data are missing and still waited for. Nothing may write
    /// to its stream then.
    pub fn is_returning(&self, reference: &str) -> bool {
        self.store.cuts.gate.returning(reference).is_some()
    }

    /// Whether a move is bringing the waiting chat here, from its first `import` until it is
    /// activated or aborted.
    pub(crate) fn is_arriving(&self, reference: &str) -> bool {
        self.store.cuts.gate.arriving(reference)
    }

    /// Whether `path`, which a chat's record names, lies outside the module's data folder. The
    /// record of a chat that was over when its computer's backup was made keeps the paths of
    /// that computer, and whatever lies there on this one isn't the module's to delete.
    pub(crate) fn outside_data(&self, path: &Path) -> bool {
        let Some(root) = self.harness_move_root.get() else {
            return false;
        };
        !path.starts_with(root)
            && !std::fs::canonicalize(root).is_ok_and(|root| path.starts_with(root))
    }

    /// The runner's store.
    pub(crate) fn db(&self) -> &cortexkit_store::SqliteStore {
        &self.store.cuts.db
    }

    pub(crate) fn returning_asked(&self) -> Vec<String> {
        self.returning.order.lock().unwrap().clone()
    }

    /// `reference`'s turn has come. Who still wants it asks again.
    pub(crate) fn returning_taken(&self, reference: &str) {
        let mut order = self.returning.order.lock().unwrap();
        order.retain(|asked| asked != reference);
    }

    pub(crate) fn returning_wake(&self) -> Arc<tokio::sync::Notify> {
        self.returning.wake.clone()
    }

    pub(crate) fn set_returning(&self, reference: &str, why: Returning) {
        let elsewhere = matches!(why, Returning::Elsewhere(_));
        self.store.cuts.gate.set_returning(reference, why);
        if elsewhere {
            // Ends the subscriptions that are open on it.
            self.store.window_changed(reference);
        }
    }

    /// Close a chat that nobody waited for while its harness data are written back.
    pub(crate) fn begin_returning(&self, reference: &str) {
        self.store.cuts.gate.begin_returning(reference);
    }

    /// Close a chat until its missing harness data are back. So far it was open, and the
    /// module only asked on which computer its agent lives. `false` while the chat is in use,
    /// or when nobody asks that about it.
    pub(crate) fn close_until_back(&self, reference: &str) -> Result<bool, crate::Error> {
        use crate::agent_streams::bring_back;
        let gate = &self.store.cuts.gate;
        let mut held = false;
        let closed = self.db().with_conn_fenced(|tx| {
            if self.is_arriving(reference) || !bring_back::checking(tx, reference)? {
                return Ok(false);
            }
            held = gate.hold_for_restore(reference, Returning::Restoring);
            if held {
                bring_back::start_checked_recovery(tx, reference)?;
            }
            Ok(held)
        });
        if held && closed.is_err() {
            gate.returned(reference);
        }
        Ok(closed?)
    }

    pub(crate) fn reopen_from_backup(
        &self,
        reference: &str,
        closed: &crate::agent_data::cuts::Closed,
    ) -> Result<bool, crate::Error> {
        use crate::agent_data::cuts;
        let gate = &self.store.cuts.gate;
        let mut held = false;
        let opened = self.db().with_conn_fenced(|tx| {
            if self.is_arriving(reference)
                || !crate::agent_streams::bring_back::checking(tx, reference)?
                || cuts::closed(tx, reference)?.as_ref() != Some(closed)
                || crate::agent_data::receive::staged_by(tx, reference)?.is_some()
            {
                return Ok(false);
            }
            let wanted = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_session WHERE session_ref=?1
                 AND json_extract(record,'$.released') IS NULL
                 AND json_extract(record,'$.expired_at') IS NULL)",
                [reference],
                |row| row.get::<_, bool>(0),
            )?;
            if !wanted {
                return Ok(false);
            }
            // Install the wait before removing the freeze, so no send can enter before intake.
            gate.begin_returning(reference);
            held = true;
            cuts::open_closed(tx, reference, closed)?;
            crate::agent_streams::bring_back::start_checked_recovery(tx, reference)?;
            Ok(true)
        });
        match opened {
            Ok(true) => {
                gate.thaw(&closed.cut, [reference]);
                Ok(true)
            }
            Ok(false) => Ok(false),
            Err(error) => {
                if held {
                    gate.returned(reference);
                }
                Err(error.into())
            }
        }
    }

    /// Hold the chat for the work that writes its harness data back. Refused for one that was
    /// deleted or ended meanwhile: what the person deleted must not lie on the disk again. No
    /// deletion begins while the answer is held.
    pub(crate) fn enter_return(&self, reference: &str) -> Result<Activity, Refusal> {
        let activity = self.store.cuts.gate.enter_return(reference)?;
        let record = self.session(reference)?;
        if record.is_none_or(|record| record.released.is_some() || record.expired_at.is_some()) {
            return Err(Refusal::new(
                CHAT_DELETED,
                "the chat was deleted, so its data aren't written back",
                None,
            ));
        }
        Ok(activity)
    }

    /// The folder on this computer that a chat which is brought back works in: the first of
    /// these that is a directory here.
    /// A folder the person chose for the chat comes first. Otherwise try:
    /// 1. The folder of its scope, which its owner registered with the daemon for this
    ///    computer. The scope's epoch may be any: it rises when the folder is chosen anew.
    /// 2. An approved folder of its project, chosen by the same rule as for a move.
    /// 3. The recorded folder, which is this computer's when only its data were lost.
    async fn returning_folder(
        &self,
        session: &SessionRecord,
        chosen: Option<&str>,
    ) -> Result<Option<String>, (String, String)> {
        if let Some(chosen) = chosen {
            return match self.valid_return_folder(session, Path::new(chosen)).await {
                Ok(folder) if folder == chosen => Ok(Some(folder)),
                Ok(_) => Ok(None),
                Err(why) if why.code == "folder_missing" => Ok(None),
                Err(why) => Err((why.code, why.message)),
            };
        }
        let recorded = &session.project_root;
        // The recorded spelling stays when it names the same folder.
        let here = |path: &str| -> Option<String> {
            let found = std::fs::canonicalize(path).ok().filter(|it| it.is_dir())?;
            match std::fs::canonicalize(recorded) {
                Ok(same) if same == found => Some(recorded.clone()),
                _ => found.to_str().map(str::to_owned),
            }
        };
        if let Some(scope) = &session.launch.scope {
            let live = self
                .daemon_upgrade
                .scopes
                .live(&scope.owner, &scope.scope_ref)
                .await
                .map_err(|_| {
                    (
                        "unavailable".to_owned(),
                        "it isn't known yet in which folder the chat's scope works".to_owned(),
                    )
                })?;
            let folder = live.and_then(|stamp| here(stamp.workdir.as_deref()?));
            if folder.is_some() {
                return Ok(folder);
            }
        }
        let agent = session.launch.agent.as_deref();
        let agent = agent.filter(|_| crate::agent_streams::is_agent_head(session));
        let scope = session.launch.scope.as_ref();
        let project = scope.and_then(|scope| scope.project_id.as_deref());
        if let Some(receiver) = self
            .move_receiver
            .get()
            .filter(|_| agent.or(project).is_some())
        {
            let found = match (agent, project) {
                (Some(agent), _) => receiver.agent_folder(agent, Path::new(recorded)).await,
                (None, project) => {
                    receiver
                        .project_folder(project.unwrap_or_default(), Path::new(recorded))
                        .await
                }
            };
            match found {
                Ok(found) => {
                    let folder = here(&found.path);
                    if folder.is_some() {
                        return Ok(folder);
                    }
                }
                Err(error) if error.code == RefusalCode::Unavailable => return Err(named(error)),
                Err(error) => {
                    tracing::debug!(target: "runner", agent, project, why = %error.message,
                        "the project names no folder for a chat that is brought back");
                }
            }
        }
        Ok(here(recorded))
    }

    /// Give the waiting chat `reference` its places on this computer, before its data are
    /// written: the folder it works in ([`Self::returning_folder`]), and where its host keeps
    /// it ([`super::host::Host::place_here`]). Its record says so from then on, and a stop
    /// before the data are there is harmless: the next try finds the same places.
    pub(crate) async fn place_returning(
        &self,
        reference: &str,
    ) -> Result<Placed, (String, String)> {
        let refused = |refusal: Refusal| (refusal.code, refusal.message);
        let unavailable = |error: crate::Error| ("unavailable".to_owned(), error.to_string());
        let Some(session) = self.session(reference).map_err(refused)? else {
            return Ok(Placed::Here);
        };
        let chosen = self
            .db()
            .with_read(|conn| choose_folder::chosen(conn, reference))
            .map_err(|why| unavailable(why.into()))?;
        let Some(folder) = self.returning_folder(&session, chosen.as_deref()).await? else {
            return Ok(Placed::NoFolder(session.project_root));
        };
        let host = self.hosts.get(&session.harness).ok_or_else(|| {
            (
                "agent_stream_host_unavailable".to_owned(),
                format!("this module runs no {}", session.harness),
            )
        })?;
        let place = host
            .place_here(reference, &session, Path::new(&folder))
            .await?;
        let records_billing_owner = host.records_billing_owner();
        let same = session.content.as_ref() == Some(&place.content)
            && session.project_root == folder
            && session.launch.project_root == folder
            && session.launch.private_host_paths == place.private_host_paths;
        let placed = {
            let _writes = self
                .store
                .cuts
                .gate
                .write_return(reference, Stage::Places)
                .map_err(|frozen| refused(frozen.into()))?;
            let now = self.now();
            self.store
                .write(reference, |tx| {
                    if choose_folder::chosen(tx.tx, reference)? != chosen {
                        return Ok(false);
                    }
                    choose_folder::placing(tx.tx, reference)?;
                    if same {
                        return Ok(true);
                    }
                    let Some(mut record) = tx.session::<SessionRecord>()? else {
                        return Ok(false);
                    };
                    record.content = Some(place.content.clone());
                    record.project_root.clone_from(&folder);
                    record.launch.project_root.clone_from(&folder);
                    record
                        .launch
                        .private_host_paths
                        .clone_from(&place.private_host_paths);
                    // The list of what is billed names an owner for each folder that a host
                    // made itself. A chat gets its first such folder here if its host only
                    // read a file of the person's before.
                    if records_billing_owner && record.launch.owner_session.is_none() {
                        record.launch.owner_session = Some(record.session.clone());
                        record.launch.owner_principal = match &record.owner.principal {
                            Principal::Reserved { module_id } => Some(module_id.clone()),
                            Principal::Direct => Some(crate::MODULE_ID.to_owned()),
                            Principal::Unverified => None,
                        };
                    }
                    tx.put_session(&record, now)?;
                    crate::agent_data::receive::replace_folder(
                        tx.tx,
                        reference,
                        &folder,
                        place.private_host_paths.as_ref(),
                        None,
                    )?;
                    Ok(true)
                })
                .map_err(unavailable)?
        };
        if !placed {
            return Err((
                "unavailable".into(),
                "the chat's folder choice changed".into(),
            ));
        }
        if same {
            return Ok(Placed::Here);
        }
        // Its repair after the restore of the store is still to come (`settle_return`).
        self.forget_chat(reference, false);
        let from = session
            .content
            .as_ref()
            .and_then(Source::of)
            .map(|(source, _)| source);
        tracing::info!(target: "runner", session = %reference, %folder, recorded = %session.project_root, ?from,
            "a chat that comes back from the backup gets this computer's places");
        Ok(Placed::Here)
    }

    /// Make the waiting chat's data, about to be written, name the folder it works in now.
    pub(crate) fn fit_to_folder(&self, reference: &str, data: &mut Vec<u8>) {
        if let Ok(Some(session)) = self.session(reference) {
            if let Some(host) = self.hosts.get(&session.harness) {
                host.fit_to_folder(data, &session.project_root);
            }
        }
    }

    /// The harness data of the waiting chat are there. Take in what they hold beyond the
    /// restored index, and declare the chat to the reader of its usage, before anybody is let in
    /// ([`super::host::Host::take_in_stored`], [`super::host::Host::declare_returned`]).
    pub(crate) async fn settle_return(&self, reference: &str) -> Result<(), (String, String)> {
        let refused = |refusal: Refusal| (refusal.code, refusal.message);
        let intake = |error: crate::Error| (INTAKE_FAILED.to_owned(), error.to_string());
        let _writes = self
            .store
            .cuts
            .gate
            .write_return(reference, Stage::Intake)
            .map_err(|frozen| refused(frozen.into()))?;
        let Some(mut session) = self.session(reference).map_err(refused)? else {
            return Ok(());
        };
        if session.expired_at.is_some() || session.ended_reason.is_some() {
            return Ok(());
        }
        {
            // A chat on a shared server is compared with the server's history first, which
            // marks the calls of messages this index lacks as never to be sent again.
            let mut guard = Some(self.lock(reference).await);
            session = self
                .repair_restored(reference, session, &mut guard)
                .await
                .map_err(intake)?;
        }
        let host = self.host_for(&session).map_err(intake)?;
        host.take_in_stored(self, reference, &session)
            .await
            .map_err(intake)?;
        host.declare_returned(self, reference, &session)
            .await
            .map_err(|error| ("return_billing_unavailable".to_owned(), error.to_string()))
    }

    /// What the callers of a waiting chat are told, without asking for the chat.
    #[cfg(test)]
    pub(crate) fn check_returning_for_test(&self, reference: &str) -> Refusal {
        let refused = self.store.cuts.gate.check_served(reference);
        refused.unwrap_err().into()
    }

    /// Close the listed chats, as opening the runner does.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn close_returning_for_test(&self) {
        for (session, why) in crate::agent_streams::bring_back::waiting(self.db()).unwrap() {
            self.store.cuts.gate.wait_for_test(&session, why);
        }
    }

    /// Put a record like that of the chat `like` into the store, as a restore from the backup
    /// does: chat `reference`, with its data missing at `content`, is in use on a computer
    /// named "Example".
    #[cfg(any(test, feature = "test-seams"))]
    pub fn restore_elsewhere_for_test(
        &self,
        like: &str,
        reference: &str,
        session: &str,
        content: super::store::harness_content::ContentLocator,
    ) {
        let mut record = self.session(like).unwrap().unwrap();
        record.session = session.to_owned();
        record.harness = content.harness().to_owned();
        let (_, native) = crate::agent_streams::sources::Source::of(&content).unwrap();
        record.launch.native_id = Some(thalamus_harness::contract::NativeSessionId(native));
        record.content = Some(content);
        record.host = None;
        record.launch.agent = Some("agent-1".into());
        let record = serde_json::to_string(&record).unwrap();
        self.db()
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO harness_runner_session VALUES (?1,?2,1)",
                    [reference, &record],
                )?;
                tx.execute(
                    "INSERT INTO harness_runner_bring_back(session_ref,state,used_at_ms,reason)
                     VALUES (?1,'elsewhere',1,'Example')",
                    [reference],
                )
            })
            .unwrap();
        self.close_returning_for_test();
    }

    /// Whether a deletion may end the chat's wait now.
    #[cfg(test)]
    pub(crate) fn may_delete_for_test(&self, reference: &str) -> bool {
        self.stop_returning(reference).is_ok()
    }

    /// Why a move of the chat keeps everything else out, if one does.
    pub(crate) fn moves(&self, reference: &str) -> Option<Frozen> {
        let refused = self.store.cuts.gate.check(reference).err()?;
        (!matches!(refused, Frozen::Returning(_))).then_some(refused)
    }

    /// The chat is being deleted. If it waits for its data, the answer lets the deletion be
    /// stored, and ends the wait after that ([`ReturnWrites::end_wait`]).
    pub(super) fn stop_returning(&self, reference: &str) -> Result<Option<ReturnWrites>, Refusal> {
        let stopped = self.store.cuts.gate.stop_returning(reference);
        stopped.map_err(Into::into)
    }

    /// The chat isn't waited for any more. It is recovered now, as after a restart: what its
    /// harness holds behind the index's last message is taken in.
    pub(crate) fn returned(&self, reference: &str) {
        self.store.cuts.gate.returned(reference);
        self.returning_taken(reference);
        self.observation_errors
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(reference);
        self.recover_again(reference);
    }
}
