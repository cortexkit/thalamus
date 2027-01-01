use super::{
    cuts::{self, Closed, Cuts, Return},
    parts, unavailable, value,
};
use crate::{
    agent_streams::{
        bring_back,
        door::{Digest, Door, DoorError, Transport},
        frame::FRAME_VERSION,
    },
    runner::store::closed_parts::carried::SealedHistory,
    runner_snapshot,
};
use cortexkit_role_agent_data::{
    describe::Formats,
    diverged::{DivergedEntry, DivergedReply, DivergedState},
    errors::{
        Detail, DigestMismatchDetail, ErrorBody, IncompatibleVersionDetail,
        ParticipantFailedDetail, RefusalCode,
    },
    import::{ImportReply, ImportedItem},
    refs::{is_session_ref, Ref, Refs},
    request::{CutRequest, Request},
    step::Step,
    EmptyReply,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

pub mod chat;
pub mod folder;
pub mod handoff;
pub mod host;
pub mod journal;
pub(crate) mod spool;
pub mod stage;

#[cfg(any(test, feature = "test-seams"))]
pub use folder::tests::{
    root as test_root, Inventory as TestInventory, WithoutFolders as TestWithoutFolders,
};
pub(crate) use folder::Registry;
pub use host::Host;
pub use host::{Connected, Server};
pub use journal::{FileHost, JournalHost};

/// Download a sealed cut and replay it exactly as `import` stages it, returning the
/// runner state that activation would install.
#[cfg(any(test, feature = "test-seams"))]
pub(crate) async fn sealed_runner_state(
    door: Arc<dyn Transport>,
    cut: &str,
    reference: &str,
    folder: &Path,
    kind: Kind,
) -> Result<Vec<u8>, ErrorBody> {
    let path = folder.join(format!("{cut}-{reference}"));
    let digest = stage::download(&Door::new(door), cut, reference, &path).await?;
    stage::replay(&path, &digest, kind)?.state.state_bytes()
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    #[default]
    OpenCode,
    Pi,
    ClaudeCode,
    Antigravity,
}

impl Kind {
    pub fn harness(self) -> &'static str {
        match self {
            Self::OpenCode => crate::runner::host::OPENCODE2,
            Self::Pi => crate::runner::host::PI,
            Self::ClaudeCode => crate::runner::host::CLAUDE_CODE,
            Self::Antigravity => crate::runner::host::ANTIGRAVITY,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::OpenCode => "OpenCode 2",
            Self::Pi => "Pi",
            Self::ClaudeCode => "Claude Code",
            Self::Antigravity => "Antigravity",
        }
    }

    fn ref_kind(self) -> &'static str {
        super::ref_kind(self.harness()).expect("every harness Kind names has a ref kind")
    }
}

pub struct Receiver {
    root: PathBuf,
    /// This module's data folder.
    data: PathBuf,
    door: Door<dyn Transport>,
    registry: Arc<dyn Registry>,
    opencode: Option<Arc<dyn Host>>,
    pi: Option<FileHost>,
    claude_code: Option<FileHost>,
    chats: Option<chat::ChatHost>,
    /// Why each harness names no version, as it was logged last: a move that waits asks again
    /// every few seconds.
    unknown_versions: std::sync::Mutex<BTreeMap<&'static str, String>>,
    #[cfg(feature = "test-seams")]
    after_return_cutoff: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Pending {
    pub folder: folder::Folder,
    pub native: String,
    pub agent: String,
    #[serde(default)]
    pub kind: Kind,
    // The local Pi journal may have a different first-line length from the cut.
    // Stream handoff needs both lengths to map the covered file offset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pi_header: Option<journal::PiHeaderLengths>,
    pub version: String,
    pub digest: Digest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closed: Option<Closed>,
    /// An equal cut was downloaded because there was no local journal to reopen.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub downloaded_reopen: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pi_paths: Option<crate::runner::host::PrivateHostPaths>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub billing_cut: Option<BillingCut>,
    /// A returning chat that is kept in a database: the database of the copy this computer
    /// closed, which lies in the folder the chat had here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closed_chat: Option<PathBuf>,
    /// What this table held for a chat that waits here while another computer has it: the
    /// receipt of the move that once brought it. An abort puts it back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous: Option<Receipt>,
}

/// A row of `runner_move_receive`, without the chat's name.
#[derive(Debug, Deserialize, Serialize)]
pub struct Receipt {
    cut: String,
    native: String,
    metadata: String,
    started: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BillingCut {
    Seq(u64),
    Bytes(u64),
}

impl Receiver {
    pub fn new(
        root: &Path,
        door: Arc<dyn Transport>,
        registry: Arc<dyn Registry>,
        opencode: Option<Arc<dyn Host>>,
    ) -> Self {
        Self {
            root: staging_root(root),
            data: root.to_owned(),
            door: Door::new(door),
            registry,
            opencode,
            pi: None,
            claude_code: None,
            chats: None,
            unknown_versions: Default::default(),
            #[cfg(feature = "test-seams")]
            after_return_cutoff: Default::default(),
        }
    }

    pub fn with_file_hosts(mut self, pi: Option<FileHost>, claude_code: Option<FileHost>) -> Self {
        self.pi = pi;
        self.claude_code = claude_code;
        self
    }

    /// The host that keeps each chat in a database of its own.
    pub fn with_chats(
        mut self,
        chats: Option<Arc<dyn crate::agent_streams::journal::ChatFolders>>,
    ) -> Self {
        self.chats = chats.map(chat::ChatHost);
        self
    }

    /// Run once after a file-return billing cutoff is on disk, before journal replacement.
    #[cfg(feature = "test-seams")]
    pub fn with_after_return_cutoff(mut self, hook: impl FnOnce() + Send + 'static) -> Self {
        *self.after_return_cutoff.get_mut().unwrap() = Some(Box::new(hook));
        self
    }

    pub(crate) fn door(&self) -> &Door<dyn Transport> {
        &self.door
    }

    pub(crate) async fn agent_folder(
        &self,
        agent: &str,
        former: &Path,
    ) -> Result<folder::Folder, ErrorBody> {
        folder::find(self.registry.as_ref(), agent, Some(former), &self.data).await
    }

    pub(crate) async fn project_folder(
        &self,
        project: &str,
        former: &Path,
    ) -> Result<folder::Folder, ErrorBody> {
        folder::of_project(self.registry.as_ref(), project, Some(former)).await
    }

    pub(crate) async fn agent_project(&self, agent: &str) -> Result<Option<String>, ErrorBody> {
        folder::agent_project(self.registry.as_ref(), agent).await
    }

    pub(crate) async fn project_has_folder(
        &self,
        project: &str,
        chosen: &Path,
    ) -> Result<bool, ErrorBody> {
        folder::project_folders(self.registry.as_ref(), project, Some(chosen))
            .await
            .map(|known| !known.folders.is_empty())
    }

    pub(crate) fn pi_paths(
        &self,
        key: &str,
        pending: &Pending,
    ) -> Result<crate::runner::host::PrivateHostPaths, ErrorBody> {
        if let Some(paths) = &pending.pi_paths {
            return Ok(paths.clone());
        }
        self.pi
            .as_ref()
            .ok_or_else(|| {
                failed(
                    "receiver_harness_missing",
                    "the receiver cannot start Pi heads",
                )
            })?
            .pi_paths(key)
    }

    /// The OpenCode 2 version this computer runs for moves: the running server's, or else
    /// what the configured executable reports. `None` when no OpenCode 2 host is
    /// configured here.
    async fn opencode_version(&self) -> Result<Option<String>, ErrorBody> {
        let Some(host) = &self.opencode else {
            return Ok(None);
        };
        if let Some(version) = host.running_version().await? {
            return Ok(Some(version));
        }
        host.probe_version().await.map(Some)
    }

    fn host(&self, kind: Kind) -> Result<&dyn Host, ErrorBody> {
        let host = match kind {
            Kind::OpenCode => self.opencode.as_deref(),
            Kind::Pi => self.pi.as_ref().map(|host| host as &dyn Host),
            Kind::ClaudeCode => self.claude_code.as_ref().map(|host| host as &dyn Host),
            Kind::Antigravity => self.chats.as_ref().map(|host| host as &dyn Host),
        };
        host.ok_or_else(|| {
            failed(
                "receiver_harness_missing",
                match kind {
                    Kind::Pi => "the receiver cannot start Pi heads: Pi is disabled or pi.hosted_heads is not configured".into(),
                    _ => format!("the receiver cannot start {} heads", kind.name()),
                },
            )
        })
    }

    pub(crate) async fn import(
        &self,
        runner: &crate::runner::Runner,
        cuts: &Cuts,
        request: &Request,
        req: &CutRequest,
    ) -> Result<Value, ErrorBody> {
        let id = req.cut_id.as_str();
        let result = self.stage(runner, cuts, request, req).await;
        if result.is_err() && matches!(cuts.status(id), Ok(Step::None)) {
            self.remove_files(id).await;
            runner.drop_arriving(id).await;
        }
        result
    }

    async fn stage(
        &self,
        runner: &crate::runner::Runner,
        cuts: &Cuts,
        request: &Request,
        req: &CutRequest,
    ) -> Result<Value, ErrorBody> {
        let id = req.cut_id.as_str();
        let is_part = |reference: &&Ref| parts::is_part(reference);
        let mut refs = Vec::with_capacity(req.refs.len());
        for reference in req.refs.iter().filter(|reference| !is_part(reference)) {
            let kind = check_ref(reference)?;
            self.host(kind)?;
            let key = import_key(cuts, &self.door, id, kind, reference).await?;
            refs.push((reference, kind, key));
        }
        let _gates = runner
            .move_receive_gates(refs.iter().map(|(_, _, key)| key.as_str()))
            .await;
        let mut staged = Vec::with_capacity(refs.len());
        let mut items = Vec::with_capacity(refs.len());
        if !refs.is_empty() {
            let mut keys = std::collections::BTreeSet::new();
            for (reference, _, key) in &refs {
                if !keys.insert(key) {
                    return Err(ErrorBody::new(
                        RefusalCode::InvalidRequest,
                        "more than one ref names the same session",
                    ));
                }
                let (going, occupied) = cuts
                    .db
                    .with_read(|conn| {
                        Ok((being_deleted(conn, key)?, unavailable_target(conn, key)?))
                    })
                    .map_err(cuts::store_error)?;
                if going {
                    return Err(still_deleted(&reference.r#ref));
                }
                if occupied {
                    return Err(held(&reference.r#ref));
                }
            }
            let keys: Vec<_> = refs.iter().map(|(_, _, key)| key.as_str()).collect();
            cuts.begin_arrival(id, &req.refs, &keys)?;
            for (reference, kind, key) in &refs {
                let kind = *kind;
                let raw = &reference.r#ref;
                let waits = arrives_at_waiting(cuts, key, raw)?;
                let host = self.host(kind)?.connect().await?;
                let version = host.version().await?;
                let path = self.path(id, key);
                let closed = cuts
                    .db
                    .with_read(|conn| kept_copy(conn, key))
                    .map_err(cuts::store_error)?;
                let pi_paths = if kind == Kind::Pi && closed.is_some() {
                    Some(closed_pi_paths(runner, key, raw)?)
                } else if kind == Kind::Pi && waits {
                    // The billing list may still name the chat's folder, and takes one per chat.
                    closed_pi_paths(runner, key, raw).ok()
                } else {
                    None
                };
                let closed_chat = if kind == Kind::Antigravity && closed.is_some() {
                    Some(closed_chat_file(runner, key, raw)?)
                } else {
                    None
                };
                if let Some(closed) = &closed {
                    let cut = self
                        .door
                        .cut_metadata(id, key)
                        .await
                        .map_err(door_refusal)?;
                    if return_mode(raw, closed, &cut)? == Return::Reopen
                        && reopens(closed, req)
                        && closed_present(runner, &host, key, raw, closed).await?
                    {
                        let Exact {
                            pi_header,
                            source,
                            root,
                            ..
                        } = check_exact(runner, cuts, key, raw, closed, None).await?;
                        if source.harness != kind.harness() {
                            return Err(held(raw));
                        }
                        check_version(kind, &source.host_version, &version)?;
                        let folder = self
                            .agent_folder(&source.agent_id, Path::new(&root))
                            .await?;
                        if folder.path != root {
                            return Err(held(raw));
                        }
                        let pending = Pending {
                            folder,
                            kind,
                            pi_header: pi_header.map(journal::PiHeaderLengths::unchanged),
                            native: closed.native.clone(),
                            agent: source.agent_id,
                            version: source.host_version,
                            digest: cut,
                            closed: Some(closed.clone()),
                            downloaded_reopen: false,
                            pi_paths,
                            billing_cut: None,
                            closed_chat,
                            previous: None,
                        };
                        if !host.target(key, &pending)?.present().await? {
                            return Err(held(raw));
                        }
                        items.push(ImportedItem::new(
                            key,
                            pending.digest.end,
                            &pending.digest.digest,
                        ));
                        staged.push((key, raw, pending, None));
                        continue;
                    }
                }
                let root = self.root.clone();
                let cut = root.join(id);
                stage::blocking(move || {
                    stage::mkdir(&root)?;
                    stage::mkdir(&cut)
                })
                .await?;
                let digest = stage::download(&self.door, id, key, &path).await?;
                let ParsedMove {
                    loaded,
                    former_folder,
                    restored_index,
                } = load(cuts, key, path, digest.clone(), kind, waits).await?;
                check_format(kind, &loaded.format, &version)?;
                parts::receive::check_own(loaded.needs_part.as_deref(), &req.refs)?;
                let folder = folder::find(
                    self.registry.as_ref(),
                    &loaded.source.agent_id,
                    former_folder.as_deref().map(Path::new),
                    &self.data,
                )
                .await?;
                let pi_header = if kind == Kind::Pi {
                    let file = loaded.journal().clone();
                    let path = folder.path.clone();
                    Some(stage::blocking(move || journal::pi_lengths(&file, &path)).await?)
                } else {
                    None
                };
                let mut pending = Pending {
                    folder,
                    kind,
                    pi_header,
                    native: loaded.native,
                    agent: loaded.source.agent_id,
                    version: loaded.source.host_version,
                    digest,
                    closed,
                    downloaded_reopen: false,
                    pi_paths,
                    billing_cut: None,
                    closed_chat,
                    previous: None,
                };
                let target = host.target(key, &pending)?;
                let present = target.present().await?;
                match &pending.closed {
                    Some(closed) if present && closed.native == pending.native => {
                        // If the digests match but the archive names a different cut,
                        // there is no proof that this is the copy the archive closed.
                        if return_mode(raw, closed, &pending.digest)? == Return::Reopen {
                            return Err(held(raw));
                        }
                        self.verify_closed_prefix(cuts, id, key, raw, &pending, &target)
                            .await?;
                    }
                    Some(closed) if !present && closed.native == pending.native => {
                        pending.downloaded_reopen =
                            return_mode(raw, closed, &pending.digest)? == Return::Reopen;
                    }
                    None if waits && cut_can_replace_files(cuts, key, raw)? => {}
                    None if !present => {}
                    _ => return Err(held(raw)),
                }
                let comparison = if waits {
                    let has_files = cuts
                        .db
                        .with_read(|conn| bring_back::held_files_since(conn, key))
                        .map_err(cuts::store_error)?
                        .is_some();
                    let native = if has_files {
                        Some(restored_message_tail(runner, key).await)
                    } else {
                        None
                    };
                    Some(RestoredIndex {
                        incoming: restored_index
                            .expect("waiting copy requested an index")
                            .map_err(|error| ComparisonFailure::Unreadable(error.to_string())),
                        native,
                    })
                } else {
                    None
                };
                items.push(ImportedItem::new(
                    key,
                    pending.digest.end,
                    &pending.digest.digest,
                ));
                staged.push((key, raw, pending, comparison));
            }
        }
        let arriving = runner.stage_parts(self, req).await?;
        // The reply has an item for each reference, in the request's order.
        let (mut items, mut arrivals) = (items.into_iter(), arriving.iter());
        let items = req.refs.iter().map(|reference| match is_part(&reference) {
            true => arrivals.next().map(|part| part.item.clone()),
            false => items.next(),
        });
        let items = items.map(|item| item.expect("each reference has its item"));
        let reply = value(ImportReply::new(items.collect()));
        cuts.db.with_conn_fenced(|tx| {
            // Check every ref before writing any; another cut or a fresh admission may
            // have installed the same logical or native session while the door was read.
            for (key, raw, pending, comparison) in &staged {
                if unavailable_target(tx, key)?
                    || kept_copy(tx, key)? != pending.closed
                    || native_reserved(tx, key, &pending.native)?
                {
                    return Ok(Err(held(raw)));
                }
                if let Err(refusal) = check_restored_index(tx, key, comparison.as_ref()) {
                    return Ok(Err(refusal));
                }
            }
            cuts::finish(tx, request, Step::Imported, &reply)?;
            for part in &arriving {
                parts::put_arrived(tx, id, &part.container, &part.arrived)?;
            }
            for (key, _, pending, _) in &staged {
                // While a return is staged, billing still describes the local copy.
                let mut metadata = value(pending);
                if bring_back::waits_elsewhere(tx, key)? || deleted(tx, key)? {
                    metadata["previous"] = value(receipt(tx, key)?);
                }
                if let Some((true, previous)) = admission(tx, key)? {
                    if previous.native == pending.native && previous.kind == pending.kind {
                        if let Some(cut) = previous.billing_cut {
                            metadata["billing_cut"] = value(cut);
                        }
                    }
                }
                tx.execute(
                    "INSERT INTO runner_move_receive(session_ref,cut_id,native_session,metadata) VALUES (?1,?2,?3,?4)
                     ON CONFLICT(session_ref) DO UPDATE SET cut_id=excluded.cut_id, native_session=excluded.native_session, metadata=excluded.metadata, started=0",
                    params![key, id, pending.native, metadata.to_string()],
                )?;
            }
            Ok(Ok(()))
        }).map_err(cuts::store_error)??;
        Ok(reply)
    }

    pub(crate) async fn activate(
        &self,
        runner: &crate::runner::Runner,
        cuts: &Cuts,
        request: &Request,
        req: &CutRequest,
    ) -> Result<Value, ErrorBody> {
        let id = req.cut_id.as_str();
        let entries = activation_entries(cuts, id, &req.refs)?;
        let _gates = runner
            .move_receive_gates(entries.iter().map(|(entry, _)| entry.key.as_str()))
            .await;
        let mut snapshots = Vec::with_capacity(entries.len());
        let mut verified_copies = Vec::new();
        if !entries.is_empty() {
            self.check_files(id, entries.iter().map(|(entry, _)| entry))
                .await?;
            for (entry, raw) in entries {
                let Staged {
                    key,
                    mut pending,
                    started,
                } = entry;
                let kind = pending.kind;
                let receiver_host = self.host(kind)?;
                let host = receiver_host.connect().await?;
                let version = host.version().await?;
                if check_version(kind, &pending.version, &version).is_err() {
                    return Err(failed(
                        "receiver_host_version_changed",
                        format!(
                            "{} changed from {} to {version} after staging",
                            kind.name(),
                            pending.version
                        ),
                    ));
                }
                if let Some(closed) = pending.closed.as_ref().filter(|_| exact(&pending)) {
                    if host.target(&key, &pending)?.present().await? {
                        let Exact {
                            state,
                            source,
                            root,
                            ..
                        } = check_exact(runner, cuts, &key, &raw, closed, Some(self.root.join(id)))
                            .await?;
                        if source.agent_id != pending.agent || root != pending.folder.path {
                            return Err(held(&raw));
                        }
                        snapshots.push((
                            key,
                            raw,
                            state.expect("activation spools exact return state"),
                            pending,
                            Some(Return::Reopen),
                            None,
                        ));
                        continue;
                    }
                    // The exact import needed no payload, but the file disappeared before
                    // activation. Keep the intent to rebuild so a repeat verifies the data
                    // from this download, not the stamp of the vanished file.
                    let digest =
                        stage::download(&self.door, id, &key, &self.path(id, &key)).await?;
                    if digest != pending.digest {
                        return Err(held(&raw));
                    }
                    let saved = cuts.db.with_conn_fenced(|tx| {
                        Ok(current_target(tx, &key, &pending)? && tx.execute(
                            "UPDATE runner_move_receive SET metadata=json_set(metadata,'$.downloaded_reopen',json('true'))
                             WHERE cut_id=?1 AND session_ref=?2",
                            params![id, key],
                        )? == 1)
                    }).map_err(cuts::store_error)?;
                    if !saved {
                        return Err(held(&raw));
                    }
                    pending.downloaded_reopen = true;
                }
                let ParsedMove { mut loaded, .. } = load(
                    cuts,
                    &key,
                    self.path(id, &key),
                    pending.digest.clone(),
                    kind,
                    false,
                )
                .await?;
                if (
                    loaded.native.as_str(),
                    loaded.source.agent_id.as_str(),
                    loaded.source.host_version.as_str(),
                ) != (
                    pending.native.as_str(),
                    pending.agent.as_str(),
                    pending.version.as_str(),
                ) {
                    return Err(digest_mismatch(
                        "staging_identity_mismatch",
                        "the staged identity does not match the recorded cut",
                    ));
                }
                if !folder::is_directory(Path::new(&pending.folder.path))? {
                    return Err(failed(
                        "receiver_folder_missing",
                        "the receiver's staged project folder is no longer on disk",
                    ));
                }
                if kind == Kind::Pi {
                    let folder = pending.folder.path.clone();
                    let lengths = pending.pi_header;
                    loaded = stage::blocking(move || {
                        if lengths.is_none() {
                            return Err(digest_mismatch(
                                "staging_identity_mismatch",
                                "the cut has no recorded Pi header lengths",
                            ));
                        }
                        loaded.rewrite_pi(&folder, lengths)?;
                        Ok(loaded)
                    })
                    .await?;
                }
                let target = host.target(&key, &pending)?;
                let present = target.present().await?;
                let held_files = cut_can_replace_files(cuts, &key, &raw)?;
                let mode = pending
                    .closed
                    .as_ref()
                    .map(|closed| return_mode(&raw, closed, &pending.digest))
                    .transpose()?
                    .map(|mode| {
                        if pending.downloaded_reopen {
                            Return::Rebuild
                        } else {
                            mode
                        }
                    });
                let replace = match mode {
                    Some(Return::Reopen) if present => false,
                    Some(Return::Reopen) => return Err(held(&raw)),
                    Some(Return::Rebuild) if present => {
                        if started && matches_incoming(target.verify(&loaded, &pending).await)? {
                            false
                        } else {
                            if pending.downloaded_reopen {
                                // This target was empty when staged. Do not overwrite any
                                // copy that appeared meanwhile and isn't the staged one.
                                return Err(held(&raw));
                            }
                            self.verify_closed_prefix(cuts, id, &key, &raw, &pending, &target)
                                .await?;
                            runner
                                .stop_closed_for_rebuild(&key, kind == Kind::OpenCode)
                                .await?;
                            true
                        }
                    }
                    Some(Return::Rebuild) => false,
                    None if present && held_files => {
                        if started && matches_incoming(target.verify(&loaded, &pending).await)? {
                            false
                        } else {
                            runner
                                .stop_closed_for_rebuild(
                                    &key,
                                    receiver_host.stream_database().is_some(),
                                )
                                .await?;
                            true
                        }
                    }
                    None if present && !started => return Err(held(&raw)),
                    None => false,
                };
                // Once the cut's data are being written they may lie where the record says.
                let waits = if started {
                    cuts.db
                        .with_read(|conn| bring_back::waits_elsewhere(conn, &key))
                        .map_err(cuts::store_error)?
                } else {
                    arrives_at_waiting(cuts, &key, &raw)?
                };
                // The billing list can name the chat already, from the copy that was closed or
                // deleted, or from the restored record. The history that arrives was billed where
                // it was written, so the list says how much of it there is before the harness has
                // it.
                let waits = waits
                    || cuts
                        .db
                        .with_read(|conn| deleted(conn, &key))
                        .map_err(cuts::store_error)?;
                let listed = waits || mode == Some(Return::Rebuild);
                let expected_seq = if kind == Kind::OpenCode && listed {
                    let records = loaded.records().clone();
                    Some(stage::blocking(move || spool::lock(&records).return_import_seq()).await?)
                } else {
                    None
                };
                if replace || !present {
                    let published_file_cut = match (replace, &target) {
                        (true, host::Target::File(path, host)) => {
                            let (path, host, key, native) = (
                                path.clone(),
                                host.clone(),
                                key.clone(),
                                pending.native.clone(),
                            );
                            let bytes = loaded.journal().len();
                            stage::blocking(move || {
                                host.advance_return_billing_cut(&path, &key, &native, bytes)
                                    .map_err(unavailable)
                            })
                            .await?;
                            // No wait before the replacement: when Astrocyte finds a listed
                            // journal with a new file identity, it re-reads the entry's
                            // cutoff before reading the file, so it sees the raised value.
                            #[cfg(feature = "test-seams")]
                            {
                                let hook = self.after_return_cutoff.lock().unwrap().take();
                                if let Some(hook) = hook {
                                    stage::blocking(move || {
                                        hook();
                                        Ok(())
                                    })
                                    .await?;
                                }
                            }
                            Some(bytes)
                        }
                        (false, host::Target::File(path, host)) if waits => {
                            let (path, host, key, native) = (
                                path.clone(),
                                host.clone(),
                                key.clone(),
                                pending.native.clone(),
                            );
                            let bytes = loaded.journal().len();
                            stage::blocking(move || {
                                if let Err(why) =
                                    host.advance_return_billing_cut(&path, &key, &native, bytes)
                                {
                                    // The list usually went with the lost computer. The chat's
                                    // first start adds it with the same limit.
                                    tracing::debug!(session_ref = key, %why, "no billing entry to raise for the arriving journal");
                                }
                                Ok(())
                            })
                            .await?;
                            None
                        }
                        _ => None,
                    };
                    // This intent survives a lost reply. A repeat verifies an existing
                    // native copy instead of replacing it or importing it again.
                    let rebuilt = target.rebuild(&loaded, &pending, replace, || {
                        cuts.db.with_conn_fenced(|tx| {
                            if !current_target(tx, &key, &pending)? {
                                return Ok(Err(held(&raw)));
                            }
                            let updated = if let Some(seq) = expected_seq {
                                let seq = i64::try_from(seq).map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
                                tx.execute(
                                    "UPDATE runner_move_receive SET started=1,
                                        metadata=json_set(metadata,'$.billing_cut',json_object('seq',?3))
                                        WHERE cut_id=?1 AND session_ref=?2",
                                    params![id, key, seq],
                                )?
                            } else {
                                tx.execute("UPDATE runner_move_receive SET started=1 WHERE cut_id=?1 AND session_ref=?2", params![id, key])?
                            };
                            if updated != 1 {
                                return Err(rusqlite::Error::InvalidQuery);
                            }
                            Ok(Ok(()))
                        }).map_err(cuts::store_error)??;
                        if let Some(seq) = expected_seq {
                            // The old copy's billing watermark was checked before stop.
                            // Refuse to touch the rows until the new cutoff is on disk.
                            let published = if waits {
                                runner.publish_billing(None).map(drop)
                            } else {
                                runner.publish_return_billing_cut(&key, &pending.native, seq)
                            };
                            published.map_err(|why| unavailable(why.to_string()))?;
                        }
                        Ok(())
                    }).await;
                    if let Err(error) = rebuilt {
                        if let Some(bytes) = published_file_cut {
                            tracing::warn!(session_ref = key, cut = id, imported_through_bytes = bytes,
                                reason = %error.message, "returned journal replacement failed; keeping the published billing cutoff");
                        }
                        return Err(error);
                    }
                }
                target.verify(&loaded, &pending).await?;
                if matches!(target, host::Target::Chat(_)) {
                    let original = runner
                        .session(&key)
                        .map_err(|why| unavailable(why.message))?
                        .map(|session| session.launch.open_id);
                    verified_copies.push((kind, pending.native.clone(), original));
                }
                let billing_cut = match &target {
                    host::Target::File(..) => Some(BillingCut::Bytes(loaded.journal().len())),
                    // The module's own gateway records what each request of such a chat cost.
                    host::Target::Chat(_) => None,
                    host::Target::OpenCode(_, _) => {
                        let database = receiver_host.stream_database().ok_or_else(|| {
                            failed(
                                "stream_source_missing",
                                "the OpenCode database path is unavailable",
                            )
                        })?;
                        let native = pending.native.clone();
                        let (count, actual) = stage::blocking(move || {
                            crate::agent_streams::records::copied_rows(&database, &native)
                                .map_err(unavailable)
                        })
                        .await?;
                        if let Some(expected) = expected_seq.filter(|_| waits) {
                            Some(BillingCut::Seq(actual.max(expected)))
                        } else if let Some(expected) = expected_seq {
                            if actual != expected {
                                tracing::warn!(session_ref = key, cut = id, expected, actual,
                                    "OpenCode returned a different sequence than the published billing cutoff");
                                return Err(failed("return_billing_cut_mismatch", "the imported OpenCode history has a different sequence cutoff than was published"));
                            }
                            Some(BillingCut::Seq(expected))
                        } else {
                            (count != 0).then_some(BillingCut::Seq(actual))
                        }
                    }
                };
                let seed =
                    handoff::prepare(&key, &pending, &loaded, &target, receiver_host).await?;
                pending.billing_cut = billing_cut;
                pending.previous = None;
                snapshots.push((key, raw, loaded.stream.state, pending, mode, Some(seed)));
            }
        }
        let placed = runner.place_parts(req).await?;
        let reply = value(EmptyReply::new());
        let mut rejected = None;
        let mut replaced = Vec::new();
        let mut freed = Vec::new();
        let mut holds = Vec::new();
        let written = cuts.db.with_conn_fenced(|tx| {
            runner.record_parts(tx, id, &placed, runner.now())?;
            for (key, raw, state, pending, mode, seed) in &snapshots {
                if !current_target(tx, key, pending)? {
                    rejected = Some(held(raw));
                    return Err(rusqlite::Error::InvalidQuery);
                }
                if let Some(closed) = &pending.closed {
                    cuts::open_closed(tx, key, closed)?;
                    bring_back::forget_check(tx, key)?;
                } else if deleted(tx, key)? {
                    let cut = runner.free_deleted_name(tx, key, &pending.native)?;
                    freed.push((key.as_str(), cut));
                }
                let bytes = match state.state_bytes() {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        rejected = Some(error);
                        return Err(rusqlite::Error::InvalidQuery);
                    }
                };
                if let Err(error) = match mode {
                    Some(Return::Reopen) => runner_snapshot::reopen(tx, &bytes),
                    Some(Return::Rebuild) => {
                        // Erasing the closed copy also removes its old cursor and record index.
                        runner.drop_closed_for_rebuild(tx, key)?;
                        runner_snapshot::apply(tx, &bytes)
                    }
                    None => {
                        if bring_back::waits_elsewhere(tx, key)? {
                            // Everything the restored store knew of the chat, the wait for its
                            // data included. The snapshot says how the chat is now.
                            let held_files = bring_back::held_files_since(tx, key)?.is_some();
                            runner.drop_waiting_for_arrival(tx, key)?;
                            replaced.push((key.as_str(), held_files));
                        }
                        runner_snapshot::apply(tx, &bytes)
                    }
                }
                .and_then(|()| runner.take_sealed_history(tx, key, &bytes, &req.refs))
                {
                    rejected = Some(snapshot_error(error));
                    return Err(rusqlite::Error::InvalidQuery);
                }
                crate::high_water::runner_state::forget_lost(tx, key)?;
                drop(bytes);
                match (mode, seed) {
                    (Some(Return::Reopen), None) => handoff::reuse_exact(tx, key, pending)?,
                    (Some(Return::Rebuild) | None, Some(seed)) => {
                        seed.write(tx)?;
                        tx.execute(
                            "UPDATE runner_move_receive SET metadata=?1 WHERE session_ref=?2 AND cut_id=?3",
                            params![value(pending).to_string(), key, id],
                        )?;
                    }
                    _ => return Err(rusqlite::Error::InvalidQuery),
                }
                holds.push((key.as_str(), crate::runner::hold::in_db(tx, key)?));
            }
            put_activated_at(tx, id, runner.now())?;
            cuts::forget_arrivals(tx, Some(id))?;
            cuts::finish(tx, request, Step::Activated, &reply)
        });
        if let Some(error) = rejected {
            return Err(error);
        }
        written.map_err(cuts::store_error)?;
        // An exact return writes the session state directly in the receive transaction.
        // Publish the hold before the returning session is available to the scheduler.
        for (key, on) in holds {
            runner.remember_received_hold(key, on);
        }
        for (key, _, _, pending, mode, _) in &snapshots {
            if let Some(closed) = &pending.closed {
                runner.finish_return(key, *mode == Some(Return::Rebuild));
                cuts.gate.thaw(&closed.cut, [key.as_str()]);
                // A start passes over closed copies, so since then no host has had this chat.
                runner.recover_again(key);
            }
        }
        for (key, held_files) in replaced {
            runner.finish_arrival(key);
            if held_files {
                crate::agent_streams::restore::held::forget_spool(runner, key);
            }
        }
        for (key, cut) in freed {
            runner.finish_deleted_return(key, cut.as_deref());
        }
        cuts.gate.arrival_ended(id, None);
        drop(snapshots);
        drop(_gates);
        for (kind, native, original) in verified_copies {
            runner
                .prune_return_copies(kind.harness(), &native, original)
                .await;
        }
        self.remove_files(id).await;
        if !placed.is_empty() {
            runner.drop_arriving(id).await;
            runner.stream_discard_wake.notify_one();
        }
        Ok(reply)
    }

    async fn verify_closed_prefix(
        &self,
        cuts: &Cuts,
        id: &str,
        key: &str,
        raw: &str,
        pending: &Pending,
        target: &host::Target<'_>,
    ) -> Result<(), ErrorBody> {
        let closed = pending.closed.as_ref().expect("return has a closed cut");
        let loaded = {
            let path = self.path(id, key);
            let old = closed.digest.clone();
            let new = pending.digest.clone();
            let kind = pending.kind;
            let db = cuts.db.clone();
            let key = key.to_owned();
            let folder = pending.folder.path.clone();
            stage::blocking(move || {
                let ParsedMove { mut loaded, .. } = load_from_replay(
                    &db,
                    &key,
                    kind,
                    stage::replay_prefix(&path, &new, &old, kind)?,
                    false,
                )?;
                if kind == Kind::Pi {
                    loaded.rewrite_pi(&folder, None)?;
                }
                Ok(loaded)
            })
            .await?
        };
        if loaded.native != pending.native || loaded.source.agent_id != pending.agent {
            return Err(held(raw));
        }
        target.verify(&loaded, pending).await.map_err(|error| {
            if error.code == RefusalCode::DigestMismatch {
                held(raw)
            } else {
                error
            }
        })
    }

    /// An abort before the native data are written only drops what was staged. It needs nothing
    /// from the staged files, so a missing or changed one doesn't hold it up.
    pub(crate) fn check_abort(&self, cuts: &Cuts, id: &str) -> Result<(), ErrorBody> {
        if staged(cuts, id)?.iter().any(|entry| entry.started) {
            return Err(unavailable(
                "native activation has started; repeat activate to finish the move",
            ));
        }
        Ok(())
    }

    async fn check_files<'a>(
        &self,
        cut: &str,
        entries: impl IntoIterator<Item = &'a Staged>,
    ) -> Result<(), ErrorBody> {
        let files: Vec<_> = entries
            .into_iter()
            .filter(|entry| !exact(&entry.pending))
            .map(|entry| (self.path(cut, &entry.key), entry.pending.digest.clone()))
            .collect();
        tokio::task::spawn_blocking(move || {
            for (path, digest) in files {
                stage::verified(&path, &digest)?;
            }
            Ok(())
        })
        .await
        .map_err(cuts::store_error)?
    }

    fn path(&self, cut: &str, reference: &str) -> PathBuf {
        self.root.join(cut).join(reference)
    }

    pub(crate) async fn remove_files(&self, cut: &str) {
        let root = self.root.clone();
        let name = cut.to_owned();
        if let Err(error) = tokio::task::spawn_blocking(move || {
            let path = root.join(&name);
            let present = match crate::private_fs::directory_chain(&path) {
                Ok(present) => present,
                Err(error) => {
                    tracing::warn!(cut = name, %error, "leaving unsafe move staging in place");
                    return;
                }
            };
            if !present {
                return;
            }
            match fs::remove_dir_all(&path) {
                Ok(()) => {
                    if let Err(error) = stage::sync_directory(&root) {
                        tracing::warn!(cut = name, reason = %error.message, "could not sync move staging cleanup");
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => tracing::warn!(cut = name, %error, "could not remove private move staging"),
            }
        }).await {
            tracing::warn!(cut, %error, "move staging cleanup did not finish");
        }
    }
}

pub(super) fn staging_root(data: &Path) -> PathBuf {
    data.join("agent-move-staging")
}

// Only evidence that the incoming copy differs permits checking the closed copy for replacement.
fn matches_incoming(result: Result<(), ErrorBody>) -> Result<bool, ErrorBody> {
    match result {
        Ok(()) => Ok(true),
        Err(error) if error.code == RefusalCode::DigestMismatch => Ok(false),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
#[test]
fn returning_move_only_falls_back_to_the_closed_copy_on_a_proven_mismatch() {
    assert!(matches_incoming(Ok(())).unwrap());
    assert!(!matches_incoming(Err(digest_mismatch(
        "native_digest_mismatch",
        "different bytes"
    )))
    .unwrap());
    let error = matches_incoming(Err(unavailable("the host restarted"))).unwrap_err();
    assert_eq!(error.code, RefusalCode::Unavailable);
}

fn closed_pi_paths(
    runner: &crate::runner::Runner,
    key: &str,
    raw: &str,
) -> Result<crate::runner::host::PrivateHostPaths, ErrorBody> {
    use crate::runner::store::harness_content::ContentLocator;
    let session = runner
        .session(key)
        .map_err(|why| unavailable(why.message))?
        .ok_or_else(|| held(raw))?;
    match (session.launch.private_host_paths, session.content) {
        (Some(paths), Some(ContentLocator::Pi { file, .. }))
            if paths.session_dir.join("session.jsonl") == file =>
        {
            Ok(paths)
        }
        _ => Err(held(raw)),
    }
}

/// The database of the chat that this computer closed under session `key`.
fn closed_chat_file(
    runner: &crate::runner::Runner,
    key: &str,
    raw: &str,
) -> Result<PathBuf, ErrorBody> {
    use crate::agent_streams::sources::Source;
    let session = runner
        .session(key)
        .map_err(|why| unavailable(why.message))?
        .ok_or_else(|| held(raw))?;
    match session.content.as_ref().and_then(Source::of) {
        Some((Source::Journal { file, .. }, _)) => Ok(file),
        _ => Err(held(raw)),
    }
}

fn exact(pending: &Pending) -> bool {
    !pending.downloaded_reopen
        && pending.closed.as_ref().is_some_and(|closed| {
            cuts::compare_closed(closed, &pending.digest) == Some(Return::Reopen)
        })
}

/// A failed native lookup must not fall through to the cut's replacement path.
async fn closed_present(
    runner: &crate::runner::Runner,
    host: &host::Connected,
    key: &str,
    raw: &str,
    closed: &Closed,
) -> Result<bool, ErrorBody> {
    use crate::agent_streams::sources::Source;
    let record = runner
        .session(key)
        .map_err(|why| unavailable(why.message))?;
    let Some((source, native)) = record
        .as_ref()
        .and_then(|record| record.content.as_ref())
        .and_then(Source::of)
    else {
        return Err(held(raw));
    };
    if native != closed.native {
        return Err(held(raw));
    }
    match (host, source) {
        (host::Connected::OpenCode(server), Source::Records { .. }) => {
            Ok(server.session_info(&native).await?.is_some())
        }
        (host::Connected::File(_), Source::File { path }) => journal::present(&path),
        (host::Connected::Chat(_), Source::Journal { file, .. }) => journal::present(&file),
        _ => Err(held(raw)),
    }
}

struct Exact {
    state: Option<spool::File>,
    source: runner_snapshot::Source,
    pi_header: Option<usize>,
    root: String,
}

async fn check_exact(
    runner: &crate::runner::Runner,
    cuts: &Cuts,
    key: &str,
    raw: &str,
    closed: &Closed,
    stage: Option<PathBuf>,
) -> Result<Exact, ErrorBody> {
    let session = runner
        .session(key)
        .map_err(|why| unavailable(why.message))?
        .ok_or_else(|| held(raw))?;
    let Some(head) = crate::agent_streams::producer::head_of(key, &session) else {
        return Err(held(raw));
    };
    if session.expired_at.is_some() || head.native != closed.native {
        return Err(held(raw));
    }
    let db = cuts.db.clone();
    let key = key.to_owned();
    let raw = raw.to_owned();
    let cut = closed.cut.clone();
    let digest = closed.digest.clone();
    tokio::task::spawn_blocking(move || {
        let (state, source, pi_header, stamp) = db.with_read(|conn| {
            // Read only the decoded snapshot and borrow its bytes directly from SQLite.
            // SQLite does not support incremental BLOB I/O on this WITHOUT ROWID table.
            let mut query = conn.prepare(
                "SELECT CASE WHEN length(CAST(json_extract(reply,'$.snapshot') AS BLOB)) <= ?3
                        THEN CAST(json_extract(reply,'$.snapshot') AS BLOB) END,
                        json_extract(reply,'$.digest'), json_extract(reply,'$.native'),
                         json_extract(reply,'$.pi_header'), json_type(reply,'$.snapshot')
                 FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
            )?;
            let mut rows = query.query(params![cut, format!("internal.export_proof:{key}"), runner_snapshot::MAX_MOVE_STATE as i64])?;
            let Some(row) = rows.next()? else { return Ok(Err(held(&raw))); };
            if !matches!(row.get_ref(4)?.as_str(), Ok("text")) {
                return Err(rusqlite::Error::InvalidQuery);
            }
            let Ok(bytes) = row.get_ref(0)?.as_blob() else {
                return Ok(Err(stage::malformed("the closed runner state exceeds 1 GiB")));
            };
            let sealed: Digest = cuts::read_json(row, 1)?;
            let stamp: cuts::NativeStamp = cuts::read_json(row, 2)?;
            let runner_snapshot::MoveInspection { source, newest, .. } = match runner_snapshot::inspect_move(conn, bytes, &key, false) {
                Ok(evidence) => evidence,
                Err(error) => return Ok(Err(snapshot_error(error))),
            };
            let current: Option<String> = conn.query_row(
                "SELECT mid FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND origin='host' ORDER BY ordinal DESC LIMIT 1",
                params![key, session.lineage], |row| row.get(0),
            ).optional()?;
            if sealed != digest || newest != current {
                return Ok(Err(held(&raw)));
            }
            let pi_header = row.get::<_, Option<i64>>(3)?
                .map(usize::try_from).transpose().map_err(|_| rusqlite::Error::InvalidQuery)?;
            let state = stage.map(|folder| {
                use std::io::Write;
                stage::mkdir(folder.parent().expect("move staging root"))?;
                stage::mkdir(&folder)?;
                let mut out = spool::Writer::create(&folder)?;
                out.write_all(bytes).map_err(stage::io_error)?;
                out.finish()
            }).transpose();
            Ok(state.map(|state| (state, source, pi_header, stamp)))
        }).map_err(cuts::store_error)??;
        let native = cuts::NativeStamp::read(&head).map_err(stage::io_error)?;
        if stamp != native {
            return Err(held(&raw));
        }
        Ok(Exact { state, source, pi_header, root: head.project_root })
    }).await.map_err(cuts::store_error)?
}

pub struct Loaded {
    pub stream: stage::Stream,
    pub native: String,
    pub source: runner_snapshot::Source,
    pub newest: Option<String>,
    /// The cut's format, from the harness version its runner state recorded and the
    /// frame version its header names.
    pub format: String,
    /// The locator of the sealed part that this chat goes on writing, when it holds messages
    /// the chat has nowhere else. The cut has to bring it.
    pub needs_part: Option<String>,
}

impl Loaded {
    pub fn journal(&self) -> &Arc<spool::File> {
        self.stream.journal.as_ref().expect("file stream")
    }

    fn records(&self) -> &spool::RecordSpool {
        self.stream.records.as_ref().expect("record stream")
    }

    pub fn rewrite_pi(
        &mut self,
        folder: &str,
        lengths: Option<journal::PiHeaderLengths>,
    ) -> Result<(), ErrorBody> {
        if let Some(rewritten) = journal::rewrite_pi(self.journal(), folder, lengths)? {
            self.stream.journal = Some(Arc::new(rewritten));
        }
        Ok(())
    }
}

struct ParsedMove {
    loaded: Loaded,
    former_folder: Option<String>,
    restored_index: Option<Result<runner_snapshot::MoveIndex, runner_snapshot::Error>>,
}

async fn load(
    cuts: &Cuts,
    key: &str,
    path: PathBuf,
    digest: Digest,
    kind: Kind,
    compare_index: bool,
) -> Result<ParsedMove, ErrorBody> {
    let db = cuts.db.clone();
    let key = key.to_owned();
    tokio::task::spawn_blocking(move || {
        load_from_replay(
            &db,
            &key,
            kind,
            stage::replay(&path, &digest, kind)?,
            compare_index,
        )
    })
    .await
    .map_err(cuts::store_error)?
}

fn load_from_replay(
    db: &cortexkit_store::SqliteStore,
    key: &str,
    kind: Kind,
    stream: stage::Stream,
    compare_index: bool,
) -> Result<ParsedMove, ErrorBody> {
    let bytes = stream.state.state_bytes()?;
    let runner_snapshot::MoveInspection {
        source,
        newest,
        index: restored_index,
    } = db
        .with_read(|conn| {
            Ok(runner_snapshot::inspect_move(
                conn,
                &bytes,
                key,
                compare_index,
            ))
        })
        .map_err(cuts::store_error)?
        .map_err(snapshot_error)?;
    let sealed = runner_snapshot::sealed_history(&bytes).map_err(snapshot_error)?;
    let needs_part = sealed.as_ref().and_then(SealedHistory::needed_own);
    let needs_part = needs_part.map(|part| part.locator.clone());
    drop(bytes);
    let bad = |message| failed("invalid_cut_stream", message);
    if source.harness != kind.harness() {
        return Err(bad(
            "the cut's harness does not match the requested reference kind",
        ));
    }
    let mut former_folder = None;
    let native = if kind == Kind::OpenCode {
        let info: Value = serde_json::from_slice(
            stream
                .info
                .as_deref()
                .ok_or_else(|| bad("the cut has no session info"))?,
        )
        .map_err(|error| failed("invalid_cut_stream", error.to_string()))?;
        former_folder = info["location"]["directory"].as_str().map(str::to_owned);
        if let Some(newest) = &newest {
            if !spool::lock(stream.records.as_ref().expect("record stream"))
                .contains(newest)
                .map_err(stage::io_error)?
            {
                return Err(bad(
                    "the native history does not hold the runner's newest indexed entry",
                ));
            }
        }
        info["id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| bad("the cut has no native session id"))?
            .to_owned()
    } else if kind == Kind::Antigravity {
        let info = stream
            .info
            .as_deref()
            .ok_or_else(|| bad("the cut has no session info"))?;
        crate::agent_streams::journal::Facts::decode(info)
            .map_err(|error| failed("invalid_cut_stream", error))?
            .conversation()
            .ok_or_else(|| bad("the cut has no native session id"))?
            .to_owned()
    } else {
        let found = journal::identity(kind, stream.journal.as_deref().expect("file stream"))?;
        former_folder = found.former_folder;
        found.native
    };
    if let Some(header) = &stream.header {
        // Check these member names only for the current format. The caller checks
        // the format before importing the stream into the host.
        if header["format"] == FRAME_VERSION
            && (header["session_ref"] != key
                || header["harness"] != source.harness
                || (kind == Kind::OpenCode && header["host_version"] != source.host_version)
                || header["native_session"] != native)
        {
            return Err(bad(
                "the stream header does not match its runner_state or native session",
            ));
        }
    }
    // A cut trimmed past its header frame still decoded under this build's frame layout,
    // which is all the header's version would tell.
    let frame = stream.header.as_ref().map_or_else(
        || FRAME_VERSION.to_string(),
        |header| header["format"].to_string(),
    );
    Ok(ParsedMove {
        loaded: Loaded {
            format: super::format(&source.harness, &source.host_version, frame),
            stream,
            native,
            source,
            newest,
            needs_part,
        },
        former_folder,
        restored_index,
    })
}

struct Staged {
    key: String,
    pending: Pending,
    started: bool,
}

fn staged(cuts: &Cuts, id: &str) -> Result<Vec<Staged>, ErrorBody> {
    cuts.db.with_read(|conn| {
        conn.prepare("SELECT session_ref, metadata, started FROM runner_move_receive WHERE cut_id=?1 ORDER BY session_ref")?
            .query_map([id], |row| Ok(Staged { key: row.get(0)?, pending: cuts::read_json(row, 1)?, started: row.get(2)? }))?
            .collect()
    }).map_err(cuts::store_error)
}

fn activation_entries(
    cuts: &Cuts,
    id: &str,
    requested: &Refs,
) -> Result<Vec<(Staged, String)>, ErrorBody> {
    let count = requested.len();
    let chats = count - parts::locators(requested).count();
    let missing = || {
        failed(
            "staging_missing",
            "the cut does not hold a staged copy of every requested session",
        )
    };
    let entries = staged(cuts, id)?;
    if entries.len() != chats {
        return Err(missing());
    }
    // Import saved its reply in request order. Keep using that ref-to-stream mapping
    // on retries, even if a different local session has since taken a candidate key.
    let (refs, reply): (Refs, ImportReply) = cuts
        .db
        .with_read(|conn| {
            conn.query_row(
            "SELECT c.refs, r.reply FROM runner_move_cut c JOIN runner_move_reply r USING(cut_id)
             WHERE c.cut_id=?1 AND r.op='agent_data.import'",
            [id],
            |row| Ok((cuts::read_json(row, 0)?, cuts::read_json(row, 1)?)),
        )
        })
        .map_err(cuts::store_error)?;
    if refs.len() != count || reply.items.len() != count {
        return Err(missing());
    }
    let mut names: BTreeMap<_, _> = reply
        .items
        .into_iter()
        .zip(refs.as_slice())
        .map(|(item, reference)| (item.session_ref, reference.r#ref.clone()))
        .collect();
    entries
        .into_iter()
        .map(|entry| {
            let raw = names.remove(&entry.key).ok_or_else(missing)?;
            Ok((entry, raw))
        })
        .collect()
}

/// Note when the chats of cut `id` went live here. The time stands beside the members of
/// [`Pending`], which an older build then still reads.
fn put_activated_at(conn: &Connection, id: &str, now: u64) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE runner_move_receive SET metadata=json_set(metadata,'$.activated_at',?2)
         WHERE cut_id=?1",
        params![id, crate::sqlite_integer::sql_i64(now)?],
    )?;
    Ok(())
}

/// When a move brought the chat `key` to this computer last.
pub(crate) fn activated_at(conn: &Connection, key: &str) -> rusqlite::Result<Option<u64>> {
    conn.query_row(
        "SELECT json_extract(r.metadata,'$.activated_at') FROM runner_move_receive r
         JOIN runner_move_cut c USING(cut_id)
         WHERE r.session_ref=?1 AND c.step='activated'",
        [key],
        |row| row.get::<_, Option<i64>>(0),
    )
    .optional()
    .map(|found| found.flatten().and_then(|at| u64::try_from(at).ok()))
}

fn has_record(conn: &Connection, key: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_session WHERE session_ref=?1)",
        [key],
        |r| r.get(0),
    )
}

/// Whether the runner holds something of `key` that an arriving chat has to be compared with.
/// What the deletion of a chat that lives elsewhere left isn't: it only keeps the name held.
fn runner_held(conn: &Connection, key: &str) -> rusqlite::Result<bool> {
    let pending: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_pending_import WHERE session_ref=?1)",
        [key],
        |r| r.get(0),
    )?;
    Ok(pending || (has_record(conn, key)? && !deleted(conn, key)?))
}

/// Whether the chat `key` lives elsewhere and nothing of it is left here, because its owner or
/// its time limit had the copy deleted. A move or a restore brings it as a chat that was never
/// here.
pub(crate) fn deleted(conn: &Connection, key: &str) -> rusqlite::Result<bool> {
    Ok(cuts::is_held(conn, key)?
        && (!has_record(conn, key)? || crate::runner::import::install::is_gone(conn, key)?))
}

/// Whether the copy of the chat `key`, which lives elsewhere, is being deleted now.
fn being_deleted(conn: &Connection, key: &str) -> rusqlite::Result<bool> {
    if !cuts::is_held(conn, key)? || deleted(conn, key)? {
        return Ok(false);
    }
    let over: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_session WHERE session_ref=?1
           AND (json_extract(record,'$.released') IS NOT NULL
             OR json_extract(record,'$.expired_at') IS NOT NULL))",
        [key],
        |r| r.get(0),
    )?;
    Ok(over || bring_back::is_parked(conn, key)?)
}

fn still_deleted(raw: &str) -> ErrorBody {
    unavailable(format!(
        "what this computer kept of {raw} is still being deleted; repeat the request"
    ))
}

/// The closed copy of `key` that a return may take up again.
fn kept_copy(conn: &Connection, key: &str) -> rusqlite::Result<Option<Closed>> {
    match cuts::closed(conn, key)? {
        Some(closed) if !deleted(conn, key)? => Ok(Some(closed)),
        _ => Ok(None),
    }
}

/// The cut that has staged the chat `key` here and is neither activated nor aborted.
pub(crate) fn staged_by(conn: &Connection, key: &str) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT r.cut_id FROM runner_move_receive r JOIN runner_move_cut c USING(cut_id)
         WHERE r.session_ref=?1 AND c.step='imported'",
        [key],
        |r| r.get(0),
    )
    .optional()
}

fn current_target(conn: &Connection, key: &str, pending: &Pending) -> rusqlite::Result<bool> {
    let replaceable = pending.closed.is_some() || bring_back::waits_elsewhere(conn, key)?;
    Ok(kept_copy(conn, key)? == pending.closed
        && runner_held(conn, key)? == replaceable
        && !retiring(conn, key)?)
}

struct RestoredIndex {
    incoming: Result<runner_snapshot::MoveIndex, ComparisonFailure>,
    native: Option<Result<Option<crate::runner::host::StoredMessageIdentity>, ComparisonFailure>>,
}

#[derive(Clone)]
enum ComparisonFailure {
    Different(String),
    Unreadable(String),
    Retry(ErrorBody),
}

impl From<rusqlite::Error> for ComparisonFailure {
    fn from(error: rusqlite::Error) -> Self {
        match error {
            rusqlite::Error::SqliteFailure(..) => Self::Retry(cuts::store_error(error)),
            _ => Self::Unreadable(error.to_string()),
        }
    }
}

async fn restored_message_tail(
    runner: &crate::runner::Runner,
    key: &str,
) -> Result<Option<crate::runner::host::StoredMessageIdentity>, ComparisonFailure> {
    use thalamus_harness::read_surface::ReadError;
    let session = runner
        .session(key)
        .map_err(|error| ComparisonFailure::Retry(cuts::store_error(error.message)))?
        .ok_or_else(|| {
            ComparisonFailure::Unreadable("the restored session's record is missing".into())
        })?;
    let host = runner
        .host_for(&session)
        .map_err(|error| ComparisonFailure::Unreadable(error.to_string()))?;
    host.stored_message_tail(key, &session)
        .await
        .map_err(|error| match error {
            ReadError::TransportUnavailable => {
                ComparisonFailure::Retry(unavailable("the restored chat's files could not be read"))
            }
            _ => ComparisonFailure::Unreadable(format!(
                "the native message tail could not be read: {error:?}"
            )),
        })
}

/// A checked, unused restored copy can be replaced only if the arriving chat contains it.
/// Read the applied message index in the staging transaction, not the stream cursor: a
/// computer that lost its claim could keep writing messages without moving its cursor.
fn check_restored_index(
    conn: &Connection,
    key: &str,
    comparison: Option<&RestoredIndex>,
) -> Result<(), ErrorBody> {
    let mut count = 0;
    let checked = (|| -> Result<(), ComparisonFailure> {
        if !bring_back::waits_elsewhere(conn, key)? {
            return Ok(());
        }
        let comparison = comparison.ok_or_else(|| {
            ComparisonFailure::Unreadable("the restored chat was not checked".into())
        })?;
        let incoming = comparison.incoming.as_ref().map_err(Clone::clone)?;
        let lineage: String = conn.query_row(
            "SELECT json_extract(record,'$.lineage') FROM harness_runner_session WHERE session_ref=?1",
            [key], |r| r.get(0),
        )?;
        let mut query = conn.prepare(
            "SELECT ordinal, mid, entry_digest FROM harness_runner_entry
             WHERE session_ref=?1 AND lineage=?2 ORDER BY ordinal",
        )?;
        let mut rows = query.query(params![key, lineage])?;
        let mut first_difference = None;
        while let Some(row) = rows.next()? {
            let (ordinal, mid, digest): (i64, String, String) =
                (row.get(0)?, row.get(1)?, row.get(2)?);
            count += 1;
            if first_difference.is_none() && !incoming.contains(ordinal, &mid, &digest) {
                first_difference = Some((ordinal, mid));
            }
        }
        if let Some((ordinal, mid)) = first_difference {
            return Err(ComparisonFailure::Different(format!(
                "message {mid} at ordinal {ordinal} differs"
            )));
        }
        if bring_back::held_files_since(conn, key)?.is_some() {
            let native = comparison
                .native
                .as_ref()
                .ok_or_else(|| {
                    ComparisonFailure::Unreadable("the native message tail was not checked".into())
                })?
                .as_ref()
                .map_err(Clone::clone)?;
            if let Some(native) = native {
                use crate::runner::host::StoredMessageIdentity;
                let (mid, digest) = match native {
                    StoredMessageIdentity::UniqueId(mid) => (mid, None),
                    StoredMessageIdentity::Digested { mid, digest } => (mid, Some(digest.as_str())),
                };
                if !incoming.contains_native(mid, digest) {
                    return Err(ComparisonFailure::Different(format!(
                        "the newest native message {mid} differs"
                    )));
                }
            }
        }
        Ok(())
    })();
    checked.map_err(|failure| {
        let (reason, sentence) = match failure {
            ComparisonFailure::Retry(error) => return error,
            ComparisonFailure::Different(reason) => (reason, "The destination already has messages that aren't in the chat being moved."),
            ComparisonFailure::Unreadable(reason) => (reason, "The two copies of the chat could not be compared."),
        };
        tracing::warn!(session_ref = key, messages = count, %reason, "the restored chat cannot be replaced by the arriving copy");
        ErrorBody::new(RefusalCode::LocalAdvanced, sentence)
    })
}

/// Whether the move comes for a chat that waits here while another computer has it.
fn arrives_at_waiting(cuts: &Cuts, key: &str, raw: &str) -> Result<bool, ErrorBody> {
    let (waits, nothing) = cuts
        .db
        .with_read(|conn| {
            let waits = bring_back::waits_elsewhere(conn, key)?;
            Ok((
                waits,
                waits && bring_back::replaceable_elsewhere(conn, key)?,
            ))
        })
        .map_err(cuts::store_error)?;
    if waits && !nothing {
        return Err(held(raw));
    }
    Ok(waits)
}

fn cut_can_replace_files(cuts: &Cuts, key: &str, raw: &str) -> Result<bool, ErrorBody> {
    let replace = cuts
        .db
        .with_read(|conn| {
            let Some(at) = bring_back::held_files_since(conn, key)? else {
                return Ok(None);
            };
            Ok(Some(
                bring_back::waits_elsewhere(conn, key)?
                    && !bring_back::written_since(conn, key, at)?,
            ))
        })
        .map_err(cuts::store_error)?;
    replace.map_or(
        Ok(false),
        |replace| if replace { Ok(true) } else { Err(held(raw)) },
    )
}

fn receipt(conn: &Connection, key: &str) -> rusqlite::Result<Option<Receipt>> {
    conn.query_row(
        "SELECT cut_id, native_session, metadata, started FROM runner_move_receive
         WHERE session_ref=?1",
        [key],
        |row| {
            Ok(Receipt {
                cut: row.get(0)?,
                native: row.get(1)?,
                metadata: row.get(2)?,
                started: row.get(3)?,
            })
        },
    )
    .optional()
}

/// The chat `key` works in `folder` from now on. If a move once brought it here, the receipt
/// says so too: a start of the chat compares its launch with the receipt before it trusts what
/// the receipt says of the history that arrived.
pub(crate) fn replace_folder(
    conn: &Connection,
    key: &str,
    folder: &str,
    paths: Option<&crate::runner::host::PrivateHostPaths>,
    journal_header_bytes: Option<u64>,
) -> rusqlite::Result<()> {
    let Some(receipt) = receipt(conn, key)? else {
        return Ok(());
    };
    let unreadable =
        |error: serde_json::Error| rusqlite::Error::ToSqlConversionFailure(Box::new(error));
    let mut metadata: Value = serde_json::from_str(&receipt.metadata).map_err(unreadable)?;
    // The first line of a journal that names its folder grows or shrinks with the folder's
    // name, and everything behind it moves by as much.
    if metadata["pi_header"].is_object() {
        let bytes = |folder: &str| value(folder).to_string().len() as i64;
        // A local rewrite can pad its new line. Use its actual length, not the
        // difference between the two folder strings.
        let moved = journal_header_bytes
            .zip(metadata["pi_header"]["receiver_bytes"].as_u64())
            .map_or_else(
                || bytes(folder) - bytes(metadata["folder"]["path"].as_str().unwrap_or(folder)),
                |(after, before)| after as i64 - before as i64,
            );
        for at in ["/pi_header/receiver_bytes", "/billing_cut/bytes"] {
            if let Some(length) = metadata.pointer_mut(at) {
                if let Some(old) = length.as_u64() {
                    *length = value(old.saturating_add_signed(moved));
                }
            }
        }
    }
    metadata["folder"]["path"] = value(folder);
    if let Some(paths) = paths {
        metadata["pi_paths"] = value(paths);
    }
    conn.execute(
        "UPDATE runner_move_receive SET metadata=?2 WHERE session_ref=?1",
        params![key, metadata.to_string()],
    )?;
    Ok(())
}

/// Where the stream of chat `key` ended when a move brought the chat to a server whose usage
/// is read by sequence numbers, for the chat's conversation `native`. What lies before it was
/// counted where it was written.
pub(crate) fn counted_end(
    conn: &Connection,
    key: &str,
    native: &str,
) -> rusqlite::Result<Option<u64>> {
    Ok(admission(conn, key)?
        .filter(|(activated, receipt)| *activated && receipt.native == native)
        .filter(|(_, receipt)| matches!(receipt.billing_cut, Some(BillingCut::Seq(_))))
        .map(|(_, receipt)| receipt.digest.end))
}

/// The server numbered the messages of chat `key` anew. The last one that was counted
/// elsewhere has the number `seq` now.
pub(crate) fn recount(conn: &Connection, key: &str, seq: u64) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE runner_move_receive SET metadata=json_set(metadata,'$.billing_cut.seq',?2)
         WHERE session_ref=?1",
        params![key, i64::try_from(seq).unwrap_or(i64::MAX)],
    )?;
    Ok(())
}

/// Forget what cut `id` staged, and put back the receipts that it had replaced.
pub(super) fn unstage(conn: &Connection, id: &str) -> rusqlite::Result<()> {
    unstage_only(conn, id, None)
}

pub(super) fn unstage_only(
    conn: &Connection,
    id: &str,
    session: Option<&str>,
) -> rusqlite::Result<()> {
    let staged: Vec<(String, Pending)> = conn
        .prepare("SELECT session_ref, metadata FROM runner_move_receive WHERE cut_id=?1 AND (?2 IS NULL OR session_ref=?2)")?
        .query_map(params![id, session], |row| Ok((row.get(0)?, cuts::read_json(row, 1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    conn.execute(
        "DELETE FROM runner_move_receive WHERE cut_id=?1 AND (?2 IS NULL OR session_ref=?2)",
        params![id, session],
    )?;
    for (key, pending) in staged {
        if let Some(previous) = pending.previous {
            conn.execute(
                "INSERT INTO runner_move_receive(session_ref,cut_id,native_session,metadata,started)
                 VALUES (?1,?2,?3,?4,?5)",
                params![
                    key,
                    previous.cut,
                    previous.native,
                    previous.metadata,
                    previous.started
                ],
            )?;
        }
    }
    Ok(())
}

/// Whether the stream of `key` is about to be discarded. One without an agent is as soon as
/// Engram says that it is here, which would be true of a chat that arrives.
fn retiring(conn: &Connection, key: &str) -> rusqlite::Result<bool> {
    conn.query_row("SELECT EXISTS(SELECT 1 FROM harness_runner_stream_discard WHERE session_ref=?1 AND (confirmed=1 OR agent_id=''))", [key], |r| r.get(0))
}

fn unavailable_target(conn: &Connection, key: &str) -> rusqlite::Result<bool> {
    let replaceable = kept_copy(conn, key)?.is_some() || bring_back::waits_elsewhere(conn, key)?;
    let held = runner_held(conn, key)?;
    // The receipt of an earlier arrival says nothing against another one.
    let known = replaceable || deleted(conn, key)?;
    Ok(replaceable != held || retiring(conn, key)? || conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_move_receive r JOIN runner_move_cut c ON c.cut_id=r.cut_id
         WHERE r.session_ref=?1 AND (NOT ?2 OR c.step<>'activated'))",
        params![key, known], |r| r.get::<_, bool>(0),
    )?)
}

fn native_reserved(conn: &Connection, key: &str, native: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_move_receive WHERE native_session=?1 AND session_ref<>?2)",
        params![native, key],
        |r| r.get(0),
    )
}

fn return_mode(key: &str, closed: &Closed, digest: &Digest) -> Result<Return, ErrorBody> {
    match cuts::compare_closed(closed, digest) {
        Some(Return::Rebuild) if digest.floor >= closed.digest.end => Err(failed(
            "return_cut_trimmed",
            format!("the cut no longer retains the closed history of {key}"),
        )),
        Some(mode) => Ok(mode),
        None => Err(held(key)),
    }
}

/// A return move reopens the closed copy when the incoming cut ends where it was closed.
/// A restore from an archive file also names the cut the archive was sealed under, and
/// reopens only the copy this computer closed under that cut.
fn reopens(closed: &Closed, req: &CutRequest) -> bool {
    req.source_cut_id
        .as_ref()
        .is_none_or(|source| source.as_str() == closed.cut)
}

pub(crate) fn admission(conn: &Connection, key: &str) -> rusqlite::Result<Option<(bool, Pending)>> {
    conn.query_row(
        "SELECT c.step='activated', i.metadata FROM runner_move_receive i
         JOIN runner_move_cut c ON c.cut_id=i.cut_id WHERE i.session_ref=?1",
        [key],
        |row| Ok((row.get(0)?, cuts::read_json(row, 1)?)),
    )
    .optional()
}

/// Whether this is the first adoption of a copy that was closed on this computer and is open
/// again. The copy kept its plan, and a change that was accepted and still waited.
pub(crate) fn reopen_adoption(
    conn: &Connection,
    key: &str,
    binding: &crate::runner::Binding,
) -> rusqlite::Result<bool> {
    let Some((true, pending)) = admission(conn, key)? else {
        return Ok(false);
    };
    let unchanged = pending.closed.as_ref().is_some_and(|closed| {
        cuts::compare_closed(closed, &pending.digest) == Some(Return::Reopen)
    });
    let qualified = binding
        .attested()
        .is_some_and(crate::module_identity::is_prefrontal)
        && binding.stamp.as_ref().is_some_and(|stamp| {
            stamp.kind == subc_protocol::scope::ScopeKind::Head
                && stamp.attributes.agent_id.as_deref() == Some(&pending.agent)
                && stamp.project_id.as_deref() == Some(&pending.folder.project)
        });
    if unchanged && qualified {
        conn.query_row(
            "SELECT started=0 FROM runner_move_receive WHERE session_ref=?1",
            [key],
            |r| r.get(0),
        )
    } else {
        Ok(false)
    }
}

pub(crate) fn pending_lineage(conn: &Connection, key: &str) -> rusqlite::Result<(String, u64)> {
    conn.query_row(
        "SELECT json_extract(CAST(snapshot AS TEXT), '$.session.lineage'),
                json_extract(CAST(snapshot AS TEXT), '$.session.lineage_no')
         FROM harness_runner_pending_import WHERE session_ref=?1 AND length(snapshot)<=?2",
        params![key, runner_snapshot::MAX_MOVE_STATE as i64],
        |row| Ok((row.get(0)?, row.get::<_, i64>(1)? as u64)),
    )
}

pub(crate) fn take_pending(tx: &rusqlite::Transaction<'_>, key: &str) -> rusqlite::Result<()> {
    if !runner_snapshot::take_pending(tx, key)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(())
}

fn check_ref(reference: &Ref) -> Result<Kind, ErrorBody> {
    let kind = match reference.ref_kind.as_str() {
        "opencode2-session" => Kind::OpenCode,
        "pi-session" => Kind::Pi,
        "claude-code-session" => Kind::ClaudeCode,
        "antigravity-session" => Kind::Antigravity,
        _ => {
            return Err(failed(
                "receiver_harness_unsupported",
                format!("this receiver cannot import {}", reference.ref_kind),
            ))
        }
    };
    Ok(kind)
}

fn local_key(cuts: &Cuts, kind: Kind, reference: &Ref) -> Result<String, ErrorBody> {
    let raw = &reference.r#ref;
    if is_session_ref(raw)
        && cuts
            .db
            .with_read(|conn| runner_held(conn, raw))
            .map_err(cuts::store_error)?
    {
        return Ok(raw.clone());
    }
    Ok(crate::runner::route_session_ref(kind.harness(), raw))
}

async fn import_key(
    cuts: &Cuts,
    door: &Door<dyn Transport>,
    id: &str,
    kind: Kind,
    reference: &Ref,
) -> Result<String, ErrorBody> {
    let raw = &reference.r#ref;
    let key = local_key(cuts, kind, reference)?;
    if !is_session_ref(raw) || key == *raw {
        return Ok(key);
    }
    // On a fresh receiver a hex ref may be a name or a legacy stream identifier.
    // Prefer the derived name and try the literal hash only if that item is absent.
    match door.cut_metadata(id, &key).await {
        Ok(_) => Ok(key),
        Err(error) if error.code == "cut_item_missing" => Ok(raw.clone()),
        Err(error) => Err(door_refusal(error)),
    }
}

/// The Antigravity releases this build knows the steps of, oldest first. A chat brings the
/// layout its steps are read with, so one of an older release that isn't here can't go on.
pub const ANTIGRAVITY_MOVE_VERSIONS: &[&str] = &["1.5.29", "1.5.32", "1.6.1", "1.6.7"];

/// Releases of Pi and Claude Code that have been out before this build. Only [`read_formats`]
/// needs their names, because it can't say "every older one".
const PI_RELEASES: &[&str] = &[
    "1.6.0", "1.6.1", "1.7.0", "1.8.0", "1.9.0", "1.9.1", "1.10.0", "1.11.0", "1.12.0",
];
const CLAUDE_RELEASES: &[&str] = &[
    "2.1.330", "2.1.331", "2.1.332", "2.1.335", "2.1.336", "2.1.337", "2.1.341", "2.1.346",
    "2.1.347", "2.1.348", "2.1.349", "2.1.350", "2.1.351", "2.1.352", "2.1.353", "2.1.354",
    "2.1.355", "2.1.356", "2.1.357", "2.1.358",
];

/// The format this build writes for `kind` when its host runs `version`. Two computers with the
/// same version can always move a chat: its files are the harness's own, and a release that is
/// newer than this build runs here as well. The signed version list names one that doesn't work.
pub fn write_format(kind: Kind, version: &str) -> String {
    super::format(kind.harness(), version, FRAME_VERSION)
}

/// The formats that a computer whose host runs `version` declares to read for `kind`: its own,
/// and those of older releases ([`reads_older`]) as far as this build knows their names.
pub fn read_formats(kind: Kind, version: &str) -> Vec<String> {
    let known = match kind {
        Kind::OpenCode => &[],
        Kind::Pi => PI_RELEASES,
        Kind::ClaudeCode => CLAUDE_RELEASES,
        Kind::Antigravity => ANTIGRAVITY_MOVE_VERSIONS,
    };
    let older = known
        .iter()
        .filter(|older| reads_older(kind, older, version));
    std::iter::once(write_format(kind, version))
        .chain(older.map(|older| write_format(kind, older)))
        .collect()
}

/// Whether a host that runs `version` goes on with a chat that the release `found` wrote last.
/// Pi, Claude Code and Antigravity do that whenever the person updates them, and a chat that has
/// been idle since names the older release also on a computer that has the newer one. A newer
/// release's chat is refused, and so is any other release's of OpenCode, whose chats arrive
/// through its own import and not as files.
fn reads_older(kind: Kind, found: &str, version: &str) -> bool {
    let older = release(found).is_some_and(|found| Some(found) < release(version));
    older
        && match kind {
            Kind::OpenCode => false,
            Kind::Pi | Kind::ClaudeCode => true,
            Kind::Antigravity => ANTIGRAVITY_MOVE_VERSIONS.contains(&found),
        }
}

/// The numbers of a release. One that isn't written as numbers comes before every other, so
/// nothing counts as older than it.
fn release(version: &str) -> Option<Vec<u64>> {
    version.split('.').map(|part| part.parse().ok()).collect()
}

/// What `describe` declares: a write format for each harness whose host is enabled and
/// installed on this computer, and no other. A ref kind is written in the format of the
/// harness version this computer launches: OpenCode 2's running server or configured
/// executable, the Pi or Claude Code executable, or the Antigravity a chat would be started
/// with now. `reads` holds what each of
/// them reads ([`read_formats`]).
///
/// A harness that names no version, because it isn't installed or can't start, is left out.
/// Entorhinal asks this module before every move, also of an agent on another runner, and a
/// refusal here would stop them all.
pub(crate) async fn formats(receiver: Option<&Receiver>) -> Formats {
    let mut versions = Vec::new();
    if let Some(receiver) = receiver {
        let mut take = |kind: Kind, version: Result<Option<String>, ErrorBody>| {
            let mut unknown = receiver
                .unknown_versions
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            match version {
                Ok(version) => {
                    unknown.remove(kind.harness());
                    versions.extend(version.map(|version| (kind, version)));
                }
                Err(error) => {
                    if unknown.get(kind.harness()) != Some(&error.message) {
                        tracing::info!(
                            harness = kind.harness(),
                            reason = %error.message,
                            "chats of this harness can't move here now: its version isn't known"
                        );
                        unknown.insert(kind.harness(), error.message);
                    }
                }
            }
        };
        take(Kind::OpenCode, receiver.opencode_version().await);
        if let Some(pi) = &receiver.pi {
            take(Kind::Pi, pi.version().await.map(Some));
        }
        if let Some(claude) = &receiver.claude_code {
            take(Kind::ClaudeCode, claude.version().await.map(Some));
        }
        if let Some(chats) = &receiver.chats {
            take(Kind::Antigravity, chats.installed().await);
        }
    }
    // In the order of `writes`, so each kind's formats stand together.
    versions.sort_by_key(|(kind, _)| kind.ref_kind());
    let reads = versions
        .iter()
        .flat_map(|(kind, version)| read_formats(*kind, version))
        .collect();
    let writes: BTreeMap<String, String> = versions
        .into_iter()
        .map(|(kind, version)| (kind.ref_kind().to_owned(), write_format(kind, &version)))
        .collect();
    Formats::new(writes, reads)
}

/// Refuse a cut whose `format` this computer can't read with the host version it runs
/// ([`read_formats`]).
pub(crate) fn check_format(kind: Kind, found: &str, running: &str) -> Result<(), ErrorBody> {
    let required = write_format(kind, running);
    let written_by = found
        .strip_prefix(&format!("{}/", kind.harness()))
        .and_then(|rest| rest.strip_suffix(&format!("/{FRAME_VERSION}")));
    if found == required || written_by.is_some_and(|found| reads_older(kind, found, running)) {
        return Ok(());
    }
    Err(ErrorBody::with_typed_detail(
        Detail::IncompatibleVersion(IncompatibleVersionDetail::new(found, &required)),
        format!(
            "the cut is in format {found}, and this computer runs {} {running}. A chat goes on under the release that wrote it, and in Pi, Claude Code and Antigravity also under a newer one",
            kind.name()
        ),
    ))
}

#[test]
fn a_chat_moves_to_the_same_release_or_a_newer_one_also_beyond_this_build() {
    let taken = |kind: Kind, found: &str, running: &str| {
        let found = write_format(kind, found);
        let taken = check_format(kind, &found, running).is_ok();
        let declared = read_formats(kind, running).contains(&found);
        (taken, declared)
    };
    for kind in [
        Kind::ClaudeCode,
        Kind::Pi,
        Kind::OpenCode,
        Kind::Antigravity,
    ] {
        assert_eq!(taken(kind, "99.1.0", "99.1.0"), (true, true));
        assert_eq!(taken(kind, "nightly", "nightly"), (true, true));
        // A newer release's chat, and one whose place in the order isn't known.
        assert_eq!(taken(kind, "99.1.1", "99.1.0"), (false, false));
        assert_eq!(taken(kind, "nightly", "99.1.0"), (false, false));
        assert_eq!(taken(kind, "99.1.0", "nightly"), (false, false));
        let files = matches!(kind, Kind::ClaudeCode | Kind::Pi);
        assert_eq!(taken(kind, "99.0.9", "99.1.0"), (files, false));
    }
    assert_eq!(taken(Kind::ClaudeCode, "2.1.357", "2.1.358"), (true, true));
    assert_eq!(
        taken(Kind::ClaudeCode, "2.1.358", "2.1.357"),
        (false, false)
    );
    assert_eq!(taken(Kind::Pi, "1.9.1", "1.10.0"), (true, true));
    assert_eq!(taken(Kind::Antigravity, "1.5.32", "1.6.1"), (true, true));
    assert_eq!(taken(Kind::Antigravity, "1.6.1", "1.6.7"), (true, true));
    assert_eq!(taken(Kind::OpenCode, "2.6.6", "2.6.7"), (false, false));
    let other_frame = format!("pi/1.9.1/{}", FRAME_VERSION + 1);
    check_format(Kind::Pi, &other_frame, "1.10.0").unwrap_err();
}

/// [`check_format`] for a conversation recorded at harness version `found` in this
/// build's frame layout.
pub fn check_version(kind: Kind, found: &str, running: &str) -> Result<(), ErrorBody> {
    check_format(
        kind,
        &super::format(kind.harness(), found, FRAME_VERSION),
        running,
    )
}

pub(crate) fn claude_move_version(path: &Path, native: &str) -> std::io::Result<Option<String>> {
    journal::latest_claude_version(
        std::io::BufReader::new(crate::private_fs::open_regular(path)?),
        native,
    )
}

pub(crate) async fn diverged(
    cuts: &Cuts,
    receiver: Option<&Receiver>,
    req: &CutRequest,
) -> Result<Value, ErrorBody> {
    let mut entries = Vec::with_capacity(req.refs.len());
    for reference in req.refs.as_slice() {
        if parts::is_part(reference) {
            // `import` compares every file of the part before anything of the chat is live here,
            // and refuses one that this computer has otherwise. Until then neither it nor
            // `activate` replaces anything, so nothing here can be lost.
            entries.push(DivergedEntry::new(DivergedState::AtCut));
            continue;
        }
        let kind = check_ref(reference)
            .map_err(|why| ErrorBody::new(RefusalCode::InvalidRequest, why.message))?;
        let key = local_key(cuts, kind, reference)?;
        let (closed, held, going) = cuts
            .db
            .with_read(|conn| {
                let held =
                    runner_held(conn, &key)? && !bring_back::replaceable_elsewhere(conn, &key)?;
                Ok((kept_copy(conn, &key)?, held, being_deleted(conn, &key)?))
            })
            .map_err(cuts::store_error)?;
        if going {
            return Err(still_deleted(&reference.r#ref));
        }
        let state = match (closed, held) {
            (Some(closed), true) => {
                let receiver =
                    receiver.ok_or_else(|| unavailable("the move receiver is not running"))?;
                let incoming = receiver
                    .door
                    .cut_metadata(req.cut_id.as_str(), &key)
                    .await
                    .map_err(|why| match why.code.as_str() {
                        "cut_takeover_closed" | "cut_item_missing" => {
                            ErrorBody::new(RefusalCode::ExternalNotPresent, why.to_string())
                        }
                        _ => door_refusal(why),
                    })?;
                if cuts::compare_closed(&closed, &incoming).is_some() {
                    DivergedState::AtCut
                } else {
                    DivergedState::Advanced
                }
            }
            (None, false) => DivergedState::AtCut,
            _ => DivergedState::Unknown,
        };
        entries.push(DivergedEntry::new(state));
    }
    Ok(value(DivergedReply::new(entries)))
}

fn held(key: &str) -> ErrorBody {
    ErrorBody::new(
        RefusalCode::LocalAdvanced,
        format!("the local copy of {key} cannot be proved to be at the cut"),
    )
}

fn snapshot_error(error: runner_snapshot::Error) -> ErrorBody {
    match error {
        runner_snapshot::Error::Sql(error) => cuts::store_error(error),
        other => failed(other.code(), other.to_string()),
    }
}

/// The name and the text of a refusal, for a caller outside a move.
pub fn named(error: ErrorBody) -> (String, String) {
    let reason = error
        .detail
        .as_ref()
        .and_then(|detail| detail["reason"].as_str());
    let code = match reason {
        Some(reason) => reason.to_owned(),
        None if error.code == RefusalCode::Unavailable => "unavailable".to_owned(),
        None => "receiver_refused".to_owned(),
    };
    (code, error.message)
}

pub fn failed(code: &str, message: impl Into<String>) -> ErrorBody {
    ErrorBody::with_participant_failed_detail(ParticipantFailedDetail::new(code), message)
}

pub fn digest_mismatch(reason: &str, message: impl Into<String>) -> ErrorBody {
    ErrorBody::with_digest_mismatch_detail(DigestMismatchDetail::new(reason), message)
}

fn door_refusal(error: DoorError) -> ErrorBody {
    let message = format!("Engram {}: {}", error.code, error.message);
    match error.code.as_str() {
        "not_found" | "cut_not_published" | "cut_import_pending" | "cut_range_not_local" => {
            ErrorBody::new(RefusalCode::CutNotReady, message)
        }
        "cut_item_missing" | "cut_takeover_closed" | "offset_out_of_range" | "below_floor" => {
            failed(&error.code, message)
        }
        _ => unavailable(message),
    }
}
