use super::{
    cuts::{self, Cuts},
    unavailable, value,
};
use crate::{
    agent_streams::door::{Digest, Door, DoorError, Transport},
    runner_snapshot,
};
use cortexkit_role_agent_data::{
    errors::{
        Detail, DigestMismatchDetail, ErrorBody, IncompatibleVersionDetail,
        ParticipantFailedDetail, RefusalCode,
    },
    import::{ImportReply, ImportedItem},
    refs::{is_session_ref, Ref},
    request::{CutRequest, Request},
    step::Step,
    EmptyReply,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

mod folder;
mod host;
mod journal;
mod stage;
#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) use folder::tests::{root as test_root, Inventory as TestInventory};
pub(crate) use folder::Registry;
pub(crate) use host::Host;
pub(crate) use journal::FileHost;
pub(crate) use journal::{CLAUDE_MOVE_VERSION, PI_MOVE_VERSION};

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Kind {
    #[default]
    OpenCode,
    Pi,
    ClaudeCode,
}

impl Kind {
    pub(crate) fn harness(self) -> &'static str {
        match self {
            Self::OpenCode => crate::opencode2::HARNESS,
            Self::Pi => crate::pi_head::HARNESS,
            Self::ClaudeCode => crate::claude_code::HARNESS,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::OpenCode => "OpenCode 2",
            Self::Pi => "Pi",
            Self::ClaudeCode => "Claude Code",
        }
    }
}

pub(crate) struct Receiver {
    root: PathBuf,
    door: Door<dyn Transport>,
    registry: Arc<dyn Registry>,
    opencode: Option<Arc<dyn Host>>,
    pi: Option<FileHost>,
    claude_code: Option<FileHost>,
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct Pending {
    pub folder: folder::Folder,
    pub native: String,
    pub agent: String,
    #[serde(default)]
    pub kind: Kind,
    // The local Pi journal may have a different first-line length from the cut.
    // Stream handoff needs both lengths to map the covered file offset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pi_header: Option<journal::PiHeaderLengths>,
    version: String,
    digest: Digest,
}

impl Receiver {
    pub(crate) fn new(
        root: &Path,
        door: Arc<dyn Transport>,
        registry: Arc<dyn Registry>,
        opencode: Option<Arc<dyn Host>>,
    ) -> Self {
        Self {
            root: root.join("agent-move-staging"),
            door: Door::new(door),
            registry,
            opencode,
            pi: None,
            claude_code: None,
        }
    }

    pub(crate) fn with_file_hosts(
        mut self,
        pi: Option<FileHost>,
        claude_code: Option<FileHost>,
    ) -> Self {
        self.pi = pi;
        self.claude_code = claude_code;
        self
    }

    pub(crate) fn pi_paths(
        &self,
        key: &str,
    ) -> Result<crate::runner::host::PrivateHostPaths, ErrorBody> {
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

    fn host(&self, kind: Kind) -> Result<&dyn Host, ErrorBody> {
        let host = match kind {
            Kind::OpenCode => self.opencode.as_deref(),
            Kind::Pi => self.pi.as_ref().map(|host| host as &dyn Host),
            Kind::ClaudeCode => self.claude_code.as_ref().map(|host| host as &dyn Host),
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
        cuts: &Cuts,
        request: &Request,
        req: &CutRequest,
    ) -> Result<Value, ErrorBody> {
        let id = req.cut_id.as_str();
        let result = self.stage(cuts, request, req).await;
        if result.is_err() && matches!(cuts.status(id), Ok(Step::None)) {
            self.remove_files(id);
        }
        result
    }

    async fn stage(
        &self,
        cuts: &Cuts,
        request: &Request,
        req: &CutRequest,
    ) -> Result<Value, ErrorBody> {
        let id = req.cut_id.as_str();
        let refs = req.refs.as_slice();
        let mut staged = Vec::with_capacity(refs.len());
        let mut items = Vec::with_capacity(refs.len());
        if !refs.is_empty() {
            for reference in refs {
                self.host(check_ref(reference)?)?;
                let key = &reference.r#ref;
                let exists = cuts
                    .db
                    .with_read(|conn| locally_held(conn, key))
                    .map_err(cuts::store_error)?;
                if exists {
                    return Err(held(key));
                }
            }
            stage::mkdir(&self.root)?;
            stage::mkdir(&self.root.join(id))?;
            for reference in refs {
                let kind = check_ref(reference)?;
                let host = self.host(kind)?.connect().await?;
                let version = host.version().await?;
                let key = &reference.r#ref;
                let path = self.path(id, key);
                let digest = stage::download(&self.door, id, key, &path).await?;
                let loaded = load(cuts, key, path, digest.clone(), kind).await?;
                check_version(kind, &loaded.source.host_version, &version)?;
                let folder = folder::find(self.registry.as_ref(), &loaded.source.agent_id).await?;
                let pi_header = if kind == Kind::Pi {
                    Some(journal::pi_header(&loaded.file, &folder.path)?.lengths)
                } else {
                    None
                };
                let pending = Pending {
                    folder,
                    kind,
                    pi_header,
                    native: loaded.native,
                    agent: loaded.source.agent_id,
                    version: loaded.source.host_version,
                    digest,
                };
                if host.target(key, &pending)?.present().await? {
                    return Err(held(key));
                }
                items.push(ImportedItem::new(
                    key,
                    pending.digest.end,
                    &pending.digest.digest,
                ));
                staged.push((key, pending));
            }
        }
        let reply = value(ImportReply::new(items));
        cuts.db.with_conn_fenced(|tx| {
            // Check every ref before writing any; another cut or a fresh admission may
            // have installed the same logical or native session while the door was read.
            for (key, pending) in &staged {
                if locally_held(tx, key)? || native_reserved(tx, &pending.native)? {
                    return Ok(Err(held(key)));
                }
            }
            cuts::finish(tx, request, Step::Imported, &reply)?;
            for (key, pending) in &staged {
                tx.execute(
                    "INSERT INTO runner_move_receive(session_ref,cut_id,native_session,metadata) VALUES (?1,?2,?3,?4)",
                    params![key, id, pending.native, value(pending).to_string()],
                )?;
            }
            Ok(Ok(()))
        }).map_err(cuts::store_error)??;
        Ok(reply)
    }

    pub(crate) async fn activate(
        &self,
        cuts: &Cuts,
        request: &Request,
        req: &CutRequest,
    ) -> Result<Value, ErrorBody> {
        let id = req.cut_id.as_str();
        let entries = staged(cuts, id)?;
        if entries.len() != req.refs.len() {
            return Err(failed(
                "staging_missing",
                "the cut does not hold a staged copy of every requested session",
            ));
        }
        let mut snapshots = Vec::with_capacity(entries.len());
        if !entries.is_empty() {
            self.check_files(id, &entries).await?;
            for entry in entries {
                let Staged {
                    key,
                    pending,
                    started,
                } = entry;
                let kind = pending.kind;
                let host = self.host(kind)?.connect().await?;
                let version = host.version().await?;
                if !version_pair(kind, &pending.version, &version) {
                    return Err(failed(
                        "receiver_host_version_changed",
                        format!(
                            "{} changed from {} to {version} after staging",
                            kind.name(),
                            pending.version
                        ),
                    ));
                }
                let mut loaded = load(
                    cuts,
                    &key,
                    self.path(id, &key),
                    pending.digest.clone(),
                    kind,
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
                if !Path::new(&pending.folder.path).is_dir() {
                    return Err(failed(
                        "receiver_folder_missing",
                        "the receiver's staged project folder is no longer on disk",
                    ));
                }
                if kind == Kind::Pi {
                    let folder = pending.folder.path.clone();
                    let lengths = pending.pi_header;
                    loaded = tokio::task::spawn_blocking(move || {
                        let edit = journal::pi_header(&loaded.file, &folder)?;
                        if lengths != Some(edit.lengths) {
                            return Err(digest_mismatch(
                                "staging_identity_mismatch",
                                "the staged Pi header lengths differ from the recorded cut",
                            ));
                        }
                        edit.apply(
                            Arc::get_mut(&mut loaded.file)
                                .expect("loaded journal has no other holders"),
                        );
                        Ok(loaded)
                    })
                    .await
                    .map_err(cuts::store_error)??;
                }
                let target = host.target(&key, &pending)?;
                let present = target.present().await?;
                if present && !started {
                    return Err(held(&key));
                }
                if !present {
                    // This intent survives a lost reply. A repeat verifies an existing
                    // native copy instead of replacing it or importing it again.
                    target.rebuild(&loaded, &pending, || cuts.db.with_conn_fenced(|tx| {
                        if runner_held(tx, &key)? {
                            return Ok(Err(held(&key)));
                        }
                        if tx.execute("UPDATE runner_move_receive SET started=1 WHERE cut_id=?1 AND session_ref=?2", params![id, key])? != 1 {
                            return Err(rusqlite::Error::InvalidQuery);
                        }
                        Ok(Ok(()))
                    }).map_err(cuts::store_error)?).await?;
                }
                target.verify(&loaded, &pending).await?;
                snapshots.push((key, loaded.stream.state));
            }
        }
        let reply = value(EmptyReply::new());
        let mut rejected = None;
        let written = cuts.db.with_conn_fenced(|tx| {
            for (key, bytes) in &snapshots {
                if runner_held(tx, key)? {
                    rejected = Some(held(key));
                    return Err(rusqlite::Error::InvalidQuery);
                }
                if let Err(error) = runner_snapshot::apply(tx, bytes) {
                    rejected = Some(snapshot_error(error));
                    return Err(rusqlite::Error::InvalidQuery);
                }
            }
            cuts::finish(tx, request, Step::Activated, &reply)
        });
        if let Some(error) = rejected {
            return Err(error);
        }
        written.map_err(cuts::store_error)?;
        self.remove_files(id);
        Ok(reply)
    }

    pub(crate) async fn check_abort(&self, cuts: &Cuts, id: &str) -> Result<(), ErrorBody> {
        let entries = staged(cuts, id)?;
        if entries.iter().any(|entry| entry.started) {
            return Err(unavailable(
                "native activation has started; repeat activate to finish the move",
            ));
        }
        self.check_files(id, &entries).await
    }

    async fn check_files(&self, cut: &str, entries: &[Staged]) -> Result<(), ErrorBody> {
        let files: Vec<_> = entries
            .iter()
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

    pub(crate) fn remove_files(&self, cut: &str) {
        match fs::remove_dir_all(self.root.join(cut)) {
            Ok(()) => {
                if let Err(error) = stage::sync_directory(&self.root) {
                    tracing::warn!(cut, reason = %error.message, "could not sync move staging cleanup");
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => tracing::warn!(cut, %error, "could not remove private move staging"),
        }
    }
}

struct Loaded {
    stream: stage::Stream,
    file: Arc<Vec<u8>>,
    native: String,
    source: runner_snapshot::Source,
    newest: Option<String>,
}

async fn load(
    cuts: &Cuts,
    key: &str,
    path: PathBuf,
    digest: Digest,
    kind: Kind,
) -> Result<Loaded, ErrorBody> {
    let db = cuts.db.clone();
    let key = key.to_owned();
    tokio::task::spawn_blocking(move || {
        let mut stream = stage::replay(&path, &digest, kind)?;
        let (source, newest) = db
            .with_read(|conn| Ok(runner_snapshot::inspect_move(conn, &stream.state, &key)))
            .map_err(cuts::store_error)?
            .map_err(snapshot_error)?;
        let bad = |message| failed("invalid_cut_stream", message);
        if source.harness != kind.harness() {
            return Err(bad(
                "the cut's harness does not match the requested reference kind",
            ));
        }
        let native = if kind == Kind::OpenCode {
            let info: Value = serde_json::from_slice(
                stream
                    .replay
                    .info
                    .as_deref()
                    .ok_or_else(|| bad("the cut has no session info"))?,
            )
            .map_err(|error| failed("invalid_cut_stream", error.to_string()))?;
            if newest
                .as_ref()
                .is_some_and(|newest| !stream.replay.records.iter().any(|(id, _)| id == newest))
            {
                return Err(bad(
                    "the native history does not hold the runner's newest indexed entry",
                ));
            }
            info["id"]
                .as_str()
                .filter(|id| !id.is_empty())
                .ok_or_else(|| bad("the cut has no native session id"))?
                .to_owned()
        } else {
            journal::native(kind, &stream.replay.file)?
        };
        if let Some(header) = &stream.replay.header {
            if header["format"] != 1
                || header["session_ref"] != key
                || header["harness"] != source.harness
                || (kind == Kind::OpenCode && header["host_version"] != source.host_version)
                || header["native_session"] != native
            {
                return Err(bad(
                    "the stream header does not match its runner_state or native session",
                ));
            }
        }
        Ok(Loaded {
            file: Arc::new(std::mem::take(&mut stream.replay.file)),
            stream,
            native,
            source,
            newest,
        })
    })
    .await
    .map_err(cuts::store_error)?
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

fn runner_held(conn: &Connection, key: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_session WHERE session_ref=?1)
           OR EXISTS(SELECT 1 FROM harness_runner_pending_import WHERE session_ref=?1)",
        [key],
        |r| r.get(0),
    )
}

fn locally_held(conn: &Connection, key: &str) -> rusqlite::Result<bool> {
    Ok(runner_held(conn, key)?
        || conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM runner_move_receive WHERE session_ref=?1)",
            [key],
            |r| r.get::<_, bool>(0),
        )?)
}

fn native_reserved(conn: &Connection, native: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_move_receive WHERE native_session=?1)",
        [native],
        |r| r.get(0),
    )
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

pub(crate) fn pending_lineage(conn: &Connection, key: &str) -> rusqlite::Result<(String, u64)> {
    conn.query_row(
        "SELECT json_extract(CAST(snapshot AS TEXT), '$.session.lineage'),
                json_extract(CAST(snapshot AS TEXT), '$.session.lineage_no')
         FROM harness_runner_pending_import WHERE session_ref=?1",
        [key],
        |row| Ok((row.get(0)?, row.get::<_, i64>(1)? as u64)),
    )
}

pub(crate) fn take_pending(tx: &rusqlite::Transaction<'_>, key: &str) -> rusqlite::Result<()> {
    if !runner_snapshot::take_pending(tx, key)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    // Keep the cut metadata after taking the pending rows. Until streaming handoff is
    // implemented it fences this head from starting a new stream over the source's cut.
    Ok(())
}

pub(crate) fn stream_fences(
    db: &cortexkit_store::SqliteStore,
) -> Result<std::collections::BTreeSet<String>, crate::Error> {
    Ok(db.with_read(|conn| {
        conn.prepare("SELECT session_ref FROM runner_move_receive")?
            .query_map([], |row| row.get(0))?
            .collect()
    })?)
}

pub(crate) fn stream_fenced(
    db: &cortexkit_store::SqliteStore,
    key: &str,
) -> Result<bool, crate::Error> {
    Ok(db.with_read(|conn| {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM runner_move_receive WHERE session_ref=?1)",
            [key],
            |r| r.get(0),
        )
    })?)
}

fn check_ref(reference: &Ref) -> Result<Kind, ErrorBody> {
    let kind = match reference.ref_kind.as_str() {
        "opencode2-session" => Kind::OpenCode,
        "pi-session" => Kind::Pi,
        "claude-code-session" => Kind::ClaudeCode,
        _ => {
            return Err(failed(
                "receiver_harness_unsupported",
                format!("this receiver cannot import {}", reference.ref_kind),
            ))
        }
    };
    if !is_session_ref(&reference.r#ref) {
        return Err(ErrorBody::new(
            RefusalCode::InvalidRequest,
            "the ref must be a session reference",
        ));
    }
    Ok(kind)
}

fn version_pair(kind: Kind, found: &str, required: &str) -> bool {
    found == required
        && match kind {
            Kind::OpenCode => true,
            Kind::Pi => found == PI_MOVE_VERSION,
            Kind::ClaudeCode => found == CLAUDE_MOVE_VERSION,
        }
}

pub(crate) fn check_version(kind: Kind, found: &str, required: &str) -> Result<(), ErrorBody> {
    if version_pair(kind, found, required) {
        return Ok(());
    }
    Err(ErrorBody::with_typed_detail(Detail::IncompatibleVersion(IncompatibleVersionDetail::new(found, required)),
        format!("the cut uses {} {found} and this computer runs {required}; that version pair has not been proven", kind.name())))
}

pub(crate) fn claude_move_version(path: &Path, native: &str) -> std::io::Result<Option<String>> {
    journal::latest_claude_version(std::io::BufReader::new(fs::File::open(path)?), native)
}

fn held(key: &str) -> ErrorBody {
    ErrorBody::new(
        RefusalCode::LocalAdvanced,
        format!("the receiver already holds a copy of {key}; moving back is not supported yet"),
    )
}

fn snapshot_error(error: runner_snapshot::Error) -> ErrorBody {
    match error {
        runner_snapshot::Error::Sql(error) => cuts::store_error(error),
        other => failed(other.code(), other.to_string()),
    }
}

fn failed(code: &str, message: impl Into<String>) -> ErrorBody {
    ErrorBody::with_participant_failed_detail(ParticipantFailedDetail::new(code), message)
}

fn digest_mismatch(reason: &str, message: impl Into<String>) -> ErrorBody {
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
