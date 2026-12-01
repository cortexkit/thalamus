use super::{
    cuts::{self, Cuts},
    unavailable, value,
};
use crate::{
    agent_streams::{
        door::{Digest, Door, DoorError, Transport},
        restore::import_body,
    },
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
mod stage;
#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) use folder::tests::{root as test_root, Inventory as TestInventory};
pub(crate) use folder::Registry;
pub(crate) use host::Host;

const REF_KIND: &str = "opencode2-session";
const PROVEN_CROSS_VERSION: &[(&str, &str)] = &[];

pub(crate) struct Receiver {
    root: PathBuf,
    door: Door<dyn Transport>,
    registry: Arc<dyn Registry>,
    host: Option<Arc<dyn Host>>,
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct Pending {
    pub folder: folder::Folder,
    pub native: String,
    pub agent: String,
    version: String,
    digest: Digest,
}

impl Receiver {
    pub(crate) fn new(
        root: &Path,
        door: Arc<dyn Transport>,
        registry: Arc<dyn Registry>,
        host: Option<Arc<dyn Host>>,
    ) -> Self {
        Self {
            root: root.join("agent-move-staging"),
            door: Door::new(door),
            registry,
            host,
        }
    }

    fn host(&self) -> Result<&dyn Host, ErrorBody> {
        self.host.as_deref().ok_or_else(|| {
            failed(
                "receiver_harness_missing",
                "the receiver hosts no OpenCode 2 heads server",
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
                check_ref(reference)?;
                let key = &reference.r#ref;
                let exists = cuts
                    .db
                    .with_read(|conn| locally_held(conn, key))
                    .map_err(cuts::store_error)?;
                if exists {
                    return Err(held(key));
                }
            }
            let server = self.host()?.connect().await?;
            let version = server.version().await?;
            stage::mkdir(&self.root)?;
            stage::mkdir(&self.root.join(id))?;
            for reference in refs {
                let key = &reference.r#ref;
                let path = self.path(id, key);
                let digest = stage::download(&self.door, id, key, &path).await?;
                let loaded = load(cuts, key, path, digest.clone()).await?;
                check_version(&loaded.source.host_version, &version)?;
                if server.session_info(&loaded.native).await?.is_some() {
                    return Err(held(key));
                }
                let folder = folder::find(self.registry.as_ref(), &loaded.source.agent_id).await?;
                items.push(ImportedItem::new(key, digest.end, &digest.digest));
                staged.push((
                    key,
                    Pending {
                        folder,
                        native: loaded.native,
                        agent: loaded.source.agent_id,
                        version: loaded.source.host_version,
                        digest,
                    },
                ));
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
            let server = self.host()?.connect().await?;
            let version = server.version().await?;
            for entry in entries {
                let Staged {
                    key,
                    pending,
                    started,
                } = entry;
                if !version_pair(&pending.version, &version) {
                    return Err(failed(
                        "receiver_host_version_changed",
                        format!(
                            "OpenCode changed from {} to {version} after staging",
                            pending.version
                        ),
                    ));
                }
                let loaded = load(cuts, &key, self.path(id, &key), pending.digest.clone()).await?;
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
                let present = server.session_info(&pending.native).await?.is_some();
                if present && !started {
                    return Err(held(&key));
                }
                if !present {
                    let body = import_body(
                        loaded
                            .stream
                            .replay
                            .info
                            .as_deref()
                            .expect("validated session info"),
                        &loaded.stream.replay.records,
                        &pending.folder.path,
                    )
                    .map_err(|why| failed("invalid_cut_stream", why.to_string()))?;
                    cuts.db.with_conn_fenced(|tx| {
                        if runner_held(tx, &key)? {
                            return Ok(Err(held(&key)));
                        }
                        if tx.execute("UPDATE runner_move_receive SET started=1 WHERE cut_id=?1 AND session_ref=?2", params![id, key])? != 1 {
                            return Err(rusqlite::Error::InvalidQuery);
                        }
                        Ok(Ok(()))
                    }).map_err(cuts::store_error)??;
                    // This intent survives a lost HTTP reply. A repeat verifies an existing
                    // native copy instead of issuing a replacement or importing it again.
                    let reply = server.import(body).await?;
                    if reply["id"].as_str() != Some(&pending.native) {
                        return Err(failed(
                            "opencode_import_identity",
                            "OpenCode imported a different session id",
                        ));
                    }
                }
                host::verify(
                    server.as_ref(),
                    &loaded.stream.replay,
                    &pending.native,
                    &pending.folder.path,
                )
                .await?;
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
    native: String,
    source: runner_snapshot::Source,
}

async fn load(cuts: &Cuts, key: &str, path: PathBuf, digest: Digest) -> Result<Loaded, ErrorBody> {
    let db = cuts.db.clone();
    let key = key.to_owned();
    tokio::task::spawn_blocking(move || {
        let stream = stage::replay(&path, &digest)?;
        let (source, newest) = db
            .with_read(|conn| Ok(runner_snapshot::inspect_move(conn, &stream.state, &key)))
            .map_err(cuts::store_error)?
            .map_err(snapshot_error)?;
        let bad = |message| failed("invalid_cut_stream", message);
        if source.harness != crate::opencode2::HARNESS {
            return Err(bad("the cut's harness is not OpenCode 2"));
        }
        let info: Value = serde_json::from_slice(
            stream
                .replay
                .info
                .as_deref()
                .ok_or_else(|| bad("the cut has no session info"))?,
        )
        .map_err(|error| failed("invalid_cut_stream", error.to_string()))?;
        let native = info["id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| bad("the cut has no native session id"))?;
        if let Some(header) = &stream.replay.header {
            if header["format"] != 1
                || header["session_ref"] != key
                || header["harness"] != source.harness
                || header["host_version"] != source.host_version
                || header["native_session"] != native
            {
                return Err(bad(
                    "the stream header does not match its runner_state or session info",
                ));
            }
        }
        if let Some(newest) = newest {
            if !stream.replay.records.iter().any(|(id, _)| id == &newest) {
                return Err(bad(
                    "the native history does not hold the runner's newest indexed entry",
                ));
            }
        }
        Ok(Loaded {
            stream,
            native: native.to_owned(),
            source,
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

fn check_ref(reference: &Ref) -> Result<(), ErrorBody> {
    if reference.ref_kind != REF_KIND {
        return Err(failed(
            "receiver_harness_unsupported",
            format!("this receiver cannot import {} yet", reference.ref_kind),
        ));
    }
    if !is_session_ref(&reference.r#ref) {
        return Err(ErrorBody::new(
            RefusalCode::InvalidRequest,
            "OpenCode 2 ref must be a session reference",
        ));
    }
    Ok(())
}

fn version_pair(found: &str, required: &str) -> bool {
    found == required || PROVEN_CROSS_VERSION.contains(&(found, required))
}

fn check_version(found: &str, required: &str) -> Result<(), ErrorBody> {
    if version_pair(found, required) {
        return Ok(());
    }
    Err(ErrorBody::with_typed_detail(Detail::IncompatibleVersion(IncompatibleVersionDetail::new(found, required)),
        format!("the cut uses OpenCode {found} but this computer runs {required}; that version pair has not been proven")))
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
