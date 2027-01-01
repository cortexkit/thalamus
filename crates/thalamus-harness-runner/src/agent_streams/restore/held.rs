//! Replacing a restored copy whose history went to another computer.
use super::{blocking, frame, version, Cursor, Restorer, Source};
use crate::agent_data::receive::{spool, stage};
use crate::agent_streams::door::{Door, Transport, PAYLOAD_CAP};
use crate::agent_streams::{bring_back, hash, journal, producer::Head};
use crate::runner::Runner;
use frame::{Frame, Kind};
use std::io::{self, BufRead, BufReader, Read, Seek, Write};
use std::path::{Path, PathBuf};
use tempfile::NamedTempFile;

type Why = (String, String);

pub(in crate::agent_streams) const INCOMPLETE: &str = "held_stream_incomplete";
pub(in crate::agent_streams) const JOURNAL_UNREADABLE: &str = "held_journal_unreadable";
pub(in crate::agent_streams) const BILLING_UNVERIFIED: &str = "held_billing_unverified";

fn problem(code: &str, message: impl ToString) -> Why {
    (code.into(), message.to_string())
}

fn unavailable(error: impl ToString) -> Why {
    problem("unavailable", error)
}

fn incomplete() -> Why {
    problem(
        INCOMPLETE,
        "the backup does not contain all of the local chat's history",
    )
}

fn spool_path(root: &Path, session: &str) -> PathBuf {
    root.join("held-chat-restore")
        .join(hash::digest_hex(session.as_bytes()))
}

pub(crate) fn forget_spool(runner: &Runner, session: &str) {
    let Ok(root) = runner.move_root() else { return };
    if let Err(error) = std::fs::remove_file(spool_path(root, session)) {
        if error.kind() != io::ErrorKind::NotFound {
            tracing::warn!(target: "agent_streams", %session, %error, "could not remove the completed chat's restore spool");
        }
    }
}

impl Restorer {
    pub(in crate::agent_streams) async fn replace_held(
        &self,
        runner: &Runner,
        cursor: &Cursor,
    ) -> Result<(), Why> {
        let session = &cursor.session_ref;
        let _still_here = runner
            .enter_return(session)
            .map_err(|why| (why.code, why.message))?;
        let head = self
            .stream_head(session)
            .map_err(|why| (why.code, why.message))?;
        let root = runner.move_root().map_err(|why| (why.code, why.message))?;
        let path = spool_path(root, session);
        let dir = path.parent().expect("restore spool directory");
        stage::mkdir(dir).map_err(|why| unavailable(why.message))?;
        let started = bring_back::importing(runner.db(), session).map_err(unavailable)?;
        let mut download = None;
        let raw = match crate::private_fs::open_regular(&path) {
            Ok(file) if started => file,
            Err(error) if error.kind() != io::ErrorKind::NotFound => {
                return Err(unavailable(error))
            }
            _ => {
                let mut file = crate::private_fs::temp_file_in(dir).map_err(unavailable)?;
                download_stream(&self.door, &cursor.container, &mut file).await?;
                file.as_file().sync_all().map_err(unavailable)?;
                let raw = file.reopen().map_err(unavailable)?;
                download = Some(file);
                raw
            }
        };
        match &head.source {
            Source::File { path: file } => {
                runner
                    .stop_closed_for_rebuild(session, false)
                    .await
                    .map_err(|why| unavailable(why.message))?;
                let path = file.clone();
                let host_record = runner
                    .session(session)
                    .map_err(|why| (why.code, why.message))?
                    .ok_or_else(incomplete)?;
                let host = runner.host_for(&host_record).map_err(unavailable)?.clone();
                let project = head.project_root.clone();
                let native = head.native.clone();
                let name = session.clone();
                let stage_head = head.clone();
                let staged = blocking(move || {
                    stage_file(raw, &path, &stage_head, |header| {
                        host.fit_to_folder(header, &project)
                    })
                })
                .await?;
                recheck(runner, session)?;
                let host = runner.host_for(&host_record).map_err(unavailable)?;
                host.before_restored_file_replacement(
                    file,
                    &name,
                    &native,
                    staged.as_file().metadata().map_err(unavailable)?.len(),
                )
                .map_err(unavailable)?;
                staged.persist(file).map_err(unavailable)?;
                sync_parent(file)?;
            }
            Source::Journal { file, .. } => {
                runner
                    .stop_closed_for_rebuild(session, false)
                    .await
                    .map_err(|why| unavailable(why.message))?;
                let host = self.journal_host()?.clone();
                let place = host.folder(file).ok_or_else(incomplete)?;
                let data = host.root().to_owned();
                let source = head.source.clone();
                let had_file = crate::agent_data::receive::journal::present(file)
                    .map_err(|why| unavailable(why.message))?;
                let stage_head = head.clone();
                let (info, records) =
                    blocking(move || stage_records(raw, &data, &stage_head, true, None)).await?;
                let checked = records.clone();
                let check_host = host.clone();
                if had_file {
                    blocking(move || {
                        journal::write::covers(check_host.as_ref(), &source, &checked)
                            .map_err(|why| problem(why.code, why.message))
                    })
                    .await?;
                }
                recheck(runner, session)?;
                let native: String = cursor.native_session.clone();
                blocking(move || {
                    journal::write::write(
                        &journal::write::Order {
                            host: host.as_ref(),
                            native: &native,
                            place: &place,
                            earlier: None,
                            info: &info,
                        },
                        &mut spool::lock(&records),
                    )
                    .map_err(|why| problem(why.code, why.message))?;
                    Ok(())
                })
                .await?;
            }
            Source::Records {
                database,
                server,
                native,
            } => {
                let host = self.import_host()?;
                if !host.supports_import_file() {
                    return Err(problem(
                        "held_replace_unsupported",
                        "this server cannot import a staged replacement",
                    ));
                }
                self.start_server(&head).await?;
                let running = host.version(server).await.map_err(unavailable)?;
                let folder = head.project_root.clone();
                let data = dir.to_owned();
                let version = cursor.host_version.clone();
                let stage_head = head.clone();
                let (info, records) = blocking(move || {
                    stage_records(raw, &data, &stage_head, false, Some((&running, &version)))
                })
                .await?;
                let name = native.clone();
                let db = database.clone();
                let checked = records.clone();
                let exists = host.holds(server, native).await.map_err(unavailable)?;
                if started
                    && exists
                    && blocking(move || messages_match(&db, &name, &checked, true)).await?
                {
                    return Ok(());
                }
                if !started {
                    runner
                        .stop_closed_for_rebuild(session, true)
                        .await
                        .map_err(|why| unavailable(why.message))?;
                }
                if exists {
                    let name = native.clone();
                    let db = database.clone();
                    let checked = records.clone();
                    if !blocking(move || messages_match(&db, &name, &checked, false)).await? {
                        return Err(incomplete());
                    }
                }
                let checked = records.clone();
                let (body, seq) = blocking(move || {
                    let mut records = spool::lock(&checked);
                    let seq = records
                        .return_import_seq()
                        .map_err(|why| unavailable(why.message))?;
                    let body = records
                        .import_body(&info, &folder)
                        .map_err(|why| unavailable(why.message))?;
                    Ok((body, seq))
                })
                .await?;
                recheck(runner, session)?;
                if let Some(file) = download {
                    file.persist(&path).map_err(unavailable)?;
                    sync_parent(&path)?;
                }
                let data = body.open().map_err(unavailable)?;
                runner
                    .publish_return_billing_cut(session, native, seq)
                    .map_err(|why| problem(BILLING_UNVERIFIED, why))?;
                bring_back::begin_import(runner, session).map_err(unavailable)?;
                if exists {
                    host.remove(server, native).await.map_err(unavailable)?;
                }
                let imported = host
                    .import_file(server, data, body.len())
                    .await
                    .map_err(|why| problem("agent_stream_import_refused", why))?;
                let name = native.clone();
                let db = database.clone();
                if imported["id"].as_str() != Some(native)
                    || !blocking(move || messages_match(&db, &name, &records, true)).await?
                {
                    return Err(problem(
                        "agent_stream_import_incomplete",
                        "the staged history was not read back from the server",
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Keep the pages on disk. A native snapshot can be the size of the whole chat, so even
/// frame decoding waits for replay from this file, where it can take a bounded reader.
async fn download_stream(
    door: &Door<dyn Transport>,
    container: &str,
    out: &mut NamedTempFile,
) -> Result<(), Why> {
    let remote = |why: super::super::door::DoorError| (why.code, why.message);
    let bad = |message| problem("held_stream_unverified", message);
    let local = door.digest(container, None).await.map_err(remote)?;
    let mut at = local.floor;
    let mut hash = hash::from_midstate(&local.midstate, at).map_err(unavailable)?;
    let mut end = None;
    while end != Some(at) {
        let page = door
            .read(container, at, PAYLOAD_CAP as u64)
            .await
            .map_err(remote)?;
        if *end.get_or_insert(page.stream_end) != page.stream_end || page.end_offset < at {
            return Err(bad("the stream changed during the download"));
        }
        if page.bytes.is_empty() && page.end_offset != page.stream_end {
            return Err(bad("the download did not reach the end of the stream"));
        }
        hash.update(&page.bytes);
        out.write_all(&page.bytes).map_err(unavailable)?;
        at = page.end_offset;
    }
    if local.floor == at {
        return Err(problem(
            "held_stream_missing",
            "the backup gives no bytes for the held chat",
        ));
    }
    let last = door.read(container, at, 1).await.map_err(remote)?;
    if last.stream_end != at || !last.bytes.is_empty() {
        return Err(bad("the stream changed before the replacement was ready"));
    }
    match door.digest(container, Some(at)).await {
        Ok(digest) if digest.digest == hash.hex() => Ok(()),
        Ok(_) => Err(bad("the download does not match the backup's digest")),
        // A cloud-only stream may be ahead of the local store. Only a read from zero
        // can establish a whole stream without the digest that authenticates a trim.
        Err(why) if why.code == "offset_out_of_range" && local.end < at && local.floor == 0 => {
            Ok(())
        }
        Err(why) => Err(remote(why)),
    }
}

fn recheck(runner: &Runner, session: &str) -> Result<(), Why> {
    let safe = runner
        .db()
        .with_read(|conn| {
            let Some(at) = bring_back::held_files_since(conn, session)? else {
                return Ok(false);
            };
            Ok(!runner.is_arriving(session) && !bring_back::written_since(conn, session, at)?)
        })
        .map_err(unavailable)?;
    if !safe {
        return Err(problem(
            bring_back::WRITTEN_SINCE_RESTORE,
            "local work prevents replacement of the restored chat",
        ));
    }
    Ok(())
}

fn sync_parent(_path: &Path) -> Result<(), Why> {
    #[cfg(unix)]
    if let Some(parent) = _path.parent() {
        std::fs::File::open(parent)
            .and_then(|dir| dir.sync_all())
            .map_err(unavailable)?;
    }
    Ok(())
}

fn read_spool(
    file: std::fs::File,
    start: u64,
    mut take: impl FnMut(Kind, u64, u64, &mut dyn Read) -> Result<(), Why>,
) -> Result<(), Why> {
    let mut file = BufReader::with_capacity(PAYLOAD_CAP, file);
    let mut offset = start;
    while !file.fill_buf().map_err(unavailable)?.is_empty() {
        let truncated = || {
            problem(
                "agent_stream_truncated",
                format!("the stream ends inside a frame at {offset}"),
            )
        };
        let mut bytes = [0; frame::HEADER_LEN];
        file.read_exact(&mut bytes).map_err(|why| {
            if why.kind() == io::ErrorKind::UnexpectedEof {
                truncated()
            } else {
                unavailable(why)
            }
        })?;
        let (kind, len) =
            frame::parse_header(&bytes, offset).map_err(|why| problem(why.code(), &why))?;
        let mut data = (&mut file).take(len);
        take(kind, offset, len, &mut data)?;
        if data.limit() != 0 {
            return Err(truncated());
        }
        offset += frame::HEADER_LEN as u64 + len;
    }
    Ok(())
}

fn payload(len: u64, data: &mut dyn Read) -> Result<Vec<u8>, Why> {
    stage::check_size(len).map_err(|why| problem("agent_stream_frame_too_long", why.message))?;
    let mut bytes = vec![0; len as usize];
    data.read_exact(&mut bytes).map_err(unavailable)?;
    Ok(bytes)
}

fn header(bytes: &[u8], head: &Head) -> Result<Option<String>, Why> {
    let value: serde_json::Value = serde_json::from_slice(bytes).map_err(unavailable)?;
    if value["session_ref"].as_str() != Some(head.session_ref.as_str())
        || value["native_session"].as_str() != Some(head.native.as_str())
        || value["harness"].as_str() != Some(head.harness.as_str())
    {
        return Err(problem(
            "held_stream_identity",
            "the backup is not the held chat's stream",
        ));
    }
    Ok(value["host_version"].as_str().map(str::to_owned))
}

fn stage_file(
    raw: std::fs::File,
    file: &Path,
    head: &Head,
    fit: impl FnOnce(&mut Vec<u8>),
) -> Result<NamedTempFile, Why> {
    let dir = file.parent().ok_or_else(incomplete)?;
    // Validate the private path before opening the current file or placing a temporary one.
    let exists = crate::agent_data::receive::journal::present(file)
        .map_err(|why| problem(JOURNAL_UNREADABLE, why.message))?;
    let data = rebuild_file(raw, 0, dir, head)?;
    let mut read = BufReader::new(data.reopen().map_err(unavailable)?);
    let mut header = Vec::new();
    crate::agent_data::bounded::line(&mut read, &mut header).map_err(unavailable)?;
    if header.is_empty() {
        return Err(incomplete());
    }
    fit(&mut header);
    let mut staged = crate::private_fs::temp_file_in(dir).map_err(unavailable)?;
    staged.write_all(&header).map_err(unavailable)?;
    io::copy(&mut read, &mut staged).map_err(unavailable)?;
    if exists {
        let unreadable = |why| problem(JOURNAL_UNREADABLE, why);
        let local = crate::private_fs::open_regular(file).map_err(unreadable)?;
        if !prefix(local, staged.reopen().map_err(unreadable)?).map_err(unreadable)? {
            return Err(incomplete());
        }
    }
    staged.as_file().sync_all().map_err(unavailable)?;
    Ok(staged)
}

pub(in crate::agent_streams) fn rebuild_file(
    raw: std::fs::File,
    start: u64,
    dir: &Path,
    head: &Head,
) -> Result<NamedTempFile, Why> {
    let mut data = crate::private_fs::temp_file_in(dir).map_err(unavailable)?;
    read_spool(raw, start, |kind, offset, len, bytes| {
        if offset == start && start != 0 && kind != Kind::FileSnapshot {
            return Err(incomplete());
        }
        match kind {
            Kind::Header => {
                header(&payload(len, bytes)?, head)?;
            }
            Kind::FileSnapshot | Kind::FileAppend => {
                if kind == Kind::FileSnapshot {
                    data.as_file().set_len(0).map_err(unavailable)?;
                    data.rewind().map_err(unavailable)?;
                }
                io::copy(bytes, &mut data).map_err(unavailable)?;
            }
            _ => {
                io::copy(bytes, &mut io::sink()).map_err(unavailable)?;
            }
        }
        Ok(())
    })?;
    Ok(data)
}

fn prefix(mut local: impl Read, mut incoming: impl Read) -> io::Result<bool> {
    let mut left = vec![0; 64 * 1024];
    let mut right = vec![0; left.len()];
    loop {
        let n = local.read(&mut left)?;
        if n == 0 {
            return Ok(true);
        }
        match incoming.read_exact(&mut right[..n]) {
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(false),
            result => result?,
        }
        if left[..n] != right[..n] {
            return Ok(false);
        }
    }
}

fn stage_records(
    raw: std::fs::File,
    dir: &Path,
    head: &Head,
    journal: bool,
    versions: Option<(&str, &str)>,
) -> Result<(Vec<u8>, spool::RecordSpool), Why> {
    rebuild_records(raw, dir, head, journal, versions, None)
}

pub(in crate::agent_streams) fn rebuild_records(
    raw: std::fs::File,
    dir: &Path,
    head: &Head,
    journal: bool,
    versions: Option<(&str, &str)>,
    preview_start: Option<u64>,
) -> Result<(Vec<u8>, spool::RecordSpool), Why> {
    let stage = |why: cortexkit_role_agent_data::errors::ErrorBody| unavailable(why.message);
    let mut records = spool::Records::create(dir).map_err(stage)?;
    let mut info = None;
    let mut streamed_version = None;
    let floor = preview_start.unwrap_or(0);
    read_spool(raw, floor, |kind, start, len, bytes| {
        if start == floor && floor != 0 {
            let checkpoint = if journal {
                Kind::SessionInfo
            } else {
                Kind::RecordSnapshot
            };
            if kind != checkpoint {
                return Err(incomplete());
            }
        }
        match kind {
            Kind::Header => streamed_version = header(&payload(len, bytes)?, head)?,
            Kind::RecordSnapshot if !journal => {
                info = Some(records.snapshot(bytes, start).map_err(stage)?);
            }
            // A display read needs the attachment reference from the message, not the
            // attached bytes. Don't copy media into the rebuilt copy just to omit it.
            Kind::Blob if preview_start.is_some() => {
                io::copy(bytes, &mut io::sink()).map_err(unavailable)?;
            }
            Kind::SessionInfo | Kind::Blob | Kind::RecordPut | Kind::RecordRemove if journal => {
                journal::write::take(
                    &mut records,
                    &mut info,
                    Frame {
                        kind,
                        start,
                        payload: payload(len, bytes)?,
                    },
                )
                .map_err(stage)?;
            }
            Kind::SessionInfo => info = Some(payload(len, bytes)?),
            Kind::RecordPut | Kind::RecordRemove => {
                let payload = payload(len, bytes)?;
                if kind == Kind::RecordRemove {
                    if let Some(noted) = version::noted(&payload) {
                        streamed_version = Some(version::newest(streamed_version.take(), noted));
                    }
                }
                records
                    .apply(Frame {
                        kind,
                        start,
                        payload,
                    })
                    .map_err(stage)?;
            }
            Kind::Blob => {
                return Err(problem(
                    "agent_stream_blob_restore_unsupported",
                    "the stored media cannot be imported",
                ))
            }
            _ => {
                io::copy(bytes, &mut io::sink()).map_err(unavailable)?;
            }
        }
        Ok(())
    })?;
    let info = info.ok_or_else(incomplete)?;
    if let Some((running, default)) = versions {
        let streamed = streamed_version.as_deref().unwrap_or(default);
        if !version::admits(running, streamed) {
            return Err(problem(
                "agent_stream_host_version_differs",
                format!("the backup was written by {streamed}; this server is {running}"),
            ));
        }
        let value: serde_json::Value = serde_json::from_slice(&info).map_err(unavailable)?;
        if value["id"].as_str() != Some(head.native.as_str()) {
            return Err(problem(
                "held_stream_identity",
                "the backup names a different native chat",
            ));
        }
    }
    if preview_start.is_none() && records.count().map_err(unavailable)? == 0 {
        return Err(incomplete());
    }
    if journal {
        records.index_payloads().map_err(stage)?;
    }
    Ok((info, records.finish().map_err(stage)?))
}

/// Compare native ids in order without collecting the messages or even the list of ids.
/// The existing copy may be a subsequence; a completed import must be exactly the spool.
fn messages_match(
    db: &Path,
    native: &str,
    records: &spool::RecordSpool,
    exact: bool,
) -> Result<bool, Why> {
    struct Message {
        id: String,
        valid: bool,
        body: Option<String>,
    }
    let reader = crate::host_db::open_readonly(db).map_err(unavailable)?;
    reader
        .read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT id, json_valid(data),
                        CASE WHEN ?2 AND length(CAST(data AS BLOB)) <= ?3 THEN data END
                 FROM session_message WHERE session_id=?1 ORDER BY seq, id",
            )?;
            let mut rows = stmt.query(rusqlite::params![
                native,
                exact,
                crate::agent_data::bounded::ITEM_BYTES as i64
            ])?;
            let mut next = || -> rusqlite::Result<Option<Message>> {
                rows.next()?
                    .map(|row| {
                        Ok(Message {
                            id: row.get(0)?,
                            valid: row.get(1)?,
                            body: row.get(2)?,
                        })
                    })
                    .transpose()
            };
            let mut local = next()?;
            let mut different = false;
            spool::lock(records)
                .visit(&mut 0, usize::MAX, |payload| {
                    #[derive(serde::Deserialize)]
                    struct Id<'a> {
                        id: &'a str,
                    }
                    let id: Id<'_> = serde_json::from_slice(payload).map_err(stage::io_error)?;
                    if let Some(message) = local
                        .as_ref()
                        .filter(|message| message.valid && message.id == id.id)
                    {
                        if exact {
                            let expected = std::str::from_utf8(payload).map_err(stage::io_error)?;
                            let expected = crate::agent_streams::records::portable_row(expected)
                                .map_err(stage::io_error)?;
                            different |= match &message.body {
                                Some(local) => !crate::agent_data::receive::host::same_message(
                                    &expected, local,
                                )
                                .map_err(stage::io_error)?,
                                None => true,
                            };
                        }
                        local = next().map_err(stage::io_error)?;
                    } else if exact {
                        different = true;
                    }
                    Ok(())
                })
                .map_err(|why| why.message)?;
            Ok(!different && local.is_none())
        })
        .map_err(unavailable)
}
