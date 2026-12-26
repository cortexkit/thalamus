use super::{cuts, digest_mismatch, door_refusal, failed, spool, ErrorBody, Kind as Harness};
use crate::agent_data::bounded;
use crate::agent_streams::{
    door::{Digest, Door, Page, Transport, PAYLOAD_CAP},
    frame::{self, Frame, Kind},
    hash,
};
use serde_json::Value;
use std::{
    fs,
    io::{BufReader, Read, Seek, Write},
    path::Path,
};

pub struct Stream {
    pub header: Option<Value>,
    pub info: Option<Vec<u8>>,
    pub records: Option<spool::RecordSpool>,
    pub journal: Option<std::sync::Arc<spool::File>>,
    pub state: spool::File,
    pub hash: hash::State,
}

pub(crate) async fn download(
    door: &Door<dyn Transport>,
    cut: &str,
    reference: &str,
    path: &Path,
) -> Result<Digest, ErrorBody> {
    let (mut page, digest) = first_page(door, cut, reference).await?;
    let mut state = hasher(&digest)?;
    let path = path.to_owned();
    let parent = path.parent().expect("staging folder").to_owned();
    let mut file =
        blocking(move || crate::private_fs::temp_file_in(&parent).map_err(io_error)).await?;
    loop {
        let end = page.end_offset;
        (file, state) = blocking(move || {
            state.update(&page.bytes);
            file.write_all(&page.bytes).map_err(io_error)?;
            Ok((file, state))
        })
        .await?;
        if end == digest.end {
            break;
        }
        page = cut_page(door, cut, reference, end, &digest).await?;
    }
    if state.hex() != digest.digest {
        return Err(digest_mismatch(
            "cut_digest_mismatch",
            "received bytes do not match Engram's cut digest",
        ));
    }
    blocking(move || {
        file.as_file().sync_all().map_err(io_error)?;
        file.persist(&path).map_err(io_error)?;
        sync_directory(path.parent().expect("staging folder"))
    })
    .await?;
    Ok(digest)
}

/// The cut's first page, at its trim floor, and its range and digest.
pub(crate) async fn first_page(
    door: &Door<dyn Transport>,
    cut: &str,
    reference: &str,
) -> Result<(Page, Digest), ErrorBody> {
    let mut from = 0;
    let mut first = door.read_cut(cut, reference, from).await;
    if let Err(error) = &first {
        if error.code == "below_floor" {
            from = error
                .detail_u64("floor")
                .filter(|floor| *floor > 0)
                .ok_or_else(|| failed("invalid_cut_floor", "Engram did not name the trim floor"))?;
            first = door.read_cut(cut, reference, from).await;
        }
    }
    let (page, digest) = first.map_err(door_refusal)?;
    if digest.floor != from {
        return Err(failed(
            "invalid_cut_floor",
            "Engram's cut does not start at its trim floor",
        ));
    }
    Ok((page, digest))
}

/// A further page of the cut that `digest` describes.
pub(crate) async fn cut_page(
    door: &Door<dyn Transport>,
    cut: &str,
    reference: &str,
    from: u64,
    digest: &Digest,
) -> Result<Page, ErrorBody> {
    let (page, now) = door
        .read_cut(cut, reference, from)
        .await
        .map_err(door_refusal)?;
    if now != *digest {
        return Err(digest_mismatch(
            "cut_digest_mismatch",
            "Engram changed the digest or range while reading the cut",
        ));
    }
    Ok(page)
}

pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, ErrorBody> + Send + 'static,
) -> Result<T, ErrorBody> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(cuts::store_error)?
}

fn hasher(digest: &Digest) -> Result<hash::State, ErrorBody> {
    let prefix = hash::from_midstate(&digest.midstate, digest.floor)
        .map_err(|why| failed("invalid_cut_midstate", why.to_string()))?;
    if digest.floor == 0 {
        let initial = hash::State::default();
        if hash::save(&prefix) != hash::save(&initial) {
            return Err(failed(
                "invalid_cut_midstate",
                "Engram gave a non-initial hash at offset zero",
            ));
        }
        return Ok(initial);
    }
    // At a trim floor only Engram's authenticated prefix state remains. Extend it
    // with an independent hash of every byte that the receiver can actually read.
    Ok(prefix)
}

/// Verify staging separately from the transfer: an edited or truncated file must
/// never reach the host, even if it still has well-formed frames.
pub(super) fn verified(path: &Path, digest: &Digest) -> Result<fs::File, ErrorBody> {
    verified_with_hash(path, digest).map(|(file, _)| file)
}

fn verified_with_hash(path: &Path, digest: &Digest) -> Result<(fs::File, hash::State), ErrorBody> {
    let corrupt = || {
        digest_mismatch(
            "staging_digest_mismatch",
            "staged bytes do not match the recorded cut digest",
        )
    };
    let mut file = crate::private_fs::open_regular(path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            corrupt()
        } else {
            io_error(error)
        }
    })?;
    let mut state = hasher(digest)?;
    let mut buffer = vec![0; PAYLOAD_CAP];
    let mut remaining = digest.end - digest.floor;
    loop {
        let len = file.read(&mut buffer).map_err(io_error)?;
        if len == 0 {
            break;
        }
        remaining = remaining.checked_sub(len as u64).ok_or_else(corrupt)?;
        state.update(&buffer[..len]);
    }
    if remaining != 0 || state.hex() != digest.digest {
        return Err(corrupt());
    }
    file.rewind().map_err(io_error)?;
    Ok((file, state))
}

pub fn replay(path: &Path, digest: &Digest, harness: Harness) -> Result<Stream, ErrorBody> {
    let (file, hash) = verified_with_hash(path, digest)?;
    decode(
        file,
        path.parent().expect("staging folder"),
        digest.floor,
        harness,
        hash,
    )
}

/// Replay the closed cut from the retained bytes of the incoming cut. Verify the
/// prefix too: a closed native copy must match that exact history before erasure.
pub(super) fn replay_prefix(
    path: &Path,
    incoming: &Digest,
    closed: &Digest,
    harness: Harness,
) -> Result<Stream, ErrorBody> {
    replay_prefix_after_hash(path, incoming, closed, harness, || {})
}

fn replay_prefix_after_hash(
    path: &Path,
    incoming: &Digest,
    closed: &Digest,
    harness: Harness,
    after_hash: impl FnOnce(),
) -> Result<Stream, ErrorBody> {
    let mut prefix = incoming.clone();
    prefix.end = closed.end;
    prefix.digest = closed.digest.clone();
    let len = prefix.end.checked_sub(prefix.floor).ok_or_else(|| {
        failed(
            "return_cut_trimmed",
            "the cut no longer retains the closed history",
        )
    })?;
    let mut state = hasher(&prefix)?;
    let mut reader = crate::private_fs::open_regular(path)
        .map_err(io_error)?
        .take(len);
    let mut buffer = vec![0; PAYLOAD_CAP];
    loop {
        let n = reader.read(&mut buffer).map_err(io_error)?;
        if n == 0 {
            break;
        }
        state.update(&buffer[..n]);
    }
    if reader.limit() != 0 || state.hex() != prefix.digest {
        return Err(digest_mismatch(
            "closed_cut_digest_mismatch",
            "the cut does not contain the recorded closed history",
        ));
    }
    after_hash();
    let mut file = reader.into_inner();
    file.rewind().map_err(io_error)?;
    decode(
        file.take(len),
        path.parent().expect("staging folder"),
        prefix.floor,
        harness,
        state,
    )
}

fn decode(
    file: impl Read,
    folder: &Path,
    floor: u64,
    harness: Harness,
    hash: hash::State,
) -> Result<Stream, ErrorBody> {
    let chat = harness == Harness::Antigravity;
    let records = chat || harness == Harness::OpenCode;
    let mut file = BufReader::with_capacity(PAYLOAD_CAP, file);
    let mut offset = floor;
    let mut header = None;
    let mut info = None;
    let mut index = records
        .then(|| spool::Records::create(folder))
        .transpose()?;
    let mut journal = (!records)
        .then(|| spool::Writer::create(folder))
        .transpose()?;
    let mut line_len = 0;
    let mut state = None;
    use std::io::BufRead;
    while !file.fill_buf().map_err(io_error)?.is_empty() {
        let truncated = || malformed(frame::DecodeError::Truncated { offset }.to_string());
        let mut bytes = [0; frame::HEADER_LEN];
        file.read_exact(&mut bytes)
            .map_err(|error| match error.kind() {
                std::io::ErrorKind::UnexpectedEof => truncated(),
                _ => io_error(error),
            })?;
        let (kind, len) =
            frame::parse_header(&bytes, offset).map_err(|why| malformed(why.to_string()))?;
        let mut payload = (&mut file).take(len);
        if offset == floor {
            let expected = if floor == 0 {
                Kind::Header
            } else if records && !chat {
                Kind::RecordSnapshot
            } else {
                Kind::FileSnapshot
            };
            if kind != expected {
                return Err(malformed(
                    "the cut does not start with a header or the harness's trimmed snapshot",
                ));
            }
        }
        // An aborted cut can leave its runner_state in the append-only stream.
        // Only the final frame belongs to the cut we are importing now.
        state = None;
        match kind {
            Kind::Header if offset != 0 => {
                return Err(malformed("the cut has a second stream header"))
            }
            Kind::FileAppend | Kind::FileSnapshot if records => {
                return Err(malformed(format!(
                    "{} cannot import a {} frame",
                    harness.name(),
                    kind.name()
                )));
            }
            Kind::RecordSnapshot if chat => {
                return Err(malformed("a chat kept in a database has no snapshot frame"))
            }
            Kind::Blob if !chat => return Err(malformed("the receiver cannot import blob frames")),
            Kind::SessionInfo | Kind::RecordPut | Kind::RecordRemove | Kind::RecordSnapshot
                if !records =>
            {
                return Err(malformed(
                    "a session-file stream cannot contain native record frames",
                ));
            }
            Kind::FileAppend | Kind::FileSnapshot => {
                let journal = journal.as_mut().expect("file stream");
                if kind == Kind::FileSnapshot {
                    journal.reset()?;
                    line_len = 0;
                }
                copy_journal(&mut payload, journal, &mut line_len)?;
            }
            Kind::RecordSnapshot => {
                info = Some(
                    index
                        .as_mut()
                        .expect("record stream")
                        .snapshot(&mut payload, offset)?,
                );
            }
            Kind::RunnerState => {
                check_state_size(len)?;
                let mut out = spool::Writer::create(folder)?;
                std::io::copy(&mut payload, &mut out).map_err(io_error)?;
                state = Some(out.finish()?);
            }
            _ => {
                check_size(len)?;
                let mut bytes = vec![0; len as usize];
                payload
                    .read_exact(&mut bytes)
                    .map_err(|error| match error.kind() {
                        std::io::ErrorKind::UnexpectedEof => truncated(),
                        _ => io_error(error),
                    })?;
                match kind {
                    Kind::Header => {
                        header = Some(
                            serde_json::from_slice(&bytes)
                                .map_err(|error| malformed(format!("header frame: {error}")))?,
                        );
                    }
                    Kind::SessionInfo | Kind::Blob | Kind::RecordPut | Kind::RecordRemove
                        if chat =>
                    {
                        crate::agent_streams::journal::write::take(
                            index.as_mut().expect("record stream"),
                            &mut info,
                            Frame {
                                kind,
                                start: offset,
                                payload: bytes,
                            },
                        )?
                    }
                    Kind::SessionInfo => info = Some(bytes),
                    Kind::RecordPut | Kind::RecordRemove => {
                        index.as_mut().expect("record stream").apply(Frame {
                            kind,
                            start: offset,
                            payload: bytes,
                        })?
                    }
                    _ => unreachable!("handled above"),
                }
            }
        }
        if payload.limit() != 0 {
            return Err(truncated());
        }
        offset += frame::HEADER_LEN as u64 + len;
    }
    if let Some(index) = index.as_mut().filter(|_| chat) {
        index.index_payloads()?;
    }
    let state =
        state.ok_or_else(|| failed("runner_state_missing", "the cut has no runner_state frame"))?;
    Ok(Stream {
        header,
        info,
        records: index.map(spool::Records::finish).transpose()?,
        journal: journal
            .map(spool::Writer::finish)
            .transpose()?
            .map(std::sync::Arc::new),
        state,
        hash,
    })
}

fn copy_journal(
    input: &mut impl Read,
    journal: &mut spool::Writer,
    line_len: &mut usize,
) -> Result<(), ErrorBody> {
    let mut chunk = [0; 64 * 1024];
    loop {
        let n = input.read(&mut chunk).map_err(io_error)?;
        if n == 0 {
            return Ok(());
        }
        for part in chunk[..n].split_inclusive(|&byte| byte == b'\n') {
            let newline = part.last() == Some(&b'\n');
            *line_len += part.len() - usize::from(newline);
            check_size(*line_len as u64)?;
            if newline {
                *line_len = 0;
            }
        }
        journal.write_all(&chunk[..n]).map_err(io_error)?;
    }
}

pub(super) fn check_state_size(len: u64) -> Result<(), ErrorBody> {
    if len > crate::runner_snapshot::MAX_MOVE_STATE as u64 {
        return Err(malformed("the runner_state frame exceeds 1 GiB"));
    }
    Ok(())
}

pub(super) fn check_size(len: u64) -> Result<(), ErrorBody> {
    if len > bounded::ITEM_BYTES as u64 {
        return Err(malformed(bounded::too_large().to_string()));
    }
    Ok(())
}

pub(crate) fn malformed(message: impl Into<String>) -> ErrorBody {
    failed("invalid_cut_stream", message)
}

pub(crate) fn io_error(error: impl std::fmt::Display) -> ErrorBody {
    super::super::unavailable(format!("move staging: {error}"))
}

pub(crate) fn sync_directory(path: &Path) -> Result<(), ErrorBody> {
    thalamus_harness::files::sync_dir(path).map_err(io_error)
}

pub(crate) fn mkdir(path: &Path) -> Result<(), ErrorBody> {
    match crate::private_fs::create_dir(path) {
        Ok(()) => sync_directory(path.parent().expect("staging parent")),
        Err(error)
            if error.kind() == std::io::ErrorKind::AlreadyExists
                && fs::symlink_metadata(path)
                    .is_ok_and(|meta| crate::private_fs::directory(&meta)) =>
        {
            Ok(())
        }
        Err(error) => Err(io_error(error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cut() -> (Vec<u8>, Digest) {
        let mut bytes = frame::encode(Kind::Header, b"{}");
        bytes.extend(frame::encode(Kind::RunnerState, b"verified state"));
        let digest = Digest {
            floor: 0,
            end: bytes.len() as u64,
            digest: hash::digest_hex(&bytes),
            midstate: hash::midstate(&hash::State::default()),
        };
        (bytes, digest)
    }

    #[cfg(unix)]
    #[test]
    fn move_closed_prefix_replays_the_descriptor_even_after_a_symlink_swap() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("cut");
        let replacement = folder.path().join("replacement");
        let (bytes, digest) = cut();
        fs::write(&path, &bytes).unwrap();
        let mut other = bytes.clone();
        *other.last_mut().unwrap() = b'!';
        fs::write(&replacement, other).unwrap();
        let stream = replay_prefix_after_hash(&path, &digest, &digest, Harness::Pi, || {
            fs::rename(&path, folder.path().join("old")).unwrap();
            std::os::unix::fs::symlink(&replacement, &path).unwrap();
        })
        .unwrap();
        assert_eq!(stream.state.state_bytes().unwrap(), b"verified state");
        // Even a symlink with exactly the wanted bytes must not pass a new open.
        fs::write(&replacement, bytes).unwrap();
        assert!(verified(&path, &digest).is_err());
    }

    #[test]
    fn move_staging_refuses_a_non_regular_file_at_open() {
        let folder = tempfile::tempdir().unwrap();
        let (_, digest) = cut();
        let error = verified(folder.path(), &digest).unwrap_err();
        assert_eq!(
            error.code,
            cortexkit_role_agent_data::errors::RefusalCode::Unavailable
        );
        assert!(error.message.contains("not a regular file"), "{error:?}");
    }

    #[cfg(unix)]
    #[test]
    fn move_staging_distinguishes_a_failed_open_from_a_missing_file() {
        use cortexkit_role_agent_data::errors::RefusalCode;
        let folder = tempfile::tempdir().unwrap();
        let (_, digest) = cut();
        let unreadable = folder.path().join("x".repeat(256));
        assert_eq!(
            verified(&unreadable, &digest).unwrap_err().code,
            RefusalCode::Unavailable
        );
        assert_eq!(
            verified(&folder.path().join("missing"), &digest)
                .unwrap_err()
                .code,
            RefusalCode::DigestMismatch
        );
    }

    #[test]
    fn move_refuses_oversized_state_from_its_declared_length() {
        let folder = crate::tests::module_data_dir();
        let mut bytes = frame::encode(Kind::Header, b"{}");
        bytes.extend(frame::header(
            Kind::RunnerState,
            crate::runner_snapshot::MAX_MOVE_STATE as u64 + 1,
        ));
        let error = decode(
            bytes.as_slice(),
            folder.path(),
            0,
            Harness::OpenCode,
            hash::State::default(),
        )
        .err()
        .expect("oversized state must be refused");
        assert!(
            error.message.contains("runner_state frame exceeds 1 GiB"),
            "{error:?}"
        );
    }

    #[test]
    fn move_refuses_oversized_metadata_or_record_from_its_declared_length() {
        let folder = crate::tests::module_data_dir();
        for kind in [
            Kind::Header,
            Kind::SessionInfo,
            Kind::RecordPut,
            Kind::RecordRemove,
        ] {
            let mut bytes = if kind == Kind::Header {
                Vec::new()
            } else {
                frame::encode(Kind::Header, b"{}")
            };
            bytes.extend(frame::header(kind, bounded::ITEM_BYTES as u64 + 1));
            let error = decode(
                bytes.as_slice(),
                folder.path(),
                0,
                Harness::OpenCode,
                hash::State::default(),
            )
            .err()
            .expect("oversized record or metadata must be refused");
            assert!(
                error.message.contains("cut item exceeds 256 MiB"),
                "{error:?}"
            );
        }
    }

    #[test]
    fn move_refuses_a_single_oversized_journal_row_split_across_frames() {
        let folder = tempfile::tempdir().unwrap();
        let first = frame::encode(Kind::Header, b"{}");
        let a = frame::header(Kind::FileAppend, bounded::ITEM_BYTES as u64);
        let b = frame::encode(Kind::FileAppend, b"x\n");
        let stream = first
            .as_slice()
            .chain(a.as_slice())
            .chain(std::io::repeat(b'x').take(bounded::ITEM_BYTES as u64))
            .chain(b.as_slice());
        let error = decode(
            stream,
            folder.path(),
            0,
            Harness::Pi,
            hash::State::default(),
        )
        .err()
        .expect("oversized journal line must be refused");
        assert!(
            error.message.contains("cut item exceeds 256 MiB"),
            "{error:?}"
        );
    }
}
