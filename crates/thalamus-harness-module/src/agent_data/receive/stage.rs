use super::{cuts, digest_mismatch, door_refusal, failed, spool, ErrorBody, Kind as Harness};
use crate::agent_streams::{
    door::{Digest, Door, Transport, PAYLOAD_CAP},
    frame::{self, Frame, Kind},
    hash,
};
use serde_json::Value;
use std::{
    fs,
    io::{BufReader, Read, Write},
    path::Path,
};

pub(super) struct Stream {
    pub header: Option<Value>,
    pub info: Option<Vec<u8>>,
    pub records: Option<spool::RecordSpool>,
    pub journal: Option<std::sync::Arc<spool::File>>,
    pub state: Vec<u8>,
    pub hash: hash::State,
}

pub(super) async fn download(
    door: &Door<dyn Transport>,
    cut: &str,
    reference: &str,
    path: &Path,
) -> Result<Digest, ErrorBody> {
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
    let (mut page, digest) = first.map_err(door_refusal)?;
    if digest.floor != from {
        return Err(failed(
            "invalid_cut_floor",
            "Engram's cut does not start at its trim floor",
        ));
    }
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
        let next = door
            .read_cut(cut, reference, end)
            .await
            .map_err(door_refusal)?;
        if next.1 != digest {
            return Err(digest_mismatch(
                "cut_digest_mismatch",
                "Engram changed the digest or range while reading the cut",
            ));
        }
        page = next.0;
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

pub(super) async fn blocking<T: Send + 'static>(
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
    let mut file = fs::File::open(path).map_err(|_| corrupt())?;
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
    use std::io::Seek;
    file.rewind().map_err(io_error)?;
    Ok((file, state))
}

pub(super) fn replay(path: &Path, digest: &Digest, harness: Harness) -> Result<Stream, ErrorBody> {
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
    let file = || {
        fs::File::open(path)
            .map_err(io_error)
            .map(|file| file.take(len))
    };
    let mut reader = file()?;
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
    decode(
        file()?,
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
    let records = harness == Harness::OpenCode;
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
            } else if records {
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
                    "OpenCode 2 cannot import a {} frame",
                    kind.name()
                )));
            }
            Kind::Blob => return Err(malformed("the receiver cannot import blob frames")),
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
                }
                std::io::copy(&mut payload, journal).map_err(io_error)?;
            }
            Kind::RecordSnapshot => {
                info = Some(
                    index
                        .as_mut()
                        .expect("record stream")
                        .snapshot(&mut payload, offset)?,
                );
            }
            _ => {
                let mut bytes = Vec::new();
                payload.read_to_end(&mut bytes).map_err(io_error)?;
                if payload.limit() != 0 {
                    return Err(truncated());
                }
                match kind {
                    Kind::RunnerState => state = Some(bytes),
                    Kind::Header => {
                        header = Some(
                            serde_json::from_slice(&bytes)
                                .map_err(|error| malformed(format!("header frame: {error}")))?,
                        );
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

pub(super) fn malformed(message: impl Into<String>) -> ErrorBody {
    failed("invalid_cut_stream", message)
}

pub(super) fn io_error(error: impl std::fmt::Display) -> ErrorBody {
    super::super::unavailable(format!("move staging: {error}"))
}

pub(super) fn sync_directory(path: &Path) -> Result<(), ErrorBody> {
    #[cfg(unix)]
    fs::File::open(path)
        .and_then(|dir| dir.sync_all())
        .map_err(io_error)?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

pub(super) fn mkdir(path: &Path) -> Result<(), ErrorBody> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    match builder.create(path) {
        Ok(()) => sync_directory(path.parent().expect("staging parent")),
        Err(error)
            if error.kind() == std::io::ErrorKind::AlreadyExists
                && fs::symlink_metadata(path).is_ok_and(|meta| meta.is_dir()) =>
        {
            Ok(())
        }
        Err(error) => Err(io_error(error)),
    }
}
