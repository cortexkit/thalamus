use super::{digest_mismatch, door_refusal, failed, ErrorBody, Kind as Harness};
use crate::agent_streams::{
    door::{Digest, Door, Transport, PAYLOAD_CAP},
    frame::{Decoder, Kind},
    hash,
    restore::Replay,
};
use std::{
    fs,
    io::{Read, Write},
    path::Path,
};

pub(super) struct Stream {
    pub replay: Replay,
    pub state: Vec<u8>,
    pub hash: hash::State,
}

pub(super) async fn download(
    door: &Door<dyn Transport>,
    cut: &str,
    reference: &str,
    path: &Path,
) -> Result<Digest, ErrorBody> {
    let mut file = tempfile::NamedTempFile::new_in(path.parent().expect("staging folder"))
        .map_err(io_error)?;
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
    loop {
        state.update(&page.bytes);
        file.write_all(&page.bytes).map_err(io_error)?;
        if page.end_offset == digest.end {
            break;
        }
        let next = door
            .read_cut(cut, reference, page.end_offset)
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
    file.as_file().sync_all().map_err(io_error)?;
    file.persist(path).map_err(io_error)?;
    sync_directory(path.parent().expect("staging folder"))?;
    Ok(digest)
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
    decode(file, digest.floor, harness, hash)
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
    decode(file()?, prefix.floor, harness, state)
}

fn decode(
    mut file: impl Read,
    floor: u64,
    harness: Harness,
    hash: hash::State,
) -> Result<Stream, ErrorBody> {
    let records = harness == Harness::OpenCode;
    let mut buffer = vec![0; PAYLOAD_CAP];
    let mut decoder = Decoder::new(floor);
    let mut replay = Replay::default();
    let mut state = None;
    loop {
        let len = file.read(&mut buffer).map_err(io_error)?;
        if len == 0 {
            break;
        }
        for frame in decoder
            .feed(&buffer[..len])
            .map_err(|why| malformed(why.to_string()))?
        {
            if frame.start == floor {
                let expected = if floor == 0 {
                    Kind::Header
                } else if records {
                    Kind::RecordSnapshot
                } else {
                    Kind::FileSnapshot
                };
                if frame.kind != expected {
                    return Err(malformed(
                        "the cut does not start with a header or the harness's trimmed snapshot",
                    ));
                }
            }
            match frame.kind {
                Kind::RunnerState => state = Some(frame.payload),
                Kind::Header if frame.start != 0 => {
                    return Err(malformed("the cut has a second stream header"))
                }
                Kind::FileAppend | Kind::FileSnapshot if records => {
                    return Err(malformed(format!(
                        "OpenCode 2 cannot import a {} frame",
                        frame.kind.name()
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
                _ => {
                    // An aborted cut can leave its runner_state in the append-only stream.
                    // Only the final frame belongs to the cut we are importing now.
                    state = None;
                    replay.apply(frame).map_err(malformed)?;
                }
            }
        }
    }
    decoder.finish().map_err(|why| malformed(why.to_string()))?;
    let state =
        state.ok_or_else(|| failed("runner_state_missing", "the cut has no runner_state frame"))?;
    Ok(Stream {
        replay,
        state,
        hash,
    })
}

fn malformed(message: impl Into<String>) -> ErrorBody {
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
