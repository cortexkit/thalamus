//! The file producer: a Pi or Claude Code session file, streamed as its bytes.
//!
//! Each pass reads from the stream's file offset to the file's last newline, as the
//! runner's own journal readers do, so a line still being written waits for the next
//! pass, and sends what it read as one `file_append`. Pi never rewrites its file, and
//! Claude Code doesn't until its compaction is built; a file that shrank, or whose bytes
//! below the offset changed, is sent whole again as a `file_snapshot`, which is then
//! checkpointed and trimmed to.
use super::cursor::{IdChanges, Partial, Position, WINDOW};
use super::frame::{self, Kind};
use super::hash;
use super::sources::{Out, Produced, SourceError};
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

/// Files up to this size have their whole prefix checked on every pass; a larger one
/// only its last [`WINDOW`] bytes, and its whole prefix as [`Input::full_check`] asks.
const CHECK_WHOLE_BELOW: u64 = 8 * 1024 * 1024;

pub(crate) struct Input<'a> {
    pub path: &'a Path,
    pub position: &'a Position,
    /// Check the whole prefix below the offset, not only its last bytes, before the stream
    /// is said to be caught up. The passes before that one leave it out: each would read
    /// everything the earlier ones sent, and the last check finds the same changes.
    pub full_check: bool,
    /// Once a pass sends this many bytes, the stream may be covered before it is caught up.
    /// Such a pass makes the full check too.
    pub cover_at: u64,
    pub missing_file: MissingFile,
    pub budget: u64,
    pub partial: Option<&'a Partial>,
}

pub(crate) enum MissingFile {
    /// An ordinary backup can wait for the next sweep without treating absence as a failure.
    Allow,
    /// A replacement backup must not displace a usable legacy stream with an empty one.
    RetryFill,
    /// The file must be readable to prove the stream holds the entire frozen history.
    RefuseMove,
}

pub(crate) fn produce(input: Input<'_>) -> Result<Produced, SourceError> {
    let Position::File {
        offset,
        prefix,
        window,
    } = input.position
    else {
        return Err(SourceError::Unsupported {
            code: "agent_stream_position_kind",
            message: "a file source was given a record position".into(),
        });
    };
    let busy = |error: std::io::Error| SourceError::Busy(error.to_string());
    let mut file = match std::fs::File::open(input.path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return match input.missing_file {
                MissingFile::RefuseMove => Err(SourceError::MoveFileMissing),
                // A session that hasn't written its file yet has nothing to stream.
                MissingFile::Allow if input.partial.is_none() => Ok(Produced {
                    caught_up: true,
                    ..Produced::default()
                }),
                _ => Err(busy(error)),
            };
        }
        Err(error) => return Err(busy(error)),
    };
    let len = file.metadata().map_err(busy)?.len();
    let prefix_changed = |file: &mut std::fs::File| -> Result<bool, SourceError> {
        let saved = hash::load(prefix).map_err(|error| SourceError::Busy(error.to_string()))?;
        Ok(whole_digest(file, *offset).map_err(busy)? != saved.hex())
    };
    let mut rewritten = len < *offset || {
        let tail = offset.saturating_sub(WINDOW);
        hash::digest_hex(&read_range(&mut file, tail, *offset).map_err(busy)?) != *window
            || ((len <= CHECK_WHOLE_BELOW || (input.full_check && input.partial.is_some()))
                && prefix_changed(&mut file)?)
    };
    if let Some(partial) = input.partial {
        let payload_len = partial.len.checked_sub(frame::HEADER_LEN as u64);
        if let Some(payload_len) = payload_len {
            // The interrupted frame's recorded length and the source offset it started
            // at give the append's end. A snapshot starts at zero; a
            // file may have regrown since the snapshot started, so check its digest even
            // if it looks unchanged now.
            for (kind, start) in [(Kind::FileAppend, *offset), (Kind::FileSnapshot, 0)] {
                if kind == Kind::FileAppend && rewritten {
                    continue;
                }
                let Some(end) = start.checked_add(payload_len).filter(|end| *end <= len) else {
                    continue;
                };
                let bytes = read_range(&mut file, start, end).map_err(busy)?;
                let mut digest = hash::State::default();
                digest.update(&frame::header(kind, payload_len));
                digest.update(&bytes);
                if digest.hex() != partial.sha256 {
                    continue;
                }
                let snapshot = kind == Kind::FileSnapshot;
                let after = if snapshot {
                    position_after(&hash::State::default(), &bytes, &bytes)
                } else {
                    let state =
                        hash::load(prefix).map_err(|error| SourceError::Busy(error.to_string()))?;
                    append_position(&mut file, &state, *offset, &bytes).map_err(busy)?
                };
                return Ok(Produced {
                    frames: vec![Out {
                        kind,
                        payload: bytes,
                        after,
                        ids: IdChanges::default(),
                        snapshot,
                    }],
                    // Read no new bytes until Engram holds all of this frame.
                    caught_up: false,
                    ..Produced::default()
                });
            }
        }
        return Err(partial_changed(partial.start));
    }
    let (mut bytes, mut caught_up) = (Vec::new(), false);
    if !rewritten {
        // Up to the budget, to the last newline in it; a line longer than the budget is read
        // whole.
        let mut upto = (*offset + input.budget).min(len);
        bytes = read_range(&mut file, *offset, upto).map_err(busy)?;
        let mut end = complete(&bytes);
        while end == 0 && upto < len {
            let more = (upto + input.budget).min(len);
            bytes.extend(read_range(&mut file, upto, more).map_err(busy)?);
            upto = more;
            end = complete(&bytes);
        }
        bytes.truncate(end);
        // Read through the file's end: what follows the last newline is a line still being
        // written.
        caught_up = upto == len;
        let covers = (frame::HEADER_LEN + bytes.len()) as u64 >= input.cover_at;
        rewritten = input.full_check
            && len > CHECK_WHOLE_BELOW
            && (caught_up || covers)
            && prefix_changed(&mut file)?;
    }
    if rewritten {
        tracing::warn!(target: "agent_streams", path = %input.path.display(), offset, len,
            "a session file changed below what its stream holds; sending it whole");
        let mut bytes = read_range(&mut file, 0, len).map_err(busy)?;
        bytes.truncate(complete(&bytes));
        let after = position_after(&hash::State::default(), &bytes, &bytes);
        return Ok(Produced {
            frames: vec![Out {
                kind: Kind::FileSnapshot,
                payload: bytes,
                after,
                ids: IdChanges::default(),
                snapshot: true,
            }],
            caught_up: false,
            ..Produced::default()
        });
    }
    if bytes.is_empty() {
        return Ok(Produced {
            frames: Vec::new(),
            caught_up: true,
            ..Produced::default()
        });
    }
    let state = hash::load(prefix).map_err(|error| SourceError::Busy(error.to_string()))?;
    let after = append_position(&mut file, &state, *offset, &bytes).map_err(busy)?;
    Ok(Produced {
        frames: vec![Out {
            kind: Kind::FileAppend,
            payload: bytes,
            after,
            ids: IdChanges::default(),
            snapshot: false,
        }],
        caught_up,
        ..Produced::default()
    })
}

/// Recover a missing partial marker from the verified bytes Engram already holds.
/// The frame's header fixes the file range even if new lines have since been appended.
pub(crate) fn recover_partial(
    path: &Path,
    position: &Position,
    frame_start: u64,
    kind: Kind,
    len: u64,
    admitted: &[u8],
) -> Result<Partial, SourceError> {
    let changed = || partial_changed(frame_start);
    let busy = |error: std::io::Error| SourceError::Busy(error.to_string());
    let mut file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Err(changed()),
        Err(error) => return Err(busy(error)),
    };
    let start = match (kind, position) {
        (Kind::FileSnapshot, _) => 0,
        (Kind::FileAppend, Position::File { offset, prefix, .. }) => {
            let prefix =
                hash::load(prefix).map_err(|error| SourceError::Busy(error.to_string()))?;
            if *offset > file.metadata().map_err(busy)?.len()
                || whole_digest(&mut file, *offset).map_err(busy)? != prefix.hex()
            {
                return Err(changed());
            }
            *offset
        }
        _ => return Err(changed()),
    };
    let Some(end) = start.checked_add(len) else {
        return Err(changed());
    };
    if end > file.metadata().map_err(busy)?.len() || len <= admitted.len() as u64 {
        return Err(changed());
    }
    let mut state = hash::State::default();
    state.update(&frame::header(kind, len));
    file.seek(SeekFrom::Start(start)).map_err(busy)?;
    let mut buffer = vec![0; super::door::PAYLOAD_CAP];
    let mut left = len;
    let mut prefix = admitted;
    while left != 0 {
        let n = left.min(buffer.len() as u64) as usize;
        let bytes = &mut buffer[..n];
        file.read_exact(bytes).map_err(busy)?;
        let compare = n.min(prefix.len());
        if bytes[..compare] != prefix[..compare] || (left == n as u64 && bytes[n - 1] != b'\n') {
            return Err(changed());
        }
        prefix = &prefix[compare..];
        state.update(bytes);
        left -= n as u64;
    }
    Ok(Partial {
        start: frame_start,
        len: state.len(),
        sha256: state.hex(),
    })
}

pub(crate) fn partial_changed(start: u64) -> SourceError {
    SourceError::Unsupported {
        code: "agent_stream_partial_frame_changed",
        message: format!("the file no longer gives the frame partly admitted at {start}"),
    }
}

fn append_position(
    file: &mut std::fs::File,
    state: &hash::State,
    offset: u64,
    bytes: &[u8],
) -> std::io::Result<Position> {
    // The new window may reach back into what the stream already held.
    if bytes.len() as u64 >= WINDOW {
        return Ok(position_after(state, bytes, bytes));
    }
    let end = offset + bytes.len() as u64;
    let window = read_range(file, end.saturating_sub(WINDOW), end)?;
    Ok(position_after(state, bytes, &window))
}

/// The position once `bytes` follow a prefix whose hash state is `state`; `window` is the
/// file's last bytes before the new offset.
fn position_after(state: &hash::State, bytes: &[u8], window: &[u8]) -> Position {
    let mut state = state.clone();
    state.update(bytes);
    Position::File {
        offset: state.len(),
        prefix: hash::save(&state),
        window: hash::digest_hex(&window[window.len().saturating_sub(WINDOW as usize)..]),
    }
}

/// Bytes up to and including the last newline.
fn complete(bytes: &[u8]) -> usize {
    bytes
        .iter()
        .rposition(|byte| *byte == b'\n')
        .map_or(0, |at| at + 1)
}

fn read_range(file: &mut std::fs::File, from: u64, to: u64) -> std::io::Result<Vec<u8>> {
    file.seek(SeekFrom::Start(from))?;
    let mut bytes = Vec::with_capacity(to.saturating_sub(from) as usize);
    file.by_ref()
        .take(to.saturating_sub(from))
        .read_to_end(&mut bytes)?;
    if (bytes.len() as u64) < to.saturating_sub(from) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "the file shrank while it was read",
        ));
    }
    Ok(bytes)
}

/// SHA-256 over the file's `[0, to)`, read a megabyte at a time.
fn whole_digest(file: &mut std::fs::File, to: u64) -> std::io::Result<String> {
    let mut state = hash::State::default();
    file.seek(SeekFrom::Start(0))?;
    let mut left = to;
    let mut buffer = vec![0u8; 1024 * 1024];
    while left > 0 {
        let want = left.min(buffer.len() as u64) as usize;
        file.read_exact(&mut buffer[..want])?;
        state.update(&buffer[..want]);
        left -= want as u64;
    }
    Ok(state.hex())
}

/// The file bytes a stream's frames rebuild, read in order: appends extend them and a
/// snapshot replaces them.
pub(crate) fn replay(content: &mut Vec<u8>, kind: Kind, payload: &[u8]) {
    match kind {
        Kind::FileAppend => content.extend_from_slice(payload),
        Kind::FileSnapshot => {
            content.clear();
            content.extend_from_slice(payload);
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pass(path: &Path, position: &Position, budget: u64) -> Produced {
        pass_checking(path, position, budget, false, u64::MAX)
    }

    fn pass_checking(
        path: &Path,
        position: &Position,
        budget: u64,
        full_check: bool,
        cover_at: u64,
    ) -> Produced {
        produce(Input {
            path,
            position,
            full_check,
            cover_at,
            missing_file: MissingFile::Allow,
            budget,
            partial: None,
        })
        .unwrap()
    }

    /// While a large file is filled, a pass doesn't read again what the earlier ones sent. The
    /// pass that catches up does, and so does one after which the stream can be covered: they
    /// find a change below the offset and send the file whole.
    #[test]
    fn a_fill_checks_what_it_sent_once_before_it_is_covered() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.jsonl");
        let budget = CHECK_WHOLE_BELOW / 2;
        let line = format!("{}\n", "a".repeat(1024 * 1024 - 1));
        let mut lines = line.repeat(12).into_bytes();
        std::fs::write(&path, &lines).unwrap();
        let first = pass_checking(&path, &Position::file(), budget, true, u64::MAX);
        let at = first.frames[0].after.clone();
        lines[0] = b'b';
        std::fs::write(&path, &lines).unwrap();

        let covering = pass_checking(&path, &at, budget, true, budget);
        assert_eq!(covering.frames[0].kind, Kind::FileSnapshot);

        let second = pass_checking(&path, &at, budget, true, u64::MAX);
        assert_eq!(
            second.frames[0].kind,
            Kind::FileAppend,
            "a pass amid the fill read the whole prefix"
        );
        assert!(!second.caught_up);
        let at = second.frames[0].after.clone();
        let last = pass_checking(&path, &at, budget, true, u64::MAX);
        assert_eq!(last.frames[0].kind, Kind::FileSnapshot);
        assert!(!last.caught_up);
        assert!(last.frames[0].payload == lines);
    }

    /// Appends stop at the last newline, continue from where the stream ended, and a file
    /// that changed below its offset is sent whole as a snapshot.
    #[test]
    fn appends_follow_complete_lines_and_a_rewrite_is_sent_whole() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.jsonl");
        std::fs::write(&path, b"{\"a\":1}\n{\"b\":").unwrap();
        let first = pass(&path, &Position::file(), 1024);
        assert_eq!(first.frames.len(), 1);
        assert_eq!(first.frames[0].kind, Kind::FileAppend);
        assert_eq!(first.frames[0].payload, b"{\"a\":1}\n");
        let at = first.frames[0].after.clone();
        // The half-written line waits.
        assert!(pass(&path, &at, 1024).frames.is_empty());
        std::fs::write(&path, b"{\"a\":1}\n{\"b\":2}\n{\"c\":3}\n").unwrap();
        let second = pass(&path, &at, 1024);
        assert_eq!(second.frames[0].payload, b"{\"b\":2}\n{\"c\":3}\n");
        assert!(second.caught_up);
        let at = second.frames[0].after.clone();
        // Rewritten below the offset, same length: a snapshot of the whole file.
        std::fs::write(&path, b"{\"A\":1}\n{\"b\":2}\n{\"c\":3}\n").unwrap();
        let rewritten = pass(&path, &at, 1024);
        assert_eq!(rewritten.frames[0].kind, Kind::FileSnapshot);
        assert!(rewritten.frames[0].snapshot);
        assert_eq!(
            rewritten.frames[0].payload,
            b"{\"A\":1}\n{\"b\":2}\n{\"c\":3}\n"
        );
        // Shrunk: also a snapshot.
        std::fs::write(&path, b"{\"A\":1}\n").unwrap();
        let shrunk = pass(&path, &rewritten.frames[0].after, 1024);
        assert_eq!(shrunk.frames[0].kind, Kind::FileSnapshot);
        assert_eq!(shrunk.frames[0].payload, b"{\"A\":1}\n");
        let mut content = Vec::new();
        for frame in first
            .frames
            .iter()
            .chain(&second.frames)
            .chain(&rewritten.frames)
            .chain(&shrunk.frames)
        {
            replay(&mut content, frame.kind, &frame.payload);
        }
        assert_eq!(content, std::fs::read(&path).unwrap());
    }

    #[test]
    fn follows_folder_pi_backs_up_the_whole_file_after_a_padded_header_change() {
        use std::io::Write;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.jsonl");
        let old = b"{\"type\":\"session\",\"cwd\":\"/old\"}\n";
        let new = b"{\"type\":\"session\",\"cwd\":\"/n\"  }\n";
        assert_eq!(old.len(), new.len());
        let length = 200_000_000;
        let row = format!("{{\"text\":\"{}\"}}\n", "a".repeat(1_000_000 - 12));
        let write = |path: &Path, header: &[u8]| {
            let mut file = std::fs::File::create(path).unwrap();
            file.write_all(header).unwrap();
            let rows = (length - header.len()) / row.len();
            for _ in 0..rows {
                file.write_all(row.as_bytes()).unwrap();
            }
            let last = length - header.len() - rows * row.len();
            file.write_all(format!("{{\"text\":\"{}\"}}\n", "a".repeat(last - 12)).as_bytes())
                .unwrap();
        };
        write(&path, old);
        let first = pass(&path, &Position::file(), length as u64);
        let at = first.frames[0].after.clone();
        drop(first);
        let replacement = path.with_extension("replacement");
        write(&replacement, new);
        std::fs::rename(replacement, &path).unwrap();
        assert!(pass(&path, &at, length as u64).frames.is_empty());
        let now = std::time::Instant::now();
        let rewritten = pass_checking(&path, &at, length as u64, true, u64::MAX);
        let elapsed = now.elapsed();
        assert_eq!(rewritten.frames[0].kind, Kind::FileSnapshot);
        assert_eq!(rewritten.frames[0].payload.len(), length);
        assert!(rewritten.frames[0].payload.starts_with(new));
        eprintln!("Pi backup after folder change: snapshot payload={length} bytes, preparation={elapsed:?}");
    }

    /// A pass reads no more than its budget, cut at the last newline in it, and the next
    /// pass goes on from there.
    #[test]
    fn a_pass_stays_within_its_budget() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.jsonl");
        let lines: Vec<u8> = (0..100)
            .flat_map(|n| format!("{{\"n\":{n:04}}}\n").into_bytes())
            .collect();
        std::fs::write(&path, &lines).unwrap();
        let mut at = Position::file();
        let mut content = Vec::new();
        loop {
            let produced = pass(&path, &at, 100);
            let Some(frame) = produced.frames.first() else {
                break;
            };
            assert!(frame.payload.len() <= 100);
            replay(&mut content, frame.kind, &frame.payload);
            at = frame.after.clone();
            if produced.caught_up {
                break;
            }
        }
        assert_eq!(content, lines);
    }
}
