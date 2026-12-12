//! Appends a runner snapshot as one stream frame across bounded writes to Engram.

use super::{
    cursor::{Cursor, IdChanges, Partial, Unconfirmed},
    door::{Digest, DoorError, Transport, PAYLOAD_CAP},
    frame::{self, Kind, HEADER_LEN},
    hash,
    writer::{prune, Outcome, Writer},
};
use crate::agent_data::export::Prefix;
use std::borrow::Cow;

pub(super) struct RunnerFrame {
    header: [u8; HEADER_LEN],
    payload: Vec<u8>,
    digest: String,
}

impl RunnerFrame {
    pub(super) fn new(payload: Vec<u8>) -> Result<Self, DoorError> {
        if payload.len() as u64 > frame::MAX_PAYLOAD {
            return Err(DoorError::new(
                "runner_state_too_long",
                "runner snapshot exceeds the stream frame limit",
            ));
        }
        let header = frame::header(Kind::RunnerState, payload.len() as u64);
        let mut state = hash::State::default();
        state.update(&header);
        state.update(&payload);
        Ok(Self {
            header,
            payload,
            digest: state.hex(),
        })
    }

    fn len(&self) -> u64 {
        HEADER_LEN as u64 + self.payload.len() as u64
    }

    fn check(&self, prefix: &Prefix) -> Result<(), DoorError> {
        if self.len() != prefix.len || self.digest != prefix.frame_digest {
            return Err(DoorError::new(
                "runner_state_changed",
                "the frozen runner snapshot no longer matches the export journal",
            ));
        }
        Ok(())
    }

    fn hash_prefix(&self, state: &mut hash::State, len: u64) {
        let len = len as usize;
        state.update(&self.header[..len.min(HEADER_LEN)]);
        state.update(&self.payload[..len.saturating_sub(HEADER_LEN)]);
    }

    pub(super) fn journal_entry(&self, cursor: &Cursor) -> Prefix {
        Prefix {
            start: cursor.end,
            hash: cursor.hash.clone(),
            len: self.len(),
            frame_digest: self.digest.clone(),
        }
    }

    fn chunk(&self, at: u64) -> Cow<'_, [u8]> {
        let at = at as usize;
        let next = (at + PAYLOAD_CAP).min(self.len() as usize);
        let end = next.saturating_sub(HEADER_LEN);
        if at >= HEADER_LEN {
            return Cow::Borrowed(&self.payload[at - HEADER_LEN..end]);
        }
        let mut first = Vec::with_capacity(next - at);
        first.extend_from_slice(&self.header[at..]);
        first.extend_from_slice(&self.payload[..end]);
        Cow::Owned(first)
    }
}

/// Check locally that a runner snapshot still frames to the bytes prepare journaled.
/// Export uses this instead of writing: prepare already put that frame in the stream.
pub(crate) fn check_journaled(snapshot: Vec<u8>, prefix: &Prefix) -> Result<(), DoorError> {
    RunnerFrame::new(snapshot)?.check(prefix)
}

impl<T: Transport + ?Sized> Writer<T> {
    pub(super) async fn write_runner_state(
        &self,
        cursor: &mut Cursor,
        frame: &RunnerFrame,
        prefix: &Prefix,
        cover_window: u64,
    ) -> Result<Digest, DoorError> {
        frame.check(prefix)?;
        self.reconcile_runner_state(cursor, frame, prefix).await?;
        let end = prefix.start + prefix.len;
        let partial = Partial {
            start: prefix.start,
            len: prefix.len,
            sha256: prefix.frame_digest.clone(),
        };
        while cursor.end < end {
            if cursor.end.saturating_sub(cursor.cloud) >= cover_window.max(PAYLOAD_CAP as u64) {
                self.cover_runner_state(cursor).await?;
            }
            let chunk = frame.chunk(cursor.end - prefix.start);
            let last = cursor.end + chunk.len() as u64 == end;
            self.admit(
                cursor,
                &chunk,
                last.then(|| (cursor.position.clone(), IdChanges::default())),
                (!last).then(|| partial.clone()),
                None,
            )
            .await
            .map_err(export_error)?;
        }
        self.cover_runner_state(cursor).await?;
        let digest = self
            .door
            .digest(&cursor.container, Some(end))
            .await
            .map_err(|error| export_error(Outcome::refused("session.digest", error)))?;
        let expected = hash::load(&cursor.hash).map_err(invalid_hash)?.hex();
        if digest.digest != expected {
            return Err(prefix_mismatch(end));
        }
        Ok(digest)
    }

    async fn cover_runner_state(&self, cursor: &mut Cursor) -> Result<(), DoorError> {
        let offsets = self
            .door
            .cover(&cursor.container)
            .await
            .map_err(|error| export_error(Outcome::refused("session.cover", error)))?;
        if offsets.durable_offset != cursor.end || offsets.covered() < cursor.end {
            return Err(DoorError::new(
                "unavailable",
                "Engram did not cover the acknowledged snapshot prefix",
            ));
        }
        match self.observed(cursor, offsets).await {
            Outcome::Done => Ok(()),
            outcome => Err(export_error(outcome)),
        }
    }

    async fn reconcile_runner_state(
        &self,
        cursor: &mut Cursor,
        frame: &RunnerFrame,
        prefix: &Prefix,
    ) -> Result<(), DoorError> {
        let offsets = self
            .door
            .offsets(&cursor.container)
            .await
            .map_err(|error| export_error(Outcome::refused("session.offsets", error)))?;
        let end = prefix.start + prefix.len;
        let at = offsets.durable_offset;
        if !(prefix.start..=end).contains(&at) || offsets.covered() < prefix.start {
            return Err(prefix_mismatch(at));
        }
        let base = hash::load(&prefix.hash).map_err(invalid_hash)?;
        if base.len() != prefix.start {
            return Err(prefix_mismatch(at));
        }
        let mut expected = base;
        frame.hash_prefix(&mut expected, at - prefix.start);
        let theirs = self
            .door
            .digest(&cursor.container, Some(at))
            .await
            .map_err(|error| export_error(Outcome::refused("session.digest", error)))?;
        if theirs.digest != expected.hex() {
            return Err(prefix_mismatch(at));
        }
        if cursor.end == at && cursor.hash == hash::save(&expected) {
            return Ok(());
        }
        // Engram may have admitted the last chunk before the cursor transaction ran.
        // A cover loss can also put it behind. The preceding digest check verifies
        // exactly the bytes to which we move, not merely the length of the prefix.
        let mut next = cursor.clone();
        next.end = at;
        next.cloud = offsets.covered().min(at);
        next.hash = hash::save(&expected);
        next.partial = (prefix.start < at && at < end).then(|| Partial {
            start: prefix.start,
            len: prefix.len,
            sha256: prefix.frame_digest.clone(),
        });
        next.unconfirmed.retain(|entry| entry.end < prefix.start);
        for (offset, hash) in [(prefix.start, &prefix.hash), (end, &next.hash)] {
            if offset <= at {
                next.unconfirmed.push(Unconfirmed {
                    end: offset,
                    hash: hash.clone(),
                    position: next.position.clone(),
                });
            }
        }
        prune(&mut next);
        self.cursors
            .admitted(cursor.end, &next, &IdChanges::default())
            .map_err(|error| {
                DoorError::new("unavailable", format!("cursor write failed: {error}"))
            })?;
        *cursor = next;
        Ok(())
    }
}

pub(super) fn export_error(outcome: Outcome) -> DoorError {
    match outcome {
        Outcome::Stop { code, message } => DoorError::new(&code, message),
        Outcome::Retry(error) => {
            DoorError::new("unavailable", format!("{}: {}", error.code, error.message))
        }
        _ => DoorError::new(
            "unavailable",
            "the Engram stream offset changed during export; retry the cut",
        ),
    }
}

fn prefix_mismatch(at: u64) -> DoorError {
    DoorError::new(
        "runner_state_prefix_mismatch",
        format!("Engram's bytes at offset {at} do not match the journaled runner snapshot"),
    )
}

fn invalid_hash(error: crate::Error) -> DoorError {
    DoorError::new("runner_state_hash_unreadable", error.to_string())
}

#[cfg(any(test, feature = "test-seams"))]
pub(crate) async fn measure_runner_state_append(payload: Vec<u8>) {
    use super::{
        cursor::{Cursors, Position},
        door::Door,
        stand_in::StandInDoor,
        ContainerNaming, Pacing,
    };
    use std::{sync::Arc, time::Instant};

    let dir = tempfile::tempdir().unwrap();
    let (store, _ledger) = crate::tests::open(&dir.path().join("runner-state-measurement.db"));
    let cursors = Arc::new(Cursors::for_naming(store, ContainerNaming::SessionRef).unwrap());
    let stand_in = Arc::new(StandInDoor::new());
    let writer = Writer {
        door: Door::new(stand_in.clone()),
        cursors,
    };
    let session = "0123456789abcdef0123456789abcdef";
    let mut cursor = Cursor {
        session_ref: session.into(),
        container: session.into(),
        harness: "opencode2".into(),
        native_session: "measure-only".into(),
        host_version: "test".into(),
        end: 0,
        hash: hash::save(&hash::State::default()),
        position: Position::records(),
        unconfirmed: Vec::new(),
        cloud: 0,
        covered: true,
        first_fill_end: None,
        partial: None,
        retention: None,
    };
    writer.cursors.create(&cursor).unwrap();
    let start = Instant::now();
    let frame = RunnerFrame::new(payload).unwrap();
    let prefix = frame.journal_entry(&cursor);
    let end = writer
        .write_runner_state(
            &mut cursor,
            &frame,
            &prefix,
            Pacing::default().steady_window,
        )
        .await
        .unwrap();
    assert_eq!(end.end, frame.len());
    assert_eq!(end.digest, prefix.frame_digest);
    assert_eq!(cursor.cloud, end.end);
    let records = stand_in.records(session);
    assert_eq!(records.len(), (end.end as usize).div_ceil(PAYLOAD_CAP));
    assert!(records
        .iter()
        .all(|(from, to)| to - from <= PAYLOAD_CAP as u64));
    println!(
        "runner_state append: {} framed bytes, {} admits, {} ms including cover and digest",
        end.end,
        records.len(),
        start.elapsed().as_millis()
    );
}

#[cfg(any(test, feature = "test-seams"))]
#[test]
fn runner_state_chunks_borrow_the_snapshot_after_the_header() {
    let payload = vec![b'X'; 2 * PAYLOAD_CAP + 23];
    let frame = RunnerFrame::new(payload).unwrap();
    let first = frame.chunk(0);
    assert_eq!(first.len(), PAYLOAD_CAP);
    assert_eq!(&first[..HEADER_LEN], &frame.header);
    let tail = frame.chunk(PAYLOAD_CAP as u64);
    assert!(matches!(tail, Cow::Borrowed(_)));
    assert!(std::ptr::eq(
        tail.as_ptr(),
        frame.payload[PAYLOAD_CAP - HEADER_LEN..].as_ptr()
    ));
}
