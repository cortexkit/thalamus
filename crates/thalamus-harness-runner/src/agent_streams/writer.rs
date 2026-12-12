//! Admitting frames at a stream's durable end, and what the producer does with each of
//! Engram's answers.
//!
//! Frames are packed into admits of at most [`PAYLOAD_CAP`] bytes, whole frames only, so
//! every admit ends on a frame end: a frame longer than one admit has admits of its own,
//! and a snapshot frame always starts on a fresh admit and ends on an admit boundary, so
//! its checkpoint covers exactly it. The cursor moves only in the transaction recording a
//! successful admit. Refusals are classified by Engram's own table
//! ([`super::refusals`]); `offset_mismatch` is the one the producer acts on itself.
use super::cursor::{Cursor, Cursors, IdChanges, Partial, Position, Retention, Unconfirmed};
use super::door::{Door, DoorError, Offsets, Transport, PAYLOAD_CAP};
use super::frame;
use super::hash;
use super::refusals::Next;
use super::sources::Out;
use std::sync::Arc;

/// What a write, cover, poll or retention step came to.
#[derive(Debug, PartialEq)]
pub(crate) enum Outcome {
    /// Everything asked for was done.
    Done,
    /// The session's window is full: what is left waits for the cloud to catch up.
    Waiting,
    /// A Retry-class refusal: try again after the session's backoff.
    Retry(DoorError),
    /// Stop the stream, by this name. Never retried in a loop.
    Stop { code: String, message: String },
    /// Engram's end wasn't ours: the cursor now stands at an end Engram holds, checked
    /// against its digest. Derive the frames from there again.
    Rewound,
    /// Engram holds more than our cursor records (our store is older than Engram's): the
    /// stream must be read back and verified before anything is admitted.
    Reread,
}

impl Outcome {
    pub(crate) fn stop(code: &str, message: impl Into<String>) -> Self {
        Outcome::Stop {
            code: code.into(),
            message: message.into(),
        }
    }

    /// Engram's table says what a refused `method` call means for the writer.
    pub(crate) fn refused(method: &str, error: DoorError) -> Self {
        match error.next(method) {
            Next::Stop => Outcome::Stop {
                message: format!("{method} refused: {}", error.message),
                code: error.code,
            },
            Next::Retry | Next::NoOp => Outcome::Retry(error),
        }
    }
}

/// A frame admitted only in part, held in memory so the rest goes out unchanged even if
/// the harness data moved on meanwhile.
#[derive(Debug)]
pub(crate) struct PendingFrame {
    pub bytes: Vec<u8>,
    pub after: Position,
    pub ids: IdChanges,
    pub snapshot: bool,
}

pub(crate) struct Writer<T: ?Sized> {
    pub door: Door<T>,
    pub cursors: Arc<Cursors>,
}

impl<T: Transport + ?Sized> Writer<T> {
    /// Admit `frames` at the cursor's end, stopping between admits once `room` bytes went
    /// out. A cursor standing inside a frame first finishes that frame: from `pending`
    /// when this process holds it, or from the first frame derived again, which must be
    /// the same frame byte for byte.
    pub(crate) async fn write(
        &self,
        cursor: &mut Cursor,
        frames: Vec<Out>,
        room: u64,
        pending: &mut Option<PendingFrame>,
    ) -> Outcome {
        let mut frames = frames.into_iter();
        if let Some(partial) = cursor.partial.clone() {
            if pending
                .as_ref()
                .is_none_or(|held| !same_frame(&held.bytes, &partial))
            {
                let Some(first) = frames.next() else {
                    return Outcome::Done;
                };
                let bytes = frame::encode(first.kind, &first.payload);
                if !same_frame(&bytes, &partial) {
                    return Outcome::stop(
                        "agent_stream_partial_frame_changed",
                        format!(
                            "the frame at {} was partly admitted, and the harness data no longer gives the same frame",
                            partial.start
                        ),
                    );
                }
                *pending = Some(PendingFrame {
                    bytes,
                    after: first.after,
                    ids: first.ids,
                    snapshot: first.snapshot,
                });
            } else {
                // The frames derived this pass follow the held frame's position only if
                // nothing changed; derive them again next pass from the finished frame.
                frames = Vec::new().into_iter();
            }
            let held = pending.take().expect("set above");
            let outcome = self
                .frame_alone(cursor, &held, partial.start, pending)
                .await;
            if outcome != Outcome::Done {
                return outcome;
            }
        }
        let mut sent = 0u64;
        let mut batch: Vec<u8> = Vec::new();
        let mut completes: Option<(Position, IdChanges)> = None;
        for out in frames {
            let bytes = frame::encode(out.kind, &out.payload);
            let alone = out.snapshot || bytes.len() > PAYLOAD_CAP;
            // A batch that fills the room goes out before another frame joins it, so a
            // stream overshoots its window by at most one frame.
            let full = sent + batch.len() as u64 >= room;
            if !batch.is_empty() && (full || alone || batch.len() + bytes.len() > PAYLOAD_CAP) {
                if let Err(outcome) = self
                    .admit(cursor, &batch, completes.take(), None, None)
                    .await
                {
                    return outcome;
                }
                sent += batch.len() as u64;
                batch.clear();
            }
            if sent >= room {
                return Outcome::Waiting;
            }
            if alone {
                let held = PendingFrame {
                    bytes,
                    after: out.after,
                    ids: out.ids,
                    snapshot: out.snapshot,
                };
                let start = cursor.end;
                let outcome = self.frame_alone(cursor, &held, start, pending).await;
                if outcome != Outcome::Done {
                    return outcome;
                }
                sent += held.bytes.len() as u64;
                continue;
            }
            batch.extend_from_slice(&bytes);
            let ids = match completes.take() {
                Some((_, mut ids)) => {
                    ids.put.extend(out.ids.put);
                    ids.removed.extend(out.ids.removed);
                    ids
                }
                None => out.ids,
            };
            completes = Some((out.after, ids));
        }
        if !batch.is_empty() {
            if let Err(outcome) = self
                .admit(cursor, &batch, completes.take(), None, None)
                .await
            {
                return outcome;
            }
        }
        Outcome::Done
    }

    /// Admit a frame that has admits of its own, from where the cursor stands in it.
    async fn frame_alone(
        &self,
        cursor: &mut Cursor,
        held: &PendingFrame,
        start: u64,
        pending: &mut Option<PendingFrame>,
    ) -> Outcome {
        let partial = Partial {
            start,
            len: held.bytes.len() as u64,
            sha256: hash::digest_hex(&held.bytes),
        };
        let mut at = (cursor.end - start) as usize;
        while at < held.bytes.len() {
            let next = (at + PAYLOAD_CAP).min(held.bytes.len());
            let chunk = &held.bytes[at..next];
            let last = next == held.bytes.len();
            let result = if last {
                self.admit(
                    cursor,
                    chunk,
                    Some((held.after.clone(), held.ids.clone())),
                    None,
                    held.snapshot.then_some(start),
                )
                .await
            } else {
                self.admit(cursor, chunk, None, Some(partial.clone()), None)
                    .await
            };
            if let Err(outcome) = result {
                // Keep the frame so a retry sends its rest unchanged.
                if cursor.partial.is_some() {
                    *pending = Some(PendingFrame {
                        bytes: held.bytes.clone(),
                        after: held.after.clone(),
                        ids: held.ids.clone(),
                        snapshot: held.snapshot,
                    });
                }
                return outcome;
            }
            at = next;
        }
        *pending = None;
        Outcome::Done
    }

    /// One `session.admit` at the cursor's end. On success the cursor moves to the new
    /// end in the same store transaction that records it, with the producer's position
    /// when the admit completes a frame (`completes`), or the frame it stops inside.
    pub(super) async fn admit(
        &self,
        cursor: &mut Cursor,
        bytes: &[u8],
        completes: Option<(Position, IdChanges)>,
        partial: Option<Partial>,
        snapshot_start: Option<u64>,
    ) -> Result<(), Outcome> {
        let from = cursor.end;
        let offsets = match self.door.admit(&cursor.container, from, bytes).await {
            Ok(offsets) => offsets,
            Err(error) if error.code == "offset_mismatch" => {
                return Err(self.mismatch(cursor, &error).await)
            }
            Err(error) => return Err(Outcome::refused("session.admit", error)),
        };
        let end = from + bytes.len() as u64;
        if offsets.durable_offset != end {
            return Err(Outcome::stop(
                "agent_stream_admit_end_differs",
                format!(
                    "Engram acknowledged an admit of [{from}, {end}) at {}",
                    offsets.durable_offset
                ),
            ));
        }
        let mut state = match hash::load(&cursor.hash) {
            Ok(state) => state,
            Err(error) => {
                return Err(Outcome::stop(
                    "agent_stream_hash_state_unreadable",
                    error.to_string(),
                ))
            }
        };
        state.update(bytes);
        let mut next = cursor.clone();
        next.end = end;
        next.hash = hash::save(&state);
        next.cloud = next.cloud.max(offsets.covered());
        let ids = match completes {
            Some((position, ids)) => {
                next.position = position;
                next.partial = None;
                next.unconfirmed.push(Unconfirmed {
                    end,
                    hash: next.hash.clone(),
                    position: next.position.clone(),
                });
                ids
            }
            None => {
                next.partial = partial;
                IdChanges::default()
            }
        };
        if let Some(start) = snapshot_start {
            next.retention = Some(Retention {
                start,
                end,
                declared: false,
            });
        }
        prune(&mut next);
        if let Err(error) = self.cursors.admitted(from, &next, &ids) {
            // Engram holds the bytes but the store didn't record them: the next pass meets
            // Engram's end above ours and reads the stream back before admitting again.
            tracing::error!(target: "agent_streams", session = %cursor.session_ref, %error,
                "an admit Engram acknowledged could not be recorded");
            return Err(Outcome::Retry(DoorError::new(
                "unavailable",
                format!("cursor write failed: {error}"),
            )));
        }
        *cursor = next;
        Ok(())
    }

    /// Engram refused an admit because its durable end isn't ours.
    async fn mismatch(&self, cursor: &mut Cursor, error: &DoorError) -> Outcome {
        let Some(expected) = error.detail_u64("expectedOffset") else {
            return Outcome::stop(
                "agent_stream_mismatch_without_end",
                "Engram refused the admit's offset without naming its end",
            );
        };
        if expected > cursor.end {
            return Outcome::Reread;
        }
        self.rewind(cursor, expected).await
    }

    /// Engram lost admitted bytes it hadn't uploaded: its end `at` is below ours. Check
    /// Engram's digest there against the hash state recorded for that end, and stand the
    /// cursor there, so the next pass derives the missing frames again from the harness
    /// data. Stops by name if `at` is no frame end this stream recorded, or the digests
    /// disagree; never admits at a guessed offset.
    pub(crate) async fn rewind(&self, cursor: &mut Cursor, at: u64) -> Outcome {
        let Some(entry) = cursor
            .unconfirmed
            .iter()
            .find(|entry| entry.end == at)
            .cloned()
        else {
            return Outcome::stop(
                "agent_stream_engram_end_unknown",
                format!(
                    "Engram's end {at} is below ours ({}) and is no frame end this stream recorded",
                    cursor.end
                ),
            );
        };
        let theirs = match self.door.digest(&cursor.container, Some(at)).await {
            Ok(digest) => digest,
            Err(error) => return Outcome::refused("session.digest", error),
        };
        let ours = match hash::load(&entry.hash) {
            Ok(state) => state.hex(),
            Err(error) => {
                return Outcome::stop("agent_stream_hash_state_unreadable", error.to_string())
            }
        };
        if theirs.digest != ours {
            return Outcome::stop(
                "agent_stream_digest_mismatch",
                format!("Engram's digest at {at} isn't the one this stream recorded there"),
            );
        }
        tracing::warn!(target: "agent_streams", session = %cursor.session_ref, from = cursor.end, to = at,
            "Engram lost admitted bytes it hadn't uploaded; resending from its end");
        let mut next = cursor.clone();
        next.end = at;
        next.hash = entry.hash.clone();
        next.position = entry.position.clone();
        next.partial = None;
        next.unconfirmed.retain(|entry| entry.end <= at);
        next.cloud = next.cloud.min(at);
        next.forget_uncovered_fill();
        if next
            .retention
            .as_ref()
            .is_some_and(|retention| retention.end > at)
        {
            next.retention = None;
        }
        let save = if matches!(next.position, Position::Records { .. }) {
            // The index stores just the newest version of each record. Replaying the
            // verified prefix restores old digests and sizes that offsets can't recover.
            let puts = match super::restore::rewind_index(&self.door, &next, &ours).await {
                Ok(puts) => puts,
                Err(outcome) => return outcome,
            };
            self.cursors.reset(&next, &puts)
        } else {
            self.cursors.rewound(&next)
        };
        if let Err(error) = save {
            return Outcome::Retry(DoorError::new(
                "unavailable",
                format!("cursor write failed: {error}"),
            ));
        }
        *cursor = next;
        Outcome::Rewound
    }

    /// Read where Engram stands and note how far its cloud copy reaches. An end that
    /// isn't ours is handled as an admit's `offset_mismatch` would be.
    pub(crate) async fn poll(&self, cursor: &mut Cursor) -> Outcome {
        match self.door.offsets(&cursor.container).await {
            Ok(offsets) => self.observed(cursor, offsets).await,
            Err(error) => Outcome::refused("session.offsets", error),
        }
    }

    /// Wait for Engram's cloud to hold everything admitted, once, at the end of a first
    /// fill: the stream then paces with the steady window.
    pub(crate) async fn cover(&self, cursor: &mut Cursor, for_move: bool) -> Outcome {
        match self.door.cover(&cursor.container).await {
            Ok(offsets) => {
                if for_move && !offsets.cloud_backup {
                    return Outcome::Retry(DoorError::new(
                        "unavailable",
                        "Engram is not backing up this stream to the cloud",
                    ));
                }
                let outcome = self.observed(cursor, offsets).await;
                if outcome == Outcome::Done && for_move && offsets.cloud_offset < cursor.end {
                    return Outcome::Retry(DoorError::new(
                        "unavailable",
                        "Engram did not cover the requested stream end in the cloud",
                    ));
                }
                if outcome == Outcome::Done && !cursor.covered {
                    let mut next = cursor.clone();
                    next.covered = true;
                    if let Err(error) = self.cursors.confirmed(&next) {
                        return Outcome::Retry(DoorError::new(
                            "unavailable",
                            format!("cursor write failed: {error}"),
                        ));
                    }
                    *cursor = next;
                }
                outcome
            }
            Err(error) => Outcome::refused("session.cover", error),
        }
    }

    pub(super) async fn observed(&self, cursor: &mut Cursor, offsets: Offsets) -> Outcome {
        if offsets.durable_offset > cursor.end {
            return Outcome::Reread;
        }
        if offsets.durable_offset < cursor.end {
            return self.rewind(cursor, offsets.durable_offset).await;
        }
        if offsets.covered() > cursor.cloud {
            let mut next = cursor.clone();
            next.cloud = offsets.covered();
            prune(&mut next);
            if let Err(error) = self.cursors.confirmed(&next) {
                return Outcome::Retry(DoorError::new(
                    "unavailable",
                    format!("cursor write failed: {error}"),
                ));
            }
            *cursor = next;
        }
        Outcome::Done
    }

    /// Declare a snapshot's checkpoint, and trim to it once the cloud holds it.
    pub(crate) async fn retain(&self, cursor: &mut Cursor) -> Outcome {
        let Some(retention) = cursor.retention.clone() else {
            return Outcome::Done;
        };
        let mut next = cursor.clone();
        if !retention.declared {
            match self
                .door
                .checkpoint(&cursor.container, retention.start, retention.end)
                .await
            {
                Ok(_) => {
                    next.retention = Some(Retention {
                        declared: true,
                        ..retention.clone()
                    })
                }
                Err(error) if error.next("session.checkpoint") == Next::NoOp => {
                    next.retention = None;
                }
                Err(error) => return Outcome::refused("session.checkpoint", error),
            }
        }
        if next.retention.as_ref().is_some_and(|r| r.declared) {
            self.save(cursor, next.clone()).await;
            if cursor.cloud < retention.end {
                // Trim refuses a checkpoint the cloud doesn't hold yet. Let the
                // producer learn its coverage before trying again.
                return Outcome::Waiting;
            }
            match self.door.trim(&cursor.container, retention.start).await {
                Ok(_) => next.retention = None,
                Err(error) if error.next("session.trim") == Next::NoOp => next.retention = None,
                Err(error) => {
                    self.save(cursor, next).await;
                    return Outcome::refused("session.trim", error);
                }
            }
        }
        self.save(cursor, next).await;
        Outcome::Done
    }

    async fn save(&self, cursor: &mut Cursor, next: Cursor) {
        match self.cursors.confirmed(&next) {
            Ok(()) => *cursor = next,
            Err(error) => {
                tracing::warn!(target: "agent_streams", session = %cursor.session_ref, %error,
                    "a cursor's retention step could not be recorded; it repeats")
            }
        }
    }
}

/// Unconfirmed entries the cloud passed leave, but the newest one at or below the cloud's
/// end stays: it is where a resend starts if Engram loses everything it hadn't uploaded.
pub(crate) fn prune(cursor: &mut Cursor) {
    let cloud = cursor.cloud;
    let base = cursor
        .unconfirmed
        .iter()
        .filter(|entry| entry.end <= cloud)
        .map(|entry| entry.end)
        .max();
    cursor
        .unconfirmed
        .retain(|entry| entry.end > cloud || Some(entry.end) == base);
}

fn same_frame(bytes: &[u8], partial: &Partial) -> bool {
    bytes.len() as u64 == partial.len && hash::digest_hex(bytes) == partial.sha256
}
