//! Checkpoints and trimming for OpenCode head streams.
//!
//! A head's stream in Engram only ever grows. To let Engram drop old bytes,
//! head backup now and then writes a checkpoint: a run of ordinary frames
//! whose first frame is a cut with no base (the same shape as a stream's very
//! first frame), so an importer that starts at that frame rebuilds the whole
//! session and needs nothing earlier. A checkpoint is written only when the
//! bytes appended since the last one (or since the stream's first full copy)
//! have reached that checkpoint's own size, which keeps a stream at about
//! twice its live size and never re-uploads a quiet head.
//!
//! Its frames are background batches like any other: each is bounded by the
//! per-head and total spool caps and the disk floor, and the next one is
//! produced only once Engram's cloud holds the previous one. Every checkpoint
//! frame is handed to Engram at once, so the checkpoint starts and ends on
//! Engram record boundaries. Once its last byte is durable it is declared
//! with `session.checkpoint`; once Engram's cloud holds it and no agent move
//! on the session is open, `session.trim` asks Engram to drop everything
//! below it. Pi streams carry Pi's exact file bytes and are never
//! checkpointed or trimmed.
use super::*;
use crate::engram_door::{retention_class, retention_code, Retention, CHECKPOINT_NOT_SERVED};

/// How often Engram is asked whether trimming is live.
pub(super) const PROBE_SECONDS: u64 = 60 * 60;
/// The pause code a stop refusal of `session.checkpoint` or `session.trim`
/// records; the pause's cause names Engram's own code.
pub(super) const RETENTION_STOP: &str = "head_backup_retention_refused";

/// Engram's answer to the trimming probe, kept in memory only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Trimming {
    On,
    Off,
    /// Engram did not say; treated as off until the next probe.
    Unknown,
}

pub(super) fn migrate(store: &SqliteStore) -> Result<()> {
    if store
        .migrate(
            "harness_head_backup_checkpoint",
            &[Migration {
                version: 1,
                // hb_checkpoint: per stream, the span the size trigger measures
                // from (the last checkpoint, or the first full copy from zero),
                // the checkpoint being written (its first frame's stream offset
                // and, once that frame is committed, its cut), and the floors
                // last requested from and committed by Engram.
                // hb_checkpoint_span: complete checkpoints, and whether Engram
                // has accepted their declaration.
                statements: "CREATE TABLE hb_checkpoint(ref TEXT PRIMARY KEY,basis_start INTEGER,basis_end INTEGER,building_start INTEGER,building_cut TEXT,requested_floor INTEGER,committed_floor INTEGER);
                    CREATE TABLE hb_checkpoint_span(ref TEXT NOT NULL,start INTEGER NOT NULL,end INTEGER NOT NULL,declared INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(ref,start));",
            }],
        )?
        .store_ahead()
    {
        return Err("head_backup_checkpoint_schema_ahead".into());
    }
    Ok(())
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Record {
    pub basis: Option<(u64, u64)>,
    pub building_start: Option<u64>,
    pub building_cut: Option<String>,
    pub requested_floor: Option<u64>,
    pub committed_floor: Option<u64>,
}

/// How the next OpenCode frame of a head is prepared.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Frame {
    /// An ordinary frame of changed rows.
    Changes,
    /// The first frame of a checkpoint.
    CheckpointStart,
}

impl Backup {
    pub(super) fn checkpoint_record(&self, reference: &str) -> Result<Record> {
        Ok(self.store.with_conn(|c| {
            c.query_row(
                "SELECT basis_start,basis_end,building_start,building_cut,requested_floor,committed_floor FROM hb_checkpoint WHERE ref=?1",
                [reference],
                |r| {
                    let basis = match (r.get::<_, Option<u64>>(0)?, r.get::<_, Option<u64>>(1)?) {
                        (Some(start), Some(end)) => Some((start, end)),
                        _ => None,
                    };
                    Ok(Record {
                        basis,
                        building_start: r.get(2)?,
                        building_cut: r.get(3)?,
                        requested_floor: r.get(4)?,
                        committed_floor: r.get(5)?,
                    })
                },
            )
            .optional()
        })?
        .unwrap_or_default())
    }
    pub(super) fn save_checkpoint_record(&self, reference: &str, record: &Record) -> Result<()> {
        self.store.with_conn(|c| {
            c.execute(
                "INSERT OR REPLACE INTO hb_checkpoint VALUES (?1,?2,?3,?4,?5,?6,?7)",
                params![
                    reference,
                    record.basis.map(|b| b.0),
                    record.basis.map(|b| b.1),
                    record.building_start,
                    record.building_cut,
                    record.requested_floor,
                    record.committed_floor
                ],
            )?;
            Ok(())
        })?;
        Ok(())
    }

    /// The single decision whether this head may write checkpoints now: only
    /// OpenCode heads, and only while Engram's last probe said trimming is
    /// live. Checkpoints written before trimming is live are pure extra
    /// upload, so an unknown answer counts as no.
    pub(super) fn may_write_checkpoints(&self, head: &Head) -> bool {
        head.harness == "opencode" && self.trimming() == Some(Trimming::On)
    }
    pub(crate) fn trimming(&self) -> Option<Trimming> {
        self.runtime
            .lock()
            .ok()
            .and_then(|runtime| runtime.trimming.map(|(_, answer)| answer))
    }

    /// Ask Engram whether trimming is live, at most once an hour, with the
    /// free probe `session.checkpoint {start: 0, end: 0}`, which writes
    /// nothing: `checkpoint_invalid_offsets` means the plane checks
    /// checkpoints (on), `plane_version_unsupported` or an explicitly unserved
    /// checkpoint method means it cannot (off), anything else is unknown.
    /// Probe an OpenCode head whose stream this module already backs up;
    /// if none exists, wait until one does.
    pub(super) fn probe_trimming(&self, door: &dyn Door, heads: &[Head], now: u64) {
        let due = self.runtime.lock().is_ok_and(|runtime| {
            runtime
                .trimming
                .is_none_or(|(at, _)| now.saturating_sub(at) >= PROBE_SECONDS)
        });
        if !due {
            return;
        }
        let Some(head) = heads.iter().find(|h| {
            h.harness == "opencode" && self.state(&h.reference()).is_ok_and(|s| s.is_some())
        }) else {
            return;
        };
        let mut not_served = false;
        let answer = match door.checkpoint(&head.reference(), 0, 0) {
            Ok(_) => Trimming::Unknown,
            Err(error) if error.message == CHECKPOINT_NOT_SERVED => {
                not_served = true;
                Trimming::Off
            }
            Err(error) => match retention_code(&error) {
                Some("checkpoint_invalid_offsets") => Trimming::On,
                Some("plane_version_unsupported") => Trimming::Off,
                _ => Trimming::Unknown,
            },
        };
        if let Ok(mut runtime) = self.runtime.lock() {
            runtime.trimming = Some((now, answer));
            if not_served {
                if !runtime.trimming_unavailable_logged {
                    tracing::info!(target: "head_backup", "engram trimming not available");
                    runtime.trimming_unavailable_logged = true;
                }
                return;
            }
        }
        tracing::info!(target: "head_backup", trimming = ?answer, "engram trimming probe answered");
    }

    /// Whether an agent move on this session is open here: the session is
    /// fenced for a move out, or a move naming it has not finished on either
    /// side (prepared or exported here as the source, imported here as the
    /// receiver). Engram refuses a trim during a move too, but it is checked
    /// here first.
    pub(super) fn move_open(&self, reference: &str) -> Result<bool> {
        if self.fenced(reference)? {
            return Ok(true);
        }
        Ok(self.store.with_conn(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM harness_agent_move m, json_each(m.refs) r WHERE m.step IN ('prepared','exported','imported') AND json_extract(r.value,'$.ref')=?1)",
                [reference],
                |r| r.get(0),
            )
        })?)
    }

    /// Whether the next batch of this head must be handed to Engram as soon
    /// as it is written, so a checkpoint starts and ends on Engram record
    /// boundaries: while a checkpoint is being written, and while a complete
    /// one still ends beyond what Engram holds.
    pub(super) fn checkpoint_flush(&self, reference: &str, state: &State) -> Result<bool> {
        if self.checkpoint_record(reference)?.building_start.is_some() {
            return Ok(true);
        }
        Ok(self.store.with_conn(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM hb_checkpoint_span WHERE ref=?1 AND end>?2)",
                params![reference, state.uploaded],
                |r| r.get(0),
            )
        })?)
    }

    /// Decide how the next frame of an OpenCode head is prepared, starting a
    /// checkpoint when the size trigger fires.
    pub(super) fn next_frame(&self, head: &Head, state: Option<&State>) -> Result<Frame> {
        let reference = head.reference();
        let mut record = self.checkpoint_record(&reference)?;
        let Some(state) = state else {
            return Ok(Frame::Changes);
        };
        if let Some(start) = record.building_start {
            if record.building_cut.is_some() {
                return Ok(Frame::Changes);
            }
            // The first frame has not been written. It must begin exactly
            // where the checkpoint was recorded to start; anything else (a
            // repaired stream, say) means that start no longer holds.
            if state.stream.length == start && state.uploaded == start {
                return Ok(Frame::CheckpointStart);
            }
            record.building_start = None;
            self.save_checkpoint_record(&reference, &record)?;
            return Ok(Frame::Changes);
        }
        // A checkpoint starts on an Engram record boundary: everything before
        // it has been handed over, so the next admit begins at its start.
        if !self.may_write_checkpoints(head) || state.uploaded != state.stream.length {
            return Ok(Frame::Changes);
        }
        let Some((start, end)) = record.basis else {
            return Ok(Frame::Changes);
        };
        let size = end.saturating_sub(start);
        if size == 0 || state.stream.length.saturating_sub(end) < size {
            return Ok(Frame::Changes);
        }
        record.building_start = Some(state.stream.length);
        record.building_cut = None;
        self.save_checkpoint_record(&reference, &record)?;
        tracing::info!(target: "head_backup", head = %head.name, start = state.stream.length, last = size, "head backup checkpoint started");
        Ok(Frame::CheckpointStart)
    }

    /// Bookkeeping after an OpenCode pass wrote (or did not write) a frame:
    /// note a checkpoint's committed first frame, finish a checkpoint once no
    /// changed rows remain, and record the first full copy as the size
    /// trigger's basis once the stream first has nothing left to send.
    pub(super) fn after_frame(
        &self,
        head: &Head,
        state: &State,
        first_cut: Option<String>,
    ) -> Result<()> {
        let reference = head.reference();
        let mut record = self.checkpoint_record(&reference)?;
        let before = record.clone();
        if let (Some(_), Some(cut)) = (record.building_start, first_cut) {
            record.building_cut = Some(cut);
        }
        let remaining = self.remaining(head, state)?;
        if let (Some(start), Some(_)) = (record.building_start, &record.building_cut) {
            if !remaining {
                let end = state.stream.length;
                self.store.with_conn(|c| {
                    c.execute(
                        "INSERT OR REPLACE INTO hb_checkpoint_span VALUES (?1,?2,?3,0)",
                        params![reference, start, end],
                    )?;
                    Ok(())
                })?;
                record.basis = Some((start, end));
                record.building_start = None;
                record.building_cut = None;
                tracing::info!(target: "head_backup", head = %head.name, start, end, "head backup checkpoint written");
            }
        } else if record.basis.is_none() && record.building_start.is_none() && !remaining {
            record.basis = Some((0, state.stream.length));
        }
        if record != before {
            self.save_checkpoint_record(&reference, &record)?;
        }
        Ok(())
    }

    /// Declare the newest complete checkpoint whose last byte Engram holds,
    /// then trim to the newest declared checkpoint once Engram's cloud copy
    /// (`cloud`) reaches its end and no agent move on the session is open.
    /// Runs only while trimming is live.
    pub(super) fn retention_pass(
        &self,
        head: &Head,
        state: &State,
        cloud: u64,
        door: &dyn Door,
        now: u64,
    ) -> Result<()> {
        if !self.may_write_checkpoints(head) {
            return Ok(());
        }
        let reference = head.reference();
        let undeclared: Option<(u64, u64)> = self.store.with_conn(|c| {
            c.query_row(
                "SELECT start,end FROM hb_checkpoint_span WHERE ref=?1 AND declared=0 AND end<=?2 ORDER BY start DESC LIMIT 1",
                params![reference, state.uploaded],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
        })?;
        if let Some((start, end)) = undeclared {
            match door.checkpoint(&reference, start, end) {
                Ok(_) => {
                    self.store.with_conn(|c| {
                        let tx = c.unchecked_transaction()?;
                        tx.execute(
                            "UPDATE hb_checkpoint_span SET declared=1 WHERE ref=?1 AND start=?2",
                            params![reference, start],
                        )?;
                        // An older checkpoint never declared is superseded.
                        tx.execute(
                            "DELETE FROM hb_checkpoint_span WHERE ref=?1 AND start<?2 AND declared=0",
                            params![reference, start],
                        )?;
                        tx.commit()
                    })?;
                }
                Err(error) => return self.retention_refused(&reference, error, now),
            }
        }
        let mut record = self.checkpoint_record(&reference)?;
        let committed = record.committed_floor.unwrap_or(0);
        let target: Option<(u64, u64)> = self.store.with_conn(|c| {
            c.query_row(
                "SELECT start,end FROM hb_checkpoint_span WHERE ref=?1 AND declared=1 AND start>?2 ORDER BY start DESC LIMIT 1",
                params![reference, committed],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
        })?;
        let Some((start, end)) = target else {
            return Ok(());
        };
        // Engram's cloud must hold the whole checkpoint before anything below
        // it may go; until then a later pass looks again.
        if cloud < end {
            return Ok(());
        }
        if self.move_open(&reference)? {
            return Ok(());
        }
        match door.trim(&reference, start) {
            Ok((requested, committed)) => {
                record.requested_floor = Some(requested);
                record.committed_floor = Some(committed);
                self.store.with_conn(|c| {
                    c.execute(
                        "DELETE FROM hb_checkpoint_span WHERE ref=?1 AND start<?2",
                        params![reference, committed],
                    )?;
                    Ok(())
                })?;
                self.save_checkpoint_record(&reference, &record)
            }
            Err(error) => self.retention_refused(&reference, error, now),
        }
    }

    /// Map a refused `session.checkpoint` or `session.trim` to what happens
    /// next: a stop code pauses the head by name, `plane_version_unsupported`
    /// records that trimming is unavailable and does nothing else, and every
    /// other failure is retried with the usual backoff.
    fn retention_refused(&self, reference: &str, error: ErrorBody, now: u64) -> Result<()> {
        let code = retention_code(&error).map(str::to_owned);
        match code.as_deref().map(retention_class) {
            Some(Retention::Unsupported) => {
                if let Ok(mut runtime) = self.runtime.lock() {
                    runtime.trimming = Some((now, Trimming::Off));
                }
                tracing::info!(target: "head_backup", reference, "engram reports trimming unavailable");
                Ok(())
            }
            Some(Retention::Stop) => Err(format!(
                "{RETENTION_STOP}: {}; {}",
                code.unwrap_or_default(),
                error.message
            )
            .into()),
            Some(Retention::Retry) | None => Err(error.message.into()),
        }
    }
}
