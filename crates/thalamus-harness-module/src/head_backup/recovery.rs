//! Recovering a head whose local backup state was lost or rewound.
//!
//! Engram keeps a head's whole stream, but this module can lose its own record
//! of it: a store restored from an older copy, or a lost data folder. A pass
//! then finds either no local state while Engram holds bytes, or local state
//! that ends before Engram's copy does. Instead of stopping that head for good,
//! head backup verifies the copy Engram holds and adopts it, following the
//! recovery sequence of Engram's session door (docs/agent-data.md):
//! `session.offsets`, then
//! `session.digest` at that durable end, then `session.read` from the floor to
//! the end, resuming SHA-256 from the digest reply's `midstate` and comparing
//! the result with its `digest` before anything new is admitted.
//!
//! * With no local state, every byte from Engram's floor is read and hashed.
//! * With local state older than Engram's copy, `session.digest` at this
//!   store's own end must first equal the digest this store recorded there,
//!   or the head stops as diverged. Then only the bytes from that end onward
//!   are read, resuming from this store's own hash state there; if that hash
//!   state is gone (for Pi, also `native_checkpoint`, the saved hash state of
//!   its native bytes), every byte from
//!   Engram's floor is verified instead. Only when Engram has trimmed past
//!   this store's end, so there is nothing left to compare, is the whole
//!   retained stream verified without the prefix check, with a warning.
//!
//! Each pass reads at most one batch's worth (`Limits::head`, 64 MiB) for a
//! head, at most 1 MiB per `session.read`, under that head's lock, and saves
//! the offset and hash state after every page, so a restart resumes instead of
//! starting over. A stream that moves while it is read, or a read below a floor
//! that rose meanwhile, starts the recovery over on a later pass.
//!
//! A Pi stream carries the Pi session file's own bytes, so it is adopted only
//! once the local file is shown to start with exactly those bytes: the
//! envelope is parsed as it is verified, to learn how many native bytes the
//! stream carries and their SHA-256, and the local file's prefix is then
//! hashed, within the same per-pass bound, and compared. Pi appends then
//! continue at that native offset. An OpenCode stream is adopted with this
//! store's row history forgotten, and its next frame is a checkpoint, a full
//! snapshot of the head, because the rows this store recorded as sent no
//! longer describe the stream.
use super::*;
use crate::{
    engram_door::{recovery_code, PAYLOAD_CAP},
    stream_digest::State as Hash,
};
use std::io::{Read, Seek, SeekFrom};

/// Engram's bytes do not hash to the digest Engram reported for them.
pub(super) const MISMATCH: &str = "head_backup_recovery_mismatch";
/// Engram refused a recovery call in a way that makes verification impossible.
pub(super) const REFUSED: &str = "head_backup_recovery_refused";
/// The stream changed under the recovery; it starts over on a later pass.
const RESTARTED: &str = "head_backup_recovery_restarted";
/// A Pi stream whose envelope `pi::unwrap` would refuse.
const MALFORMED: &str = "pi_envelope_malformed";

pub(super) fn migrate(store: &SqliteStore) -> Result<()> {
    if store
        .migrate(
            "harness_head_backup_recovery",
            &[Migration {
                version: 1,
                statements:
                    "CREATE TABLE hb_recovery(ref TEXT PRIMARY KEY,progress TEXT NOT NULL);",
            }],
        )?
        .store_ahead()
    {
        return Err("head_backup_recovery_schema_ahead".into());
    }
    Ok(())
}

/// Stop codes that pause a head only when a recovery pass produces them.
/// They are kept apart from `Backup::stop_code`, which moves also consult, so
/// a move that meets a malformed Pi stream keeps refusing as before instead of
/// pausing the head.
pub(super) fn stop_code(error: &str) -> Option<&'static str> {
    [MISMATCH, REFUSED, MALFORMED].into_iter().find(|code| {
        error
            .strip_prefix(*code)
            .is_some_and(|rest| rest.starts_with(':'))
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Mode {
    /// Every byte from Engram's floor is verified: there is no local state,
    /// or local state whose end can't be resumed from (its hash state is gone,
    /// or Engram has trimmed past it).
    Lost,
    /// Local state older than Engram's copy: only the bytes past this
    /// store's own end are verified.
    Restored,
}

/// A recovery's durable progress, saved after every step.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Progress {
    mode: Mode,
    started_at: u64,
    /// Engram's durable end when the recovery started, and its digest of the
    /// stream [0, end): the bytes read must reproduce it.
    end: u64,
    digest: String,
    /// Engram's committed floor when the recovery started.
    floor: u64,
    /// Where reading resumes, and the hash state of the stream [0, offset).
    offset: u64,
    hash: Hash,
    /// Pi only: the envelope state at `offset`.
    envelope: Option<pi::Envelope>,
    /// Pi only, once Engram's bytes are verified: how much of the local
    /// session file has been hashed.
    local: Option<Local>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Local {
    path: PathBuf,
    /// The file's identity when hashing began; a replaced file starts over.
    identity: String,
    offset: u64,
    hash: Hash,
}

fn blank_state(stream: Segment, now: u64) -> State {
    State {
        uploaded: stream.length,
        stream,
        pending_since: now,
        native_offset: 0,
        native_digest: String::new(),
        native_checkpoint: None,
        native_identity: None,
        native_file: None,
        native_guards: None,
        native_stamp: String::new(),
        prepared: None,
    }
}

impl Backup {
    pub(super) fn recovery(&self, reference: &str) -> Result<Option<Progress>> {
        let data: Option<String> = self.store.with_conn(|c| {
            c.query_row(
                "SELECT progress FROM hb_recovery WHERE ref=?1",
                [reference],
                |r| r.get(0),
            )
            .optional()
        })?;
        data.map(|s| serde_json::from_str(&s).map_err(Into::into))
            .transpose()
    }
    pub(super) fn recovering(&self, reference: &str) -> Result<bool> {
        Ok(self.store.with_read(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM hb_recovery WHERE ref=?1)",
                [reference],
                |r| r.get(0),
            )
        })?)
    }
    fn save_recovery(&self, reference: &str, progress: &Progress) -> Result<()> {
        let data = serde_json::to_string(progress)?;
        self.store.with_conn(|c| {
            c.execute(
                "INSERT OR REPLACE INTO hb_recovery VALUES (?1,?2)",
                params![reference, data],
            )?;
            Ok(())
        })?;
        Ok(())
    }
    fn clear_recovery(&self, reference: &str) -> Result<()> {
        self.store.with_conn(|c| {
            c.execute("DELETE FROM hb_recovery WHERE ref=?1", [reference])?;
            Ok(())
        })?;
        Ok(())
    }

    /// Every head in recovery, with how far it has got.
    pub(super) fn recovery_status(&self) -> Result<Value> {
        let rows: Vec<(String, String)> = self.store.with_read(|c| {
            let mut query = c.prepare("SELECT ref,progress FROM hb_recovery ORDER BY ref")?;
            let rows = query.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
            rows.collect()
        })?;
        let mut heads = Vec::new();
        for (reference, data) in rows {
            let progress: Progress = serde_json::from_str(&data)?;
            let mut row = serde_json::json!({
                "ref": reference,
                "state": "recovering",
                "mode": progress.mode,
                "phase": if progress.local.is_some() { "local_file" } else { "engram" },
                "started_at": progress.started_at,
                "offset": progress.offset,
                "end": progress.end,
                "floor": progress.floor,
            });
            if let (Some(local), Some(envelope)) = (&progress.local, &progress.envelope) {
                row["local_offset"] = local.offset.into();
                row["local_end"] = envelope.native_len.into();
            }
            heads.push(row);
        }
        Ok(Value::Array(heads))
    }

    /// Start a recovery after a pass stopped because this store has no state
    /// for a stream Engram holds, or because Engram's copy reaches past this
    /// store's end. Returns false when neither is the case, so the pass's own
    /// stop stands: a stream Engram holds no more of than this store, or no
    /// stream at all, is not something recovery can explain.
    pub(super) fn begin_recovery(&self, head: &Head, door: &dyn Door, now: u64) -> Result<bool> {
        let reference = head.reference();
        let local = match self.state(&reference)? {
            Some(state) => Some(state),
            None if head.harness == "opencode" => self
                .opencode
                .as_ref()
                .ok_or("head_backup_opencode_unconfigured")?
                .baseline(&head.role_ref())
                .map_err(|e| format!("{e:?}"))?
                .map(|stream| blank_state(stream, now)),
            None => None,
        };
        let durable = self.current_pi_len(&reference, door)?;
        let progress = match &local {
            None if durable > 0 => self.lost_start(head, door, durable, now)?,
            Some(state) if durable > state.stream.length => {
                self.restored_start(head, door, state, durable, now)?
            }
            _ => return Ok(false),
        };
        tracing::warn!(target: "head_backup", head = %head.name, %reference, mode = ?progress.mode, from = progress.offset, end = progress.end, floor = progress.floor, "head backup recovering the stream Engram holds");
        self.save_recovery(&reference, &progress)?;
        self.recover(head, door, progress, now)?;
        Ok(true)
    }

    /// The session door's recovery sequence for a head with no local state: verify every
    /// byte from Engram's floor, starting from the hash state at that floor.
    fn lost_start(&self, head: &Head, door: &dyn Door, durable: u64, now: u64) -> Result<Progress> {
        let reference = head.reference();
        let target = door
            .stream_digest(&reference, Some(durable))
            .map_err(|e| self.refusal(&reference, e))?;
        let hash = Hash::from_midstate(&target.chaining, &target.tail, target.floor)
            .map_err(|e| format!("head_backup_recovery_midstate_invalid: {e}"))?;
        let envelope = if head.harness == "pi" {
            // Pi streams are never trimmed, and an envelope cannot be parsed
            // from the middle of a frame.
            if target.floor > 0 {
                return Err(format!(
                    "{REFUSED}: pi_stream_trimmed; a Pi stream cannot be parsed from its floor {}",
                    target.floor
                )
                .into());
            }
            Some(pi::Envelope::start())
        } else {
            None
        };
        Ok(Progress {
            mode: Mode::Lost,
            started_at: now,
            end: target.end,
            digest: target.digest,
            floor: target.floor,
            offset: target.floor,
            hash,
            envelope,
            local: None,
        })
    }

    /// The sequence for local state older than Engram's copy: Engram's digest
    /// at this store's own end must equal the digest this store recorded
    /// there, whatever else this store still holds. Only then is the rest
    /// verified: from that end, resuming from this store's hash state, or,
    /// when that state is gone, the whole stream from Engram's floor.
    fn restored_start(
        &self,
        head: &Head,
        door: &dyn Door,
        state: &State,
        durable: u64,
        now: u64,
    ) -> Result<Progress> {
        let reference = head.reference();
        let ours = &state.stream;
        let hash = self
            .digests
            .state_at(&ours.path, ours.length)
            .ok()
            .filter(|hash| hash.hex() == ours.sha256);
        let envelope = if head.harness == "pi" {
            state
                .native_checkpoint
                .as_deref()
                .and_then(|saved| Hash::load(saved).ok())
                .filter(|native| native.len() == state.native_offset)
                .map(|native| pi::Envelope::at_frame(state.native_offset, native))
        } else {
            None
        };
        // The hash state to resume from at this store's end; a Pi head also
        // needs the envelope state there.
        let resume = hash.filter(|_| head.harness != "pi" || envelope.is_some());
        // The prefix check needs only the digest this store recorded with its
        // stream, so it runs whether or not the hash state survived.
        match door.stream_digest(&reference, Some(ours.length)) {
            Ok(theirs) if theirs.digest == ours.sha256 => {}
            Ok(theirs) => {
                return Err(format!(
                    "head_backup_stream_diverged: Engram's digest at this store's end {} is {}, this store's is {}",
                    ours.length, theirs.digest, ours.sha256
                )
                .into())
            }
            // Engram trimmed past this store's end, so the prefix cannot be
            // compared there; only the whole retained stream can be verified.
            Err(error) if recovery_code(&error) == Some("below_floor") => {
                let progress = self.lost_start(head, door, durable, now)?;
                tracing::warn!(target: "head_backup", head = %head.name, %reference, our_end = ours.length, floor = progress.floor, "Engram trimmed past this store's end, so its prefix could not be compared; verifying the whole retained stream instead");
                return Ok(progress);
            }
            Err(error) => return Err(self.refusal(&reference, error)),
        }
        // Without this store's own hash state at its end, nothing past it can
        // be checked from there; verify the whole stream instead, as when the
        // state is lost.
        let Some(hash) = resume else {
            return self.lost_start(head, door, durable, now);
        };
        let target = door
            .stream_digest(&reference, Some(durable))
            .map_err(|e| self.refusal(&reference, e))?;
        Ok(Progress {
            mode: Mode::Restored,
            started_at: now,
            end: target.end,
            digest: target.digest,
            floor: target.floor,
            offset: ours.length,
            hash,
            envelope,
            local: None,
        })
    }

    /// One pass of a recovery in progress. A stop forgets the progress, so a
    /// head whose pause is lifted starts its recovery over.
    pub(super) fn recover(
        &self,
        head: &Head,
        door: &dyn Door,
        progress: Progress,
        now: u64,
    ) -> Result<()> {
        let reference = head.reference();
        let result = self.recover_pass(head, door, progress, now);
        if let Err(error) = &result {
            let text = error.to_string();
            if Self::stop_code(&text).is_some() || stop_code(&text).is_some() {
                self.clear_recovery(&reference)?;
            }
        }
        result
    }

    fn recover_pass(
        &self,
        head: &Head,
        door: &dyn Door,
        mut progress: Progress,
        now: u64,
    ) -> Result<()> {
        self.disk_room()?;
        let reference = head.reference();
        let mut budget = self.limits.head;
        if progress.local.is_none() {
            if !self.verify_engram(&reference, door, &mut progress, &mut budget)? {
                return Ok(());
            }
            if head.harness != "pi" {
                return self.adopt_rows(head, &progress, now);
            }
        }
        self.verify_local(head, &mut progress, &mut budget, now)
    }

    /// Read Engram's bytes from the saved offset towards the recovery's end,
    /// at most `budget` bytes, and check them against Engram's digest once
    /// all are read. Returns true once every byte is read and matches, and
    /// false when the pass's budget runs out first; a mismatch is an error.
    fn verify_engram(
        &self,
        reference: &str,
        door: &dyn Door,
        progress: &mut Progress,
        budget: &mut u64,
    ) -> Result<bool> {
        let end = progress.end;
        let mut offset = progress.offset;
        let mut hash = progress.hash.clone();
        let mut envelope = progress.envelope.clone();
        while offset < end {
            if *budget == 0 {
                return Ok(false);
            }
            let limit = (end - offset).min(PAYLOAD_CAP as u64).min(*budget);
            let page = door
                .read_page(reference, offset, limit)
                .map_err(|e| self.refusal(reference, e))?;
            *budget -= limit;
            if page.stream_end != end {
                self.clear_recovery(reference)?;
                return Err(format!(
                    "{RESTARTED}: Engram's stream end moved from {end} to {} while it was verified",
                    page.stream_end
                )
                .into());
            }
            if page.bytes.is_empty() {
                return Err(
                    "head_backup_recovery_no_progress: Engram returned an empty page".into(),
                );
            }
            match &mut envelope {
                Some(parser) => {
                    let mut at = 0;
                    while at < page.bytes.len() {
                        let taken = parser.step(&page.bytes[at..], offset + at as u64, end)?;
                        hash.update(&page.bytes[at..at + taken]);
                        at += taken;
                        if parser.at_rest() {
                            progress.offset = offset + at as u64;
                            progress.hash = hash.clone();
                            progress.envelope = Some(parser.clone());
                        }
                    }
                }
                None => {
                    hash.update(&page.bytes);
                    progress.offset = offset + page.bytes.len() as u64;
                    progress.hash = hash.clone();
                }
            }
            offset += page.bytes.len() as u64;
            self.save_recovery(reference, progress)?;
        }
        if let Some(parser) = &envelope {
            parser.finish(end)?;
        }
        if hash.hex() != progress.digest {
            return Err(format!(
                "{MISMATCH}: Engram's digest of its stream [0, {end}) is {}, but the bytes it returned hash to {}",
                progress.digest,
                hash.hex()
            )
            .into());
        }
        Ok(true)
    }

    /// Pi only: hash the local session file's first native bytes, as many as
    /// the verified stream carries, within the pass's remaining budget, and
    /// adopt the stream once they match.
    fn verify_local(
        &self,
        head: &Head,
        progress: &mut Progress,
        budget: &mut u64,
        now: u64,
    ) -> Result<()> {
        let reference = head.reference();
        let root = self
            .config
            .pi_sessions
            .as_deref()
            .ok_or("head_backup_pi_unconfigured")?;
        let envelope = progress
            .envelope
            .clone()
            .ok_or("head_backup_recovery_envelope_missing")?;
        let native_len = envelope.native_len;
        let path = pi::find(root, head)?;
        let mut file = File::open(&path)?;
        let metadata = file.metadata()?;
        let identity = crate::spool_digest::Cache::metadata_identity(&metadata)?;
        let mut local = match progress.local.take() {
            Some(local) if local.path == path && local.identity == identity => local,
            _ => Local {
                path: path.clone(),
                identity,
                offset: 0,
                hash: Hash::default(),
            },
        };
        if metadata.len() < native_len {
            return Err(format!(
                "pi_session_rewritten: the local file holds {} bytes, fewer than the {native_len} the recovered stream carries",
                metadata.len()
            )
            .into());
        }
        progress.local = Some(local.clone());
        self.save_recovery(&reference, progress)?;
        file.seek(SeekFrom::Start(local.offset))?;
        let mut buffer = vec![0; crate::spool_digest::CHUNK as usize];
        while local.offset < native_len {
            if *budget == 0 {
                return Ok(());
            }
            let limit = (native_len - local.offset)
                .min(crate::spool_digest::CHUNK)
                .min(*budget) as usize;
            let read = file.read(&mut buffer[..limit])?;
            if read == 0 {
                return Err(
                    "pi_session_rewritten: the local file shrank while it was checked".into(),
                );
            }
            local.hash.update(&buffer[..read]);
            local.offset += read as u64;
            *budget -= read as u64;
            progress.local = Some(local.clone());
            self.save_recovery(&reference, progress)?;
        }
        if local.hash.hex() != envelope.native.hex() {
            return Err(format!(
                "pi_session_rewritten: the local file's first {native_len} bytes differ from the stream Engram holds"
            )
            .into());
        }
        self.adopt_pi(head, progress, &envelope, &local, now)
    }

    /// Adopt a verified OpenCode stream: forget this store's row history,
    /// record Engram's end as acknowledged with the verified hash state, and
    /// make the next frame a checkpoint, a full snapshot of the head.
    fn adopt_rows(&self, head: &Head, progress: &Progress, now: u64) -> Result<()> {
        let reference = head.reference();
        let rows = self
            .opencode
            .as_ref()
            .ok_or("head_backup_opencode_unconfigured")?;
        let old = self.state(&reference)?;
        if let Some(prepared) = old.as_ref().and_then(|s| s.prepared.as_ref()) {
            // A frame prepared on the forgotten history is never sent.
            rows.engine.abort(&prepared.token)?;
            let _ = std::fs::remove_file(&prepared.segment.path);
        }
        self.start_snapshot(head, progress)?;
        let stream = self
            .digests
            .imported(&self.scratch(), progress.end, progress.hash.clone())?;
        rows.confirm_stream(&head.role_ref(), &stream)
            .map_err(|e| format!("{e:?}"))?;
        self.finish_adoption(head, blank_state(stream, now), old, progress)
    }

    /// Make the next frame of an adopted OpenCode stream a full snapshot of
    /// the head: forget this store's row history, so no row is skipped as
    /// already sent and the frame names no base cut, and record that a
    /// checkpoint starts at the adopted end. A restore from Engram then
    /// rebuilds the head from that frame onward, whatever came before it.
    fn start_snapshot(&self, head: &Head, progress: &Progress) -> Result<()> {
        let reference = head.reference();
        let rows = self
            .opencode
            .as_ref()
            .ok_or("head_backup_opencode_unconfigured")?;
        rows.engine.reset_stream(&reference)?;
        // Aborted move bundles were prepared on the forgotten history too, and
        // repairing one would append bytes the adopted stream never had, so
        // mark them as already repaired.
        self.store.with_conn(|c| {
            c.execute(
                "UPDATE oc_agent_bundle SET bundle=json_set(bundle,'$.repaired',json('true')) WHERE ref=?1 AND json_extract(bundle,'$.aborted')=1",
                [&reference],
            )?;
            Ok(())
        })?;
        let mut record = self.checkpoint_record(&reference)?;
        record.basis = None;
        record.building_start = Some(progress.end);
        record.building_cut = None;
        if progress.floor > 0 {
            record.requested_floor = Some(record.requested_floor.unwrap_or(0).max(progress.floor));
            record.committed_floor = Some(progress.floor);
        }
        self.save_checkpoint_record(&reference, &record)
    }

    /// Adopt a verified Pi stream whose native bytes the local file starts
    /// with: later appends continue at that native offset.
    fn adopt_pi(
        &self,
        head: &Head,
        progress: &Progress,
        envelope: &pi::Envelope,
        local: &Local,
        now: u64,
    ) -> Result<()> {
        let reference = head.reference();
        let old = self.state(&reference)?;
        let mut state = blank_state(
            Segment {
                path: PathBuf::new(),
                length: 0,
                sha256: String::new(),
            },
            now,
        );
        state.native_offset = envelope.native_len;
        state.native_digest = envelope.native.hex();
        state.native_checkpoint = Some(envelope.native.save()?);
        state.native_identity = Some(local.identity.clone());
        state.native_file = Some(local.path.clone());
        self.seed_pi_guards(&local.path, head, &mut state)?;
        state.stream =
            self.digests
                .imported(&self.scratch(), progress.end, progress.hash.clone())?;
        state.uploaded = progress.end;
        self.finish_adoption(head, state, old, progress)
    }

    fn finish_adoption(
        &self,
        head: &Head,
        state: State,
        old: Option<State>,
        progress: &Progress,
    ) -> Result<()> {
        let reference = head.reference();
        let data = serde_json::to_string(&state)?;
        self.store.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            tx.execute(
                "INSERT OR REPLACE INTO hb_state VALUES (?1,?2)",
                params![reference, data],
            )?;
            tx.execute("DELETE FROM hb_recovery WHERE ref=?1", [&reference])?;
            tx.commit()
        })?;
        if let Some(old) = old.filter(|old| old.stream.path != state.stream.path) {
            self.remove_unreferenced(&reference, &old.stream.path)?;
        }
        tracing::info!(target: "head_backup", head = %head.name, %reference, mode = ?progress.mode, end = progress.end, floor = progress.floor, "head backup adopted the verified stream Engram holds");
        Ok(())
    }

    /// What a refused recovery call means for the head. Calls that cannot
    /// verify the stream stop it by name; a floor or end that moved starts
    /// the recovery over; anything else is retried with the usual backoff.
    fn refusal(&self, reference: &str, error: ErrorBody) -> crate::Error {
        match recovery_code(&error) {
            Some(
                code @ ("digest_unindexed"
                | "stream_label_too_long"
                | "caller_forbidden"
                | "invalid_request"),
            ) => format!(
                "{REFUSED}: {code}; Engram's stream cannot be verified; {}",
                error.message
            )
            .into(),
            Some(code @ ("below_floor" | "offset_out_of_range")) => {
                if let Err(clear) = self.clear_recovery(reference) {
                    return clear;
                }
                format!("{RESTARTED}: {code}; {}", error.message).into()
            }
            _ => error.message.into(),
        }
    }
}
