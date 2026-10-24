//! Backs up native streams only for agents with role `head`; finding a session
//! in native storage alone never admits it to backup.
use crate::{
    agent_data::opencode::Participant,
    opencode_rows::{Prepared, Segment},
};
use cortexkit_role_agent_data::{errors::*, refs::*, request::Request, Op};
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    fs::File,
    path::PathBuf,
    sync::{Arc, Mutex},
};
use thalamus_harness::{
    agent_data::{CutItem, Door, SessionRecord, STREAM},
    HarnessIdentity, Ledger, NativeSessionId, SessionId,
};

mod checkpoints;
mod cleanup;
#[cfg(feature = "test-support")]
pub mod cost_probe;
mod incoming;
mod notices;
mod pauses;
mod pi;
mod recovery;
mod resources;
mod retention;
pub(crate) use retention::erase_stream;
pub mod source;
#[cfg(test)]
mod tests;
mod tick;
pub(crate) mod worker;

pub const CHECK_SECONDS: u64 = 60;
pub const BACKSTOP_SECONDS: u64 = 15 * 60;
const NEAR_CAP: u64 = crate::engram_door::PAYLOAD_CAP as u64 - 4096;
type Result<T> = std::result::Result<T, crate::Error>;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub enabled: bool,
    pub pi_sessions: Option<PathBuf>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Head {
    pub name: String,
    pub harness: String,
    pub native_id: String,
    pub project_root: String,
}
impl Head {
    /// The name of this head's Engram backup stream; see [`stream_ref`].
    pub fn reference(&self) -> String {
        stream_ref(&self.harness, &self.project_root, &self.native_id)
    }
    fn role_ref(&self) -> Ref {
        Ref::new(format!("{}-session", self.harness), self.reference())
    }
}

/// Names a head's Engram backup stream after its harness, project root and
/// native session id.
///
/// The name must stay byte-for-byte stable: every existing head stream in
/// Engram is stored under it, and a different name would start that head's
/// backup over from nothing. It was first computed by the llm-runner
/// contract's original `session_ref(harness, project_root, session)`, and this
/// function keeps that algorithm as its own so a change to the contract cannot
/// rename the streams. It is not a runner session reference: runner sessions,
/// agent data and session events use the contract's function.
///
/// The name is the first 16 bytes of SHA-256, as 32 lowercase hex characters,
/// over the RFC 8785 (JCS) bytes of
/// `{"harness":…,"project_root":…,"session":…}`. The fields are hashed exactly
/// as given: `project_root` is not canonicalised, so a trailing slash or an
/// unresolved symlink names a different stream.
pub fn stream_ref(harness: &str, project_root: &str, native_id: &str) -> String {
    use sha2::{Digest, Sha256};
    // JCS orders members by key, and these three keys are already in that
    // order, so the object is written by hand.
    let mut jcs = String::from("{\"harness\":");
    push_json_string(&mut jcs, harness);
    jcs.push_str(",\"project_root\":");
    push_json_string(&mut jcs, project_root);
    jcs.push_str(",\"session\":");
    push_json_string(&mut jcs, native_id);
    jcs.push('}');
    let digest = Sha256::digest(jcs.as_bytes());
    digest[..16]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Appends `value` as a JSON string the way JCS (and serde_json) writes it: a
/// quote and a backslash are backslash-escaped; backspace, form feed, newline,
/// carriage return and tab use their short escapes; every other character
/// below U+0020 becomes `\u00xx` in lowercase hex; everything else, DEL and
/// non-ASCII included, is copied unchanged. It is written out here rather than
/// delegated to serde_json so the stream names cannot follow a change there.
fn push_json_string(out: &mut String, value: &str) {
    out.push('"');
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c < '\u{20}' => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

/// A fresh registry observation for a move. A flip rejects Prepare with Busy
/// and Export with InvalidState; it never permits appending during the flip.
pub struct MoveHead {
    pub head: Head,
    pub flip_in_progress: bool,
}
pub trait HeadSource: Send + Sync {
    fn heads(&self) -> Result<Vec<Head>>;
    fn listing(&self) -> Result<HeadListing> {
        let heads = self.heads()?;
        let identities: HashMap<_, _> = heads
            .iter()
            .map(|h| (h.reference(), h.reference()))
            .collect();
        let local_identities = identities.values().cloned().collect();
        Ok(HeadListing {
            heads,
            identities,
            local_identities,
        })
    }
    fn move_heads(&self) -> Result<Vec<MoveHead>> {
        Ok(self
            .heads()?
            .into_iter()
            .map(|head| MoveHead {
                head,
                flip_in_progress: false,
            })
            .collect())
    }
}
pub struct HeadListing {
    pub heads: Vec<Head>,
    pub identities: HashMap<String, String>,
    pub local_identities: HashSet<String>,
}
pub struct UnavailableHeadSource;
impl HeadSource for UnavailableHeadSource {
    fn heads(&self) -> Result<Vec<Head>> {
        Err("head_source_unavailable".into())
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct State {
    stream: Segment,
    /// End of the stream handed to Engram. A background pass sets it once
    /// Engram durably holds the bytes, without waiting for cloud coverage; a
    /// move sets it only after Engram confirms cloud coverage.
    uploaded: u64,
    pending_since: u64,
    native_offset: u64,
    native_digest: String,
    #[serde(default)]
    native_checkpoint: Option<String>,
    #[serde(default)]
    native_identity: Option<String>,
    #[serde(default)]
    native_file: Option<PathBuf>,
    #[serde(default)]
    native_guards: Option<pi::Guards>,
    #[serde(default)]
    native_stamp: String,
    prepared: Option<Prepared>,
}
struct Runtime {
    source: Arc<dyn HeadSource>,
    last_check: Option<u64>,
    notices: notices::Notices,
    /// Engram's last answer to the trimming probe and when it was asked.
    trimming: Option<(u64, checkpoints::Trimming)>,
    trimming_unavailable_logged: bool,
}
pub(crate) struct Backup {
    store: Arc<SqliteStore>,
    config: Config,
    directory: PathBuf,
    opencode: Option<Arc<Participant>>,
    runtime: Mutex<Runtime>,
    reference_locks: Arc<crate::agent_data::locks::ReferenceLocks>,
    digests: crate::spool_digest::Cache,
    space: Arc<dyn resources::FreeSpace>,
    limits: resources::Limits,
}
fn unavailable(e: impl ToString) -> ErrorBody {
    ErrorBody::new(RefusalCode::Unavailable, e.to_string())
}

impl Backup {
    pub(crate) fn open(
        store: Arc<SqliteStore>,
        config: Config,
        opencode: Option<Arc<Participant>>,
    ) -> Result<Self> {
        if store
            .migrate(
                "harness_head_backup",
                &[Migration {
                    version: 1,
                    statements: include_str!("head_backup/schema.sql"),
                }],
            )?
            .store_ahead()
        {
            return Err("head_backup_schema_ahead".into());
        }
        let path: String = store.with_conn(|c| {
            c.query_row(
                "SELECT file FROM pragma_database_list WHERE name='main'",
                [],
                |r| r.get(0),
            )
        })?;
        if store.migrate("harness_head_backup_receive", &[Migration {
            version: 1,
            statements: "CREATE INDEX hb_move_incoming ON hb_move(cut,ref) WHERE json_extract(state,'$.incoming')=1;",
        }])?.store_ahead() { return Err("head_backup_receive_schema_ahead".into()); }
        if store
            .migrate(
                "harness_head_backup_policy",
                &[Migration {
                    version: 1,
                    statements: "CREATE TABLE hb_pause(ref TEXT PRIMARY KEY,code TEXT NOT NULL);",
                }],
            )?
            .store_ahead()
        {
            return Err("head_backup_policy_schema_ahead".into());
        }
        pauses::migrate(&store)?;
        checkpoints::migrate(&store)?;
        recovery::migrate(&store)?;
        if let Some(p) = &opencode {
            p.engine.enable_incremental()?;
            p.continuous
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
        if store.migrate("harness_head_backup_retention", &[Migration {
            version: 1,
            statements: "CREATE TABLE hb_retention(ref TEXT PRIMARY KEY,identity TEXT NOT NULL,last_seen INTEGER NOT NULL,absent_since INTEGER);",
        }])?.store_ahead() { return Err("head_backup_retention_schema_ahead".into()); }
        let digests = crate::spool_digest::Cache::open(store.clone())?;
        let reference_locks = crate::agent_data::locks::for_store(&store);
        let mut backup = Self {
            store,
            config,
            directory: PathBuf::from(path)
                .parent()
                .ok_or("head_backup_file_store_required")?
                .to_owned(),
            opencode,
            digests,
            space: Arc::new(resources::VolumeSpace),
            limits: resources::Limits::default(),
            runtime: Mutex::new(Runtime {
                source: Arc::new(UnavailableHeadSource),
                last_check: None,
                notices: notices::Notices::default(),
                trimming: None,
                trimming_unavailable_logged: false,
            }),
            reference_locks,
        };
        backup.recover_incoming(true)?;
        backup.clean_startup()?;
        backup.recheck_pi_pauses()?;
        backup.set_space(Arc::new(resources::VolumeSpace));
        Ok(backup)
    }
    pub(crate) fn set_source(&self, source: Arc<dyn HeadSource>) {
        self.runtime.lock().unwrap().source = source;
    }
    fn bind(&self, head: &Head) -> Result<()> {
        self.store.with_conn(|c| {
            c.execute(
                "INSERT INTO hb_head VALUES (?1,?2,?3,?4) ON CONFLICT(ref) DO UPDATE SET harness=excluded.harness,native=excluded.native,project=excluded.project WHERE harness!=excluded.harness OR native!=excluded.native OR project!=excluded.project",
                params![
                    head.reference(),
                    head.harness,
                    head.native_id,
                    head.project_root
                ],
            )?;
            Ok(())
        })?;
        Ok(())
    }
    fn fenced(&self, reference: &str) -> Result<bool> {
        let records: Vec<String> = self.store.with_conn(|c| {
            let mut query = c.prepare("SELECT s.record FROM harness_agent_session s JOIN harness_agent_fence f ON f.session=s.session")?;
            let rows = query.query_map([], |r|r.get(0))?;
            rows.collect()
        })?;
        for record in records {
            let record: SessionRecord = serde_json::from_str(&record)?;
            if record.reference().is_some_and(|r| r.r#ref == reference) {
                return Ok(true);
            }
        }
        Ok(false)
    }
    fn paused(&self, reference: &str) -> Result<Option<String>> {
        Ok(self.store.with_conn(|c| {
            c.query_row("SELECT code FROM hb_pause WHERE ref=?1", [reference], |r| {
                r.get(0)
            })
            .optional()
        })?)
    }
    fn stop_code(error: &str) -> Option<&'static str> {
        // Admission wraps ErrorBody in Debug text. Only its leading decision
        // is authoritative; diagnostic messages may quote older stop codes.
        let decision = error
            .split_once("message: \"")
            .map_or(error, |(_, value)| value);
        [
            "head_backup_stream_diverged",
            "head_backup_taken_over",
            "head_backup_lease_refused",
            "backup_baseline_missing",
            "pi_session_rewritten",
            checkpoints::RETENTION_STOP,
        ]
        .into_iter()
        .find(|code| {
            decision == *code
                || decision
                    .strip_prefix(*code)
                    .is_some_and(|rest| rest.starts_with(':') || rest.starts_with('"'))
        })
    }
    fn pause(&self, reference: &str, code: &str, cause: &str, now: u64) -> Result<()> {
        pauses::record(&self.store, reference, code, cause, now)
    }
    fn scratch(&self) -> PathBuf {
        self.directory
            .join(format!("head-{}.stream", uuid::Uuid::new_v4()))
    }
    fn state(&self, reference: &str) -> Result<Option<State>> {
        let data: Option<String> = self.store.with_conn(|c| {
            c.query_row(
                "SELECT state FROM hb_state WHERE ref=?1",
                [reference],
                |r| r.get(0),
            )
            .optional()
        })?;
        data.map(|s| serde_json::from_str(&s).map_err(Into::into))
            .transpose()
    }
    fn save(&self, reference: &str, state: &State) -> Result<()> {
        let data = serde_json::to_string(state)?;
        self.store.with_conn(|c| {
            c.execute(
                "INSERT OR REPLACE INTO hb_state VALUES (?1,?2)",
                params![reference, data],
            )?;
            Ok(())
        })?;
        Ok(())
    }
    fn head_lock(&self, reference: &str) -> Arc<Mutex<()>> {
        self.reference_locks.reference(reference)
    }
    fn notice(&self, head: &Head, reason: &str) {
        self.notice_ref(&head.reference(), &head.name, reason);
    }
    fn notice_ref(&self, reference: &str, name: &str, reason: &str) {
        let inserted = self
            .runtime
            .lock()
            .unwrap()
            .notices
            .insert(reference, reason);
        if inserted {
            tracing::warn!(target: "head_backup", head = name, reason, "head session backup skipped");
        }
    }
    fn prepared_valid(&self, head: &Head, state: &State) -> Result<bool> {
        let Some(prepared) = &state.prepared else {
            return Ok(false);
        };
        let p = self
            .opencode
            .as_ref()
            .ok_or("head_backup_opencode_unconfigured")?;
        if p.engine
            .index(&head.reference())?
            .is_some_and(|i| i.cut_id == prepared.cut.cut_id)
        {
            return Ok(true);
        }
        Ok(self.store.with_conn(|c| c.query_row("SELECT EXISTS(SELECT 1 FROM oc_rows_prepare p WHERE token=?1 AND ref=?2 AND base_cut IS (SELECT cut_id FROM oc_rows_cut WHERE ref=?2))", params![prepared.token, head.reference()], |r|r.get(0)))?)
    }
    fn finish_rows(&self, head: &Head, state: &mut State) -> Result<()> {
        if state.prepared.is_some() && !self.prepared_valid(head, state)? {
            return self.discard_prepared(head, state);
        }
        if let Some(prepared) = &state.prepared {
            let p = self
                .opencode
                .as_ref()
                .ok_or("head_backup_opencode_unconfigured")?;
            if p.engine
                .index(&head.reference())?
                .is_none_or(|i| i.cut_id != prepared.cut.cut_id)
            {
                p.engine.commit(&prepared.token)?;
            }
            p.confirm_stream(&head.role_ref(), &state.stream)
                .map_err(|e| format!("{e:?}"))?;
            let row_path = prepared.segment.path.clone();
            state.prepared = None;
            self.save(&head.reference(), state)?;
            let _ = std::fs::remove_file(row_path);
        }
        Ok(())
    }
    fn discard_prepared(&self, head: &Head, state: &mut State) -> Result<()> {
        if let Some(prepared) = state.prepared.take() {
            let p = self
                .opencode
                .as_ref()
                .ok_or("head_backup_opencode_unconfigured")?;
            p.engine.abort(&prepared.token)?;
            self.save(&head.reference(), state)?;
            let _ = std::fs::remove_file(prepared.segment.path);
        }
        Ok(())
    }
    fn clear_prepared(&self, head: &Head) -> Result<()> {
        if let Some(mut state) = self.state(&head.reference())? {
            self.discard_prepared(head, &mut state)?;
        }
        Ok(())
    }
    fn upload(&self, reference: &str, state: &mut State, door: &dyn Door) -> Result<()> {
        let source = self.digests.source(&state.stream)?;
        door.admit_source(reference, STREAM, &source)
            .map_err(|e| format!("head_backup_admission: {e:?}"))?;
        state.uploaded = state.stream.length;
        self.save(reference, state)
    }
    /// Background admission of a head's pending batch. Unlike `upload`, which
    /// moves use, it returns once Engram durably holds the bytes on this
    /// machine and never waits for Engram's upload; `cloud_end` on a later
    /// pass reports when the cloud holds them.
    fn append(&self, reference: &str, state: &mut State, door: &dyn Door) -> Result<()> {
        let source = self.digests.source(&state.stream)?;
        door.append_source(reference, STREAM, &source)
            .map_err(|e| format!("head_backup_admission: {e:?}"))?;
        state.uploaded = state.stream.length;
        self.save(reference, state)
    }
    /// How far Engram's cloud copy of this head's stream reaches, read with
    /// `session.offsets` after the same splice and ownership checks every
    /// pass runs. Local spool bytes are freed up to that point and no further.
    fn cloud_end(&self, reference: &str, state: &State, door: &dyn Door) -> Result<u64> {
        let source = self.digests.source(&state.stream)?;
        Ok(door
            .validate_source(reference, STREAM, &source)
            .map_err(|e| format!("head_backup_validation: {e:?}"))?)
    }
    fn remaining(&self, head: &Head, state: &State) -> Result<bool> {
        if head.harness == "pi" {
            return Ok(state.native_stamp.is_empty());
        }
        Ok(self.store.with_conn(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM hb_scan_dirty WHERE ref=?1)",
                [head.reference()],
                |r| r.get(0),
            )
        })?)
    }
    fn repair_rows(
        &self,
        head: &Head,
        mut old: Option<State>,
        door: &dyn Door,
        now: u64,
    ) -> Result<Option<State>> {
        let p = self
            .opencode
            .as_ref()
            .ok_or("head_backup_opencode_unconfigured")?;
        let repair = p
            .repair_abandoned(
                &head.role_ref(),
                door,
                crate::agent_data::opencode::Coverage::Later,
            )
            .map_err(|e| format!("{e:?}"))?;
        if let Some(baseline) = repair.stream {
            if old.as_ref().is_none_or(|s| s.stream != baseline) {
                let uploaded = if repair.verified {
                    baseline.length
                } else {
                    old.as_ref().map_or(0, |s| s.uploaded.min(baseline.length))
                };
                let state = State {
                    stream: baseline,
                    uploaded,
                    pending_since: old.as_ref().map_or(now, |s| s.pending_since),
                    native_offset: 0,
                    native_digest: String::new(),
                    native_checkpoint: None,
                    native_identity: None,
                    native_file: None,
                    native_guards: None,
                    native_stamp: String::new(),
                    prepared: None,
                };
                self.save(&head.reference(), &state)?;
                old = Some(state);
            }
        }
        Ok(old)
    }
    fn append_rows(
        &self,
        head: &Head,
        old: Option<State>,
        door: &dyn Door,
        now: u64,
    ) -> Result<Option<State>> {
        let old = self.repair_rows(head, old, door, now)?;
        let p = self
            .opencode
            .as_ref()
            .ok_or("head_backup_opencode_unconfigured")?;
        self.disk_room()?;
        let room = self.batch_room()?;
        let frame = self.next_frame(head, old.as_ref())?;
        let prepared = if frame == checkpoints::Frame::CheckpointStart {
            p.engine.prepare_checkpoint_bounded(
                &head.reference(),
                &p.engine.scratch("rows"),
                room - 4096,
            )?
        } else {
            p.engine.prepare_changes_bounded(
                &head.reference(),
                &p.engine.scratch("rows"),
                false,
                room - 4096,
            )?
        };
        let Some(prepared) = prepared else {
            if let Some(state) = &old {
                self.after_frame(head, state, None)?;
            }
            return Ok(old);
        };
        let first_cut =
            (frame == checkpoints::Frame::CheckpointStart).then(|| prepared.cut.cut_id.clone());
        if let Err(error) = self.disk_room() {
            p.engine.abort(&prepared.token)?;
            let _ = std::fs::remove_file(&prepared.segment.path);
            return Err(error);
        }
        let stream = crate::agent_data::container::append_spooled_bounded(
            &p.engine,
            old.as_ref().map(|s| &s.stream),
            &prepared,
            Vec::new(),
            room,
        )?;
        let mut state = State {
            stream,
            uploaded: old.as_ref().map_or(0, |s| s.uploaded),
            pending_since: old
                .as_ref()
                .filter(|s| s.stream.length > s.uploaded)
                .map_or(now, |s| s.pending_since),
            native_offset: 0,
            native_digest: String::new(),
            native_checkpoint: None,
            native_identity: None,
            native_file: None,
            native_guards: None,
            native_stamp: String::new(),
            prepared: Some(prepared),
        };
        self.save(&head.reference(), &state)?;
        self.finish_rows(head, &mut state)?;
        self.after_frame(head, &state, first_cut)?;
        Ok(Some(state))
    }
}

impl Backup {
    fn move_state(&self, cut: &CutId, reference: &str) -> Result<Option<State>> {
        let data: Option<String> = self.store.with_conn(|c| {
            c.query_row(
                "SELECT state FROM hb_move WHERE cut=?1 AND ref=?2",
                params![cut.as_str(), reference],
                |r| r.get(0),
            )
            .optional()
        })?;
        data.map(|s| serde_json::from_str(&s).map_err(Into::into))
            .transpose()
    }
    fn save_move(&self, cut: &CutId, reference: &str, state: &State) -> Result<()> {
        let data = serde_json::to_string(state)?;
        self.store.with_conn(|c| {
            c.execute(
                "INSERT OR REPLACE INTO hb_move VALUES (?1,?2,?3)",
                params![cut.as_str(), reference, data],
            )?;
            Ok(())
        })?;
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn dispatch(
        &self,
        ledger: &mut Ledger,
        request: &Request,
        door: &dyn Door,
        run: impl FnOnce(&mut Ledger, &dyn Door) -> std::result::Result<Value, ErrorBody>,
    ) -> std::result::Result<Value, ErrorBody> {
        crate::agent_data::locks::request(ledger, request, |ledger| {
            self.dispatch_locked(ledger, request, door, run)
        })
    }
    pub(crate) fn dispatch_locked(
        &self,
        ledger: &mut Ledger,
        request: &Request,
        door: &dyn Door,
        run: impl FnOnce(&mut Ledger, &dyn Door) -> std::result::Result<Value, ErrorBody>,
    ) -> std::result::Result<Value, ErrorBody> {
        let result = self.dispatch_inner(ledger, request, door, run);
        if let Err(error) = &result {
            if let Some(code) = Self::stop_code(&error.message) {
                for reference in request.refs().into_iter().flatten() {
                    let bound = self
                        .store
                        .with_conn(|c| {
                            c.query_row(
                                "SELECT EXISTS(SELECT 1 FROM hb_head WHERE ref=?1)",
                                [&reference.r#ref],
                                |r| r.get::<_, bool>(0),
                            )
                        })
                        .map_err(unavailable)?;
                    if bound {
                        let now = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map_err(unavailable)?
                            .as_secs();
                        self.pause(&reference.r#ref, code, &format!("{error:?}"), now)
                            .map_err(unavailable)?;
                    }
                }
            }
        }
        result.map_err(|e| thalamus_harness::agent_data::constrain_refusal(request.op(), e))
    }

    fn dispatch_inner(
        &self,
        ledger: &mut Ledger,
        request: &Request,
        door: &dyn Door,
        run: impl FnOnce(&mut Ledger, &dyn Door) -> std::result::Result<Value, ErrorBody>,
    ) -> std::result::Result<Value, ErrorBody> {
        if request.op() == Op::Status {
            let mut status = run(ledger, door)?;
            status["head_backup"] = serde_json::json!({"paused":self.pause_status().map_err(unavailable)?,"retrying":self.retry_status().map_err(unavailable)?,"recovering":self.recovery_status().map_err(unavailable)?});
            return Ok(status);
        }
        let mut refs: Vec<_> = request
            .refs()
            .into_iter()
            .flatten()
            .map(|r| r.r#ref.clone())
            .collect();
        refs.sort();
        refs.dedup();
        let source = self
            .runtime
            .lock()
            .map_err(|_| unavailable("head_backup_mutex_poisoned"))?
            .source
            .clone();
        for reference in &refs {
            self.recover_incoming_for(false, Some(reference))
                .map_err(unavailable)?;
        }
        let mut selected = Vec::new();
        if request.op() == Op::Activate {
            // Activation needs SQLite's exclusive writer lock on the receiver
            // database. Refuse while the module's observer is busy, and close
            // even an idle observer before attempting that lock.
            if let Some(p) = &self.opencode {
                p.engine.pause_observer().map_err(|e| {
                    if e.to_string() == "opencode_read_busy" {
                        ErrorBody::new(RefusalCode::Busy, "opencode_read_busy")
                    } else {
                        unavailable(e)
                    }
                })?;
            }
        }
        if matches!(request.op(), Op::Prepare | Op::Export) {
            let heads = source.move_heads().map_err(unavailable)?;
            for reference in request.refs().expect("cut refs") {
                if !matches!(
                    reference.ref_kind.as_str(),
                    "pi-session" | "opencode-session"
                ) {
                    continue;
                }
                let Some(admission) = heads.iter().find(|h| h.head.role_ref() == *reference) else {
                    continue;
                };
                if admission.flip_in_progress {
                    let code = if request.op() == Op::Prepare {
                        RefusalCode::Busy
                    } else {
                        RefusalCode::InvalidState
                    };
                    return Err(ErrorBody::new(code, "head flip in progress"));
                }
                let head = &admission.head;
                if let Some(code) = self.paused(&head.reference()).map_err(unavailable)? {
                    return Err(ErrorBody::new(RefusalCode::Busy, code));
                }
                // Until Engram's copy is verified and adopted, this store
                // cannot say what the head's stream holds.
                if self.recovering(&head.reference()).map_err(unavailable)? {
                    return Err(ErrorBody::new(RefusalCode::Busy, "head_backup_recovering"));
                }
                self.bind(head).map_err(unavailable)?;
                selected.push(head.clone());
            }
        }
        if matches!(request.op(), Op::Prepare | Op::Export) && selected.is_empty() {
            return run(ledger, door);
        }
        if request.op() == Op::Prepare {
            for head in &selected {
                let busy = |e: crate::Error| ErrorBody::new(RefusalCode::Busy, e.to_string());
                self.disk_room().map_err(busy)?;
                if let Some(mut state) = self.state(&head.reference()).map_err(unavailable)? {
                    self.finish_rows(head, &mut state).map_err(unavailable)?;
                    if state.stream.length > state.uploaded {
                        self.upload(&head.reference(), &mut state, door)
                            .map_err(busy)?;
                    }
                }
                if head.harness == "opencode" {
                    let p = self
                        .opencode
                        .as_ref()
                        .ok_or_else(|| unavailable("head_backup_opencode_unconfigured"))?;
                    // Repair re-sends an abandoned frame through the door; its
                    // failure is a door or store failure, not the spool cap, so
                    // it must not read as backpressure.
                    p.repair_abandoned(
                        &head.role_ref(),
                        door,
                        crate::agent_data::opencode::Coverage::Wait,
                    )
                    .map_err(|e| {
                        ErrorBody::new(RefusalCode::Busy, format!("head_backup_repair: {e:?}"))
                    })?;
                }
                if head.harness == "pi" {
                    self.discard_incoming(request.cut_id().expect("cut"), &head.reference())
                        .map_err(unavailable)?;
                    if !ledger
                        .agent_session_records()
                        .map_err(unavailable)?
                        .iter()
                        .any(|r| r.reference().as_ref() == Some(&head.role_ref()))
                    {
                        ledger
                            .register_agent_session(
                                &SessionId(head.reference()),
                                &SessionRecord {
                                    harness: HarnessIdentity::Pi,
                                    native_id: NativeSessionId(head.native_id.clone()),
                                    project_root: head.project_root.clone(),
                                    lane: "pi".into(),
                                },
                                None,
                            )
                            .map_err(unavailable)?;
                    }
                }
            }
        }
        let export_replay =
            request.op() == Op::Export && ledger.agent_data_preflight(request)?.is_some();
        if request.op() == Op::Export && !export_replay {
            for head in &selected {
                if head.harness == "pi" {
                    let mut state = self
                        .move_state(request.cut_id().expect("cut"), &head.reference())
                        .map_err(unavailable)?
                        .ok_or_else(|| unavailable("pi_prepared_stream_missing"))?;
                    self.upload(&head.reference(), &mut state, door)
                        .map_err(unavailable)?;
                }
            }
        }
        let bridge = PiDoor {
            backup: self,
            door,
            native: selected
                .iter()
                .filter(|h| h.harness == "pi")
                .map(Head::role_ref)
                .collect(),
            heads: selected.iter().map(Head::role_ref).collect(),
        };
        let activate_uncached = if request.op() == Op::Activate
            && request
                .refs()
                .is_some_and(|refs| refs.iter().any(|r| r.ref_kind == "pi-session"))
        {
            match ledger.agent_data_preflight(request) {
                Ok(replay) => replay.is_none(),
                Err(error) => {
                    self.discard_request_incoming(request)
                        .map_err(unavailable)?;
                    return Err(error);
                }
            }
        } else {
            false
        };
        if activate_uncached {
            if let (Some(cut), Some(refs)) = (request.cut_id(), request.refs()) {
                for reference in refs {
                    if reference.ref_kind == "pi-session"
                        && self
                            .incoming(cut, &reference.r#ref)
                            .map_err(unavailable)?
                            .is_none()
                    {
                        if let Err(error) = self.receive_pi(reference, Some(cut), door) {
                            self.discard_request_incoming(request)
                                .map_err(unavailable)?;
                            return Err(thalamus_harness::agent_data::constrain_refusal(
                                request.op(),
                                incoming::refusal(error),
                            ));
                        }
                    }
                }
            }
        }
        let mut reply = match run(ledger, &bridge) {
            Ok(reply) => reply,
            Err(error) => {
                self.discard_request_incoming(request)
                    .map_err(unavailable)?;
                if request.op() == Op::Prepare && error.message.contains("head_backup_disk_low") {
                    return Err(ErrorBody::new(RefusalCode::Busy, "head_backup_disk_low"));
                }
                return Err(error);
            }
        };
        if request.op() == Op::Abort {
            self.discard_request_incoming(request)
                .map_err(unavailable)?;
        }
        if matches!(request.op(), Op::Import | Op::Activate) {
            if let (Some(cut), Some(refs)) = (request.cut_id(), request.refs()) {
                for reference in refs {
                    if reference.ref_kind != "pi-session" {
                        continue;
                    }
                    if let Some(incoming) =
                        self.incoming(cut, &reference.r#ref).map_err(unavailable)?
                    {
                        if request.op() == Op::Import {
                            for item in reply["items"]
                                .as_array_mut()
                                .ok_or_else(|| unavailable("pi_import_items_missing"))?
                            {
                                if item["sessionRef"] == reference.r#ref {
                                    item["endOffset"] = incoming.state.stream.length.into();
                                    item["digest"] = incoming.state.stream.sha256.clone().into();
                                }
                            }
                        } else {
                            self.promote_incoming(cut, &reference.r#ref)
                                .map_err(unavailable)?;
                        }
                    }
                }
            }
        }
        if request.op() == Op::Activate {
            if let Some(refs) = request.refs() {
                for reference in refs {
                    self.store
                        .with_conn(|c| {
                            c.execute("DELETE FROM hb_pause WHERE ref=?1", [&reference.r#ref])?;
                            Ok(())
                        })
                        .map_err(unavailable)?;
                }
            }
        }
        if request.op() == Op::Export && export_replay {
            for head in selected.iter().filter(|h| h.harness == "pi") {
                if let Some(state) = self
                    .move_state(request.cut_id().expect("cut"), &head.reference())
                    .map_err(unavailable)?
                {
                    for item in reply["items"]
                        .as_array_mut()
                        .ok_or_else(|| unavailable("head_export_items_missing"))?
                    {
                        if item["sessionRef"] == head.reference() {
                            item["endOffset"] = state.stream.length.into();
                        }
                    }
                }
            }
            return thalamus_harness::agent_data::validate_reply(request.op(), reply);
        }
        if request.op() == Op::Prepare {
            let cut = request.cut_id().expect("cut");
            let items = ledger.prepared_agent_items(cut)?;
            for head in &selected {
                if head.harness != "pi" {
                    continue;
                }
                let state = match self
                    .move_state(cut, &head.reference())
                    .map_err(unavailable)?
                {
                    Some(state) => state,
                    None => {
                        let item = items
                            .iter()
                            .find(|i| i.reference == head.role_ref())
                            .ok_or_else(|| unavailable("pi_ledger_snapshot_missing"))?;
                        let mut baseline = self.state(&head.reference()).map_err(unavailable)?;
                        let mut transient = None;
                        if baseline.is_none() {
                            baseline = self
                                .source_pi_prefix(&head.role_ref(), door)
                                .map_err(incoming::refusal)?;
                            transient = baseline.as_ref().map(|s| s.stream.path.clone());
                        }
                        let appended = self.append_pi(
                            head,
                            baseline,
                            item.bytes.clone(),
                            crate::now().0 / 1000,
                        );
                        if let Some(path) = transient {
                            self.remove_unreferenced(&head.reference(), &path)
                                .map_err(unavailable)?;
                        }
                        let state = appended
                            .map_err(|e| ErrorBody::new(RefusalCode::Busy, e.to_string()))?;
                        self.save_move(cut, &head.reference(), &state)
                            .map_err(unavailable)?;
                        state
                    }
                };
                for item in reply["items"]
                    .as_array_mut()
                    .ok_or_else(|| unavailable("pi_prepare_items_missing"))?
                {
                    if item["ref"] == head.reference() {
                        item["endOffset"] = state.stream.length.into();
                        item["digest"] = state.stream.sha256.clone().into();
                        item["format"] = pi::FORMAT.into();
                    }
                }
            }
        }
        if request.op() == Op::Export {
            for head in &selected {
                let stream = if head.harness == "pi" {
                    self.move_state(request.cut_id().expect("cut"), &head.reference())
                        .map_err(unavailable)?
                        .map(|s| s.stream)
                } else {
                    self.opencode
                        .as_ref()
                        .ok_or_else(|| unavailable("head_backup_opencode_unconfigured"))?
                        .baseline(&head.role_ref())
                        .map_err(|e| unavailable(format!("{e:?}")))?
                };
                if let Some(stream) = stream {
                    let mut state = self
                        .state(&head.reference())
                        .map_err(unavailable)?
                        .unwrap_or(State {
                            stream: stream.clone(),
                            uploaded: 0,
                            pending_since: 0,
                            native_offset: 0,
                            native_digest: String::new(),
                            native_checkpoint: None,
                            native_identity: None,
                            native_file: None,
                            native_guards: None,
                            native_stamp: String::new(),
                            prepared: None,
                        });
                    state.stream = stream.clone();
                    state.uploaded = stream.length;
                    self.discard_prepared(head, &mut state)
                        .map_err(unavailable)?;
                    self.save(&head.reference(), &state).map_err(unavailable)?;
                    for item in reply["items"]
                        .as_array_mut()
                        .ok_or_else(|| unavailable("head_export_items_missing"))?
                    {
                        if item["sessionRef"] == head.reference() {
                            item["endOffset"] = stream.length.into();
                        }
                    }
                }
            }
        }
        thalamus_harness::agent_data::validate_reply(request.op(), reply)
    }
}

struct PiDoor<'a> {
    backup: &'a Backup,
    door: &'a dyn Door,
    native: Vec<Ref>,
    heads: Vec<Ref>,
}
impl Door for PiDoor<'_> {
    fn continuous_head(&self, reference: &Ref) -> bool {
        self.heads.contains(reference)
    }
    fn current_len(&self, reference: &str) -> std::result::Result<u64, ErrorBody> {
        self.door.current_len(reference)
    }
    fn read_current_to(
        &self,
        reference: &str,
        sink: &mut dyn std::io::Write,
    ) -> std::result::Result<thalamus_harness::agent_data::CutRange, ErrorBody> {
        self.door.read_current_to(reference, sink)
    }
    fn cover(
        &self,
        reference: &str,
        stream: &str,
        bytes: &[u8],
    ) -> std::result::Result<(), ErrorBody> {
        if self.native.iter().any(|r| r.r#ref == reference) || bytes.is_empty() {
            Ok(())
        } else {
            self.door.cover(reference, stream, bytes)
        }
    }
    fn admit(&self, item: &CutItem) -> std::result::Result<(), ErrorBody> {
        if self.native.contains(&item.reference) {
            Ok(())
        } else {
            self.door.admit(item)
        }
    }
    fn read(&self, cut: &CutId, refs: &Refs) -> std::result::Result<Vec<CutItem>, ErrorBody> {
        let mut items = Vec::new();
        for reference in refs {
            let incoming = if reference.ref_kind == "pi-session" {
                self.backup
                    .receive_pi(reference, Some(cut), self.door)
                    .map_err(incoming::refusal)?
            } else {
                None
            };
            if let Some(incoming) = incoming {
                let bytes = incoming.ledger;
                items.push(CutItem {
                    reference: reference.clone(),
                    session_ref: reference.r#ref.clone(),
                    stream: STREAM.into(),
                    end_offset: bytes.len() as u64,
                    digest: thalamus_harness::agent_data::digest(&bytes),
                    format: thalamus_harness::agent_data::FORMAT.into(),
                    bytes,
                });
            } else {
                items.extend(
                    self.door.read(
                        cut,
                        &Refs::new(vec![reference.clone()])
                            .map_err(|_| unavailable("invalid_reference"))?,
                    )?,
                );
            }
        }
        Ok(items)
    }

    fn cover_source(
        &self,
        reference: &str,
        stream: &str,
        source: &dyn thalamus_harness::agent_data::CutSource,
    ) -> std::result::Result<(), ErrorBody> {
        self.door.cover_source(reference, stream, source)
    }
    fn admit_source(
        &self,
        reference: &str,
        stream: &str,
        source: &dyn thalamus_harness::agent_data::CutSource,
    ) -> std::result::Result<(), ErrorBody> {
        self.door.admit_source(reference, stream, source)
    }
    fn read_to(
        &self,
        reference: &str,
        cut: &CutId,
        sink: &mut dyn std::io::Write,
    ) -> std::result::Result<thalamus_harness::agent_data::CutRange, ErrorBody> {
        self.door.read_to(reference, cut, sink)
    }
    fn read_cut_from_floor(
        &self,
        reference: &str,
        cut: &CutId,
        sink: &mut dyn std::io::Write,
    ) -> std::result::Result<thalamus_harness::agent_data::FloorRange, ErrorBody> {
        self.door.read_cut_from_floor(reference, cut, sink)
    }
    fn stream_digest(
        &self,
        reference: &str,
        end: Option<u64>,
    ) -> std::result::Result<thalamus_harness::agent_data::StreamDigest, ErrorBody> {
        self.door.stream_digest(reference, end)
    }
    fn read_page(
        &self,
        reference: &str,
        from: u64,
        limit: u64,
    ) -> std::result::Result<thalamus_harness::agent_data::StreamPage, ErrorBody> {
        self.door.read_page(reference, from, limit)
    }
}
