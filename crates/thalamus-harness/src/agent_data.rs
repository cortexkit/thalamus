//! Durable agent-data state, independent of a running harness process. The module
//! supplies Engram network calls to verify durable source bytes and read a published
//! cut. A local file's presence cannot prove Engram has sealed those bytes for a move.
use crate::{contract::*, ledger::*};
use cortexkit_role_agent_data::{self as role, errors::*, refs::*, request::Request, step::*, Op};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

pub const FORMAT: &str = "thalamus-harness-snapshot/v1";
pub const STREAM: &str = "reserved:thalamus-harness";
pub const STORE_SYNC_CLASS: &str = role::describe::sync_class::AGENT;
pub const REF_KINDS: [&str; 3] = ["opencode-session", "pi-session", "claude-code-session"];

pub fn ref_kind(harness: HarnessIdentity) -> Option<&'static str> {
    match harness {
        HarnessIdentity::Opencode => Some(REF_KINDS[0]),
        HarnessIdentity::Pi => Some(REF_KINDS[1]),
        HarnessIdentity::ClaudeCode => Some(REF_KINDS[2]),
        HarnessIdentity::Codex | HarnessIdentity::Omp | HarnessIdentity::Opencode2 => None,
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionRecord {
    pub harness: HarnessIdentity,
    pub native_id: NativeSessionId,
    pub project_root: String,
    pub lane: String,
}
impl SessionRecord {
    /// The agent-data reference of this native session: the frozen folder-based reference
    /// ([`crate::frozen_ref::frozen_ref`]), never the runner's session reference. It is
    /// sent to Entorhinal in Prepare and Export replies and to Engram as a `sessionRef`,
    /// and head backup names the same session's Engram stream by it.
    pub fn reference(&self) -> Option<Ref> {
        let kind = ref_kind(self.harness)?;
        let harness = serde_json::to_value(self.harness).ok()?;
        Some(Ref::new(
            kind,
            crate::frozen_ref::frozen_ref(harness.as_str()?, &self.project_root, &self.native_id.0),
        ))
    }
    pub fn note(&self) -> String {
        format!(
            "{} native session transcript: copy the harness's own files",
            ref_kind(self.harness).unwrap_or("unsupported")
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalCheck {
    pub native_id: NativeSessionId,
    pub last_message_id: Option<String>,
    pub messages: usize,
    pub checksum: String,
}
#[derive(Clone, Debug)]
pub struct HostMessage {
    pub id: String,
    pub bytes: Vec<u8>,
}
#[derive(Clone, Debug)]
pub struct HostView {
    pub busy: role::busy::BusyState,
    pub messages: Option<Vec<HostMessage>>,
}
impl HostView {
    pub fn missing() -> Self {
        Self {
            busy: role::busy::BusyState::Idle,
            messages: None,
        }
    }
    pub fn check(&self, native_id: &NativeSessionId) -> Option<ExternalCheck> {
        let messages = self.messages.as_ref()?;
        let bytes: Vec<u8> = messages
            .iter()
            .flat_map(|m| m.bytes.iter().copied())
            .collect();
        Some(ExternalCheck {
            native_id: native_id.clone(),
            last_message_id: messages.last().map(|m| m.id.clone()),
            messages: messages.len(),
            checksum: digest(&bytes),
        })
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExternalState {
    Missing,
    Behind,
    Equal,
    Ahead,
}
pub fn external_state(view: &HostView, check: &ExternalCheck) -> ExternalState {
    let Some(local) = view.check(&check.native_id) else {
        return ExternalState::Missing;
    };
    if local.messages < check.messages {
        return ExternalState::Behind;
    }
    if local == *check {
        ExternalState::Equal
    } else {
        ExternalState::Ahead
    }
}

/// Reads native history and activity, including sessions not opened by this module.
/// The callback is invoked inside the ledger transaction on import and activation.
pub trait HostReader {
    fn read(&self, record: &SessionRecord, native_path: Option<&Path>) -> HostView;
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub format: String,
    pub record: SessionRecord,
    pub receipts: Vec<Receipt>,
    pub steers: Vec<EmulatedSteer>,
    pub external: ExternalCheck,
}
#[derive(Clone, Debug)]
pub struct CutItem {
    pub reference: Ref,
    pub session_ref: String,
    pub stream: String,
    pub format: String,
    pub end_offset: u64,
    pub digest: String,
    pub bytes: Vec<u8>,
}

mod source;
pub use source::{CutSource, DigestWriter, FileSource, MemorySource};

#[derive(Clone, Debug)]
pub struct CutRange {
    pub end_offset: u64,
    pub digest: String,
}

/// A sealed cut read that may have begun at the stream's committed floor
/// rather than at byte zero, because the door trimmed the bytes below it.
/// The sink received only the bytes from `floor` to `end_offset`; `digest` is
/// still the SHA-256 of the whole stream [0, end_offset), checked by the door.
#[derive(Clone, Debug)]
pub struct FloorRange {
    pub floor: u64,
    pub end_offset: u64,
    pub digest: String,
    /// The hash state of the whole stream at `end_offset`, encoded by the door
    /// adapter, so a receiver holding only the bytes above `floor` can keep
    /// appending as the stream's producer. `None` when `floor` is zero: the
    /// reader hashed every byte itself.
    pub hash_state: Option<String>,
}
/// The door's `session.digest` reply: the SHA-256 of the stream's original
/// bytes [0, end), the committed trim floor, and the hash state at that floor
/// (`chaining`, the eight state words as big-endian hex, and `tail`, the
/// `floor mod 64` unhashed bytes as hex). An unknown stream answers end and
/// floor zero, the SHA-256 of no bytes and the fresh state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamDigest {
    pub end: u64,
    pub digest: String,
    pub floor: u64,
    pub chaining: String,
    pub tail: String,
}

/// One unbound `session.read` page: the stream bytes [from_offset,
/// end_offset) and the stream's end when the page was read.
#[derive(Clone, Debug)]
pub struct StreamPage {
    pub bytes: Vec<u8>,
    pub from_offset: u64,
    pub end_offset: u64,
    pub stream_end: u64,
}

#[cfg(feature = "test-support")]
pub mod allocation_probe;

/// An in-process adapter interface, not the session-door JSON protocol. Adapters
/// must verify Engram durably holds the recorded baseline during cover, admit the source bytes,
/// and read exactly the bytes selected by Entorhinal's sealed cut. Current-prefix
/// reads recover a missing transport baseline; they never seal a cut or activate
/// native storage. Local staging alone proves none of those network facts.
pub trait Door {
    /// The head-selection layer marks references that may use continuous
    /// backup's incremental reader. Other explicit moves keep their snapshot path.
    fn continuous_head(&self, _reference: &Ref) -> bool {
        false
    }
    /// Background backup's position check. Without asking the door to upload
    /// anything, confirm that the door's stream still matches the source's
    /// recorded prefix, let the source discard local bytes the door's cloud
    /// already holds, and return how far that cloud copy reaches. A short
    /// cloud copy is not an error: the caller tries again on a later pass.
    fn validate_source(
        &self,
        _session_ref: &str,
        _stream: &str,
        _source: &dyn CutSource,
    ) -> std::result::Result<u64, ErrorBody> {
        Err(unavailable("session-door position check is not wired"))
    }
    fn current_len(&self, _session_ref: &str) -> std::result::Result<u64, ErrorBody> {
        Err(unavailable("current session-door offset is not wired"))
    }
    fn read_current_to(
        &self,
        _session_ref: &str,
        _sink: &mut dyn std::io::Write,
    ) -> std::result::Result<CutRange, ErrorBody> {
        Err(unavailable("current session-door reading is not wired"))
    }
    fn cover_source(
        &self,
        _session_ref: &str,
        _stream: &str,
        _source: &dyn CutSource,
    ) -> std::result::Result<(), ErrorBody> {
        Err(unavailable("streaming session-door coverage is not wired"))
    }
    fn admit_source(
        &self,
        _session_ref: &str,
        _stream: &str,
        _source: &dyn CutSource,
    ) -> std::result::Result<(), ErrorBody> {
        Err(unavailable("streaming session-door admission is not wired"))
    }
    /// Background backup's admission: the same checks and appends as
    /// `admit_source`, but it returns once the door durably holds the bytes,
    /// without waiting for them to reach the cloud. `validate_source` on a
    /// later pass reports when they have.
    fn append_source(
        &self,
        _session_ref: &str,
        _stream: &str,
        _source: &dyn CutSource,
    ) -> std::result::Result<(), ErrorBody> {
        Err(unavailable("streaming session-door append is not wired"))
    }
    /// Background backup's baseline check: prove the door's current stream is
    /// exactly `source`, as `cover_source` does, without waiting for the cloud.
    fn verify_source(
        &self,
        _session_ref: &str,
        _stream: &str,
        _source: &dyn CutSource,
    ) -> std::result::Result<(), ErrorBody> {
        Err(unavailable(
            "streaming session-door verification is not wired",
        ))
    }
    fn read_to(
        &self,
        _session_ref: &str,
        _cut: &CutId,
        _sink: &mut dyn std::io::Write,
    ) -> std::result::Result<CutRange, ErrorBody> {
        Err(ErrorBody::new(
            RefusalCode::CutNotReady,
            "streaming sealed cut reading is not wired",
        ))
    }
    /// `read_to` for a stream the door may have trimmed: the read starts at the
    /// stream's committed floor when the bytes below it are gone. A door that
    /// never trims reads from zero.
    fn read_cut_from_floor(
        &self,
        session_ref: &str,
        cut: &CutId,
        sink: &mut dyn std::io::Write,
    ) -> std::result::Result<FloorRange, ErrorBody> {
        let range = self.read_to(session_ref, cut, sink)?;
        Ok(FloorRange {
            floor: 0,
            end_offset: range.end_offset,
            digest: range.digest,
            hash_state: None,
        })
    }
    /// Declare that stream bytes [start, end) are a complete checkpoint: an
    /// importer may begin at `start`. Returns the door's recorded span.
    fn checkpoint(
        &self,
        _session_ref: &str,
        _start: u64,
        _end: u64,
    ) -> std::result::Result<(u64, u64), ErrorBody> {
        Err(unavailable("session-door checkpoints are not wired"))
    }
    /// Ask the door to drop the bytes below `floor`, the start of a declared
    /// checkpoint. Returns the requested and the committed floor.
    fn trim(&self, _session_ref: &str, _floor: u64) -> std::result::Result<(u64, u64), ErrorBody> {
        Err(unavailable("session-door trimming is not wired"))
    }
    /// The door's digest of the stream [0, end), where `end` defaults to the
    /// door's durable end. Head backup uses it to recover a head whose local
    /// state was lost, without trusting the door's bytes unverified.
    fn stream_digest(
        &self,
        _session_ref: &str,
        _end: Option<u64>,
    ) -> std::result::Result<StreamDigest, ErrorBody> {
        Err(unavailable("session-door digest is not wired"))
    }
    /// Read at most `limit` bytes of the stream from `from`, without a cut.
    fn read_page(
        &self,
        _session_ref: &str,
        _from: u64,
        _limit: u64,
    ) -> std::result::Result<StreamPage, ErrorBody> {
        Err(unavailable("session-door range reading is not wired"))
    }
    fn cover(
        &self,
        session_ref: &str,
        stream: &str,
        bytes: &[u8],
    ) -> std::result::Result<(), ErrorBody>;
    fn admit(&self, item: &CutItem) -> std::result::Result<(), ErrorBody>;
    fn read(&self, cut_id: &CutId, refs: &Refs) -> std::result::Result<Vec<CutItem>, ErrorBody>;
}
pub struct UnwiredDoor;
impl Door for UnwiredDoor {
    fn cover(&self, _: &str, _: &str, _: &[u8]) -> std::result::Result<(), ErrorBody> {
        Err(unavailable("session-door coverage is not wired"))
    }
    fn admit(&self, _: &CutItem) -> std::result::Result<(), ErrorBody> {
        Err(unavailable("session-door admission is not wired"))
    }
    fn read(&self, _: &CutId, _: &Refs) -> std::result::Result<Vec<CutItem>, ErrorBody> {
        Err(ErrorBody::new(
            RefusalCode::CutNotReady,
            "sealed cut reading is not wired",
        ))
    }
}

#[derive(Debug)]
struct Failure(ErrorBody);
type Result<T> = std::result::Result<T, Failure>;
impl From<ErrorBody> for Failure {
    fn from(e: ErrorBody) -> Self {
        Self(e)
    }
}
impl From<rusqlite::Error> for Failure {
    fn from(e: rusqlite::Error) -> Self {
        Self(unavailable(e.to_string()))
    }
}
impl From<serde_json::Error> for Failure {
    fn from(e: serde_json::Error) -> Self {
        Self(unavailable(e.to_string()))
    }
}
impl From<LedgerError> for Failure {
    fn from(e: LedgerError) -> Self {
        Self(unavailable(e.to_string()))
    }
}
fn unavailable(message: impl Into<String>) -> ErrorBody {
    ErrorBody::new(RefusalCode::Unavailable, message)
}
pub fn constrain_refusal(op: Op, error: ErrorBody) -> ErrorBody {
    if !may_refuse(op, &error.code) {
        unavailable(format!(
            "dependency refused {}: {}",
            op.method(),
            error.code
        ))
    } else {
        error
    }
}
pub fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub(crate) fn writable(
    connection: &Connection,
    session: &SessionId,
) -> std::result::Result<(), LedgerError> {
    let holder: Option<Option<String>> = connection
        .query_row(
            "SELECT holder FROM harness_agent_fence WHERE session=?1",
            [&session.0],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(holder) = holder {
        return Err(LedgerRefusal::SessionMoving { holder }.into());
    }
    Ok(())
}
impl Ledger {
    /// Read cached replies and validate the requested operation against the saved
    /// cut, ref set and step before calling native storage. No move state is updated.
    pub fn agent_data_preflight(
        &self,
        request: &Request,
    ) -> std::result::Result<Option<Value>, ErrorBody> {
        self.store
            .with_conn(|c| Ok(preflight(c, request)))
            .map_err(|e| unavailable(e.to_string()))?
            .map_err(|e| constrain_refusal(request.op(), e.0))
    }

    /// Check receipt/steer fingerprints and local activity before replacing native
    /// rows. Ledger::agent_data repeats these checks when it installs ledger state.
    pub fn agent_data_activation_ready(
        &self,
        request: &Request,
        host: &dyn HostReader,
    ) -> std::result::Result<(), ErrorBody> {
        let Some(cut) = request.cut_id() else {
            return Err(unavailable("activation cut missing"));
        };
        self.store
            .with_conn(|tx| {
                Ok((|| -> Result<()> {
                    let items = payloads(tx, cut)?;
                    validate_items(
                        request
                            .refs()
                            .ok_or_else(|| Failure(unavailable("activation refs missing")))?,
                        &items,
                        Op::Import,
                    )?;
                    for item in items {
                        let snapshot = last_snapshot(&item.bytes)?;
                        let local = find(tx, &item.reference)?;
                        let view = activity(
                            tx,
                            local.as_ref(),
                            host.read(
                                &snapshot.record,
                                local.as_ref().and_then(|l| l.native_path.as_deref()),
                            ),
                        )?;
                        if view.busy.counts_as_busy() {
                            return Err(busy_error(&item.reference));
                        }
                        recheck(tx, cut, &item.reference, local.as_ref(), &item, &snapshot)?;
                    }
                    Ok(())
                })())
            })
            .map_err(|e| unavailable(e.to_string()))?
            .map_err(|e| constrain_refusal(Op::Activate, e.0))
    }
    /// The root is retained verbatim: normalising it would change the shared ref hash.
    /// Native paths and adapter handles are local locators, not exported session state.
    pub fn register_agent_session(
        &mut self,
        session: &SessionId,
        record: &SessionRecord,
        native_path: Option<&Path>,
    ) -> std::result::Result<(), LedgerError> {
        self.fenced(|tx| {
            writable(tx, session)?;
            if let Some(reference) = record.reference() {
                let old = locals(tx).map_err(|_| LedgerError::Sqlite(rusqlite::Error::InvalidQuery))?.into_iter().find(|old| old.reference().as_ref() == Some(&reference) && old.session != *session);
                if let Some(old) = old {
                    writable(tx, &old.session)?;
                    if crate::high_water::is_moved(tx, &old.session.0)? {
                        crate::high_water::mark_moved(tx, &session.0)?;
                    }
                    let receipts = {
                        let mut q = tx.prepare("SELECT receipt FROM harness_delivery WHERE session=?1 ORDER BY rowid")?;
                        let rows = q.query_map([&old.session.0], |r| r.get::<_, String>(0))?;
                        rows.collect::<std::result::Result<Vec<_>,_>>()?
                    };
                    for receipt in receipts {
                        let mut receipt: Receipt = serde_json::from_str(&receipt)?;
                        receipt.request.session = session.clone();
                        tx.execute("UPDATE harness_delivery SET session=?2,receipt=?3 WHERE id=?1", params![receipt.request.delivery_id.0, session.0, serde_json::to_string(&receipt)?])?;
                    }
                    let steers = {
                        let mut q = tx.prepare("SELECT record FROM harness_emulated_steer WHERE session=?1 ORDER BY sequence")?;
                        let rows = q.query_map([&old.session.0], |r| r.get::<_,String>(0))?;
                        rows.collect::<std::result::Result<Vec<_>,_>>()?
                    };
                    for steer in steers {
                        let mut steer: EmulatedSteer = serde_json::from_str(&steer)?;
                        steer.session = session.clone();
                        tx.execute("UPDATE harness_emulated_steer SET session=?2,record=?3 WHERE delivery_id=?1", params![steer.delivery_id.0, session.0, serde_json::to_string(&steer)?])?;
                    }
                    tx.execute("UPDATE harness_agent_session SET session=?2 WHERE session=?1", params![old.session.0, session.0])?;
                }
            }
            tx.execute("INSERT INTO harness_agent_session(session,record,native_path) VALUES (?1,?2,?3) ON CONFLICT(session) DO UPDATE SET record=excluded.record,native_path=excluded.native_path", params![session.0, serde_json::to_string(record)?, native_path.map(|p| p.to_string_lossy().into_owned())])?;
            Ok(())
        })
    }
    pub fn agent_session_records(&self) -> std::result::Result<Vec<SessionRecord>, LedgerError> {
        self.read(|c| {
            let mut q = c.prepare("SELECT record FROM harness_agent_session WHERE session NOT IN (SELECT session FROM harness_agent_fence WHERE holder IS NOT NULL) ORDER BY session")?;
            let rows = q.query_map([], |r| r.get::<_, String>(0))?;
            rows.map(|v| Ok(serde_json::from_str(&v?)?)).collect()
        })
    }
    pub fn agent_write_allowed(&self, session: &SessionId) -> std::result::Result<(), LedgerError> {
        self.read(|c| writable(c, session))
    }
    pub fn prepared_agent_items(
        &self,
        cut: &CutId,
    ) -> std::result::Result<Vec<CutItem>, ErrorBody> {
        self.store
            .with_conn(|c| Ok(payloads(c, cut)))
            .map_err(|e| unavailable(e.to_string()))?
            .map_err(|e| e.0)
    }
    pub fn agent_data(
        &mut self,
        request: &Request,
        host: &dyn HostReader,
        door: &dyn Door,
    ) -> std::result::Result<Value, ErrorBody> {
        let op = request.op();
        self.agent_data_inner(request, host, door)
            .map_err(|e| constrain_refusal(op, e.0))
    }
    fn agent_data_inner(
        &mut self,
        request: &Request,
        host: &dyn HostReader,
        door: &dyn Door,
    ) -> Result<Value> {
        if request.op() == Op::Describe {
            return Ok(serde_json::to_value(role::describe::DescribeReply::new(
                REF_KINDS.iter().map(|s| s.to_string()).collect(),
                vec![role::describe::Store::new(
                    HARNESS_LEDGER_NAMESPACE,
                    STORE_SYNC_CLASS,
                )],
                true,
            ))?);
        }
        // Replay and step checks precede dependency calls as well as state changes.
        if let Some(reply) = self
            .store
            .with_conn(|c| Ok(preflight(c, request)))
            .map_err(|e| Failure(unavailable(e.to_string())))??
        {
            return Ok(reply);
        }
        let refs = request.refs().expect("every remaining op carries refs");
        let incoming = if matches!(request.op(), Op::Import | Op::Diverged) && !refs.is_empty() {
            let items = door.read(request.cut_id().expect("cut op"), refs)?;
            validate_items(refs, &items, request.op())?;
            Some(items)
        } else {
            None
        };
        let mut recovered = Vec::new();
        if request.op() == Op::Prepare {
            let coverage = self
                .store
                .with_conn(|c| Ok(source_records(c, refs)))
                .map_err(|e| Failure(unavailable(e.to_string())))??;
            self.store
                .with_conn(|c| Ok(require_idle(c, refs, host)))
                .map_err(|e| Failure(unavailable(e.to_string())))??;
            for local in coverage {
                let history = self
                    .store
                    .with_conn(|c| Ok(abandoned(c, &local)))
                    .map_err(|e| Failure(unavailable(e.to_string())))??;
                // Finish only the immutable payload from the abandoned prepare.
                // A new snapshot must not resume over that payload's partial row.
                for prior in &history {
                    door.admit(&prior.item)?;
                }
                let baseline = history
                    .last()
                    .map(|prior| prior.item.bytes.as_slice())
                    .or(local.baseline.as_deref())
                    .unwrap_or_default();
                door.cover(
                    &local
                        .reference()
                        .expect("registered supported harness")
                        .r#ref,
                    STREAM,
                    baseline,
                )?;
                recovered.extend(history);
            }
        }
        if request.op() == Op::Export {
            for item in self.prepared_agent_items(request.cut_id().expect("cut op"))? {
                door.admit(&item)?;
            }
        }
        let mut failure = None;
        let result = self.store.with_conn_fenced(|tx| {
            match execute(
                tx,
                request,
                host,
                incoming.as_deref().unwrap_or_default(),
                &recovered,
            ) {
                Ok(value) => Ok(value),
                Err(e) => {
                    failure = Some(e);
                    Err(rusqlite::Error::InvalidQuery)
                }
            }
        });
        if let Some(e) = failure {
            return Err(e);
        }
        result.map_err(|e| Failure(unavailable(e.to_string())))
    }
}

struct Local {
    session: SessionId,
    record: SessionRecord,
    native_path: Option<PathBuf>,
    baseline: Option<Vec<u8>>,
    holder: Option<Option<String>>,
}
impl Local {
    fn reference(&self) -> Option<Ref> {
        self.record.reference()
    }
}
fn locals(c: &Connection) -> Result<Vec<Local>> {
    let mut q = c.prepare("SELECT s.session,s.record,s.native_path,s.baseline, EXISTS(SELECT 1 FROM harness_agent_fence f WHERE f.session=s.session), (SELECT holder FROM harness_agent_fence f WHERE f.session=s.session) FROM harness_agent_session s ORDER BY s.session")?;
    let rows = q.query_map([], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, Option<String>>(2)?,
            r.get::<_, Option<Vec<u8>>>(3)?,
            r.get::<_, bool>(4)?,
            r.get::<_, Option<String>>(5)?,
        ))
    })?;
    rows.map(|row| {
        let (session, record, path, baseline, fenced, holder) = row?;
        Ok(Local {
            session: SessionId(session),
            record: serde_json::from_str(&record)?,
            native_path: path.map(PathBuf::from),
            baseline,
            holder: fenced.then_some(holder),
        })
    })
    .collect()
}
fn find(c: &Connection, reference: &Ref) -> Result<Option<Local>> {
    Ok(locals(c)?
        .into_iter()
        .find(|l| l.reference().as_ref() == Some(reference)))
}
fn source_records(c: &Connection, refs: &Refs) -> Result<Vec<Local>> {
    refs.iter()
        .map(|reference| {
            find(c, reference)?
                .filter(|l| !matches!(l.holder, Some(Some(_))))
                .ok_or_else(|| {
                    ErrorBody::with_typed_detail(
                        Detail::UnknownRef(UnknownRefDetail::new(
                            &reference.ref_kind,
                            &reference.r#ref,
                        )),
                        "session record not held here",
                    )
                    .into()
                })
        })
        .collect()
}
fn state(c: &Connection, cut: &CutId) -> Result<(Step, Option<Refs>)> {
    let row: Option<(String, Option<String>)> = c
        .query_row(
            "SELECT step,refs FROM harness_agent_move WHERE cut=?1",
            [cut.as_str()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    match row {
        None => Ok((Step::None, None)),
        Some((step, refs)) => Ok((
            serde_json::from_value(json!(step))?,
            refs.map(|r| serde_json::from_str(&r)).transpose()?,
        )),
    }
}
fn preflight(c: &Connection, request: &Request) -> Result<Option<Value>> {
    let Some(cut) = request.cut_id() else {
        return Ok(None);
    };
    if request.op().changes_state() {
        let cached: Option<(String, String)> = c
            .query_row(
                "SELECT request,reply FROM harness_agent_reply WHERE cut=?1 AND op=?2",
                params![cut.as_str(), request.op().method()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((first, reply)) = cached {
            let first = Request::decode(request.op().method(), &serde_json::from_str(&first)?)?;
            return match role::idempotency::compare(&first, request) {
                role::idempotency::Repeat::Replay => Ok(Some(serde_json::from_str(&reply)?)),
                _ => Err(ErrorBody::new(
                    RefusalCode::IdReused,
                    "cut op already answered a different request",
                )
                .into()),
            };
        }
        let (step, started) = state(c, cut)?;
        match advance(request.op(), step) {
            Ok(_) => {}
            Err(StepRefusal::CutUnknown) => {
                return Err(ErrorBody::new(RefusalCode::CutUnknown, "cut not held here").into())
            }
            Err(StepRefusal::InvalidState { step }) => {
                return Err(ErrorBody::with_typed_detail(
                    Detail::InvalidState(InvalidStateDetail::new(step)),
                    "op out of order",
                )
                .into())
            }
        }
        check_ref_set(
            request.op(),
            step,
            started.as_ref(),
            request.refs().expect("cut op"),
        )
        .map_err(|d| {
            Failure(ErrorBody::with_typed_detail(
                Detail::InvalidState(d),
                "cut ref set changed",
            ))
        })?;
    }
    Ok(None)
}
fn snapshot(c: &Connection, local: &Local, external: ExternalCheck) -> Result<Snapshot> {
    let reference = local.reference().expect("supported record");
    let mut q =
        c.prepare("SELECT receipt FROM harness_delivery WHERE session=?1 ORDER BY rowid")?;
    let mut receipts: Vec<Receipt> = q
        .query_map([&local.session.0], |r| r.get::<_, String>(0))?
        .map(|r| Ok(serde_json::from_str(&r?)?))
        .collect::<Result<_>>()?;
    for r in &mut receipts {
        r.request.session = SessionId(reference.r#ref.clone());
    }
    let mut q =
        c.prepare("SELECT record FROM harness_emulated_steer WHERE session=?1 ORDER BY sequence")?;
    let mut steers: Vec<EmulatedSteer> = q
        .query_map([&local.session.0], |r| r.get::<_, String>(0))?
        .map(|r| Ok(serde_json::from_str(&r?)?))
        .collect::<Result<_>>()?;
    for s in &mut steers {
        s.session = SessionId(reference.r#ref.clone());
    }
    Ok(Snapshot {
        format: FORMAT.into(),
        record: local.record.clone(),
        receipts,
        steers,
        external,
    })
}
fn encode(snapshot: &Snapshot) -> Result<Vec<u8>> {
    let mut bytes = serde_json::to_vec(&serde_json::to_value(snapshot)?)?;
    bytes.push(b'\n');
    Ok(bytes)
}
fn last_snapshot(bytes: &[u8]) -> Result<Snapshot> {
    let row = bytes
        .split(|b| *b == b'\n')
        .rev()
        .find(|b| !b.is_empty())
        .ok_or_else(|| Failure(unavailable("empty snapshot stream")))?;
    Ok(serde_json::from_slice(row)?)
}
fn cut_item(reference: Ref, bytes: Vec<u8>) -> CutItem {
    CutItem {
        session_ref: reference.r#ref.clone(),
        reference,
        stream: STREAM.into(),
        format: FORMAT.into(),
        end_offset: bytes.len() as u64,
        digest: digest(&bytes),
        bytes,
    }
}
fn payloads(c: &Connection, cut: &CutId) -> Result<Vec<CutItem>> {
    let mut q = c.prepare(
        "SELECT ref_kind,ref,payload FROM harness_agent_payload WHERE cut=?1 ORDER BY rowid",
    )?;
    let rows = q.query_map([cut.as_str()], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, Vec<u8>>(2)?,
        ))
    })?;
    rows.map(|r| {
        let (kind, reference, bytes) = r?;
        Ok(cut_item(Ref::new(kind, reference), bytes))
    })
    .collect()
}

struct Abandoned {
    cut: String,
    item: CutItem,
}

fn abandoned(c: &Connection, local: &Local) -> Result<Vec<Abandoned>> {
    let reference = local.reference().expect("source record");
    let mut known = local.baseline.clone().unwrap_or_default();
    let mut history = Vec::new();
    // Cached prepare replies retain the original length and checksum even when
    // a payload row is missing or damaged. Do not derive the expected checksum
    // from the same payload that recovery is about to trust.
    let mut q = c.prepare("SELECT p.cut,p.reply FROM harness_agent_reply p JOIN harness_agent_reply a ON a.cut=p.cut AND a.op=?1 WHERE p.op=?2 ORDER BY p.rowid")?;
    let rows = q.query_map(params![Op::Abort.method(), Op::Prepare.method()], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })?;
    for row in rows {
        let (cut, reply) = row?;
        let reply: Value = serde_json::from_str(&reply)?;
        let expected = reply["items"]
            .as_array()
            .ok_or_else(|| Failure(unavailable("abandoned prepare metadata missing")))?
            .iter()
            .find(|item| item["ref_kind"] == reference.ref_kind && item["ref"] == reference.r#ref);
        let Some(expected) = expected else { continue };
        let end = expected["endOffset"]
            .as_u64()
            .and_then(|end| usize::try_from(end).ok())
            .ok_or_else(|| Failure(unavailable("abandoned prepare length missing")))?;
        let hash = expected["digest"]
            .as_str()
            .ok_or_else(|| Failure(unavailable("abandoned prepare digest missing")))?;
        if known.len() >= end && digest(&known[..end]) == hash {
            continue;
        }
        let bytes: Option<Vec<u8>> = c
            .query_row(
                "SELECT payload FROM harness_agent_payload WHERE cut=?1 AND ref_kind=?2 AND ref=?3",
                params![cut, reference.ref_kind, reference.r#ref],
                |r| r.get(0),
            )
            .optional()?;
        let Some(bytes) = bytes else {
            return Err(unavailable("abandoned export payload missing").into());
        };
        if bytes.len() != end || digest(&bytes) != hash {
            return Err(unavailable("abandoned export payload checksum mismatch").into());
        }
        if !bytes.starts_with(&known) {
            return Err(unavailable("abandoned export conflicts with recorded history").into());
        }
        known.clone_from(&bytes);
        history.push(Abandoned {
            cut,
            item: cut_item(reference.clone(), bytes),
        });
    }
    Ok(history)
}
fn validate_items(refs: &Refs, items: &[CutItem], op: Op) -> Result<()> {
    let received = Refs::new(items.iter().map(|i| i.reference.clone()).collect())
        .map_err(|c| Failure(ErrorBody::new(c, "duplicate cut item")))?;
    if !refs.same_set(&received) {
        return Err(ErrorBody::new(
            RefusalCode::InvalidRequest,
            "cut items do not exactly answer requested refs",
        )
        .into());
    }
    for item in items {
        if item.format != FORMAT {
            return Err(ErrorBody::with_typed_detail(
                Detail::IncompatibleVersion(IncompatibleVersionDetail::new(&item.format, FORMAT)),
                "unsupported snapshot format",
            )
            .into());
        }
        if item.stream != STREAM || item.session_ref != item.reference.r#ref {
            return Err(
                ErrorBody::new(RefusalCode::InvalidRequest, "cut stream identity differs").into(),
            );
        }
        if item.end_offset != item.bytes.len() as u64 || item.digest != digest(&item.bytes) {
            return Err(ErrorBody::new(
                if op == Op::Import {
                    RefusalCode::DigestMismatch
                } else {
                    RefusalCode::Unavailable
                },
                "cut bytes do not match length and checksum",
            )
            .into());
        }
        let parsed = last_snapshot(&item.bytes).map_err(|_| {
            Failure(ErrorBody::with_typed_detail(
                Detail::IncompatibleVersion(IncompatibleVersionDetail::new(&item.format, FORMAT)),
                "unreadable snapshot encoding",
            ))
        })?;
        if parsed.format != FORMAT
            || parsed.record.reference().as_ref() != Some(&item.reference)
            || parsed.external.native_id != parsed.record.native_id
            || parsed
                .receipts
                .iter()
                .any(|r| r.request.session.0 != item.session_ref)
            || parsed
                .steers
                .iter()
                .any(|s| s.session.0 != item.session_ref)
        {
            return Err(ErrorBody::new(
                RefusalCode::InvalidRequest,
                "snapshot does not belong to cut item",
            )
            .into());
        }
    }
    Ok(())
}

fn activity(c: &Connection, local: Option<&Local>, mut view: HostView) -> Result<HostView> {
    if let Some(local) = local {
        let active: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM harness_adapter_checkpoint WHERE session=?1 AND (json_extract(checkpoint,'$.active')=1 OR json_extract(checkpoint,'$.status')='busy')) OR EXISTS(SELECT 1 FROM harness_delivery WHERE session=?1 AND state='handed_to_host')", [&local.session.0], |r| r.get(0))?;
        if active || matches!(local.holder, Some(None)) {
            view.busy = role::busy::BusyState::Busy;
        }
    }
    Ok(view)
}
fn busy_error(reference: &Ref) -> Failure {
    ErrorBody::with_typed_detail(
        Detail::Busy(BusyDetail::new(vec![BusyRef::new(
            &reference.ref_kind,
            &reference.r#ref,
            "native session is in use or its activity cannot be read",
        )
        .with_reason_code(role::busy::reason_codes::TURN_IN_FLIGHT)])),
        "session is busy",
    )
    .into()
}
fn require_idle(c: &Connection, refs: &Refs, host: &dyn HostReader) -> Result<()> {
    for local in source_records(c, refs)? {
        let view = activity(
            c,
            Some(&local),
            host.read(&local.record, local.native_path.as_deref()),
        )?;
        let mut views = view;
        if views.messages.is_none() {
            views.busy = role::busy::BusyState::Unknown;
        }
        if views.busy.counts_as_busy() {
            return Err(busy_error(&local.reference().expect("source record")));
        }
    }
    Ok(())
}
fn fingerprint(c: &Connection, local: Option<&Local>, incoming: &Snapshot) -> Result<String> {
    match local {
        None => Ok(digest(&[])),
        Some(local) => Ok(digest(&encode(&snapshot(
            c,
            local,
            incoming.external.clone(),
        )?)?)),
    }
}
fn at_cut(
    c: &Connection,
    local: Option<&Local>,
    item: &CutItem,
    incoming: &Snapshot,
) -> Result<bool> {
    let Some(local) = local else { return Ok(true) };
    let current = encode(&snapshot(c, local, incoming.external.clone())?)?;
    if current == encode(incoming)? {
        return Ok(true);
    }
    let Some(baseline) = &local.baseline else {
        return Ok(false);
    };
    if !item.bytes.starts_with(baseline) {
        return Ok(false);
    }
    let mut old = last_snapshot(baseline)?;
    old.external = incoming.external.clone();
    Ok(current == encode(&old)?)
}
fn recheck(
    c: &Connection,
    cut: &CutId,
    reference: &Ref,
    local: Option<&Local>,
    item: &CutItem,
    snapshot: &Snapshot,
) -> Result<()> {
    let observed: Option<String> = c
        .query_row(
            "SELECT fingerprint FROM harness_agent_probe WHERE cut=?1 AND ref_kind=?2 AND ref=?3",
            params![cut.as_str(), reference.ref_kind, reference.r#ref],
            |r| r.get(0),
        )
        .optional()?;
    let current = fingerprint(c, local, snapshot)?;
    if observed.as_ref().is_some_and(|old| old != &current) || !at_cut(c, local, item, snapshot)? {
        return Err(ErrorBody::new(
            RefusalCode::LocalAdvanced,
            "local session gained data after divergence was checked",
        )
        .into());
    }
    Ok(())
}
fn execute(
    tx: &Transaction<'_>,
    request: &Request,
    host: &dyn HostReader,
    incoming: &[CutItem],
    recovered: &[Abandoned],
) -> Result<Value> {
    if let Some(reply) = preflight(tx, request)? {
        return Ok(reply);
    }
    let refs = request.refs().expect("describe handled separately");
    let op = request.op();
    let cut = request.cut_id();
    let answer = match request {
        Request::Describe(_) => unreachable!("describe is independent of storage"),
        Request::Busy(_) => {
            let mut entries = Vec::new();
            for local in source_records(tx, refs)? {
                let view = activity(
                    tx,
                    Some(&local),
                    host.read(&local.record, local.native_path.as_deref()),
                )?;
                let mut entry = role::busy::BusyEntry::new(if view.messages.is_none() {
                    role::busy::BusyState::Unknown
                } else {
                    view.busy
                });
                if view.busy.counts_as_busy() {
                    entry = entry
                        .with_reason_code(role::busy::reason_codes::TURN_IN_FLIGHT)
                        .with_reason("native session is in use or unreadable");
                }
                entries.push(entry);
            }
            serde_json::to_value(role::busy::BusyReply::new(entries))?
        }
        Request::Status(r) => json!({"step":state(tx, &r.cut_id)?.0}),
        Request::Prepare(r) => {
            require_idle(tx, refs, host)?;
            for prior in recovered {
                let local = find(tx, &prior.item.reference)?
                    .ok_or_else(|| Failure(unavailable("recovered session disappeared")))?;
                if !prior
                    .item
                    .bytes
                    .starts_with(local.baseline.as_deref().unwrap_or_default())
                {
                    return Err(unavailable("recorded history changed during recovery").into());
                }
                // This is byte history, not activation of the aborted cut. The
                // following snapshot still comes from the current live ledger.
                tx.execute(
                    "UPDATE harness_agent_session SET baseline=?2 WHERE session=?1",
                    params![local.session.0, prior.item.bytes],
                )?;
                tx.execute(
                    "DELETE FROM harness_agent_payload WHERE cut=?1 AND ref_kind=?2 AND ref=?3",
                    params![
                        prior.cut,
                        prior.item.reference.ref_kind,
                        prior.item.reference.r#ref
                    ],
                )?;
            }
            let mut items = Vec::new();
            let mut external = Vec::new();
            for local in source_records(tx, refs)? {
                let reference = local.reference().expect("source record");
                let view = activity(
                    tx,
                    Some(&local),
                    host.read(&local.record, local.native_path.as_deref()),
                )?;
                if view.busy.counts_as_busy() {
                    return Err(busy_error(&reference));
                }
                let check = view
                    .check(&local.record.native_id)
                    .ok_or_else(|| Failure(unavailable("source transcript cannot be read")))?;
                let snapshot = snapshot(tx, &local, check.clone())?;
                let mut bytes = local.baseline.clone().unwrap_or_default();
                bytes.extend(encode(&snapshot)?);
                let item = cut_item(reference.clone(), bytes);
                tx.execute(
                    "INSERT INTO harness_agent_fence(session,cut) VALUES (?1,?2)",
                    params![local.session.0, r.cut_id.as_str()],
                )?;
                tx.execute(
                    "INSERT INTO harness_agent_payload VALUES (?1,?2,?3,?4)",
                    params![
                        r.cut_id.as_str(),
                        reference.ref_kind,
                        reference.r#ref,
                        item.bytes
                    ],
                )?;
                items.push(role::prepare::PreparedItem::new(
                    &reference.ref_kind,
                    &reference.r#ref,
                    &item.session_ref,
                    STREAM,
                    item.end_offset,
                    &item.digest,
                    FORMAT,
                    true,
                ));
                external.push(role::prepare::ExternalItem::new(
                    &reference.ref_kind,
                    &reference.r#ref,
                    local.record.note(),
                    serde_json::to_value(check)?,
                ));
            }
            serde_json::to_value(role::prepare::PrepareReply::new(items, external))?
        }
        Request::Export(r) => {
            source_records(tx, refs)?;
            let items = payloads(tx, &r.cut_id)?;
            for item in &items {
                let local = find(tx, &item.reference)?
                    .ok_or_else(|| Failure(unavailable("prepared session disappeared")))?;
                tx.execute(
                    "UPDATE harness_agent_session SET baseline=?2 WHERE session=?1",
                    params![local.session.0, item.bytes],
                )?;
            }
            json!({"items":items.iter().map(|i| json!({"sessionRef":i.session_ref,"endOffset":i.end_offset})).collect::<Vec<_>>()})
        }
        Request::Diverged(r) => {
            let mut entries = Vec::new();
            for reference in refs {
                let item = incoming
                    .iter()
                    .find(|i| &i.reference == reference)
                    .expect("validated exact items");
                let snapshot = last_snapshot(&item.bytes)?;
                let local = find(tx, reference)?;
                let view = host.read(
                    &snapshot.record,
                    local.as_ref().and_then(|l| l.native_path.as_deref()),
                );
                let external = external_state(&view, &snapshot.external);
                let state = if view.busy == role::busy::BusyState::Unknown {
                    role::diverged::DivergedState::Unknown
                } else if external == ExternalState::Ahead
                    || !at_cut(tx, local.as_ref(), item, &snapshot)?
                {
                    role::diverged::DivergedState::Advanced
                } else if local.is_some()
                    && matches!(external, ExternalState::Missing | ExternalState::Behind)
                {
                    return Err(ErrorBody::with_typed_detail(
                        Detail::ExternalNotPresent(ExternalNotPresentDetail::new(
                            snapshot.record.note(),
                        )),
                        "native transcript has not arrived at the cut",
                    )
                    .into());
                } else {
                    role::diverged::DivergedState::AtCut
                };
                if state == role::diverged::DivergedState::AtCut {
                    tx.execute("INSERT INTO harness_agent_probe VALUES (?1,?2,?3,?4) ON CONFLICT(cut,ref_kind,ref) DO UPDATE SET fingerprint=excluded.fingerprint", params![r.cut_id.as_str(), reference.ref_kind, reference.r#ref, fingerprint(tx, local.as_ref(), &snapshot)?])?;
                }
                entries.push(role::diverged::DivergedEntry::new(state));
            }
            serde_json::to_value(role::diverged::DivergedReply::new(entries))?
        }
        Request::Import(r) => {
            for item in incoming {
                let snapshot = last_snapshot(&item.bytes)?;
                let local = find(tx, &item.reference)?;
                let view = activity(
                    tx,
                    local.as_ref(),
                    host.read(
                        &snapshot.record,
                        local.as_ref().and_then(|l| l.native_path.as_deref()),
                    ),
                )?;
                if view.busy.counts_as_busy() {
                    return Err(busy_error(&item.reference));
                }
                recheck(
                    tx,
                    &r.cut_id,
                    &item.reference,
                    local.as_ref(),
                    item,
                    &snapshot,
                )?;
                if external_state(&view, &snapshot.external) == ExternalState::Ahead {
                    return Err(ErrorBody::new(
                        RefusalCode::LocalAdvanced,
                        "native transcript is ahead of the cut",
                    )
                    .into());
                }
                tx.execute(
                    "INSERT INTO harness_agent_payload VALUES (?1,?2,?3,?4)",
                    params![
                        r.cut_id.as_str(),
                        item.reference.ref_kind,
                        item.reference.r#ref,
                        item.bytes
                    ],
                )?;
            }
            json!({"items":incoming.iter().map(|i| json!({"sessionRef":i.session_ref,"endOffset":i.end_offset,"digest":i.digest})).collect::<Vec<_>>()})
        }
        Request::Activate(r) => {
            let items = payloads(tx, &r.cut_id)?;
            validate_items(refs, &items, Op::Import)?;
            // Guards and every row replacement share one immediate, lease-fenced transaction.
            // A native copy is never assumed to match merely because import succeeded.
            for item in &items {
                let snapshot = last_snapshot(&item.bytes)?;
                let local = find(tx, &item.reference)?;
                let view = activity(
                    tx,
                    local.as_ref(),
                    host.read(
                        &snapshot.record,
                        local.as_ref().and_then(|l| l.native_path.as_deref()),
                    ),
                )?;
                if view.busy.counts_as_busy() {
                    return Err(busy_error(&item.reference));
                }
                recheck(
                    tx,
                    &r.cut_id,
                    &item.reference,
                    local.as_ref(),
                    item,
                    &snapshot,
                )?;
                let external = external_state(&view, &snapshot.external);
                if external == ExternalState::Ahead {
                    return Err(ErrorBody::new(
                        RefusalCode::LocalAdvanced,
                        "native transcript is ahead of the cut",
                    )
                    .into());
                }
                if external != ExternalState::Equal {
                    return Err(ErrorBody::with_typed_detail(
                        Detail::ExternalNotPresent(ExternalNotPresentDetail::new(
                            snapshot.record.note(),
                        )),
                        "native transcript does not match the cut",
                    )
                    .into());
                }
            }
            tx.execute("UPDATE harness_agent_swap SET active=1", [])?;
            for item in &items {
                let snapshot = last_snapshot(&item.bytes)?;
                let local = find(tx, &item.reference)?;
                let session = local
                    .as_ref()
                    .map(|l| l.session.clone())
                    .unwrap_or_else(|| SessionId(item.session_ref.clone()));
                tx.execute(
                    "DELETE FROM harness_emulated_steer WHERE session=?1",
                    [&session.0],
                )?;
                tx.execute(
                    "DELETE FROM harness_delivery WHERE session=?1",
                    [&session.0],
                )?;
                for mut receipt in snapshot.receipts {
                    receipt.request.session = session.clone();
                    let (namespace, caller) = crate::ledger::caller_key(&receipt.request)?;
                    let state = serde_json::to_value(&receipt.state)?;
                    tx.execute(
                        "INSERT INTO harness_delivery VALUES (?1,?2,?3,?4,?5,?6)",
                        params![
                            receipt.request.delivery_id.0,
                            session.0,
                            state["state"].as_str(),
                            serde_json::to_string(&receipt)?,
                            namespace,
                            caller
                        ],
                    )?;
                }
                for mut steer in snapshot.steers {
                    steer.session = session.clone();
                    let sequence = i64::try_from(steer.anchor.host_sequence)
                        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
                    tx.execute("INSERT INTO harness_emulated_steer(delivery_id,session,host_sequence,record) VALUES (?1,?2,?3,?4)", params![steer.delivery_id.0, session.0, sequence, serde_json::to_string(&steer)?])?;
                }
                tx.execute("INSERT INTO harness_agent_session(session,record,baseline) VALUES (?1,?2,?3) ON CONFLICT(session) DO UPDATE SET record=excluded.record,baseline=excluded.baseline", params![session.0, serde_json::to_string(&snapshot.record)?, item.bytes])?;
                crate::high_water::mark_moved(tx, &session.0)?;
                crate::high_water::mark_moved_reference(tx, &item.session_ref)?;
                tx.execute(
                    "DELETE FROM harness_agent_fence WHERE session=?1",
                    [&session.0],
                )?;
            }
            tx.execute("UPDATE harness_agent_swap SET active=0", [])?;
            tx.execute(
                "DELETE FROM harness_agent_payload WHERE cut=?1",
                [r.cut_id.as_str()],
            )?;
            json!({})
        }
        Request::Abort(r) => {
            let retain_history = state(tx, &r.cut_id)?.0 == Step::Prepared;
            tx.execute(
                "DELETE FROM harness_agent_fence WHERE cut=?1 AND holder IS NULL",
                [r.cut_id.as_str()],
            )?;
            // A failed export may have durably appended part of this payload.
            // Retain its immutable bytes so a later prepare can finish the row;
            // abort itself remains local and immediately removes the fence.
            if !retain_history {
                tx.execute(
                    "DELETE FROM harness_agent_payload WHERE cut=?1",
                    [r.cut_id.as_str()],
                )?;
            }
            json!({})
        }
        Request::Release(r) => {
            for local in source_records(tx, refs)? {
                let changed = tx.execute(
                    "UPDATE harness_agent_fence SET holder=?2 WHERE session=?1 AND cut=?3",
                    params![local.session.0, r.holder, r.cut_id.as_str()],
                )?;
                if changed != 1 {
                    return Err(unavailable("source freeze is missing").into());
                }
            }
            json!({"enforced":true})
        }
    };
    let answer = validate_reply(op, answer)?;
    if op.changes_state() {
        let cut = cut.expect("mutating op");
        let (step, started) = state(tx, cut)?;
        let next = advance(op, step).expect("preflight accepted transition");
        let refs_json = if matches!(op, Op::Prepare | Op::Import) {
            Some(serde_json::to_string(refs)?)
        } else {
            started.map(|r| serde_json::to_string(&r)).transpose()?
        };
        tx.execute("INSERT INTO harness_agent_move VALUES (?1,?2,?3) ON CONFLICT(cut) DO UPDATE SET step=excluded.step,refs=excluded.refs", params![cut.as_str(), next.as_str(), refs_json])?;
        tx.execute(
            "INSERT INTO harness_agent_reply VALUES (?1,?2,?3,?4)",
            params![
                cut.as_str(),
                op.method(),
                serde_json::to_string(&request.params())?,
                serde_json::to_string(&answer)?
            ],
        )?;
    }
    Ok(answer)
}

#[cfg(test)]
mod tests;

/// Validate the participant's encoded replies through the same strict types the driver uses.
pub fn validate_reply(op: Op, value: Value) -> std::result::Result<Value, ErrorBody> {
    fn typed<T: serde::de::DeserializeOwned + Serialize>(
        v: Value,
    ) -> std::result::Result<Value, ErrorBody> {
        serde_json::from_value::<T>(v)
            .and_then(serde_json::to_value)
            .map_err(|e| ErrorBody::new(RefusalCode::InvalidRequest, e.to_string()))
    }
    match op {
        Op::Describe => typed::<role::describe::DescribeReply>(value),
        Op::Busy => typed::<role::busy::BusyReply>(value),
        Op::Status => typed::<role::status::StatusReply>(value),
        Op::Prepare => typed::<role::prepare::PrepareReply>(value),
        Op::Export => typed::<role::export::ExportReply>(value),
        Op::Diverged => typed::<role::diverged::DivergedReply>(value),
        Op::Import => typed::<role::import::ImportReply>(value),
        Op::Activate | Op::Abort => typed::<role::EmptyReply>(value),
        Op::Release => typed::<role::release::ReleaseReply>(value),
    }
}
