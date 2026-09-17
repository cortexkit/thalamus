//! Bounded process-local admission for D5 work. These gates do not establish remote
//! fence authority, infer incarnation, or retire durable custody.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Notify, Semaphore};

/// Clause 31 bounds admission waiting independently of request preparation.
pub const SCOPE_WAIT: Duration = Duration::from_secs(120);
const PREPARATION_WAIT: Duration = Duration::from_secs(120);

/// One clause-34 budget, created at eligible summary handling before capture.
/// Queue admission retains its own maximum, but waiting there also consumes this
/// request's remaining preparation time; dequeuing never starts a second budget.
/// Expiry cancels only the local wait, not MC work or durable custody.
#[derive(Clone, Copy, Debug)]
pub struct PreparationDeadline(tokio::time::Instant);
impl PreparationDeadline {
    pub fn start() -> Self {
        Self(tokio::time::Instant::now() + PREPARATION_WAIT)
    }
    pub async fn wait<T>(
        &self,
        future: impl std::future::Future<Output = T>,
    ) -> Result<T, crate::d5_protocol::D5ClientError> {
        if tokio::time::Instant::now() >= self.0 {
            return Err(crate::d5_protocol::D5ClientError::Timeout);
        }
        let result = tokio::time::timeout_at(self.0, future)
            .await
            .map_err(|_| crate::d5_protocol::D5ClientError::Timeout)?;
        if tokio::time::Instant::now() >= self.0 {
            return Err(crate::d5_protocol::D5ClientError::Timeout);
        }
        Ok(result)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionError {
    Saturated,
    Expired,
}

/// One active request and at most one pending request for an exact scope.
///
/// The runtime must retain the same gate while any request holds or awaits it.
/// Releasing an active slot reserves it for the pending request before notification,
/// so an arriving request cannot steal a wakeup or barge ahead of it.
#[derive(Debug, Default)]
pub struct ScopeAdmissionGate {
    inner: Arc<ScopeState>,
}

const IDLE: u8 = 0;
const ACTIVE: u8 = 1;
const QUEUED: u8 = 2;
const HANDOFF: u8 = 3;

#[derive(Debug, Default)]
struct ScopeState {
    state: AtomicU8,
    ready: Notify,
}

#[derive(Debug)]
#[must_use]
pub struct ScopePermit {
    inner: Arc<ScopeState>,
}

impl Drop for ScopePermit {
    fn drop(&mut self) {
        loop {
            let state = self.inner.state.load(Ordering::Acquire);
            let next = if state == QUEUED { HANDOFF } else { IDLE };
            if self
                .inner
                .state
                .compare_exchange(state, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                if next == HANDOFF {
                    self.inner.ready.notify_one();
                }
                return;
            }
        }
    }
}

struct PendingPermit {
    inner: Arc<ScopeState>,
    armed: bool,
}

impl Drop for PendingPermit {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        loop {
            let state = self.inner.state.load(Ordering::Acquire);
            let next = if state == QUEUED { ACTIVE } else { IDLE };
            if self
                .inner
                .state
                .compare_exchange(state, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return;
            }
        }
    }
}

impl ScopeAdmissionGate {
    pub async fn acquire(&self) -> Result<ScopePermit, AdmissionError> {
        self.acquire_with_wait(SCOPE_WAIT).await
    }

    async fn acquire_with_wait(&self, wait: Duration) -> Result<ScopePermit, AdmissionError> {
        loop {
            match self.inner.state.compare_exchange(
                IDLE,
                ACTIVE,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Ok(ScopePermit {
                        inner: Arc::clone(&self.inner),
                    })
                }
                Err(ACTIVE) => {
                    if self
                        .inner
                        .state
                        .compare_exchange(ACTIVE, QUEUED, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        break;
                    }
                }
                Err(_) => return Err(AdmissionError::Saturated),
            }
        }
        // This guard exists before the first suspension, including when the active
        // request releases between queue registration and notification polling.
        let mut pending = PendingPermit {
            inner: Arc::clone(&self.inner),
            armed: true,
        };
        tokio::time::timeout(wait, async {
            loop {
                let notified = self.inner.ready.notified();
                if self
                    .inner
                    .state
                    .compare_exchange(HANDOFF, ACTIVE, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    pending.armed = false;
                    return ScopePermit {
                        inner: Arc::clone(&self.inner),
                    };
                }
                notified.await;
            }
        })
        .await
        .map_err(|_| AdmissionError::Expired)
    }
}

/// A separate token pool for queued plus running durable jobs. A connection
/// permit must never be used here: an occupied connection may submit several
/// successive jobs whose callers time out while SQLite work still runs.
#[derive(Debug, Clone)]
pub struct DurableJobGate {
    slots: Arc<Semaphore>,
}

impl DurableJobGate {
    pub fn new(resolved_connection_limit: NonZeroUsize) -> Self {
        Self {
            slots: Arc::new(Semaphore::new(resolved_connection_limit.get())),
        }
    }

    /// Reserve a distinct job slot before constructing its owned input. Rejection
    /// needs no request clone or staging buffer; dropping an unused reservation
    /// returns its capacity without ever submitting work.
    pub fn try_reserve(&self) -> Result<DurableJobReservation, AdmissionError> {
        let token = Arc::clone(&self.slots)
            .try_acquire_owned()
            .map_err(|_| AdmissionError::Saturated)?;
        Ok(DurableJobReservation { token })
    }

    /// Nonblocking admission happens before spawn. The closure, not the awaiting
    /// caller, owns the token until the job returns or unwinds. Dropping a Tokio
    /// join handle detaches a running blocking job rather than releasing its slot.
    pub fn submit<T, F>(&self, job: F) -> Result<tokio::task::JoinHandle<T>, AdmissionError>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        Ok(self.try_reserve()?.submit(job))
    }
}

/// One unsubmitted durable job, never shared across child submissions.
#[must_use]
pub struct DurableJobReservation {
    token: tokio::sync::OwnedSemaphorePermit,
}

impl DurableJobReservation {
    pub fn submit<T, F>(self, job: F) -> tokio::task::JoinHandle<T>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        tokio::task::spawn_blocking(move || {
            let _token = self.token;
            job()
        })
    }
}

/// Captured summary input with only the recognized instruction removed. Raw
/// message/block values are retained; opaque numbers and payloads are not rebuilt
/// through serde_json::Value. This path is never needed for an ordinary turn.
pub struct CompactionSource {
    pub body: Vec<u8>,
    pub messages: Vec<Box<serde_json::value::RawValue>>,
}

pub fn capture_compaction_source(body: &[u8]) -> Result<CompactionSource, String> {
    use serde_json::value::RawValue;
    #[derive(serde::Deserialize)]
    struct Envelope<'a> {
        #[serde(borrow)]
        messages: Vec<&'a RawValue>,
    }
    #[derive(serde::Deserialize)]
    struct Message<'a> {
        role: String,
        #[serde(borrow)]
        content: &'a RawValue,
    }
    #[derive(serde::Deserialize)]
    struct TextBlock<'a> {
        #[serde(rename = "type")]
        kind: Option<String>,
        #[serde(borrow)]
        text: Option<&'a RawValue>,
    }
    fn recognized(text: &str) -> bool {
        crate::compaction::is_compaction_request(&serde_json::json!({
            "messages": [{ "role": "user", "content": text }]
        }))
    }
    let envelope: Envelope<'_> = serde_json::from_slice(body).map_err(|error| error.to_string())?;
    let decoded: Vec<Message<'_>> = envelope
        .messages
        .iter()
        .map(|raw| serde_json::from_str(raw.get()).map_err(|error| error.to_string()))
        .collect::<Result<_, _>>()?;
    let authored = decoded
        .iter()
        .rposition(|message| message.role != "system")
        .ok_or("no authored compaction request")?;
    if decoded[authored].role != "user" {
        return Err("newest authored message is not a user compaction request".to_owned());
    }
    let content = decoded[authored].content;
    let replacement = if content.get().starts_with('"') {
        let text: String =
            serde_json::from_str(content.get()).map_err(|error| error.to_string())?;
        if !recognized(&text) {
            return Err("scalar is not a compaction instruction".to_owned());
        }
        None
    } else {
        let parts: Vec<&RawValue> =
            serde_json::from_str(content.get()).map_err(|error| error.to_string())?;
        let mut retained = Vec::with_capacity(parts.len());
        for part in &parts {
            let is_instruction = serde_json::from_str::<TextBlock<'_>>(part.get())
                .ok()
                .filter(|block| block.kind.as_deref() == Some("text"))
                .and_then(|block| block.text)
                .and_then(|raw| serde_json::from_str::<String>(raw.get()).ok())
                .is_some_and(|text| recognized(&text));
            if !is_instruction {
                retained.push(*part);
            }
        }
        if retained.len() == parts.len() {
            return Err("no recognized compaction addition".to_owned());
        }
        if retained.is_empty() {
            None
        } else {
            let array = serde_json::to_vec(&retained).map_err(|error| error.to_string())?;
            let message = envelope.messages[authored].get().as_bytes();
            let start = (content.get().as_ptr() as usize)
                .checked_sub(message.as_ptr() as usize)
                .ok_or("content is not borrowed from the captured message")?;
            let end = start
                .checked_add(content.get().len())
                .ok_or("content range overflow")?;
            if message.get(start..end) != Some(content.get().as_bytes()) {
                return Err("content range is outside the captured message".to_owned());
            }
            let mut replacement = Vec::with_capacity(message.len() - (end - start) + array.len());
            replacement.extend_from_slice(&message[..start]);
            replacement.extend_from_slice(&array);
            replacement.extend_from_slice(&message[end..]);
            Some(
                RawValue::from_string(
                    String::from_utf8(replacement).map_err(|error| error.to_string())?,
                )
                .map_err(|error| error.to_string())?,
            )
        }
    };
    let mut messages: Vec<Box<RawValue>> = envelope
        .messages
        .iter()
        .map(|raw| (*raw).to_owned())
        .collect();
    match replacement {
        Some(message) => messages[authored] = message,
        None => {
            messages.remove(authored);
        }
    }
    let stripped =
        crate::replace_messages_array(body, &messages).map_err(|error| error.to_string())?;
    Ok(CompactionSource {
        body: stripped,
        messages,
    })
}

fn allocated_source(
    messages: Vec<crate::d5_protocol::NormalizedMessage>,
    excluded_additions: Vec<crate::d5_protocol::ProvenanceTag>,
    allocation: &crate::mid::d5_store::PositionalAllocation,
) -> Result<crate::d5_protocol::SourceSegment, RuntimeError> {
    use crate::d5_protocol as p;
    let endpoint = |source: p::NormalizedEndpoint| -> Result<p::BlockIdentity, RuntimeError> {
        if !allocation.messages.iter().any(|position| {
            position.source_position == source.position && position.ordinal == source.ordinal
        }) {
            return Err(RuntimeError::Unavailable(
                "normalized tool endpoint has no source allocation",
            ));
        }
        Ok(p::BlockIdentity {
            mid: allocation
                .native_mid(source.position)
                .map_err(RuntimeError::Store)?,
            index: source.index,
            ordinal: source.ordinal,
        })
    };
    let messages = messages
        .into_iter()
        .map(|message| {
            let mid = allocation
                .native_mid(message.position)
                .map_err(RuntimeError::Store)?;
            let blocks = message
                .blocks
                .into_iter()
                .map(|block| {
                    let tool_links = block
                        .tool_links
                        .into_iter()
                        .map(|link| {
                            Ok(p::NativeToolArc {
                                tool_use_id: link.tool_use_id,
                                use_identity: link.use_source.map(&endpoint).transpose()?,
                                result_identity: link.result_source.map(&endpoint).transpose()?,
                            })
                        })
                        .collect::<Result<Vec<_>, RuntimeError>>()?;
                    Ok(p::NativeBlock {
                        index: block.index,
                        kind: block.kind,
                        bytes: block.bytes,
                        provenance: block.provenance,
                        tool_links,
                    })
                })
                .collect::<Result<Vec<_>, RuntimeError>>()?;
            Ok(p::NativeMessage {
                position: message.position,
                ordinal: message.ordinal,
                mid,
                role: message.role,
                blocks,
            })
        })
        .collect::<Result<Vec<_>, RuntimeError>>()?;
    Ok(p::SourceSegment {
        normalization_version: 1,
        messages,
        excluded_additions,
    })
}

fn effective_custody_outcome(
    record: &crate::mid::d5_store::D5AttemptRecord,
    records: &[crate::mid::d5_store::D5AttemptRecord],
) -> Result<crate::mid::d5_store::LocalAttemptOutcome, RuntimeError> {
    let Some(receipt) = &record.sealed_receipt else {
        return Ok(record.outcome.clone());
    };
    let mut winner = record.key.clone();
    winner.attempt_id = receipt.attempt_id.clone();
    records
        .iter()
        .find(|candidate| candidate.key == winner)
        .map(|record| record.outcome.clone())
        .ok_or(RuntimeError::Unavailable(
            "retained receipt has no winning attempt record",
        ))
}

/// Local prerequisite and transport failures are not remote attempt outcomes.
#[derive(Debug)]
pub enum RuntimeError {
    Admission(AdmissionError),
    Client(crate::d5_protocol::D5ClientError),
    Store(crate::mid::d5_store::D5StoreError),
    Job(String),
    Unavailable(&'static str),
    RemoteRefusal(crate::d5_protocol::Refusal),
}

/// Optional production client installation is explicit. Constructing configuration
/// neither opens an MC scope nor supplies a default incarnation.
#[derive(Clone)]
pub struct D5Config {
    pub profile: crate::d5_protocol::ProfileId,
    pub store: Arc<crate::MidStore>,
    pub client: Option<Arc<dyn crate::d5_protocol::D5LineageClient>>,
    pub durable_jobs: DurableJobGate,
}

/// A newly CAS-bound attempt. This non-cloneable value is issued only by the live
/// sampling path; a recovered bound attempt cannot obtain a second dispatch token.
pub struct BoundAttempt {
    record: crate::mid::d5_store::D5AttemptRecord,
    _permit: Arc<ScopePermit>,
}

impl BoundAttempt {
    pub fn record(&self) -> &crate::mid::d5_store::D5AttemptRecord {
        &self.record
    }
}

/// Write-ahead normal envelope awaiting the final local send commitment.
/// Dropping it leaves the pending marker intact, so older evidence stays unusable.
pub struct FinalOrdinary {
    pub envelope: PreparedNormalEnvelope,
    pub checked: crate::d5_carry::CheckedOutbound,
    pub request: hyper::Request<()>,
    pub carry: Option<(
        crate::d5_protocol::CarryProjectionV1,
        crate::d5_carry::ReturnedCarryPass,
    )>,
    pub deadline: PreparationDeadline,
    pub max_body_bytes: usize,
}

pub struct PreparedNormalEnvelope {
    pub(crate) record: crate::d5_protocol::EnvelopeRecordV1,
    boot: Arc<crate::d5_authorization::OwnerBootBinding>,
    generation: u64,
    store: Arc<crate::MidStore>,
    permit: Arc<ScopePermit>,
}

/// Shared owner gates. Registry entries are weak references and are removed
/// when no active or pending request retains that exact owner gate.
#[derive(Debug)]
pub struct ScopeAdmissionRegistry {
    source_uploads: Arc<Semaphore>,
    inner: tokio::sync::Mutex<
        std::collections::HashMap<(String, String), std::sync::Weak<ScopeState>>,
    >,
}

impl Default for ScopeAdmissionRegistry {
    fn default() -> Self {
        Self {
            source_uploads: Arc::new(Semaphore::new(2)),
            inner: tokio::sync::Mutex::new(std::collections::HashMap::new()),
        }
    }
}

impl PreparedNormalEnvelope {
    /// Immutable captured evidence; inspecting it grants no send permission.
    pub fn record(&self) -> &crate::d5_protocol::EnvelopeRecordV1 {
        &self.record
    }
}

pub struct NativePredecessor {
    owner: crate::d5_protocol::ScopeRequest,
    requires_receipt: bool,
    deadline: tokio::time::Instant,
}

pub struct PreparedCompaction {
    opened: OpenedScope,
    record: crate::mid::d5_store::D5AttemptRecord,
    receipt: crate::d5_protocol::ReceiptV1,
}

/// Owned permission retained until the summary body finishes or is dropped.
/// Completion never clears MAY_HAVE_REPLIED, including zero-byte disconnects.
pub struct SummaryPermission {
    pub authority: crate::mid::d5_store::SendAuthority,
    opened: Option<OpenedScope>,
    key: crate::d5_protocol::AttemptKey,
    runtime: Arc<D5Runtime>,
}

impl Drop for SummaryPermission {
    fn drop(&mut self) {
        let Some(opened) = self.opened.take() else {
            return;
        };
        let key = self.key.clone();
        let retry = self.authority.retry_id.clone();
        let db = Arc::clone(&self.runtime.config.store);
        // At saturation, retain the conservative durable MAY/in-flight state.
        // The next scope admission can close the ended local alias; custody stays.
        if let Ok(job) = self.runtime.config.durable_jobs.submit(move || {
            let _opened = opened;
            crate::mid::d5_store::complete_send_retry(&db, &key, &retry)?;
            crate::mid::d5_store::close_alias(&db, &key, &key.attempt_id)
        }) {
            drop(job);
        }
    }
}

pub struct D5Runtime {
    config: D5Config,
    registration: std::sync::OnceLock<Arc<crate::d5_authorization::LeaseBootRegistration>>,
    #[cfg(test)]
    binding_cut: Option<Arc<BindingCut>>,
    #[cfg(test)]
    authorization_cut: Option<(bool, Arc<BindingCut>)>,
    scopes: Arc<ScopeAdmissionRegistry>,
}

/// Authenticated opened facts and the reconciled durable owner state. Holding this
/// value keeps the owner serialized through the caller's subsequent admission work.
pub struct OpenedScope {
    boot: Option<Arc<crate::d5_authorization::OwnerBootBinding>>,
    pub scope: crate::mid::d5_store::AttemptScope,
    pub lineage_id: crate::d5_protocol::LineageId,
    pub resolve_generation: u64,
    pub fence: crate::mid::d5_store::ResponseFence,
    pub attempts: Vec<crate::mid::d5_store::D5AttemptRecord>,
    sampling: Arc<Semaphore>,
    _permit: Arc<ScopePermit>,
}

impl std::fmt::Debug for D5Runtime {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("D5Runtime")
            .field("client_installed", &self.config.client.is_some())
            .finish_non_exhaustive()
    }
}

impl D5Runtime {
    /// Module setup registers the allocator also used by the proxy's ingress path.
    /// A boot identifier carried by a request cannot select or replace that object.
    pub async fn register_allocator(
        &self,
        allocator: Arc<crate::IngressAllocator>,
    ) -> Result<(), RuntimeError> {
        let store = Arc::clone(&self.config.store);
        let registration = self
            .config
            .durable_jobs
            .submit(move || crate::d5_authorization::LeaseBootRegistration::new(&store, allocator))
            .map_err(RuntimeError::Admission)?
            .await
            .map_err(|error| RuntimeError::Job(error.to_string()))?
            .map_err(RuntimeError::Store)?;
        let _ = self.registration.set(Arc::new(registration));
        Ok(())
    }

    pub fn client(&self) -> Option<&Arc<dyn crate::d5_protocol::D5LineageClient>> {
        self.config.client.as_ref()
    }
    pub fn profile(&self) -> &crate::d5_protocol::ProfileId {
        &self.config.profile
    }
    pub fn jobs(&self) -> &DurableJobGate {
        &self.config.durable_jobs
    }

    pub async fn owner_attempts(
        &self,
        scope: crate::d5_protocol::ScopeRequest,
    ) -> Result<Vec<crate::mid::d5_store::D5AttemptRecord>, RuntimeError> {
        let store = Arc::clone(&self.config.store);
        self.config
            .durable_jobs
            .submit(move || {
                crate::mid::d5_store::load_owner_recovery_attempts(
                    &store,
                    &scope.predecessor_key,
                    &scope.agent,
                )
            })
            .map_err(RuntimeError::Admission)?
            .await
            .map_err(|error| RuntimeError::Job(error.to_string()))?
            .map_err(RuntimeError::Store)
    }

    /// Capture the exact ordinary body and persist its pending ingress evidence.
    /// Only final authorization may publish and clear this envelope with custody.
    pub async fn prepare_normal_send(
        &self,
        opened: &OpenedScope,
        stamp: crate::RequestStamp,
        body: bytes::Bytes,
        geometry: crate::d5_protocol::GeometryV1,
        guidance: Option<Vec<u8>>,
        session_id: crate::d5_protocol::SessionId,
    ) -> Result<PreparedNormalEnvelope, crate::d5_carry::D5Failure> {
        use crate::d5_carry::D5Failure;
        use crate::mid::d5_store as store;
        if opened.fence.p_fence != Some(crate::d5_protocol::PFence::None) {
            return Err(D5Failure::Unavailable);
        }
        let reservation = self
            .config
            .durable_jobs
            .try_reserve()
            .map_err(|_| D5Failure::Unavailable)?;
        let db = Arc::clone(&self.config.store);
        let permit = Arc::clone(&opened._permit);
        let scope = opened.scope.clone();
        let generation = opened.fence.generation;
        let boot = opened.boot.clone().ok_or(D5Failure::Unavailable)?;
        let context = crate::d5_instrument::EnvelopeContext {
            session_id,
            predecessor_key: crate::d5_protocol::SessionKey::new(scope.predecessor_key.clone())
                .map_err(|_| D5Failure::Unavailable)?,
            agent: crate::d5_protocol::AgentId::new(scope.agent.clone())
                .map_err(|_| D5Failure::Unavailable)?,
            lineage_id: opened.lineage_id.clone(),
            incarnation: scope.incarnation,
            profile: self.config.profile.clone(),
            geometry,
            stamp,
            guidance,
        };
        reservation
            .submit(move || {
                let _capture_span = crate::d5_instrument::NormalCaptureSpan::enter();
                let observed_at = i64::try_from(context.stamp.request_observed_at_ms)
                    .map_err(|_| D5Failure::Unavailable)?;
                let record = crate::d5_instrument::capture_normal_envelope(&body, context)
                    .map_err(|_| D5Failure::Unavailable)?;
                let fence = store::load_response_fence(&db, &scope)
                    .map_err(|_| D5Failure::Unavailable)?
                    .ok_or(D5Failure::Unavailable)?;
                if fence.generation != generation
                    || fence.p_fence != Some(crate::d5_protocol::PFence::None)
                {
                    return Err(D5Failure::Unavailable);
                }

                store::record_ingress_ownership(
                    &db,
                    &store::IngressOwnership {
                        scope,
                        boot_id: record.gateway_boot_id.to_string(),
                        watermark: boot.ingress_causal_base(),
                        sequence_seen: record.ingress_sequence,
                        ownership_id: record.request_id.to_string(),
                        fence_generation: generation,
                        acquired_at_ms: observed_at,
                    },
                )
                .map_err(|_| D5Failure::Unavailable)?;
                store::envelope_mark_pending(&db, &record, boot.envelope_epoch())
                    .map_err(|_| D5Failure::Unavailable)?;
                Ok(PreparedNormalEnvelope {
                    record,
                    boot,
                    generation,
                    store: db,
                    permit,
                })
            })
            .await
            .map_err(|_| D5Failure::Unavailable)?
    }

    pub async fn custody_requirements(
        &self,
        successor: crate::d5_protocol::SessionKey,
        agent: crate::d5_protocol::AgentId,
    ) -> Result<crate::d5_local_transfer::CustodyRequirements, RuntimeError> {
        let store = Arc::clone(&self.config.store);
        self.config
            .durable_jobs
            .submit(move || {
                crate::d5_local_transfer::load_custody_requirements(&store, &successor, &agent)
            })
            .map_err(RuntimeError::Admission)?
            .await
            .map_err(|error| RuntimeError::Job(error.to_string()))?
            .map_err(RuntimeError::Store)
    }

    pub async fn authorize_ordinary(
        &self,
        input: FinalOrdinary,
    ) -> Result<crate::d5_authorization::AuthorizedOrdinaryRequest, RuntimeError> {
        use crate::d5_authorization::{self as authorization, AuthorizationResult};
        use crate::d5_local_transfer::{self as transfer, CustodyRequirements};
        let deadline = input.deadline;
        #[cfg(test)]
        let authorization_cut = self.authorization_cut.clone();
        deadline
            .wait(async {
                self.config
                    .durable_jobs
                    .submit(move || {
                        let _ordinary_work = crate::d5_instrument::NormalCaptureSpan::enter();
                        let FinalOrdinary {
                            envelope,
                            checked,
                            request,
                            carry,
                            deadline,
                            max_body_bytes,
                        } = input;
                        let _permit = envelope.permit;
                        let requirement = transfer::load_custody_requirements(
                            &envelope.store,
                            &envelope.record.predecessor_key,
                            &envelope.record.agent,
                        )?;
                        let pass = match requirement {
                            CustodyRequirements::None => None,
                            CustodyRequirements::Unavailable { reason } => {
                                return Err(
                                    crate::mid::d5_store::D5StoreError::PreservationUnavailable(
                                        reason,
                                    ),
                                )
                            }
                            CustodyRequirements::CurrentProof { target, .. } => {
                                let (proof, returned) = carry
                                    .ok_or(crate::mid::d5_store::D5StoreError::CarryProofMissing)?;
                                Some(transfer::prevalidate_pass(
                                    &envelope.store,
                                    target,
                                    proof,
                                    returned.messages,
                                    returned.folded_frontier,
                                    checked.bytes(),
                                    max_body_bytes,
                                )?)
                            }
                        };
                        let body = checked.bind(envelope.record)?;
                        let prepared = body.prepare(
                            request,
                            envelope.generation,
                            deadline.0.into_std(),
                            max_body_bytes,
                        )?;
                        #[cfg(test)]
                        if let Some((false, cut)) = &authorization_cut {
                            cut.pause();
                        }
                        let authorized = authorization::authorize_normal_send(
                            &envelope.store,
                            &envelope.boot,
                            prepared,
                            pass,
                        )?;
                        #[cfg(test)]
                        if let Some((true, cut)) = &authorization_cut {
                            cut.pause();
                        }
                        match authorized {
                            AuthorizationResult::Authorized(token) => Ok(*token),
                            AuthorizationResult::AlreadyAuthorized => {
                                Err(crate::mid::d5_store::D5StoreError::NewerUnusable)
                            }
                        }
                    })
                    .map_err(RuntimeError::Admission)?
                    .await
                    .map_err(|error| RuntimeError::Job(error.to_string()))?
                    .map_err(RuntimeError::Store)
            })
            .await
            .map_err(RuntimeError::Client)?
    }

    pub async fn successor_attempts(
        &self,
        successor: crate::d5_protocol::SessionKey,
        agent: crate::d5_protocol::AgentId,
    ) -> Result<Vec<crate::mid::d5_store::D5AttemptRecord>, RuntimeError> {
        let store = Arc::clone(&self.config.store);
        self.config
            .durable_jobs
            .submit(move || {
                crate::mid::d5_store::load_successor_carry_attempts(&store, &successor, &agent)
            })
            .map_err(RuntimeError::Admission)?
            .await
            .map_err(|error| RuntimeError::Job(error.to_string()))?
            .map_err(RuntimeError::Store)
    }

    pub fn new(config: D5Config) -> Self {
        Self {
            config,
            registration: std::sync::OnceLock::new(),
            #[cfg(test)]
            binding_cut: None,
            #[cfg(test)]
            authorization_cut: None,
            scopes: Arc::new(ScopeAdmissionRegistry::default()),
        }
    }

    /// Reattachments must share the process's existing owner gates so an older
    /// in-flight pipeline cannot race a new pipeline for the same predecessor.
    pub fn with_scope_registry(mut self, registry: Arc<ScopeAdmissionRegistry>) -> Self {
        self.scopes = registry;
        self
    }

    async fn durable<T, F>(&self, permit: Arc<ScopePermit>, operation: F) -> Result<T, RuntimeError>
    where
        T: Send + 'static,
        F: FnOnce(&crate::MidStore) -> Result<T, crate::mid::d5_store::D5StoreError>
            + Send
            + 'static,
    {
        let store = Arc::clone(&self.config.store);
        self.config
            .durable_jobs
            .submit(move || {
                let _scope_permit = permit;
                operation(&store)
            })
            .map_err(RuntimeError::Admission)?
            .await
            .map_err(|error| RuntimeError::Job(error.to_string()))?
            .map_err(RuntimeError::Store)
    }

    /// Bind the fixed gateway admission policy only to new attempt writes. Custody
    /// and release transactions do not pass through this quota gate.
    pub async fn persist_attempt(
        &self,
        opened: &OpenedScope,
        attempt: crate::mid::d5_store::D5AttemptRecord,
    ) -> Result<crate::mid::d5_store::D5AttemptRecord, RuntimeError> {
        use crate::mid::d5_store::{self as store, AdmissionLimits, AttemptScope};
        if AttemptScope::from_key(&attempt.key) != opened.scope
            || attempt.lineage_id != opened.lineage_id.as_str()
            || attempt.fence_generation != opened.fence.generation
            || !matches!(
                opened.fence.p_fence,
                Some(crate::d5_protocol::PFence::None | crate::d5_protocol::PFence::Sealed { .. })
            )
        {
            return Err(RuntimeError::Unavailable(
                "attempt does not belong to a current pre-redemption opened scope",
            ));
        }
        self.durable(Arc::clone(&opened._permit), move |db| {
            store::persist_attempt(
                db,
                &attempt,
                AdmissionLimits {
                    attempts: std::num::NonZeroU64::new(256)
                        .expect("fixed positive attempt policy"),
                    bytes: std::num::NonZeroU64::new(4_194_304)
                        .expect("fixed positive byte policy"),
                },
            )
        })
        .await
    }

    /// Follow exact committed native links only. Already bound successors do not
    /// redeem again on ordinary appends; unresolved chains never open an inferred
    /// intermediate MC scope. The original deadline bounds the whole discovery.
    pub async fn native_predecessor(
        &self,
        current: crate::d5_protocol::SessionKey,
        agent: crate::d5_protocol::AgentId,
        native_agent_id: Option<String>,
    ) -> Result<Option<NativePredecessor>, RuntimeError> {
        if native_agent_id.as_deref().unwrap_or("parent") != agent.as_str() {
            return Err(RuntimeError::Unavailable("native agent scope mismatch"));
        }
        let deadline = tokio::time::Instant::now() + SCOPE_WAIT;
        tokio::time::timeout_at(deadline, async {
            if !self
                .successor_attempts(current.clone(), agent.clone())
                .await?
                .is_empty()
            {
                return Ok(None);
            }
            let mut cursor = current;
            let mut visited = std::collections::BTreeSet::new();
            loop {
                if !visited.insert(cursor.clone()) {
                    return Err(RuntimeError::Unavailable(
                        "cyclic native transition history",
                    ));
                }
                let db = Arc::clone(&self.config.store);
                let key = cursor.to_string();
                let native_agent = native_agent_id.clone();
                let link = self
                    .config
                    .durable_jobs
                    .submit(move || db.load_native_transition(&key, native_agent.as_deref()))
                    .map_err(RuntimeError::Admission)?
                    .await
                    .map_err(|error| RuntimeError::Job(error.to_string()))?
                    .map_err(|error| RuntimeError::Job(format!("native transition: {error:?}")))?;
                let Some(link) = link else {
                    return Ok(None);
                };
                let prior = crate::d5_protocol::SessionKey::new(link.prior.conversation_key)
                    .map_err(|_| {
                        RuntimeError::Unavailable("invalid recorded native predecessor")
                    })?;
                let owner = crate::d5_protocol::ScopeRequest {
                    predecessor_key: prior.clone(),
                    agent: agent.clone(),
                };
                let records = self.owner_attempts(owner.clone()).await?;
                let inherited = self
                    .successor_attempts(prior.clone(), agent.clone())
                    .await?;
                if !records.is_empty() || !inherited.is_empty() {
                    return Ok(Some(NativePredecessor {
                        owner,
                        requires_receipt: !inherited.is_empty(),
                        deadline,
                    }));
                }
                cursor = prior;
            }
        })
        .await
        .map_err(|_| RuntimeError::Client(crate::d5_protocol::D5ClientError::Timeout))?
    }

    /// Send the complete actual scan, including negative/no-block observations.
    /// A candidate exists only for one marker bound to locally held receipt facts;
    /// MC alone decides whether to mint or replay an edge.
    pub async fn observe_native(
        &self,
        prior: NativePredecessor,
        current: crate::d5_protocol::SessionKey,
        scan: crate::d5_recognition::ReceiptScan,
        continuation: Option<crate::d5_protocol::BlockIdentity>,
    ) -> Result<bool, RuntimeError> {
        use crate::d5_protocol as p;
        tokio::time::timeout_at(prior.deadline, async {
            let opened = self.open_and_reconcile(prior.owner.clone()).await?;
            if opened.attempts.iter().any(|record| record.redeemed_edge.as_ref().is_some_and(|edge| edge.successor_key == current)) { return Ok(true); }
            if opened.fence.p_fence == Some(p::PFence::None) {
                return if prior.requires_receipt { Err(RuntimeError::Unavailable("nested native transition lacks preserved receipt")) } else { Ok(false) };
            }
            let mut receipts = std::collections::BTreeMap::new();
            for record in &opened.attempts {
                if effective_custody_outcome(record, &opened.attempts)? != crate::mid::d5_store::LocalAttemptOutcome::Released {
                    if let Some(receipt) = &record.sealed_receipt {
                        if !matches!(&opened.fence.p_fence, Some(p::PFence::Sealed { receipt_id }) if *receipt_id != receipt.receipt_id) {
                            receipts.entry(receipt.receipt_id.clone()).or_insert((record, receipt));
                        }
                    }
                }
            }
            if receipts.len() != 1 { return Err(RuntimeError::Unavailable("native transition has no unambiguous retained receipt")); }
            let (record, receipt) = receipts.values().next().copied().ok_or(RuntimeError::Unavailable("native receipt missing"))?;
            let had_no_markers = scan.observed_markers.is_empty();
            let candidate = match scan.observed_markers.as_slice() {
                [p::ObservedMarker::Valid { identity }] if scan.outcome == crate::d5_recognition::ReceiptScanOutcome::SingleMarker && identity.receipt_id == receipt.receipt_id && identity.recognition_token == receipt.recognition_token => {
                    continuation.map(|native_continuation_identity| p::SuccessorCandidate { successor_key: current.clone(), native_continuation_identity, continuation_identity: identity.clone() })
                }
                _ => None,
            };
            let may_have_replied = record.may_have_replied;
            let mut winner_key = record.key.clone(); winner_key.attempt_id = receipt.attempt_id.clone();
            let actual = p::RedeemRequest {
                predecessor_key: prior.owner.predecessor_key, agent: prior.owner.agent, incarnation: opened.scope.incarnation,
                observation: scan.into_observation(may_have_replied, None), candidate,
            };
            let lookup = winner_key.clone();
            let saved = self.durable(Arc::clone(&opened._permit), move |db| crate::d5_local_transfer::load_redeem_request(db, &lookup)).await?;
            let request = if let Some((winner, saved)) = saved {
                winner_key = winner;
                saved
            } else {
                if actual.candidate.is_some() {
                    let key = winner_key.clone(); let request = actual.clone();
                    self.durable(Arc::clone(&opened._permit), move |db| crate::d5_local_transfer::record_redeem_request(db, &key, &request)).await?;
                }
                actual
            };
            let expected = request.candidate.clone();
            let result = self.config.client.as_ref().ok_or(RuntimeError::Unavailable("redeem client absent"))?.redeem(request).await.map_err(RuntimeError::Client)?;
            if let p::RedeemResult::Redeemed { receipt_id, edge, .. } = &result {
                let candidate = expected.ok_or(RuntimeError::Unavailable("MC redeemed without a bound observed candidate"))?;
                if *receipt_id != receipt.receipt_id || edge.successor_key != candidate.successor_key || edge.native_continuation_identity != candidate.native_continuation_identity || edge.continuation_identity != candidate.continuation_identity {
                    return Err(RuntimeError::Unavailable("MC edge contradicts the observed candidate"));
                }
                self.durable(Arc::clone(&opened._permit), move |db| crate::mid::d5_store::record_redeem_result(db, &winner_key, &result)).await?;
                if candidate.successor_key != current {
                    return Err(RuntimeError::Unavailable("recovered original redemption does not authorize a later native cut"));
                }
                return Ok(true);
            }
            if !may_have_replied && had_no_markers && !prior.requires_receipt {
                let released = self.release_unreplied(opened).await?;
                if released.fence.p_fence == Some(p::PFence::None) { return Ok(false); }
            }
            Err(RuntimeError::Unavailable("native successor was not authoritatively redeemed"))
        }).await.map_err(|_| RuntimeError::Client(crate::d5_protocol::D5ClientError::Timeout))?
    }

    /// An ended local reply owner with no durable MAY has cancelled delivery.
    /// Revoke every future send before recording the optional remote cancel hint
    /// and releasing custody; a lost release reply keeps its persisted identity.
    pub async fn release_unreplied(
        &self,
        mut opened: OpenedScope,
    ) -> Result<OpenedScope, RuntimeError> {
        use crate::d5_protocol as p;
        use crate::mid::d5_store as store;
        let Some(p::PFence::Sealed { receipt_id }) = opened.fence.p_fence.clone() else {
            return Ok(opened);
        };
        let record = opened
            .attempts
            .iter()
            .find(|record| {
                !record.may_have_replied
                    && !record.alias_open
                    && record
                        .sealed_receipt
                        .as_ref()
                        .is_some_and(|receipt| receipt.receipt_id == receipt_id)
            })
            .ok_or(RuntimeError::Unavailable(
                "sealed predecessor may have replied or retains a live owner",
            ))?;
        let key = record.key.clone();
        let revoke_key = key.clone();
        let authorization = self
            .durable(Arc::clone(&opened._permit), move |db| {
                store::revoke_to_never_send(db, &revoke_key, &receipt_id)
            })
            .await?;
        let client = self
            .config
            .client
            .as_ref()
            .ok_or(RuntimeError::Unavailable("release client absent"))?;
        let _ = client
            .cancel(p::CancelRequest {
                receipt_id: authorization.proof.receipt_id.clone(),
                incarnation: key.incarnation,
                assertion: p::CancelAssertion::CancelledBeforeDelivery,
            })
            .await;
        let released = client
            .release(p::ReleaseRequest {
                receipt_id: authorization.proof.receipt_id.clone(),
                release_attempt_id: authorization.release_attempt_id,
                incarnation: key.incarnation,
                never_send_proof: authorization.proof,
            })
            .await
            .map_err(RuntimeError::Client)?;
        self.durable(Arc::clone(&opened._permit), move |db| {
            store::record_release_result(db, &key, &released)
        })
        .await?;
        let snapshot = client
            .resolve(p::ResolveRequest {
                predecessor_key: p::SessionKey::new(opened.scope.predecessor_key.clone())
                    .map_err(|_| RuntimeError::Unavailable("invalid release scope"))?,
                agent: p::AgentId::new(opened.scope.agent.clone())
                    .map_err(|_| RuntimeError::Unavailable("invalid release agent"))?,
                incarnation: opened.scope.incarnation,
                attempt_id: None,
                material_fingerprint: None,
                admission_ticket: None,
            })
            .await
            .map_err(RuntimeError::Client)?;
        let scope = opened.scope.clone();
        let (fence, records) = self
            .durable(Arc::clone(&opened._permit), move |db| {
                store::record_restart_fence(db, &scope, &snapshot)?;
                Ok((
                    store::load_response_fence(db, &scope)?.ok_or(store::D5StoreError::Unknown)?,
                    store::load_recovery_attempts(db, &scope)?,
                ))
            })
            .await?;
        opened.fence = fence;
        opened.attempts = records;
        Ok(opened)
    }

    /// Preserve a captured native request using its exact previously committed
    /// normal envelope. Summary tools/system/max_tokens are never budget evidence.
    pub async fn prepare_compaction(
        &self,
        material: crate::transform::D5SourceMaterial,
        stamp: crate::RequestStamp,
        model: crate::d5_protocol::ModelId,
        geometry: crate::d5_protocol::GeometryV1,
        deadline: PreparationDeadline,
    ) -> Result<PreparedCompaction, RuntimeError> {
        deadline
            .wait(self.prepare_compaction_inner(material, stamp, model, geometry, deadline))
            .await
            .map_err(RuntimeError::Client)?
    }

    async fn prepare_compaction_inner(
        &self,
        material: crate::transform::D5SourceMaterial,
        stamp: crate::RequestStamp,
        model: crate::d5_protocol::ModelId,
        geometry: crate::d5_protocol::GeometryV1,
        deadline: PreparationDeadline,
    ) -> Result<PreparedCompaction, RuntimeError> {
        use crate::d5_protocol as p;
        use crate::mid::d5_store as store;
        let opened = self
            .open_and_reconcile(p::ScopeRequest {
                predecessor_key: material.predecessor_key.clone(),
                agent: material.agent.clone(),
            })
            .await?;
        if !matches!(
            opened.fence.p_fence,
            Some(p::PFence::None | p::PFence::Sealed { .. })
        ) {
            return Err(RuntimeError::Unavailable(
                "predecessor is not available for preservation",
            ));
        }
        let envelope_scope = store::EnvelopeScope {
            predecessor_key: material.predecessor_key.clone(),
            agent: material.agent.clone(),
            lineage_id: opened.lineage_id.clone(),
            incarnation: opened.scope.incarnation,
        };
        let envelope = self
            .durable(Arc::clone(&opened._permit), move |db| {
                store::load_latest_envelope(db, &envelope_scope)?
                    .ok_or(store::D5StoreError::Unknown)
            })
            .await?;
        if envelope.model != model
            || envelope.profile != self.config.profile
            || envelope.geometry != geometry
        {
            return Err(RuntimeError::Unavailable(
                "intended normal envelope identity or geometry changed",
            ));
        }
        let excluded = vec![p::ProvenanceTag::RecognizedCompaction {
            addition_kind: "summary_request".to_owned(),
        }];
        let fingerprint =
            crate::d5_normalize::compute_material_fingerprint(1, &excluded, &material.messages);
        let attempt_id = p::AttemptId::new(format!(
            "attempt:{}:{:016x}",
            stamp.boot_id, stamp.request_sequence
        ))
        .map_err(|_| RuntimeError::Unavailable("attempt identity exceeds bounds"))?;
        let key = p::AttemptKey {
            predecessor_key: material.predecessor_key,
            agent: material.agent,
            material_fingerprint: fingerprint,
            attempt_id,
            incarnation: opened.scope.incarnation,
        };
        let scope = opened.scope.clone();
        let stamp_for_job = stamp.clone();
        let generation = opened.fence.generation;
        let boot = opened
            .boot
            .clone()
            .ok_or(RuntimeError::Unavailable("trusted owner boot is absent"))?;
        let ownership = self
            .durable(Arc::clone(&opened._permit), move |db| {
                let ownership = store::IngressOwnership {
                    scope,
                    boot_id: stamp_for_job.boot_id.to_string(),
                    watermark: boot.ingress_causal_base(),
                    sequence_seen: stamp_for_job.request_sequence,
                    ownership_id: format!(
                        "prepare:{}:{:016x}",
                        stamp_for_job.boot_id, stamp_for_job.request_sequence
                    ),
                    fence_generation: generation,
                    acquired_at_ms: i64::try_from(stamp_for_job.request_observed_at_ms)
                        .map_err(|_| store::D5StoreError::Unknown)?,
                };
                store::record_ingress_ownership(db, &ownership)?;
                Ok(ownership)
            })
            .await?;
        let ingress = p::IngressEvidence {
            boot_id: p::BootId::new(ownership.boot_id.clone())
                .map_err(|_| RuntimeError::Unavailable("invalid ingress boot"))?,
            watermark: ownership.watermark,
            sequence_seen: ownership.sequence_seen,
            ownership_id: p::OwnershipId::new(ownership.ownership_id.clone())
                .map_err(|_| RuntimeError::Unavailable("invalid ingress ownership"))?,
        };
        let mut allocation = store::PositionalAllocation {
            allocation_id: format!(
                "allocation:{}:{:016x}",
                stamp.boot_id, stamp.request_sequence
            ),
            messages: material.positions,
            reservation_start: None,
        };
        let mut reused = None;
        for prior in &opened.attempts {
            if prior.key.material_fingerprint == key.material_fingerprint
                && prior.send_state == store::SendState::Open
            {
                if prior.allocation.messages != allocation.messages
                    || reused
                        .as_ref()
                        .is_some_and(|id| id != &prior.allocation.allocation_id)
                {
                    return Err(RuntimeError::Unavailable(
                        "same-F source allocation disagrees with retained group",
                    ));
                }
                reused = Some(prior.allocation.allocation_id.clone());
                allocation = prior.allocation.clone();
            }
        }
        let proposed = store::D5AttemptRecord {
            sealed_receipt: None,
            release_authorization: None,
            key: key.clone(),
            lineage_id: opened.lineage_id.to_string(),
            ingress_ownership_id: ownership.ownership_id,
            allocation,
            admission_ticket: None,
            receipt_id: None,
            outcome: store::LocalAttemptOutcome::Unknown,
            attempt_outcome: None,
            redeemed_edge: None,
            outstanding_carry: None,
            aliases: vec![],
            may_have_replied: false,
            send_state: store::SendState::Open,
            alias_open: true,
            fence_generation: generation,
            created_at_ms: ownership.acquired_at_ms,
            updated_at_ms: ownership.acquired_at_ms,
        };
        let persisted = self.persist_attempt(&opened, proposed).await?;
        let bound = self.sample_and_bind(&opened, key.clone()).await?;
        let ticket = bound
            .record
            .admission_ticket
            .clone()
            .ok_or(RuntimeError::Unavailable("bound ticket is absent"))?;
        let source = allocated_source(material.messages, excluded, &persisted.allocation)?;
        let expected_envelope_id = envelope.envelope_id.clone();
        let expected_request_digest = envelope.request_sha256.clone();
        let expected_geometry = geometry.clone();
        let expected_model = model.clone();
        let budget = p::PrepareBudgetEvidence {
            schema_version: 1,
            geometry,
            intended_normal_projection: p::NormalProjectionIdentities {
                model,
                profile: self.config.profile.clone(),
                tool_surface: envelope.tool_surface.clone(),
                guidance_surface: envelope.guidance_surface.clone(),
                system_surface: envelope.system_surface.clone(),
            },
            envelope: p::EnvelopeSlot::Available {
                record: Box::new(envelope),
            },
        };
        let mut request = p::PrepareRequest {
            predecessor_key: key.predecessor_key.clone(),
            agent: key.agent.clone(),
            material_fingerprint: key.material_fingerprint.clone(),
            source_segment: p::PrepareSource::Inline { segment: source },
            attempt_id: key.attempt_id.clone(),
            incarnation: key.incarnation,
            admission_ticket: ticket.clone(),
            ingress,
            budget,
        };
        let client = self
            .config
            .client
            .as_ref()
            .ok_or(RuntimeError::Unavailable("lineage client is absent"))?;
        if crate::d5_carry::encoded_frame_size("prepare", &request)
            .map_or(true, |size| size > 1_048_576)
        {
            let _upload = Arc::clone(&self.scopes.source_uploads)
                .try_acquire_owned()
                .map_err(|_| RuntimeError::Admission(AdmissionError::Saturated))?;
            let p::PrepareSource::Inline { segment } = &request.source_segment else {
                return Err(RuntimeError::Unavailable("source is not inline"));
            };
            let size = crate::d5_carry::encoded_value_size(segment, 50_331_648)
                .map_err(|_| RuntimeError::Unavailable("source upload exceeds 48 MiB"))?;
            let mut bytes = Vec::with_capacity(size);
            serde_json::to_writer(&mut bytes, segment).map_err(|error| {
                RuntimeError::Client(p::D5ClientError::Protocol(error.to_string()))
            })?;
            if bytes.len() != size {
                return Err(RuntimeError::Unavailable(
                    "source encoding changed during capture",
                ));
            }
            let digest = p::Digest::from_hash(&<sha2::Sha256 as sha2::Digest>::digest(&bytes));
            let begin = p::BeginRequest {
                attempt: key.clone(),
                ticket: ticket.clone(),
                kind: p::UploadKind::SourceSegment,
                total_bytes: bytes.len() as u64,
                total_chunks: bytes.len().div_ceil(1_048_576) as u64,
                digest: digest.clone(),
            };
            crate::d5_carry::frame_fits("begin", &begin)
                .map_err(|_| RuntimeError::Unavailable("source begin frame exceeds bounds"))?;
            let upload_id = match client.begin(begin).await.map_err(RuntimeError::Client)? {
                p::BeginResult::Begun { upload_id } => upload_id,
                p::BeginResult::Refused { refusal } => {
                    return Err(RuntimeError::RemoteRefusal(refusal))
                }
            };
            for (seq, chunk) in bytes.chunks(1_048_576).enumerate() {
                let put = p::PutRequest {
                    upload_id: upload_id.clone(),
                    seq: seq as u64,
                    bytes: chunk.to_vec(),
                };
                crate::d5_carry::frame_fits("put", &put)
                    .map_err(|_| RuntimeError::Unavailable("source chunk frame exceeds bounds"))?;
                match client.put(put).await.map_err(RuntimeError::Client)? {
                    p::PutResult::Stored {
                        seq: accepted,
                        chunk_digest,
                    } if accepted == seq as u64
                        && chunk_digest
                            == p::Digest::from_hash(&<sha2::Sha256 as sha2::Digest>::digest(
                                chunk,
                            )) => {}
                    _ => {
                        return Err(RuntimeError::Unavailable(
                            "source chunk acknowledgement mismatch",
                        ))
                    }
                }
            }
            let upload = match client
                .finish(p::FinishRequest {
                    upload_id: upload_id.clone(),
                    digest: digest.clone(),
                })
                .await
                .map_err(RuntimeError::Client)?
            {
                p::FinishResult::Finished { upload }
                    if upload.upload_id == upload_id
                        && upload.digest == digest
                        && upload.total_bytes == bytes.len() as u64 =>
                {
                    upload
                }
                _ => return Err(RuntimeError::Unavailable("source upload finish mismatch")),
            };
            request.source_segment = p::PrepareSource::Ref { upload };
        }
        crate::d5_carry::frame_fits("prepare", &request)
            .map_err(|_| RuntimeError::Unavailable("prepare frame exceeds bounds"))?;
        let result = deadline
            .wait(client.prepare(request))
            .await
            .map_err(RuntimeError::Client)?
            .map_err(RuntimeError::Client)?;
        let record_key = key.clone();
        let record = self
            .durable(Arc::clone(&opened._permit), move |db| {
                store::record_prepare_result(db, &record_key, &result)
            })
            .await?;
        let receipt = match &record.attempt_outcome {
            Some(p::AttemptOutcome::Sealed { receipt }) => (**receipt).clone(),
            Some(p::AttemptOutcome::Refused { refusal, .. }) => {
                return Err(RuntimeError::RemoteRefusal(refusal.clone()))
            }
            _ => {
                return Err(RuntimeError::Unavailable(
                    "prepare did not return verified SEALED custody",
                ))
            }
        };
        if receipt.budget.envelope_id.as_ref() != Some(&expected_envelope_id)
            || receipt.budget.request_sha256.as_ref() != Some(&expected_request_digest)
            || receipt.budget.geometry_wire != expected_geometry
            || !matches!(&receipt.budget.output_reserve_mc, p::Known::Known { value } if value.model == expected_model)
            || !matches!(&receipt.budget.estimator, p::Known::Known { value } if value.model == expected_model)
            || !matches!(&receipt.budget.policy_reserve, p::Known::Known { value } if value.model == expected_model && value.profile == self.config.profile)
        {
            return Err(RuntimeError::Unavailable(
                "sealed budget does not bind the admitted normal envelope",
            ));
        }
        Ok(PreparedCompaction {
            opened,
            record,
            receipt,
        })
    }

    pub async fn authorize_summary(
        self: &Arc<Self>,
        prepared: PreparedCompaction,
        stamp: &crate::RequestStamp,
    ) -> Result<SummaryPermission, RuntimeError> {
        let retry = crate::d5_protocol::RetryIdentity::new(format!(
            "reply:{}:{:016x}",
            stamp.boot_id, stamp.request_sequence
        ))
        .map_err(|_| RuntimeError::Unavailable("invalid reply retry identity"))?;
        let key = prepared.record.key.clone();
        let ticket = prepared
            .record
            .admission_ticket
            .clone()
            .ok_or(RuntimeError::Unavailable("summary ticket is absent"))?;
        let receipt = prepared.receipt;
        let job_key = key.clone();
        let authority = self
            .durable(Arc::clone(&prepared.opened._permit), move |db| {
                crate::mid::d5_store::acquire_send_authority(
                    db,
                    &job_key,
                    &ticket,
                    &receipt,
                    &job_key.attempt_id,
                    &retry,
                )
            })
            .await?;
        Ok(SummaryPermission {
            authority,
            opened: Some(prepared.opened),
            key,
            runtime: Arc::clone(self),
        })
    }

    /// Sample only after the durable admission row exists, then CAS-bind exactly
    /// that sample before exposing a dispatch token. Lost or unused samples carry
    /// no custody; a cancelled CAS is conservatively recovered as possibly sent.
    pub async fn sample_and_bind(
        &self,
        opened: &OpenedScope,
        key: crate::d5_protocol::AttemptKey,
    ) -> Result<BoundAttempt, RuntimeError> {
        use crate::d5_protocol::{TicketRequest, TicketResult};
        use crate::mid::d5_store::{self as store, AttemptScope};
        if AttemptScope::from_key(&key) != opened.scope {
            return Err(RuntimeError::Unavailable("sampling scope mismatch"));
        }
        // The store deliberately accepts identical CAS replay. Fresh dispatch
        // ownership therefore spans the lookup, stateless sample and binding job,
        // rather than treating a successful idempotent CAS as a new grant.
        let sampling = Arc::new(
            Arc::clone(&opened.sampling)
                .try_acquire_owned()
                .map_err(|_| RuntimeError::Admission(AdmissionError::Saturated))?,
        );
        let lookup_ownership = Arc::clone(&sampling);
        let lookup = key.clone();
        let persisted = self
            .durable(Arc::clone(&opened._permit), move |db| {
                let _sampling = lookup_ownership;
                store::load_attempt_by_key(db, &lookup)?.ok_or(store::D5StoreError::Unknown)
            })
            .await?;
        if persisted.admission_ticket.is_some()
            || persisted.lineage_id != opened.lineage_id.as_str()
        {
            return Err(RuntimeError::Unavailable(
                "bound attempts require original-ticket recovery, not resampling",
            ));
        }
        let client = self
            .config
            .client
            .as_ref()
            .ok_or(RuntimeError::Unavailable("lineage client is not installed"))?;
        let sampled = client
            .ticket(TicketRequest {
                predecessor_key: key.predecessor_key.clone(),
                agent: key.agent.clone(),
                incarnation: key.incarnation,
            })
            .await
            .map_err(RuntimeError::Client)?;
        let ticket = match sampled {
            TicketResult::Issued { ticket } => ticket,
            TicketResult::Refused { refusal } => return Err(RuntimeError::RemoteRefusal(refusal)),
        };
        if ticket.resolve_generation < opened.resolve_generation {
            return Err(RuntimeError::Unavailable(
                "ticket sample predates the reconciled fence",
            ));
        }
        #[cfg(test)]
        let binding_cut = self.binding_cut.clone();
        let record = self
            .durable(Arc::clone(&opened._permit), move |db| {
                // Ownership belongs to the submitted job, including while queued.
                // Dropping its caller cannot admit another sampler before this ends.
                let _sampling = sampling;
                #[cfg(test)]
                if let Some(cut) = binding_cut {
                    cut.pause();
                }
                store::bind_ticket_cas(db, &key, &ticket)?;
                store::load_attempt_by_key(db, &key)?.ok_or(store::D5StoreError::Unknown)
            })
            .await?;
        Ok(BoundAttempt {
            record,
            _permit: Arc::clone(&opened._permit),
        })
    }

    async fn acquire_owner(
        &self,
        request: &crate::d5_protocol::ScopeRequest,
    ) -> Result<Arc<ScopePermit>, RuntimeError> {
        let owner = (
            request.predecessor_key.to_string(),
            request.agent.to_string(),
        );
        let gate = {
            let mut registry = self
                .scopes
                .inner
                .try_lock()
                .map_err(|_| RuntimeError::Admission(AdmissionError::Saturated))?;
            registry.retain(|_, gate| gate.strong_count() != 0);
            if let Some(gate) = registry.get(&owner).and_then(std::sync::Weak::upgrade) {
                ScopeAdmissionGate { inner: gate }
            } else {
                let gate = ScopeAdmissionGate::default();
                registry.insert(owner, Arc::downgrade(&gate.inner));
                gate
            }
        };
        Ok(Arc::new(
            gate.acquire().await.map_err(RuntimeError::Admission)?,
        ))
    }

    /// Outside D5 only: an explicitly absent client cannot authorize preservation.
    /// The final read shares one leased snapshot and submitted-job owner lifetime.
    pub async fn final_no_client_check(
        &self,
        request: crate::d5_protocol::ScopeRequest,
        deadline: PreparationDeadline,
    ) -> Result<Arc<ScopePermit>, RuntimeError> {
        if self.client().is_some() {
            return Err(RuntimeError::Unavailable(
                "installed client cannot use the no-client baseline",
            ));
        }
        deadline
            .wait(async {
                let permit = self.acquire_owner(&request).await?;
                self.durable(Arc::clone(&permit), move |db| {
                    crate::mid::d5_store::require_no_client_custody(
                        db,
                        &request.predecessor_key,
                        &request.agent,
                    )
                })
                .await?;
                Ok(permit)
            })
            .await
            .map_err(RuntimeError::Client)?
    }

    /// Open first, discover across incarnations, and reconcile original bound
    /// tickets before publishing fresh scope facts to the request. No boot sweep
    /// or age-based disposal of unvisited attempts occurs here.
    pub async fn open_and_reconcile(
        &self,
        request: crate::d5_protocol::ScopeRequest,
    ) -> Result<OpenedScope, RuntimeError> {
        use crate::d5_protocol::{ResolveRequest, ResolveResult, ScopeResult};
        use crate::mid::d5_store::{self as store, AttemptScope, LocalAttemptOutcome};
        let client = self
            .config
            .client
            .as_ref()
            .ok_or(RuntimeError::Unavailable("lineage client is not installed"))?;
        let permit = self.acquire_owner(&request).await?;
        let opened = client
            .scope_open(request.clone())
            .await
            .map_err(RuntimeError::Client)?;
        let (incarnation, lineage_id, mut resolve_generation) = match opened {
            ScopeResult::Opened {
                incarnation,
                lineage_id,
                resolve_generation,
                created: _,
            } => (incarnation, lineage_id, resolve_generation),
            ScopeResult::Refused { refusal } => return Err(RuntimeError::RemoteRefusal(refusal)),
        };
        let retained_owner = request.clone();
        let attempts = self
            .durable(Arc::clone(&permit), move |db| {
                store::load_owner_recovery_attempts(
                    db,
                    &retained_owner.predecessor_key,
                    &retained_owner.agent,
                )
            })
            .await?;
        for attempt in &attempts {
            let effective = effective_custody_outcome(attempt, &attempts)?;
            let custody =
                attempt.sealed_receipt.is_some() && effective != LocalAttemptOutcome::Released;
            let uncertain = attempt.outcome == LocalAttemptOutcome::Unknown
                && effective != LocalAttemptOutcome::Released;
            if (custody || uncertain)
                && (attempt.key.incarnation != incarnation
                    || attempt.lineage_id != lineage_id.as_str())
            {
                return Err(RuntimeError::Unavailable(
                    "opened scope conflicts with retained custody or unresolved attempt",
                ));
            }
            if attempt.key.incarnation != incarnation {
                continue;
            }
            if attempt
                .admission_ticket
                .as_ref()
                .is_some_and(|ticket| ticket.resolve_generation > resolve_generation)
            {
                return Err(RuntimeError::Unavailable(
                    "opened resolve generation regressed below retained ticket",
                ));
            }
        }
        let mut replayed_releases = std::collections::BTreeSet::new();
        for attempt in &attempts {
            if attempt.key.incarnation != incarnation {
                continue;
            }
            // Every live reply and submitted durable job retains this owner gate.
            // Reacquiring it proves these earlier local reply owners have ended;
            // closing them says nothing about the outcome of remote preparation.
            if attempt.alias_open {
                let key = attempt.key.clone();
                self.durable(Arc::clone(&permit), move |db| {
                    store::close_alias(db, &key, &key.attempt_id)
                })
                .await?;
            }
            if let Some(authorization) = &attempt.release_authorization {
                if effective_custody_outcome(attempt, &attempts)? != LocalAttemptOutcome::Released
                    && replayed_releases.insert(authorization.proof.receipt_id.clone())
                {
                    let result = client
                        .release(crate::d5_protocol::ReleaseRequest {
                            receipt_id: authorization.proof.receipt_id.clone(),
                            release_attempt_id: authorization.release_attempt_id.clone(),
                            incarnation,
                            never_send_proof: authorization.proof.clone(),
                        })
                        .await
                        .map_err(RuntimeError::Client)?;
                    let key = attempt.key.clone();
                    self.durable(Arc::clone(&permit), move |db| {
                        store::record_release_result(db, &key, &result)
                    })
                    .await?;
                }
                continue;
            }
            if attempt.outcome != LocalAttemptOutcome::Unknown
                || effective_custody_outcome(attempt, &attempts)? == LocalAttemptOutcome::Released
            {
                continue;
            }
            let Some(ticket) = attempt.admission_ticket.clone() else {
                // Persist-before-sample has no remote dispatch to resolve. Its row
                // remains evidence; the owner fence is still read below.
                continue;
            };
            let result = client
                .resolve(ResolveRequest {
                    predecessor_key: attempt.key.predecessor_key.clone(),
                    agent: attempt.key.agent.clone(),
                    incarnation: attempt.key.incarnation,
                    attempt_id: Some(attempt.key.attempt_id.clone()),
                    material_fingerprint: Some(attempt.key.material_fingerprint.clone()),
                    admission_ticket: Some(ticket),
                })
                .await
                .map_err(RuntimeError::Client)?;
            let current_generation = match &result {
                ResolveResult::Resolved {
                    resolve_generation, ..
                } => *resolve_generation,
                ResolveResult::Refused { .. } => {
                    return Err(RuntimeError::Unavailable(
                        "bound attempt resolution is not authoritative",
                    ))
                }
            };
            let key = attempt.key.clone();
            self.durable(Arc::clone(&permit), move |db| {
                store::record_resolve_result(db, &key, &result)
            })
            .await?;
            // Preserve a verified positive result before refusing a contradictory
            // generation; custody writes must not be lost to an admission failure.
            if current_generation < resolve_generation {
                return Err(RuntimeError::Unavailable(
                    "bound resolution generation regressed",
                ));
            }
            resolve_generation = current_generation;
        }
        let scope = AttemptScope {
            predecessor_key: request.predecessor_key.to_string(),
            agent: request.agent.to_string(),
            incarnation,
        };
        let result = client
            .resolve(ResolveRequest {
                predecessor_key: request.predecessor_key,
                agent: request.agent,
                incarnation,
                attempt_id: None,
                material_fingerprint: None,
                admission_ticket: None,
            })
            .await
            .map_err(RuntimeError::Client)?;
        let observed_generation = match &result {
            ResolveResult::Resolved {
                resolve_generation: observed,
                attempt_outcome: None,
                ..
            } if *observed >= resolve_generation => *observed,
            _ => {
                return Err(RuntimeError::Unavailable(
                    "restart fence is not a current authenticated snapshot",
                ))
            }
        };
        let persisted_scope = scope.clone();
        let (fence, attempts) = self
            .durable(Arc::clone(&permit), move |db| {
                store::record_restart_fence(db, &persisted_scope, &result)?;
                let fence = store::load_response_fence(db, &persisted_scope)?
                    .ok_or(store::D5StoreError::Unknown)?;
                let attempts = store::load_recovery_attempts(db, &persisted_scope)?;
                Ok((fence, attempts))
            })
            .await?;
        let boot = if let Some(registration) = self.registration.get().cloned() {
            let owner_scope = scope.clone();
            Some(
                self.durable(Arc::clone(&permit), move |db| {
                    crate::d5_authorization::register_owner_boot(db, owner_scope, &registration)
                        .map(Arc::new)
                })
                .await?,
            )
        } else {
            None
        };
        Ok(OpenedScope {
            boot,
            scope,
            lineage_id,
            resolve_generation: observed_generation,
            fence,
            attempts,
            sampling: Arc::new(Semaphore::new(1)),
            _permit: permit,
        })
    }
}

#[cfg(test)]
struct BindingCut {
    entered: Semaphore,
    release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
}

#[cfg(test)]
impl BindingCut {
    fn pause(&self) {
        self.entered.add_permits(1);
        // Channel closure also releases the worker if its test assertion fails.
        let _ = self.release.lock().unwrap().recv();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::task::Poll;

    async fn assert_pending<F: Future>(future: std::pin::Pin<&mut F>) {
        let mut future = future;
        std::future::poll_fn(|context| {
            assert!(future.as_mut().poll(context).is_pending());
            Poll::Ready(())
        })
        .await;
    }

    #[test]
    fn d5_source_capture_removes_only_instruction_and_keeps_raw_payloads() {
        let body = br#"{ "model":"claude", "messages":[{"role":"assistant","content":[{"type":"tool_use","id":"t","name":"read","input":{"n":1e-5}}]},{ "role":"user", "content":[{"type":"tool_result","tool_use_id":"t","content":[{"type":"image","opaque":1e999}]},{"type":"text","text":"CRITICAL: Respond with TEXT ONLY. Do NOT call any tools. summarize REMINDER: Do NOT call any tools."},{"type":"thinking","thinking":"retained","signature":"original"}], "extra":1.00 },{"role":"system","content":"later reminder"}], "tools":[{"raw":1e-5}] }"#;
        let captured = capture_compaction_source(body).unwrap();
        assert_eq!(captured.messages.len(), 3);
        assert_eq!(
            captured.messages[0].get(),
            r#"{"role":"assistant","content":[{"type":"tool_use","id":"t","name":"read","input":{"n":1e-5}}]}"#
        );
        assert_eq!(
            captured.messages[1].get(),
            r#"{ "role":"user", "content":[{"type":"tool_result","tool_use_id":"t","content":[{"type":"image","opaque":1e999}]},{"type":"thinking","thinking":"retained","signature":"original"}], "extra":1.00 }"#
        );
        assert_eq!(
            captured.messages[2].get(),
            r#"{"role":"system","content":"later reminder"}"#
        );
        assert!(captured
            .body
            .starts_with(br#"{ "model":"claude", "messages":"#));
        assert!(captured.body.ends_with(br#", "tools":[{"raw":1e-5}] }"#));
        let source =
            crate::d5_normalize::SourceMessage::from_raw(1, 7, &captured.messages[1]).unwrap();
        let normalized = crate::d5_normalize::normalize_messages(&[source]).unwrap();
        assert!(normalized[0].blocks[0]
            .bytes
            .windows(5)
            .any(|bytes| bytes == b"1e999"));
    }

    #[test]
    fn d5_source_capture_scalar_instruction_does_not_discard_later_reminder() {
        let captured = capture_compaction_source(br#"{"messages":[{"role":"user","content":"kept"},{"role":"user","content":"CRITICAL: Respond with TEXT ONLY. Do NOT call any tools. summarize REMINDER: Do NOT call any tools."},{"role":"system","content":"later reminder"}]}"#).unwrap();
        assert_eq!(captured.body, br#"{"messages":[{"role":"user","content":"kept"},{"role":"system","content":"later reminder"}]}"#);
        assert_eq!(captured.messages.len(), 2);
        for body in [
            br#"{"messages":[{"role":"user","content":"quoted CRITICAL: Respond with TEXT ONLY. Do NOT call any tools. REMINDER: Do NOT call any tools."}]}"#.as_slice(),
            br#"{"messages":[{"role":"user","content":"CRITICAL: Respond with TEXT ONLY. Do NOT call any tools."}]}"#.as_slice(),
            br#"{"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"t","content":"CRITICAL: Respond with TEXT ONLY. Do NOT call any tools. REMINDER: Do NOT call any tools."}]}]}"#.as_slice(),
        ] { assert!(capture_compaction_source(body).is_err()); }
    }

    #[tokio::test]
    async fn d5_preparation_deadline_is_shared_and_expired_work_is_not_polled() {
        let deadline = PreparationDeadline(tokio::time::Instant::now() + Duration::from_millis(20));
        assert_eq!(deadline.wait(async { 17 }).await.unwrap(), 17);
        tokio::time::sleep_until(deadline.0).await;
        let polled = std::sync::atomic::AtomicBool::new(false);
        let result = deadline
            .wait(async {
                polled.store(true, Ordering::SeqCst);
                23
            })
            .await;
        assert!(matches!(
            result,
            Err(crate::d5_protocol::D5ClientError::Timeout)
        ));
        assert!(!polled.load(Ordering::SeqCst));
        let fresh = PreparationDeadline(tokio::time::Instant::now() + Duration::from_millis(20));
        assert!(matches!(
            fresh.wait(std::future::pending::<()>()).await,
            Err(crate::d5_protocol::D5ClientError::Timeout)
        ));
    }

    #[tokio::test]
    async fn d5_scope_cancelled_waiter_does_not_strand_pending() {
        let gate = ScopeAdmissionGate::default();
        let active = gate.acquire().await.unwrap();
        let mut cancelled = Box::pin(gate.acquire());
        assert_pending(cancelled.as_mut()).await;
        assert_eq!(gate.acquire().await.unwrap_err(), AdmissionError::Saturated);
        drop(cancelled);
        let mut replacement = Box::pin(gate.acquire());
        assert_pending(replacement.as_mut()).await;
        drop(active);
        let replacement = replacement.await.unwrap();
        drop(replacement);
        assert!(gate.acquire().await.is_ok());
    }

    #[tokio::test]
    async fn d5_scope_pending_request_cannot_lose_notification_or_be_barged() {
        let gate = ScopeAdmissionGate::default();
        let active = gate.acquire().await.unwrap();
        let mut pending = Box::pin(gate.acquire());
        assert_pending(pending.as_mut()).await;
        drop(active);
        // The queued future has not been polled again yet. Its slot is already
        // reserved by the handoff state, rather than exposed to this new arrival.
        assert_eq!(gate.acquire().await.unwrap_err(), AdmissionError::Saturated);
        let pending = pending.await.unwrap();
        drop(pending);
        assert!(gate.acquire().await.is_ok());
    }

    #[tokio::test]
    async fn d5_scope_cancelled_handoff_cannot_wedge_next_request() {
        let gate = ScopeAdmissionGate::default();
        let active = gate.acquire().await.unwrap();
        let mut cancelled = Box::pin(gate.acquire());
        assert_pending(cancelled.as_mut()).await;
        drop(active);
        drop(cancelled);
        let active = gate.acquire().await.unwrap();
        let mut next = Box::pin(gate.acquire());
        // A notification left by the abandoned handoff grants no authority.
        assert_pending(next.as_mut()).await;
        drop(active);
        assert!(next.await.is_ok());
    }

    #[tokio::test]
    async fn d5_scope_expired_waiter_returns_pending_capacity() {
        assert_eq!(SCOPE_WAIT, Duration::from_secs(120));
        let gate = ScopeAdmissionGate::default();
        let active = gate.acquire().await.unwrap();
        assert_eq!(
            gate.acquire_with_wait(Duration::ZERO).await.unwrap_err(),
            AdmissionError::Expired
        );
        let mut next = Box::pin(gate.acquire());
        assert_pending(next.as_mut()).await;
        drop(active);
        assert!(next.await.is_ok());
    }

    #[tokio::test]
    async fn d5_durable_job_drop_keeps_token_until_job_finishes() {
        let gate = DurableJobGate::new(NonZeroUsize::new(1).unwrap());
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (finish_tx, finish_rx) = std::sync::mpsc::channel();
        let handle = gate
            .submit(move || {
                started_tx.send(()).unwrap();
                finish_rx.recv().unwrap();
                17
            })
            .unwrap();
        started_rx.await.unwrap();
        drop(handle);
        assert_eq!(gate.submit(|| 23).unwrap_err(), AdmissionError::Saturated);
        finish_tx.send(()).unwrap();
        // Waiting on the pool directly is confined to this test, so production
        // still has no staging queue or admission waiters for durable jobs.
        let available = Arc::clone(&gate.slots).acquire_owned().await.unwrap();
        drop(available);
        assert_eq!(gate.submit(|| 23).unwrap().await.unwrap(), 23);
    }

    #[tokio::test]
    async fn d5_durable_jobs_each_own_a_distinct_token_and_unwind_releases() {
        let gate = DurableJobGate::new(NonZeroUsize::new(2).unwrap());
        let (finish_tx, finish_rx) = std::sync::mpsc::channel();
        let first = gate.submit(move || finish_rx.recv().unwrap()).unwrap();
        let second = gate.submit(|| panic!("deliberate job unwind")).unwrap();
        assert!(second.await.unwrap_err().is_panic());
        assert_eq!(gate.slots.available_permits(), 1);
        let (last_tx, last_rx) = std::sync::mpsc::channel();
        let last = gate.submit(move || last_rx.recv().unwrap()).unwrap();
        assert_eq!(gate.submit(|| ()).unwrap_err(), AdmissionError::Saturated);
        finish_tx.send(()).unwrap();
        last_tx.send(()).unwrap();
        first.await.unwrap();
        last.await.unwrap();
        assert_eq!(gate.slots.available_permits(), 2);
    }
}

#[cfg(test)]
mod runtime_tests {
    use super::*;
    use crate::d5_protocol::*;
    use crate::mid::d5_store::{self as store, *};
    use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
    use std::sync::Mutex;

    struct Peer {
        opened: ScopeResult,
        scope_calls: std::sync::atomic::AtomicUsize,
        resolves: Mutex<Vec<ResolveRequest>>,
        bound_result: Option<ResolveResult>,
        fence: ResolveResult,
        ticket_probe: Mutex<Option<(Arc<crate::MidStore>, AttemptKey)>>,
        ticket_samples: std::sync::atomic::AtomicUsize,
        ticket_pause: Option<Arc<TicketPause>>,
        capacity: Option<(bytes::Bytes, CapacityEstimateV1)>,
    }

    struct TicketPause {
        entered: Semaphore,
        release: Semaphore,
    }

    impl TicketPause {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                entered: Semaphore::new(0),
                release: Semaphore::new(0),
            })
        }
    }

    #[async_trait::async_trait]
    impl D5LineageClient for Peer {
        async fn capacity_begin(
            &self,
            _: CapacityBeginRequest,
        ) -> Result<BeginResult, D5ClientError> {
            panic!("scope recovery must not begin a capacity upload")
        }
        async fn capacity_put(&self, _: PutRequest) -> Result<PutResult, D5ClientError> {
            panic!("scope recovery must not upload capacity bytes")
        }
        async fn capacity_finish(&self, _: FinishRequest) -> Result<FinishResult, D5ClientError> {
            panic!("scope recovery must not finish a capacity upload")
        }
        async fn capacity_check(
            &self,
            request: CapacityCheckRequest,
        ) -> Result<CapacityResult, D5ClientError> {
            let (body, estimate) = self
                .capacity
                .as_ref()
                .expect("scope recovery must not check capacity");
            let CapacityBody::Inline { bytes } = request.body else {
                panic!("small worker fixture is inline")
            };
            assert_eq!(&bytes, body);
            assert_eq!(request.model, estimate.model);
            assert_eq!(request.geometry, estimate.geometry_wire);
            Ok(CapacityResult::Checked {
                estimate: estimate.clone(),
            })
        }
        async fn scope_open(&self, request: ScopeRequest) -> Result<ScopeResult, D5ClientError> {
            assert_eq!(request, owner());
            self.scope_calls.fetch_add(1, Ordering::Relaxed);
            Ok(self.opened.clone())
        }
        async fn resolve(&self, request: ResolveRequest) -> Result<ResolveResult, D5ClientError> {
            self.resolves.lock().unwrap().push(request.clone());
            if request.attempt_id.is_some() {
                self.bound_result.clone().ok_or(D5ClientError::Timeout)
            } else {
                Ok(self.fence.clone())
            }
        }
        async fn ticket(&self, request: TicketRequest) -> Result<TicketResult, D5ClientError> {
            let (db, key) = self
                .ticket_probe
                .lock()
                .unwrap()
                .clone()
                .expect("recovery must not sample tickets");
            let persisted = store::load_attempt_by_key(&db, &key)
                .unwrap()
                .expect("attempt must exist before sampling");
            assert!(persisted.admission_ticket.is_none());
            assert_eq!(request.predecessor_key, owner().predecessor_key);
            assert_eq!(request.agent, owner().agent);
            assert_eq!(request.incarnation, 1);
            self.ticket_samples.fetch_add(1, Ordering::Relaxed);
            if let Some(pause) = &self.ticket_pause {
                pause.entered.add_permits(1);
                pause.release.acquire().await.unwrap().forget();
            }
            Ok(serde_json::from_str(r#"{"kind":"ISSUED","ticket":{"resolve_generation":0,"incarnation":1,"P":"session-fresh-0001","agent":"agent-main"}}"#).unwrap())
        }
        async fn prepare(&self, _: PrepareRequest) -> Result<PrepareResult, D5ClientError> {
            panic!("recovery must not prepare")
        }
        async fn redeem(&self, _: RedeemRequest) -> Result<RedeemResult, D5ClientError> {
            panic!("scope discovery must not redeem")
        }
        async fn release(&self, _: ReleaseRequest) -> Result<ReleaseResult, D5ClientError> {
            panic!("scope discovery must not release")
        }
        async fn cancel(&self, _: CancelRequest) -> Result<CancelResult, D5ClientError> {
            panic!("scope discovery must not cancel")
        }
        async fn begin(&self, _: BeginRequest) -> Result<BeginResult, D5ClientError> {
            panic!("recovery must not upload")
        }
        async fn put(&self, _: PutRequest) -> Result<PutResult, D5ClientError> {
            panic!("recovery must not upload")
        }
        async fn finish(&self, _: FinishRequest) -> Result<FinishResult, D5ClientError> {
            panic!("recovery must not upload")
        }
    }

    fn owner() -> ScopeRequest {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../docs/contracts/d5-preservation/9959204b6/scope-open-wire-v1.json"
        ))
        .unwrap();
        let wire = fixture["exact"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["id"] == "E01")
            .unwrap()["wire"]
            .as_str()
            .unwrap();
        match serde_json::from_str(wire).unwrap() {
            crate::d5_protocol::LineageRequest::ScopeOpen { request } => request,
            _ => panic!("independent fixture must supply scope.open"),
        }
    }

    fn peer(created: bool) -> Peer {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../docs/contracts/d5-preservation/9959204b6/scope-open-wire-v1.json"
        ))
        .unwrap();
        let id = if created { "E02" } else { "E03" };
        let wire = fixture["exact"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["id"] == id)
            .unwrap()["wire"]
            .as_str()
            .unwrap();
        let LineageResponse::ScopeOpen { result: opened } = serde_json::from_str(wire).unwrap()
        else {
            panic!("scope fixture")
        };
        Peer {
            opened,
            scope_calls: std::sync::atomic::AtomicUsize::new(0),
            resolves: Mutex::new(Vec::new()),
            bound_result: None,
            ticket_probe: Mutex::new(None),
            ticket_samples: std::sync::atomic::AtomicUsize::new(0),
            ticket_pause: None,
            capacity: None,
            fence: serde_json::from_str(r#"{"kind":"RESOLVED","attempt_outcome":null,"p_fence":{"kind":"none"},"fence_generation":4,"resolve_generation":0}"#).unwrap(),
        }
    }

    fn database() -> (tempfile::TempDir, Arc<crate::MidStore>) {
        let dir = tempfile::tempdir().unwrap();
        let descriptor = StorageDescriptor {
            module_id: "thalamus".to_owned(),
            storage_namespace: "thalamus".to_owned(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: dir.path().join("runtime.db").to_string_lossy().into_owned(),
            },
        };
        let db = Arc::new(crate::MidStore::open(&descriptor).unwrap());
        (dir, db)
    }

    fn runtime(db: Arc<crate::MidStore>, client: Option<Arc<Peer>>) -> D5Runtime {
        D5Runtime::new(D5Config {
            profile: crate::d5_protocol::ProfileId::new("claude-code-anthropic").unwrap(),
            store: db,
            client: client.map(|peer| peer as Arc<dyn D5LineageClient>),
            durable_jobs: DurableJobGate::new(NonZeroUsize::new(2).unwrap()),
        })
    }

    fn unbound(db: &crate::MidStore, opened: &OpenedScope) -> D5AttemptRecord {
        let boot = store::register_ingress_boot(db, &opened.scope, "boot-runtime-test").unwrap();
        store::record_ingress_ownership(
            db,
            &IngressOwnership {
                scope: opened.scope.clone(),
                boot_id: boot.boot_id,
                watermark: boot.durable_watermark,
                sequence_seen: 1,
                ownership_id: "owner-runtime-test".to_owned(),
                fence_generation: opened.fence.generation,
                acquired_at_ms: 1,
            },
        )
        .unwrap();
        let mids = db
            .assign_and_persist_fps(
                &opened.scope.predecessor_key,
                &[crate::MessageFps {
                    content_fp: "test-content".to_owned(),
                    identity_fp: Some("test-source".to_owned()),
                }],
                1,
            )
            .unwrap();
        D5AttemptRecord {
            sealed_receipt: None,
            release_authorization: None,
            key: AttemptKey {
                predecessor_key: owner().predecessor_key,
                agent: owner().agent,
                material_fingerprint: MaterialFingerprint {
                    digest: Digest::from_hash(&<sha2::Sha256 as sha2::Digest>::digest(
                        b"independent recovery setup, not source normalization",
                    )),
                    normalization_version: 1,
                    excluded_additions: vec![],
                },
                attempt_id: AttemptId::new("original-attempt").unwrap(),
                incarnation: opened.scope.incarnation,
            },
            lineage_id: opened.lineage_id.to_string(),
            ingress_ownership_id: "owner-runtime-test".to_owned(),
            allocation: PositionalAllocation {
                allocation_id: "original-allocation".to_owned(),
                messages: vec![PositionalIdentity {
                    source_position: 0,
                    mid: mids[0].mid.clone(),
                    ordinal: mids[0].ordinal,
                    source_digest: "test-source".to_owned(),
                }],
                reservation_start: None,
            },
            admission_ticket: None,
            receipt_id: None,
            outcome: LocalAttemptOutcome::Unknown,
            attempt_outcome: None,
            redeemed_edge: None,
            outstanding_carry: None,
            aliases: vec![],
            may_have_replied: false,
            send_state: SendState::Open,
            alias_open: true,
            fence_generation: opened.fence.generation,
            created_at_ms: 1,
            updated_at_ms: 1,
        }
    }

    #[tokio::test]
    async fn d5_reattached_pipeline_shares_scope_and_job_admission() {
        let (_directory, db) = database();
        let versions = crate::RowVersionTracker::default();
        let (first_registry, first_jobs) = versions.d5_admission_state();
        let (second_registry, second_jobs) = versions.clone().d5_admission_state();
        assert!(Arc::ptr_eq(&first_registry, &second_registry));
        assert!(Arc::ptr_eq(&first_jobs.slots, &second_jobs.slots));
        let first_peer = Arc::new(peer(true));
        let second_peer = Arc::new(peer(false));
        let first = runtime(Arc::clone(&db), Some(first_peer)).with_scope_registry(first_registry);
        let second =
            runtime(db, Some(Arc::clone(&second_peer))).with_scope_registry(second_registry);
        let held = first.open_and_reconcile(owner()).await.unwrap();
        let mut pending = Box::pin(second.open_and_reconcile(owner()));
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(pending.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        assert_eq!(second_peer.scope_calls.load(Ordering::Relaxed), 0);
        drop(held);
        assert!(pending.await.is_ok());
        assert_eq!(second_peer.scope_calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn d5_concurrent_sampling_issues_one_fresh_dispatch_token() {
        let (_dir, db) = database();
        let pause = TicketPause::new();
        let mut configured = peer(true);
        configured.ticket_pause = Some(Arc::clone(&pause));
        let client = Arc::new(configured);
        let runtime = runtime(Arc::clone(&db), Some(Arc::clone(&client)));
        let opened = runtime.open_and_reconcile(owner()).await.unwrap();
        let proposal = unbound(&db, &opened);
        *client.ticket_probe.lock().unwrap() = Some((Arc::clone(&db), proposal.key.clone()));
        let persisted = runtime.persist_attempt(&opened, proposal).await.unwrap();
        let mut first = Box::pin(runtime.sample_and_bind(&opened, persisted.key.clone()));
        tokio::select! {
            _ = &mut first => panic!("first sampler must pause inside ticket"),
            entered = pause.entered.acquire() => entered.unwrap().forget(),
        }
        let mut second = Box::pin(runtime.sample_and_bind(&opened, persisted.key.clone()));
        // A broken ownership gate lets both callers reach the stateless peer. Do
        // not require a two-party barrier that deadlocks the correctly rejected call.
        let second_result = tokio::select! {
            result = &mut second => Some(result),
            entered = pause.entered.acquire() => { entered.unwrap().forget(); None },
        };
        pause.release.add_permits(2);
        let first_result = first.await;
        let second_result = match second_result {
            Some(result) => result,
            None => second.await,
        };
        let issued = usize::from(first_result.is_ok()) + usize::from(second_result.is_ok());
        assert_eq!(
            issued, 1,
            "one original attempt must not yield two fresh dispatch tokens"
        );
        assert!(matches!(
            second_result,
            Err(RuntimeError::Admission(AdmissionError::Saturated))
        ));
        assert_eq!(client.ticket_samples.load(Ordering::Relaxed), 1);
        assert!(store::load_attempt_by_key(&db, &persisted.key)
            .unwrap()
            .unwrap()
            .admission_ticket
            .is_some());
    }

    async fn cancelled_binding_retains_sampling_ownership(queued: bool) {
        use std::future::Future;
        use std::task::Poll;
        let (_dir, db) = database();
        let pause = TicketPause::new();
        let mut configured = peer(true);
        configured.ticket_pause = Some(Arc::clone(&pause));
        let client = Arc::new(configured);
        let (release_binding, binding_receiver) = std::sync::mpsc::channel();
        let cut = Arc::new(BindingCut {
            entered: Semaphore::new(0),
            release: Mutex::new(binding_receiver),
        });
        let mut runtime = runtime(Arc::clone(&db), Some(Arc::clone(&client)));
        runtime.binding_cut = Some(Arc::clone(&cut));
        let opened = runtime.open_and_reconcile(owner()).await.unwrap();
        let proposal = unbound(&db, &opened);
        *client.ticket_probe.lock().unwrap() = Some((Arc::clone(&db), proposal.key.clone()));
        let persisted = runtime.persist_attempt(&opened, proposal).await.unwrap();
        let mut first = Box::pin(runtime.sample_and_bind(&opened, persisted.key.clone()));
        tokio::select! {
            _ = &mut first => panic!("sampler must pause before binding"),
            entered = pause.entered.acquire() => entered.unwrap().forget(),
        }
        let blocker = if queued {
            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            let (release, receiver) = std::sync::mpsc::channel();
            let handle = tokio::task::spawn_blocking(move || {
                started_tx.send(()).unwrap();
                let _ = receiver.recv();
            });
            started_rx.await.unwrap();
            Some((release, handle))
        } else {
            None
        };
        pause.release.add_permits(1);
        std::future::poll_fn(|cx| {
            assert!(first.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        // The caller has submitted the real CAS job. In the queued variant the
        // sole blocking worker is occupied, so the closure cannot have started.
        assert_eq!(runtime.config.durable_jobs.slots.available_permits(), 1);
        if queued {
            assert_eq!(cut.entered.available_permits(), 0);
        } else {
            cut.entered.acquire().await.unwrap().forget();
        }
        drop(first);
        assert!(store::load_attempt_by_key(&db, &persisted.key)
            .unwrap()
            .unwrap()
            .admission_ticket
            .is_none());
        let mut retry = Box::pin(runtime.sample_and_bind(&opened, persisted.key.clone()));
        std::future::poll_fn(|cx| {
            assert!(matches!(retry.as_mut().poll(cx), Poll::Ready(Err(RuntimeError::Admission(AdmissionError::Saturated)))), "cancelled caller must not release a queued or running binding job's sampling ownership");
            Poll::Ready(())
        }).await;
        drop(retry);
        assert_eq!(client.ticket_samples.load(Ordering::Relaxed), 1);
        if let Some((release, handle)) = blocker {
            release.send(()).unwrap();
            handle.await.unwrap();
            cut.entered.acquire().await.unwrap().forget();
        }
        release_binding.send(()).unwrap();
        let completed = Arc::clone(&runtime.config.durable_jobs.slots)
            .acquire_many_owned(2)
            .await
            .unwrap();
        drop(completed);
        assert!(store::load_attempt_by_key(&db, &persisted.key)
            .unwrap()
            .unwrap()
            .admission_ticket
            .is_some());
        assert!(matches!(
            runtime.sample_and_bind(&opened, persisted.key).await,
            Err(RuntimeError::Unavailable(_))
        ));
        assert_eq!(client.ticket_samples.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn d5_cancelled_running_cas_retains_sampling_ownership() {
        cancelled_binding_retains_sampling_ownership(false).await;
    }

    #[test]
    fn d5_cancelled_queued_cas_retains_sampling_ownership() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap()
            .block_on(cancelled_binding_retains_sampling_ownership(true));
    }

    #[tokio::test]
    async fn d5_scope_open_created_is_diagnostic_and_fence_is_durable() {
        for created in [false, true] {
            let (_dir, db) = database();
            let client = Arc::new(peer(created));
            let runtime = runtime(Arc::clone(&db), Some(Arc::clone(&client)));
            let opened = runtime.open_and_reconcile(owner()).await.unwrap();
            assert_eq!(opened.scope.incarnation, 1);
            assert_eq!(
                opened.lineage_id.as_str(),
                "30000000-0000-4000-8000-000000000001"
            );
            assert_eq!(opened.fence.p_fence, Some(PFence::None));
            assert!(opened.attempts.is_empty());
            let requests = client.resolves.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].predecessor_key, owner().predecessor_key);
            assert_eq!(requests[0].agent, owner().agent);
            assert_eq!(requests[0].incarnation, 1);
            assert!(requests[0].attempt_id.is_none());
            assert!(requests[0].admission_ticket.is_none());
            assert_eq!(
                store::current_fence_generation(&db, &opened.scope).unwrap(),
                4
            );
        }
    }

    #[test]
    fn d5_running_final_authorization_keeps_owner_before_and_after_commit() {
        use std::os::unix::process::CommandExt;
        let Ok(phase) = std::env::var("D5_AUTHORIZATION_CUT") else {
            struct Child(std::process::Child);
            impl Drop for Child {
                fn drop(&mut self) {
                    if !matches!(self.0.try_wait(), Ok(Some(_))) {
                        let _ = std::process::Command::new("/bin/kill")
                            .args(["-KILL", "--", &format!("-{}", self.0.id())])
                            .status();
                    }
                    let _ = self.0.wait();
                }
            }
            let directory = tempfile::tempdir().unwrap();
            let name = std::thread::current().name().unwrap().to_owned();
            for phase in ["before", "after"] {
                let witness = directory.path().join(phase);
                let mut child = Child(
                    std::process::Command::new(std::env::current_exe().unwrap())
                        .args(["--exact", &name, "--nocapture", "--test-threads=1"])
                        .env("D5_AUTHORIZATION_CUT", phase)
                        .env("D5_AUTHORIZATION_WITNESS", &witness)
                        .process_group(0)
                        .spawn()
                        .unwrap(),
                );
                assert!(
                    child.0.wait().unwrap().success(),
                    "authorization worker phase {phase} failed"
                );
                assert_eq!(std::fs::read_to_string(witness).unwrap(), phase);
            }
            return;
        };
        assert!(matches!(phase.as_str(), "before" | "after"));
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            use std::future::Future;
            let (_directory,db)=database();
            let body=bytes::Bytes::from_static(br#"{"model":"claude-sonnet-4","system":"worker fixture","tools":[],"messages":[]}"#);
            let geometry=GeometryV1 { usable_soft:167000,usable_hard:200000,absolute_wall:None,derivation:"scripted worker-cut fit fixture".to_owned(),reserve_accounting:crate::d5_protocol::ReserveAccounting::NoneDeclared };
            let mut client=peer(true);
            client.capacity=Some((body.clone(),CapacityEstimateV1 { schema_version:1,body_sha256:Digest::from_hash(&<sha2::Sha256 as sha2::Digest>::digest(&body)),body_bytes:body.len() as u64,model:ModelId::new("anthropic/claude-sonnet-4").unwrap(),geometry_wire:geometry.clone(),reserve_accounting:crate::d5_protocol::ReserveAccounting::NoneDeclared,estimator:CapacityEstimatorIdentity { identity:"mc-tokenizer".to_owned(),version:"scripted-fit-only".to_owned() },x:2,reserve:Known::Known { value:ReserveRecord { model:ModelId::new("anthropic/claude-sonnet-4").unwrap(),tokens:20000,source:ReserveSource::Config,units:TokenUnits::Tokens } },soft_bounded:167000,fit:CapacityFit::Fits }));
            let client=Arc::new(client); let mut runtime=runtime(Arc::clone(&db),Some(Arc::clone(&client)));
            let allocator=Arc::new(crate::IngressAllocator::with_boot_id("worker-cut-boot")); runtime.register_allocator(Arc::clone(&allocator)).await.unwrap();
            let opened=runtime.open_and_reconcile(owner()).await.unwrap();
            let envelope=runtime.prepare_normal_send(&opened,allocator.allocate().unwrap(),body.clone(),geometry,None,SessionId::new("worker-session").unwrap()).await.unwrap();
            let checked=crate::d5_carry::check_final_body(client.as_ref(),envelope.record(),body).await.unwrap();
            let listener=tokio::net::TcpListener::bind(("127.0.0.1",0)).await.unwrap();
            let request=hyper::Request::builder().method("POST").uri(format!("http://127.0.0.1:{}/v1/messages",listener.local_addr().unwrap().port())).body(()).unwrap();
            let input=FinalOrdinary { envelope,checked,request,carry:None,deadline:PreparationDeadline::start(),max_body_bytes:67108864 };
            let (release_tx,release_rx)=std::sync::mpsc::channel();
            let cut=Arc::new(BindingCut { entered:Semaphore::new(0),release:Mutex::new(release_rx) });
            runtime.authorization_cut=Some((phase=="after",Arc::clone(&cut)));
            let mut caller=Box::pin(runtime.authorize_ordinary(input));
            std::future::poll_fn(|cx| { assert!(caller.as_mut().poll(cx).is_pending()); std::task::Poll::Ready(()) }).await;
            tokio::time::timeout(Duration::from_secs(5),cut.entered.acquire()).await.expect("actual final worker must reach its named cut").unwrap().forget();
            let before=crate::d5_authorization::authorization_attribution(&db,&owner().predecessor_key,&owner().agent).unwrap();
            assert_eq!(matches!(before,crate::d5_authorization::AuthorizationAttribution::Current(_)),phase=="after");
            drop(caller); drop(opened);
            let calls=client.scope_calls.load(Ordering::Relaxed);
            let mut waiting=Box::pin(runtime.open_and_reconcile(owner()));
            std::future::poll_fn(|cx| { assert!(waiting.as_mut().poll(cx).is_pending()); std::task::Poll::Ready(()) }).await;
            assert_eq!(client.scope_calls.load(Ordering::Relaxed),calls,"running authorization must still own the exact scope");
            let mut excess=Box::pin(runtime.open_and_reconcile(owner()));
            std::future::poll_fn(|cx| { assert!(matches!(excess.as_mut().poll(cx),std::task::Poll::Ready(Err(RuntimeError::Admission(AdmissionError::Saturated))))); std::task::Poll::Ready(()) }).await; drop(excess);
            release_tx.send(()).unwrap(); let _next=waiting.await.unwrap();
            assert!(matches!(crate::d5_authorization::authorization_attribution(&db,&owner().predecessor_key,&owner().agent).unwrap(),crate::d5_authorization::AuthorizationAttribution::Current(_)));
            let mut accept=Box::pin(listener.accept()); std::future::poll_fn(|cx| { assert!(accept.as_mut().poll(cx).is_pending()); std::task::Poll::Ready(()) }).await;
        });
        std::fs::write(std::env::var_os("D5_AUTHORIZATION_WITNESS").unwrap(), phase).unwrap();
    }

    #[tokio::test]
    async fn d5_scope_job_retains_owner_after_caller_drop() {
        let (_dir, db) = database();
        let runtime = runtime(db, Some(Arc::new(peer(true))));
        let opened = runtime.open_and_reconcile(owner()).await.unwrap();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (finish_tx, finish_rx) = std::sync::mpsc::channel();
        let mut job = Box::pin(runtime.durable(Arc::clone(&opened._permit), move |_| {
            started_tx.send(()).unwrap();
            finish_rx.recv().unwrap();
            Ok(())
        }));
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(job.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        started_rx.await.unwrap();
        drop(job);
        drop(opened);
        let mut next = Box::pin(runtime.open_and_reconcile(owner()));
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(next.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let mut excess = Box::pin(runtime.open_and_reconcile(owner()));
        std::future::poll_fn(|cx| {
            let std::task::Poll::Ready(result) = std::future::Future::poll(excess.as_mut(), cx)
            else {
                panic!(
                    "excess ingress must refuse immediately, not queue behind a replacement owner"
                );
            };
            assert!(matches!(
                result,
                Err(RuntimeError::Admission(AdmissionError::Saturated))
            ));
            std::task::Poll::Ready(())
        })
        .await;
        finish_tx.send(()).unwrap();
        assert!(next.await.is_ok());
    }

    #[tokio::test]
    async fn d5_scope_missing_client_creates_no_authority() {
        let (_dir, db) = database();
        let runtime = runtime(Arc::clone(&db), None);
        assert!(matches!(
            runtime.open_and_reconcile(owner()).await,
            Err(RuntimeError::Unavailable(_))
        ));
        assert!(
            store::load_owner_recovery_attempts(&db, &owner().predecessor_key, &owner().agent)
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn d5_ticket_sampling_requires_durable_attempt_and_cas_before_return() {
        let (_dir, db) = database();
        let client = Arc::new(peer(true));
        let runtime = runtime(Arc::clone(&db), Some(Arc::clone(&client)));
        let opened = runtime.open_and_reconcile(owner()).await.unwrap();
        let proposal = unbound(&db, &opened);
        *client.ticket_probe.lock().unwrap() = Some((Arc::clone(&db), proposal.key.clone()));
        assert!(runtime
            .sample_and_bind(&opened, proposal.key.clone())
            .await
            .is_err());
        assert_eq!(client.ticket_samples.load(Ordering::Relaxed), 0);
        let persisted = runtime.persist_attempt(&opened, proposal).await.unwrap();
        let bound = runtime
            .sample_and_bind(&opened, persisted.key.clone())
            .await
            .unwrap();
        let ticket = bound
            .record()
            .admission_ticket
            .as_ref()
            .expect("dispatch token must contain the durable original ticket");
        assert_eq!(ticket.resolve_generation, 0);
        assert_eq!(
            store::load_attempt_by_key(&db, &persisted.key)
                .unwrap()
                .unwrap()
                .admission_ticket
                .as_ref(),
            Some(ticket)
        );
        assert!(runtime
            .sample_and_bind(&opened, persisted.key.clone())
            .await
            .is_err());
        assert_eq!(client.ticket_samples.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn d5_scope_unbound_attempt_is_retained_without_resolving_or_sampling() {
        let (_dir, db) = database();
        let client = Arc::new(peer(true));
        let runtime = runtime(Arc::clone(&db), Some(Arc::clone(&client)));
        let opened = runtime.open_and_reconcile(owner()).await.unwrap();
        let attempt = runtime
            .persist_attempt(&opened, unbound(&db, &opened))
            .await
            .unwrap();
        drop(opened);
        client.resolves.lock().unwrap().clear();
        let reopened = runtime.open_and_reconcile(owner()).await.unwrap();
        assert_eq!(reopened.attempts.len(), 1);
        let mut closed = attempt;
        closed.alias_open = false;
        assert_eq!(reopened.attempts[0], closed);
        assert_eq!(client.resolves.lock().unwrap().len(), 1);
        assert!(client.resolves.lock().unwrap()[0].attempt_id.is_none());
    }

    #[tokio::test]
    async fn d5_scope_recovery_timeout_keeps_original_ticket_and_attempt() {
        let (_dir, db) = database();
        let client = Arc::new(peer(true));
        let runtime = runtime(Arc::clone(&db), Some(Arc::clone(&client)));
        let opened = runtime.open_and_reconcile(owner()).await.unwrap();
        let attempt = runtime
            .persist_attempt(&opened, unbound(&db, &opened))
            .await
            .unwrap();
        let ticket = AdmissionTicket {
            predecessor_key: attempt.key.predecessor_key.clone(),
            agent: attempt.key.agent.clone(),
            incarnation: attempt.key.incarnation,
            resolve_generation: 0,
        };
        store::bind_ticket_cas(&db, &attempt.key, &ticket).unwrap();
        let mut before = store::load_attempt_by_key(&db, &attempt.key).unwrap();
        // The prior request owner ended; its immutable attempt/ticket survives.
        before.as_mut().unwrap().alias_open = false;
        drop(opened);
        client.resolves.lock().unwrap().clear();
        assert!(matches!(
            runtime.open_and_reconcile(owner()).await,
            Err(RuntimeError::Client(D5ClientError::Timeout))
        ));
        let calls = client.resolves.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].attempt_id.as_ref(), Some(&attempt.key.attempt_id));
        assert_eq!(
            calls[0].material_fingerprint.as_ref(),
            Some(&attempt.key.material_fingerprint)
        );
        assert_eq!(calls[0].admission_ticket.as_ref(), Some(&ticket));
        assert_eq!(
            store::load_attempt_by_key(&db, &attempt.key).unwrap(),
            before
        );
    }

    #[tokio::test]
    async fn d5_scope_bound_resolution_persists_before_fresh_admission() {
        let (_dir, db) = database();
        let initial = runtime(Arc::clone(&db), Some(Arc::new(peer(true))));
        let opened = initial.open_and_reconcile(owner()).await.unwrap();
        let attempt = initial
            .persist_attempt(&opened, unbound(&db, &opened))
            .await
            .unwrap();
        let ticket = AdmissionTicket {
            predecessor_key: attempt.key.predecessor_key.clone(),
            agent: attempt.key.agent.clone(),
            incarnation: attempt.key.incarnation,
            resolve_generation: 0,
        };
        store::bind_ticket_cas(&db, &attempt.key, &ticket).unwrap();
        drop(opened);
        let mut resolving = peer(false);
        resolving.bound_result = Some(serde_json::from_str(r#"{"kind":"RESOLVED","attempt_outcome":{"kind":"REFUSED","refusal":{"reason":"resolved_absent","receipt_id":null,"details":{"kind":"none"}},"negative":{"kind":"generation_fence","incarnation":1,"invalidated_ticket_generation":0,"fenced_by":1}},"p_fence":{"kind":"none"},"fence_generation":5,"resolve_generation":1}"#).unwrap());
        resolving.fence = serde_json::from_str(r#"{"kind":"RESOLVED","attempt_outcome":null,"p_fence":{"kind":"none"},"fence_generation":5,"resolve_generation":1}"#).unwrap();
        let client = Arc::new(resolving);
        let runtime = runtime(Arc::clone(&db), Some(Arc::clone(&client)));
        let opened = runtime.open_and_reconcile(owner()).await.unwrap();
        assert_eq!(opened.resolve_generation, 1);
        assert_eq!(opened.fence.generation, 5);
        assert_eq!(opened.attempts[0].outcome, LocalAttemptOutcome::Refused);
        assert_eq!(opened.attempts[0].admission_ticket.as_ref(), Some(&ticket));
        let calls = client.resolves.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].attempt_id.as_ref(), Some(&attempt.key.attempt_id));
        assert!(calls[1].attempt_id.is_none());
        assert_eq!(
            store::load_attempt_by_key(&db, &attempt.key)
                .unwrap()
                .unwrap()
                .outcome,
            LocalAttemptOutcome::Refused
        );
    }

    #[tokio::test]
    async fn d5_scope_recreation_cannot_hide_unresolved_older_incarnation() {
        let (_dir, db) = database();
        let initial = runtime(Arc::clone(&db), Some(Arc::new(peer(true))));
        let opened = initial.open_and_reconcile(owner()).await.unwrap();
        let attempt = initial
            .persist_attempt(&opened, unbound(&db, &opened))
            .await
            .unwrap();
        drop(opened);
        let mut recreated = peer(true);
        if let ScopeResult::Opened { incarnation, .. } = &mut recreated.opened {
            *incarnation = 2;
        }
        let recreated = Arc::new(recreated);
        let runtime = runtime(Arc::clone(&db), Some(Arc::clone(&recreated)));
        assert!(matches!(
            runtime.open_and_reconcile(owner()).await,
            Err(RuntimeError::Unavailable(_))
        ));
        assert_eq!(
            store::load_attempt_by_key(&db, &attempt.key).unwrap(),
            Some(attempt)
        );
        assert!(recreated.resolves.lock().unwrap().is_empty());
    }
}

/// Find the first real native content block from the allocator's parallel stamps.
/// Empty content arrays do not manufacture a block-zero identity.
pub fn native_continuation_identity(
    messages: &[serde_json::Value],
    assigned: &[crate::AssignedMid],
) -> Option<crate::d5_protocol::BlockIdentity> {
    for (position, message) in messages.iter().enumerate() {
        let Some(content) = message.get("content") else {
            continue;
        };
        let has_block =
            content.is_string() || content.as_array().is_some_and(|blocks| !blocks.is_empty());
        if !has_block {
            continue;
        }
        let stamp = assigned.get(position)?;
        return Some(crate::d5_protocol::BlockIdentity {
            mid: crate::d5_protocol::Mid::new(stamp.mid.clone()).ok()?,
            index: 0,
            ordinal: stamp.ordinal,
        });
    }
    None
}
