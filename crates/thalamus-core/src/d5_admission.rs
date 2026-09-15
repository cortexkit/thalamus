//! Bounded process-local admission for D5 work. These gates do not establish remote
//! fence authority, infer incarnation, or retire durable custody.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Notify, Semaphore};

pub const SCOPE_WAIT: Duration = Duration::from_secs(120);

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

/// Shared request runtime. Registry entries are weak references and are removed
/// when no active or pending request retains that exact owner gate.
pub struct D5Runtime {
    config: D5Config,
    #[cfg(test)]
    binding_cut: Option<Arc<BindingCut>>,
    scopes: tokio::sync::Mutex<
        std::collections::HashMap<(String, String), std::sync::Weak<ScopeState>>,
    >,
}

/// Authenticated opened facts and the reconciled durable owner state. Holding this
/// value keeps the owner serialized through the caller's subsequent admission work.
pub struct OpenedScope {
    pub scope: crate::mid::d5_store::AttemptScope,
    pub lineage_id: crate::d5_protocol::LineageId,
    pub resolve_generation: u64,
    pub fence: crate::mid::d5_store::ResponseFence,
    pub attempts: Vec<crate::mid::d5_store::D5AttemptRecord>,
    sampling: Arc<Semaphore>,
    _permit: Arc<ScopePermit>,
}

impl D5Runtime {
    pub fn new(config: D5Config) -> Self {
        Self {
            config,
            #[cfg(test)]
            binding_cut: None,
            scopes: tokio::sync::Mutex::new(std::collections::HashMap::new()),
        }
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
        let owner = (
            request.predecessor_key.to_string(),
            request.agent.to_string(),
        );
        let gate = {
            let mut registry = self
                .scopes
                .try_lock()
                .map_err(|_| RuntimeError::Admission(AdmissionError::Saturated))?;
            registry.retain(|_, gate| gate.strong_count() != 0);
            if let Some(gate) = registry.get(&owner).and_then(std::sync::Weak::upgrade) {
                ScopeAdmissionGate { inner: gate }
            } else {
                let gate = ScopeAdmissionGate::default();
                registry.insert(owner.clone(), Arc::downgrade(&gate.inner));
                gate
            }
        };
        let permit = Arc::new(gate.acquire().await.map_err(RuntimeError::Admission)?);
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
            let custody = attempt.sealed_receipt.is_some()
                && attempt.outcome != LocalAttemptOutcome::Released;
            let uncertain = attempt.outcome == LocalAttemptOutcome::Unknown;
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
            if !uncertain {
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
        Ok(OpenedScope {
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
        resolves: Mutex<Vec<ResolveRequest>>,
        bound_result: Option<ResolveResult>,
        fence: ResolveResult,
        ticket_probe: Mutex<Option<(Arc<crate::MidStore>, AttemptKey)>>,
        ticket_samples: std::sync::atomic::AtomicUsize,
        ticket_pause: Option<Arc<TicketPause>>,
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
            _: CapacityCheckRequest,
        ) -> Result<CapacityResult, D5ClientError> {
            panic!("scope recovery must not check capacity")
        }
        async fn scope_open(&self, request: ScopeRequest) -> Result<ScopeResult, D5ClientError> {
            assert_eq!(request, owner());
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
            resolves: Mutex::new(Vec::new()),
            bound_result: None,
            ticket_probe: Mutex::new(None),
            ticket_samples: std::sync::atomic::AtomicUsize::new(0),
            ticket_pause: None,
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
        assert!(matches!(
            runtime.open_and_reconcile(owner()).await,
            Err(RuntimeError::Admission(AdmissionError::Saturated))
        ));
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
        assert_eq!(reopened.attempts[0], attempt);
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
        let before = store::load_attempt_by_key(&db, &attempt.key).unwrap();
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
