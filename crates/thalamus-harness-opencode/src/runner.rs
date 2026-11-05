//! A delivery is confirmed only when its exact message ID, text and origin can be read from
//! OpenCode history. HTTP acknowledgement alone cannot confirm that persistence.
//! The caller authenticates session admission, owns server shutdown and the leased database,
//! and supplies the clock used for delivery hold deadlines.
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use thalamus_harness::{contract::*, ledger::*};
use tokio::sync::{broadcast, Mutex as AsyncMutex};

mod adapter;
pub mod builtins;
mod events;
pub mod host_text;
pub(crate) mod http;
mod ids;
mod read_surface;
pub use events::EventStamp;
/// Private run ownership encoded after the native id's ordering prefix.
pub fn native_run_start(mid: &str) -> Option<bool> {
    ids::run_start(mid)
}
#[cfg(test)]
mod tests;

/// An authenticated loopback HTTP address. Connecting grants no authority to kill the server.
/// Passwords are never debug-printed.
#[derive(Clone)]
pub struct ServerEndpoint {
    pub base_url: String,
    pub password: String,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CurrentnessError {
    Unavailable,
}
#[async_trait]
pub trait Currentness: Send + Sync {
    async fn still_current(
        &self,
        effect_id: &DeliveryId,
        session: &SessionId,
        class: DeliveryClass,
    ) -> Result<bool, CurrentnessError>;
}
/// Unix-epoch milliseconds, matching OpenCode's Date.now() and the ledger's hold deadlines.
pub trait Clock: Send + Sync {
    fn now(&self) -> Timestamp;
}
/// Reports whether the module recorded successful plugin admission for this native session.
/// The runner checks it when opening the session and again immediately before sending text.
pub trait Admission: Send + Sync {
    fn admitted(&self, native_id: &NativeSessionId) -> bool;
}
/// Durable file parts resolved at the same handoff as the delivery's saved text.
/// The default text-only runner does not need an upload store.
pub trait PromptFiles: Send + Sync {
    fn files(&self, delivery_id: &str) -> Result<Vec<Value>, String>;
}
struct Unadmitted;
impl Admission for Unadmitted {
    fn admitted(&self, _: &NativeSessionId) -> bool {
        false
    }
}
#[derive(Clone)]
pub struct RunnerOptions {
    /// A durable module reservation, allocated before starting the host.
    pub session_id: Option<SessionId>,
    /// The session's project root as the caller bound it (the plan's root). It names the
    /// session in the ledger; it is never sent to OpenCode.
    pub project_root: Option<String>,
    /// The host's private session folder: OpenCode serves every request, the event stream
    /// included, in this location, and a session it creates or resumes must report it as
    /// its directory. It is its own project root, so nothing of the caller's project is
    /// loaded into the session.
    pub host_directory: Option<String>,
    /// The prompt-level tool switches every prompt carries (OpenCode 1's `tools` prompt
    /// input): each OpenCode built-in the session's plan did not register, switched off.
    pub tools: Option<Value>,
    pub admission: Arc<dyn Admission>,
    pub files: Option<Arc<dyn PromptFiles>>,
    pub open_timeout: Duration,
    pub http_timeout: Duration,
    pub currentness_timeout: Duration,
    pub stream_timeout: Duration,
    pub maintenance_interval: Option<Duration>,
    pub model: Option<Value>,
    /// The model variant every prompt carries as OpenCode's `variant` prompt input.
    pub variant: Option<String>,
}
impl Default for RunnerOptions {
    fn default() -> Self {
        Self {
            session_id: None,
            project_root: None,
            host_directory: None,
            tools: None,
            admission: Arc::new(Unadmitted),
            files: None,
            open_timeout: Duration::from_secs(30),
            http_timeout: Duration::from_secs(5),
            currentness_timeout: Duration::from_secs(1),
            stream_timeout: Duration::from_secs(30),
            maintenance_interval: Some(Duration::from_millis(250)),
            model: None,
            variant: None,
        }
    }
}
#[derive(Debug)]
pub enum RunnerError {
    Ledger(LedgerError),
    Transport,
    /// The reply was larger than the reader takes in one response.
    TooLarge,
    InvalidResponse,
    NotAdmitted,
    Gone,
    InvalidEndpoint,
    IdAllocationExhausted,
}
impl From<LedgerError> for RunnerError {
    fn from(e: LedgerError) -> Self {
        Self::Ledger(e)
    }
}
impl std::fmt::Display for RunnerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "OpenCode runner: {self:?}")
    }
}
impl std::error::Error for RunnerError {}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SessionStatus {
    Idle,
    Busy,
    Uncertain,
    Closed,
}
#[derive(Clone, Serialize, Deserialize)]
struct Checkpoint {
    handle: SessionHandle,
    sequence: u64,
    generation: u64,
    ingress: u64,
    epoch: u64,
    active: bool,
    status: SessionStatus,
    reconciled: bool,
    error: Option<TurnOutcome>,
    assistant_baseline: Vec<String>,
    #[serde(default)]
    epoch_parent: Option<String>,
    #[serde(default)]
    epoch_announced: bool,
    #[serde(default)]
    reserved_deliveries: std::collections::BTreeSet<String>,
    /// The error OpenCode published with the newest `session.error` of this turn, kept
    /// beside `error` so a refused prompt can be reported by its cause.
    #[serde(default)]
    error_detail: Option<Value>,
    /// The newest prompt OpenCode refused before its first model step.
    #[serde(default)]
    refused: Option<RefusedPrompt>,
}

/// A prompt OpenCode refused before its first model step (an unknown model, say): the
/// user message it was given as, and the error OpenCode published for it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RefusedPrompt {
    pub parent: String,
    pub error: Value,
}
struct Session {
    checkpoint: Checkpoint,
    events: broadcast::Sender<Result<AdapterEvent, EventsError>>,
    pumping: bool,
}
struct Inner {
    http: http::Http,
    ledger: Arc<Mutex<Ledger>>,
    currentness: Arc<dyn Currentness>,
    clock: Arc<dyn Clock>,
    options: RunnerOptions,
    facts: HostFacts,
    sessions: Mutex<BTreeMap<SessionId, Arc<AsyncMutex<Session>>>>,
    admission_lock: AsyncMutex<()>,
}
#[derive(Clone)]
pub struct Runner {
    inner: Arc<Inner>,
}
const CHECKPOINT_KEY: &str = "opencode-v1";
const ENCODING: &str = ids::ENCODING;
impl Runner {
    /// The caller supplies verified bridge, tool and scope facts after admitting a managed session.
    /// A healthy HTTP server alone does not prove that context transforms and tool gates are loaded.
    pub fn new(
        endpoint: ServerEndpoint,
        ledger: Arc<Mutex<Ledger>>,
        currentness: Arc<dyn Currentness>,
        clock: Arc<dyn Clock>,
        facts: HostFacts,
        options: RunnerOptions,
    ) -> Result<Self, RunnerError> {
        Ok(Self {
            inner: Arc::new(Inner {
                http: http::Http::new(endpoint, options.host_directory.clone())?,
                ledger,
                currentness,
                clock,
                options,
                facts,
                sessions: Mutex::new(BTreeMap::new()),
                admission_lock: AsyncMutex::new(()),
            }),
        })
    }
    /// Recover only the shared registry/ledger mutexes so another session's panic is contained.
    /// Durable receipts remain transactional in SQLite; per-session async locks do not poison.
    fn session(&self, handle: &SessionHandle) -> Result<Arc<AsyncMutex<Session>>, RunnerError> {
        if handle.host.harness != HarnessIdentity::Opencode {
            return Err(RunnerError::NotAdmitted);
        }
        self.inner
            .sessions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&handle.id)
            .cloned()
            .ok_or(RunnerError::NotAdmitted)
    }
    fn save(&self, state: &Session) -> Result<(), RunnerError> {
        self.inner
            .ledger
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .save_adapter_checkpoint(
                CHECKPOINT_KEY,
                &state.checkpoint.handle.id,
                &state.checkpoint,
            )?;
        Ok(())
    }
    fn transition(&self, id: &DeliveryId, to: ReceiptState) -> Result<Receipt, RunnerError> {
        Ok(self
            .inner
            .ledger
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .transition(id, to, self.inner.clock.now())?)
    }
    fn record(&self, id: &DeliveryId) -> Result<Receipt, RunnerError> {
        self.inner
            .ledger
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .record(id)?
            .ok_or(RunnerError::InvalidResponse)
    }
    fn emit(
        &self,
        state: &mut Session,
        kind: AdapterEventKind,
        source: FactSource,
    ) -> Result<(), RunnerError> {
        state.checkpoint.sequence += 1;
        self.save(state)?;
        let _ = state.events.send(Ok(AdapterEvent {
            session: state.checkpoint.handle.id.clone(),
            sequence: state.checkpoint.sequence,
            quality: Quality::Weak,
            source,
            kind,
        }));
        Ok(())
    }
    async fn exact_history(
        &self,
        handle: &SessionHandle,
        ids: &HostDeliveryMetadata,
    ) -> Result<Option<Value>, RunnerError> {
        self.inner
            .http
            .json(
                "GET",
                &format!(
                    "/session/{}/message/{}",
                    http::segment(&handle.native_id.0),
                    http::segment(&ids.message_id.0)
                ),
                None,
                self.inner.options.http_timeout,
            )
            .await
    }
    fn matches(&self, receipt: &Receipt, handle: &SessionHandle, row: &Value) -> bool {
        let Some(ids) = &receipt.host_metadata else {
            return false;
        };
        let Some(parts) = row.get("parts").and_then(Value::as_array) else {
            return false;
        };
        let Ok(files) = self.prompt_files(receipt) else {
            return false;
        };
        if parts.len() != 1 + files.len()
            || !parts.iter().skip(1).zip(&files).all(|(stored, file)| {
                file_part_matches(stored, file, &ids.message_id.0, &handle.native_id.0)
            })
        {
            return false;
        }
        let part = &parts[0];
        let synthetic = receipt.request.origin == DeliveryOrigin::SystemNotice;
        row["info"]["id"] == ids.message_id.0
            && row["info"]["sessionID"] == handle.native_id.0
            && row["info"]["role"] == "user"
            && part["id"] == ids.part_id
            && part["messageID"] == ids.message_id.0
            && part["sessionID"] == handle.native_id.0
            && part["type"] == "text"
            && part["text"].as_str().map(str::as_bytes) == Some(receipt.request.text.as_bytes())
            && part
                .get("synthetic")
                .and_then(Value::as_bool)
                .unwrap_or(false)
                == synthetic
            && (part.get("synthetic").is_none() || part["synthetic"].is_boolean())
            && (part.get("ignored").is_none() || part["ignored"] == false)
    }
    fn prompt_files(&self, receipt: &Receipt) -> Result<Vec<Value>, RunnerError> {
        if receipt.request.origin == DeliveryOrigin::SystemNotice {
            return Ok(Vec::new());
        }
        self.inner
            .options
            .files
            .as_ref()
            .map(|files| {
                files
                    .files(&receipt.request.delivery_id.0)
                    .map_err(|_| RunnerError::InvalidResponse)
            })
            .unwrap_or_else(|| Ok(Vec::new()))
    }
    fn land(&self, receipt: &Receipt) -> Result<Receipt, RunnerError> {
        if receipt.state == ReceiptState::Accepted {
            self.transition(&receipt.request.delivery_id, ReceiptState::HandedToHost)?;
        }
        self.transition(
            &receipt.request.delivery_id,
            ReceiptState::Landed {
                via: if receipt.request.origin == DeliveryOrigin::SystemNotice {
                    LandedVia::Emulated
                } else {
                    LandedVia::Native
                },
                evidence: LandedEvidence::HostHistory {
                    message_id: receipt
                        .host_metadata
                        .as_ref()
                        .ok_or(RunnerError::InvalidResponse)?
                        .message_id
                        .clone(),
                },
            },
        )
    }
    fn unknown(&self, receipt: &Receipt) -> Result<Receipt, RunnerError> {
        if receipt.state == ReceiptState::Accepted {
            self.transition(&receipt.request.delivery_id, ReceiptState::HandedToHost)?;
        }
        if receipt.state != ReceiptState::OutcomeUnknown {
            return self.transition(&receipt.request.delivery_id, ReceiptState::OutcomeUnknown);
        }
        self.record(&receipt.request.delivery_id)
    }
    async fn resolve(
        &self,
        state: &mut Session,
        receipt: &Receipt,
    ) -> Result<Receipt, RunnerError> {
        let ids = receipt
            .host_metadata
            .as_ref()
            .ok_or(RunnerError::InvalidResponse)?;
        if let Ok(Some(row)) = self.exact_history(&state.checkpoint.handle, ids).await {
            if self.matches(receipt, &state.checkpoint.handle, &row) {
                let landed = self.land(receipt)?;
                self.emit(
                    state,
                    AdapterEventKind::DeliveryLanded {
                        delivery_id: receipt.request.delivery_id.clone(),
                    },
                    FactSource::Protocol,
                )?;
                return Ok(landed);
            }
        }
        // A history GET returning 404 says only that this read found no row. The original
        // timed-out POST can still commit later, so absence must never authorize a resend.
        state.checkpoint.reconciled = false;
        self.save(state)?;
        self.unknown(receipt)
    }
    /// Validate session, class, origin, caller and hold policy even on retries. Already landed
    /// or not-sent receipts return unchanged without contacting the host.
    pub async fn submit(
        &self,
        handle: &SessionHandle,
        request: DeliveryRequest,
    ) -> Result<Receipt, RunnerError> {
        let session = self.session(handle)?;
        let mut state = session.lock().await;
        if state.checkpoint.handle != *handle
            || state.checkpoint.status == SessionStatus::Closed
            || request.session != handle.id
        {
            return Err(RunnerError::NotAdmitted);
        }
        let admission = self
            .inner
            .ledger
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .accept(request, self.inner.clock.now())?;
        if matches!(
            admission.receipt.state,
            ReceiptState::Landed { .. } | ReceiptState::NotSent { .. }
        ) {
            return Ok(admission.receipt);
        }
        if state
            .checkpoint
            .reserved_deliveries
            .remove(&admission.receipt.request.delivery_id.0)
        {
            self.save(&state)?;
        }
        self.drive(&mut state, admission.receipt).await
    }

    /// Reserve immutable native ids without handing the prompt to OpenCode. The
    /// checkpoint prevents maintenance or restart from bypassing shim staging.
    pub async fn prepare_ids(
        &self,
        handle: &SessionHandle,
        request: DeliveryRequest,
    ) -> Result<Receipt, RunnerError> {
        let session = self.session(handle)?;
        let mut state = session.lock().await;
        if state.checkpoint.handle != *handle
            || state.checkpoint.status == SessionStatus::Closed
            || request.session != handle.id
        {
            return Err(RunnerError::NotAdmitted);
        }
        state
            .checkpoint
            .reserved_deliveries
            .insert(request.delivery_id.0.clone());
        self.save(&state)?;
        let mut receipt = self
            .inner
            .ledger
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .accept(request, self.inner.clock.now())?
            .receipt;
        if receipt.state == ReceiptState::Accepted && receipt.host_metadata.is_none() {
            let recent = self.read_recent(handle).await?;
            let metadata = ids::allocate(&receipt.request, self.inner.clock.now(), &recent)?;
            receipt = self
                .inner
                .ledger
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .bind_host_metadata(&receipt.request.delivery_id, metadata)?;
        }
        Ok(receipt)
    }
    async fn drive(
        &self,
        state: &mut Session,
        mut receipt: Receipt,
    ) -> Result<Receipt, RunnerError> {
        if matches!(
            receipt.state,
            ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown
        ) {
            return self.resolve(state, &receipt).await;
        }
        if receipt.state != ReceiptState::Accepted {
            return Ok(receipt);
        }
        if state
            .checkpoint
            .reserved_deliveries
            .contains(&receipt.request.delivery_id.0)
        {
            return Ok(receipt);
        }
        if self.inner.clock.now().0 > receipt.hold_deadline.0 {
            return self.transition(
                &receipt.request.delivery_id,
                ReceiptState::NotSent {
                    reason: NotSentReason::RecheckUnavailable,
                },
            );
        }
        if receipt.request.class == DeliveryClass::Queue
            && (state.checkpoint.active || !state.checkpoint.reconciled)
        {
            return Ok(receipt);
        }
        if !state.checkpoint.reconciled {
            return Ok(receipt);
        }
        if state.checkpoint.active && state.checkpoint.error.is_some() {
            return Ok(receipt);
        }
        if let Some(held) = self.check_currentness(&receipt).await? {
            return Ok(held);
        }
        if receipt.host_metadata.is_none() {
            let history = match self.read_recent(&state.checkpoint.handle).await {
                Ok(history) => history,
                Err(_) => return Ok(receipt),
            };
            let metadata = ids::allocate(&receipt.request, self.inner.clock.now(), &history)?;
            receipt = self
                .inner
                .ledger
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .bind_host_metadata(&receipt.request.delivery_id, metadata)?;
        }
        let ids = receipt
            .host_metadata
            .as_ref()
            .ok_or(RunnerError::InvalidResponse)?;
        match self.exact_history(&state.checkpoint.handle, ids).await {
            Ok(Some(row)) if self.matches(&receipt, &state.checkpoint.handle, &row) => {
                let landed = self.land(&receipt)?;
                self.emit(
                    state,
                    AdapterEventKind::DeliveryLanded {
                        delivery_id: receipt.request.delivery_id.clone(),
                    },
                    FactSource::Protocol,
                )?;
                return Ok(landed);
            }
            Ok(Some(_)) => {
                state.checkpoint.reconciled = false;
                self.save(state)?;
                return self.unknown(&receipt);
            }
            Ok(None) => {}
            Err(_) => return Ok(receipt),
        }
        if ids.encoding != ENCODING {
            return self.unknown(&receipt);
        }
        // The history request can take seconds. Recheck policy and the hold deadline at
        // the actual handoff, rather than using permission obtained before that request.
        if let Some(held) = self.check_currentness(&receipt).await? {
            return Ok(held);
        }
        let notice = receipt.request.origin == DeliveryOrigin::SystemNotice;
        let mut body = prompt_body(
            ids,
            &receipt.request.text,
            notice,
            self.inner.options.model.as_ref(),
            self.inner.options.variant.as_deref(),
            self.inner.options.tools.as_ref(),
        );
        append_files(&mut body, self.prompt_files(&receipt)?);
        let route = if notice {
            body["noReply"] = json!(true);
            "message"
        } else {
            "prompt_async"
        };
        if !self
            .inner
            .options
            .admission
            .admitted(&state.checkpoint.handle.native_id)
        {
            return Err(RunnerError::NotAdmitted);
        }
        // Mark HandedToHost before POST: recovery cannot know whether a crash happened
        // before transmission or after persistence, and must read history instead of resending.
        self.transition(&receipt.request.delivery_id, ReceiptState::HandedToHost)?;
        if !notice && !state.checkpoint.active {
            self.reserve_epoch(state)?;
        }
        if state.checkpoint.active {
            // Each v1 model step parents its assistant to the latest user row, including
            // synthetic notices. An older terminal assistant must not release this epoch's queue.
            state.checkpoint.epoch_parent = Some(ids.message_id.0.clone());
            self.save(state)?;
        }
        let response = self
            .inner
            .http
            .write(
                &format!(
                    "/session/{}/{route}",
                    http::segment(&state.checkpoint.handle.native_id.0)
                ),
                body,
                !notice,
                self.inner.options.http_timeout,
            )
            .await;
        if response.is_err() {
            return self
                .resolve(state, &self.record(&receipt.request.delivery_id)?)
                .await;
        }
        let in_flight = self.record(&receipt.request.delivery_id)?;
        match self.exact_history(&state.checkpoint.handle, ids).await {
            Ok(Some(row)) if self.matches(&receipt, &state.checkpoint.handle, &row) => {
                let landed = self.land(&in_flight)?;
                self.emit(
                    state,
                    AdapterEventKind::DeliveryLanded {
                        delivery_id: receipt.request.delivery_id,
                    },
                    FactSource::Protocol,
                )?;
                Ok(landed)
            }
            Ok(None) => {
                state.checkpoint.reconciled = false;
                self.save(state)?;
                Ok(in_flight)
            }
            _ => {
                state.checkpoint.reconciled = false;
                self.save(state)?;
                self.unknown(&in_flight)
            }
        }
    }
    async fn check_currentness(&self, receipt: &Receipt) -> Result<Option<Receipt>, RunnerError> {
        if self.inner.clock.now().0 > receipt.hold_deadline.0 {
            return Ok(Some(self.transition(
                &receipt.request.delivery_id,
                ReceiptState::NotSent {
                    reason: NotSentReason::RecheckUnavailable,
                },
            )?));
        }
        let current = tokio::time::timeout(
            self.inner.options.currentness_timeout,
            self.inner.currentness.still_current(
                &receipt.request.delivery_id,
                &receipt.request.session,
                receipt.request.class,
            ),
        )
        .await;
        match current {
            Ok(Ok(true)) => {}
            Ok(Ok(false)) => {
                return Ok(Some(self.transition(
                    &receipt.request.delivery_id,
                    ReceiptState::NotSent {
                        reason: NotSentReason::NoLongerCurrent,
                    },
                )?))
            }
            _ => {
                if self.inner.clock.now().0 > receipt.hold_deadline.0 {
                    return Ok(Some(self.transition(
                        &receipt.request.delivery_id,
                        ReceiptState::NotSent {
                            reason: NotSentReason::RecheckUnavailable,
                        },
                    )?));
                }
                return Ok(Some(receipt.clone()));
            }
        }
        if self.inner.clock.now().0 > receipt.hold_deadline.0 {
            return Ok(Some(self.transition(
                &receipt.request.delivery_id,
                ReceiptState::NotSent {
                    reason: NotSentReason::RecheckUnavailable,
                },
            )?));
        }
        Ok(None)
    }
    fn reserve_epoch(&self, state: &mut Session) -> Result<(), RunnerError> {
        state.checkpoint.active = true;
        state.checkpoint.epoch += 1;
        state.checkpoint.status = SessionStatus::Busy;
        state.checkpoint.error = None;
        state.checkpoint.error_detail = None;
        state.checkpoint.epoch_announced = false;
        state.checkpoint.epoch_parent = None;
        self.save(state)
    }
    fn start_epoch(&self, state: &mut Session) -> Result<(), RunnerError> {
        if !state.checkpoint.active {
            self.reserve_epoch(state)?;
        }
        if state.checkpoint.epoch_announced {
            return Ok(());
        }
        state.checkpoint.epoch_announced = true;
        self.emit(
            state,
            AdapterEventKind::TurnStarted {
                turn_id: self.turn_id(state),
            },
            FactSource::Heuristic,
        )
    }
    fn turn_id(&self, state: &Session) -> TurnId {
        TurnId(format!(
            "{}:{}",
            state.checkpoint.handle.id.0, state.checkpoint.epoch
        ))
    }
}

/// The body of one OpenCode 1 prompt (`prompt_async`) or notice (`message`): the
/// delivery's text under its pre-allocated ids, plus the session's model, variant and
/// tool switches (OpenCode 1.18.35 `PromptInput`,
/// packages/opencode/src/session/prompt.ts:1499-1521). The switches ride on every prompt
/// because OpenCode applies them per user message (see [`builtins`]).
fn prompt_body(
    ids: &HostDeliveryMetadata,
    text: &str,
    notice: bool,
    model: Option<&Value>,
    variant: Option<&str>,
    tools: Option<&Value>,
) -> Value {
    let mut body = json!({ "messageID": ids.message_id.0, "parts": [{ "id": ids.part_id, "type": "text", "text": text, "synthetic": notice }] });
    if let Some(model) = model {
        body["model"] = model.clone();
    }
    if let Some(variant) = variant {
        body["variant"] = json!(variant);
    }
    if let Some(tools) = tools {
        body["tools"] = tools.clone();
    }
    body
}

/// Whether `stored`, a part of a user row in OpenCode's history, is the file part the
/// runner sent as `sent` in that message.
///
/// OpenCode 1.18.35 may re-encode an image before it saves the message: every image
/// file part passes through `Image.normalize` (packages/opencode/src/session/prompt.ts,
/// in `createUserMessage`), which resizes and re-encodes, as PNG or JPEG, an image whose
/// base64 is over 5 MiB or whose sides are over 2000 pixels
/// (packages/opencode/src/image/image.ts). The saved image then has other bytes, and
/// possibly another image type, than the one sent. The row is still the runner's: the
/// message id is the runner's own and the text part must match byte for byte. So a sent
/// image is matched by an image data URL in the same position; every other file must be
/// stored exactly as sent.
pub fn file_part_matches(stored: &Value, sent: &Value, message_id: &str, native_id: &str) -> bool {
    let ours = stored["type"] == "file"
        && stored["messageID"] == message_id
        && stored["sessionID"] == native_id;
    let image = |value: &Value| {
        value
            .as_str()
            .is_some_and(|mime| mime.starts_with("image/"))
    };
    if image(&sent["mime"]) && image(&stored["mime"]) {
        return ours
            && stored["url"]
                .as_str()
                .is_some_and(|url| url.starts_with("data:image/"));
    }
    ours && stored["mime"] == sent["mime"] && stored["url"] == sent["url"]
}

fn append_files(body: &mut Value, files: Vec<Value>) {
    body["parts"]
        .as_array_mut()
        .expect("prompt parts")
        .extend(files);
}

#[cfg(test)]
mod prompt_body_tests {
    use super::*;
    #[test]
    fn a_sent_image_opencode_re_encoded_still_confirms_its_file_part() {
        let sent = json!({"type":"file","mime":"image/webp","url":"data:image/webp;base64,YWJj"});
        let stored = |mime: &str, url: &str| json!({"type":"file","mime":mime,"url":url,"messageID":"msg_1","sessionID":"ses_1"});
        // Stored exactly as sent, and as OpenCode's resize saves it: other bytes, as JPEG.
        assert!(file_part_matches(
            &stored("image/webp", "data:image/webp;base64,YWJj"),
            &sent,
            "msg_1",
            "ses_1"
        ));
        assert!(file_part_matches(
            &stored("image/jpeg", "data:image/jpeg;base64,eHl6"),
            &sent,
            "msg_1",
            "ses_1"
        ));
        // Never another message's part, a URL that is not image data, or a non-image.
        let resized = stored("image/jpeg", "data:image/jpeg;base64,eHl6");
        assert!(!file_part_matches(&resized, &sent, "msg_2", "ses_1"));
        assert!(!file_part_matches(&resized, &sent, "msg_1", "ses_2"));
        assert!(!file_part_matches(
            &stored("image/png", "file:///tmp/a.png"),
            &sent,
            "msg_1",
            "ses_1"
        ));
        let pdf = json!({"type":"file","mime":"application/pdf","url":"data:application/pdf;base64,cGRm"});
        assert!(file_part_matches(
            &stored("application/pdf", "data:application/pdf;base64,cGRm"),
            &pdf,
            "msg_1",
            "ses_1"
        ));
        assert!(!file_part_matches(
            &stored("application/pdf", "data:application/pdf;base64,eHl6"),
            &pdf,
            "msg_1",
            "ses_1"
        ));
        assert!(!file_part_matches(&resized, &pdf, "msg_1", "ses_1"));
    }
    #[test]
    fn uploaded_files_follow_text_and_empty_files_preserve_prompt_bytes() {
        let ids = HostDeliveryMetadata {
            encoding: ENCODING.into(),
            message_id: MessageId("msg_1".into()),
            part_id: "prt_1".into(),
        };
        let mut body = prompt_body(&ids, "hello", false, None, None, None);
        append_files(&mut body, Vec::new());
        assert_eq!(
            body.to_string(),
            r#"{"messageID":"msg_1","parts":[{"id":"prt_1","synthetic":false,"text":"hello","type":"text"}]}"#
        );
        let files = vec![
            json!({"type":"file","mime":"image/png","url":"data:image/png;base64,YWJj"}),
            json!({"type":"file","mime":"application/pdf","url":"data:application/pdf;base64,cGRm"}),
        ];
        append_files(&mut body, files.clone());
        assert_eq!(body["parts"].as_array().unwrap()[1..], files);
        assert_eq!(body["parts"][0]["text"], "hello");
    }
    #[test]
    fn every_prompt_carries_the_session_variant_beside_its_model() {
        let ids = HostDeliveryMetadata {
            encoding: ENCODING.into(),
            message_id: MessageId("msg_1".into()),
            part_id: "prt_1".into(),
        };
        let model = json!({"providerID": "anthropic", "modelID": "claude-opus-5"});
        let body = prompt_body(&ids, "hello", false, Some(&model), Some("max"), None);
        assert_eq!(body["variant"], "max");
        assert_eq!(body["model"], model);
        assert!(body.get("tools").is_none());
        assert!(prompt_body(&ids, "hello", false, Some(&model), None, None)
            .get("variant")
            .is_none());
    }

    #[test]
    fn every_prompt_and_notice_carries_the_session_tool_switches() {
        let ids = HostDeliveryMetadata {
            encoding: ENCODING.into(),
            message_id: MessageId("msg_1".into()),
            part_id: "prt_1".into(),
        };
        let tools = builtins::prompt_tools(&["read".to_owned()], false);
        for notice in [false, true] {
            assert_eq!(
                prompt_body(&ids, "hello", notice, None, None, Some(&tools))["tools"],
                tools
            );
        }
    }
}
