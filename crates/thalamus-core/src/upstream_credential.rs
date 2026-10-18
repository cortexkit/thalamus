//! Process-only credential admission for registered native Claude Code instances.
//!
//! Codex launches use a second lane of the same registry: registered before spawn
//! without a session id, bound to Codex's thread with `bind_thread`, held until
//! admission, and kept in separate indexes so neither lane can serve the other's
//! registration (see [`Lane`]).
//!
//! Registration binds a launch token and native session to one provider account.
//! The module verifies the registering owner's identity and supplies authorized
//! vault access, routing and a body validator backed by captured CLI fixtures.
//! This seam neither opens a transport nor renders a prompt. A registered request
//! holds the session lock through its terminal response so concurrent subagents
//! cannot send on different binding generations during an account switch. Callers
//! must retain that guard through streaming and never log its assembled headers.

use std::{fmt, sync::Arc};

use async_trait::async_trait;
use hyper::HeaderMap;

mod headers;
mod registry;
pub mod shape;
pub use headers::{
    assemble_codex_headers, merge_betas, CODEX_DUMMY_API_KEY, DUMMY_API_KEY, OAUTH_BETA,
};
pub use registry::MemoryInstanceRegistry;
pub fn has_harness_dummy(headers: &HeaderMap) -> bool {
    headers::has_dummy(headers)
}

/// Whether the request carries the dummy key that `lane`'s harness launches with.
/// Each lane recognizes only its own harness dummy, so the Claude Code answer is
/// exactly [`has_harness_dummy`].
pub fn has_lane_dummy(lane: Lane, headers: &HeaderMap) -> bool {
    headers::has_lane_dummy(lane, headers)
}

#[cfg(test)]
mod codex_tests;
#[cfg(test)]
mod tests;

pub const REGISTRATION_TTL_MS: u64 = 120_000;
pub const TOMBSTONE_TTL_MS: u64 = 600_000;
pub const AUTHORIZATION_TTL_MS: u64 = 60_000;
pub const VAULT_BUDGET_MS: u64 = 5_000;
pub const ADMISSION_WAIT_MS: u64 = 30_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmissionStatus {
    Pending,
    Admitted,
    Refused,
    Unregistered,
}

pub trait Clock: Send + Sync {
    fn now_ms(&self) -> u64;
}

/// Which native agent a gateway request belongs to. A request's lane comes from its
/// route, and it may only be served under a registration of the same lane: a Codex
/// registration never admits a Claude Code request, and the reverse.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Lane {
    ClaudeCode,
    Codex,
}

impl Lane {
    /// The header that names the native conversation on this lane's requests.
    pub const fn session_header(self) -> &'static str {
        match self {
            Self::ClaudeCode => crate::identity::SESSION_ID_HEADER,
            Self::Codex => crate::identity::CODEX_SESSION_ID_HEADER,
        }
    }

    /// The harness label routing receives as the caller's harness.
    pub const fn harness(self) -> &'static str {
        match self {
            Self::ClaudeCode => crate::identity::HARNESS_CLAUDE_CODE,
            Self::Codex => crate::identity::HARNESS_CODEX,
        }
    }

    /// The prefix of the routing conversation key. Distinct prefixes keep one lane's
    /// account affinity from ever being read as the other's, even for equal ids.
    pub const fn conversation_key_prefix(self) -> &'static str {
        match self {
            Self::ClaudeCode => "thalamus:claude-code:",
            Self::Codex => "thalamus:codex:",
        }
    }

    pub fn conversation_key(self, native_session_id: &str) -> String {
        format!("{}{native_session_id}", self.conversation_key_prefix())
    }

    /// The placeholder key this lane's harness gives the native agent. It is never a
    /// credential and must never be sent upstream.
    pub const fn dummy_api_key(self) -> &'static str {
        match self {
            Self::ClaudeCode => DUMMY_API_KEY,
            Self::Codex => CODEX_DUMMY_API_KEY,
        }
    }

    /// Whether a request with no matching registration may be forwarded unchanged.
    /// Claude Code passes ordinary user sessions through. The Codex route exists only
    /// for harness launches, so unregistered traffic on it is always refused.
    pub const fn forwards_unregistered(self) -> bool {
        match self {
            Self::ClaudeCode => true,
            Self::Codex => false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthKind {
    AnthropicOAuth,
    AnthropicApiKey,
}

impl AuthKind {
    pub const fn lane(self) -> Lane {
        Lane::ClaudeCode
    }
}

/// Credentials a Codex session can be served with. It is a separate type from
/// [`AuthKind`] so no Anthropic credential path can accept a ChatGPT token, and the
/// reverse, without a deliberate conversion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CodexAuthKind {
    /// A ChatGPT subscription login held in the vault. The gateway attaches only its
    /// access token; the vault alone refreshes it.
    ChatGptOAuth,
}

impl CodexAuthKind {
    pub const fn lane(self) -> Lane {
        Lane::Codex
    }

    pub const fn header_rules(self) -> AuthHeaderRules {
        match self {
            Self::ChatGptOAuth => AuthHeaderRules {
                name: "authorization",
                prefix: "Bearer ",
                x_app: None,
            },
        }
    }
}

/// The vault rows a Codex session may be served from. There are no paid platform
/// keys on this lane: exhausting every subscription refuses the request.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CodexAccountPool {
    #[default]
    ChatGptSubscriptions,
}

impl CodexAccountPool {
    pub const fn auth_kind(self) -> CodexAuthKind {
        match self {
            Self::ChatGptSubscriptions => CodexAuthKind::ChatGptOAuth,
        }
    }

    /// The vault category whose rows are eligible.
    pub const fn vault_category(self) -> &'static str {
        match self {
            Self::ChatGptSubscriptions => "openai-native",
        }
    }

    /// The provider name used for vault rows and routing requests.
    pub const fn provider(self) -> &'static str {
        match self {
            Self::ChatGptSubscriptions => "openai",
        }
    }

    /// The vault row `auth_method` that marks a subscription login.
    pub const fn auth_method(self) -> &'static str {
        match self {
            Self::ChatGptSubscriptions => "chatgpt",
        }
    }
}

/// Paid platform keys require explicit registration. Exhausting OAuth subscriptions
/// must refuse the launch rather than start spending on a platform key.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AccountPool {
    #[default]
    AnthropicSubscriptions,
    AnthropicPlatform,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeProtocol {
    Anthropic,
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefreshAdapter {
    Anthropic,
    Other,
    None,
}

/// Roster metadata visible under the gateway's vault read grants. The provider
/// account ID is separate from the credential ID: multiple records can name the
/// same account and must share its selection and cooldown decision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccountCandidate {
    pub credential_id: String,
    pub account_id: Option<String>,
    pub auth_kind: AuthKind,
    pub protocol: NativeProtocol,
    pub refresh_adapter: RefreshAdapter,
    pub active: bool,
    pub can_read: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccountBinding {
    pub native_session_id: String,
    pub account_id: String,
    pub credential_id: String,
    pub auth_kind: AuthKind,
    pub generation: u64,
}

impl AccountBinding {
    pub fn conversation_key(&self) -> String {
        Lane::ClaudeCode.conversation_key(&self.native_session_id)
    }
}

/// Not cloneable or serializable. Bytes stay private to this seam so diagnostic
/// and persistence code cannot read them; HTTP construction makes sensitive copies.
pub struct SecretBytes(Box<[u8]>);

impl SecretBytes {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(bytes.into_boxed_slice())
    }

    fn bytes(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for SecretBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretBytes([REDACTED])")
    }
}

impl Drop for SecretBytes {
    fn drop(&mut self) {
        self.0.fill(0);
        // Keep the scrub observable without unsafe code. This is best effort, not
        // a promise to erase copies made by the HTTP library or the allocator.
        std::hint::black_box(&mut self.0);
    }
}

#[derive(Debug)]
pub struct CredentialLease {
    pub credential_id: String,
    pub account_id: String,
    pub auth_kind: AuthKind,
    pub record_version: u64,
    pub expires_at_ms: Option<u64>,
    pub authorized_at_ms: u64,
    pub secret: SecretBytes,
}

impl CredentialLease {
    pub fn min_ttl_ms(header_timeout_ms: u64) -> u64 {
        600_000.max(header_timeout_ms.saturating_add(60_000))
    }

    pub fn usable_at(&self, now_ms: u64, header_timeout_ms: u64) -> bool {
        let margin = 300_000.max(header_timeout_ms.saturating_add(60_000));
        self.authorized_at_ms <= now_ms
            && now_ms - self.authorized_at_ms < AUTHORIZATION_TTL_MS
            && match self.expires_at_ms {
                Some(expiry) => expiry > now_ms.saturating_add(margin),
                None => self.auth_kind == AuthKind::AnthropicApiKey,
            }
    }
}

/// Fixed reasons keep errors printable without exposing vault responses or tokens.
/// Transport adapters must discard source error text when choosing a reason.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CredentialError {
    InvalidRegistration,
    RegistrationConflict,
    OwnerMismatch,
    IdentityMismatch,
    RegistrationExpired,
    DummyWithoutRegistration,
    Unavailable,
    Connectivity,
    NotFound,
    NeedsReauth,
    CorruptRecord,
    AccountMismatch,
    FreshnessUnsatisfied,
    InvalidHeader,
    UnsupportedVersion,
    UnverifiedNativeShape,
    AllAccountsLimited,
    RoutingDenied,
    UnsafeReplay,
    StaleGeneration,
    VersionUnchanged,
    StaticKeyRejected,
    AuthRetryExhausted,
    AdmissionRefused,
    AdmissionTimeout,
    /// A request reached a registration of the other lane.
    LaneMismatch,
    /// A Codex registration was asked to bind a second thread, or a thread that
    /// another registration already holds.
    ThreadBindingConflict,
    /// A Codex `session-id` longer than the accepted bound. Refused, never shortened.
    SessionIdOverlong,
    /// A Codex request failed the request gate: identity pair, auth-header shape,
    /// request kind, chaining fields or model.
    CodexRequestRefused,
    /// Every eligible ChatGPT account is walled and there is no backend 429 to relay.
    ChatGptAccountsExhausted,
    /// The backend's 401 came from its own side rather than our credential, so the
    /// credential is not reported and the turn fails as transient.
    UpstreamTransient,
}

impl CredentialError {
    pub fn public_reason(self) -> &'static str {
        // Every variant is listed so a new refusal cannot inherit the generic reason silently.
        match self {
            Self::UnverifiedNativeShape => "unverified_native_shape",
            Self::InvalidRegistration
            | Self::RegistrationConflict
            | Self::OwnerMismatch
            | Self::IdentityMismatch
            | Self::RegistrationExpired
            | Self::DummyWithoutRegistration
            | Self::Unavailable
            | Self::Connectivity
            | Self::NotFound
            | Self::NeedsReauth
            | Self::CorruptRecord
            | Self::AccountMismatch
            | Self::FreshnessUnsatisfied
            | Self::InvalidHeader
            | Self::UnsupportedVersion
            | Self::AllAccountsLimited
            | Self::RoutingDenied
            | Self::UnsafeReplay
            | Self::StaleGeneration
            | Self::VersionUnchanged
            | Self::StaticKeyRejected
            | Self::AuthRetryExhausted
            | Self::AdmissionRefused
            | Self::AdmissionTimeout
            | Self::LaneMismatch
            | Self::ThreadBindingConflict => "upstream_credential_unavailable",
            Self::SessionIdOverlong | Self::CodexRequestRefused => "codex_request_refused",
            Self::ChatGptAccountsExhausted => "chatgpt_accounts_exhausted",
            Self::UpstreamTransient => "upstream_transient",
        }
    }

    pub fn http_status(self) -> u16 {
        503
    }
}

impl fmt::Display for CredentialError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.public_reason())
    }
}

impl std::error::Error for CredentialError {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthFailureReport {
    pub credential_id: String,
    pub record_version: u64,
    pub provider_status: u16,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttemptClassification {
    Success,
    AccountLimit { reset_at_ms: Option<u64> },
    RateLimited,
    ShapeEnforcement,
    AuthenticationFailure,
    Overload,
    TransportFailure,
}

/// The provider policy must distinguish account exhaustion from ordinary throttling
/// and prompt-shape rejection using quota evidence, not HTTP 429 alone.
pub trait LimitClassifier: Send + Sync {
    fn classify(&self, kind: AuthKind, status: u16, headers: &HeaderMap) -> AttemptClassification;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReportKind {
    AdmissionStarted,
    Attempt,
    AccountLimitExhausted,
    RunFinished,
}

/// Copy the account and generation used for the attempt, not the session's later
/// binding after an account switch. The reporting adapter separately extracts
/// approved quota data; raw headers and response bodies cannot enter this record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttemptReport {
    pub event_id: String,
    pub admission_id: String,
    pub binding: AccountBinding,
    pub kind: ReportKind,
    pub classification: AttemptClassification,
    pub observed_at_ms: u64,
}

#[async_trait]
pub trait CredentialProvider: Send + Sync {
    /// thalamus-module supplies Anthropic auth and beta rules from the shared
    /// policy library; thalamus-core need not depend on that library or subc.
    fn auth_header_rules(&self, kind: AuthKind) -> AuthHeaderRules {
        match kind {
            AuthKind::AnthropicOAuth => AuthHeaderRules {
                name: "authorization",
                prefix: "Bearer ",
                x_app: Some("cli"),
            },
            AuthKind::AnthropicApiKey => AuthHeaderRules {
                name: "x-api-key",
                prefix: "",
                x_app: None,
            },
        }
    }

    fn merge_beta_headers(
        &self,
        headers: &mut HeaderMap,
        additional: &[&str],
        kind: AuthKind,
    ) -> Result<(), CredentialError> {
        merge_betas(headers, additional, kind)
    }

    async fn roster(&self) -> Result<Vec<AccountCandidate>, CredentialError>;
    async fn get_scoped(
        &self,
        credential_id: &str,
        min_ttl_ms: u64,
    ) -> Result<CredentialLease, CredentialError>;
    async fn report_auth_failure(&self, report: AuthFailureReport) -> Result<(), CredentialError>;
}

pub struct AuthHeaderRules {
    pub name: &'static str,
    pub prefix: &'static str,
    pub x_app: Option<&'static str>,
}

#[async_trait]
pub trait AccountRouter: Send + Sync {
    async fn select(
        &self,
        conversation_key: &str,
        model: &str,
        candidates: &[AccountCandidate],
    ) -> Result<String, CredentialError>;
    /// Recover the selected session-to-account binding's persisted generation
    /// after restart. In-memory routers use the registry's proposed generation.
    async fn selected_generation(
        &self,
        _conversation_key: &str,
        proposed: u64,
    ) -> Result<u64, CredentialError> {
        Ok(proposed)
    }
    async fn observe(&self, report: AttemptReport) -> Result<(), CredentialError>;
}

/// Validate the exact outbound bytes against native CLI identity-prefix fixtures.
/// Finding identity text elsewhere in the body, or inserting a different runner's
/// generated prompt, does not prove Claude Code's authored block order is valid.
pub trait NativeShapeGate: Send + Sync {
    fn validate(&self, auth_kind: AuthKind, body: &[u8]) -> Result<(), CredentialError>;

    fn validate_cross_account_replay(
        &self,
        _from: &AccountBinding,
        _to: &AccountBinding,
        _body: &[u8],
    ) -> Result<(), CredentialError> {
        Err(CredentialError::UnsafeReplay)
    }
}

pub struct RejectUnverifiedShape;

impl NativeShapeGate for RejectUnverifiedShape {
    fn validate(&self, kind: AuthKind, _body: &[u8]) -> Result<(), CredentialError> {
        match kind {
            AuthKind::AnthropicOAuth => Err(CredentialError::UnverifiedNativeShape),
            AuthKind::AnthropicApiKey => Ok(()),
        }
    }
}

/// The owner is taken from an attested RPC envelope, not deserialized request data.
/// Source/provider/harness are fixed by this native-Anthropic registration type.
pub struct Registration {
    pub owner: String,
    pub instance_token: SecretBytes,
    pub native_session_id: String,
    pub model: String,
    pub lifetime_ms: u64,
    pub pool: AccountPool,
}

impl fmt::Debug for Registration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Registration")
            .field("native_session_id", &self.native_session_id)
            .field("pool", &self.pool)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub struct RegistrationReceipt {
    pub binding: AccountBinding,
    pub expires_at_ms: u64,
}

/// The guard serializes head/subagent requests and survives retries and streaming.
pub struct RegisteredRequest {
    guard: tokio::sync::OwnedMutexGuard<registry::SessionState>,
    registration: Arc<registry::RegistrationState>,
    headers: HeaderMap,
    auth_retry_used: bool,
    clock: Arc<dyn Clock>,
    header_timeout_ms: u64,
    body_digest: [u8; 32],
    path_digest: [u8; 32],
}

impl RegisteredRequest {
    pub fn binding(&self) -> &AccountBinding {
        &self.guard.binding
    }

    /// Only the outbound builder should consume these sensitive values.
    pub fn headers(&self) -> Result<&HeaderMap, CredentialError> {
        let now = self.clock.now_ms();
        if self.registration.revoked() || now >= self.registration.expires_at_ms() {
            return Err(CredentialError::RegistrationExpired);
        }
        if !self
            .guard
            .lease
            .as_ref()
            .is_some_and(|lease| lease.usable_at(now, self.header_timeout_ms))
        {
            return Err(CredentialError::Unavailable);
        }
        Ok(&self.headers)
    }
}

impl fmt::Debug for RegisteredRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegisteredRequest")
            .field("binding", self.binding())
            .finish_non_exhaustive()
    }
}

/// A Codex launch registered before spawn. Codex picks its thread id only after it
/// starts, so the registration carries no session id: the thread is bound later with
/// `MemoryInstanceRegistry::bind_thread`, and model traffic waits until both the
/// binding and the admission report have arrived. The owner comes from the attested
/// RPC envelope, as for [`Registration`].
pub struct CodexRegistration {
    pub owner: String,
    pub instance_token: SecretBytes,
    pub model: String,
    pub lifetime_ms: u64,
    pub pool: CodexAccountPool,
}

impl fmt::Debug for CodexRegistration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CodexRegistration")
            .field("model", &self.model)
            .field("pool", &self.pool)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct CodexRegistrationReceipt {
    pub expires_at_ms: u64,
}

/// An admitted Codex request. Like [`RegisteredRequest`], it holds the session lock
/// so one thread's requests are served one at a time through their terminal
/// response; callers keep it through retries and streaming. It carries no
/// credential: the account lease and outbound headers are attached by the route
/// using [`assemble_codex_headers`].
pub struct CodexRequest {
    // Held only to serialize the thread's requests; dropping the request releases it.
    _session: tokio::sync::OwnedMutexGuard<registry::CodexSession>,
    registration: Arc<registry::RegistrationState>,
    thread_id: String,
    model: String,
    pool: CodexAccountPool,
    clock: Arc<dyn Clock>,
}

impl CodexRequest {
    pub fn thread_id(&self) -> &str {
        &self.thread_id
    }

    pub fn conversation_key(&self) -> String {
        Lane::Codex.conversation_key(&self.thread_id)
    }

    /// The model the launch registered; the request gate requires the body to name it.
    pub fn model(&self) -> &str {
        &self.model
    }

    pub fn pool(&self) -> CodexAccountPool {
        self.pool
    }

    /// Refuse once the registration has expired or been revoked, including while
    /// this request held the session lock.
    pub fn ensure_live(&self) -> Result<(), CredentialError> {
        if self.registration.revoked() || self.clock.now_ms() >= self.registration.expires_at_ms() {
            return Err(CredentialError::RegistrationExpired);
        }
        Ok(())
    }
}

impl fmt::Debug for CodexRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CodexRequest")
            .field("thread_id", &self.thread_id)
            .finish_non_exhaustive()
    }
}

/// What the Codex route attaches to one admitted request: the ChatGPT access token
/// and the account it belongs to, sent upstream as `authorization: Bearer <token>`
/// and `chatgpt-account-id`. Never cloneable or printable; the token is scrubbed on
/// drop like every other secret in this seam.
pub struct CodexAccess {
    pub access_token: SecretBytes,
    pub account_id: String,
}

impl CodexAccess {
    pub fn copy_for_dispatch(&self) -> Self {
        Self {
            access_token: SecretBytes::new(self.access_token.bytes().to_vec()),
            account_id: self.account_id.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodexCandidate {
    pub credential_id: String,
    pub account_id: String,
    pub plan_tier: Option<String>,
}

#[derive(Debug)]
pub struct CodexLease {
    pub access: CodexAccess,
    pub credential_id: String,
    pub record_version: u64,
    pub expires_at_ms: u64,
    pub authorized_at_ms: u64,
}

impl CodexLease {
    pub fn usable_at(&self, now: u64, header_timeout_ms: u64) -> bool {
        now >= self.authorized_at_ms
            && now - self.authorized_at_ms < AUTHORIZATION_TTL_MS
            && self.expires_at_ms
                > now.saturating_add(300_000.max(header_timeout_ms.saturating_add(60_000)))
    }
}

/// Release gate G2 forbids replaying one account's reasoning ciphertext on another.
/// Open it only after an operator-approved live test proves the backend accepts
/// both that ciphertext and the original account's echoed turn-state header.
pub const G2_CROSS_ACCOUNT_REPLAY_ENABLED: bool = false;

pub fn validate_codex_cross_account_replay(body: &[u8]) -> Result<(), CredentialError> {
    fn ciphertext(value: &serde_json::Value) -> bool {
        match value {
            serde_json::Value::Object(fields) => {
                fields.contains_key("encrypted_content") || fields.values().any(ciphertext)
            }
            serde_json::Value::Array(items) => items.iter().any(ciphertext),
            _ => false,
        }
    }
    let value = serde_json::from_slice(body).map_err(|_| CredentialError::UnsafeReplay)?;
    if !G2_CROSS_ACCOUNT_REPLAY_ENABLED && ciphertext(&value) {
        return Err(CredentialError::UnsafeReplay);
    }
    Ok(())
}

/// One admitted provider attempt and its bounded retries. Only rejected, fully read
/// error bodies reach policy; successful SSE is observed incrementally, never held.
#[async_trait]
pub trait CodexDispatch: Send + Sync {
    fn access(&self) -> Result<CodexAccess, CredentialError>;
    async fn response(
        &mut self,
        _status: u16,
        _headers: &HeaderMap,
        _error_body: Option<&[u8]>,
    ) -> Result<bool, CredentialError> {
        Ok(false)
    }
    fn stream_chunk(&mut self, _bytes: &[u8]) {}
}

struct StaticCodexDispatch(CodexAccess);
#[async_trait]
impl CodexDispatch for StaticCodexDispatch {
    fn access(&self) -> Result<CodexAccess, CredentialError> {
        Ok(self.0.copy_for_dispatch())
    }
}

impl fmt::Debug for CodexAccess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CodexAccess").finish_non_exhaustive()
    }
}

/// Where the Codex route gets the credential for an admitted request. Choosing the
/// thread's ChatGPT account and reading its lease belong to the module, which
/// implements this; the route only attaches what it returns. Failures use the fixed
/// reasons of [`CredentialError`] and never carry vault text.
#[async_trait]
pub trait CodexCredentialSource: Send + Sync {
    async fn access(&self, request: &CodexRequest) -> Result<CodexAccess, CredentialError>;
    async fn begin(
        &self,
        request: &CodexRequest,
        _body: &[u8],
    ) -> Result<Box<dyn CodexDispatch>, CredentialError> {
        Ok(Box::new(StaticCodexDispatch(self.access(request).await?)))
    }
    async fn warm_registration(&self, _key: &str, _model: &str) -> Result<(), CredentialError> {
        Ok(())
    }
    async fn bind_registration(
        &self,
        _key: &str,
        _thread_key: &str,
        _model: &str,
    ) -> Result<(), CredentialError> {
        Ok(())
    }
}

pub enum RequestPlan {
    Passthrough(HeaderMap),
    Registered(RegisteredRequest),
    Refused(CredentialError),
}

impl fmt::Debug for RequestPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Passthrough(_) => f.write_str("Passthrough([REDACTED])"),
            Self::Registered(request) => request.fmt(f),
            Self::Refused(error) => f.debug_tuple("Refused").field(error).finish(),
        }
    }
}

pub struct OutboundRequest<'a> {
    pub headers: &'a HeaderMap,
    pub path: &'a str,
    pub body: &'a [u8],
    /// Includes tokens proposed by `thinking_binding::BindingControl`. The final
    /// merger unions them with client beta lines so auth never erases a feature.
    pub additional_betas: &'a [&'a str],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplaySafety {
    RejectedBeforeDelivery,
    PartialOrAmbiguous,
}

#[async_trait]
pub trait InstanceRegistry: Send + Sync {
    async fn register(
        &self,
        registration: Registration,
    ) -> Result<RegistrationReceipt, CredentialError>;
    /// The module verifies the caller is the registering owner, who must confirm
    /// the registered Claude Code process has stopped before releasing ownership.
    async fn unregister(&self, owner: &str, instance_token: &[u8]) -> Result<(), CredentialError>;
    async fn prepare(&self, request: OutboundRequest<'_>) -> RequestPlan;
}

pub struct RegistryServices {
    pub clock: Arc<dyn Clock>,
    pub credentials: Arc<dyn CredentialProvider>,
    pub router: Arc<dyn AccountRouter>,
    pub shape: Arc<dyn NativeShapeGate>,
    pub header_timeout_ms: u64,
}

/// Routing reserves capacity for one provider request; the separate Claustrum
/// lease authorizes use of its credential. A dispatch keeps that reservation until
/// the response ends. Implementations observe only quota headers and finish on
/// drop, including local failures before any response arrives.
pub trait CredentialDispatch: Send + Sync {
    fn observe(&mut self, status: u16, headers: &HeaderMap);
}

#[async_trait]
pub trait CredentialDispatchProvider: Send + Sync {
    async fn admit(
        &self,
        binding: &AccountBinding,
        model: &str,
        input_bytes: u64,
    ) -> Result<Box<dyn CredentialDispatch>, CredentialError>;
}

pub struct GatewayCredentials {
    pub registry: Arc<MemoryInstanceRegistry>,
    pub dispatch: Arc<dyn CredentialDispatchProvider>,
}
