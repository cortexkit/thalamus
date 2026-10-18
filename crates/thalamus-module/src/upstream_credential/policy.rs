use cortexkit_anthropic_policy as policy;
use hyper::{header::HeaderValue, HeaderMap};
use std::{
    collections::BTreeMap,
    time::{Duration, UNIX_EPOCH},
};
use thalamus_core::upstream_credential::{
    AttemptClassification, AuthHeaderRules, AuthKind, CredentialError, LimitClassifier,
};

fn auth(kind: AuthKind) -> policy::AuthKind {
    match kind {
        AuthKind::AnthropicOAuth => policy::AuthKind::OAuth,
        AuthKind::AnthropicApiKey => policy::AuthKind::ApiKey,
    }
}

pub fn header_rules(kind: AuthKind) -> AuthHeaderRules {
    let rules = policy::header_policy(auth(kind), policy::Features::default());
    AuthHeaderRules {
        name: rules.credential.name,
        prefix: rules.credential.prefix,
        x_app: rules.x_app,
    }
}

pub fn merge_betas(
    headers: &mut HeaderMap,
    additional: &[&str],
    kind: AuthKind,
) -> Result<(), CredentialError> {
    let mut lines = headers
        .get_all("anthropic-beta")
        .iter()
        .map(|value| value.to_str().map_err(|_| CredentialError::InvalidHeader))
        .collect::<Result<Vec<_>, _>>()?;
    lines.extend_from_slice(additional);
    let required = policy::header_policy(auth(kind), policy::Features::default());
    if let Some(beta) = required.beta.as_deref() {
        lines.push(beta);
    }
    let mut merged =
        policy::merge_beta_headers(lines).map_err(|_| CredentialError::InvalidHeader)?;
    if kind == AuthKind::AnthropicApiKey {
        merged = policy::remove_beta_token([&merged], policy::OAUTH_BETA)
            .map_err(|_| CredentialError::InvalidHeader)?;
    }
    headers.remove("anthropic-beta");
    if !merged.is_empty() {
        headers.insert(
            "anthropic-beta",
            HeaderValue::from_str(&merged).map_err(|_| CredentialError::InvalidHeader)?,
        );
    }
    Ok(())
}

/// Report numeric quota values and only the enumerated status/window names.
/// Arbitrary unified headers could echo credentials; they are not quota evidence.
pub fn quota_headers(headers: &HeaderMap) -> BTreeMap<String, String> {
    let mut quota = policy::collect_unified_quota_headers(
        headers
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_bytes())),
    );
    quota.retain(|name, value| {
        if value.len() > 64 {
            return false;
        }
        match name.as_str() {
            "anthropic-ratelimit-unified-5h-utilization"
            | "anthropic-ratelimit-unified-7d-utilization" => value
                .parse::<f64>()
                .is_ok_and(|n| n.is_finite() && n >= 0.0),
            "anthropic-ratelimit-unified-reset"
            | "anthropic-ratelimit-unified-5h-reset"
            | "anthropic-ratelimit-unified-7d-reset" => value.parse::<u64>().is_ok(),
            "anthropic-ratelimit-unified-status" => {
                matches!(value.as_str(), "allowed" | "allowed_warning" | "rejected")
            }
            "anthropic-ratelimit-unified-representative-claim" => {
                matches!(value.as_str(), "five_hour" | "seven_day" | "5h" | "7d")
            }
            _ => false,
        }
    });
    quota
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameOrigin {
    Upstream,
    Local,
}

pub fn confirmed_fence(
    origin: FrameOrigin,
    quota: &BTreeMap<String, String>,
) -> Option<Option<u64>> {
    if origin != FrameOrigin::Upstream {
        return None;
    }
    let mut exhausted = false;
    let mut reset: Option<u64> = Some(0);
    for window in ["5h", "7d"] {
        let prefix = format!("anthropic-ratelimit-unified-{window}");
        if quota
            .get(&format!("{prefix}-utilization"))
            .and_then(|v| v.parse::<f64>().ok())
            .is_some_and(|v| v.is_finite() && v >= 1.0)
        {
            exhausted = true;
            let next = quota
                .get(&format!("{prefix}-reset"))
                .and_then(|v| v.parse::<u64>().ok())
                .map(|v| v.saturating_mul(1000));
            reset = match (reset, next) {
                (Some(a), Some(b)) => Some(a.max(b)),
                _ => None,
            };
        }
    }
    exhausted.then_some(reset)
}

pub struct AnthropicPolicy;
impl AnthropicPolicy {
    pub fn classify_response(
        kind: AuthKind,
        status: u16,
        headers: &HeaderMap,
        body: &str,
        now_ms: u64,
    ) -> AttemptClassification {
        let limit = policy::classify_account_limit_exhausted(
            status,
            headers
                .iter()
                .filter_map(|(n, v)| v.to_str().ok().map(|v| (n.as_str(), v))),
            body,
            UNIX_EPOCH + Duration::from_millis(now_ms),
        );
        if let Some(limit) = limit {
            return AttemptClassification::AccountLimit {
                reset_at_ms: limit.resets_at_ms,
            };
        }
        if kind == AuthKind::AnthropicApiKey
            && status == 400
            && policy::credit_balance_exhausted(body)
        {
            return AttemptClassification::AccountLimit { reset_at_ms: None };
        }
        match status {
            200..=299 => AttemptClassification::Success,
            401 => AttemptClassification::AuthenticationFailure,
            429 => AttemptClassification::RateLimited,
            529 | 503 => AttemptClassification::Overload,
            _ => AttemptClassification::ShapeEnforcement,
        }
    }
}
impl LimitClassifier for AnthropicPolicy {
    fn classify(&self, kind: AuthKind, status: u16, headers: &HeaderMap) -> AttemptClassification {
        Self::classify_response(kind, status, headers, "", super::WallClock.now_ms())
    }
}
use thalamus_core::upstream_credential::Clock;

use cortexkit_chatgpt_policy::Classification as ChatGptClassification;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use thalamus_core::upstream_credential::{
    CodexAccess, CodexCredentialSource, CodexDispatch, CodexLease, CodexRequest,
};

#[derive(Default)]
struct CodexCounters {
    rereads: AtomicU64,
    replay_refusals: AtomicU64,
    dropped: AtomicU64,
}
#[derive(Clone)]
pub struct CodexClient {
    vault: Arc<super::vault::VaultClient>,
    routing: Arc<super::routing::RoutingClient>,
    clock: Arc<dyn Clock>,
    header_timeout_ms: u64,
    counters: Arc<CodexCounters>,
}
impl CodexClient {
    pub fn new(
        vault: Arc<super::vault::VaultClient>,
        routing: Arc<super::routing::RoutingClient>,
        clock: Arc<dyn Clock>,
        header_timeout_ms: u64,
    ) -> Self {
        Self {
            vault,
            routing,
            clock,
            header_timeout_ms,
            counters: Arc::default(),
        }
    }
    pub async fn status(&self) -> serde_json::Value {
        let (rows, _) = self.vault.codex_roster(false).await.unwrap_or_default();
        let walls = self.routing.codex_walls().await;
        serde_json::json!({"roster_size":rows.len(), "accounts":rows.iter().map(|row| serde_json::json!({"account_id":row.account_id,"plan_tier":row.plan_tier,"walled":walls.contains_key(&row.account_id),"resets_at_ms":walls.get(&row.account_id)})).collect::<Vec<_>>(), "health_gaps":self.vault.codex_health_gaps().await,
            "auth_rereads":self.counters.rereads.load(Ordering::Relaxed), "replay_refusals":self.counters.replay_refusals.load(Ordering::Relaxed), "dropped_observations":self.counters.dropped.load(Ordering::Relaxed)+self.routing.dropped_reports()})
    }
    pub async fn begin_conversation(
        &self,
        key: &str,
        model: &str,
        body: &[u8],
    ) -> Result<Box<dyn CodexDispatch>, CredentialError> {
        let replay_safe = self.routing.codex_replay_safe(key, body).await?;
        let binding = self
            .routing
            .codex_admit(key, model, body.len() as u64, replay_safe)
            .await?;
        let lease = self.vault.codex_read(&binding.credential_id, false).await?;
        if lease.access.account_id != binding.account_id {
            return Err(CredentialError::AccountMismatch);
        }
        let (rows, _) = self.vault.codex_roster(false).await?;
        Ok(Box::new(ChatGptDispatch {
            client: self.clone(),
            binding,
            lease,
            model: model.to_owned(),
            input_bytes: body.len() as u64,
            replay_safe,
            auth_retry_used: false,
            attempts_left: rows.len().saturating_sub(1),
            deadline: tokio::time::Instant::now() + Duration::from_millis(self.header_timeout_ms),
            classification: ChatGptClassification::Other,
            stream: None,
        }))
    }
}
#[async_trait::async_trait]
impl CodexCredentialSource for CodexClient {
    async fn warm_registration(&self, key: &str, model: &str) -> Result<(), CredentialError> {
        let binding = self.routing.codex_admit(key, model, 1, false).await?;
        self.vault.codex_read(&binding.credential_id, false).await?;
        self.routing
            .codex_finish(&binding, ChatGptClassification::Other);
        Ok(())
    }
    async fn bind_registration(
        &self,
        key: &str,
        thread_key: &str,
        model: &str,
    ) -> Result<(), CredentialError> {
        let binding = self.routing.codex_bind_warm(key, thread_key, model).await?;
        self.vault.codex_read(&binding.credential_id, false).await?;
        self.routing
            .codex_finish(&binding, ChatGptClassification::Other);
        Ok(())
    }
    async fn access(&self, request: &CodexRequest) -> Result<CodexAccess, CredentialError> {
        request.ensure_live()?;
        let dispatch = self
            .begin_conversation(&request.conversation_key(), request.model(), b"{}")
            .await?;
        dispatch.access()
    }
    async fn begin(
        &self,
        request: &CodexRequest,
        body: &[u8],
    ) -> Result<Box<dyn CodexDispatch>, CredentialError> {
        request.ensure_live()?;
        self.begin_conversation(&request.conversation_key(), request.model(), body)
            .await
    }
}
struct ChatGptDispatch {
    client: CodexClient,
    binding: super::wire::CodexBinding,
    lease: CodexLease,
    model: String,
    input_bytes: u64,
    replay_safe: bool,
    auth_retry_used: bool,
    attempts_left: usize,
    deadline: tokio::time::Instant,
    classification: ChatGptClassification,
    stream: Option<tokio::sync::mpsc::Sender<Vec<u8>>>,
}
pub fn chatgpt_quota_headers(headers: &HeaderMap) -> std::collections::BTreeMap<String, String> {
    use cortexkit_chatgpt_policy::QuotaHeader as Q;
    cortexkit_chatgpt_policy::quota_headers(
        headers
            .iter()
            .filter_map(|(k, v)| v.to_str().ok().map(|v| (k.as_str(), v))),
    )
    .into_iter()
    .filter(|(k, v)| match k {
        Q::CreditsHasCredits | Q::CreditsUnlimited => matches!(v.as_str(), "true" | "false"),
        Q::PrimaryResetAt
        | Q::SecondaryResetAt
        | Q::PrimaryWindowMinutes
        | Q::SecondaryWindowMinutes => v.parse::<u64>().is_ok(),
        Q::PrimaryUsedPercent | Q::SecondaryUsedPercent | Q::CreditsBalance => {
            v.parse::<f64>().is_ok_and(|n| n.is_finite() && n >= 0.0)
        }
        Q::ActiveLimit => matches!(v.as_str(), "codex" | "primary" | "secondary"),
        Q::RateLimitReachedType => matches!(
            v.as_str(),
            "primary" | "secondary" | "primary_and_secondary"
        ),
    })
    .map(|(k, v)| (k.name().to_owned(), v))
    .collect()
}
#[async_trait::async_trait]
impl CodexDispatch for ChatGptDispatch {
    fn access(&self) -> Result<CodexAccess, CredentialError> {
        if !self
            .lease
            .usable_at(self.client.clock.now_ms(), self.client.header_timeout_ms)
        {
            return Err(CredentialError::Unavailable);
        }
        Ok(self.lease.access.copy_for_dispatch())
    }
    async fn response(
        &mut self,
        status: u16,
        headers: &HeaderMap,
        error_body: Option<&[u8]>,
    ) -> Result<bool, CredentialError> {
        let now = UNIX_EPOCH + Duration::from_millis(self.client.clock.now_ms());
        let classification = error_body
            .and_then(|b| std::str::from_utf8(b).ok())
            .map(|body| {
                cortexkit_chatgpt_policy::classify_response(
                    status,
                    headers
                        .iter()
                        .filter_map(|(k, v)| v.to_str().ok().map(|v| (k.as_str(), v))),
                    body,
                    now,
                )
            })
            .unwrap_or(ChatGptClassification::Other);
        self.classification = classification;
        let quota = chatgpt_quota_headers(headers);
        self.client
            .routing
            .codex_observe(&self.binding, quota, classification)
            .await?;
        match classification {
            ChatGptClassification::UpstreamKeyRejection => {
                return Err(CredentialError::UpstreamTransient)
            }
            ChatGptClassification::AuthFailure if status == 401 => {
                if self.auth_retry_used {
                    self.client
                        .vault
                        .codex_reject(&self.binding.credential_id, self.lease.record_version)
                        .await;
                    return Err(CredentialError::Unavailable);
                }
                self.auth_retry_used = true;
                self.client.counters.rereads.fetch_add(1, Ordering::Relaxed);
                self.client
                    .vault
                    .codex_auth_failure(&self.binding.credential_id, self.lease.record_version)
                    .await?;
                let fresh = self
                    .client
                    .vault
                    .codex_read(&self.binding.credential_id, true)
                    .await?;
                if fresh.record_version <= self.lease.record_version
                    || fresh.access.account_id != self.binding.account_id
                {
                    return Err(CredentialError::Unavailable);
                }
                self.lease = fresh;
                if tokio::time::Instant::now() >= self.deadline {
                    return Err(CredentialError::Unavailable);
                }
                return Ok(true);
            }
            ChatGptClassification::AccountLimitExhausted { .. }
            | ChatGptClassification::UsageNotIncluded => {
                if !self.replay_safe {
                    self.client
                        .counters
                        .replay_refusals
                        .fetch_add(1, Ordering::Relaxed);
                    return Ok(false);
                }
                if self.attempts_left == 0 || tokio::time::Instant::now() >= self.deadline {
                    return Ok(false);
                }
                self.attempts_left -= 1;
                let next = match self
                    .client
                    .routing
                    .codex_admit(
                        &self.binding.conversation_key,
                        &self.model,
                        self.input_bytes,
                        true,
                    )
                    .await
                {
                    Ok(next) => next,
                    Err(_) => return Ok(false),
                };
                self.client
                    .routing
                    .codex_finish(&self.binding, classification);
                self.binding = next;
                self.lease = match self
                    .client
                    .vault
                    .codex_read(&self.binding.credential_id, false)
                    .await
                {
                    Ok(lease) => lease,
                    Err(_) => return Ok(false),
                };
                if self.lease.access.account_id != self.binding.account_id {
                    return Err(CredentialError::AccountMismatch);
                }
                return Ok(true);
            }
            _ => {}
        }
        if (200..300).contains(&status) {
            self.stream = Some(stream_observer(self.client.clone(), self.binding.clone()));
        }
        if status == 401 {
            return Err(CredentialError::Unavailable);
        }
        Ok(false)
    }
    fn stream_chunk(&mut self, bytes: &[u8]) {
        if let Some(sender) = &self.stream {
            if sender.try_send(bytes.to_vec()).is_err() {
                self.client.counters.dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}
impl Drop for ChatGptDispatch {
    fn drop(&mut self) {
        if self.stream.take().is_none() {
            self.client
                .routing
                .codex_finish(&self.binding, self.classification);
        }
    }
}
fn stream_observer(
    client: CodexClient,
    binding: super::wire::CodexBinding,
) -> tokio::sync::mpsc::Sender<Vec<u8>> {
    let (sender, mut receiver) = tokio::sync::mpsc::channel::<Vec<u8>>(8);
    tokio::spawn(async move {
        let mut line = Vec::new();
        let mut oversized = false;
        let mut terminal = ChatGptClassification::Other;
        while let Some(bytes) = receiver.recv().await {
            for byte in bytes {
                if byte == b'\n' {
                    if !oversized {
                        if let Some(data) = line.strip_prefix(b"data:") {
                            if let Ok(event) = serde_json::from_slice::<serde_json::Value>(data) {
                                let classification =
                                    cortexkit_chatgpt_policy::classify_stream_failure(&event);
                                if matches!(
                                    classification,
                                    ChatGptClassification::AccountLimitExhausted { .. }
                                        | ChatGptClassification::UsageNotIncluded
                                ) {
                                    terminal = classification;
                                    let _ = client
                                        .routing
                                        .codex_observe(&binding, Default::default(), classification)
                                        .await;
                                }
                            }
                        }
                    }
                    line.clear();
                    oversized = false;
                } else if line.len() < 65_536 {
                    line.push(byte);
                } else {
                    oversized = true;
                }
            }
        }
        client.routing.codex_finish(&binding, terminal);
    });
    sender
}
