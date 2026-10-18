use async_trait::async_trait;
use cortexkit_claustrum_client::{
    CredentialErrorClass, CredentialResolver, CredentialResolverError, ListedCredential,
    ResolvedCredential,
};
use hyper::HeaderMap;
use std::{collections::HashMap, sync::Arc, time::Duration};
use thalamus_core::upstream_credential::{
    AccountCandidate, AuthFailureReport, AuthHeaderRules, AuthKind, Clock, CredentialError,
    CredentialLease, CredentialProvider, NativeProtocol, RefreshAdapter, SecretBytes,
    VAULT_BUDGET_MS,
};
use tokio::sync::Mutex;

struct Roster {
    checked_at_ms: u64,
    candidates: Vec<AccountCandidate>,
    view: String,
    gaps: usize,
}
struct CachedLease {
    credential: ResolvedCredential,
    candidate: AccountCandidate,
    authorized_at_ms: u64,
}
impl CachedLease {
    fn lease(&self) -> Result<CredentialLease, CredentialError> {
        Ok(CredentialLease {
            credential_id: self.candidate.credential_id.clone(),
            account_id: self
                .credential
                .account_id
                .clone()
                .ok_or(CredentialError::AccountMismatch)?,
            auth_kind: self.candidate.auth_kind,
            record_version: self
                .credential
                .record_version
                .parse()
                .map_err(|_| CredentialError::CorruptRecord)?,
            expires_at_ms: self
                .credential
                .expires_at_ms
                .map(u64::try_from)
                .transpose()
                .map_err(|_| CredentialError::CorruptRecord)?,
            authorized_at_ms: self.authorized_at_ms,
            secret: SecretBytes::new(self.credential.expose().to_vec()),
        })
    }
}
type LeaseSlot = Arc<Mutex<Option<CachedLease>>>;

/// Locks serialize renewal per credential, not per session. Vault failures never
/// move an account or extend the last successful authorization timestamp.
pub struct VaultClient {
    resolver: Arc<dyn CredentialResolver>,
    clock: Arc<dyn Clock>,
    allow_platform: bool,
    header_timeout_ms: u64,
    roster: Mutex<Option<Roster>>,
    leases: Mutex<HashMap<String, LeaseSlot>>,
    codex_listing: Option<Arc<dyn super::routing::RoutingTransport>>,
    codex_roster: Mutex<Option<CodexRoster>>,
    codex_leases: Mutex<HashMap<String, CodexLeaseSlot>>,
    codex_rejected: Mutex<HashMap<String, u64>>,
}
impl VaultClient {
    pub fn new(
        resolver: Arc<dyn CredentialResolver>,
        clock: Arc<dyn Clock>,
        allow_platform: bool,
        header_timeout_ms: u64,
    ) -> Self {
        Self {
            resolver,
            clock,
            allow_platform,
            header_timeout_ms,
            roster: Mutex::new(None),
            leases: Mutex::new(HashMap::new()),
            codex_listing: None,
            codex_roster: Mutex::new(None),
            codex_leases: Mutex::new(HashMap::new()),
            codex_rejected: Mutex::new(HashMap::new()),
        }
    }
    async fn slot(&self, id: &str) -> LeaseSlot {
        self.leases
            .lock()
            .await
            .entry(id.to_owned())
            .or_insert_with(|| Arc::new(Mutex::new(None)))
            .clone()
    }
    async fn refresh_roster(&self, force: bool) -> Result<Vec<AccountCandidate>, CredentialError> {
        let mut cache = self.roster.lock().await;
        let now = self.clock.now_ms();
        if !force {
            if let Some(roster) = cache
                .as_ref()
                .filter(|r| now >= r.checked_at_ms && now - r.checked_at_ms < 60_000)
            {
                return Ok(roster.candidates.clone());
            }
        }
        let listing = tokio::time::timeout(
            Duration::from_millis(VAULT_BUDGET_MS),
            self.resolver.list_scoped(),
        )
        .await
        .map_err(|_| CredentialError::Connectivity)?
        .map_err(safe_error)?;
        let mut candidates = Vec::new();
        let mut gaps = listing.undecodable_credentials.len() + listing.undecodable_grants.len();
        for row in listing.credentials {
            match candidate(row, self.allow_platform) {
                Some(row) => candidates.push(row),
                None => gaps += 1,
            }
        }
        candidates.sort_by(|a, b| a.credential_id.cmp(&b.credential_id));
        self.leases
            .lock()
            .await
            .retain(|id, _| candidates.iter().any(|c| &c.credential_id == id));
        *cache = Some(Roster {
            checked_at_ms: self.clock.now_ms(),
            candidates: candidates.clone(),
            view: listing.view,
            gaps,
        });
        Ok(candidates)
    }
    pub async fn view(&self) -> Result<String, CredentialError> {
        self.refresh_roster(false).await?;
        Ok(self
            .roster
            .lock()
            .await
            .as_ref()
            .ok_or(CredentialError::Unavailable)?
            .view
            .clone())
    }
    pub async fn health_gaps(&self) -> usize {
        self.roster.lock().await.as_ref().map_or(0, |r| r.gaps)
    }
    async fn read(
        &self,
        id: &str,
        min_ttl_ms: u64,
        force: bool,
    ) -> Result<CredentialLease, CredentialError> {
        let rows = self.refresh_roster(false).await?;
        let row = rows
            .into_iter()
            .find(|r| r.credential_id == id)
            .ok_or(CredentialError::NotFound)?;
        let slot = self.slot(id).await;
        let mut cache = slot.lock().await;
        let now = self.clock.now_ms();
        if !force {
            if let Some(cached) = cache.as_ref() {
                let lease = cached.lease()?;
                if cached.candidate == row
                    && lease.usable_at(now, self.header_timeout_ms)
                    && lease
                        .expires_at_ms
                        .is_none_or(|t| t >= now.saturating_add(min_ttl_ms))
                {
                    return Ok(lease);
                }
            }
        }
        let resolved = tokio::time::timeout(
            Duration::from_millis(VAULT_BUDGET_MS),
            self.resolver.get_scoped_with_min_ttl(id, min_ttl_ms),
        )
        .await;
        let credential = match resolved {
            Ok(Ok(value)) => value,
            error => {
                let error = match error {
                    Ok(Err(e)) => safe_error(e),
                    _ => CredentialError::Connectivity,
                };
                if error != CredentialError::Connectivity {
                    *cache = None;
                }
                return Err(error);
            }
        };
        *cache = None;
        if credential.account_id.as_ref() != row.account_id.as_ref()
            || credential
                .account_id
                .as_ref()
                .is_none_or(|id| id.is_empty())
        {
            *cache = None;
            return Err(CredentialError::AccountMismatch);
        }
        if credential.expose().is_empty() || !credential.expose().iter().all(u8::is_ascii_graphic) {
            *cache = None;
            return Err(CredentialError::InvalidHeader);
        }
        let fresh = CachedLease {
            credential,
            candidate: row,
            authorized_at_ms: self.clock.now_ms(),
        };
        let lease = fresh.lease()?;
        if !lease.usable_at(self.clock.now_ms(), self.header_timeout_ms)
            || lease
                .expires_at_ms
                .is_some_and(|t| t < self.clock.now_ms().saturating_add(min_ttl_ms))
        {
            *cache = None;
            return Err(CredentialError::FreshnessUnsatisfied);
        }
        *cache = Some(fresh);
        Ok(lease)
    }
    /// Weak ownership stops renewal when the opt-in client bundle is dropped.
    /// Early renewal leaves time for a bounded vault call before the 60s deadline.
    pub fn start_renewal(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(55));
            interval.tick().await;
            loop {
                interval.tick().await;
                let Some(client) = weak.upgrade() else {
                    break;
                };
                let _ = client.refresh_roster(true).await;
                let ids: Vec<_> = client.leases.lock().await.keys().cloned().collect();
                for id in ids {
                    let _ = client
                        .read(
                            &id,
                            CredentialLease::min_ttl_ms(client.header_timeout_ms),
                            true,
                        )
                        .await;
                }
                if client.codex_roster.lock().await.is_some() {
                    let _ = client.codex_roster(true).await;
                }
                let ids: Vec<_> = client.codex_leases.lock().await.keys().cloned().collect();
                for id in ids {
                    let _ = client.codex_read(&id, true).await;
                }
            }
        })
    }
}

fn candidate(row: ListedCredential, allow_platform: bool) -> Option<AccountCandidate> {
    let kind = match row.auth_method.as_deref() {
        Some("oauth")
            if row.categories.iter().any(|c| c == "anthropic-native")
                && row.refresh_adapter.as_deref() == Some("anthropic") =>
        {
            AuthKind::AnthropicOAuth
        }
        Some("apikey")
            if allow_platform
                && row.categories.iter().any(|c| c == "anthropic-platform")
                && row.provider_ids.iter().any(|p| p == "anthropic") =>
        {
            AuthKind::AnthropicApiKey
        }
        _ => return None,
    };
    if row.id.is_empty()
        || row.account_id.as_ref().is_none_or(|id| id.is_empty())
        || row.state != "active"
        || !row.operations.iter().any(|op| op == "read")
    {
        return None;
    }
    Some(AccountCandidate {
        credential_id: row.id,
        account_id: row.account_id,
        auth_kind: kind,
        protocol: NativeProtocol::Anthropic,
        refresh_adapter: if kind == AuthKind::AnthropicOAuth {
            RefreshAdapter::Anthropic
        } else {
            RefreshAdapter::None
        },
        active: true,
        can_read: true,
    })
}
fn safe_error(error: CredentialResolverError) -> CredentialError {
    match error.class {
        CredentialErrorClass::Transport | CredentialErrorClass::Transient => {
            CredentialError::Connectivity
        }
        CredentialErrorClass::CredentialAbsent => CredentialError::NotFound,
        CredentialErrorClass::AuthRequired => CredentialError::NeedsReauth,
        CredentialErrorClass::InvalidResponse => CredentialError::CorruptRecord,
        _ => CredentialError::Unavailable,
    }
}
#[async_trait]
impl CredentialProvider for VaultClient {
    fn auth_header_rules(&self, kind: AuthKind) -> AuthHeaderRules {
        super::policy::header_rules(kind)
    }
    fn merge_beta_headers(
        &self,
        headers: &mut HeaderMap,
        additional: &[&str],
        kind: AuthKind,
    ) -> Result<(), CredentialError> {
        super::policy::merge_betas(headers, additional, kind)
    }
    async fn roster(&self) -> Result<Vec<AccountCandidate>, CredentialError> {
        self.refresh_roster(false).await
    }
    async fn get_scoped(
        &self,
        credential_id: &str,
        min_ttl_ms: u64,
    ) -> Result<CredentialLease, CredentialError> {
        self.read(credential_id, min_ttl_ms, false).await
    }
    async fn report_auth_failure(&self, report: AuthFailureReport) -> Result<(), CredentialError> {
        if !matches!(report.provider_status, 401 | 403) {
            return Err(CredentialError::Unavailable);
        }
        // Invalidate even if reporting fails. A rejected lease cannot authorize
        // another send, and accepted feedback does not prove a newer token exists.
        *self.slot(&report.credential_id).await.lock().await = None;
        let accepted = tokio::time::timeout(
            Duration::from_millis(VAULT_BUDGET_MS),
            self.resolver.report_auth_failure(
                &report.credential_id,
                report.record_version,
                report.provider_status,
            ),
        )
        .await
        .map_err(|_| CredentialError::Connectivity)?
        .map_err(safe_error)?;
        if accepted {
            Ok(())
        } else {
            Err(CredentialError::Unavailable)
        }
    }
}

use thalamus_core::upstream_credential::{CodexAccess, CodexCandidate, CodexLease};
struct CodexRoster {
    checked_at_ms: u64,
    rows: Vec<CodexCandidate>,
    view: String,
    gaps: usize,
}
struct CodexCached {
    credential: ResolvedCredential,
    account_id: String,
    authorized_at_ms: u64,
    credential_id: String,
}
impl CodexCached {
    fn lease(&self) -> Result<CodexLease, CredentialError> {
        Ok(CodexLease {
            access: CodexAccess {
                access_token: SecretBytes::new(self.credential.expose().to_vec()),
                account_id: self.account_id.clone(),
            },
            credential_id: self.credential_id.clone(),
            record_version: self
                .credential
                .record_version
                .parse()
                .map_err(|_| CredentialError::CorruptRecord)?,
            expires_at_ms: self
                .credential
                .expires_at_ms
                .and_then(|t| u64::try_from(t).ok())
                .ok_or(CredentialError::FreshnessUnsatisfied)?,
            authorized_at_ms: self.authorized_at_ms,
        })
    }
}
type CodexLeaseSlot = Arc<Mutex<Option<CodexCached>>>;
impl VaultClient {
    pub fn with_codex_listing(
        mut self,
        transport: Arc<dyn super::routing::RoutingTransport>,
    ) -> Self {
        self.codex_listing = Some(transport);
        self
    }
    async fn codex_slot(&self, id: &str) -> CodexLeaseSlot {
        self.codex_leases
            .lock()
            .await
            .entry(id.to_owned())
            .or_insert_with(|| Arc::new(Mutex::new(None)))
            .clone()
    }
    /// The direct metadata call is needed because cortexkit-claustrum-client 0.2.0
    /// ListedCredential drops plan_tier (lib.rs:190–207). Move this call to the
    /// scoped client once a release preserves that list-only field.
    async fn list_codex_scoped(&self) -> Result<serde_json::Value, CredentialError> {
        let transport = self
            .codex_listing
            .as_ref()
            .ok_or(CredentialError::Unavailable)?;
        tokio::time::timeout(
            Duration::from_millis(VAULT_BUDGET_MS),
            transport.call(br#"{"method":"credential.list_scoped","params":{}}"#.to_vec()),
        )
        .await
        .map_err(|_| CredentialError::Connectivity)?
    }
    pub async fn codex_roster(
        &self,
        force: bool,
    ) -> Result<(Vec<CodexCandidate>, String), CredentialError> {
        let mut cache = self.codex_roster.lock().await;
        let now = self.clock.now_ms();
        if !force {
            if let Some(roster) = cache
                .as_ref()
                .filter(|r| now >= r.checked_at_ms && now - r.checked_at_ms < 60_000)
            {
                return Ok((roster.rows.clone(), roster.view.clone()));
            }
        }
        let listing = self.list_codex_scoped().await?;
        let result = listing
            .get("result")
            .ok_or(CredentialError::CorruptRecord)?;
        let rows = result
            .get("credentials")
            .and_then(serde_json::Value::as_array)
            .ok_or(CredentialError::CorruptRecord)?;
        let view = result
            .get("view")
            .and_then(serde_json::Value::as_str)
            .ok_or(CredentialError::CorruptRecord)?
            .to_owned();
        let mut candidates = Vec::new();
        let mut gaps = 0;
        for row in rows {
            let contains = |name: &str, value: &str| {
                row.get(name)
                    .and_then(serde_json::Value::as_array)
                    .is_some_and(|items| items.iter().any(|item| item.as_str() == Some(value)))
            };
            if !contains("categories", "openai-native")
                || !contains("provider_ids", "openai")
                || row["auth_method"] != "chatgpt"
                || row["state"] != "active"
                || !contains("operations", "read")
            {
                continue;
            }
            let nonblank = |name| {
                row.get(name)
                    .and_then(serde_json::Value::as_str)
                    .filter(|s| !s.trim().is_empty())
            };
            let (Some(id), Some(account)) = (nonblank("id"), nonblank("account_id")) else {
                gaps += 1;
                continue;
            };
            candidates.push(CodexCandidate {
                credential_id: id.to_owned(),
                account_id: account.to_owned(),
                plan_tier: nonblank("plan_tier").map(str::to_owned),
            });
        }
        candidates.sort_by(|a, b| a.credential_id.cmp(&b.credential_id));
        let mut accounts = std::collections::HashSet::new();
        candidates.retain(|row| accounts.insert(row.account_id.clone()));
        self.codex_leases
            .lock()
            .await
            .retain(|id, _| candidates.iter().any(|c| &c.credential_id == id));
        *cache = Some(CodexRoster {
            checked_at_ms: self.clock.now_ms(),
            rows: candidates.clone(),
            view: view.clone(),
            gaps,
        });
        Ok((candidates, view))
    }
    pub async fn codex_health_gaps(&self) -> usize {
        self.codex_roster
            .lock()
            .await
            .as_ref()
            .map_or(0, |r| r.gaps)
    }
    pub async fn codex_read(&self, id: &str, force: bool) -> Result<CodexLease, CredentialError> {
        let (rows, _) = self.codex_roster(false).await?;
        let row = rows
            .iter()
            .find(|r| r.credential_id == id)
            .ok_or(CredentialError::NotFound)?;
        let slot = self.codex_slot(id).await;
        let mut cache = slot.lock().await;
        let now = self.clock.now_ms();
        let ttl = CredentialLease::min_ttl_ms(self.header_timeout_ms);
        if !force {
            if let Some(cached) = cache.as_ref() {
                let lease = cached.lease()?;
                if cached.account_id == row.account_id
                    && lease.usable_at(now, self.header_timeout_ms)
                {
                    return Ok(lease);
                }
            }
        }
        let resolved = tokio::time::timeout(
            Duration::from_millis(VAULT_BUDGET_MS),
            self.resolver.get_scoped_with_min_ttl(id, ttl),
        )
        .await;
        let credential = match resolved {
            Ok(Ok(credential)) => credential,
            Ok(Err(error)) => {
                *cache = None;
                return Err(safe_error(error));
            }
            Err(_) => return Err(CredentialError::Connectivity),
        };
        *cache = None;
        let token =
            std::str::from_utf8(credential.expose()).map_err(|_| CredentialError::InvalidHeader)?;
        // Accept only a compact access JWT, never a refreshable auth.json envelope.
        if token.split('.').count() != 3
            || token.split('.').any(str::is_empty)
            || !token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            return Err(CredentialError::InvalidHeader);
        }
        let account = cortexkit_chatgpt_policy::account_id(credential.account_id.as_deref(), token)
            .map_err(|_| CredentialError::AccountMismatch)?;
        if account != row.account_id
            || cortexkit_chatgpt_policy::account_id(None, token).is_ok_and(|claim| claim != account)
        {
            return Err(CredentialError::AccountMismatch);
        }
        let cached = CodexCached {
            credential,
            account_id: account,
            authorized_at_ms: self.clock.now_ms(),
            credential_id: id.to_owned(),
        };
        let lease = cached.lease()?;
        if self
            .codex_rejected
            .lock()
            .await
            .get(id)
            .is_some_and(|version| lease.record_version <= *version)
        {
            return Err(CredentialError::Unavailable);
        }
        if !lease.usable_at(self.clock.now_ms(), self.header_timeout_ms)
            || lease.expires_at_ms < self.clock.now_ms().saturating_add(ttl)
        {
            return Err(CredentialError::FreshnessUnsatisfied);
        }
        *cache = Some(cached);
        Ok(lease)
    }
    pub async fn codex_auth_failure(&self, id: &str, version: u64) -> Result<(), CredentialError> {
        self.codex_reject(id, version).await;
        let _accepted = tokio::time::timeout(
            Duration::from_millis(VAULT_BUDGET_MS),
            self.resolver.report_auth_failure(id, version, 401),
        )
        .await
        .map_err(|_| CredentialError::Connectivity)?
        .map_err(safe_error)?;
        Ok(())
    }
    pub async fn codex_reject(&self, id: &str, version: u64) {
        let mut rejected = self.codex_rejected.lock().await;
        let seen = rejected.entry(id.to_owned()).or_insert(version);
        *seen = (*seen).max(version);
        drop(rejected);
        *self.codex_slot(id).await.lock().await = None;
    }
}
