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
