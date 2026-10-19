use async_trait::async_trait;
use cortexkit_claustrum_client::{
    CredentialErrorClass, CredentialResolver, CredentialResolverError, ListedCredential,
    ResolvedCredential, ScopedWatch, ScopedWatchNotice, ScopedWatchOutcome, WatchAction,
    WatchNotice, WatchTracker,
};
use hyper::HeaderMap;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use thalamus_core::upstream_credential::{
    AccountCandidate, AuthFailureReport, AuthHeaderRules, AuthKind, Clock, CredentialError,
    CredentialLease, CredentialProvider, NativeProtocol, RefreshAdapter, SecretBytes,
    VAULT_BUDGET_MS,
};
use tokio::sync::{Mutex, Notify};

const ROSTER_TTL_MS: u64 = 60_000;
const ROSTER_RENEWAL_INTERVAL: Duration = Duration::from_secs(55);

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

// Tokio detaches a child task when its handle is dropped; abort the watch when renewal stops.
struct AbortOnDrop(tokio::task::JoinHandle<()>);
impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Locks serialize renewal per credential, not per session. Vault failures never
/// move an account or extend the last successful authorization timestamp.
pub struct VaultClient {
    resolver: Arc<dyn CredentialResolver>,
    clock: Arc<dyn Clock>,
    allow_platform: bool,
    header_timeout_ms: u64,
    roster: Mutex<Option<Roster>>,
    codex_roster: Mutex<Option<CodexRoster>>,
    roster_refresh: Mutex<()>,
    watch_started: AtomicBool,
    watch_ready: AtomicBool,
    watch_ready_notify: Notify,
    watch_healthy: AtomicBool,
    watch_reconnecting: AtomicBool,
    polling: AtomicBool,
    leases: Mutex<HashMap<String, LeaseSlot>>,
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
            codex_roster: Mutex::new(None),
            roster_refresh: Mutex::new(()),
            watch_started: AtomicBool::new(false),
            watch_ready: AtomicBool::new(false),
            watch_ready_notify: Notify::new(),
            watch_healthy: AtomicBool::new(false),
            watch_reconnecting: AtomicBool::new(false),
            polling: AtomicBool::new(false),
            leases: Mutex::new(HashMap::new()),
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
    async fn refresh_rosters(&self, force: bool) -> Result<(), CredentialError> {
        let mut readiness_timed_out = false;
        if !force
            && self.watch_started.load(Ordering::Acquire)
            && !self.watch_ready.load(Ordering::Acquire)
        {
            let wait_until_ready = async {
                loop {
                    let ready = self.watch_ready_notify.notified();
                    tokio::pin!(ready);
                    ready.as_mut().enable();
                    if self.watch_ready.load(Ordering::Acquire) {
                        break;
                    }
                    ready.await;
                }
            };
            readiness_timed_out =
                tokio::time::timeout(Duration::from_millis(VAULT_BUDGET_MS), wait_until_ready)
                    .await
                    .is_err()
                    && !self.watch_ready.load(Ordering::Acquire);
            if readiness_timed_out {
                self.watch_healthy.store(false, Ordering::Release);
                self.watch_reconnecting.store(false, Ordering::Release);
                self.polling.store(true, Ordering::Release);
            }
        }

        let result = self.refresh_rosters_inner(force).await;
        if readiness_timed_out {
            self.mark_watch_ready();
        }
        result
    }

    async fn refresh_rosters_inner(&self, force: bool) -> Result<(), CredentialError> {
        let _refresh = self.roster_refresh.lock().await;
        let now = self.clock.now_ms();
        if !force {
            if let Some(roster) = self.roster.lock().await.as_ref() {
                if self.watch_healthy.load(Ordering::Acquire)
                    || self.watch_reconnecting.load(Ordering::Acquire)
                    || (now >= roster.checked_at_ms && now - roster.checked_at_ms < ROSTER_TTL_MS)
                {
                    return Ok(());
                }
            }
        }

        let listing = tokio::time::timeout(
            Duration::from_millis(VAULT_BUDGET_MS),
            self.resolver.list_scoped(),
        )
        .await
        .map_err(|_| CredentialError::Connectivity)?
        .map_err(safe_error)?;
        self.replace_rosters(listing).await;
        Ok(())
    }

    async fn replace_rosters(&self, listing: cortexkit_claustrum_client::ScopedCredentialListing) {
        let checked_at_ms = self.clock.now_ms();
        let view = listing.view;
        let mut candidates = Vec::new();
        let mut codex_candidates = Vec::new();
        let mut gaps = listing.undecodable_credentials.len() + listing.undecodable_grants.len();
        let mut codex_gaps = gaps;

        for row in listing.credentials {
            if row.categories.iter().any(|v| v == "openai-native")
                && row.provider_ids.iter().any(|v| v == "openai")
                && row.auth_method.as_deref() == Some("chatgpt")
                && row.state == "active"
                && row.operations.iter().any(|v| v == "read")
            {
                match row.account_id.as_ref().filter(|s| !s.trim().is_empty()) {
                    Some(account) if !row.id.trim().is_empty() => {
                        codex_candidates.push(CodexCandidate {
                            credential_id: row.id.clone(),
                            account_id: account.clone(),
                            plan_tier: row.plan_tier.clone().filter(|s| !s.trim().is_empty()),
                        });
                    }
                    _ => codex_gaps += 1,
                }
            }
            match candidate(row, self.allow_platform) {
                Some(candidate) => candidates.push(candidate),
                None => gaps += 1,
            }
        }

        candidates.sort_by(|a, b| a.credential_id.cmp(&b.credential_id));
        let mut accounts = std::collections::HashSet::new();
        codex_candidates.sort_by(|a, b| a.credential_id.cmp(&b.credential_id));
        codex_candidates.retain(|row| accounts.insert(row.account_id.clone()));
        self.leases.lock().await.retain(|id, _| {
            candidates
                .iter()
                .any(|candidate| &candidate.credential_id == id)
        });
        self.codex_leases.lock().await.retain(|id, _| {
            codex_candidates
                .iter()
                .any(|candidate| &candidate.credential_id == id)
        });
        *self.roster.lock().await = Some(Roster {
            checked_at_ms,
            candidates,
            view: view.clone(),
            gaps,
        });
        *self.codex_roster.lock().await = Some(CodexRoster {
            checked_at_ms,
            rows: codex_candidates,
            view,
            gaps: codex_gaps,
        });
    }

    fn mark_watch_ready(&self) {
        self.watch_ready.store(true, Ordering::Release);
        self.watch_ready_notify.notify_waiters();
    }

    async fn clear_rosters(&self) {
        *self.roster.lock().await = None;
        *self.codex_roster.lock().await = None;
    }

    async fn roster_view(&self) -> Option<String> {
        self.roster
            .lock()
            .await
            .as_ref()
            .map(|roster| roster.view.clone())
    }

    async fn reread_watch_inventory(
        &self,
        tracker: &mut WatchTracker,
    ) -> Result<(), CredentialError> {
        self.refresh_rosters(true).await?;
        if let Some(view) = self.roster_view().await {
            tracker.inventory_read(view);
        }
        Ok(())
    }

    async fn handle_watch_notice(
        &self,
        tracker: &mut WatchTracker,
        notice: &WatchNotice,
        force_inventory: bool,
    ) -> WatchAction {
        let action = tracker.notice(notice);
        let reread_inventory = matches!(
            action,
            WatchAction::Reread {
                inventory: true,
                ..
            }
        );
        let mut not_found = false;
        if action == WatchAction::ReadListOnce {
            let result = self.reread_watch_inventory(tracker).await;
            let _ = tracker.list_result(result.is_ok());
            not_found = matches!(result, Err(CredentialError::NotFound));
        } else if force_inventory || reread_inventory {
            not_found = matches!(
                self.reread_watch_inventory(tracker).await,
                Err(CredentialError::NotFound)
            );
        }
        if not_found {
            self.clear_rosters().await;
            self.watch_healthy.store(false, Ordering::Release);
            self.watch_reconnecting.store(false, Ordering::Release);
            self.polling.store(true, Ordering::Release);
        }
        if !not_found && !matches!(action, WatchAction::Fallback | WatchAction::Stop) {
            self.watch_healthy.store(true, Ordering::Release);
            self.watch_reconnecting.store(false, Ordering::Release);
            self.polling.store(false, Ordering::Release);
        }
        self.mark_watch_ready();
        action
    }

    async fn initial_watch_notice<F>(
        &self,
        tracker: &mut WatchTracker,
        next: F,
    ) -> Result<WatchNotice, ()>
    where
        F: std::future::Future<Output = Option<WatchNotice>>,
    {
        match tokio::time::timeout(Duration::from_millis(VAULT_BUDGET_MS), next).await {
            Ok(Some(notice)) => Ok(notice),
            Ok(None) | Err(_) => {
                let action = tracker.refused();
                self.polling_fallback(tracker, action, false).await;
                Err(())
            }
        }
    }

    async fn polling_fallback(
        &self,
        tracker: &mut WatchTracker,
        action: WatchAction,
        force_list: bool,
    ) {
        self.watch_healthy.store(false, Ordering::Release);
        self.watch_reconnecting.store(false, Ordering::Release);
        if action == WatchAction::ReadListOnce {
            let accepted = self.refresh_rosters_inner(force_list).await.is_ok();
            let _ = tracker.list_result(accepted);
        } else {
            let _ = self.refresh_rosters_inner(force_list).await;
        }
        self.polling.store(true, Ordering::Release);
        self.mark_watch_ready();
    }

    async fn watch_rosters(&self) {
        let mut tracker = WatchTracker::default();
        let mut reconnects = 0;
        loop {
            tracker.opened();
            let result = tokio::time::timeout(
                Duration::from_millis(VAULT_BUDGET_MS),
                self.resolver.watch_scoped(None),
            )
            .await;
            let mut watch: ScopedWatch = match result {
                Ok(Ok(watch)) => watch,
                _ => {
                    let action = tracker.refused();
                    self.polling_fallback(&mut tracker, action, reconnects > 0)
                        .await;
                    return;
                }
            };

            let initial = self
                .initial_watch_notice(&mut tracker, async { watch.next().await.map(watch_notice) })
                .await;
            let mut notice = match initial {
                Ok(notice) => notice,
                Err(()) => {
                    watch.stop();
                    return;
                }
            };

            let mut requested_reopen = false;
            let mut first_notice = true;
            loop {
                let action = self
                    .handle_watch_notice(&mut tracker, &notice, first_notice)
                    .await;
                first_notice = false;
                if matches!(action, WatchAction::Fallback | WatchAction::Stop) {
                    self.watch_healthy.store(false, Ordering::Release);
                    self.polling_fallback(&mut tracker, action, false).await;
                    return;
                }
                if matches!(
                    action,
                    WatchAction::ReconnectAndReread | WatchAction::ResubscribeAndReread
                ) {
                    requested_reopen = true;
                    watch.stop();
                    break;
                }
                let Some(next) = watch.next().await.map(watch_notice) else {
                    break;
                };
                notice = next;
            }

            let outcome = watch.closed().await;
            self.watch_healthy.store(false, Ordering::Release);
            if let ScopedWatchOutcome::Refused(error) = &outcome {
                if safe_error(error.clone()) == CredentialError::NotFound {
                    self.clear_rosters().await;
                    self.watch_reconnecting.store(false, Ordering::Release);
                    self.polling.store(true, Ordering::Release);
                    self.mark_watch_ready();
                    return;
                }
            }
            let action = if requested_reopen {
                WatchAction::ReconnectAndReread
            } else {
                match outcome {
                    ScopedWatchOutcome::Unsupported => tracker.unknown_method(),
                    ScopedWatchOutcome::TransportLost(_) => tracker.route_lost(),
                    _ => tracker.closed(),
                }
            };
            if reconnects == 0
                && matches!(
                    action,
                    WatchAction::ReconnectAndReread | WatchAction::ResubscribeAndReread
                )
            {
                reconnects += 1;
                self.watch_reconnecting.store(true, Ordering::Release);
                tokio::time::sleep(ROSTER_RENEWAL_INTERVAL).await;
                continue;
            }
            self.polling_fallback(&mut tracker, action, true).await;
            return;
        }
    }

    async fn refresh_roster(&self, force: bool) -> Result<Vec<AccountCandidate>, CredentialError> {
        self.refresh_rosters(force).await?;
        self.roster
            .lock()
            .await
            .as_ref()
            .map(|roster| roster.candidates.clone())
            .ok_or(CredentialError::Unavailable)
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
    /// One inventory watch serves both rosters; the timer polls them only if
    /// that watch cannot be used, while token leases continue to renew on schedule.
    pub fn start_renewal(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        self.watch_started.store(true, Ordering::Release);
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            let Some(client) = weak.upgrade() else {
                return;
            };
            let watch_client = client.clone();
            let watch = tokio::spawn(async move { watch_client.watch_rosters().await });
            let _watch = AbortOnDrop(watch);
            let mut interval = tokio::time::interval(ROSTER_RENEWAL_INTERVAL);
            interval.tick().await;
            loop {
                interval.tick().await;
                let Some(client) = weak.upgrade() else {
                    break;
                };
                if client.polling.load(Ordering::Acquire) {
                    let _ = client.refresh_rosters(true).await;
                }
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
fn watch_notice(notice: ScopedWatchNotice) -> WatchNotice {
    WatchNotice {
        kind: notice.kind,
        epoch: notice.epoch,
        seq: notice.seq,
        view: notice.view,
        keys: notice.keys,
    }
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
#[derive(Debug)]
struct CodexRoster {
    checked_at_ms: u64,
    rows: Vec<CodexCandidate>,
    view: String,
    gaps: usize,
}
#[derive(Debug)]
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

#[cfg(test)]
#[path = "vault_tests.rs"]
mod tests;

impl VaultClient {
    async fn codex_slot(&self, id: &str) -> CodexLeaseSlot {
        self.codex_leases
            .lock()
            .await
            .entry(id.to_owned())
            .or_insert_with(|| Arc::new(Mutex::new(None)))
            .clone()
    }
    pub async fn codex_roster(
        &self,
        force: bool,
    ) -> Result<(Vec<CodexCandidate>, String), CredentialError> {
        self.refresh_rosters(force).await?;
        self.codex_roster
            .lock()
            .await
            .as_ref()
            .map(|roster| (roster.rows.clone(), roster.view.clone()))
            .ok_or(CredentialError::Unavailable)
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
