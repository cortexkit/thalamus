use std::{collections::HashMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use hyper::HeaderMap;
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

use super::{headers, *};
use crate::identity::{is_valid_instance_token, INSTANCE_TOKEN_HEADER, SESSION_ID_HEADER};

type TokenDigest = [u8; 32];

pub(super) struct SessionState {
    pub binding: AccountBinding,
    pub lease: Option<CredentialLease>,
    rejected_version: Option<u64>,
    owner: String,
    token: TokenDigest,
    pub expires_at_ms: u64,
    pub revoked: bool,
    pool: AccountPool,
}

struct Entry {
    session_id: String,
    token: TokenDigest,
    retire_at_ms: u64,
    session: Arc<Mutex<SessionState>>,
}

#[derive(Default)]
struct Indexes {
    tokens: HashMap<TokenDigest, Arc<Entry>>,
    sessions: HashMap<String, Arc<Entry>>,
}

impl Indexes {
    fn reap(&mut self, now: u64) {
        self.tokens.retain(|_, entry| now < entry.retire_at_ms);
        self.sessions.retain(|_, entry| now < entry.retire_at_ms);
    }

    fn classify(&self, headers: &HeaderMap) -> Result<Option<Arc<Entry>>, CredentialError> {
        let tokens: Vec<_> = headers.get_all(INSTANCE_TOKEN_HEADER).iter().collect();
        let sessions: Vec<_> = headers.get_all(SESSION_ID_HEADER).iter().collect();
        let known_token = tokens
            .iter()
            .find_map(|value| self.tokens.get(&digest(value.as_bytes())));
        let known_session = sessions.iter().find_map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| self.sessions.get(value.trim()))
        });
        if known_token.is_none() && known_session.is_none() {
            return if headers::has_dummy(headers) {
                Err(CredentialError::DummyWithoutRegistration)
            } else {
                Ok(None)
            };
        }
        if tokens.len() != 1 || sessions.len() != 1 {
            return Err(CredentialError::IdentityMismatch);
        }
        let token = tokens[0]
            .to_str()
            .map_err(|_| CredentialError::IdentityMismatch)?;
        if !is_valid_instance_token(token) {
            return Err(CredentialError::IdentityMismatch);
        }
        let entry = known_token.ok_or(CredentialError::IdentityMismatch)?;
        if sessions[0].as_bytes() != entry.session_id.as_bytes()
            || known_session.is_none_or(|session| session.token != entry.token)
        {
            return Err(CredentialError::IdentityMismatch);
        }
        Ok(Some(entry.clone()))
    }
}

/// Indexes retain only digests of local bearer tokens. No plaintext journal or
/// secret persistence is provided here; the module persists nonsecret bindings.
pub struct MemoryInstanceRegistry {
    services: RegistryServices,
    indexes: Mutex<Indexes>,
    cooldowns: Mutex<HashMap<String, Option<u64>>>,
}

impl MemoryInstanceRegistry {
    pub fn new(services: RegistryServices) -> Self {
        Self {
            services,
            indexes: Mutex::new(Indexes::default()),
            cooldowns: Mutex::new(HashMap::new()),
        }
    }

    async fn bounded<T>(
        &self,
        future: impl std::future::Future<Output = Result<T, CredentialError>>,
    ) -> Result<T, CredentialError> {
        tokio::time::timeout(Duration::from_millis(VAULT_BUDGET_MS), future)
            .await
            .map_err(|_| CredentialError::Unavailable)?
    }

    async fn read_bound(
        &self,
        binding: &AccountBinding,
    ) -> Result<CredentialLease, CredentialError> {
        let min_ttl = CredentialLease::min_ttl_ms(self.services.header_timeout_ms);
        let lease = self
            .bounded(
                self.services
                    .credentials
                    .get_scoped(&binding.credential_id, min_ttl),
            )
            .await?;
        if lease.credential_id != binding.credential_id
            || lease.account_id != binding.account_id
            || lease.auth_kind != binding.auth_kind
        {
            return Err(CredentialError::AccountMismatch);
        }
        headers::validate_secret(&lease)?;
        let now = self.services.clock.now_ms();
        if !lease.usable_at(now, self.services.header_timeout_ms)
            || lease
                .expires_at_ms
                .is_some_and(|expiry| expiry < now.saturating_add(min_ttl))
        {
            return Err(CredentialError::FreshnessUnsatisfied);
        }
        Ok(lease)
    }

    async fn choose(
        &self,
        session: &str,
        model: &str,
        pool: AccountPool,
        generation: u64,
    ) -> Result<AccountBinding, CredentialError> {
        let mut candidates = self.bounded(self.services.credentials.roster()).await?;
        let now = self.services.clock.now_ms();
        let mut cooldowns = self.cooldowns.lock().await;
        cooldowns.retain(|_, reset| reset.is_none_or(|reset| now < reset));
        candidates.retain(|candidate| {
            candidate.active
                && candidate.can_read
                && candidate.protocol == NativeProtocol::Anthropic
                && candidate
                    .account_id
                    .as_ref()
                    .is_some_and(|id| !id.is_empty() && !cooldowns.contains_key(id))
                && !candidate.credential_id.is_empty()
                && match pool {
                    AccountPool::AnthropicSubscriptions => {
                        candidate.auth_kind == AuthKind::AnthropicOAuth
                            && candidate.refresh_adapter == RefreshAdapter::Anthropic
                    }
                    AccountPool::AnthropicPlatform => {
                        candidate.auth_kind == AuthKind::AnthropicApiKey
                    }
                }
        });
        drop(cooldowns);
        candidates.sort_by(|a, b| a.credential_id.cmp(&b.credential_id));
        let mut accounts = std::collections::HashSet::new();
        candidates.retain(|candidate| accounts.insert(candidate.account_id.clone()));
        if candidates.is_empty() {
            return Err(CredentialError::AllAccountsLimited);
        }
        let key = format!("thalamus:claude-code:{session}");
        let chosen = self
            .bounded(self.services.router.select(&key, model, &candidates))
            .await?;
        let candidate = candidates
            .iter()
            .find(|candidate| candidate.credential_id == chosen)
            .ok_or(CredentialError::RoutingDenied)?;
        let selected_generation = self
            .bounded(self.services.router.selected_generation(&key, generation))
            .await?;
        if generation != 0 && selected_generation != generation {
            return Err(CredentialError::StaleGeneration);
        }
        Ok(AccountBinding {
            native_session_id: session.to_owned(),
            account_id: candidate
                .account_id
                .clone()
                .ok_or(CredentialError::AccountMismatch)?,
            credential_id: chosen,
            auth_kind: candidate.auth_kind,
            generation: selected_generation,
        })
    }

    async fn ensure_lease(&self, state: &mut SessionState) -> Result<(), CredentialError> {
        if self
            .cooldowns
            .lock()
            .await
            .get(&state.binding.account_id)
            .is_some_and(|reset| reset.is_none_or(|reset| self.services.clock.now_ms() < reset))
        {
            state.lease = None;
            return Err(CredentialError::AllAccountsLimited);
        }
        if state.lease.as_ref().is_some_and(|lease| {
            lease.usable_at(
                self.services.clock.now_ms(),
                self.services.header_timeout_ms,
            )
        }) {
            return Ok(());
        }
        state.lease = None;
        let lease = self.read_bound(&state.binding).await?;
        reject_used_version(state, &lease)?;
        state.lease = Some(lease);
        Ok(())
    }

    fn validate_shape(
        &self,
        kind: AuthKind,
        path: &str,
        body: &[u8],
    ) -> Result<(), CredentialError> {
        if path.split('?').next() == Some("/v1/messages") {
            self.services.shape.validate(kind, body)?;
        }
        Ok(())
    }

    /// Recheck vault authorization while `RegisteredRequest` holds its session lock.
    /// Authoritative revocation always evicts; a connectivity failure retains only
    /// an already fresh lease and never extends its authorization timestamp.
    pub async fn revalidate(&self, request: &mut RegisteredRequest) -> Result<(), CredentialError> {
        match self.read_bound(&request.guard.binding).await {
            Ok(lease) => {
                request.guard.lease = None;
                reject_used_version(&request.guard, &lease)?;
                headers::attach_auth(
                    &mut request.headers,
                    &lease,
                    self.services.credentials.as_ref(),
                )?;
                request.guard.lease = Some(lease);
                Ok(())
            }
            Err(CredentialError::Connectivity)
                if request.guard.lease.as_ref().is_some_and(|lease| {
                    lease.usable_at(
                        self.services.clock.now_ms(),
                        self.services.header_timeout_ms,
                    )
                }) =>
            {
                Ok(())
            }
            Err(error) => {
                request.guard.lease = None;
                Err(error)
            }
        }
    }

    /// OAuth's single reread is its refresh. A static key is dead on 401 even if
    /// the vault returns a newer record; neither case permits an account switch.
    pub async fn reread_after_401(
        &self,
        request: &mut RegisteredRequest,
        path: &str,
        body: &[u8],
    ) -> Result<(), CredentialError> {
        if request.body_digest != digest(body) || request.path_digest != digest(path.as_bytes()) {
            return Err(CredentialError::UnsafeReplay);
        }
        if request.auth_retry_used {
            if let Some(lease) = request.guard.lease.take() {
                request.guard.rejected_version = Some(lease.record_version);
            }
            return Err(CredentialError::AuthRetryExhausted);
        }
        request.auth_retry_used = true;
        let used = request
            .guard
            .lease
            .take()
            .ok_or(CredentialError::Unavailable)?;
        request.guard.rejected_version = Some(used.record_version);
        self.bounded(
            self.services
                .credentials
                .report_auth_failure(AuthFailureReport {
                    credential_id: used.credential_id.clone(),
                    record_version: used.record_version,
                    provider_status: 401,
                }),
        )
        .await?;
        let renewed = self.read_bound(&request.guard.binding).await?;
        if used.auth_kind == AuthKind::AnthropicApiKey {
            return Err(CredentialError::StaticKeyRejected);
        }
        if renewed.record_version <= used.record_version {
            return Err(CredentialError::VersionUnchanged);
        }
        self.validate_shape(renewed.auth_kind, path, body)?;
        headers::attach_auth(
            &mut request.headers,
            &renewed,
            self.services.credentials.as_ref(),
        )?;
        request.guard.lease = Some(renewed);
        request.guard.rejected_version = None;
        Ok(())
    }

    /// Only the classifier's account-exhaustion result can cool an account and
    /// select again. Retain the session lock and original body, and retry only a
    /// clearly rejected request before any stream bytes or tool execution.
    pub async fn switch_after_limit(
        &self,
        request: &mut RegisteredRequest,
        classification: AttemptClassification,
        safety: ReplaySafety,
        model: &str,
        body: &[u8],
    ) -> Result<bool, CredentialError> {
        let AttemptClassification::AccountLimit { reset_at_ms } = classification else {
            return Ok(false);
        };
        self.cooldowns
            .lock()
            .await
            .insert(request.guard.binding.account_id.clone(), reset_at_ms);
        request.guard.lease = None;
        if safety != ReplaySafety::RejectedBeforeDelivery || request.body_digest != digest(body) {
            return Err(CredentialError::UnsafeReplay);
        }
        // Explicit platform admission is not permission to rotate paid keys.
        if request.guard.pool == AccountPool::AnthropicPlatform {
            return Err(CredentialError::AllAccountsLimited);
        }
        let generation = request
            .guard
            .binding
            .generation
            .checked_add(1)
            .ok_or(CredentialError::StaleGeneration)?;
        let binding = self
            .choose(
                &request.guard.binding.native_session_id,
                model,
                request.guard.pool,
                generation,
            )
            .await?;
        self.services.shape.validate_cross_account_replay(
            &request.guard.binding,
            &binding,
            body,
        )?;
        self.services.shape.validate(binding.auth_kind, body)?;
        let lease = self.read_bound(&binding).await?;
        headers::attach_auth(
            &mut request.headers,
            &lease,
            self.services.credentials.as_ref(),
        )?;
        request.guard.binding = binding;
        request.guard.lease = Some(lease);
        request.guard.rejected_version = None;
        request.auth_retry_used = false;
        Ok(true)
    }

    /// Unknown reset times require fresh routing quota evidence or operator recovery,
    /// not a guessed timer. The module must authorize callers before exposing this
    /// method: ordinary provider requests cannot clear their own account cooldown.
    pub async fn recover_account(&self, account_id: &str) {
        self.cooldowns.lock().await.remove(account_id);
    }
}

#[async_trait]
impl InstanceRegistry for MemoryInstanceRegistry {
    async fn register(
        &self,
        registration: Registration,
    ) -> Result<RegistrationReceipt, CredentialError> {
        let token_text = std::str::from_utf8(registration.instance_token.bytes())
            .map_err(|_| CredentialError::InvalidRegistration)?;
        if !is_valid_instance_token(token_text)
            || !is_valid_instance_token(&registration.native_session_id)
            || registration.owner.is_empty()
            || registration.model.is_empty()
            || registration.lifetime_ms == 0
            || registration.lifetime_ms > REGISTRATION_TTL_MS
        {
            return Err(CredentialError::InvalidRegistration);
        }
        let token = digest(registration.instance_token.bytes());
        let mut indexes = self.indexes.lock().await;
        indexes.reap(self.services.clock.now_ms());
        let existing = indexes.tokens.get(&token).cloned();
        if existing
            .as_ref()
            .is_some_and(|entry| entry.session_id != registration.native_session_id)
            || indexes
                .sessions
                .get(&registration.native_session_id)
                .is_some_and(|entry| entry.token != token)
        {
            return Err(CredentialError::RegistrationConflict);
        }
        let session = if let Some(entry) = existing {
            let mut state = entry.session.lock().await;
            if state.owner != registration.owner {
                return Err(CredentialError::OwnerMismatch);
            }
            if state.revoked || state.pool != registration.pool {
                return Err(CredentialError::RegistrationConflict);
            }
            self.ensure_lease(&mut state).await?;
            drop(state);
            entry.session.clone()
        } else {
            let binding = self
                .choose(
                    &registration.native_session_id,
                    &registration.model,
                    registration.pool,
                    0,
                )
                .await?;
            let lease = self.read_bound(&binding).await?;
            Arc::new(Mutex::new(SessionState {
                binding,
                lease: Some(lease),
                rejected_version: None,
                owner: registration.owner,
                token,
                expires_at_ms: 0,
                revoked: false,
                pool: registration.pool,
            }))
        };
        let mut state = session.lock().await;
        state.expires_at_ms = self
            .services
            .clock
            .now_ms()
            .saturating_add(registration.lifetime_ms);
        let receipt = RegistrationReceipt {
            binding: state.binding.clone(),
            expires_at_ms: state.expires_at_ms,
        };
        drop(state);
        let entry = Arc::new(Entry {
            session_id: registration.native_session_id.clone(),
            token,
            retire_at_ms: receipt.expires_at_ms.saturating_add(TOMBSTONE_TTL_MS),
            session,
        });
        indexes.tokens.insert(token, entry.clone());
        indexes
            .sessions
            .insert(registration.native_session_id, entry);
        Ok(receipt)
    }

    async fn unregister(&self, owner: &str, instance_token: &[u8]) -> Result<(), CredentialError> {
        let mut indexes = self.indexes.lock().await;
        indexes.reap(self.services.clock.now_ms());
        let token = digest(instance_token);
        let entry = indexes
            .tokens
            .get(&token)
            .cloned()
            .ok_or(CredentialError::InvalidRegistration)?;
        let mut state = entry.session.lock().await;
        if state.owner != owner {
            return Err(CredentialError::OwnerMismatch);
        }
        state.revoked = true;
        state.lease = None;
        drop(state);
        let entry = Arc::new(Entry {
            session_id: entry.session_id.clone(),
            token,
            retire_at_ms: self
                .services
                .clock
                .now_ms()
                .saturating_add(TOMBSTONE_TTL_MS),
            session: entry.session.clone(),
        });
        indexes.tokens.insert(token, entry.clone());
        indexes.sessions.insert(entry.session_id.clone(), entry);
        Ok(())
    }

    async fn prepare(&self, request: OutboundRequest<'_>) -> RequestPlan {
        let result = async {
            let mut indexes = self.indexes.lock().await;
            indexes.reap(self.services.clock.now_ms());
            let entry = indexes.classify(request.headers)?;
            drop(indexes);
            let Some(entry) = entry else {
                return Ok(RequestPlan::Passthrough(request.headers.clone()));
            };
            let mut guard = entry.session.clone().lock_owned().await;
            // Check after waiting for the previous stream, not just at arrival.
            if guard.revoked || self.services.clock.now_ms() >= guard.expires_at_ms {
                return Err(CredentialError::RegistrationExpired);
            }
            if guard.token != entry.token {
                return Err(CredentialError::IdentityMismatch);
            }
            self.ensure_lease(&mut guard).await?;
            self.validate_shape(guard.binding.auth_kind, request.path, request.body)?;
            let lease = guard.lease.as_ref().ok_or(CredentialError::Unavailable)?;
            let headers = headers::assemble(
                request.headers,
                lease,
                request.additional_betas,
                self.services.credentials.as_ref(),
            )?;
            Ok(RequestPlan::Registered(RegisteredRequest {
                guard,
                headers,
                auth_retry_used: false,
                clock: self.services.clock.clone(),
                header_timeout_ms: self.services.header_timeout_ms,
                body_digest: digest(request.body),
                path_digest: digest(request.path.as_bytes()),
            }))
        }
        .await;
        result.unwrap_or_else(RequestPlan::Refused)
    }
}

fn digest(bytes: &[u8]) -> TokenDigest {
    Sha256::digest(bytes).into()
}

fn reject_used_version(
    state: &SessionState,
    lease: &CredentialLease,
) -> Result<(), CredentialError> {
    if state
        .rejected_version
        .is_some_and(|version| lease.record_version <= version)
    {
        return Err(match lease.auth_kind {
            AuthKind::AnthropicOAuth => CredentialError::VersionUnchanged,
            AuthKind::AnthropicApiKey => CredentialError::StaticKeyRejected,
        });
    }
    Ok(())
}
