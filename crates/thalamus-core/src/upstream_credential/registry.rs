use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, RwLock,
    },
    time::Duration,
};

use async_trait::async_trait;
use hyper::HeaderMap;
use sha2::{Digest, Sha256};
use tokio::sync::{watch, Mutex};

use super::{headers, *};
use crate::identity::{
    is_valid_instance_token, validate_codex_session_id, CodexSessionIdError,
    CODEX_SESSION_ID_HEADER, CODEX_THREAD_ID_HEADER, INSTANCE_TOKEN_HEADER, SESSION_ID_HEADER,
};

type TokenDigest = [u8; 32];

fn codex_registration_key(token: &TokenDigest) -> String {
    let digest: String = token.iter().map(|b| format!("{b:02x}")).collect();
    format!("thalamus:codex:registration:{digest}")
}

pub(super) struct SessionState {
    pub binding: AccountBinding,
    pub lease: Option<CredentialLease>,
    rejected_version: Option<u64>,
    owner: String,
    token: TokenDigest,
    pool: AccountPool,
}

pub(super) struct RegistrationState {
    owner: String,
    expires_at_ms: AtomicU64,
    admission: watch::Sender<AdmissionStatus>,
}

impl RegistrationState {
    pub fn expires_at_ms(&self) -> u64 {
        self.expires_at_ms.load(Ordering::Acquire)
    }
    pub fn revoked(&self) -> bool {
        matches!(
            *self.admission.borrow(),
            AdmissionStatus::Refused | AdmissionStatus::Unregistered
        )
    }
    /// Whether the registration is over for good or for now: unregistered by its
    /// owner, or past its deadline. A refused admission is not an end; it stays
    /// closed until the registration itself ends.
    fn ended(&self, now_ms: u64) -> bool {
        *self.admission.borrow() == AdmissionStatus::Unregistered || now_ms >= self.expires_at_ms()
    }
}

struct Entry {
    session_id: String,
    token: TokenDigest,
    retire_at_ms: u64,
    session: Arc<Mutex<SessionState>>,
    registration: Arc<RegistrationState>,
}

/// The serialization lock for one Codex thread. It holds no credential.
pub(super) struct CodexSession {
    token: TokenDigest,
}

/// A Codex-lane registration. Codex entries live in their own indexes and have
/// their own types, so a Codex registration cannot be looked up, admitted or served
/// by Claude Code code paths, and the reverse.
struct CodexEntry {
    /// `None` until `bind_thread`. While unbound, the launch's model traffic waits
    /// in the admission hold.
    thread: Option<String>,
    token: TokenDigest,
    /// Launch facts the request gate checks. They live here rather than behind the
    /// session lock so registration never waits for a streaming request.
    model: String,
    pool: CodexAccountPool,
    retire_at_ms: u64,
    session: Arc<Mutex<CodexSession>>,
    registration: Arc<RegistrationState>,
}

impl CodexEntry {
    /// Whether this entry's bound thread has been taken over by another registration
    /// (see `bind_thread`). Such an entry can no longer be renewed or re-registered,
    /// and must not put its thread back in the index.
    fn lost_thread(&self, threads: &HashMap<String, Arc<CodexEntry>>) -> bool {
        self.thread.as_ref().is_some_and(|thread| {
            threads
                .get(thread)
                .is_some_and(|holder| holder.token != self.token)
        })
    }

    fn replaced(&self, thread: Option<String>, retire_at_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            thread,
            token: self.token,
            model: self.model.clone(),
            pool: self.pool,
            retire_at_ms,
            session: self.session.clone(),
            registration: self.registration.clone(),
        })
    }
}

#[derive(Default)]
struct Indexes {
    tokens: HashMap<TokenDigest, Arc<Entry>>,
    sessions: HashMap<String, Arc<Entry>>,
    codex_tokens: HashMap<TokenDigest, Arc<CodexEntry>>,
    codex_threads: HashMap<String, Arc<CodexEntry>>,
}

impl Indexes {
    fn reap(&mut self, now: u64) {
        self.tokens.retain(|_, entry| now < entry.retire_at_ms);
        self.sessions.retain(|_, entry| now < entry.retire_at_ms);
        self.codex_tokens
            .retain(|_, entry| now < entry.retire_at_ms);
        self.codex_threads
            .retain(|_, entry| now < entry.retire_at_ms);
    }

    /// Whether any launch token or Codex session id on the request names a
    /// Codex-lane registration, live or tombstoned.
    fn holds_codex_identity(&self, headers: &HeaderMap) -> bool {
        headers
            .get_all(INSTANCE_TOKEN_HEADER)
            .iter()
            .any(|value| self.codex_tokens.contains_key(&digest(value.as_bytes())))
            || headers
                .get_all(CODEX_SESSION_ID_HEADER)
                .iter()
                .any(|value| {
                    value
                        .to_str()
                        .is_ok_and(|value| self.codex_threads.contains_key(value))
                })
    }

    /// Whether any launch token or Claude Code session id on the request names a
    /// Claude Code registration, live or tombstoned.
    fn holds_claude_code_identity(&self, headers: &HeaderMap) -> bool {
        headers
            .get_all(INSTANCE_TOKEN_HEADER)
            .iter()
            .any(|value| self.tokens.contains_key(&digest(value.as_bytes())))
            || headers.get_all(SESSION_ID_HEADER).iter().any(|value| {
                value
                    .to_str()
                    .is_ok_and(|value| self.sessions.contains_key(value.trim()))
            })
    }

    fn classify(&self, headers: &HeaderMap) -> Result<Option<Arc<Entry>>, CredentialError> {
        // A Codex registration's identity on this lane is refused, not forwarded:
        // passing it through would send a harness launch upstream without its
        // registration's account, and serving it would cross lanes.
        if self.holds_codex_identity(headers) {
            return Err(CredentialError::LaneMismatch);
        }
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

    /// Classify a request on the Codex route. There is no passthrough: anything that
    /// does not name exactly one live Codex registration is refused. The header
    /// checks use raw multiplicity, before any outbound write.
    ///
    /// With `require_bound` false, a registration whose thread is not bound yet is
    /// accepted so the request can wait in the admission hold; the caller must
    /// classify again with `require_bound` true after admission.
    fn classify_codex(
        &self,
        headers: &HeaderMap,
        require_bound: bool,
    ) -> Result<Arc<CodexEntry>, CredentialError> {
        if self.holds_claude_code_identity(headers) {
            return Err(CredentialError::LaneMismatch);
        }
        let tokens: Vec<_> = headers.get_all(INSTANCE_TOKEN_HEADER).iter().collect();
        let [token] = tokens.as_slice() else {
            return Err(CredentialError::IdentityMismatch);
        };
        if !token.to_str().is_ok_and(is_valid_instance_token) {
            return Err(CredentialError::IdentityMismatch);
        }
        let Some(entry) = self.codex_tokens.get(&digest(token.as_bytes())) else {
            return Err(if headers::has_lane_dummy(Lane::Codex, headers) {
                CredentialError::DummyWithoutRegistration
            } else {
                CredentialError::IdentityMismatch
            });
        };
        let sessions: Vec<_> = headers.get_all(CODEX_SESSION_ID_HEADER).iter().collect();
        let threads: Vec<_> = headers.get_all(CODEX_THREAD_ID_HEADER).iter().collect();
        let ([session], [thread]) = (sessions.as_slice(), threads.as_slice()) else {
            return Err(CredentialError::IdentityMismatch);
        };
        let session = session
            .to_str()
            .map_err(|_| CredentialError::IdentityMismatch)?;
        validate_codex_session_id(session).map_err(|error| match error {
            CodexSessionIdError::Overlong => CredentialError::SessionIdOverlong,
            CodexSessionIdError::Malformed => CredentialError::IdentityMismatch,
        })?;
        if thread.as_bytes() != session.as_bytes() {
            return Err(CredentialError::IdentityMismatch);
        }
        match entry.thread.as_deref() {
            Some(bound) => {
                if bound != session
                    || self
                        .codex_threads
                        .get(session)
                        .is_none_or(|holder| holder.token != entry.token)
                {
                    return Err(CredentialError::IdentityMismatch);
                }
            }
            None if require_bound => return Err(CredentialError::IdentityMismatch),
            None => {}
        }
        Ok(entry.clone())
    }
}

/// Indexes retain only digests of local bearer tokens. No plaintext journal or
/// secret persistence is provided here; the module persists nonsecret bindings.
pub struct MemoryInstanceRegistry {
    services: RegistryServices,
    registrations: Mutex<()>,
    indexes: Mutex<Indexes>,
    cooldowns: Mutex<HashMap<String, Option<u64>>>,
    codex_source: RwLock<Option<Arc<dyn CodexCredentialSource>>>,
}

impl MemoryInstanceRegistry {
    pub fn new(services: RegistryServices) -> Self {
        Self {
            services,
            registrations: Mutex::new(()),
            indexes: Mutex::new(Indexes::default()),
            cooldowns: Mutex::new(HashMap::new()),
            codex_source: RwLock::new(None),
        }
    }

    pub fn install_codex_source(&self, source: Arc<dyn CodexCredentialSource>) {
        *self.codex_source.write().expect("Codex source lock") = Some(source);
    }
    pub fn codex_source(&self) -> Option<Arc<dyn CodexCredentialSource>> {
        self.codex_source
            .read()
            .ok()
            .and_then(|source| source.clone())
    }

    async fn owned_entry(
        &self,
        owner: &str,
        token: &[u8],
        session: &str,
    ) -> Result<Arc<Entry>, CredentialError> {
        let indexes = self.indexes.lock().await;
        let entry = indexes
            .tokens
            .get(&digest(token))
            .cloned()
            .ok_or(CredentialError::InvalidRegistration)?;
        if entry.registration.owner != owner {
            return Err(CredentialError::OwnerMismatch);
        }
        if entry.session_id != session {
            return Err(CredentialError::IdentityMismatch);
        }
        Ok(entry)
    }

    /// Refresh only the launch registration deadline. RegisteredRequest holds an
    /// account-generation mutex until its stream ends; renewal must not wait for
    /// that stream, and extending the deadline cannot clear an init refusal.
    pub async fn renew(
        &self,
        owner: &str,
        token: &[u8],
        session: &str,
        lifetime_ms: u64,
    ) -> Result<u64, CredentialError> {
        if lifetime_ms == 0 || lifetime_ms > REGISTRATION_TTL_MS {
            return Err(CredentialError::InvalidRegistration);
        }
        let entry = self.owned_entry(owner, token, session).await?;
        if entry.registration.revoked() {
            return Err(CredentialError::AdmissionRefused);
        }
        let expires = self.services.clock.now_ms().saturating_add(lifetime_ms);
        entry
            .registration
            .expires_at_ms
            .store(expires, Ordering::Release);
        let mut indexes = self.indexes.lock().await;
        let renewed = Arc::new(Entry {
            session_id: entry.session_id.clone(),
            token: entry.token,
            retire_at_ms: expires.saturating_add(TOMBSTONE_TTL_MS),
            session: entry.session.clone(),
            registration: entry.registration.clone(),
        });
        indexes.tokens.insert(entry.token, renewed.clone());
        indexes.sessions.insert(entry.session_id.clone(), renewed);
        Ok(expires)
    }

    pub async fn report_admission(
        &self,
        owner: &str,
        token: &[u8],
        session: &str,
        status: AdmissionStatus,
    ) -> Result<(), CredentialError> {
        if matches!(
            status,
            AdmissionStatus::Pending | AdmissionStatus::Unregistered
        ) {
            return Err(CredentialError::InvalidRegistration);
        }
        let entry = self.owned_entry(owner, token, session).await?;
        record_admission(&entry.registration, status);
        Ok(())
    }

    /// Validate launch-token and session-header multiplicity before selecting a
    /// capture sink. Ordinary user traffic returns without asking Claustrum for
    /// credentials or routing for an account, even while another launch warms up.
    pub async fn await_admission(&self, headers: &HeaderMap) -> Result<bool, CredentialError> {
        let mut indexes = self.indexes.lock().await;
        indexes.reap(self.services.clock.now_ms());
        let entry = indexes.classify(headers)?;
        drop(indexes);
        let Some(entry) = entry else {
            return Ok(false);
        };
        self.wait_for_admission(&entry.registration).await
    }

    /// Hold a registered request until its launch is admitted. Both lanes use this
    /// one hold, so they share its deadline and its sticky refusal.
    async fn wait_for_admission(
        &self,
        registration: &RegistrationState,
    ) -> Result<bool, CredentialError> {
        let mut admission = registration.admission.subscribe();
        let wait = async {
            loop {
                if self.services.clock.now_ms() >= registration.expires_at_ms() {
                    return Err(CredentialError::RegistrationExpired);
                }
                let status = *admission.borrow_and_update();
                match status {
                    AdmissionStatus::Admitted => return Ok(true),
                    AdmissionStatus::Refused => return Err(CredentialError::AdmissionRefused),
                    AdmissionStatus::Unregistered => {
                        return Err(CredentialError::RegistrationExpired)
                    }
                    AdmissionStatus::Pending => {
                        admission
                            .changed()
                            .await
                            .map_err(|_| CredentialError::Unavailable)?;
                    }
                }
            }
        };
        // Claude Code retries 503 and allows 360 seconds for the first response byte.
        // Return within 30 seconds so a missing init report cannot exhaust that
        // deadline. Init follows the first prompt, so an idle session's time since
        // registration is not its wait budget. Late admission can release a retry;
        // an explicit init refusal remains closed. A Codex launch is admitted only
        // after its thread is bound, so the same hold covers the unbound interval.
        tokio::time::timeout(Duration::from_millis(ADMISSION_WAIT_MS), wait)
            .await
            .map_err(|_| CredentialError::AdmissionTimeout)?
    }

    /// Register a Codex launch before spawn. The registration has no thread yet and
    /// holds model traffic until `bind_thread` and an admitted report. It makes no
    /// vault or routing call unless an opt-in module source is installed. That source
    /// warms a binding under the registration digest before the thread exists. Registering the
    /// same token again by its owner only extends the deadline.
    pub async fn register_codex(
        &self,
        registration: CodexRegistration,
    ) -> Result<CodexRegistrationReceipt, CredentialError> {
        let token_text = std::str::from_utf8(registration.instance_token.bytes())
            .map_err(|_| CredentialError::InvalidRegistration)?;
        if !is_valid_instance_token(token_text)
            || registration.owner.is_empty()
            || registration.model.is_empty()
            || registration.lifetime_ms == 0
            || registration.lifetime_ms > REGISTRATION_TTL_MS
        {
            return Err(CredentialError::InvalidRegistration);
        }
        let token = digest(registration.instance_token.bytes());
        let _registration = self.registrations.lock().await;
        let mut indexes = self.indexes.lock().await;
        let now = self.services.clock.now_ms();
        indexes.reap(now);
        // One launch token names one lane for its whole life, tombstone included.
        if indexes.tokens.contains_key(&token) {
            return Err(CredentialError::RegistrationConflict);
        }
        let expires_at_ms = now.saturating_add(registration.lifetime_ms);
        let retire_at_ms = expires_at_ms.saturating_add(TOMBSTONE_TTL_MS);
        let entry = if let Some(existing) = indexes.codex_tokens.get(&token).cloned() {
            if existing.registration.owner != registration.owner {
                return Err(CredentialError::OwnerMismatch);
            }
            // The request gate compares the body's model with the registered one,
            // so a re-registration cannot change it under a running thread.
            if existing.registration.revoked()
                || existing.pool != registration.pool
                || existing.model != registration.model
            {
                return Err(CredentialError::RegistrationConflict);
            }
            if existing.lost_thread(&indexes.codex_threads) {
                return Err(CredentialError::ThreadBindingConflict);
            }
            existing
                .registration
                .expires_at_ms
                .store(expires_at_ms, Ordering::Release);
            existing.replaced(existing.thread.clone(), retire_at_ms)
        } else {
            if let Some(source) = self.codex_source() {
                source
                    .warm_registration(&codex_registration_key(&token), &registration.model)
                    .await?;
            }
            Arc::new(CodexEntry {
                thread: None,
                token,
                model: registration.model,
                pool: registration.pool,
                retire_at_ms,
                session: Arc::new(Mutex::new(CodexSession { token })),
                registration: Arc::new(RegistrationState {
                    owner: registration.owner,
                    expires_at_ms: AtomicU64::new(expires_at_ms),
                    admission: watch::channel(AdmissionStatus::Pending).0,
                }),
            })
        };
        if let Some(thread) = &entry.thread {
            indexes.codex_threads.insert(thread.clone(), entry.clone());
        }
        indexes.codex_tokens.insert(token, entry);
        Ok(CodexRegistrationReceipt { expires_at_ms })
    }

    /// Bind the thread Codex chose to a registered launch, after `thread/start` or
    /// `thread/resume` replies. A registration binds one thread for its life:
    /// binding the same thread again succeeds and binding another thread is refused.
    /// A thread another live registration holds is refused. A thread whose holder has
    /// ended (unregistered, or past its deadline) may be taken over by a new
    /// registration of the same owner: that is how a relaunched process resumes the
    /// thread. The takeover never revives the old token; requests carrying it stay
    /// refused, and it can no longer be renewed or re-registered.
    pub async fn bind_thread(
        &self,
        owner: &str,
        token: &[u8],
        thread_id: &str,
    ) -> Result<(), CredentialError> {
        let thread_id = validate_codex_session_id(thread_id)
            .map_err(|_| CredentialError::InvalidRegistration)?;
        let mut indexes = self.indexes.lock().await;
        let now = self.services.clock.now_ms();
        indexes.reap(now);
        let token = digest(token);
        if indexes.tokens.contains_key(&token) {
            return Err(CredentialError::LaneMismatch);
        }
        let entry = indexes
            .codex_tokens
            .get(&token)
            .cloned()
            .ok_or(CredentialError::InvalidRegistration)?;
        if entry.registration.owner != owner {
            return Err(CredentialError::OwnerMismatch);
        }
        match *entry.registration.admission.borrow() {
            AdmissionStatus::Refused => return Err(CredentialError::AdmissionRefused),
            AdmissionStatus::Unregistered => return Err(CredentialError::RegistrationExpired),
            AdmissionStatus::Pending | AdmissionStatus::Admitted => {}
        }
        if now >= entry.registration.expires_at_ms() {
            return Err(CredentialError::RegistrationExpired);
        }
        match entry.thread.as_deref() {
            Some(bound) if bound == thread_id => return Ok(()),
            Some(_) => return Err(CredentialError::ThreadBindingConflict),
            None => {}
        }
        if let Some(holder) = indexes.codex_threads.get(thread_id) {
            if !holder.registration.ended(now) || holder.registration.owner != owner {
                return Err(CredentialError::ThreadBindingConflict);
            }
        }
        let bound = entry.replaced(Some(thread_id.to_owned()), entry.retire_at_ms);
        if let Some(source) = self.codex_source() {
            source
                .bind_registration(
                    &codex_registration_key(&token),
                    &Lane::Codex.conversation_key(thread_id),
                    &entry.model,
                )
                .await?;
        }
        indexes.codex_tokens.insert(token, bound.clone());
        indexes.codex_threads.insert(thread_id.to_owned(), bound);
        Ok(())
    }

    /// Refresh a Codex launch's registration deadline. Like `renew`, it does not
    /// wait for a streaming request and cannot reopen a refused admission.
    pub async fn renew_codex(
        &self,
        owner: &str,
        token: &[u8],
        lifetime_ms: u64,
    ) -> Result<u64, CredentialError> {
        if lifetime_ms == 0 || lifetime_ms > REGISTRATION_TTL_MS {
            return Err(CredentialError::InvalidRegistration);
        }
        let mut indexes = self.indexes.lock().await;
        let now = self.services.clock.now_ms();
        indexes.reap(now);
        let entry = owned_codex_entry(&indexes, owner, token)?;
        if entry.registration.revoked() {
            return Err(CredentialError::AdmissionRefused);
        }
        if entry.lost_thread(&indexes.codex_threads) {
            return Err(CredentialError::ThreadBindingConflict);
        }
        let expires = now.saturating_add(lifetime_ms);
        entry
            .registration
            .expires_at_ms
            .store(expires, Ordering::Release);
        let renewed = entry.replaced(
            entry.thread.clone(),
            expires.saturating_add(TOMBSTONE_TTL_MS),
        );
        if let Some(thread) = &renewed.thread {
            indexes
                .codex_threads
                .insert(thread.clone(), renewed.clone());
        }
        indexes.codex_tokens.insert(entry.token, renewed);
        Ok(expires)
    }

    /// Record the harness's admission report for a Codex launch. Admission needs a
    /// bound thread, so an admitted launch always has a session id to match; a
    /// refusal is accepted at any time and stays closed.
    pub async fn report_codex_admission(
        &self,
        owner: &str,
        token: &[u8],
        status: AdmissionStatus,
    ) -> Result<(), CredentialError> {
        if matches!(
            status,
            AdmissionStatus::Pending | AdmissionStatus::Unregistered
        ) {
            return Err(CredentialError::InvalidRegistration);
        }
        let mut indexes = self.indexes.lock().await;
        indexes.reap(self.services.clock.now_ms());
        let entry = owned_codex_entry(&indexes, owner, token)?;
        if status == AdmissionStatus::Admitted && entry.thread.is_none() {
            return Err(CredentialError::InvalidRegistration);
        }
        record_admission(&entry.registration, status);
        Ok(())
    }

    /// The Codex route's admission step, run before a capture sink is chosen. It
    /// never forwards: every outcome is an admitted registration or a refusal, and
    /// no outcome asks the vault or routing for anything.
    pub async fn await_codex_admission(&self, headers: &HeaderMap) -> Result<(), CredentialError> {
        let mut indexes = self.indexes.lock().await;
        indexes.reap(self.services.clock.now_ms());
        let entry = indexes.classify_codex(headers, false)?;
        drop(indexes);
        self.wait_for_admission(&entry.registration)
            .await
            .map(|_| ())
    }

    /// Admit one Codex request and take its thread's session lock. The request is
    /// classified again after the admission hold, now requiring the bound thread,
    /// and the deadline is rechecked after waiting for the previous request.
    pub async fn prepare_codex(
        &self,
        headers: &HeaderMap,
    ) -> Result<CodexRequest, CredentialError> {
        self.await_codex_admission(headers).await?;
        let mut indexes = self.indexes.lock().await;
        indexes.reap(self.services.clock.now_ms());
        let entry = indexes.classify_codex(headers, true)?;
        drop(indexes);
        let guard = entry.session.clone().lock_owned().await;
        if entry.registration.revoked()
            || self.services.clock.now_ms() >= entry.registration.expires_at_ms()
        {
            return Err(CredentialError::RegistrationExpired);
        }
        if guard.token != entry.token {
            return Err(CredentialError::IdentityMismatch);
        }
        let thread_id = entry
            .thread
            .clone()
            .ok_or(CredentialError::IdentityMismatch)?;
        Ok(CodexRequest {
            _session: guard,
            registration: entry.registration.clone(),
            thread_id,
            model: entry.model.clone(),
            pool: entry.pool,
            clock: self.services.clock.clone(),
        })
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
        let key = Lane::ClaudeCode.conversation_key(session);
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
        // Serialize competing registrations, but release the token/session lookup
        // indexes before choosing an account or fetching its credential. Those
        // service calls, and an existing session's stream lock, may wait; ordinary
        // user requests must still be classified and forwarded immediately.
        let _registration = self.registrations.lock().await;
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
            // One launch token names one lane for its whole life, tombstone included.
            || indexes.codex_tokens.contains_key(&token)
        {
            return Err(CredentialError::RegistrationConflict);
        }
        drop(indexes);
        let session = if let Some(entry) = existing {
            let mut state = entry.session.lock().await;
            if state.owner != registration.owner {
                return Err(CredentialError::OwnerMismatch);
            }
            if entry.registration.revoked() || state.pool != registration.pool {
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
                owner: registration.owner.clone(),
                token,
                pool: registration.pool,
            }))
        };
        let state = session.lock().await;
        let expires_at_ms = self
            .services
            .clock
            .now_ms()
            .saturating_add(registration.lifetime_ms);
        let receipt = RegistrationReceipt {
            binding: state.binding.clone(),
            expires_at_ms,
        };
        drop(state);
        let mut indexes = self.indexes.lock().await;
        let registration_state = if let Some(entry) = indexes.tokens.get(&token) {
            entry
                .registration
                .expires_at_ms
                .store(expires_at_ms, Ordering::Release);
            entry.registration.clone()
        } else {
            Arc::new(RegistrationState {
                owner: registration.owner.clone(),
                expires_at_ms: AtomicU64::new(expires_at_ms),
                admission: watch::channel(AdmissionStatus::Pending).0,
            })
        };
        let entry = Arc::new(Entry {
            session_id: registration.native_session_id.clone(),
            token,
            retire_at_ms: receipt.expires_at_ms.saturating_add(TOMBSTONE_TTL_MS),
            session,
            registration: registration_state,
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
        if let Some(entry) = indexes.codex_tokens.get(&token).cloned() {
            if entry.registration.owner != owner {
                return Err(CredentialError::OwnerMismatch);
            }
            entry
                .registration
                .admission
                .send_replace(AdmissionStatus::Unregistered);
            // Keep the token and thread as tombstones so neither can be registered
            // or bound again while a stale request could still present them. A thread
            // another registration has already taken over stays with its new holder.
            let retired = entry.replaced(
                entry.thread.clone(),
                self.services
                    .clock
                    .now_ms()
                    .saturating_add(TOMBSTONE_TTL_MS),
            );
            if let Some(thread) = &retired.thread {
                if !entry.lost_thread(&indexes.codex_threads) {
                    indexes
                        .codex_threads
                        .insert(thread.clone(), retired.clone());
                }
            }
            indexes.codex_tokens.insert(token, retired);
            return Ok(());
        }
        let entry = indexes
            .tokens
            .get(&token)
            .cloned()
            .ok_or(CredentialError::InvalidRegistration)?;
        if entry.registration.owner != owner {
            return Err(CredentialError::OwnerMismatch);
        }
        entry
            .registration
            .admission
            .send_replace(AdmissionStatus::Unregistered);
        let entry = Arc::new(Entry {
            session_id: entry.session_id.clone(),
            token,
            retire_at_ms: self
                .services
                .clock
                .now_ms()
                .saturating_add(TOMBSTONE_TTL_MS),
            session: entry.session.clone(),
            registration: entry.registration.clone(),
        });
        indexes.tokens.insert(token, entry.clone());
        indexes.sessions.insert(entry.session_id.clone(), entry);
        Ok(())
    }

    async fn prepare(&self, request: OutboundRequest<'_>) -> RequestPlan {
        let result = async {
            self.await_admission(request.headers).await?;
            let mut indexes = self.indexes.lock().await;
            indexes.reap(self.services.clock.now_ms());
            let entry = indexes.classify(request.headers)?;
            drop(indexes);
            let Some(entry) = entry else {
                return Ok(RequestPlan::Passthrough(request.headers.clone()));
            };
            let mut guard = entry.session.clone().lock_owned().await;
            // Check after waiting for the previous stream, not just at arrival.
            if entry.registration.revoked()
                || self.services.clock.now_ms() >= entry.registration.expires_at_ms()
            {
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
                registration: entry.registration.clone(),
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

/// Apply an admission report. Refusal and unregistration are final: a later
/// admitted report cannot reopen them.
fn record_admission(registration: &RegistrationState, status: AdmissionStatus) {
    registration.admission.send_if_modified(|current| {
        if matches!(
            *current,
            AdmissionStatus::Refused | AdmissionStatus::Unregistered
        ) {
            return false;
        }
        *current = status;
        true
    });
}

fn owned_codex_entry(
    indexes: &Indexes,
    owner: &str,
    token: &[u8],
) -> Result<Arc<CodexEntry>, CredentialError> {
    let token = digest(token);
    if indexes.tokens.contains_key(&token) {
        return Err(CredentialError::LaneMismatch);
    }
    let entry = indexes
        .codex_tokens
        .get(&token)
        .cloned()
        .ok_or(CredentialError::InvalidRegistration)?;
    if entry.registration.owner != owner {
        return Err(CredentialError::OwnerMismatch);
    }
    Ok(entry)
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
