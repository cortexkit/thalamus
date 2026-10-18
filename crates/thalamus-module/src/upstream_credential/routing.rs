use super::{
    policy::{self, FrameOrigin},
    vault::VaultClient,
    wire::{self, Admission, Pin},
    AttestedIdentity,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use subc_client_rs::{CallOptions, ConsumerIdentity, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use thalamus_core::upstream_credential::{
    AccountBinding, AccountCandidate, AccountRouter, AttemptClassification, AttemptReport,
    AuthKind, Clock, CredentialError, ReportKind,
};
use tokio::sync::{mpsc, Mutex};

#[async_trait]
pub trait RoutingTransport: Send + Sync {
    async fn call(&self, body: Vec<u8>) -> Result<Value, CredentialError>;
}
pub struct LiveRoutingTransport {
    consumer: SubcConsumer,
    options: CallOptions,
    project_root: PathBuf,
    target: &'static str,
    harness: &'static str,
}
impl LiveRoutingTransport {
    pub async fn connect(
        connection_file: &Path,
        project_root: PathBuf,
        identity: AttestedIdentity,
    ) -> Result<Self, CredentialError> {
        Self::connect_for(
            connection_file,
            project_root,
            identity,
            "prefrontal-routing",
            "claude-code",
        )
        .await
    }
    pub async fn connect_for(
        connection_file: &Path,
        project_root: PathBuf,
        identity: AttestedIdentity,
        target: &'static str,
        harness: &'static str,
    ) -> Result<Self, CredentialError> {
        let consumer = SubcConsumer::connect(connection_file, ConsumerOptions::default())
            .await
            .map_err(|_| CredentialError::Connectivity)?;
        let options = CallOptions {
            consumer_identity: Some(ConsumerIdentity {
                module_id: identity.module_id,
                launch_nonce: identity.nonce,
            }),
            ..CallOptions::default()
        };
        Ok(Self {
            consumer,
            options,
            project_root,
            target,
            harness,
        })
    }
}
#[async_trait]
impl RoutingTransport for LiveRoutingTransport {
    async fn call(&self, body: Vec<u8>) -> Result<Value, CredentialError> {
        let result = self
            .consumer
            .call(
                RouteTarget::ManagementSurface {
                    module_id: self.target.into(),
                },
                BindIdentity::new(
                    self.project_root.clone(),
                    self.harness,
                    "credential-routing",
                ),
                body,
                self.options.clone(),
            )
            .await
            .map_err(|_| CredentialError::Connectivity)?;
        serde_json::from_slice(&result).map_err(|_| CredentialError::RoutingDenied)
    }
}

const IDLE_AFFINITY_MS: u64 = 7 * 24 * 60 * 60 * 1000;
const DISPATCH_LEASE_MS: u64 = 120_000;
static IDS: AtomicU64 = AtomicU64::new(1);
fn unique_id(now: u64) -> String {
    format!(
        "thalamus-{}-{now}-{}",
        std::process::id(),
        IDS.fetch_add(1, Ordering::Relaxed)
    )
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredBinding {
    session: String,
    account_id: String,
    credential_id: String,
    platform: bool,
    generation: u64,
    pin: Pin,
    last_used_ms: u64,
}
#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    bindings: BTreeMap<String, StoredBinding>,
    fences: BTreeMap<String, Option<u64>>,
    #[serde(default)]
    ciphertext_sessions: std::collections::BTreeSet<String>,
    #[serde(skip)]
    admissions: HashMap<String, (AccountBinding, u64)>,
    #[serde(skip)]
    codex_admissions: HashMap<String, (wire::CodexBinding, u64)>,
}
/// Persist only typed session bindings and account cooldowns, never vault JSON.
/// Atomic replacement prevents a crash from leaving a half-written pin journal.
fn persist(path: &Path, state: &State) -> Result<(), CredentialError> {
    use std::io::Write;
    let parent = path.parent().ok_or(CredentialError::Unavailable)?;
    std::fs::create_dir_all(parent).map_err(|_| CredentialError::Unavailable)?;
    let temporary = path.with_extension("pending");
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(&temporary)
        .map_err(|_| CredentialError::Unavailable)?;
    let result = (|| {
        serde_json::to_writer(&mut file, state).map_err(|_| CredentialError::Unavailable)?;
        file.flush().map_err(|_| CredentialError::Unavailable)?;
        file.sync_all().map_err(|_| CredentialError::Unavailable)?;
        std::fs::rename(&temporary, path).map_err(|_| CredentialError::Unavailable)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    result
}

pub struct RoutingClient {
    transport: Arc<dyn RoutingTransport>,
    vault: Arc<VaultClient>,
    clock: Arc<dyn Clock>,
    state: Mutex<State>,
    path: PathBuf,
    reports: mpsc::Sender<ReportMessage>,
    dropped_reports: Arc<AtomicU64>,
}
enum ReportMessage {
    Observe(Vec<u8>),
    Barrier(tokio::sync::oneshot::Sender<()>),
}
impl RoutingClient {
    pub fn new(
        transport: Arc<dyn RoutingTransport>,
        vault: Arc<VaultClient>,
        clock: Arc<dyn Clock>,
        path: PathBuf,
    ) -> Result<Self, CredentialError> {
        let state = match std::fs::read(&path) {
            Ok(bytes) => {
                serde_json::from_slice(&bytes).map_err(|_| CredentialError::CorruptRecord)?
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => State::default(),
            Err(_) => return Err(CredentialError::Unavailable),
        };
        let (reports, mut rx) = mpsc::channel::<ReportMessage>(32);
        let dropped_reports = Arc::new(AtomicU64::new(0));
        let dropped = dropped_reports.clone();
        let reporter = transport.clone();
        tokio::spawn(async move {
            while let Some(message) = rx.recv().await {
                let body = match message {
                    ReportMessage::Observe(body) => body,
                    ReportMessage::Barrier(done) => {
                        let _ = done.send(());
                        continue;
                    }
                };
                let reply = tokio::time::timeout(Duration::from_secs(5), reporter.call(body)).await;
                if !matches!(reply, Ok(Ok(ref v)) if v.get("result").is_some()) {
                    dropped.fetch_add(1, Ordering::Relaxed);
                }
            }
        });
        Ok(Self {
            transport,
            vault,
            clock,
            state: Mutex::new(state),
            path,
            reports,
            dropped_reports,
        })
    }
    pub fn dropped_reports(&self) -> u64 {
        self.dropped_reports.load(Ordering::Relaxed)
    }
    fn enqueue(&self, body: Vec<u8>) {
        if self.reports.try_send(ReportMessage::Observe(body)).is_err() {
            self.dropped_reports.fetch_add(1, Ordering::Relaxed);
        }
    }
    #[cfg(test)]
    pub async fn flush_reports(&self) {
        let (done, receiver) = tokio::sync::oneshot::channel();
        self.reports
            .send(ReportMessage::Barrier(done))
            .await
            .expect("reporter remains alive");
        receiver
            .await
            .expect("reporter processed every earlier observation");
    }
    async fn choose(
        &self,
        session: &str,
        model: &str,
        rows: &[AccountCandidate],
        initial_input_bytes: u64,
        dispatch: bool,
    ) -> Result<(AccountBinding, String), CredentialError> {
        let view = self.vault.view().await?;
        let now = self.clock.now_ms();
        let mut state = self.state.lock().await;
        state
            .fences
            .retain(|_, reset| reset.is_none_or(|r| now < r));
        state.admissions.retain(|_, (_, until)| now < *until);
        state
            .bindings
            .retain(|_, b| now >= b.last_used_ms && now - b.last_used_ms < IDLE_AFFINITY_MS);
        let old = state.bindings.get(session).cloned();
        let mut candidates: Vec<_> = rows
            .iter()
            .filter(|row| {
                row.account_id
                    .as_ref()
                    .is_some_and(|id| !state.fences.contains_key(id))
            })
            .cloned()
            .collect();
        let mut mode = "admit";
        if let Some(old) = &old {
            let limited = state.fences.contains_key(&old.account_id);
            if limited {
                if dispatch {
                    return Err(CredentialError::AllAccountsLimited);
                }
                // A platform registration authorizes one paid account. Exhaustion
                // must not silently authorize spending on a different paid key.
                if old.platform {
                    return Err(CredentialError::AllAccountsLimited);
                }
                mode = "reassign";
            } else {
                candidates.retain(|c| {
                    c.credential_id == old.credential_id
                        && c.account_id.as_deref() == Some(&old.account_id)
                });
                if candidates.is_empty() {
                    return Err(CredentialError::AccountMismatch);
                }
                if !dispatch {
                    mode = "renew";
                }
            }
        }
        let platform = old.as_ref().map_or_else(
            || {
                !candidates.is_empty()
                    && candidates
                        .iter()
                        .all(|c| c.auth_kind == AuthKind::AnthropicApiKey)
            },
            |b| b.platform,
        );
        if !platform {
            candidates.retain(|c| c.auth_kind == AuthKind::AnthropicOAuth);
        }
        candidates.sort_by(|a, b| a.credential_id.cmp(&b.credential_id));
        let mut accounts = std::collections::HashSet::new();
        candidates.retain(|c| accounts.insert(c.account_id.clone()));
        if candidates.is_empty() {
            return Err(CredentialError::AllAccountsLimited);
        }
        let admission_id = unique_id(now);
        let body = wire::account_for(Admission {
            conversation_key: session,
            model,
            admission_id: &admission_id,
            mode,
            expected_pin: old.as_ref().map(|b| &b.pin),
            initial_input_bytes,
            view: &view,
            candidates: &candidates,
        });
        let reply = tokio::time::timeout(Duration::from_secs(5), self.transport.call(body))
            .await
            .map_err(|_| CredentialError::RoutingDenied)??;
        let (row, pin) =
            wire::selected(&reply, &candidates).ok_or(CredentialError::RoutingDenied)?;
        let moved = old
            .as_ref()
            .is_some_and(|b| row.account_id.as_deref() != Some(&b.account_id));
        if moved
            && (mode != "reassign"
                || old
                    .as_ref()
                    .is_some_and(|b| b.pin.id == pin.id && b.pin.generation >= pin.generation))
        {
            return Err(CredentialError::StaleGeneration);
        }
        let generation = old.as_ref().map_or(Ok(0), |b| {
            if moved {
                b.generation
                    .checked_add(1)
                    .ok_or(CredentialError::StaleGeneration)
            } else {
                Ok(b.generation)
            }
        })?;
        let binding = wire::binding(session, &row, generation);
        state.bindings.insert(
            session.to_owned(),
            StoredBinding {
                session: session.to_owned(),
                account_id: binding.account_id.clone(),
                credential_id: binding.credential_id.clone(),
                platform: binding.auth_kind == AuthKind::AnthropicApiKey,
                generation,
                pin,
                last_used_ms: now,
            },
        );
        if let Err(error) = persist(&self.path, &state) {
            state.bindings.remove(session);
            return Err(error);
        }
        if dispatch {
            state.admissions.insert(
                admission_id.clone(),
                (binding.clone(), now.saturating_add(DISPATCH_LEASE_MS)),
            );
        }
        drop(state);
        let report = AttemptReport {
            event_id: unique_id(now),
            admission_id: admission_id.clone(),
            binding: binding.clone(),
            kind: if dispatch {
                ReportKind::AdmissionStarted
            } else {
                ReportKind::RunFinished
            },
            classification: AttemptClassification::Success,
            observed_at_ms: now,
        };
        self.enqueue(wire::account_observe(&report, &BTreeMap::new(), false));
        Ok((binding, admission_id))
    }
    /// Per-request admission uses the already frozen account, not a new allocator
    /// preference. Keep the core session lock through streaming so concurrent
    /// subagents cannot send on different account generations during a move.
    pub async fn admit(
        &self,
        binding: &AccountBinding,
        model: &str,
        input_bytes: u64,
    ) -> Result<String, CredentialError> {
        let rows = self.vault.roster().await?;
        let (selected, admission) = self
            .choose(&binding.native_session_id, model, &rows, input_bytes, true)
            .await?;
        if selected.account_id != binding.account_id
            || selected.credential_id != binding.credential_id
            || selected.generation != binding.generation
        {
            return Err(CredentialError::StaleGeneration);
        }
        Ok(admission)
    }
    /// Bind response-header feedback to the account used by this admission, not
    /// a later session binding. Local errors may finish a run but cannot supply
    /// genuine provider quota evidence or fence an account.
    pub async fn observe_response(
        &self,
        mut report: AttemptReport,
        headers: &hyper::HeaderMap,
        origin: FrameOrigin,
    ) -> Result<(), CredentialError> {
        let now = self.clock.now_ms();
        report.event_id = unique_id(now);
        let quota = policy::quota_headers(headers);
        let mut state = self.state.lock().await;
        let Some((binding, until)) = state.admissions.get(&report.admission_id) else {
            return Err(CredentialError::RoutingDenied);
        };
        if binding != &report.binding || now >= *until {
            return Err(CredentialError::StaleGeneration);
        }
        let reset = if origin == FrameOrigin::Upstream
            && matches!(
                report.kind,
                ReportKind::Attempt | ReportKind::RunFinished | ReportKind::AccountLimitExhausted
            ) {
            policy::confirmed_fence(origin, &quota).or(match report.classification {
                AttemptClassification::AccountLimit { reset_at_ms } => Some(reset_at_ms),
                _ => None,
            })
        } else {
            None
        };
        if let Some(reset) = reset {
            let existing = state.fences.get(&report.binding.account_id).copied();
            let reset = match (existing, reset) {
                (Some(None), _) | (_, None) => None,
                (Some(Some(a)), Some(b)) => Some(a.max(b)),
                (_, reset) => reset,
            };
            state
                .fences
                .insert(report.binding.account_id.clone(), reset);
            persist(&self.path, &state)?;
            let mut fence = report.clone();
            fence.kind = ReportKind::AccountLimitExhausted;
            fence.classification = AttemptClassification::AccountLimit { reset_at_ms: reset };
            fence.event_id = unique_id(now);
            self.enqueue(wire::account_observe(&fence, &quota, true));
        }
        if reset.is_none() && report.kind == ReportKind::AccountLimitExhausted {
            report.kind = ReportKind::Attempt;
        }
        if origin != FrameOrigin::Upstream && report.kind == ReportKind::AccountLimitExhausted {
            report.kind = ReportKind::Attempt;
            report.classification = AttemptClassification::TransportFailure;
        }
        if report.kind == ReportKind::RunFinished {
            state.admissions.remove(&report.admission_id);
        }
        drop(state);
        let empty = BTreeMap::new();
        self.enqueue(wire::account_observe(
            &report,
            if origin == FrameOrigin::Upstream {
                &quota
            } else {
                &empty
            },
            origin == FrameOrigin::Upstream,
        ));
        Ok(())
    }
}
use thalamus_core::upstream_credential::CredentialProvider;
#[async_trait]
impl AccountRouter for RoutingClient {
    async fn select(
        &self,
        conversation_key: &str,
        model: &str,
        candidates: &[AccountCandidate],
    ) -> Result<String, CredentialError> {
        let session = conversation_key
            .strip_prefix("thalamus:claude-code:")
            .unwrap_or(conversation_key);
        let (binding, _) = self.choose(session, model, candidates, 1, false).await?;
        Ok(binding.credential_id)
    }
    async fn observe(&self, report: AttemptReport) -> Result<(), CredentialError> {
        self.observe_response(report, &hyper::HeaderMap::new(), FrameOrigin::Local)
            .await
    }
    async fn selected_generation(
        &self,
        conversation_key: &str,
        _proposed: u64,
    ) -> Result<u64, CredentialError> {
        let session = conversation_key
            .strip_prefix("thalamus:claude-code:")
            .unwrap_or(conversation_key);
        self.state
            .lock()
            .await
            .bindings
            .get(session)
            .map(|b| b.generation)
            .ok_or(CredentialError::RoutingDenied)
    }
}

impl RoutingClient {
    pub async fn codex_replay_safe(&self, key: &str, body: &[u8]) -> Result<bool, CredentialError> {
        let mut state = self.state.lock().await;
        if thalamus_core::upstream_credential::validate_codex_cross_account_replay(body).is_err()
            && state.ciphertext_sessions.insert(key.to_owned())
        {
            persist(&self.path, &state)?;
        }
        Ok(!state.ciphertext_sessions.contains(key))
    }
    pub async fn codex_admit(
        &self,
        key: &str,
        model: &str,
        input_bytes: u64,
        allow_move: bool,
    ) -> Result<wire::CodexBinding, CredentialError> {
        self.codex_admit_with_warm(key, model, input_bytes, allow_move, None)
            .await
    }
    async fn codex_admit_with_warm(
        &self,
        key: &str,
        model: &str,
        input_bytes: u64,
        allow_move: bool,
        warm: Option<&StoredBinding>,
    ) -> Result<wire::CodexBinding, CredentialError> {
        let (rows, view) = self.vault.codex_roster(false).await?;
        let now = self.clock.now_ms();
        let mut state = self.state.lock().await;
        state
            .fences
            .retain(|_, reset| reset.is_none_or(|r| now < r));
        state.codex_admissions.retain(|_, (_, until)| now < *until);
        state
            .bindings
            .retain(|_, b| now >= b.last_used_ms && now - b.last_used_ms < IDLE_AFFINITY_MS);
        let old = state.bindings.get(key).cloned();
        let mut candidates: Vec<_> = rows
            .into_iter()
            .filter(|row| {
                !state
                    .fences
                    .contains_key(&format!("openai:{}", row.account_id))
            })
            .collect();
        if old.is_none() {
            if let Some(warm) = warm {
                candidates.retain(|row| {
                    row.account_id == warm.account_id && row.credential_id == warm.credential_id
                });
            }
        }
        let mut mode = "admit";
        if let Some(old) = &old {
            if state
                .fences
                .contains_key(&format!("openai:{}", old.account_id))
            {
                if !allow_move {
                    return Err(CredentialError::ChatGptAccountsExhausted);
                }
                mode = "reassign";
            } else {
                candidates.retain(|c| {
                    c.account_id == old.account_id && c.credential_id == old.credential_id
                });
                if candidates.is_empty() {
                    return Err(CredentialError::AccountMismatch);
                }
            }
        }
        if candidates.is_empty() {
            return Err(CredentialError::ChatGptAccountsExhausted);
        }
        let admission_id = unique_id(now);
        let body = wire::codex_account_for(wire::CodexAdmission {
            conversation_key: key,
            model,
            admission_id: &admission_id,
            mode,
            expected_pin: old.as_ref().map(|b| &b.pin),
            initial_input_bytes: input_bytes,
            view: &view,
            candidates: &candidates,
        });
        let reply = tokio::time::timeout(Duration::from_secs(5), self.transport.call(body))
            .await
            .map_err(|_| CredentialError::RoutingDenied)??;
        let result = reply.get("result").ok_or(CredentialError::RoutingDenied)?;
        let row = candidates
            .iter()
            .find(|c| {
                result
                    .pointer("/account/account_id")
                    .and_then(Value::as_str)
                    == Some(&c.account_id)
                    && result
                        .pointer("/account/credential_id")
                        .and_then(Value::as_str)
                        == Some(&c.credential_id)
            })
            .ok_or(CredentialError::RoutingDenied)?;
        let pin = Pin {
            id: result
                .pointer("/pin/id")
                .and_then(Value::as_str)
                .ok_or(CredentialError::RoutingDenied)?
                .to_owned(),
            generation: result
                .pointer("/pin/generation")
                .and_then(Value::as_u64)
                .ok_or(CredentialError::RoutingDenied)?,
        };
        if pin.id.is_empty()
            || result.pointer("/admission/state").and_then(Value::as_str) != Some("reserved")
        {
            return Err(CredentialError::RoutingDenied);
        }
        let moved = old.as_ref().is_some_and(|b| b.account_id != row.account_id);
        if moved
            && (mode != "reassign"
                || old
                    .as_ref()
                    .is_some_and(|b| b.pin.id == pin.id && pin.generation <= b.pin.generation))
        {
            return Err(CredentialError::StaleGeneration);
        }
        let generation = old.as_ref().map_or(Ok(0), |b| {
            b.generation
                .checked_add(u64::from(moved))
                .ok_or(CredentialError::StaleGeneration)
        })?;
        let binding = wire::CodexBinding {
            conversation_key: key.to_owned(),
            account_id: row.account_id.clone(),
            credential_id: row.credential_id.clone(),
            generation,
            admission_id: admission_id.clone(),
        };
        state.bindings.insert(
            key.to_owned(),
            StoredBinding {
                session: key.to_owned(),
                account_id: row.account_id.clone(),
                credential_id: row.credential_id.clone(),
                platform: false,
                generation,
                pin,
                last_used_ms: now,
            },
        );
        if let Err(error) = persist(&self.path, &state) {
            state.bindings.remove(key);
            return Err(error);
        }
        state.codex_admissions.insert(
            admission_id,
            (binding.clone(), now.saturating_add(DISPATCH_LEASE_MS)),
        );
        drop(state);
        self.enqueue(wire::codex_account_observe(
            &binding,
            &unique_id(now),
            now,
            "admission_started",
            &BTreeMap::new(),
            cortexkit_chatgpt_policy::Classification::Other,
        ));
        Ok(binding)
    }
    pub async fn codex_observe(
        &self,
        binding: &wire::CodexBinding,
        quota: BTreeMap<String, String>,
        classification: cortexkit_chatgpt_policy::Classification,
    ) -> Result<(), CredentialError> {
        use cortexkit_chatgpt_policy::Classification as C;
        let now = self.clock.now_ms();
        let mut state = self.state.lock().await;
        let Some((admitted, until)) = state.codex_admissions.get(&binding.admission_id) else {
            return Err(CredentialError::RoutingDenied);
        };
        if admitted != binding || now >= *until {
            return Err(CredentialError::StaleGeneration);
        }
        let reset = match classification {
            C::AccountLimitExhausted { resets_at_ms, .. } => Some(resets_at_ms),
            C::UsageNotIncluded => Some(None),
            _ => None,
        };
        if let Some(reset) = reset {
            let key = format!("openai:{}", binding.account_id);
            let merged = match (state.fences.get(&key), reset) {
                (Some(None), _) | (_, None) => None,
                (Some(Some(old)), Some(new)) => Some((*old).max(new)),
                (_, reset) => reset,
            };
            state.fences.insert(key, merged);
            persist(&self.path, &state)?;
        }
        drop(state);
        let kind = if reset.is_some() {
            "account_limit_exhausted"
        } else {
            "attempt"
        };
        self.enqueue(wire::codex_account_observe(
            binding,
            &unique_id(now),
            now,
            kind,
            &quota,
            classification,
        ));
        Ok(())
    }
    pub fn codex_finish(
        &self,
        binding: &wire::CodexBinding,
        classification: cortexkit_chatgpt_policy::Classification,
    ) {
        let now = self.clock.now_ms();
        self.enqueue(wire::codex_account_observe(
            binding,
            &unique_id(now),
            now,
            "run_finished",
            &BTreeMap::new(),
            classification,
        ));
    }
    pub async fn codex_bind_warm(
        &self,
        registration: &str,
        thread: &str,
        model: &str,
    ) -> Result<wire::CodexBinding, CredentialError> {
        let warm = self.state.lock().await.bindings.get(registration).cloned();
        let binding = self
            .codex_admit_with_warm(thread, model, 1, false, warm.as_ref())
            .await?;
        let mut state = self.state.lock().await;
        state.bindings.remove(registration);
        persist(&self.path, &state)?;
        Ok(binding)
    }
    pub async fn codex_walls(&self) -> BTreeMap<String, Option<u64>> {
        let now = self.clock.now_ms();
        self.state
            .lock()
            .await
            .fences
            .iter()
            .filter_map(|(id, reset)| {
                id.strip_prefix("openai:")
                    .filter(|_| reset.is_none_or(|r| now < r))
                    .map(|id| (id.to_owned(), *reset))
            })
            .collect()
    }
}
