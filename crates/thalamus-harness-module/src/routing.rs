//! Runner account relay, authorized by the manifest's routing/v1 runner declaration.
//! Each account request gets a typed [`Admission`]: only a missing router or a turn
//! outside a run leaves account selection to the host. A refusal, a hold or a router that
//! can't answer never does, since an account the host picked itself would bypass
//! routing's decision and routing would never hear of it.
use async_trait::async_trait;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

mod live;
#[cfg(test)]
pub(crate) mod tests;

const TIMEOUT: Duration = Duration::from_secs(2);

/// How long after a transient provider failure that named no retry time routing is asked
/// to keep the account off new admissions: routing's own default for such a failure, so
/// the runner asks for neither more nor less than routing would assume.
const TRANSIENT_BACKOFF_DEFAULT_MS: u64 = 5_000;

/// The sign-in methods, in routing's `auth_method` spelling as `route.account_for`
/// answers it, whose credential a provider's authentication refusal condemns for every
/// use, so routing hears `credential_refused`. Only an API key qualifies: a pooled key is
/// a vault API key too, and routing names it `apikey` like any other. A subscription
/// sign-in (`oauth`, `chatgpt`, `antigravity`) refused the same way only needs signing
/// in again: routing's contract (§9.3) has the runner pause for that and tell routing
/// nothing, since blocking the account would take it from every runner for no reason.
const REFUSABLE_METHODS: &[&str] = &["apikey"];

#[async_trait]
pub(crate) trait Provider: Send + Sync {
    async fn call(&self, module: &str, method: &str, params: Value) -> Result<Value, Value>;
    /// The routing module to ask, or why there is none to ask.
    async fn discover(&self) -> Result<String, Undiscovered>;
}

/// Why no routing module could be asked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Undiscovered {
    /// No module provides routing to this one, so nothing chooses its accounts.
    NoRouter,
    /// The daemon couldn't be reached or couldn't name one routing module. A router may
    /// well be installed, so this is no reason for a host to choose for itself.
    Unavailable,
}

/// An account routing admitted: routing's account id and the vault credential that
/// serves it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Choice {
    pub account_id: String,
    pub credential_id: String,
}

/// Where a reset time came from, in routing's own words (`resets_at_source`). Routing
/// takes a provider's stated reset as the end of the block, but a time worked out from a
/// relative delay only as a hint for when to try again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResetSource {
    /// The provider stated the reset in a response header.
    Header,
    /// The provider stated an absolute reset in its refusal's body.
    Body,
    /// Worked out from a relative delay, such as a `retry-after` header.
    RetryAfter,
}

impl ResetSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Header => "header",
            Self::Body => "body",
            Self::RetryAfter => "retry_after",
        }
    }
}

/// A provider's rate-limit refusal (HTTP 429) of a request sent on an account routing
/// chose, as a host's own gateway saw it. Routing stops admitting that account for every
/// runner (`account_limit_exhausted`). Only the module's own code builds one: the auth
/// plugins' JSON reports can't name it, so their handling stays as it was.
#[derive(Clone, Debug, PartialEq)]
pub struct RateLimited {
    /// The account the refused request went out on.
    pub account: Choice,
    /// The subscription window the refusal names, in routing's names (`five_hour`,
    /// `seven_day`); none when it names no window routing knows, which means the whole
    /// account.
    pub limit_window: Option<&'static str>,
    /// When the limit lifts, in Unix milliseconds, with where that time came from.
    pub resets_at: Option<(u64, ResetSource)>,
    /// The refusal's rate-limit headers, names lowercased, values as received.
    pub headers: BTreeMap<String, String>,
}

/// What routing's answer lets a host do for one model request. Only `NoRouter` and
/// `NoRun` leave the account to the host's own choice. Every other outcome means routing
/// is in charge of the request's account, so a host that can't use what routing said
/// must not send on an account of its own instead.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Admission {
    /// Routing chose this account.
    Chosen(Choice),
    /// Routing holds the conversation on a blocked account: wait `retry_after_ms`, then
    /// ask again. `account` is the account routing admitted earlier for the same run,
    /// provider and model, which the hold is on; none when the run has no such admission.
    Hold {
        retry_after_ms: u64,
        account: Option<Choice>,
    },
    /// Routing refused, with its refusal code.
    Refused(String),
    /// Routing was asked but gave no usable answer: why, for logs and messages.
    Unavailable(&'static str),
    /// No routing module chooses accounts here, or routing has account selection off.
    NoRouter,
    /// The session has no active run, or its run ended while routing answered.
    NoRun,
}

impl Admission {
    /// The admission in the relay shape the auth plugins read: the chosen account, or
    /// the account a hold is on with how long to wait, and null for everything else.
    /// That shape has no refusal: a plugin given null keeps its own choice.
    pub(crate) fn choice(&self) -> Value {
        match self {
            Admission::Chosen(account) => {
                json!({"account_id":account.account_id,"credential_id":account.credential_id})
            }
            Admission::Hold {
                retry_after_ms,
                account: Some(account),
            } => json!({
                "account_id":account.account_id,"credential_id":account.credential_id,
                "hold":{"retry_after_ms":retry_after_ms},
            }),
            _ => Value::Null,
        }
    }
}

/// How a run ended, as its terminal record says once it has committed: the run's state,
/// its stored error (the runner contract's `RunError`) and when the runner recorded the
/// end, in Unix milliseconds. The store hands it to [`Relay::run_ended`].
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct RunEnd {
    pub state: String,
    pub error: Option<Value>,
    pub ended_at_ms: Option<u64>,
}

impl RunEnd {
    /// Until when routing should keep the run's account off new admissions, when the run
    /// ended on a transient provider failure; `None` for any other ending. Only the
    /// error's structured class, status and retry wait are read, never its message, which
    /// can quote anything. The failure's time is the run's `ended_at`: the hosts keep no
    /// receipt time for the final attempt, and the runner records the end on its own
    /// clock right after that attempt came back, which is close enough for a wait
    /// measured in seconds.
    fn backoff_until(&self) -> Option<u64> {
        let error = self.transient()?;
        // A rate limit is routing's `account_limit_exhausted`, which the gateway sends for
        // every 429 and the auth plugins send as their `exhausted` reports. Reporting the
        // same refusal again as a backoff would tell routing of one event twice. One no
        // limit report covered is backed off at the release instead
        // ([`Self::rate_limit_until`]).
        if rate_limited(&error) {
            return None;
        }
        self.wait_over(&error)
    }

    /// [`Self::backoff_until`] for a run that ended on the provider's rate limit (an HTTP
    /// 429, or OpenCode 2's own rate-limit type when it kept no status): until when the
    /// account should stay off new admissions if routing never heard of that limit as
    /// `account_limit_exhausted`. An auth plugin reports a 429 only when it names a usage
    /// window routing knows, so a plain rate limit, such as an API key's per-minute one,
    /// would otherwise end the run telling routing nothing. Read from the same structured
    /// members as any transient failure, never the message.
    fn rate_limit_until(&self) -> Option<u64> {
        let error = self.transient()?;
        if !rate_limited(&error) {
            return None;
        }
        self.wait_over(&error)
    }

    /// The run's error, when the run ended on a transient provider failure.
    fn transient(&self) -> Option<cortexkit_role_llm_runner::run::RunError> {
        if self.state != "error" {
            return None;
        }
        let error: cortexkit_role_llm_runner::run::RunError =
            serde_json::from_value(self.error.clone()?).ok()?;
        (error.class == "transient").then_some(error)
    }

    /// When the provider's wait after `error` is over: the wait it named, else routing's
    /// default, counted from the run's end.
    fn wait_over(&self, error: &cortexkit_role_llm_runner::run::RunError) -> Option<u64> {
        let wait_ms = error
            .retry_after_secs
            .filter(|secs| secs.is_finite() && *secs >= 0.0)
            .map_or(TRANSIENT_BACKOFF_DEFAULT_MS, |secs| {
                (secs * 1000.0).round() as u64
            });
        Some(self.ended_at_ms?.saturating_add(wait_ms))
    }

    /// Whether the run ended because the provider refused its credential: the error's
    /// class is `auth_required` and the provider said so in a structured way, with an
    /// HTTP 401 or 403 (the status Claude Code's `result` and OpenCode 2's error carry)
    /// or OpenCode 2's own auth error type, `provider.auth`, which OpenCode 2 sets from
    /// the provider's structured auth error even when it keeps no status. The message is
    /// never read: it can quote anything, a user's text included. The hosts retry before
    /// a run ends, so a refusal that ends the run is one that persisted.
    fn credential_refused(&self) -> bool {
        if self.state != "error" {
            return false;
        }
        let Some(error) = self.error.clone().and_then(|error| {
            serde_json::from_value::<cortexkit_role_llm_runner::run::RunError>(error).ok()
        }) else {
            return false;
        };
        error.class == "auth_required"
            && (matches!(error.status, Some(401 | 403)) || error.provider_code == "provider.auth")
    }
}

/// Whether a run error is the provider's rate limit: an HTTP 429, or OpenCode 2's own
/// rate-limit type, which it sets even when it keeps no status.
fn rate_limited(error: &cortexkit_role_llm_runner::run::RunError) -> bool {
    error.status == Some(429) || error.provider_code == "provider.rate-limit"
}

#[derive(Clone)]
struct Admitted {
    id: String,
    account: Choice,
    run: String,
    /// The route the account was admitted for. An answer is reused only for this same
    /// provider and model: another route's account may belong to another provider.
    provider: String,
    model: String,
    module: String,
    origin: Option<String>,
    /// How the admitted credential signs in, as routing's answer names it
    /// (`account.method`, routing's `auth_method` spelling); none when the answer named
    /// no method, and then the credential's kind is unknown.
    method: Option<String>,
}

#[derive(Default)]
struct AccountForCounters {
    total: AtomicU64,
    chosen: AtomicU64,
    hold: AtomicU64,
    no_router: AtomicU64,
    refused: AtomicU64,
    /// Routing couldn't be reached, or its refusal named no code.
    unavailable: AtomicU64,
    timeout: AtomicU64,
    malformed: AtomicU64,
}

#[derive(Default)]
struct ReportCounters {
    total: AtomicU64,
    served: AtomicU64,
    exhausted: AtomicU64,
    ignored_no_admission: AtomicU64,
    ignored_account_mismatch: AtomicU64,
    ignored_run_ended: AtomicU64,
    ignored_auth_failed: AtomicU64,
}

#[derive(Default)]
struct ObservationCounters {
    total: AtomicU64,
    sent: AtomicU64,
    failed: AtomicU64,
    dropped_queue_full: AtomicU64,
}

#[derive(Default)]
struct Counters {
    account_for: AccountForCounters,
    reports: ReportCounters,
    observations: ObservationCounters,
}

enum AccountForError {
    NoRouter,
    Unavailable,
    Refused(Value),
}

/// What routing answered for one account request, and routing's refusal code when it
/// refused (a hold's `account_hold` included).
pub(crate) struct Selection {
    pub admission: Admission,
    pub refused: Option<String>,
    /// Routing answered with an admission it had committed under this admission id
    /// earlier, which expired before it started ([`admission_id`]).
    pub expired: bool,
}

/// Whether an account request that carries a plugin's request id asks routing under an
/// admission id made from that request id ([`admission_id`]). Routing looks a repeated
/// admission id up first and answers a matching request with the reply it committed, with
/// no second hold or decision. So a plugin's retry after the module stopped between
/// routing's answer and the module keeping it gets the same admission. A fresh id would
/// be admitted a second time; or, since routing pins a conversation to the account it
/// admitted and the first admission already moved that pin, the retry still expecting the
/// old pin would be refused `pin_generation_conflict`.
pub(crate) const DERIVED_ADMISSION_IDS: bool = true;

/// The admission id for attempt `attempt` (from 0) of plugin request `request_id` of
/// `session`: a UUID made from a SHA-256 of the three, the same on every retry of the
/// request. A later attempt is asked only after routing answered the earlier one expired.
pub(crate) fn admission_id(session: &str, request_id: &str, attempt: u32) -> String {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    for part in [session, request_id, &attempt.to_string()] {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    let digest = hash.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Builder::from_custom_bytes(bytes)
        .into_uuid()
        .to_string()
}

pub(crate) struct Relay {
    provider: Arc<dyn Provider>,
    latest: Mutex<BTreeMap<String, Admitted>>,
    admissions: Mutex<BTreeMap<(String, String), Vec<Admitted>>>,
    reports: tokio::sync::mpsc::Sender<(String, Value)>,
    counters: Arc<Counters>,
    // Retain keys after run end so late replies cannot log the same run again.
    no_choice_logged: Mutex<BTreeSet<(String, String)>>,
    /// The held admissions routing has been told of as `account_limit_exhausted`, by
    /// admission id, until their run releases them. A run ending on a rate limit routing
    /// never heard of this way backs its last admission's account off instead (see
    /// [`RunEnd::rate_limit_until`]); one it did hear of gets nothing more, so routing
    /// never counts the same 429 twice.
    limited: Mutex<BTreeSet<String>>,
}

impl Relay {
    /// The relay as `module_id`, the identity the running module attests: each runner
    /// asks routing for its own sessions under its own name.
    pub(crate) fn live(
        connection: std::path::PathBuf,
        nonce: Option<&subc_os::LaunchNonce>,
        module_id: &'static str,
    ) -> Arc<Self> {
        Self::new(Arc::new(live::Live::new(connection, nonce, module_id)))
    }

    pub(crate) fn new(provider: Arc<dyn Provider>) -> Arc<Self> {
        let (reports, mut rx) = tokio::sync::mpsc::channel::<(String, Value)>(128);
        let transport = provider.clone();
        let counters = Arc::new(Counters::default());
        let worker_counters = counters.clone();
        tokio::spawn(async move {
            while let Some((module, params)) = rx.recv().await {
                let kind = params["kind"].as_str().unwrap_or("unknown").to_owned();
                let failure = match tokio::time::timeout(
                    TIMEOUT,
                    transport.call(&module, "route.account_observe", params),
                )
                .await
                {
                    Ok(Ok(_)) => None,
                    // Routing's refusal code and the field it named (`detail.field`), or
                    // `unavailable` when the call never reached routing.
                    Ok(Err(refusal)) => Some((
                        refusal["code"].as_str().unwrap_or("unavailable").to_owned(),
                        refusal["detail"]["field"].as_str().map(str::to_owned),
                    )),
                    Err(_) => Some(("timeout".to_owned(), None)),
                };
                match failure {
                    None => {
                        worker_counters
                            .observations
                            .sent
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    Some((reason, field)) => {
                        worker_counters
                            .observations
                            .failed
                            .fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(target: "routing", %module, %kind, %reason, field = field.as_deref().unwrap_or(""), "account observation failed; not retried");
                    }
                }
            }
        });
        Arc::new(Self {
            provider,
            latest: Mutex::new(BTreeMap::new()),
            admissions: Mutex::new(BTreeMap::new()),
            reports,
            counters,
            no_choice_logged: Mutex::new(BTreeSet::new()),
            limited: Mutex::new(BTreeSet::new()),
        })
    }

    pub(crate) fn snapshot(&self) -> Value {
        let a = &self.counters.account_for;
        let r = &self.counters.reports;
        let o = &self.counters.observations;
        // Totals include in-flight work and reports with unrecognized or missing fields.
        json!({
            "account_for": {
                "total": a.total.load(Ordering::Relaxed),
                "chosen": a.chosen.load(Ordering::Relaxed),
                "hold": a.hold.load(Ordering::Relaxed),
                "no_router": a.no_router.load(Ordering::Relaxed),
                "refused": a.refused.load(Ordering::Relaxed),
                "unavailable": a.unavailable.load(Ordering::Relaxed),
                "timeout": a.timeout.load(Ordering::Relaxed),
                "malformed": a.malformed.load(Ordering::Relaxed),
            },
            "reports": {
                "total": r.total.load(Ordering::Relaxed),
                "served": r.served.load(Ordering::Relaxed),
                "exhausted": r.exhausted.load(Ordering::Relaxed),
                "ignored_no_admission": r.ignored_no_admission.load(Ordering::Relaxed),
                "ignored_account_mismatch": r.ignored_account_mismatch.load(Ordering::Relaxed),
                "ignored_run_ended": r.ignored_run_ended.load(Ordering::Relaxed),
                "ignored_auth_failed": r.ignored_auth_failed.load(Ordering::Relaxed),
            },
            "observations": {
                "total": o.total.load(Ordering::Relaxed),
                "sent": o.sent.load(Ordering::Relaxed),
                "failed": o.failed.load(Ordering::Relaxed),
                "dropped_queue_full": o.dropped_queue_full.load(Ordering::Relaxed),
            },
        })
    }

    #[cfg(test)]
    pub(crate) async fn account_for(
        &self,
        session: &str,
        run: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: Option<u64>,
        now: impl Fn() -> u64,
    ) -> Value {
        self.select(
            session,
            run,
            provider,
            model,
            hold_wait_max_s,
            None,
            None,
            now,
        )
        .await
        .admission
        .choice()
    }

    /// The account routing last admitted for `run` on `provider` and `model`, while the
    /// run lasts. An answer is reused only for the route it was given for.
    pub(crate) fn run_choice(
        &self,
        session: &str,
        run: &str,
        provider: &str,
        model: &str,
    ) -> Option<Choice> {
        self.admissions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&(session.to_owned(), run.to_owned()))?
            .iter()
            .rev()
            .find(|admitted| admitted.provider == provider && admitted.model == model)
            .map(|admitted| admitted.account.clone())
    }

    /// Asks routing for the account of `run`, under the caller's routing decision when
    /// the run was started with one (`decision_id`, llm-runner's `route_decision_id`):
    /// routing then answers for that decision's provider and model, or refuses it by
    /// name (`unknown_decision`), and the runner never picks another account itself.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn select(
        &self,
        session: &str,
        run: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: Option<u64>,
        decision_id: Option<&str>,
        admission_id: Option<String>,
        now: impl Fn() -> u64,
    ) -> Selection {
        let counters = &self.counters.account_for;
        counters.total.fetch_add(1, Ordering::Relaxed);
        let mut expired = false;
        // Where an attempt's headers came from, in routing's own words: `upstream` is a
        // response the provider itself sent. Routing takes only its named origins (a URL
        // refuses the whole observation), and it is claimed only for the provider whose
        // auth plugin is known to report the provider's own response headers.
        let origin = match provider {
            "anthropic" => Some("upstream".to_owned()),
            _ => None,
        };
        let id = admission_id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let result = tokio::time::timeout(TIMEOUT, async {
            let module = self.provider.discover().await.map_err(|why| match why {
                Undiscovered::NoRouter => AccountForError::NoRouter,
                Undiscovered::Unavailable => AccountForError::Unavailable,
            })?;
            let mut params = json!({
                "provider":provider,"model":model,"conversation_key":session,"admission_id":id
            });
            // How long routing may hold this conversation on a blocked account. The auth
            // plugin computes it (its own wait setting, capped by when the account's
            // prompt cache expires); without it routing keeps its default.
            if let Some(seconds) = hold_wait_max_s {
                params["hold_wait_max_s"] = json!(seconds);
            }
            if let Some(decision) = decision_id {
                params["decision_id"] = json!(decision);
            }
            let answer = self
                .provider
                .call(&module, "route.account_for", params)
                .await
                .map_err(AccountForError::Refused)?;
            Ok::<_, AccountForError>((module, answer))
        })
        .await;
        let refused = match &result {
            Ok(Err(AccountForError::Refused(error))) => error["code"].as_str().map(str::to_owned),
            _ => None,
        };
        let (outcome, counter, admission) = match result {
            // Routing answered an admission id it committed earlier and that expired
            // unstarted: the caller asks again under a new one.
            Ok(Ok((_, answer))) if answer["admission"]["state"] == "expired" => {
                expired = true;
                (
                    "expired",
                    &counters.unavailable,
                    Admission::Unavailable("expired"),
                )
            }
            Ok(Ok((module, answer))) => {
                let account = &answer["account"];
                match (
                    account["account_id"].as_str(),
                    account["credential_id"].as_str(),
                ) {
                    (Some(account_id), Some(credential_id)) => {
                        let choice = Choice {
                            account_id: account_id.to_owned(),
                            credential_id: credential_id.to_owned(),
                        };
                        let admitted = Admitted {
                            id,
                            account: choice.clone(),
                            run: run.into(),
                            provider: provider.into(),
                            model: model.into(),
                            module,
                            origin,
                            method: account["method"].as_str().map(str::to_owned),
                        };
                        self.latest
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .insert(session.into(), admitted.clone());
                        self.admissions
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .entry((session.into(), run.into()))
                            .or_default()
                            .push(admitted);
                        ("chosen", &counters.chosen, Admission::Chosen(choice))
                    }
                    _ => (
                        "malformed",
                        &counters.malformed,
                        Admission::Unavailable("malformed"),
                    ),
                }
            }
            Ok(Err(AccountForError::Refused(error))) if error["code"] == "account_hold" => {
                let admission = match error["detail"]["until_ms"].as_u64() {
                    // A hold names no account: it is on the one routing admitted for this
                    // same run and route, if there is one. An account admitted for a run
                    // that has ended, or for another provider or model, is never offered.
                    Some(until) => Admission::Hold {
                        retry_after_ms: until.saturating_sub(now()),
                        account: self.run_choice(session, run, provider, model),
                    },
                    // A hold that doesn't say until when can't be waited out.
                    None => Admission::Unavailable("malformed"),
                };
                ("hold", &counters.hold, admission)
            }
            // Routing's own word that it chooses no accounts here, and the caller should use
            // its own credential: the same as having no router.
            Ok(Err(AccountForError::Refused(error)))
                if error["code"] == "account_selection_disabled" =>
            {
                ("selection_disabled", &counters.refused, Admission::NoRouter)
            }
            Ok(Err(AccountForError::Refused(error))) => match error["code"].as_str() {
                Some(code) => {
                    if code == "admission_conflict" {
                        // Final for this admission id: never asked again under it.
                        tracing::warn!(target: "routing", session_ref = session, run_id = run,
                            admission_id = %id, "routing refused a repeated admission id that it holds for another request");
                    }
                    (
                        "refused",
                        &counters.refused,
                        Admission::Refused(code.to_owned()),
                    )
                }
                // No routing code: the call never reached routing, or its reply was
                // unreadable.
                None => (
                    "unavailable",
                    &counters.unavailable,
                    Admission::Unavailable("unreachable"),
                ),
            },
            Ok(Err(AccountForError::NoRouter)) => {
                ("no_router", &counters.no_router, Admission::NoRouter)
            }
            Ok(Err(AccountForError::Unavailable)) => (
                "unavailable",
                &counters.unavailable,
                Admission::Unavailable("unreachable"),
            ),
            Err(_) => (
                "timeout",
                &counters.timeout,
                Admission::Unavailable("timeout"),
            ),
        };
        counter.fetch_add(1, Ordering::Relaxed);
        if admission.choice().is_null()
            && self
                .no_choice_logged
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert((session.into(), run.into()))
        {
            tracing::info!(target: "routing", session_ref = session, run_id = run, outcome, "account selection returned no choice");
        }
        Selection {
            admission,
            refused,
            expired,
        }
    }

    fn observe(&self, admission: &Admitted, sequence: &str, kind: &str, mut fields: Value) {
        let counters = &self.counters.observations;
        counters.total.fetch_add(1, Ordering::Relaxed);
        fields["kind"] = json!(kind);
        fields["admission_id"] = json!(admission.id);
        fields["event_id"] = json!(format!("{}:{sequence}:{kind}", admission.id));
        match self.reports.try_send((admission.module.clone(), fields)) {
            Ok(()) => {
                if kind == "account_limit_exhausted" {
                    self.limited
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .insert(admission.id.clone());
                }
            }
            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                counters.dropped_queue_full.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(target: "routing", "account observation queue full; observation dropped");
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                counters.failed.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(target: "routing", "account observation worker closed; observation dropped");
            }
        }
    }

    pub(crate) fn report(&self, session: &str, sequence: u64, report: &Value) {
        let counters = &self.counters.reports;
        counters.total.fetch_add(1, Ordering::Relaxed);
        if report["outcome"] == "auth_failed" {
            counters.ignored_auth_failed.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let Some(admission) = self
            .latest
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session)
            .cloned()
        else {
            counters
                .ignored_no_admission
                .fetch_add(1, Ordering::Relaxed);
            return;
        };
        if report["account_id"] != admission.account.account_id.as_str()
            || (report
                .get("credential_id")
                .is_some_and(|c| !c.is_null() && *c != admission.account.credential_id.as_str()))
        {
            counters
                .ignored_account_mismatch
                .fetch_add(1, Ordering::Relaxed);
            return;
        }
        // Keep reports ahead of the matching run_finished in the send queue, and
        // ignore delayed reports after that run released its admissions.
        let admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        if !admissions
            .get(&(session.into(), admission.run.clone()))
            .is_some_and(|list| list.iter().any(|a| a.id == admission.id))
        {
            counters.ignored_run_ended.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let seq = sequence.to_string();
        match report["outcome"].as_str() {
            Some("served") => {
                counters.served.fetch_add(1, Ordering::Relaxed);
                self.observe(
                    &admission,
                    &seq,
                    "admission_started",
                    json!({"run_id":admission.run}),
                );
                let Some(headers) = report["headers"].as_object() else {
                    return;
                };
                let headers: serde_json::Map<String, Value> = headers
                    .iter()
                    .map(|(k, v)| (k.to_ascii_lowercase(), v.clone()))
                    .collect();
                let mut attempt = json!({"headers":headers});
                if let Some(origin) = &admission.origin {
                    attempt["upstream_origin"] = json!(origin);
                }
                self.observe(&admission, &seq, "attempt", attempt);
            }
            Some("exhausted") => {
                counters.exhausted.fetch_add(1, Ordering::Relaxed);
                // `window` is the limit's span; `pool` names the part of the account it
                // covers, in routing's own pool names, and no pool means the whole
                // account (routing's `account_limit_exhausted`). A report naming any
                // other span, or a pool outside routing's name alphabet, is dropped:
                // routing would read an unusable pool as the whole account.
                let limit_window = match report["window"].as_str() {
                    Some("5h") => "five_hour",
                    Some("7d") => "seven_day",
                    other => {
                        tracing::warn!(target: "routing", window = ?other, "dropped an exhausted report naming no known limit window");
                        return;
                    }
                };
                let mut fields = json!({"limit_window": limit_window});
                match report.get("pool") {
                    None | Some(Value::Null) => {}
                    Some(Value::String(pool))
                        if (1..=64).contains(&pool.len())
                            && pool.bytes().all(|b| {
                                b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-".contains(&b)
                            }) =>
                    {
                        fields["pool"] = json!(pool);
                    }
                    Some(other) => {
                        tracing::warn!(target: "routing", pool = %other, "dropped an exhausted report naming an unusable pool");
                        return;
                    }
                }
                if let Some(reset) = report["resets_at"].as_u64() {
                    fields["resets_at_ms"] = json!(reset);
                    fields["resets_at_source"] = json!("header");
                }
                self.observe(&admission, &seq, "account_limit_exhausted", fields);
            }
            _ => {}
        }
    }

    /// A provider's rate-limit refusal of a request on a routed account, from the module's
    /// own gateway: routing hears `account_limit_exhausted` for the session's latest
    /// admission, under a report's checks (the refused account is that admission's, and
    /// its run still holds it). It counts among the reports, as `exhausted`.
    pub(crate) fn rate_limited(&self, session: &str, sequence: u64, limit: &RateLimited) {
        let counters = &self.counters.reports;
        counters.total.fetch_add(1, Ordering::Relaxed);
        let Some(admission) = self
            .latest
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session)
            .cloned()
        else {
            counters
                .ignored_no_admission
                .fetch_add(1, Ordering::Relaxed);
            return;
        };
        if admission.account != limit.account {
            counters
                .ignored_account_mismatch
                .fetch_add(1, Ordering::Relaxed);
            return;
        }
        // As for a report: queued ahead of the run's run_finished, and dropped once the
        // run has released its admissions.
        let admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        if !admissions
            .get(&(session.into(), admission.run.clone()))
            .is_some_and(|list| list.iter().any(|a| a.id == admission.id))
        {
            counters.ignored_run_ended.fetch_add(1, Ordering::Relaxed);
            return;
        }
        counters.exhausted.fetch_add(1, Ordering::Relaxed);
        let mut fields = json!({});
        if let Some(window) = limit.limit_window {
            fields["limit_window"] = json!(window);
        }
        if let Some((at_ms, source)) = limit.resets_at {
            fields["resets_at_ms"] = json!(at_ms);
            fields["resets_at_source"] = json!(source.as_str());
        }
        if !limit.headers.is_empty() {
            fields["headers"] = json!(limit.headers);
            if let Some(origin) = &admission.origin {
                fields["upstream_origin"] = json!(origin);
            }
        }
        self.observe(
            &admission,
            &sequence.to_string(),
            "account_limit_exhausted",
            fields,
        );
    }

    /// Releases every admission of `run`: routing hears `run_finished` for each.
    pub(crate) fn run_finished(&self, session: &str, run: &str) {
        self.release(session, run, None);
    }

    /// `run` ended as `end` says, its terminal record committed. Routing first hears why
    /// on the run's most recent admission, the one its final attempt went out on. A run
    /// that ended on a transient provider failure sends `transient_backoff`, so no runner
    /// is admitted to that account until the provider's wait is over. So does a run that
    /// ended on a rate limit routing hasn't heard of as `account_limit_exhausted` for that
    /// admission. A run whose API
    /// key the provider refused sends `credential_refused`, so routing stops handing that
    /// key out to anyone. Then the run's admissions are released as
    /// [`Relay::run_finished`] does. A run routing admitted nothing for, such as one
    /// whose host chose its own account, holds no admission and sends nothing.
    pub(crate) fn run_ended(&self, session: &str, run: &str, end: &RunEnd) {
        self.release(session, run, Some(end));
    }

    fn release(&self, session: &str, run: &str, end: Option<&RunEnd>) {
        let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        let released = admissions
            .remove(&(session.into(), run.into()))
            .unwrap_or_default();
        // Sent ahead of the release, through the same queue: routing reads the ending
        // while the admission is still held.
        if let (Some(last), Some(end)) = (released.last(), end) {
            let limit_reported = self
                .limited
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(&last.id);
            if let Some(retry_at_ms) = end.backoff_until() {
                self.observe(
                    last,
                    "end",
                    "transient_backoff",
                    json!({"retry_at_ms": retry_at_ms}),
                );
            } else if let Some(retry_at_ms) = end.rate_limit_until().filter(|_| !limit_reported) {
                // The host's auth plugin didn't report this 429 (it names no usage window
                // routing knows, or the plugin reports none), so routing would otherwise
                // keep admitting the account. Logged to show which provider's plugin left
                // its rate limits unreported.
                tracing::info!(target: "routing", session_ref = session, run_id = run, provider = %last.provider, "a rate limit routing never heard of as account_limit_exhausted backs the account off instead");
                self.observe(
                    last,
                    "end",
                    "transient_backoff",
                    json!({"retry_at_ms": retry_at_ms}),
                );
            } else if end.credential_refused() {
                match last.method.as_deref() {
                    Some(method) if REFUSABLE_METHODS.contains(&method) => {
                        self.observe(last, "end", "credential_refused", json!({}));
                    }
                    // A refused sign-in pauses for signing in again, and routing has no
                    // block to apply for it.
                    Some(_) => {}
                    // Without the method, an API key can't be told from a sign-in, and
                    // blocking a sign-in that only needs renewing would take a working
                    // account away from every runner.
                    None => {
                        tracing::info!(target: "routing", session_ref = session, run_id = run, "credential refusal not reported: routing named no sign-in method for the admission");
                    }
                }
            }
        }
        for admission in released {
            self.observe(&admission, "end", "run_finished", json!({"run_id":run}));
            self.limited
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&admission.id);
        }
    }
}

/// The account routing admitted for one fork attempt (llm-runner `fork_answer`), and the
/// routing module that admitted it, which its release goes to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ForkAdmitted {
    pub admission_id: String,
    pub module: String,
    pub account: Choice,
    /// Routing's `service_tier_chosen`, absent when it chose the standard tier.
    pub service_tier: Option<String>,
}

/// What routing answered a fork attempt's account request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ForkAdmission {
    /// Routing admitted an account; the caller still compares it with the head's.
    Admitted(ForkAdmitted),
    /// Routing refused, with its refusal code.
    Refused(String),
    /// Routing was asked but gave no usable answer: why.
    Unavailable(&'static str),
    /// No routing module chooses accounts here.
    NoRouter,
}

/// A fork's own account request: the head's frozen route and account, under the fork's
/// own conversation key and admission id (llm-runner `fork_answer.routing_keys`).
pub(crate) struct ForkAccountRequest<'a> {
    pub provider: &'a str,
    pub model: &'a str,
    pub conversation_key: &'a str,
    pub admission_id: &'a str,
    pub requested: &'a Choice,
}

impl Relay {
    /// The account routing admitted last for session `session`, with the provider and
    /// model it was admitted for: what a fork prepared now pins as the head's account.
    pub(crate) fn latest_admission(&self, session: &str) -> Option<(Choice, String, String)> {
        self.latest
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session)
            .map(|admitted| {
                (
                    admitted.account.clone(),
                    admitted.provider.clone(),
                    admitted.model.clone(),
                )
            })
    }

    /// Ask routing for one fork attempt's account (llm-runner `fork_answer.routing_admission`).
    /// The request names the head's frozen provider and model and asks for the head's
    /// account (`requested_account`), but routing may answer another: the caller compares
    /// before any model call. `hold_wait_max_s` is 0, since a fork never waits out a held
    /// account, and no decision or parent conversation is named. Nothing is kept here: a
    /// fork's admission is released with [`Relay::fork_release`], never by a head's run.
    pub(crate) async fn fork_account_for(&self, request: ForkAccountRequest<'_>) -> ForkAdmission {
        let result = tokio::time::timeout(TIMEOUT, async {
            let module = self.provider.discover().await.map_err(|why| match why {
                Undiscovered::NoRouter => AccountForError::NoRouter,
                Undiscovered::Unavailable => AccountForError::Unavailable,
            })?;
            let params = fork_account_params(&request);
            let answer = self
                .provider
                .call(&module, "route.account_for", params)
                .await
                .map_err(AccountForError::Refused)?;
            Ok::<_, AccountForError>((module, answer))
        })
        .await;
        match result {
            Ok(Ok((module, answer))) => {
                let account = &answer["account"];
                match (
                    account["account_id"].as_str(),
                    account["credential_id"].as_str(),
                ) {
                    (Some(account_id), Some(credential_id)) => {
                        ForkAdmission::Admitted(ForkAdmitted {
                            admission_id: request.admission_id.to_owned(),
                            module,
                            account: Choice {
                                account_id: account_id.to_owned(),
                                credential_id: credential_id.to_owned(),
                            },
                            service_tier: answer["service_tier_chosen"].as_str().map(str::to_owned),
                        })
                    }
                    _ => ForkAdmission::Unavailable("malformed"),
                }
            }
            Ok(Err(AccountForError::Refused(error)))
                if error["code"] == "account_selection_disabled" =>
            {
                ForkAdmission::NoRouter
            }
            Ok(Err(AccountForError::Refused(error))) => match error["code"].as_str() {
                Some(code) => ForkAdmission::Refused(code.to_owned()),
                None => ForkAdmission::Unavailable("unreachable"),
            },
            Ok(Err(AccountForError::NoRouter)) => ForkAdmission::NoRouter,
            Ok(Err(AccountForError::Unavailable)) => ForkAdmission::Unavailable("unreachable"),
            Err(_) => ForkAdmission::Unavailable("timeout"),
        }
    }

    /// Release a fork attempt's admission `admission_id`, which routing module `module`
    /// made for the fork attempt's run `run_id`: `route.account_observe` `run_finished`,
    /// as a head run's admissions are released when the run ends.
    pub(crate) fn fork_release(&self, module: &str, admission_id: &str, run_id: &str) {
        let admitted = Admitted {
            id: admission_id.to_owned(),
            account: Choice {
                account_id: String::new(),
                credential_id: String::new(),
            },
            run: run_id.to_owned(),
            provider: String::new(),
            model: String::new(),
            module: module.to_owned(),
            origin: None,
            method: None,
        };
        self.observe(&admitted, "end", "run_finished", json!({"run_id": run_id}));
    }
}

/// The `route.account_for` parameters of a fork attempt's account request.
fn fork_account_params(request: &ForkAccountRequest<'_>) -> Value {
    json!({
        "provider": request.provider,
        "model": request.model,
        "conversation_key": request.conversation_key,
        "admission_id": request.admission_id,
        "hold_wait_max_s": 0,
        "requested_account": {
            "account_id": request.requested.account_id,
            "credential_id": request.requested.credential_id,
        },
    })
}
