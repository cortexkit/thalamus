//! Best-effort runner account relay, authorized by the manifest's routing/v1
//! runner declaration. Routing failures leave account selection to the host.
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

#[async_trait]
pub(crate) trait Provider: Send + Sync {
    async fn call(&self, module: &str, method: &str, params: Value) -> Result<Value, Value>;
    async fn discover(&self) -> Option<String>;
}

#[derive(Clone)]
struct Admission {
    id: String,
    account: Value,
    run: String,
    module: String,
    origin: Option<String>,
}

#[derive(Default)]
struct AccountForCounters {
    total: AtomicU64,
    chosen: AtomicU64,
    hold: AtomicU64,
    no_router: AtomicU64,
    refused: AtomicU64,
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
    Refused(Value),
}

/// What routing answered for one account request: the choice the auth plugin gets
/// (null when there is none), and routing's refusal code when it refused.
pub(crate) struct Selection {
    pub choice: Value,
    pub refused: Option<String>,
}

pub(crate) struct Relay {
    provider: Arc<dyn Provider>,
    latest: Mutex<BTreeMap<String, Admission>>,
    admissions: Mutex<BTreeMap<(String, String), Vec<Admission>>>,
    reports: tokio::sync::mpsc::Sender<(String, Value)>,
    counters: Arc<Counters>,
    // Retain keys after run end so late replies cannot log the same run again.
    no_choice_logged: Mutex<BTreeSet<(String, String)>>,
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
        self.select(session, run, provider, model, hold_wait_max_s, None, now)
            .await
            .choice
    }

    /// The account routing most recently chose for `run`, if it chose one.
    pub(crate) fn run_choice(&self, session: &str, run: &str) -> Option<Value> {
        self.admissions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&(session.to_owned(), run.to_owned()))
            .and_then(|admissions| admissions.last())
            .map(|admission| admission.account.clone())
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
        now: impl Fn() -> u64,
    ) -> Selection {
        let counters = &self.counters.account_for;
        counters.total.fetch_add(1, Ordering::Relaxed);
        // Where an attempt's headers came from, in routing's own words: `upstream` is a
        // response the provider itself sent. Routing takes only its named origins (a URL
        // refuses the whole observation), and it is claimed only for the provider whose
        // auth plugin is known to report the provider's own response headers.
        let origin = match provider {
            "anthropic" => Some("upstream".to_owned()),
            _ => None,
        };
        let id = uuid::Uuid::new_v4().to_string();
        let result = tokio::time::timeout(TIMEOUT, async {
            let module = self
                .provider
                .discover()
                .await
                .ok_or(AccountForError::NoRouter)?;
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
        let (outcome, counter, choice) = match result {
            Ok(Ok((module, answer))) => {
                let account = &answer["account"];
                if !account["account_id"].is_string() || !account["credential_id"].is_string() {
                    ("malformed", &counters.malformed, Value::Null)
                } else {
                    let choice = json!({"account_id":account["account_id"],"credential_id":account["credential_id"]});
                    let admission = Admission {
                        id,
                        account: choice.clone(),
                        run: run.into(),
                        module,
                        origin,
                    };
                    self.latest
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .insert(session.into(), admission.clone());
                    self.admissions
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .entry((session.into(), run.into()))
                        .or_default()
                        .push(admission);
                    ("chosen", &counters.chosen, choice)
                }
            }
            Ok(Err(AccountForError::Refused(error))) if error["code"] == "account_hold" => {
                let choice = error["detail"]["until_ms"]
                    .as_u64()
                    .and_then(|until| {
                        self.latest
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .get(session)
                            .map(|a| (until, a.account.clone()))
                    })
                    .map(|(until, mut choice)| {
                        choice["hold"] = json!({"retry_after_ms":until.saturating_sub(now())});
                        choice
                    })
                    .unwrap_or(Value::Null);
                ("hold", &counters.hold, choice)
            }
            Ok(Err(AccountForError::NoRouter)) => ("no_router", &counters.no_router, Value::Null),
            Ok(Err(AccountForError::Refused(_))) => ("refused", &counters.refused, Value::Null),
            Err(_) => ("timeout", &counters.timeout, Value::Null),
        };
        counter.fetch_add(1, Ordering::Relaxed);
        if choice.is_null()
            && self
                .no_choice_logged
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert((session.into(), run.into()))
        {
            tracing::info!(target: "routing", session_ref = session, run_id = run, outcome, "account selection returned no choice");
        }
        Selection { choice, refused }
    }

    fn observe(&self, admission: &Admission, sequence: &str, kind: &str, mut fields: Value) {
        let counters = &self.counters.observations;
        counters.total.fetch_add(1, Ordering::Relaxed);
        fields["kind"] = json!(kind);
        fields["admission_id"] = json!(admission.id);
        fields["event_id"] = json!(format!("{}:{sequence}:{kind}", admission.id));
        match self.reports.try_send((admission.module.clone(), fields)) {
            Ok(()) => {}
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
        if report["account_id"] != admission.account["account_id"]
            || (report
                .get("credential_id")
                .is_some_and(|c| !c.is_null() && *c != admission.account["credential_id"]))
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

    pub(crate) fn run_finished(&self, session: &str, run: &str) {
        let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        for admission in admissions
            .remove(&(session.into(), run.into()))
            .unwrap_or_default()
        {
            self.observe(&admission, "end", "run_finished", json!({"run_id":run}));
        }
    }
}
