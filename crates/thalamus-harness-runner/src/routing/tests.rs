use super::*;

#[tokio::test(start_paused = true)]
async fn a_finished_run_releases_its_no_choice_log_key() {
    let fake = Fake::new();
    *fake.module.lock().unwrap() = None;
    let relay = Relay::new(fake.clone());
    for run in ["finished", "live"] {
        assert_eq!(
            relay
                .account_for("s", run, "anthropic", "opus", None, || 100)
                .await,
            Value::Null
        );
    }
    relay.release("s", "finished", None);
    {
        let runs = relay.unrouted.lock().unwrap();
        assert_eq!(runs.len(), 1);
        assert!(runs[&("s".into(), "live".into())]
            .logged
            .load(Ordering::Relaxed));
    }

    *fake.module.lock().unwrap() = Some("router".into());
    fake.account_pending.store(true, Ordering::Relaxed);
    let mut ask =
        std::pin::pin!(relay.account_for("s", "asking", "anthropic", "opus", None, || 100));
    assert!(futures_util::poll!(&mut ask).is_pending());
    relay.release("s", "asking", None);
    assert_eq!(ask.await, Value::Null);
    assert_eq!(
        relay.unrouted.lock().unwrap().len(),
        1,
        "a late answer must not add a finished run back to the map"
    );
}

#[tokio::test(start_paused = true)]
async fn a_reminder_goes_out_as_its_turn_did_where_nobody_chooses_accounts() {
    let fake = Fake::new();
    *fake.module.lock().unwrap() = None;
    let relay = Relay::new(fake.clone());
    let reminder = || relay.answer_check_choice("s", "run", "anthropic", "opus", None);
    assert!(reminder().is_none(), "the turn has sent nothing yet");
    relay
        .account_for("s", "run", "anthropic", "opus", None, || 100)
        .await;
    assert_eq!(reminder().unwrap().admission, Admission::NoRouter);
    relay.release("s", "run", None);
    assert!(reminder().is_none(), "the turn is over");
}
use std::collections::VecDeque;

#[cfg(test)]
mod after_sleep;
mod fork_of;
#[cfg(test)]
mod paid_credits;
#[cfg(test)]
mod request_order;

pub type AccountAnswer = Box<dyn FnOnce() -> Result<Value, Value> + Send>;

/// Fill in routing's echoes on scripted account answers. An explicit member is left
/// intact so tests can script an unreadable or mismatched echo.
pub(crate) fn account_answer_with_echoes(mut answer: Value, request: &Value) -> Value {
    if answer["account"].is_object() {
        if answer.get("admission").is_none() {
            answer["admission"] = json!({"state":"committed"});
        }
        if let Some(admission) = answer["admission"].as_object_mut() {
            admission
                .entry("id")
                .or_insert_with(|| request["admission_id"].clone());
        }
        if let Some(decision) = request.get("decision_id") {
            if answer.get("reason").is_none() {
                answer["reason"] = json!({});
            }
            if let Some(reason) = answer["reason"].as_object_mut() {
                reason
                    .entry("decision_id")
                    .or_insert_with(|| decision.clone());
            }
        }
    }
    answer
}

/// A store of its own for a test's routing outbox, in a fresh scratch folder.
pub fn scratch_store(label: &str) -> Arc<cortexkit_store::SqliteStore> {
    use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
    let path = crate::tests::scratch::scratch(label).join("store.db");
    Arc::new(
        crate::removals::open(&StorageDescriptor {
            module_id: "routing-tests".into(),
            storage_namespace: "routing-tests".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: path.display().to_string(),
            },
        })
        .expect("a scratch store opens"),
    )
}

type VerdictGate = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

pub struct Fake {
    pub calls: Mutex<Vec<(String, String, Value)>>,
    pub scoped_calls: Mutex<Vec<(SessionScope, String, Value)>>,
    pub answer: Mutex<Result<Value, Value>>,
    /// What routing says about a used-up plan.
    pub pool_block: Mutex<Result<Value, CallFailure>>,
    pub account_script: Mutex<VecDeque<AccountAnswer>>,
    pub module: Mutex<Option<String>>,
    pub capabilities: Mutex<Option<BTreeSet<String>>>,
    pub budget_discoveries: std::sync::atomic::AtomicUsize,
    pub budget_discovery_stalled: std::sync::atomic::AtomicBool,
    pub budget_route_stalled: std::sync::atomic::AtomicBool,
    pub budget_missing: std::sync::atomic::AtomicBool,
    pub budget_owner: Mutex<String>,
    pub budget_catalog: Mutex<BudgetCatalog>,
    pub budget_catalog_reads: AtomicU64,
    pub budget_generation: tokio::sync::watch::Sender<u64>,
    /// What the budget owner lists beside `budget/v1`; an owner from before the optional
    /// capabilities lists nothing.
    pub budget_lists: Mutex<BTreeSet<String>>,
    pub verdict_reply: Mutex<Result<Value, CallFailure>>,
    pub(crate) verdict_script: Mutex<VecDeque<Result<Value, CallFailure>>>,
    pub verdict_gate: Mutex<Option<VerdictGate>>,
    pub budget_release_reply: Mutex<Result<Value, CallFailure>>,
    pub budget_withdraw_reply: Mutex<Result<Value, CallFailure>>,
    /// The daemon refuses every call under a scope: its epoch isn't live any more.
    pub scope_ended: std::sync::atomic::AtomicBool,
    pub budget_release_stalled: std::sync::atomic::AtomicBool,
    /// Discovery fails as when the daemon can't be reached.
    pub unreachable: std::sync::atomic::AtomicBool,
    account_pending: std::sync::atomic::AtomicBool,
    pub account_release: Mutex<Option<std::sync::Arc<tokio::sync::Notify>>>,
    /// The daemon refuses the next account calls itself with this code, as it does while
    /// routing restarts: routing's handler never sees them.
    pub(crate) account_daemon: Mutex<Option<String>>,
    pub observation_pending: std::sync::atomic::AtomicBool,
    /// How the next observations are answered, one each, before `observation_answer`.
    observation_replies: Mutex<VecDeque<Result<Value, CallFailure>>>,
    observation_answer: Mutex<Result<Value, CallFailure>>,
    /// A scoped observation can't be carried, as when its run's scope is gone.
    pub scoped_unreachable: std::sync::atomic::AtomicBool,
    changed: tokio::sync::Notify,
}
impl Fake {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(vec![]),
            scoped_calls: Mutex::new(vec![]),
            answer: Mutex::new(Ok(
                json!({"account":{"account_id":"a","credential_id":"c"}}),
            )),
            pool_block: Mutex::new(Ok(json!({"blocked": false}))),
            account_script: Mutex::new(VecDeque::new()),
            module: Mutex::new(Some("router".into())),
            capabilities: Mutex::new(Some(BTreeSet::from(["account_warm_credential".into()]))),
            budget_discoveries: Default::default(),
            budget_discovery_stalled: Default::default(),
            budget_route_stalled: Default::default(),
            budget_missing: Default::default(),
            budget_owner: Mutex::new(LEGACY_BUDGET_OWNER.into()),
            budget_catalog: Mutex::new(BudgetCatalog::Unknown),
            budget_catalog_reads: Default::default(),
            budget_generation: tokio::sync::watch::channel(0).0,
            budget_lists: Default::default(),
            verdict_reply: Mutex::new(Ok(json!({"decision": "allow"}))),
            verdict_script: Default::default(),
            verdict_gate: Mutex::new(None),
            budget_release_reply: Mutex::new(Ok(json!({"released": false}))),
            budget_withdraw_reply: Mutex::new(Ok(json!({"withdrawn": true}))),
            scope_ended: Default::default(),
            budget_release_stalled: Default::default(),
            unreachable: std::sync::atomic::AtomicBool::new(false),
            account_pending: std::sync::atomic::AtomicBool::new(false),
            account_release: Mutex::new(None),
            account_daemon: Mutex::new(None),
            observation_pending: std::sync::atomic::AtomicBool::new(false),
            observation_replies: Mutex::new(VecDeque::new()),
            observation_answer: Mutex::new(Ok(json!({"observation":{"duplicate":false}}))),
            scoped_unreachable: std::sync::atomic::AtomicBool::new(false),
            changed: tokio::sync::Notify::new(),
        })
    }

    pub fn account_requests(&self) -> Vec<Value> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, method, _)| method == "route.account_for")
            .map(|(_, _, body)| body.clone())
            .collect()
    }

    pub async fn account_asks(&self, count: usize) {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let changed = self.changed.notified();
                if self.account_requests().len() >= count {
                    return;
                }
                changed.await;
            }
        })
        .await
        .expect("routing question arrived");
    }
    pub async fn observations(&self, count: usize) -> Vec<Value> {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let changed = self.changed.notified();
                let calls: Vec<_> = self
                    .calls
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(_, method, _)| method == "route.account_observe")
                    .map(|(_, _, params)| params.clone())
                    .collect();
                if calls.len() >= count {
                    return calls;
                }
                changed.await;
            }
        })
        .await
        .expect("routing observations arrived")
    }
}

#[tokio::test]
async fn routing_decision_lease_survives_reopen_but_legacy_rows_are_not_grants() {
    let store = scratch_store("routing-decision-lease");
    let peer = Fake::new();
    let relay = Relay::open(peer.clone(), store.clone(), None).unwrap();
    for (run, decision, lease) in [
        ("restricted", Some("d1"), Some(500)),
        ("missing-lease", Some("d1"), None),
        ("ordinary", None, Some(500)),
    ] {
        let mut answer = json!({"account":{"account_id":"one","credential_id":"key"}});
        if let Some(lease) = lease {
            answer["pin"]["lease_valid_until_ms"] = json!(lease);
        }
        *peer.answer.lock().unwrap() = Ok(answer);
        assert!(matches!(
            relay
                .select("chat", run, "p", "m", None, decision, None, || 100)
                .await
                .admission,
            Admission::Chosen(_)
        ));
    }
    peer.observations(3).await;
    drop(relay);
    let reopened = Relay::open(peer.clone(), store.clone(), None).unwrap();
    assert!(reopened
        .decision_choice("chat", "restricted", "p", "m", "d1", 499)
        .is_some());
    assert!(reopened
        .decision_choice("chat", "restricted", "p", "m", "d1", 500)
        .is_none());
    assert!(reopened
        .decision_choice("chat", "restricted", "p", "m", "other", 100)
        .is_none());
    assert!(reopened
        .decision_choice("chat", "missing-lease", "p", "m", "d1", 100)
        .is_none());
    let ordinary_has_lease: bool = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT json_type(account,'$.decision_lease_until_ms') IS NOT NULL
         FROM harness_runner_routing_admissions WHERE run_id='ordinary'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert!(!ordinary_has_lease);
    reopened.remove_decision_leases("chat", "restricted", "one", "key");
    assert!(reopened
        .decision_choice("chat", "restricted", "p", "m", "d1", 100)
        .is_none());
    drop(reopened);
    let reopened = Relay::open(peer, store, None).unwrap();
    assert!(reopened
        .decision_choice("chat", "restricted", "p", "m", "d1", 100)
        .is_none());
}

#[tokio::test]
async fn routing_decision_fork_asks_for_its_own_grant_without_preserving_the_head_login() {
    let peer = Fake::new();
    let relay = Relay::new(peer.clone());
    let old = relay
        .select("chat", "head-run", "p", "m", None, None, None, || 100)
        .await;
    let Admission::Chosen(old) = old.admission else {
        panic!("expected a head account")
    };
    *peer.answer.lock().unwrap() = Ok(
        json!({"account":{"account_id":"another","credential_id":"wrong"},
        "reason":{"decision_id":"not-the-head-decision"}}),
    );
    let request = super::forks::ForkAccountRequest {
        fork_id: "fork",
        run_id: "fork-run",
        head_session: "chat",
        provider: "p",
        model: "m",
        conversation_key: "fork-chat",
        admission_id: "fork-admission",
        requested: Some(&old),
    };
    let answer = relay
        .fork_account_for_until(request, None, Some("head-decision"))
        .await;
    let super::forks::ForkAdmission::Refused(error) = answer else {
        panic!("expected a decision refusal")
    };
    assert_eq!(error["code"], "unknown_decision");
    let asks = peer.account_requests();
    assert_eq!(asks[1]["decision_id"], "head-decision");
    assert_eq!(asks[1]["admission_id"], "fork-admission");
    assert!(asks[1].get("requested_account").is_none());
    assert!(asks[1].get("fork_of").is_none());
}
#[async_trait]
impl Provider for Fake {
    async fn call_scoped(
        &self,
        scope: &SessionScope,
        module: &str,
        method: &str,
        params: Value,
    ) -> Result<Value, CallFailure> {
        if method == "budget.verdict" && self.budget_route_stalled.load(Ordering::SeqCst) {
            return std::future::pending().await;
        }
        self.scoped_calls
            .lock()
            .unwrap()
            .push((scope.clone(), method.into(), params.clone()));
        if self.scope_ended.load(Ordering::SeqCst) {
            return Err(CallFailure::ScopeEnded);
        }
        if method == "route.account_observe" && self.scoped_unreachable.load(Ordering::SeqCst) {
            return Err(CallFailure::ScopeUnavailable);
        }
        self.call(module, method, params).await
    }

    fn capabilities(&self, _: &str) -> Option<BTreeSet<String>> {
        self.capabilities.lock().unwrap().clone()
    }
    fn cached_capabilities(&self, module: &str) -> Option<BTreeSet<String>> {
        self.capabilities(module)
    }
    async fn discover(&self) -> Result<String, Undiscovered> {
        if self.unreachable.load(Ordering::Relaxed) {
            return Err(Undiscovered::Unavailable);
        }
        self.module
            .lock()
            .unwrap()
            .clone()
            .ok_or(Undiscovered::NoRouter)
    }
    async fn discover_budget(&self) -> Result<String, CallFailure> {
        self.budget_discoveries.fetch_add(1, Ordering::SeqCst);
        if self.budget_discovery_stalled.load(Ordering::SeqCst) {
            return std::future::pending().await;
        }
        if self.budget_missing.load(Ordering::SeqCst) {
            return Err(CallFailure::Unreachable);
        }
        Ok(self.budget_owner.lock().unwrap().clone())
    }

    async fn budget_catalog(&self) -> BudgetCatalog {
        self.budget_catalog_reads.fetch_add(1, Ordering::SeqCst);
        *self.budget_catalog.lock().unwrap()
    }

    async fn watch_budget_catalog(&self, updates: &tokio::sync::mpsc::Sender<()>) {
        let mut changes = self.budget_generation.subscribe();
        while updates.send(()).await.is_ok() && changes.changed().await.is_ok() {}
    }
    async fn lists_capability(&self, module: &str, capability: &str) -> Result<bool, CallFailure> {
        Ok(module == LEGACY_BUDGET_OWNER && self.budget_lists.lock().unwrap().contains(capability))
    }
    async fn call(&self, module: &str, method: &str, params: Value) -> Result<Value, CallFailure> {
        if method == cortexkit_role_budget::RELEASE
            && self.budget_release_stalled.load(Ordering::SeqCst)
        {
            return std::future::pending().await;
        }
        self.calls
            .lock()
            .unwrap()
            .push((module.into(), method.into(), params.clone()));
        self.changed.notify_one();
        if method == "route.pool_block" {
            self.pool_block.lock().unwrap().clone()
        } else if method == "budget.release" {
            self.budget_release_reply.lock().unwrap().clone()
        } else if method == "budget.withdraw" {
            self.budget_withdraw_reply.lock().unwrap().clone()
        } else if method == "budget.verdict" {
            let reply = self
                .verdict_script
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| self.verdict_reply.lock().unwrap().clone());
            let gate = self.verdict_gate.lock().unwrap().take();
            if let Some((entered, release)) = gate {
                let _ = entered.send(());
                let _ = release.await;
            }
            reply
        } else if method == "route.account_observe" {
            if self.observation_pending.load(Ordering::Relaxed) {
                return std::future::pending().await;
            }
            if let Some(reply) = self.observation_replies.lock().unwrap().pop_front() {
                return reply;
            }
            self.observation_answer.lock().unwrap().clone()
        } else if method == "route.account_release" {
            Ok(json!({"release": {"admission_id": params["admission_id"],
                "state": null, "released": false, "lease_ended": false}}))
        } else {
            let release = self.account_release.lock().unwrap().take();
            if let Some(release) = release {
                release.notified().await;
            }
            if self.account_pending.load(Ordering::Relaxed) {
                return std::future::pending().await;
            }
            if let Some(code) = self.account_daemon.lock().unwrap().clone() {
                return Err(CallFailure::Daemon(json!({"code": code, "detail": null})));
            }
            // A stored refusal naming a code is routing's; null is a call nothing answered.
            let scripted = self.account_script.lock().unwrap().pop_front();
            let answer = match scripted {
                Some(answer) => answer(),
                None => self.answer.lock().unwrap().clone(),
            };
            answer
                .map(|answer| account_answer_with_echoes(answer, &params))
                .map_err(|refusal| {
                    if refusal["code"].is_string() {
                        CallFailure::Refused(refusal)
                    } else {
                        CallFailure::Unreachable
                    }
                })
        }
    }
}

pub fn capacity_refusal_sample() -> Value {
    serde_json::from_str(include_str!(
        "../../../thalamus-harness-module/test-vectors/striatum-route-concurrency-full-v1.2/account-for.reply.json"
    ))
    .unwrap()
}

#[test]
fn routing_capacity_sample_checksums_match_the_upstream_manifest() {
    use sha2::{Digest, Sha256};
    let folder = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("test-vectors/striatum-route-concurrency-full-v1.2");
    let manifest = std::fs::read_to_string(folder.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "2d0278c678c9e1a75c7463a4dbbcc653ce7f77c203a3c3f60444a87b12efb5d1"
    );
    for entry in manifest.lines() {
        let (expected, name) = entry.split_once("  ").unwrap();
        assert_eq!(
            format!(
                "{:x}",
                Sha256::digest(std::fs::read(folder.join(name)).unwrap())
            ),
            expected,
            "{name}"
        );
    }
}

#[tokio::test]
async fn routing_capacity_refusal_names_only_the_absolute_reset_for_waiting_callers() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    let sample = capacity_refusal_sample();
    let reset = sample["detail"]["reset_at_ms"].as_u64().unwrap();
    let ask = async |refusal| {
        *fake.answer.lock().unwrap() = Err(refusal);
        relay
            .select("s", "r", "anthropic", "opus", None, None, None, || {
                reset - 12_000
            })
            .await
    };
    let selection = ask(sample.clone()).await;
    assert_eq!(
        selection.refusal(true),
        Some(json!({"code":"concurrency_full", "routing_code":"no_route", "resets_at_ms":reset}))
    );
    assert_eq!(
        selection.refusal(false),
        Some(
            json!({"code":"account_selection_final", "routing_code":"no_route", "reason":"concurrency_full", "resets_at_ms":reset})
        )
    );

    // Derive a refusal with both hints to prove the seconds never reach the run error.
    let mut extra_hint = sample.clone();
    extra_hint["detail"]["retry_after_s"] = json!(900);
    let selection = ask(extra_hint).await;
    relay.note_selection("s", "r", &selection, true, true);
    let error = relay.account_wait("s", "r").unwrap().run_error();
    assert_eq!(error.provider_code, "concurrency_full");
    assert_eq!(error.routing_code.as_deref(), Some("no_route"));
    assert_eq!(error.resets_at_ms, Some(reset));
    assert_eq!(error.retry_after_secs, None);

    // Derive a malformed capacity refusal and a non-capacity refusal from the sample.
    let mut missing = sample.clone();
    missing["detail"]
        .as_object_mut()
        .unwrap()
        .remove("reset_at_ms");
    let mut other = sample;
    other["detail"]["reason"] = json!("no_eligible_account");
    for (refusal, code) in [
        (missing, "account_selection_refused"),
        (other, "account_selection_final"),
    ] {
        let selection = ask(refusal).await;
        assert_eq!(selection.refusal(true).unwrap()["code"], code);
        relay.note_selection("s", "r", &selection, true, true);
        assert_eq!(
            relay
                .account_wait("s", "r")
                .unwrap()
                .run_error()
                .provider_code,
            code
        );
        assert!(relay.capacity_pause("s", "r").is_none());
    }
}

#[tokio::test]
async fn routing_capacity_pause_survives_a_previous_admissions_served_report() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    let sample = capacity_refusal_sample();
    let reset = sample["detail"]["reset_at_ms"].as_u64().unwrap();
    *fake.answer.lock().unwrap() = Err(sample);
    let selection = relay
        .select("s", "r", "anthropic", "opus", None, None, None, || {
            reset - 12_000
        })
        .await;
    relay.note_selection("s", "r", &selection, true, false);
    assert!(relay.capacity_pause("s", "r").is_none());
    assert_eq!(
        relay
            .account_wait("s", "r")
            .unwrap()
            .run_error()
            .provider_code,
        "account_selection_final"
    );
    relay.answered("s", "r", None);
    assert!(relay.account_wait("s", "r").is_none());

    *fake.answer.lock().unwrap() = Ok(json!({"account":{"account_id":"a","credential_id":"c"}}));
    let chosen = relay
        .select("s", "r", "anthropic", "opus", None, None, None, || {
            reset - 12_000
        })
        .await;
    assert!(matches!(chosen.admission, Admission::Chosen(_)));
    relay.note_selection("s", "r", &chosen, true, true);

    *fake.answer.lock().unwrap() = Err(capacity_refusal_sample());
    let refused = relay
        .select("s", "r", "anthropic", "opus", None, None, None, || {
            reset - 11_000
        })
        .await;
    relay.note_selection("s", "r", &refused, true, true);
    let pause = relay.capacity_pause("s", "r").expect("a capacity pause");
    // The previous request's completed step can arrive after the next request's refusal.
    relay.answered("s", "r", None);
    assert_eq!(
        relay.capacity_pause("s", "r"),
        Some(pause),
        "a late step completion must not clear the next request's pause"
    );

    relay.report(
        "s",
        1,
        &json!({"account_id":"a", "credential_id":"c", "outcome":"served"}),
    );
    assert_eq!(relay.capacity_pause("s", "r"), Some(pause));

    *fake.answer.lock().unwrap() = Ok(json!({"account":{"account_id":"a","credential_id":"c"}}));
    let rechecked = relay
        .select("s", "r", "anthropic", "opus", None, None, None, || reset)
        .await;
    assert!(matches!(rechecked.admission, Admission::Chosen(_)));
    relay.note_selection("s", "r", &rechecked, true, true);
    assert!(relay.capacity_pause("s", "r").is_none());
    assert!(relay.account_wait("s", "r").is_none());
}

#[tokio::test(start_paused = true)]
async fn routing_capacity_past_reset_backs_off_until_routing_changes_its_answer() {
    use std::{
        cell::Cell,
        future::{pending, ready},
    };

    let relay = Relay::new(Fake::new());
    let asked = Cell::new(0);
    let delays = [
        1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000, 1_000, 200, 1_000,
    ];
    let mut wait = std::pin::pin!(relay.wait_for_capacity(
        "s",
        "r",
        || {
            let count = asked.get() + 1;
            asked.set(count);
            let mut answer = Selection::of(Admission::Refused("no_route".into()));
            if count <= delays.len() {
                answer.refused = Some("no_route".into());
                answer.capacity = Some(CapacityRefusal::Full(CapacityPause {
                    since_ms: 10_000,
                    resets_at_ms: match count {
                        8 | 10 => 9_500,
                        9 => 10_200,
                        _ => 9_000,
                    },
                }));
            }
            ready(answer)
        },
        pending(),
        || true,
        || false,
        || 10_000,
    ));
    assert!(futures_util::poll!(&mut wait).is_pending());
    for (i, delay) in delays.into_iter().enumerate() {
        tokio::time::advance(Duration::from_millis(delay - 1)).await;
        let _ = futures_util::poll!(&mut wait);
        assert_eq!(asked.get(), i + 1, "recheck {i} must wait {delay} ms");
        tokio::time::advance(Duration::from_millis(1)).await;
        if i + 1 == delays.len() {
            wait.as_mut().await;
        } else {
            assert!(futures_util::poll!(&mut wait).is_pending());
        }
        assert_eq!(asked.get(), i + 2, "recheck {i} after {delay} ms");
    }
}

#[tokio::test]
async fn routing_reuse_requires_the_same_account_and_credential_in_candidates() {
    let relay = Relay::new(Fake::new());
    relay.set_account_reuse(true);
    let selected = relay
        .select("s", "r", "anthropic", "opus", None, None, None, || 100)
        .await;
    relay.remember_selection("s", "r", "anthropic", "opus", &selected);

    for (account, credential, reusable) in [
        ("a", "c", true),
        ("other", "c", false),
        ("a", "other", false),
    ] {
        let view = json!({"accounts":[{"account_id":account, "credential_id":credential}]});
        assert_eq!(
            relay
                .reuse_choice("s", "r", "anthropic", "opus", Some(&view))
                .is_some(),
            reusable,
            "{view}"
        );
    }
}

#[tokio::test]
async fn routing_mismatched_positive_answer_is_neither_handed_out_nor_started() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    for (group, field, wrong) in [
        ("admission", "id", json!("another-admission")),
        ("reason", "decision_id", json!("another-decision")),
        ("admission", "id", Value::Null),
        ("reason", "decision_id", Value::Null),
    ] {
        let mut reply = json!({"admission":{"id":"asked-id", "state":"reserved"},
            "account":{"provider":"anthropic", "account_id":"a", "credential_id":"c"},
            "reason":{"decision_id":"asked-decision"}});
        reply[group][field] = wrong;
        *fake.answer.lock().unwrap() = Ok(reply.clone());
        let selected = relay
            .select_with_hint_until(
                "s",
                "r",
                "anthropic",
                "opus",
                None,
                None,
                None,
                Some("asked-decision"),
                Some("asked-id".into()),
                false,
                None,
                tokio::time::Instant::now() + TIMEOUT,
                || 100,
            )
            .await;
        assert_eq!(
            selected.admission,
            if group == "reason" && reply[group][field].is_string() {
                Admission::Unavailable("decision_mismatch")
            } else {
                Admission::Unavailable("malformed")
            },
            "{reply}"
        );
        assert!(relay
            .recorded_choice("s", "r", "anthropic", "opus")
            .is_none());
        assert!(relay.starts.lock().unwrap().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn routing_capacity_wait_repeats_the_question_at_reset_or_stops() {
    use std::{
        cell::Cell,
        task::{Context, Poll, Waker},
    };
    let sample = capacity_refusal_sample();
    let reset = sample["detail"]["reset_at_ms"].as_u64().unwrap();
    let before = reset - 1_000;
    for end in ["admit", "abort", "inactive", "module_stopped", "refuse"] {
        let fake = Fake::new();
        let relay = Relay::new(fake.clone());
        *fake.answer.lock().unwrap() = Err(sample.clone());
        let active = Cell::new(true);
        let clock = Cell::new(before);
        let abort = tokio::sync::Notify::new();
        let mut wait = std::pin::pin!(relay.wait_for_capacity(
            "s",
            "r",
            || relay.select_with_hint_until(
                "s",
                "r",
                "anthropic",
                "opus",
                None,
                None,
                None,
                None,
                Some(super::admission_id("s", "request", 0)),
                false,
                None,
                tokio::time::Instant::now() + TIMEOUT,
                || clock.get(),
            ),
            abort.notified(),
            || active.get(),
            || false,
            || clock.get(),
        ));
        let context = &mut Context::from_waker(Waker::noop());
        assert!(
            matches!(wait.as_mut().poll(context), Poll::Pending),
            "{end}"
        );
        assert_eq!(
            relay.capacity_pause("s", "r"),
            Some(CapacityPause {
                since_ms: before,
                resets_at_ms: reset
            })
        );
        *fake.answer.lock().unwrap() = if end == "refuse" {
            Err(json!({"code":"account_not_authorized"}))
        } else {
            Ok(json!({"account":{"account_id":"a","credential_id":"c"}}))
        };
        tokio::time::advance(Duration::from_millis(999)).await;
        assert!(
            matches!(wait.as_mut().poll(context), Poll::Pending),
            "{end}"
        );
        match end {
            "abort" => abort.notify_one(),
            "module_stopped" => {
                relay
                    .stopping
                    .send_replace(Some(tokio::time::Instant::now()));
            }
            "inactive" => active.set(false),
            _ => {}
        }
        if !matches!(end, "abort" | "module_stopped") {
            clock.set(reset);
            tokio::time::advance(Duration::from_millis(1)).await;
        }
        let answer = tokio::time::timeout(Duration::ZERO, wait)
            .await
            .expect("the wait is ready");
        let calls = fake.calls.lock().unwrap();
        let asks: Vec<_> = calls
            .iter()
            .filter(|(_, method, _)| method == "route.account_for")
            .collect();
        match end {
            "admit" | "refuse" => {
                assert_eq!(asks.len(), 2);
                assert_eq!(
                    asks[0], asks[1],
                    "the relay must repeat the same routing question"
                );
                assert_eq!(
                    matches!(answer.admission, Admission::Chosen(_)),
                    end == "admit"
                );
                assert_eq!(
                    answer.refused.as_deref(),
                    (end == "refuse").then_some("account_not_authorized")
                );
            }
            _ => {
                assert_eq!(asks.len(), 1);
                // The request was held for capacity, so it must stay refused: a `NoRun`
                // answer would let the Claude Code gateway send it on its own account.
                assert_eq!(
                    answer.admission,
                    Admission::Unavailable(super::CAPACITY_WAIT_ENDED),
                    "{end}"
                );
            }
        }
    }
}

#[tokio::test]
async fn account_for_sends_session_and_fresh_admissions_without_a_caller() {
    assert_eq!(
        Admission::Chosen(Choice {
            account_id: "a".into(),
            credential_id: "c".into(),
            paid_credits: false,
            method: Some(GATEWAY_METHOD.into()),
            provider: Some("anthropic-gw-acme".into()),
        })
        .choice(),
        json!({"account_id":"a","credential_id":"c"})
    );
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    for _ in 0..2 {
        assert_eq!(
            relay
                .account_for("session-ref", "run", "anthropic", "opus", None, || 100)
                .await,
            json!({"account_id":"a","credential_id":"c"})
        );
    }
    flush_starts(&relay);
    let starts = fake.observations(2).await;
    assert_eq!(starts.len(), 2);
    let calls: Vec<_> = fake
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, method, _)| method == "route.account_for")
        .cloned()
        .collect();
    assert_eq!(calls.len(), 2);
    for (index, (module, method, params)) in calls.iter().enumerate() {
        assert_eq!(module, "router");
        assert_eq!(method, "route.account_for");
        assert_eq!(params["provider"], "anthropic");
        assert_eq!(params["model"], "opus");
        assert_eq!(params["conversation_key"], "session-ref");
        assert_eq!(params.as_object().unwrap().len(), 4);
        uuid::Uuid::parse_str(params["admission_id"].as_str().unwrap()).unwrap();
        assert_start(&starts[index], &params["admission_id"], "run");
    }
    assert_ne!(calls[0].2["admission_id"], calls[1].2["admission_id"]);
}

#[tokio::test]
async fn account_hold_maps_last_admitted_account_and_remaining_time() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    *fake.answer.lock().unwrap() = Err(json!({"code":"account_hold","detail":{"until_ms":5100}}));
    assert_eq!(
        relay
            .account_for("s", "r", "anthropic", "opus", None, || 100)
            .await,
        json!({"account_id":"a","credential_id":"c","hold":{"retry_after_ms":5000}})
    );
    assert_eq!(
        relay
            .account_for("other", "r", "anthropic", "opus", None, || 100)
            .await,
        Value::Null
    );
    assert_eq!(
        relay
            .account_for("s", "r", "anthropic", "opus", None, || 6000)
            .await["hold"]["retry_after_ms"],
        0
    );
}

/// A hold names no account: the relay may offer only the account routing admitted for
/// the same run, provider and model. An account admitted for a finished run, another
/// provider or another model is never offered with the hold.
#[tokio::test]
async fn a_hold_offers_only_the_same_runs_account_for_the_same_provider_and_model() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    let admit = |account: &str| {
        *fake.answer.lock().unwrap() = Ok(
            json!({"account":{"account_id":account,"credential_id":format!("{account}-secret")}}),
        );
    };
    let hold = || {
        *fake.answer.lock().unwrap() =
            Err(json!({"code":"account_hold","detail":{"until_ms":200}}));
    };
    admit("old-anthropic");
    relay
        .account_for("s", "r1", "anthropic", "opus", None, || 100)
        .await;
    relay.run_finished("s", "r1");
    hold();
    for (run, provider, model) in [("r2", "openai", "gpt"), ("r2", "anthropic", "opus")] {
        assert_eq!(
            relay
                .account_for("s", run, provider, model, None, || 100)
                .await,
            Value::Null,
            "{run} {provider}/{model} was offered the finished run's account"
        );
    }
    admit("live-anthropic");
    relay
        .account_for("s", "r3", "anthropic", "opus", None, || 100)
        .await;
    hold();
    for (provider, model) in [("openai", "gpt"), ("anthropic", "sonnet")] {
        assert_eq!(
            relay
                .account_for("s", "r3", provider, model, None, || 100)
                .await,
            Value::Null,
            "{provider}/{model} was offered another route's account"
        );
    }
    assert_eq!(
        relay
            .account_for("s", "r3", "anthropic", "opus", None, || 100)
            .await,
        json!({"account_id":"live-anthropic","credential_id":"live-anthropic-secret","hold":{"retry_after_ms":100}})
    );
}

/// Every answer but a choice, or a hold on the run's own account, reaches the auth
/// plugins as null: their relay shape has no other non-choice. The typed admission keeps
/// them apart: a refusal keeps routing's code and an unusable answer is unavailable.
/// Only no router, or routing's own word that account selection is off, leaves the
/// account to the host.
#[tokio::test]
async fn refusals_reach_the_plugins_as_null_but_never_as_no_router() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    let select = || relay.select("s", "r", "anthropic", "opus", None, None, None, || 100);
    select().await;
    for code in [
        "account_pool_exhausted",
        "account_not_authorized",
        "unknown",
        "auth_required",
        "account_quota_unknown",
        "account_pool_reserve_limited",
        "account_selection_unavailable",
        "admission_conflict",
        "pin_generation_conflict",
        "invalid_request",
        "unknown_decision",
    ] {
        *fake.answer.lock().unwrap() =
            Err(json!({"code":code,"detail":{"until_ms":5100,"reset_at_ms":5100}}));
        let selection = select().await;
        assert_eq!(selection.admission, Admission::Refused(code.into()));
        assert_eq!(selection.refused.as_deref(), Some(code));
        assert_eq!(selection.admission.choice(), Value::Null, "{code}");
    }
    for (answer, expected) in [
        (
            Err(json!({"code":"account_selection_disabled"})),
            Admission::NoRouter,
        ),
        (Err(Value::Null), Admission::Unavailable("unreachable")),
        (
            Err(json!({"code":"account_hold"})),
            Admission::Unavailable("malformed"),
        ),
        (
            Ok(json!({"account":{"account_id":"a"}})),
            Admission::Unavailable("malformed"),
        ),
    ] {
        *fake.answer.lock().unwrap() = answer.clone();
        let admission = select().await.admission;
        assert_eq!(admission, expected, "{answer:?}");
        assert_eq!(admission.choice(), Value::Null, "{answer:?}");
    }
    // A daemon that can't be reached may still have a router installed.
    fake.unreachable.store(true, Ordering::Relaxed);
    assert_eq!(
        select().await.admission,
        Admission::Unavailable("unreachable")
    );
    fake.unreachable.store(false, Ordering::Relaxed);
    *fake.module.lock().unwrap() = None;
    let admission = select().await.admission;
    assert_eq!(admission, Admission::NoRouter);
    assert_eq!(admission.choice(), Value::Null);
}

/// While routing restarts or reloads, the daemon refuses the account call itself, with
/// codes of its own. Routing weighed nothing, so that is no refusal of the request: a
/// plugin that asked to be told of refusals is told none, nothing is kept for a run to
/// end on, and the answer reads like a router that didn't answer. A plugin on a
/// subscription then keeps its own account, as it does when routing can't be reached.
#[tokio::test]
async fn a_daemon_refusal_of_the_account_call_is_routing_away_never_a_refusal() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    for code in [
        "module_reloading",
        "module_warming",
        "target_unavailable",
        "unknown_module",
        "op_not_allowed",
    ] {
        *fake.account_daemon.lock().unwrap() = Some(code.into());
        let selection = relay
            .select("s", "r", "anthropic", "opus", None, None, None, || 100)
            .await;
        assert_eq!(
            selection.admission,
            Admission::Unavailable("routing_away"),
            "{code}"
        );
        assert_eq!(selection.refused, None, "{code}");
        assert_eq!(selection.refusal(false), None, "{code}");
        assert_eq!(selection.admission.choice(), Value::Null, "{code}");
    }
    // Routing says it itself while it starts or loads a new model list.
    *fake.account_daemon.lock().unwrap() = None;
    *fake.answer.lock().unwrap() = Err(json!({"code":"routing_not_ready","detail":{}}));
    let selection = relay
        .select("s", "r", "anthropic", "opus", None, None, None, || 100)
        .await;
    assert_eq!(selection.admission, Admission::Unavailable("routing_away"));
    assert_eq!(selection.refusal(false), None);
    // Routing's own refusal is still one, once it answers again.
    *fake.answer.lock().unwrap() = Err(json!({"code":"account_pool_exhausted","detail":null}));
    let selection = relay
        .select("s", "r", "anthropic", "opus", None, None, None, || 100)
        .await;
    assert_eq!(selection.refused.as_deref(), Some("account_pool_exhausted"));
    assert!(selection.refusal(false).is_some());
}

#[tokio::test]
async fn spend_account_selection_uses_a_bounded_not_ready_retry_hint() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    for (hint, delay) in [(12, 1000), (7532, 7532), (60_000, 30_000)] {
        *fake.answer.lock().unwrap() = Err(json!({"code":"routing_not_ready",
            "detail":{"reason":"project_settings", "retry_after_ms":hint}}));
        let selection = relay
            .select("s", "r", "anthropic", "opus", None, None, None, || 100)
            .await;
        assert!(selection.unanswered_by_routing());
        assert!(selection.refusal(false).is_none());
        let wait = relay.next_selection_wait("s", "r", 100, selection.not_ready_delay_ms);
        assert_eq!((wait.delay_ms, wait.next_ms), (delay, 100 + delay));
    }
}

#[tokio::test(start_paused = true)]
async fn a_router_that_never_answers_is_unavailable() {
    struct Hung;
    #[async_trait]
    impl Provider for Hung {
        async fn discover(&self) -> Result<String, Undiscovered> {
            std::future::pending().await
        }
        async fn call(&self, _: &str, _: &str, _: Value) -> Result<Value, CallFailure> {
            unreachable!()
        }
    }
    let relay = Relay::new(Arc::new(Hung));
    let admission = relay
        .select("s", "r", "anthropic", "opus", None, None, None, || 100)
        .await
        .admission;
    assert_eq!(admission, Admission::Unavailable("timeout"));
    assert_eq!(admission.choice(), Value::Null);
}

#[tokio::test]
async fn served_maps_one_attempt_preserves_headers_and_repeat_event_ids() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    let report = json!({"account_id":"a","credential_id":"c","outcome":"served","headers":{"Anthropic-Ratelimit-Future":"  raw ","X-Unknown":"UNCHANGED"}});
    relay.report("s", 7, &report);
    // The same report again before routing has the first: the outbox already holds
    // the attempt under its event id, so it is not stored or sent twice.
    relay.report("s", 7, &report);
    assert_eq!(relay.snapshot()["observations"]["repeated"], 1);
    fake.observations(2).await;
    holding(&relay, 0).await;
    // Once routing has the attempt, the same report is sent again under its event id, and
    // routing answers it as a duplicate.
    relay.report("s", 7, &report);
    let observations = fake.observations(3).await;
    assert_eq!(observations.len(), 3);
    assert_eq!(observations[0]["kind"], "admission_started");
    assert_eq!(observations[0]["run_id"], "r");
    assert_eq!(observations[1]["kind"], "attempt");
    // Routing takes only its own named origins; a URL here refuses the whole observation.
    assert_eq!(observations[1]["upstream_origin"], "upstream");
    assert_eq!(
        observations[1]["headers"],
        json!({"anthropic-ratelimit-future":"  raw ","x-unknown":"UNCHANGED"})
    );
    assert_ne!(observations[0]["event_id"], observations[1]["event_id"]);
    assert_eq!(observations[1], observations[2]);
    assert_eq!(observations[1]["served_account_id"], "a");
    assert_eq!(observations[1]["credential_id"], "c");
    let calls = fake.calls.lock().unwrap();
    assert_eq!(observations[0]["admission_id"], calls[0].2["admission_id"]);
}

/// Routing's reservation is started at hand-over, before the plugin has reported
/// any reply, and the start binds that reservation to the run.
#[tokio::test]
async fn handing_on_an_account_queues_its_start_before_any_report() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    relay
        .account_for("s", "run-before-reply", "anthropic", "opus", None, || 100)
        .await;
    flush_starts(&relay);
    assert_eq!(
        relay.snapshot()["observations"]["total"],
        1,
        "hand-over must queue a start without a report"
    );
    assert_eq!(relay.snapshot()["reports"]["total"], 0);
    let o = fake.observations(1).await;
    assert_eq!(o.len(), 1);
    assert_start(&o[0], &json!(admission_id(&fake)), "run-before-reply");
}

#[tokio::test]
async fn served_without_headers_still_queues_an_attempt_with_the_admitted_ids() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    relay.report("s", 7, &json!({"account_id":"a", "outcome":"served"}));
    let o = fake.observations(2).await;
    assert_eq!(o.len(), 2);
    let admission = json!(admission_id(&fake));
    assert_start(&o[0], &admission, "r");
    assert_eq!(
        o[1],
        json!({"kind":"attempt", "admission_id":admission,
        "event_id":format!("{}:7:attempt", admission.as_str().unwrap()),
        "run_id":"r", "served_account_id":"a", "credential_id":"c"})
    );
    assert!(o[1].get("headers").is_none());
    assert!(o[1].get("upstream_origin").is_none());
}

async fn admit_served_sample(fake: &Arc<Fake>) -> Arc<Relay> {
    let relay = Relay::new(fake.clone());
    relay
        .select_with_hint(
            "s",
            "r",
            "anthropic",
            "opus",
            None,
            None,
            None,
            Some("served-sample-admission".into()),
            || 100,
        )
        .await;
    relay
}

#[tokio::test]
async fn antigravity_gateway_suspension_reports_signed_out_to_routing() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    relay
        .select_with_hint(
            "demo-session",
            "demo-run",
            "google",
            "antigravity-gemini-4-neon",
            None,
            None,
            None,
            Some("demo-admission".into()),
            || 100,
        )
        .await;
    relay.report_gateway_signed_out("demo-session", 7, "a", "c", None);
    let observations = fake.observations(2).await;
    assert_start(&observations[0], &json!("demo-admission"), "demo-run");
    let params = &observations[1];
    assert_eq!(
        params,
        &json!({"kind":"signed_out", "admission_id":"demo-admission",
                "event_id":"demo-admission:7:signed_out"})
    );
    if let Some(output) = std::env::var_os("THALAMUS_RECORD_ANTIGRAVITY_ON") {
        let body = json!({"method":"route.account_observe", "params":params});
        std::fs::write(
            std::path::PathBuf::from(output).join("routing-signed-out.json"),
            serde_json::to_vec(&body).unwrap(),
        )
        .unwrap();
    }
}

fn success_capability(fake: &Fake) {
    *fake.capabilities.lock().unwrap() = Some(BTreeSet::from(["account_observe_success".into()]));
}

#[tokio::test]
async fn served_with_capability_sends_one_typed_success() {
    let fake = Fake::new();
    success_capability(&fake);
    let relay = admit_served_sample(&fake).await;
    relay.report(
        "s",
        7,
        &json!({"account_id":"a", "credential_id":"c", "outcome":"served",
        "headers":{"X-Unknown":"  raw "}}),
    );
    let o = fake.observations(2).await;
    assert_eq!(o.len(), 2, "one start followed by exactly one attempt");
    assert_start(&o[0], &json!("served-sample-admission"), "r");
    assert_eq!(
        o[1],
        json!({
            "kind":"attempt", "admission_id":"served-sample-admission",
            "event_id":"served-sample-admission:7:attempt", "run_id":"r",
            "served_account_id":"a", "credential_id":"c", "attempt_outcome":{"status":"served"},
            "headers":{"x-unknown":"  raw "}, "upstream_origin":"upstream"
        })
    );
    cortexkit_role_routing::observe::parse_account_observe_request_serving(
        &o[1],
        &["account_observe_success"],
    )
    .expect("routing's serving parser accepts the generated success");
    println!("TYPED_SUCCESS_SAMPLE={}", o[1]);
}

#[tokio::test]
async fn served_without_capability_keeps_legacy_bytes() {
    for capabilities in [
        None,
        Some(BTreeSet::new()),
        Some(BTreeSet::from(["future_group".into()])),
    ] {
        let fake = Fake::new();
        *fake.capabilities.lock().unwrap() = capabilities;
        let relay = admit_served_sample(&fake).await;
        relay.report(
            "s",
            7,
            &json!({"account_id":"a", "credential_id":"c", "outcome":"served",
            "headers":{"X-Unknown":"  raw "}}),
        );
        let o = fake.observations(2).await;
        assert_eq!(o.len(), 2);
        assert_eq!(serde_json::to_vec(&o[1]).unwrap(), br#"{"admission_id":"served-sample-admission","credential_id":"c","event_id":"served-sample-admission:7:attempt","headers":{"x-unknown":"  raw "},"kind":"attempt","run_id":"r","served_account_id":"a","upstream_origin":"upstream"}"#);
        println!("PLAIN_ATTEMPT_SAMPLE={}", o[1]);
    }
}

#[tokio::test]
async fn served_uses_capabilities_learned_after_admission() {
    let fake = Fake::new();
    *fake.capabilities.lock().unwrap() = None;
    let relay = admit_served_sample(&fake).await;
    let report = json!({"account_id":"a", "credential_id":"c", "outcome":"served"});
    relay.report("s", 7, &report);
    success_capability(&fake);
    relay.report("s", 8, &report);
    let o = fake.observations(3).await;
    assert_eq!(o.len(), 3);
    assert!(o[1].get("attempt_outcome").is_none());
    assert_eq!(o[2]["attempt_outcome"], json!({"status":"served"}));
}

#[tokio::test]
async fn served_success_replay_keeps_event_id_but_another_reply_is_distinct() {
    let fake = Fake::new();
    success_capability(&fake);
    let relay = admit_served_sample(&fake).await;
    let report = json!({"account_id":"a", "credential_id":"c", "outcome":"served"});
    relay.report("s", 7, &report);
    relay.report("s", 7, &report);
    assert_eq!(relay.snapshot()["observations"]["repeated"], 1);
    let o = fake.observations(2).await;
    assert_eq!(o.len(), 2, "a pending reply is not sent twice");
    assert_eq!(o[1]["attempt_outcome"], json!({"status":"served"}));
    tokio::time::timeout(Duration::from_secs(3), async {
        while relay.outbox.held() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("delivered observations leave the outbox");
    // Routing's replay rule is per event id, not per admission. A delivered replay
    // retains its id and has no new effect; another completed reply has its own id.
    relay.report("s", 7, &report);
    relay.report("s", 8, &report);
    let o = fake.observations(4).await;
    assert_eq!(o.len(), 4);
    assert_eq!(o[1], o[2]);
    assert_ne!(o[2]["event_id"], o[3]["event_id"]);
    assert_eq!(o[3]["attempt_outcome"], json!({"status":"served"}));
}

#[tokio::test]
async fn served_success_requires_latest_account_and_credential() {
    let fake = Fake::new();
    success_capability(&fake);
    let relay = admit_served_sample(&fake).await;
    *fake.answer.lock().unwrap() = Ok(json!({"account":{"account_id":"b","credential_id":"d"}}));
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    for (sequence, account, credential) in [(7, "a", "c"), (8, "b", "other-key"), (9, "b", "d")] {
        relay.report(
            "s",
            sequence,
            &json!({"account_id":account, "credential_id":credential,
            "outcome":"served", "headers":{"X-Unknown":"raw"}}),
        );
    }
    let o = fake.observations(5).await;
    assert_eq!(o.len(), 5);
    let latest = &o[1]["admission_id"];
    assert_start(&o[1], latest, "r");
    for (observation, sequence, account, credential) in
        [(&o[2], 7, "a", "c"), (&o[3], 8, "b", "other-key")]
    {
        assert_eq!(
            *observation,
            json!({"kind":"attempt", "admission_id":latest,
            "event_id":format!("{}:{sequence}:attempt", latest.as_str().unwrap()), "run_id":"r",
            "served_account_id":account, "credential_id":credential})
        );
    }
    assert_eq!(o[4]["attempt_outcome"], json!({"status":"served"}));
    assert_eq!(o[4]["admission_id"], *latest);
}

#[tokio::test]
async fn served_after_run_end_sends_no_success_or_attempt() {
    let fake = Fake::new();
    success_capability(&fake);
    let relay = admit_served_sample(&fake).await;
    relay.run_finished("s", "r");
    relay.report(
        "s",
        7,
        &json!({"account_id":"a", "credential_id":"c", "outcome":"served"}),
    );
    let o = fake.observations(2).await;
    assert_eq!(o.len(), 2);
    assert_eq!(o[0]["kind"], "admission_started");
    assert_eq!(o[1]["kind"], "run_finished");
    assert_eq!(relay.snapshot()["observations"]["total"], 2);
    assert_eq!(relay.snapshot()["reports"]["ignored_run_ended"], 1);
}

#[tokio::test]
async fn served_without_reported_credential_keeps_plain_attempt() {
    for credential in [None, Some(Value::Null)] {
        let fake = Fake::new();
        success_capability(&fake);
        let relay = admit_served_sample(&fake).await;
        let mut report = json!({"account_id":"a", "outcome":"served"});
        if let Some(credential) = credential {
            report["credential_id"] = credential;
        }
        relay.report("s", 7, &report);
        let o = fake.observations(2).await;
        assert_eq!(o.len(), 2);
        assert_eq!(
            o[1],
            json!({"kind":"attempt", "admission_id":"served-sample-admission",
            "event_id":"served-sample-admission:7:attempt", "run_id":"r",
            "served_account_id":"a", "credential_id":"c"})
        );
    }
}

#[tokio::test]
async fn served_with_empty_binding_id_keeps_plain_attempt() {
    for (admission, account, credential) in [("", "a", "c"), ("ad", "", "c"), ("ad", "a", "")] {
        let fake = Fake::new();
        success_capability(&fake);
        *fake.answer.lock().unwrap() =
            Ok(json!({"account":{"account_id":account,"credential_id":credential}}));
        let relay = Relay::new(fake.clone());
        relay
            .select_with_hint(
                "s",
                "r",
                "anthropic",
                "opus",
                None,
                None,
                None,
                Some(admission.into()),
                || 100,
            )
            .await;
        relay.report(
            "s",
            7,
            &json!({"account_id":account, "credential_id":credential, "outcome":"served"}),
        );
        let o = fake.observations(2).await;
        assert_eq!(o.len(), 2);
        assert_eq!(
            o[1],
            json!({"kind":"attempt", "admission_id":admission,
            "event_id":format!("{admission}:7:attempt"), "run_id":"r",
            "served_account_id":account, "credential_id":credential})
        );
    }
}

/// Another account's reply identifies which account the plugin actually used,
/// but its quota headers must not be attributed to the admitted account. Limits
/// and key refusals for that other account cannot be attached to this admission.
#[tokio::test]
async fn mismatched_served_is_forwarded_without_headers_but_other_reports_are_dropped() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    for (sequence, outcome) in [(1, "exhausted"), (2, "credential_refused"), (3, "served")] {
        relay.report(
            "s",
            sequence,
            &json!({"account_id":"other", "credential_id":"other-key",
            "outcome":outcome, "window":"5h", "provider_code":"http_402",
            "headers":{"Anthropic-Ratelimit-Unified-Status":"rejected"}}),
        );
    }
    assert_eq!(
        relay.snapshot()["observations"]["total"],
        2,
        "start plus the mismatched served attempt only"
    );
    let o = fake.observations(2).await;
    assert_eq!(o.len(), 2);
    let admission = json!(admission_id(&fake));
    assert_start(&o[0], &admission, "r");
    assert_eq!(
        o[1],
        json!({"kind":"attempt", "admission_id":admission,
        "event_id":format!("{}:3:attempt", admission.as_str().unwrap()),
        "run_id":"r", "served_account_id":"other", "credential_id":"other-key"})
    );
    assert!(o[1].get("headers").is_none());
    assert!(o[1].get("upstream_origin").is_none());
    assert_eq!(relay.snapshot()["reports"]["ignored_account_mismatch"], 3);
    // A plugin need not report a credential id when it names another account.
    relay.report("s", 4, &json!({"account_id":"another", "outcome":"served"}));
    let o = fake.observations(3).await;
    assert_eq!(o.len(), 3);
    assert_eq!(o[2]["served_account_id"], "another");
    assert!(o[2].get("credential_id").is_none());
    assert_eq!(relay.snapshot()["reports"]["ignored_account_mismatch"], 4);
}

/// A limit report reaches routing whether or not it says when the limit ends, for every
/// provider: one with a reset time carries it, and one without carries the window alone.
#[tokio::test]
async fn an_exhausted_report_reaches_routing_with_or_without_a_reset_time() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    relay
        .account_for("other", "r", "openai", "gpt", None, || 100)
        .await;
    let no_reset = json!({"account_id":"a","outcome":"exhausted","window":"7d"});
    relay.report("s", 1, &no_reset);
    relay.report(
        "s",
        2,
        &json!({"account_id":"a","outcome":"exhausted","window":"7d","resets_at":9000}),
    );
    relay.report("other", 3, &no_reset);
    // Reports reach routing in the order they were made.
    let o = fake.observations(5).await;
    assert_eq!(o.len(), 5, "{o:?}");
    assert_start(&o[0], &o[0]["admission_id"], "r");
    assert_start(&o[1], &o[1]["admission_id"], "r");
    let o = &o[2..];
    for observation in o {
        assert_eq!(observation["kind"], "account_limit_exhausted");
        assert_eq!(observation["limit_window"], "seven_day");
    }
    assert!(o[0].get("resets_at_ms").is_none(), "{o:?}");
    assert!(o[0].get("resets_at_source").is_none(), "{o:?}");
    assert_eq!(o[1]["resets_at_ms"], 9000);
    assert_eq!(o[1]["resets_at_source"], "header");
    assert!(o[2].get("resets_at_ms").is_none(), "{o:?}");
}

/// An auth plugin's report that the provider refused an API key for good (a spent
/// prepaid balance) reaches routing as `credential_refused` with the provider's code, on
/// the admission routing chose. Nothing reaches routing for a sign-in that is not an API
/// key, for a report with no structured code, for another account's key, or for a run
/// that has ended.
#[tokio::test]
async fn a_plugins_credential_refusal_reaches_routing_for_an_api_key_only() {
    for method in ["apikey", "oauth", "chatgpt"] {
        let fake = Fake::new();
        *fake.answer.lock().unwrap() =
            Ok(json!({"account":{"account_id":"a","credential_id":"c","method":method}}));
        let relay = Relay::new(fake.clone());
        relay
            .account_for("s", "r", "deepseek", "flash", None, || 100)
            .await;
        let refused = json!({"account_id":"a","credential_id":"c",
            "outcome":"credential_refused","provider_code":"http_402"});
        // No code, a code that is prose, and another account's key.
        relay.report(
            "s",
            1,
            &json!({"account_id":"a","outcome":"credential_refused"}),
        );
        relay.report(
            "s",
            2,
            &json!({"account_id":"a","outcome":"credential_refused",
                "provider_code":"Insufficient Balance"}),
        );
        relay.report(
            "s",
            3,
            &json!({"account_id":"a","credential_id":"other",
                "outcome":"credential_refused","provider_code":"openrouter_credits"}),
        );
        relay.report("s", 4, &refused);
        relay.run_finished("s", "r");
        relay.report("s", 5, &refused);
        let expected = if method == "apikey" { 3 } else { 2 };
        let o = fake.observations(expected).await;
        assert_eq!(o.len(), expected, "{method}: {o:?}");
        assert_start(&o[0], &o[0]["admission_id"], "r");
        let o = &o[1..];
        if method == "apikey" {
            let admission = o[0]["admission_id"].as_str().unwrap();
            assert_eq!(
                o[0],
                json!({"kind":"credential_refused", "admission_id":admission,
                    "event_id":format!("{admission}:4:credential_refused"),
                    "provider_code":"http_402"})
            );
        }
        assert_eq!(o.last().unwrap()["kind"], "run_finished");
    }
}

#[tokio::test]
async fn exhausted_maps_all_windows_and_optional_reset() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    // A provider whose limits may come without a reset time, so the report with none
    // below is forwarded.
    relay
        .account_for("s", "r", "openai", "gpt", None, || 100)
        .await;
    for (seq, (window, pool)) in [("5h", None), ("7d", None), ("5h", Some("non-gemini"))]
        .into_iter()
        .enumerate()
    {
        let mut report =
            json!({"account_id":"a","outcome":"exhausted","window":window,"resets_at":9000});
        if let Some(pool) = pool {
            report["pool"] = json!(pool);
        }
        relay.report("s", seq as u64 + 1, &report);
    }
    // A combined window string is not a window, and a pool outside routing's name
    // alphabet would read as the whole account: nothing reaches routing for either.
    relay.report(
        "s",
        4,
        &json!({"account_id":"a","outcome":"exhausted","window":"non-gemini:5h"}),
    );
    relay.report(
        "s",
        5,
        &json!({"account_id":"a","outcome":"exhausted","window":"5h","pool":"Non Gemini"}),
    );
    relay.report(
        "s",
        6,
        &json!({"account_id":"a","outcome":"exhausted","window":"7d"}),
    );
    let o = fake.observations(5).await;
    assert_eq!(o.len(), 5);
    assert_start(&o[0], &o[0]["admission_id"], "r");
    let o = &o[1..];
    for entry in o {
        assert_eq!(entry["kind"], "account_limit_exhausted");
        assert!(entry["admission_id"].is_string());
    }
    assert_eq!(o[0]["limit_window"], "five_hour");
    assert_eq!(o[1]["limit_window"], "seven_day");
    assert!(o[0].get("pool").is_none());
    assert!(o[1].get("pool").is_none());
    assert_eq!(o[2]["limit_window"], "five_hour");
    assert_eq!(o[2]["pool"], "non-gemini");
    assert_eq!(o[2]["resets_at_ms"], 9000);
    assert_eq!(o[2]["resets_at_source"], "header");
    assert!(o[3].get("resets_at_ms").is_none());
    assert!(o[3].get("resets_at_source").is_none());
}

/// The module's own gateway reports a rate-limit refusal of the routed account as a typed
/// report: routing hears `account_limit_exhausted` for the session's admission, with the
/// window and quota pool when they were named, the reset with its own source, and the
/// refusal's headers
/// as the provider's own. A refusal of another account, or one after the run released its
/// admission, sends nothing.
#[tokio::test]
async fn a_gateway_rate_limit_reaches_routing_as_account_limit_exhausted() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    let account = Choice {
        account_id: "a".into(),
        credential_id: "c".into(),
        paid_credits: false,
        method: None,
        provider: None,
    };
    let headers: BTreeMap<String, String> = [("retry-after".to_owned(), "30".to_owned())].into();
    relay.rate_limited(
        "s",
        1,
        &RateLimited {
            account: account.clone(),
            limit_window: None,
            pool: None,
            resets_at: Some((130_000, ResetSource::RetryAfter)),
            headers: headers.clone(),
        },
    );
    relay.rate_limited(
        "s",
        2,
        &RateLimited {
            account: account.clone(),
            limit_window: Some("seven_day"),
            pool: Some("gemini-weekly".into()),
            resets_at: Some((9_000, ResetSource::Header)),
            headers: BTreeMap::new(),
        },
    );
    relay.rate_limited(
        "s",
        3,
        &RateLimited {
            account: Choice {
                account_id: "a".into(),
                credential_id: "other".into(),
                paid_credits: false,
                method: None,
                provider: None,
            },
            limit_window: None,
            pool: None,
            resets_at: None,
            headers: BTreeMap::new(),
        },
    );
    let o = fake.observations(3).await;
    assert_eq!(o.len(), 3);
    assert_start(&o[0], &o[0]["admission_id"], "r");
    let o = &o[1..];
    assert_eq!(
        o[0],
        json!({"kind": "account_limit_exhausted", "admission_id": o[0]["admission_id"],
            "event_id": format!("{}:1:account_limit_exhausted", o[0]["admission_id"].as_str().unwrap()),
            "resets_at_ms": 130_000, "resets_at_source": "retry_after",
            "headers": {"retry-after": "30"}, "upstream_origin": "upstream"})
    );
    assert_eq!(o[1]["limit_window"], "seven_day");
    assert_eq!(o[1]["pool"], "gemini-weekly");
    assert!(o[0].get("pool").is_none());
    assert_eq!(o[1]["resets_at_source"], "header");
    assert!(o[1].get("headers").is_none());
    relay.run_finished("s", "r");
    relay.rate_limited(
        "s",
        4,
        &RateLimited {
            account,
            limit_window: None,
            pool: None,
            resets_at: None,
            headers,
        },
    );
    let o = fake.observations(4).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let kinds: Vec<Value> = fake
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, method, _)| method == "route.account_observe")
        .map(|(_, _, params)| params["kind"].clone())
        .collect();
    assert_eq!(
        kinds,
        [
            "admission_started",
            "account_limit_exhausted",
            "account_limit_exhausted",
            "run_finished"
        ],
        "{o:?}"
    );
    let reports = &relay.snapshot()["reports"];
    assert_eq!(reports["exhausted"], 2);
    assert_eq!(reports["ignored_account_mismatch"], 1);
    assert_eq!(reports["ignored_run_ended"], 1);
}

/// An Antigravity weekly quota refusal names its quota pool, so routing blocks only the
/// refused pool (Gemini models, or Claude and GPT through Antigravity) and keeps the
/// login's other pool admitted. With `THALAMUS_SAMPLE_DIR` set, the two observe bodies are
/// written there as reader samples.
#[tokio::test]
async fn an_antigravity_weekly_refusal_names_its_pool() {
    let walls = [
        (
            "gemini-weekly-wall",
            "antigravity-gemini-4-neon",
            "gemini-weekly",
        ),
        (
            "3p-weekly-wall",
            "antigravity-claude-sonnet-5-5",
            "3p-weekly",
        ),
    ];
    for (sequence, (name, model, pool)) in (1..).zip(walls) {
        let fake = Fake::new();
        let relay = Relay::new(fake.clone());
        relay
            .account_for("s", "r", "google", model, None, || 100)
            .await;
        relay.rate_limited(
            "s",
            sequence,
            &RateLimited {
                account: Choice {
                    account_id: "a".into(),
                    credential_id: "c".into(),
                    paid_credits: false,
                    method: None,
                    provider: None,
                },
                limit_window: Some("seven_day"),
                pool: Some(pool.into()),
                resets_at: Some((1_797_718_500_000, ResetSource::Body)),
                headers: BTreeMap::new(),
            },
        );
        let o = fake.observations(2).await;
        let wall = &o[1];
        assert_eq!(wall["kind"], "account_limit_exhausted");
        assert_eq!(wall["pool"], pool);
        assert_eq!(wall["limit_window"], "seven_day");
        assert_eq!(wall["resets_at_ms"], 1_797_718_500_000u64);
        assert_eq!(wall["resets_at_source"], "body");
        if let Some(dir) = std::env::var_os("THALAMUS_SAMPLE_DIR") {
            std::fs::write(
                std::path::Path::new(&dir).join(format!("{name}.json")),
                serde_json::to_vec_pretty(wall).unwrap(),
            )
            .unwrap();
        }
    }
}

/// The plugins' report shape can't make routing wall an account it doesn't name a window
/// for: a windowless `exhausted`, or an outcome only the gateway's typed report has,
/// sends routing nothing.
#[tokio::test]
async fn a_plugin_report_without_a_window_still_walls_nothing() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    for (seq, outcome) in ["exhausted", "rate_limited", "account_limit_exhausted"]
        .into_iter()
        .enumerate()
    {
        relay.report(
            "s",
            seq as u64 + 1,
            &json!({"account_id": "a", "credential_id": "c", "outcome": outcome,
                "resets_at": 9000, "resets_at_source": "retry_after", "headers": {}}),
        );
    }
    // A served report afterwards still arrives, so the ones before it were not queued.
    relay.report(
        "s",
        4,
        &json!({"account_id": "a", "credential_id": "c", "outcome": "served", "headers": {}}),
    );
    let o = fake.observations(2).await;
    let kinds: Vec<&Value> = o.iter().map(|o| &o["kind"]).collect();
    assert_eq!(kinds, ["admission_started", "attempt"], "{o:?}");
}

#[tokio::test]
async fn auth_failed_sends_nothing_and_unknown_origins_keep_attempts() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    relay
        .account_for("s", "r", "future-provider", "m", None, || 100)
        .await;
    relay.report("s", 1, &json!({"account_id":"a","outcome":"auth_failed"}));
    relay.report(
        "s",
        2,
        &json!({"account_id":"a","outcome":"served","headers":{}}),
    );
    let o = fake.observations(2).await;
    assert_eq!(o.len(), 2);
    assert_eq!(o[0]["kind"], "admission_started");
    assert_eq!(o[1]["kind"], "attempt");
    assert!(o[1].get("upstream_origin").is_none());
}

/// The relay's "no choice" log lines, each as its level and fields. Captured through
/// the shared test dispatcher: a thread-local subscriber misses the line when another
/// test, on another thread, used the same callsite first and cached it as uninterested.
/// One captured log line: its level and its fields by name.
type Line = (tracing::Level, std::collections::BTreeMap<String, String>);

#[derive(Clone, Default)]
struct NoChoice(Arc<Mutex<Vec<Line>>>);

/// An event's fields by name, each as its text.
fn fields_of(event: &tracing::Event<'_>) -> std::collections::BTreeMap<String, String> {
    struct Visit<'a>(&'a mut std::collections::BTreeMap<String, String>);
    impl tracing::field::Visit for Visit<'_> {
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.insert(field.name().into(), value.into());
        }
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0.insert(field.name().into(), format!("{value:?}"));
        }
    }
    let mut fields = std::collections::BTreeMap::new();
    event.record(&mut Visit(&mut fields));
    fields
}

impl crate::test_tracing::Capture for NoChoice {
    fn event(&self, event: &tracing::Event<'_>) {
        let fields = fields_of(event);
        if fields.get("message").map(String::as_str) == Some("account selection returned no choice")
        {
            self.0
                .lock()
                .unwrap()
                .push((*event.metadata().level(), fields));
        }
    }
}

/// The lines about reports that don't say which request they are about.
#[derive(Clone, Default)]
struct Unnumbered(Arc<Mutex<Vec<std::collections::BTreeMap<String, String>>>>);

impl crate::test_tracing::Capture for Unnumbered {
    fn event(&self, event: &tracing::Event<'_>) {
        let fields = fields_of(event);
        if fields["message"].contains("which request it is about") {
            self.0.lock().unwrap().push(fields);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn the_first_report_without_its_request_is_logged_once() {
    let log = Unnumbered::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let relay = Relay::new(Fake::new());
    let numbered = json!({"account_id":"a","outcome":"served","request_id":"q","started_at_ms":5});
    relay.report("s", 1, &numbered);
    assert!(log.0.lock().unwrap().is_empty());
    let undated = json!({"account_id":"a","outcome":"served","request_id":"q"});
    relay.report("s", 2, &undated);
    relay.report("s", 3, &json!({"account_id":"a","outcome":"served"}));
    let lines = log.0.lock().unwrap().clone();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert_eq!(lines[0]["request_id"], "true");
    assert_eq!(lines[0]["started_at_ms"], "false");
}

#[tokio::test(start_paused = true)]
async fn relay_counters_cover_every_outcome_and_keep_denominators() {
    let log = NoChoice::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    assert_eq!(
        relay.snapshot(),
        json!({
            "account_for":{"total":0,"chosen":0,"hold":0,"no_router":0,"refused":0,"unavailable":0,"timeout":0,"malformed":0},
            "reports":{"total":0,"served":0,"exhausted":0,"credential_refused":0,"ignored_backoff_unsupported":0,"ignored_no_admission":0,"ignored_account_mismatch":0,"ignored_run_ended":0,"ignored_auth_failed":0},
            "observations":{"total":0,"sent":0,"duplicate":0,"refused":0,"away":0,"parked":0,"repeated":0,"unstored":0,"held":0},
        })
    );

    assert_eq!(
        relay
            .account_for("s", "r", "anthropic", "opus", None, || 100)
            .await,
        json!({"account_id":"a","credential_id":"c"})
    );
    *fake.answer.lock().unwrap() = Err(json!({"code":"account_hold","detail":{"until_ms":5100}}));
    assert_eq!(
        relay
            .account_for("s", "r", "anthropic", "opus", None, || 100)
            .await["hold"]["retry_after_ms"],
        5000
    );
    assert_eq!(
        relay
            .account_for("other", "r", "anthropic", "opus", None, || 100)
            .await,
        Value::Null
    );
    *fake.answer.lock().unwrap() = Err(json!({"code":"account_hold"}));
    assert_eq!(
        relay
            .account_for("s", "r", "anthropic", "opus", None, || 100)
            .await,
        Value::Null
    );
    *fake.module.lock().unwrap() = None;
    assert_eq!(
        relay
            .account_for("s", "r", "anthropic", "opus", None, || 100)
            .await,
        Value::Null
    );
    *fake.module.lock().unwrap() = Some("router".into());
    *fake.answer.lock().unwrap() = Err(json!({"code":"account_not_authorized"}));
    assert_eq!(
        relay
            .account_for("s", "r", "anthropic", "opus", None, || 100)
            .await,
        Value::Null
    );
    fake.account_pending.store(true, Ordering::Relaxed);
    assert_eq!(
        relay
            .account_for("s", "r", "anthropic", "opus", None, || 100)
            .await,
        Value::Null
    );
    fake.account_pending.store(false, Ordering::Relaxed);
    for account in [json!({"account_id":"a"}), json!({"credential_id":"c"})] {
        *fake.answer.lock().unwrap() = Ok(json!({"account":account}));
        assert_eq!(
            relay
                .account_for("s", "r", "anthropic", "opus", None, || 100)
                .await,
            Value::Null
        );
    }
    *fake.module.lock().unwrap() = None;
    for run in ["r", "r2"] {
        assert_eq!(
            relay
                .account_for("s", run, "anthropic", "opus", None, || 100)
                .await,
            Value::Null
        );
    }
    assert_eq!(
        relay.snapshot()["account_for"],
        json!({
            "total":11,"chosen":1,"hold":3,"no_router":3,"refused":1,"unavailable":0,"timeout":1,"malformed":2,
        })
    );
    let no_choice = log.0.lock().unwrap().clone();
    assert_eq!(no_choice.len(), 3, "{no_choice:?}");
    for ((level, fields), (session, run, outcome)) in no_choice.iter().zip([
        ("other", "r", "hold"),
        ("s", "r", "hold"),
        ("s", "r2", "no_router"),
    ]) {
        assert_eq!(*level, tracing::Level::INFO, "{fields:?}");
        assert_eq!(fields["session_ref"], session, "{fields:?}");
        assert_eq!(fields["run_id"], run, "{fields:?}");
        assert_eq!(fields["outcome"], outcome, "{fields:?}");
    }

    let exhausted = json!({"account_id":"a","outcome":"exhausted","window":"5h","resets_at":9000});
    relay.report("other", 1, &json!({"outcome":"auth_failed"}));
    relay.report("other", 2, &exhausted);
    relay.report("s", 3, &json!({"account_id":"wrong","outcome":"served"}));
    relay.report(
        "s",
        4,
        &json!({"account_id":"a","credential_id":"wrong","outcome":"served"}),
    );
    relay.report(
        "s",
        5,
        &json!({"account_id":"a","outcome":"served","headers":{}}),
    );
    relay.report("s", 6, &exhausted);
    relay.report("s", 7, &json!({"account_id":"a","outcome":"unknown"}));
    relay.report("s", 8, &json!({"account_id":"a","outcome":"exhausted"}));
    relay.report("s", 9, &json!({"account_id":"a","outcome":"served"}));
    relay.run_finished("s", "r");
    relay.report("s", 10, &exhausted);
    fake.observations(7).await;
    holding(&relay, 0).await;
    assert_eq!(
        relay.snapshot()["reports"],
        json!({
            "total":10,"served":2,"exhausted":2,"credential_refused":0,"ignored_backoff_unsupported":0,"ignored_no_admission":1,"ignored_account_mismatch":2,"ignored_run_ended":1,"ignored_auth_failed":1,
        })
    );
    assert_eq!(
        relay.snapshot()["observations"],
        json!({"total":7,"sent":7,"duplicate":0,"refused":0,"away":0,"parked":0,"repeated":0,"unstored":0,"held":0})
    );

    *fake.module.lock().unwrap() = Some("router".into());
    *fake.answer.lock().unwrap() = Ok(json!({"account":{"account_id":"a","credential_id":"c"}}));
    relay
        .account_for("s", "r2", "anthropic", "opus", None, || 100)
        .await;
    flush_starts(&relay);
    fake.observations(8).await;
    holding(&relay, 0).await;
    *fake.observation_answer.lock().unwrap() =
        Err(CallFailure::Refused(json!({"code":"unavailable"})));
    relay.report("s", 11, &exhausted);
    fake.observations(9).await;
    holding(&relay, 0).await;
    assert_eq!(
        relay.snapshot()["observations"],
        json!({"total":9,"sent":8,"duplicate":0,"refused":1,"away":0,"parked":0,"repeated":0,"unstored":0,"held":0})
    );

    // While one send waits on routing, every observation after it waits in the outbox,
    // well past the ones the relay holds in memory, and none is dropped.
    fake.observation_pending.store(true, Ordering::Relaxed);
    relay.report("s", 12, &exhausted);
    fake.observations(10).await;
    for sequence in 13..=141 {
        relay.report("s", sequence, &exhausted);
    }
    assert_eq!(
        relay.snapshot()["observations"],
        json!({"total":139,"sent":8,"duplicate":0,"refused":1,"away":0,"parked":0,"repeated":0,"unstored":0,"held":130})
    );
    // The waiting send times out, which is routing being away: the same observation is
    // sent again after a pause, and then every one behind it.
    fake.observation_pending.store(false, Ordering::Relaxed);
    *fake.observation_answer.lock().unwrap() =
        Ok(json!({"observation":{"id":"o","duplicate":true,"bound":true,"effects":[]}}));
    fake.observations(140).await;
    holding(&relay, 0).await;
    assert_eq!(
        relay.snapshot(),
        json!({
            "account_for":{"total":12,"chosen":2,"hold":3,"no_router":3,"refused":1,"unavailable":0,"timeout":1,"malformed":2},
            "reports":{"total":141,"served":2,"exhausted":133,"credential_refused":0,"ignored_backoff_unsupported":0,"ignored_no_admission":1,"ignored_account_mismatch":2,"ignored_run_ended":1,"ignored_auth_failed":1},
            "observations":{"total":139,"sent":138,"duplicate":130,"refused":1,"away":1,"parked":0,"repeated":0,"unstored":0,"held":0},
        })
    );
}

/// Every log line the relay writes under its `routing` target, in order: its level and
/// its fields by name.
#[derive(Clone, Default)]
pub(crate) struct RoutingLog(Arc<Mutex<Vec<Line>>>);

impl crate::test_tracing::Capture for RoutingLog {
    fn event(&self, event: &tracing::Event<'_>) {
        if event.metadata().target() == "routing" {
            self.0
                .lock()
                .unwrap()
                .push((*event.metadata().level(), fields_of(event)));
        }
    }
}

impl RoutingLog {
    /// The warnings logged so far, each as its message and the event id it names; every
    /// one of them also names the observation's kind, which must be `kind`.
    fn warnings(&self, kind: &str) -> Vec<(String, String)> {
        self.at(tracing::Level::WARN)
            .into_iter()
            .map(|fields| {
                assert_eq!(
                    fields.get("kind").map(String::as_str),
                    Some(kind),
                    "{fields:?}"
                );
                (fields["message"].clone(), fields["event_id"].clone())
            })
            .collect()
    }

    /// Every line logged so far at `level`, as its fields by name.
    pub(crate) fn at(
        &self,
        level: tracing::Level,
    ) -> Vec<std::collections::BTreeMap<String, String>> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(logged, _)| *logged == level)
            .map(|(_, fields)| fields.clone())
            .collect()
    }
}

/// The event ids of the observations routing was sent so far, in the order it was sent
/// them: one sent again appears again.
fn sent_event_ids(fake: &Fake) -> Vec<String> {
    fake.calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, method, _)| method == "route.account_observe")
        .map(|(_, _, params)| params["event_id"].as_str().unwrap().to_owned())
        .collect()
}

/// The admission id routing's one account request named.
fn admission_id(fake: &Fake) -> String {
    let calls = fake.calls.lock().unwrap();
    let (_, method, params) = &calls[0];
    assert_eq!(method, "route.account_for");
    params["admission_id"].as_str().unwrap().to_owned()
}

fn start_id(fake: &Fake) -> String {
    format!("{}:handed:admission_started", admission_id(fake))
}

fn assert_start(observation: &Value, admission: &Value, run: &str) {
    assert_eq!(
        observation,
        &json!({"kind": "admission_started",
        "admission_id": admission, "run_id": run,
        "event_id": format!("{}:handed:admission_started", admission.as_str().unwrap())})
    );
}

/// Makes a selection's pending start available to assertions without waiting for
/// the blocking flusher to be scheduled.
pub fn flush_starts(relay: &Relay) {
    relay.flush_starts();
}

/// Waits, on the test's clock, until `done` holds.
async fn until(mut done: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(60), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the relay got there within a minute");
}

/// Waits until the relay's outbox holds `held` rows.
async fn holding(relay: &Relay, held: u64) {
    until(|| relay.outbox.held() == held).await;
}

/// Every row the outbox table holds, in the order it was stored: its event id and why it
/// is parked, if it is.
fn stored(store: &cortexkit_store::SqliteStore) -> Vec<(String, Option<String>)> {
    store
        .with_read(|connection| {
            connection
                .prepare("SELECT event_id, parked FROM harness_runner_routing_outbox ORDER BY seq")?
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect()
        })
        .unwrap()
}

pub fn stored_admissions(store: &cortexkit_store::SqliteStore, session: &str) -> Vec<String> {
    store
        .with_read(|conn| {
            conn.prepare(
                "SELECT admission_id FROM harness_runner_routing_admissions
                          WHERE session_ref=?1 ORDER BY seq",
            )?
            .query_map([session], |row| row.get(0))?
            .collect()
        })
        .unwrap()
}

struct RouteFactBus(bool);

#[async_trait]
impl crate::session_events::Bus for RouteFactBus {
    async fn publish(&self, _: &crate::session_events::Notice) -> Result<(), &'static str> {
        if self.0 {
            Ok(())
        } else {
            Err("bus_ack")
        }
    }
}

fn route_stream(fake: &Fake, advertised: bool) {
    *fake.capabilities.lock().unwrap() = Some(if advertised {
        ["route_fact_stream".into()].into()
    } else {
        BTreeSet::new()
    });
}

#[derive(Default)]
struct CapturedRouteFacts(Mutex<Vec<crate::session_events::Notice>>);

#[async_trait]
impl crate::session_events::Bus for CapturedRouteFacts {
    async fn publish(&self, notice: &crate::session_events::Notice) -> Result<(), &'static str> {
        self.0.lock().unwrap().push(notice.clone());
        Ok(())
    }
}

// Writes exact published bus bodies, not reserialized JSON, to the requested directory.
#[tokio::test(start_paused = true)]
#[ignore = "records synthetic route fact samples"]
async fn record_route_fact_success_samples() {
    // A run of the whole ignored suite doesn't name a folder, and records nothing.
    let Some(output) = std::env::var_os("THALAMUS_ROUTE_FACT_SAMPLE_DIR") else {
        eprintln!("THALAMUS_ROUTE_FACT_SAMPLE_DIR is not set; no samples recorded");
        return;
    };
    let output = std::path::PathBuf::from(output);
    for (sample, headers, expected_headers) in [
        (
            "mixed-headers",
            json!({
                "anthropic-ratelimit-unified-5h-utilization": "0.42",
                "anthropic-ratelimit-unified-5h-reset": "1794801910",
                "anthropic-ratelimit-unified-7d-utilization": "0.18",
                "anthropic-ratelimit-unified-7d-reset": "1794888310",
                "anthropic-ratelimit-unified-status": "allowed",
                "retry-after": "1.5"
            }),
            json!({
                "anthropic-ratelimit-unified-5h-utilization": "0.42",
                "anthropic-ratelimit-unified-5h-reset": "1794801910",
                "anthropic-ratelimit-unified-7d-utilization": "0.18",
                "anthropic-ratelimit-unified-7d-reset": "1794888310"
            }),
        ),
        (
            "all-headers-dropped",
            json!({"anthropic-ratelimit-unified-status": "allowed", "retry-after": "1.5"}),
            json!({}),
        ),
    ] {
        let fake = Fake::new();
        success_capability(&fake);
        *fake.answer.lock().unwrap() = Ok(json!({"account": {
            "account_id": "account-synthetic-001", "credential_id": "credential-synthetic-001"
        }}));
        let store = scratch_store(sample);
        let relay = Relay::open(fake, store.clone(), None).unwrap();
        let publisher =
            crate::fact_events::Publisher::open(store, crate::session_events::ROUTE_FACT).unwrap();
        publisher.set_running_for_test(true);
        relay.attach_events(&publisher);
        let admission_id = format!("admission-synthetic-{sample}");
        let selection = relay
            .select_with_hint(
                "session-synthetic-001",
                "run-synthetic-001",
                "anthropic",
                "opus",
                None,
                None,
                None,
                Some(admission_id.clone()),
                || 100,
            )
            .await;
        assert_eq!(
            selection.admission.choice()["account_id"],
            "account-synthetic-001"
        );
        relay.report(
            "session-synthetic-001", 7,
            &json!({"account_id": "account-synthetic-001", "credential_id": "credential-synthetic-001",
                "outcome": "served", "headers": headers}),
        );
        let bus = CapturedRouteFacts::default();
        assert!(publisher.flush_batch(&bus).await);
        let sent = bus.0.lock().unwrap();
        let attempts: Vec<_> = sent
            .iter()
            .filter(|notice| notice.event_key == format!("{admission_id}:7:attempt"))
            .collect();
        assert_eq!(attempts.len(), 1);
        let body = &attempts[0].body;
        let decoded: Value = serde_json::from_str(body).unwrap();
        assert_eq!(decoded["op"], "route.account_observe");
        assert_eq!(decoded["params"]["headers"], expected_headers);
        assert_eq!(decoded["params"]["upstream_origin"], "upstream");
        assert_eq!(decoded["params"]["attempt_outcome"]["status"], "served");
        assert!(decoded["params"].get("provider").is_none());
        cortexkit_role_routing::observe::parse_account_observe_request_serving(
            &decoded["params"],
            &["account_observe_success"],
        )
        .expect("routing's serving parser accepts the published success");
        std::fs::write(output.join(format!("{sample}.json")), body.as_bytes()).unwrap();
        println!("BUS_ROUTE_FACT_SAMPLE {sample} {body}");
    }
}

// Writes the exact bus bodies the relay publishes for a request whose account a plugin
// reports out of its 7-day Fable pool, then reports the refused attempt itself: the
// admission's start, the limit, and nothing for an outcome the relay doesn't forward.
#[tokio::test(start_paused = true)]
#[ignore = "records synthetic route fact samples"]
async fn record_route_fact_limit_samples() {
    let Some(output) = std::env::var_os("THALAMUS_ROUTE_FACT_SAMPLE_DIR") else {
        eprintln!("THALAMUS_ROUTE_FACT_SAMPLE_DIR is not set; no samples recorded");
        return;
    };
    let output = std::path::PathBuf::from(output);
    let fake = Fake::new();
    success_capability(&fake);
    *fake.answer.lock().unwrap() = Ok(json!({"account": {
        "account_id": "account-synthetic-001", "credential_id": "oauth:anthropic:synthetic"
    }}));
    let store = scratch_store("limit");
    let relay = Relay::open(fake, store.clone(), None).unwrap();
    let publisher =
        crate::fact_events::Publisher::open(store, crate::session_events::ROUTE_FACT).unwrap();
    publisher.set_running_for_test(true);
    relay.attach_events(&publisher);
    let selection = relay
        .select_with_hint(
            "session-synthetic-001",
            "run-synthetic-001",
            "anthropic",
            "claude-fable-5-2",
            None,
            None,
            None,
            Some("admission-synthetic-limit".into()),
            || 100,
        )
        .await;
    assert_eq!(
        selection.admission.choice()["account_id"],
        "account-synthetic-001"
    );
    relay.report(
        "session-synthetic-001", 7,
        &json!({"account_id": "account-synthetic-001", "credential_id": "oauth:anthropic:synthetic",
            "outcome": "exhausted", "window": "7d", "pool": "fable", "resets_at": 1795788000000u64}),
    );
    relay.report(
        "session-synthetic-001",
        8,
        &json!({"account_id": "account-synthetic-001", "credential_id": "oauth:anthropic:synthetic",
            "outcome": "failed", "status": 429, "model": "claude-fable-5-2", "kind": "billing"}),
    );
    let bus = CapturedRouteFacts::default();
    assert!(publisher.flush_batch(&bus).await);
    let sent = bus.0.lock().unwrap();
    let mut kinds = Vec::new();
    for notice in sent.iter() {
        let decoded: Value = serde_json::from_str(&notice.body).unwrap();
        let kind = decoded["params"]["kind"]
            .as_str()
            .unwrap_or("none")
            .to_owned();
        if kind == "account_limit_exhausted" {
            assert_eq!(decoded["params"]["pool"], "fable");
            assert_eq!(decoded["params"]["limit_window"], "seven_day");
            assert_eq!(decoded["params"]["resets_at_ms"], 1795788000000u64);
        }
        std::fs::write(output.join(format!("{kind}.json")), notice.body.as_bytes()).unwrap();
        println!("BUS_ROUTE_FACT_SAMPLE {kind} {}", notice.body);
        kinds.push(kind);
    }
    assert!(
        kinds.iter().any(|kind| kind == "account_limit_exhausted"),
        "{kinds:?}"
    );
    assert!(
        !kinds.iter().any(|kind| kind == "attempt"),
        "a failed outcome is not forwarded: {kinds:?}"
    );
}

async fn assert_filtered_route_fact(sample: &str, headers: Value, expected_headers: Value) {
    let fake = Fake::new();
    route_stream(&fake, false);
    let store = scratch_store(sample);
    let relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
    let publisher =
        crate::fact_events::Publisher::open(store.clone(), crate::session_events::ROUTE_FACT)
            .unwrap();
    publisher.set_running_for_test(true);
    relay.attach_events(&publisher);
    let event_id = format!("{sample}:1:attempt");
    let params = json!({
        "event_id": event_id, "admission_id": sample, "kind": "attempt", "run_id": "run-1",
        "provider": "anthropic", "upstream_origin": "https://api.anthropic.com",
        "headers": headers, "attempt_outcome": {"status": "served"}
    });
    relay
        .outbox
        .push(
            &Queued {
                event_id: event_id.clone(),
                module: "router".into(),
                kind: "attempt".into(),
                params: params.clone(),
                session: None,
            },
            100,
            false,
            false,
            admissions::Change::None,
        )
        .unwrap();
    let direct: String = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT params FROM harness_runner_routing_outbox WHERE event_id=?1",
                [&event_id],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(serde_json::from_str::<Value>(&direct).unwrap(), params);
    let bus = CapturedRouteFacts::default();
    assert!(
        publisher.flush_batch(&bus).await,
        "filtered fact must reach the bus"
    );
    {
        let sent = bus.0.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].event_key, event_id);
        let body: Value = serde_json::from_str(&sent[0].body).unwrap();
        let mut expected_params = params.clone();
        expected_params["headers"] = expected_headers;
        assert_eq!(
            body,
            json!({"op": "route.account_observe", "params": expected_params})
        );
        assert_eq!(body["params"]["event_id"], params["event_id"]);
        assert_eq!(body["params"]["upstream_origin"], params["upstream_origin"]);
        if std::env::var_os("THALAMUS_PRINT_ROUTE_FACT_SAMPLES").is_some() {
            println!("BUS_ROUTE_FACT_SAMPLE {sample} {}", sent[0].body);
        }
    }
    relay
        .drain(tokio::time::Instant::now() + DRAIN_BUDGET)
        .await;
    let calls = fake.calls.lock().unwrap();
    let direct = calls
        .iter()
        .find(|(_, method, _)| method == "route.account_observe")
        .unwrap();
    assert_eq!(
        direct.2, params,
        "direct RPC must keep all provider headers"
    );
}

#[tokio::test(start_paused = true)]
async fn route_fact_mixed_headers_filter_only_the_bus_copy() {
    assert_filtered_route_fact(
        "mixed-headers",
        json!({
            "anthropic-ratelimit-unified-5h-utilization": "0.42",
            "anthropic-ratelimit-unified-5h-reset": "1794801910",
            "anthropic-ratelimit-unified-7d-utilization": "0.18",
            "anthropic-ratelimit-unified-7d-reset": "1794888310",
            "anthropic-ratelimit-unified-status": "allowed",
            "anthropic-ratelimit-unified-reset": "2026-05-01T12:00:00Z",
            "anthropic-ratelimit-remaining-tokens": 100,
            "anthropic-ratelimit-invalid-decimal": "1.2.3",
            "anthropic-ratelimit-empty": "",
            "anthropic-ratelimit-dot": ".",
            "retry-after": "1.5", "authorization": "synthetic-secret"
        }),
        json!({
            "anthropic-ratelimit-unified-5h-utilization": "0.42",
            "anthropic-ratelimit-unified-5h-reset": "1794801910",
            "anthropic-ratelimit-unified-7d-utilization": "0.18",
            "anthropic-ratelimit-unified-7d-reset": "1794888310"
        }),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn route_fact_all_headers_dropped_still_reaches_the_bus() {
    assert_filtered_route_fact(
        "all-headers-dropped",
        json!({"anthropic-ratelimit-unified-status": "allowed", "retry-after": "1.5"}),
        json!({}),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn route_fact_stream_ack_deletes_durable_row_without_a_direct_call() {
    let fake = Fake::new();
    route_stream(&fake, true);
    let store = scratch_store("route-stream-ack");
    let relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
    let publisher =
        crate::fact_events::Publisher::open(store.clone(), crate::session_events::ROUTE_FACT)
            .unwrap();
    publisher.set_running_for_test(true);
    relay.attach_events(&publisher);
    relay.fork_release("router", "admission", "run");
    assert_eq!(stored(&store).len(), 1);
    assert_eq!(publisher.snapshot()["pending"], 1);
    assert!(publisher.flush_batch(&RouteFactBus(true)).await);
    relay
        .drain(tokio::time::Instant::now() + DRAIN_BUDGET)
        .await;
    assert_eq!(sent_event_ids(&fake), Vec::<String>::new());
    assert!(stored(&store).is_empty());
    assert_eq!(publisher.snapshot()["pending"], 0);
}

#[tokio::test(start_paused = true)]
async fn route_fact_stream_acknowledged_spilled_rows_do_not_go_direct() {
    let fake = Fake::new();
    route_stream(&fake, true);
    let store = scratch_store("route-stream-spilled");
    let relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
    let publisher =
        crate::fact_events::Publisher::open(store.clone(), crate::session_events::ROUTE_FACT)
            .unwrap();
    publisher.set_running_for_test(true);
    relay.attach_events(&publisher);
    relay.fork_release("router", "admission-0", "run");
    tokio::task::yield_now().await;
    for n in 1..1025 {
        relay.fork_release("router", &format!("admission-{n}"), "run");
    }
    assert_eq!(relay.outbox.held(), 1025);
    assert_eq!(relay.outbox.in_memory(), QUEUE_CAPACITY);
    while publisher.snapshot()["pending"] != 0 {
        assert!(publisher.flush_batch(&RouteFactBus(true)).await);
    }
    relay
        .drain(tokio::time::Instant::now() + DRAIN_BUDGET)
        .await;
    assert_eq!(sent_event_ids(&fake), Vec::<String>::new());
    assert!(stored(&store).is_empty());
}

#[tokio::test(start_paused = true)]
async fn route_fact_stream_unacknowledged_for_thirty_seconds_falls_back_once() {
    let fake = Fake::new();
    route_stream(&fake, true);
    let store = scratch_store("route-stream-timeout");
    let relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
    let publisher =
        crate::fact_events::Publisher::open(store.clone(), crate::session_events::ROUTE_FACT)
            .unwrap();
    publisher.set_running_for_test(true);
    relay.attach_events(&publisher);
    let started = tokio::time::Instant::now();
    relay.fork_release("router", "admission", "run");
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(29_900)).await;
    tokio::task::yield_now().await;
    assert!(sent_event_ids(&fake).is_empty());
    assert_eq!(stored(&store).len(), 1);
    tokio::time::advance(Duration::from_millis(100)).await;
    fake.observations(1).await;
    assert_eq!(started.elapsed(), Duration::from_secs(30));
    relay
        .drain(tokio::time::Instant::now() + DRAIN_BUDGET)
        .await;
    assert_eq!(sent_event_ids(&fake), ["admission:end:run_finished"]);
    assert!(stored(&store).is_empty());
    assert_eq!(publisher.snapshot()["pending"], 1);
}

#[tokio::test(start_paused = true)]
async fn route_fact_stream_without_a_running_publisher_always_goes_direct() {
    for attached in [false, true] {
        let fake = Fake::new();
        route_stream(&fake, true);
        let store = scratch_store("route-stream-no-publisher");
        let relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
        let publisher =
            crate::fact_events::Publisher::open(store.clone(), crate::session_events::ROUTE_FACT)
                .unwrap();
        if attached {
            relay.attach_events(&publisher);
        }
        relay.fork_release("router", "admission", "run");
        assert_eq!(stored(&store).len(), 1);
        assert_eq!(publisher.snapshot()["pending"], 0);
        relay
            .drain(tokio::time::Instant::now() + DRAIN_BUDGET)
            .await;
        assert_eq!(sent_event_ids(&fake), ["admission:end:run_finished"]);
        assert!(stored(&store).is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn route_fact_stream_absent_or_unknown_keeps_both_paths() {
    for capabilities in [None, Some(BTreeSet::new())] {
        let fake = Fake::new();
        *fake.capabilities.lock().unwrap() = capabilities;
        let store = scratch_store("route-stream-absent");
        let relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
        let publisher =
            crate::fact_events::Publisher::open(store.clone(), crate::session_events::ROUTE_FACT)
                .unwrap();
        publisher.set_running_for_test(true);
        relay.attach_events(&publisher);
        relay.fork_release("router", "admission", "run");
        assert_eq!(stored(&store).len(), 1);
        assert_eq!(publisher.snapshot()["pending"], 1);
        relay
            .drain(tokio::time::Instant::now() + DRAIN_BUDGET)
            .await;
        assert_eq!(sent_event_ids(&fake), ["admission:end:run_finished"]);
        assert_eq!(publisher.snapshot()["pending"], 1);
    }
}

#[tokio::test(start_paused = true)]
async fn route_fact_stream_failed_publish_falls_back_without_waiting_thirty_seconds() {
    let fake = Fake::new();
    route_stream(&fake, true);
    let store = scratch_store("route-stream-publish-failure");
    let relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
    let publisher =
        crate::fact_events::Publisher::open(store.clone(), crate::session_events::ROUTE_FACT)
            .unwrap();
    publisher.set_running_for_test(true);
    relay.attach_events(&publisher);
    relay.fork_release("router", "admission", "run");
    assert!(!publisher.flush_batch(&RouteFactBus(false)).await);
    let started = tokio::time::Instant::now();
    relay.drain(started + DRAIN_BUDGET).await;
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!(sent_event_ids(&fake), ["admission:end:run_finished"]);
    assert!(stored(&store).is_empty());
}

#[tokio::test(start_paused = true)]
async fn route_fact_stream_skipped_fact_or_stopped_publisher_still_goes_direct() {
    for stopped in [false, true] {
        let fake = Fake::new();
        route_stream(&fake, true);
        let store = scratch_store("route-stream-skipped");
        let relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
        let publisher =
            crate::fact_events::Publisher::open(store.clone(), crate::session_events::ROUTE_FACT)
                .unwrap();
        publisher.set_running_for_test(true);
        relay.attach_events(&publisher);
        let run = if stopped {
            "run".into()
        } else {
            "r".repeat(4096)
        };
        relay.fork_release("router", "admission", &run);
        assert_eq!(publisher.snapshot()["pending"], u64::from(stopped));
        publisher.set_running_for_test(false);
        let started = tokio::time::Instant::now();
        relay.drain(started + DRAIN_BUDGET).await;
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(sent_event_ids(&fake), ["admission:end:run_finished"]);
        assert!(stored(&store).is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn route_fact_stream_withdrawal_switches_new_observations_back_to_direct() {
    let log = RoutingLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let fake = Fake::new();
    route_stream(&fake, true);
    let store = scratch_store("route-stream-withdrawn");
    let relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
    let publisher =
        crate::fact_events::Publisher::open(store.clone(), crate::session_events::ROUTE_FACT)
            .unwrap();
    publisher.set_running_for_test(true);
    relay.attach_events(&publisher);
    relay.fork_release("router", "first", "run");
    relay.fork_release("router", "second", "run");
    assert!(publisher.flush_batch(&RouteFactBus(true)).await);
    holding(&relay, 0).await;
    assert!(sent_event_ids(&fake).is_empty());
    route_stream(&fake, false);
    relay.fork_release("router", "third", "run");
    relay.fork_release("router", "fourth", "run");
    relay
        .drain(tokio::time::Instant::now() + DRAIN_BUDGET)
        .await;
    assert_eq!(
        sent_event_ids(&fake),
        ["third:end:run_finished", "fourth:end:run_finished"]
    );
    let modes: Vec<_> = log
        .at(tracing::Level::INFO)
        .into_iter()
        .filter(|line| line["message"] == "routing observation delivery mode changed")
        .collect();
    assert_eq!(modes.len(), 2, "{modes:?}");
    assert_eq!(modes[0]["mode"], "stream_only");
    assert_eq!(modes[1]["mode"], "direct");
    assert!(modes.iter().all(|line| !line["reason"].is_empty()));
}

#[tokio::test(start_paused = true)]
async fn route_fact_stream_never_converts_rows_stored_before_the_switch_or_restart() {
    for restart in [false, true] {
        let fake = Fake::new();
        route_stream(&fake, false);
        let store = scratch_store("route-stream-old-row");
        let mut relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
        relay.fork_release("router", "old", "run");
        assert_eq!(stored(&store).len(), 1);
        route_stream(&fake, true);
        if restart {
            drop(relay);
            relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
        }
        let publisher =
            crate::fact_events::Publisher::open(store.clone(), crate::session_events::ROUTE_FACT)
                .unwrap();
        publisher.set_running_for_test(true);
        relay.attach_events(&publisher);
        relay.fork_release("router", "new", "run");
        assert!(publisher.flush_batch(&RouteFactBus(true)).await);
        relay
            .drain(tokio::time::Instant::now() + DRAIN_BUDGET)
            .await;
        assert_eq!(sent_event_ids(&fake), ["old:end:run_finished"]);
        assert!(stored(&store).is_empty());
    }
}

fn exhausted() -> Value {
    json!({"account_id":"a","outcome":"exhausted","window":"5h","resets_at":9000})
}

/// A relay on `store` asking `fake`, with an admission for session `s` and run `r`, and
/// the event id of that admission's `account_limit_exhausted` report numbered `sequence`.
async fn admitted(
    fake: &Arc<Fake>,
    store: &Arc<cortexkit_store::SqliteStore>,
    parked: Option<ParkedSink>,
) -> (Arc<Relay>, impl Fn(u64) -> String) {
    let relay = Relay::open(fake.clone(), store.clone(), parked).unwrap();
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    let admission = admission_id(fake);
    flush_starts(&relay);
    (relay, move |sequence: u64| {
        format!("{admission}:{sequence}:account_limit_exhausted")
    })
}

#[tokio::test]
async fn an_ending_run_waiting_on_the_writer_does_not_block_another_selection() {
    let fake = Fake::new();
    let store = scratch_store("release-writer-isolation");
    let (relay, _) = admitted(&fake, &store, None).await;
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || {
        store
            .with_conn(|_| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                Ok(())
            })
            .unwrap();
    });
    entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    let ending = {
        let relay = relay.clone();
        std::thread::spawn(move || relay.run_finished("s", "r"))
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while relay.counters.observations.total.load(Ordering::Relaxed) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "release never reached its observation"
        );
        std::thread::yield_now();
    }
    let (selected_tx, selected_rx) = std::sync::mpsc::channel();
    let selecting = {
        let relay = relay.clone();
        let runtime = tokio::runtime::Handle::current();
        std::thread::spawn(move || {
            let selected = runtime.block_on(relay.select(
                "other",
                "r2",
                "anthropic",
                "opus",
                None,
                None,
                None,
                || 100,
            ));
            selected_tx.send(selected.admission.choice()).unwrap();
        })
    };
    let result = selected_rx.recv_timeout(Duration::from_millis(100));
    release_tx.send(()).unwrap();
    writer.join().unwrap();
    ending.join().unwrap();
    selecting.join().unwrap();
    assert_eq!(
        result.expect("another session's selection waited for the writer"),
        json!({"account_id":"a","credential_id":"c"})
    );
}

/// A report may wait for persistence, but it must not keep the admission map
/// locked: another session's model request still needs its account immediately.
#[tokio::test]
async fn a_report_waiting_on_the_writer_does_not_block_another_selection() {
    let fake = Fake::new();
    let store = scratch_store("report-writer-isolation");
    let (relay, _) = admitted(&fake, &store, None).await;
    let before = relay.counters.observations.total.load(Ordering::Relaxed);
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || {
        store
            .with_conn(|_| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                Ok(())
            })
            .unwrap()
    });
    entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    let reporting = {
        let relay = relay.clone();
        std::thread::spawn(move || relay.report("s", 1, &exhausted()))
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while relay.counters.observations.total.load(Ordering::Relaxed) == before {
        assert!(
            std::time::Instant::now() < deadline,
            "report never reached its observation"
        );
        std::thread::yield_now();
    }
    let (selected_tx, selected_rx) = std::sync::mpsc::channel();
    let selecting = {
        let relay = relay.clone();
        let runtime = tokio::runtime::Handle::current();
        std::thread::spawn(move || {
            let selected = runtime.block_on(relay.select(
                "other",
                "r2",
                "anthropic",
                "opus",
                None,
                None,
                None,
                || 100,
            ));
            selected_tx.send(selected.admission.choice()).unwrap();
        })
    };
    let result = selected_rx.recv_timeout(Duration::from_millis(100));
    release_tx.send(()).unwrap();
    writer.join().unwrap();
    reporting.join().unwrap();
    selecting.join().unwrap();
    assert_eq!(
        result.expect("another session's selection waited for a report's writer"),
        json!({"account_id":"a", "credential_id":"c"})
    );
    flush_starts(&relay);
}

/// Starts can wait for the writer while the plugin finishes its request. The
/// attempt and release must follow the pending start, never overtake it.
#[tokio::test]
async fn a_pending_start_precedes_its_attempt_and_release_while_the_writer_is_held() {
    let fake = Fake::new();
    fake.observation_pending.store(true, Ordering::Relaxed);
    let store = scratch_store("pending-start-order");
    let relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
    // Stand in for a scheduled flusher that has not run yet. The report below
    // will drain the start itself, while it owns the observation order lock.
    relay.start_flusher_pending.store(true, Ordering::Relaxed);
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let held_store = store.clone();
    let writer = std::thread::spawn(move || {
        held_store
            .with_conn(|_| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                Ok(())
            })
            .unwrap()
    });
    entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    assert_eq!(
        relay.outbox.held(),
        0,
        "the start has not reached the writer"
    );
    let reporting = {
        let relay = relay.clone();
        std::thread::spawn(move || {
            relay.report("s", 7, &json!({"account_id":"a", "outcome":"served"}))
        })
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while relay.counters.observations.total.load(Ordering::Relaxed) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "report never tried to store the pending start"
        );
        std::thread::yield_now();
    }
    let (ending_tx, ending_rx) = std::sync::mpsc::channel();
    let ending = {
        let relay = relay.clone();
        std::thread::spawn(move || {
            ending_tx.send(()).unwrap();
            relay.run_finished("s", "r");
        })
    };
    ending_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    release_tx.send(()).unwrap();
    writer.join().unwrap();
    reporting.join().unwrap();
    ending.join().unwrap();
    let admission = admission_id(&fake);
    assert_eq!(
        stored(&store),
        vec![
            (format!("{admission}:handed:admission_started"), None),
            (format!("{admission}:7:attempt"), None),
            (format!("{admission}:end:run_finished"), None),
        ]
    );
    let o = fake.observations(1).await;
    assert_start(&o[0], &json!(admission), "r");
}

#[tokio::test(start_paused = true)]
async fn a_stop_stores_a_pending_start_before_draining_the_outbox() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    // A scheduled flusher has not run when the stop begins.
    relay.start_flusher_pending.store(true, Ordering::Relaxed);
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    assert_eq!(relay.outbox.held(), 0);
    relay
        .drain(tokio::time::Instant::now() + DRAIN_BUDGET)
        .await;
    assert_eq!(
        relay.snapshot()["observations"],
        observations(json!({"total":1,"sent":1}))
    );
    let o = fake.observations(1).await;
    assert_eq!(o.len(), 1);
    assert_start(&o[0], &json!(admission_id(&fake)), "r");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_routing_drain_returns_at_its_deadline_while_the_writer_is_held() {
    let fake = Fake::new();
    let store = scratch_store("drain-writer");
    let relay = Relay::open(fake, store.clone(), None).unwrap();
    relay.start_flusher_pending.store(true, Ordering::Relaxed);
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    assert_eq!(relay.outbox.held(), 0);
    let (entered, held) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || {
        store
            .with_conn(|_| {
                entered.send(()).unwrap();
                let _ = released.recv();
                Ok(())
            })
            .unwrap();
    });
    held.recv_timeout(Duration::from_secs(2)).unwrap();
    let (done, drained) = std::sync::mpsc::channel();
    let runtime = tokio::runtime::Handle::current();
    let draining = std::thread::spawn(move || {
        runtime.block_on(relay.drain(tokio::time::Instant::now() + Duration::from_millis(20)));
        done.send(()).unwrap();
    });
    let returned = drained.recv_timeout(Duration::from_secs(1));
    release.send(()).unwrap();
    writer.join().unwrap();
    draining.join().unwrap();
    returned.expect("the drain deadline could not interrupt a blocked start flush");
}

/// A selection can publish an admission while a report already owns `order`.
/// Draining only when the report takes that lock would miss the newly queued
/// start, so the report must drain after it reads the admission it will use.
#[tokio::test]
async fn a_selection_published_during_a_report_stores_its_start_before_the_attempt() {
    let fake = Fake::new();
    let store = scratch_store("selection-during-report");
    let relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
    // Keep a scheduled flusher from running: the report must store the start.
    relay.start_flusher_pending.store(true, Ordering::Relaxed);
    // A served report clears account events after taking `order`, but before
    // reading `latest`. Holding this map pauses exactly there without a sleep.
    let events = relay.account_events.lock().unwrap();
    let reporting = {
        let relay = relay.clone();
        std::thread::spawn(move || {
            relay.report("s", 7, &json!({"account_id":"a", "outcome":"served"}))
        })
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while relay.counters.reports.total.load(Ordering::Relaxed) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "report never acquired the observation order lock"
        );
        std::thread::yield_now();
    }
    assert!(
        relay.order.try_lock().is_err(),
        "report must own the order lock"
    );
    // This admission becomes visible after the observer's original drain point.
    let (selected_tx, selected_rx) = std::sync::mpsc::channel();
    let selecting = {
        let relay = relay.clone();
        let runtime = tokio::runtime::Handle::current();
        std::thread::spawn(move || {
            let selected = runtime.block_on(relay.select(
                "s",
                "r",
                "anthropic",
                "opus",
                None,
                None,
                None,
                || 100,
            ));
            selected_tx.send(selected.admission.choice()).unwrap();
        })
    };
    let selected = selected_rx.recv_timeout(Duration::from_millis(100));
    drop(events);
    reporting.join().unwrap();
    selecting.join().unwrap();
    assert_eq!(
        selected.expect("selection must finish while the observer is paused"),
        json!({"account_id":"a", "credential_id":"c"})
    );
    flush_starts(&relay);
    let admission = admission_id(&fake);
    assert_eq!(
        stored(&store),
        vec![
            (format!("{admission}:handed:admission_started"), None),
            (format!("{admission}:7:attempt"), None),
        ]
    );
}

/// A health stand-in for the outbox's parked rows: everything it was told, in order.
fn parked_sink() -> (ParkedSink, Arc<Mutex<Vec<Option<String>>>>) {
    let heard = Arc::new(Mutex::new(Vec::new()));
    let told = heard.clone();
    (
        Arc::new(move |reason: Option<String>| told.lock().unwrap().push(reason)),
        heard,
    )
}

/// The relay's observation counters with `sent`, `away` and the rest as named, and every
/// other counter zero.
fn observations(counts: Value) -> Value {
    let mut all = json!({"total":0,"sent":0,"duplicate":0,"refused":0,"away":0,"parked":0,"repeated":0,"unstored":0,"held":0});
    for (name, count) in counts.as_object().unwrap() {
        assert!(all.get(name).is_some(), "no counter {name}");
        all[name] = count.clone();
    }
    all
}

/// A stop sends every observation the outbox holds, each once and in the order they
/// were stored, before its drain returns, and returns as soon as nothing is left instead
/// of waiting out its bound. An observation made after the stop is still stored and
/// logged by its event id, and the next start sends it.
#[tokio::test(start_paused = true)]
async fn a_stop_sends_every_queued_observation_in_order_before_it_returns() {
    let log = RoutingLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let fake = Fake::new();
    let store = scratch_store("routing-stop");
    let (relay, id) = admitted(&fake, &store, None).await;
    for sequence in 1..=100 {
        relay.report("s", sequence, &exhausted());
    }
    relay.run_finished("s", "r");
    // The sending task hasn't run yet: start, 100 reports and release are unsent.
    assert_eq!(sent_event_ids(&fake), Vec::<String>::new());
    let started = tokio::time::Instant::now();
    relay.drain(started + DRAIN_BUDGET).await;
    assert_eq!(started.elapsed(), Duration::ZERO);
    let admission = admission_id(&fake);
    let expected: Vec<String> = std::iter::once(start_id(&fake))
        .chain((1..=100).map(&id))
        .chain([format!("{admission}:end:run_finished")])
        .collect();
    assert_eq!(sent_event_ids(&fake), expected);
    assert_eq!(
        relay.snapshot()["observations"],
        observations(json!({"total":102,"sent":102}))
    );
    assert_eq!(log.warnings("run_finished"), vec![]);

    relay.fork_release("router", "fork-admission", "fork-run");
    let after = "fork-admission:end:run_finished";
    assert!(
        log.at(tracing::Level::INFO).iter().any(|fields| {
            fields.get("event_id").map(String::as_str) == Some(after)
                && fields["message"].starts_with("account observation stored after the stop began")
        }),
        "{:?}",
        log.at(tracing::Level::INFO)
    );
    assert_eq!(log.warnings("run_finished"), vec![]);
    assert_eq!(relay.snapshot()["observations"]["held"], 1);
    assert_eq!(sent_event_ids(&fake).len(), 102);
    drop(relay);
    let next = Fake::new();
    let _restarted = Relay::open(next.clone(), store, None).unwrap();
    next.observations(1).await;
    assert_eq!(sent_event_ids(&next), vec![after.to_owned()]);
}

/// A router that answers nothing holds each send for its whole timeout, which is routing
/// being away: the same observation is sent again after each pause and none behind it is
/// tried, and a stop's drain ends at its bound and no later. Nothing is logged as lost:
/// every observation stays in the outbox, and the next start sends them all, in order.
#[tokio::test(start_paused = true)]
async fn a_stalled_router_ends_the_drain_at_its_bound_and_keeps_what_it_did_not_send() {
    let log = RoutingLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let fake = Fake::new();
    fake.observation_pending.store(true, Ordering::Relaxed);
    let store = scratch_store("routing-stalled");
    let (relay, id) = admitted(&fake, &store, None).await;
    for sequence in 1..=10 {
        relay.report("s", sequence, &exhausted());
    }
    let started = tokio::time::Instant::now();
    relay.drain(started + DRAIN_BUDGET).await;
    assert_eq!(started.elapsed(), DRAIN_BUDGET);
    // Sent at 0 s and timed out at 2 s; sent again after a quarter-second pause and timed
    // out at 4.25 s; sent a third time after half a second, and cut short at 5 s.
    assert_eq!(sent_event_ids(&fake), vec![start_id(&fake); 3]);
    assert_eq!(log.at(tracing::Level::WARN), vec![]);
    assert_eq!(
        relay.snapshot()["observations"],
        observations(json!({"total":11,"away":2,"held":11}))
    );
    drop(relay);
    let next = Fake::new();
    let restarted = Relay::open(next.clone(), store, None).unwrap();
    holding(&restarted, 0).await;
    assert_eq!(
        sent_event_ids(&next),
        std::iter::once(start_id(&fake))
            .chain((1..=10).map(&id))
            .collect::<Vec<_>>()
    );
}

/// A stop whose budget is already spent sends nothing more, and keeps every observation
/// for the next start without logging any as lost.
#[tokio::test(start_paused = true)]
async fn a_drain_deadline_already_past_sends_nothing_and_keeps_every_observation() {
    let log = RoutingLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let fake = Fake::new();
    let store = scratch_store("routing-past");
    let (relay, id) = admitted(&fake, &store, None).await;
    for sequence in 1..=3 {
        relay.report("s", sequence, &exhausted());
    }
    let started = tokio::time::Instant::now();
    relay.drain(started).await;
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!(sent_event_ids(&fake), Vec::<String>::new());
    assert_eq!(log.at(tracing::Level::WARN), vec![]);
    assert_eq!(
        stored(&store),
        std::iter::once((start_id(&fake), None))
            .chain((1..=3).map(|sequence| (id(sequence), None)))
            .collect::<Vec<_>>()
    );
}

/// While routing is away the outbox keeps every observation, far past the ones the relay
/// holds in memory, and drops none. Once routing answers they are all sent, in the order
/// they happened.
#[tokio::test(start_paused = true)]
async fn the_outbox_keeps_every_observation_past_the_memory_queue_while_routing_is_away() {
    let log = RoutingLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let fake = Fake::new();
    fake.observation_pending.store(true, Ordering::Relaxed);
    let store = scratch_store("routing-memory");
    let (relay, id) = admitted(&fake, &store, None).await;
    relay.report("s", 1, &exhausted());
    fake.observations(1).await;
    let last = QUEUE_CAPACITY as u64 * 3 + 5;
    for sequence in 2..=last {
        relay.report("s", sequence, &exhausted());
    }
    assert_eq!(relay.snapshot()["observations"]["held"], last + 1);
    assert_eq!(relay.outbox.in_memory(), QUEUE_CAPACITY);
    assert_eq!(log.at(tracing::Level::WARN), vec![]);
    fake.observation_pending.store(false, Ordering::Relaxed);
    holding(&relay, 0).await;
    let mut sent = sent_event_ids(&fake);
    // The first was sent again once its stalled send timed out.
    sent.dedup();
    assert_eq!(
        sent,
        std::iter::once(start_id(&fake))
            .chain((1..=last).map(&id))
            .collect::<Vec<_>>()
    );
}

/// The daemon's answers while routing restarts are routing being away, not a refusal:
/// the observation they answer waits, none behind it is tried, and each is sent once
/// routing answers again, in order. A pause starts short, so the restart costs less than
/// one send's timeout rather than two seconds for each observation.
#[tokio::test(start_paused = true)]
async fn routing_away_mid_queue_keeps_every_observation_in_order_until_it_answers_again() {
    let log = RoutingLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let fake = Fake::new();
    {
        let mut replies = fake.observation_replies.lock().unwrap();
        replies.extend([
            Ok(json!({"observation":{"duplicate":false}})), // The hand-over start.
            Ok(json!({"observation":{"id":"o1","duplicate":false}})),
            Ok(json!({"observation":{"id":"o2","duplicate":false}})),
        ]);
        // The daemon's answers while routing restarts, spelled out here so the test
        // pins them independently of the relay's own list.
        for code in ["module_reloading", "target_unavailable", "module_warming"] {
            replies.push_back(Err(CallFailure::Daemon(json!({"code":code,"detail":null}))));
        }
    }
    let store = scratch_store("routing-away");
    let (relay, id) = admitted(&fake, &store, None).await;
    let started = tokio::time::Instant::now();
    for sequence in 1..=6 {
        relay.report("s", sequence, &exhausted());
    }
    holding(&relay, 0).await;
    assert!(started.elapsed() < TIMEOUT, "{:?}", started.elapsed());
    assert_eq!(
        sent_event_ids(&fake),
        std::iter::once(start_id(&fake))
            .chain([1, 2, 3, 3, 3, 3, 4, 5, 6].map(&id))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        relay.snapshot()["observations"],
        observations(json!({"total":7,"sent":7,"away":3}))
    );
    assert_eq!(log.at(tracing::Level::WARN), vec![]);
    let told: Vec<String> = log
        .at(tracing::Level::INFO)
        .into_iter()
        .map(|fields| fields["message"].clone())
        .filter(|message| message.starts_with("routing "))
        .filter(|message| message != "routing observation delivery mode changed")
        .collect();
    assert_eq!(
        told,
        [
            "routing is away; account observations wait in the outbox",
            "routing answers again; sending the account observations that waited",
        ]
    );
}

/// A send that reached nobody (a dropped connection, a daemon that can't be reached) is
/// routing being away too: the observation waits, is sent again after a pause, and the
/// ones behind it follow in order.
#[tokio::test(start_paused = true)]
async fn a_transport_failure_pauses_and_later_delivers_in_order() {
    let log = RoutingLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let fake = Fake::new();
    fake.observation_replies.lock().unwrap().extend([
        Ok(json!({"observation":{"duplicate":false}})), // The hand-over start.
        Ok(json!({"observation":{"id":"o1","duplicate":false}})),
        Err(CallFailure::Unreachable),
        Err(CallFailure::Unreachable),
    ]);
    let store = scratch_store("routing-transport");
    let (relay, id) = admitted(&fake, &store, None).await;
    for sequence in 1..=3 {
        relay.report("s", sequence, &exhausted());
    }
    holding(&relay, 0).await;
    assert_eq!(
        sent_event_ids(&fake),
        std::iter::once(start_id(&fake))
            .chain([1, 2, 2, 2, 3].map(&id))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        relay.snapshot()["observations"],
        observations(json!({"total":4,"sent":4,"away":2}))
    );
    assert_eq!(log.at(tracing::Level::WARN), vec![]);
}

/// The daemon's `unknown_module` is routing being away, not routing refusing the
/// observation: routing may be back reinstalled or renamed. The row waits, routing's
/// module is discovered again, and the row and every one after it go to the module
/// discovered. No daemon refusal deletes a row.
#[tokio::test(start_paused = true)]
async fn unknown_module_is_routing_away_and_the_retry_goes_to_routing_as_discovered_again() {
    let log = RoutingLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let fake = Fake::new();
    fake.observation_replies
        .lock()
        .unwrap()
        .push_back(Err(CallFailure::Daemon(
            json!({"code":"unknown_module","detail":null}),
        )));
    let store = scratch_store("routing-unknown-module");
    let (relay, id) = admitted(&fake, &store, None).await;
    // Routing is back under another id.
    *fake.module.lock().unwrap() = Some("router-2".into());
    relay.report("s", 1, &exhausted());
    relay.report("s", 2, &exhausted());
    holding(&relay, 0).await;
    let sent: Vec<(String, String)> = fake
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, method, _)| method == "route.account_observe")
        .map(|(module, _, params)| {
            (
                module.clone(),
                params["event_id"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    assert_eq!(
        sent,
        vec![
            ("router".to_owned(), start_id(&fake)),
            ("router-2".to_owned(), start_id(&fake)),
            ("router-2".to_owned(), id(1)),
            ("router-2".to_owned(), id(2)),
        ]
    );
    assert_eq!(
        relay.snapshot()["observations"],
        observations(json!({"total":3,"sent":3,"away":1}))
    );
    assert_eq!(log.at(tracing::Level::WARN), vec![]);
}

/// A daemon code nothing classifies is routing being away by default, never a refusal
/// that deletes: the row waits and is sent again.
#[tokio::test(start_paused = true)]
async fn a_daemon_code_nothing_classifies_is_routing_away() {
    let fake = Fake::new();
    fake.observation_replies
        .lock()
        .unwrap()
        .push_back(Err(CallFailure::Daemon(
            json!({"code":"a_code_from_a_newer_daemon","detail":null}),
        )));
    let store = scratch_store("routing-unclassified");
    let (relay, id) = admitted(&fake, &store, None).await;
    relay.report("s", 1, &exhausted());
    holding(&relay, 0).await;
    assert_eq!(
        sent_event_ids(&fake),
        vec![start_id(&fake), start_id(&fake), id(1)]
    );
    assert_eq!(
        relay.snapshot()["observations"],
        observations(json!({"total":2,"sent":2,"away":1}))
    );
}

/// A daemon refusal no wait changes, such as the runner's launch identity matching no
/// supervised launch, would refuse every row the same way: each is parked and kept,
/// never deleted, and health names the refusal.
#[tokio::test(start_paused = true)]
async fn a_daemon_permission_refusal_parks_every_row_and_health_names_it() {
    let fake = Fake::new();
    *fake.observation_answer.lock().unwrap() = Err(CallFailure::Daemon(
        json!({"code":"bad_consumer_identity","detail":null}),
    ));
    let store = scratch_store("routing-permission");
    let (sink, heard) = parked_sink();
    let (relay, id) = admitted(&fake, &store, Some(sink)).await;
    relay.report("s", 1, &exhausted());
    relay.report("s", 2, &exhausted());
    until(|| relay.snapshot()["observations"]["parked"] == 3).await;
    assert_eq!(sent_event_ids(&fake), vec![start_id(&fake), id(1), id(2)]);
    let reason = "daemon_refused:bad_consumer_identity";
    assert_eq!(
        stored(&store),
        vec![
            (start_id(&fake), Some(reason.to_owned())),
            (id(1), Some(reason.to_owned())),
            (id(2), Some(reason.to_owned()))
        ]
    );
    assert_eq!(
        heard.lock().unwrap().last(),
        Some(&Some(format!(
            "3 routing observations parked; first {} ({reason})",
            start_id(&fake)
        )))
    );
    assert_eq!(
        relay.snapshot()["observations"],
        observations(json!({"total":3,"parked":3,"held":3}))
    );
}

/// A row whose stored parameters can't be read back is parked as `unreadable_row` and
/// never sent, rather than sent as null for routing to refuse and the relay to delete.
/// The rows behind it are sent.
#[tokio::test(start_paused = true)]
async fn an_unreadable_stored_row_is_parked_and_never_sent() {
    let log = RoutingLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let store = scratch_store("routing-unreadable-row");
    // The migration first, then a row whose parameters aren't JSON and a good one after
    // it, written straight into the table.
    drop(outbox::Outbox::open(store.clone(), None).unwrap());
    store
        .with_conn_fenced(|tx| {
            tx.execute_batch(
                r#"INSERT INTO harness_runner_routing_outbox(event_id,module,kind,params,stored_at_ms)
                     VALUES ('bad:1:run_finished','router','run_finished','{not json',0);
                   INSERT INTO harness_runner_routing_outbox(event_id,module,kind,params,stored_at_ms)
                     VALUES ('good:1:run_finished','router','run_finished','{"event_id":"good:1:run_finished"}',0);"#,
            )
        })
        .unwrap();
    let fake = Fake::new();
    let (sink, heard) = parked_sink();
    let relay = Relay::open(fake.clone(), store.clone(), Some(sink)).unwrap();
    holding(&relay, 1).await;
    assert_eq!(sent_event_ids(&fake), vec!["good:1:run_finished"]);
    assert_eq!(
        stored(&store),
        vec![(
            "bad:1:run_finished".to_owned(),
            Some("unreadable_row".to_owned())
        )]
    );
    assert_eq!(
        heard.lock().unwrap().last(),
        Some(&Some(
            "1 routing observations parked; first bad:1:run_finished (unreadable_row)".to_owned()
        ))
    );
    let warnings = log.at(tracing::Level::WARN);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert_eq!(warnings[0]["event_id"], "bad:1:run_finished");
    assert_eq!(warnings[0]["reason"], "unreadable_row");
    assert_eq!(
        relay.snapshot()["observations"],
        observations(json!({"sent":1,"parked":1,"held":1}))
    );
}

/// A crash, a relay dropped without a stop's drain, loses nothing: the next relay opened
/// on the same store sends every observation the first left unsent, in order, the one
/// whose send the crash cut short included.
#[tokio::test(start_paused = true)]
async fn a_crash_then_a_restart_resends_everything_outstanding() {
    let fake = Fake::new();
    fake.observation_pending.store(true, Ordering::Relaxed);
    let store = scratch_store("routing-crash");
    let (relay, id) = admitted(&fake, &store, None).await;
    for sequence in 1..=5 {
        relay.report("s", sequence, &exhausted());
    }
    relay.run_finished("s", "r");
    fake.observations(1).await;
    let admission = admission_id(&fake);
    drop(relay);
    let next = Fake::new();
    let restarted = Relay::open(next.clone(), store.clone(), None).unwrap();
    assert_eq!(restarted.snapshot()["observations"]["held"], 7);
    holding(&restarted, 0).await;
    let expected: Vec<String> = std::iter::once(start_id(&fake))
        .chain((1..=5).map(&id))
        .chain([format!("{admission}:end:run_finished")])
        .collect();
    assert_eq!(sent_event_ids(&next), expected);
    assert_eq!(stored(&store), vec![]);
    // The crashed relay sent nothing after it was dropped.
    assert_eq!(sent_event_ids(&fake), vec![start_id(&fake)]);
}

#[tokio::test]
async fn a_restarted_relay_finishes_the_old_admission_without_another_step() {
    let fake = Fake::new();
    let store = scratch_store("routing-restart-no-step");
    let (relay, _) = admitted(&fake, &store, None).await;
    holding(&relay, 0).await;
    let id = admission_id(&fake);
    drop(relay);

    let next = Fake::new();
    let relay = Relay::open(next.clone(), store, None).unwrap();
    // A delayed unused report cannot prove a pre-restart step wasn't sent.
    relay.unused("s", &id);
    relay.run_finished("s", "r");
    holding(&relay, 0).await;
    assert_eq!(sent_event_ids(&next), [format!("{id}:end:run_finished")]);
    assert_eq!(
        next.observations(1).await[0]["terminal_reason"],
        Value::Null
    );
}

#[tokio::test]
async fn a_restarted_relay_finishes_admissions_on_both_sides_of_restart() {
    let fake = Fake::new();
    let store = scratch_store("routing-restart-more-steps");
    let (relay, _) = admitted(&fake, &store, None).await;
    holding(&relay, 0).await;
    let first = admission_id(&fake);
    drop(relay);

    let next = Fake::new();
    let (relay, _) = admitted(&next, &store, None).await;
    let second = admission_id(&next);
    assert_ne!(first, second);
    relay.run_finished("s", "r");
    holding(&relay, 0).await;
    assert_eq!(
        sent_event_ids(&next),
        [
            start_id(&next),
            format!("{first}:end:run_finished"),
            format!("{second}:end:run_finished"),
        ]
    );
}

#[tokio::test]
async fn a_restarted_relay_finishes_admissions_for_a_run_already_terminal_at_open() {
    let fake = Fake::new();
    let store = scratch_store("routing-restart-ended-run");
    let (relay, _) = admitted(&fake, &store, None).await;
    holding(&relay, 0).await;
    let id = admission_id(&fake);
    drop(relay);
    store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO harness_runner_run(session_ref,run_id,seq,record,summary)
             VALUES ('s','r',1,?1,?1)",
                [json!({"state":"completed"}).to_string()],
            )
        })
        .unwrap();

    let next = Fake::new();
    let relay = Relay::open(next.clone(), store, None).unwrap();
    holding(&relay, 0).await;
    assert_eq!(sent_event_ids(&next), [format!("{id}:end:run_finished")]);
}

#[tokio::test]
async fn reports_without_model_request_ids_keep_their_delivery_identity_across_retries() {
    let fake = Fake::new();
    let relay = admit_served_sample(&fake).await;
    for delivery in ["first", "first", "second"] {
        let envelope = json!({"request_id":delivery, "report":{
            "account_id":"a", "credential_id":"c", "outcome":"served"
        }});
        relay.report_envelope("s", 1, &envelope);
        holding(&relay, 0).await;
    }
    let ids = sent_event_ids(&fake);
    assert_eq!(ids.len(), 4);
    assert_eq!(ids[1], ids[2]);
    assert_ne!(ids[2], ids[3]);
    assert!(!ids[1].contains("first"));
}

#[tokio::test]
async fn two_replies_across_a_restart_on_one_approved_hold_are_distinct_observations() {
    let fake = Fake::new();
    let store = scratch_store("routing-restart-approved-step");
    let (relay, _) = admitted(&fake, &store, None).await;
    let id = admission_id(&fake);
    let served = |request: &str| {
        json!({
            "account_id":"a", "credential_id":"c", "outcome":"served", "request_id":request
        })
    };
    relay.report("s", 1, &served("before-restart"));
    holding(&relay, 0).await;
    let before = sent_event_ids(&fake);
    assert_eq!(before.len(), 2);
    drop(relay);

    let next = Fake::new();
    let relay = Relay::open(next.clone(), store, None).unwrap();
    assert!(relay.allowed_choice("s", "r", &id, "c", None).is_some());
    // The restarted gateway's local report counter begins at one again.
    relay.report("s", 1, &served("after-restart"));
    holding(&relay, 0).await;
    let after = sent_event_ids(&next);
    assert_eq!(after.len(), 1);
    assert_ne!(before[1], after[0]);
    assert!(!after[0].contains("after-restart"));
    relay.report("s", 1, &served("after-restart"));
    holding(&relay, 0).await;
    assert_eq!(sent_event_ids(&next), [after[0].clone(), after[0].clone()]);
}

#[tokio::test]
async fn a_restarted_relay_attributes_a_delayed_served_report() {
    let fake = Fake::new();
    let store = scratch_store("routing-restart-served-report");
    let (relay, _) = admitted(&fake, &store, None).await;
    holding(&relay, 0).await;
    let id = admission_id(&fake);
    drop(relay);

    let next = Fake::new();
    let relay = Relay::open(next.clone(), store, None).unwrap();
    relay.report("s", 1, &json!({"account_id":"a","outcome":"served"}));
    holding(&relay, 0).await;
    assert_eq!(sent_event_ids(&next), [format!("{id}:1:attempt")]);
}

#[tokio::test]
async fn a_restarted_relay_does_not_report_an_already_observed_limit_as_backoff() {
    let fake = Fake::new();
    let store = scratch_store("routing-restart-limit");
    let (relay, limit_id) = admitted(&fake, &store, None).await;
    relay.report("s", 1, &exhausted());
    holding(&relay, 0).await;
    assert_eq!(sent_event_ids(&fake), [start_id(&fake), limit_id(1)]);
    let id = admission_id(&fake);
    drop(relay);

    let next = Fake::new();
    let relay = Relay::open(next.clone(), store, None).unwrap();
    let end = RunEnd {
        state: "error".into(),
        error: Some(
            json!({"class":"transient","message":"rate limited","provider_code":"rate_limit","status":429,
            "retry_after_secs":5.0}),
        ),
        ended_at_ms: Some(1000),
    };
    assert_eq!(end.rate_limit_until(None), Some(6000));
    relay.run_ended("s", "r", &end);
    holding(&relay, 0).await;
    assert_eq!(sent_event_ids(&next), [format!("{id}:end:run_finished")]);
}

#[tokio::test]
async fn a_routing_finish_erases_its_admission_before_delivery() {
    let fake = Fake::new();
    fake.observation_pending.store(true, Ordering::Relaxed);
    let store = scratch_store("routing-finish-erases-admission");
    let (relay, _) = admitted(&fake, &store, None).await;
    let id = admission_id(&fake);
    assert_eq!(stored_admissions(&store, "s"), std::slice::from_ref(&id));
    assert_eq!(stored(&store), [(start_id(&fake), None)]);

    relay.run_finished("s", "r");
    assert_eq!(
        stored(&store),
        [
            (start_id(&fake), None),
            (format!("{id}:end:run_finished"), None)
        ]
    );
    assert!(stored_admissions(&store, "s").is_empty());
}

#[tokio::test]
async fn an_unused_routing_finish_erases_its_admission_before_delivery() {
    let fake = Fake::new();
    fake.observation_pending.store(true, Ordering::Relaxed);
    let store = scratch_store("routing-unused-erases-admission");
    let (relay, _) = admitted(&fake, &store, None).await;
    let id = admission_id(&fake);
    assert_eq!(stored_admissions(&store, "s"), std::slice::from_ref(&id));

    relay.unused("s", &id);
    assert_eq!(
        stored(&store),
        [
            (start_id(&fake), None),
            (format!("{id}:end:run_finished"), None)
        ]
    );
    assert!(stored_admissions(&store, "s").is_empty());
}

/// Routing's answer that it already has an observation counts as delivered: the row is
/// deleted, and no later start sends it again.
#[tokio::test(start_paused = true)]
async fn a_duplicate_answer_deletes_the_row() {
    let fake = Fake::new();
    *fake.observation_answer.lock().unwrap() =
        Ok(json!({"observation":{"id":"o1","duplicate":true,"bound":true,"effects":[]}}));
    let store = scratch_store("routing-duplicate");
    let (relay, id) = admitted(&fake, &store, None).await;
    relay.report("s", 1, &exhausted());
    holding(&relay, 0).await;
    assert_eq!(sent_event_ids(&fake), vec![start_id(&fake), id(1)]);
    assert_eq!(
        relay.snapshot()["observations"],
        observations(json!({"total":2,"sent":2,"duplicate":2}))
    );
    assert_eq!(stored(&store), vec![]);
    drop(relay);
    let next = Fake::new();
    let restarted = Relay::open(next.clone(), store, None).unwrap();
    assert_eq!(restarted.snapshot()["observations"]["held"], 0);
}

/// In its first seconds routing doesn't know its callers yet and says so. The observation
/// waits and goes out again, before the ones behind it: a finish that got lost would leave
/// its run counted against the account.
#[tokio::test(start_paused = true)]
async fn an_observation_that_routing_cannot_take_yet_is_sent_again() {
    let log = RoutingLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let fake = Fake::new();
    let not_yet = || {
        Err(CallFailure::Refused(
            json!({"code":SELECTION_UNAVAILABLE,"detail":{"retry_after_s":2}}),
        ))
    };
    fake.observation_replies.lock().unwrap().extend([
        Ok(json!({"observation":{"duplicate":false}})),
        not_yet(),
        not_yet(),
    ]);
    let store = scratch_store("routing-not-yet");
    let (relay, id) = admitted(&fake, &store, None).await;
    relay.report("s", 1, &exhausted());
    relay.report("s", 2, &exhausted());
    holding(&relay, 0).await;
    assert_eq!(
        sent_event_ids(&fake),
        vec![start_id(&fake), id(1), id(1), id(1), id(2)]
    );
    assert!(log.at(tracing::Level::WARN).is_empty());
    assert_eq!(stored(&store), vec![]);
}

/// A refusal other than routing being away is routing's word on that observation: it is
/// logged with routing's code and the field it named, deleted, and never sent again,
/// and the observations behind it are sent.
#[tokio::test(start_paused = true)]
async fn a_real_refusal_deletes_and_logs_the_code() {
    let log = RoutingLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let fake = Fake::new();
    fake.observation_replies.lock().unwrap().extend([
        Ok(json!({"observation":{"duplicate":false}})),
        Err(CallFailure::Refused(
            json!({"code":"invalid_request","detail":{"field":"limit_window"}}),
        )),
    ]);
    let store = scratch_store("routing-refused");
    let (relay, id) = admitted(&fake, &store, None).await;
    relay.report("s", 1, &exhausted());
    relay.report("s", 2, &exhausted());
    holding(&relay, 0).await;
    assert_eq!(sent_event_ids(&fake), vec![start_id(&fake), id(1), id(2)]);
    assert_eq!(
        log.warnings("account_limit_exhausted"),
        vec![("account observation failed; not retried".to_owned(), id(1))]
    );
    let warning = &log.at(tracing::Level::WARN)[0];
    assert_eq!(warning["reason"], "invalid_request");
    assert_eq!(warning["field"], "limit_window");
    assert_eq!(
        relay.snapshot()["observations"],
        observations(json!({"total":3,"sent":2,"refused":1}))
    );
    assert_eq!(stored(&store), vec![]);
}

/// A direct reply without an acknowledgement holds the row, not the queue. An unreadable
/// reply on the next try extends its wait; a racing duplicate still acknowledges it.
#[tokio::test(start_paused = true)]
async fn an_unacknowledged_direct_report_retries_off_the_queue_under_its_original_id() {
    let log = RoutingLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let fake = Fake::new();
    fake.observation_replies.lock().unwrap().extend([
        Ok(json!({"observation":{"duplicate":false}})), // The hand-over start.
        Ok(json!({})),                                  // Success envelope, no acknowledgement.
        Ok(json!({"observation":{"id":"o2","duplicate":false}})),
        Err(CallFailure::Unreadable), // The first retry of report 1.
        Ok(json!({"observation":{"id":"o1","duplicate":true}})),
    ]);
    let store = scratch_store("routing-delayed-acknowledgement");
    let (sink, heard) = parked_sink();
    let (relay, id) = admitted(&fake, &store, Some(sink)).await;
    relay.report("s", 1, &exhausted());
    relay.report("s", 2, &exhausted());
    until(|| sent_event_ids(&fake).len() == 3).await;
    assert_eq!(sent_event_ids(&fake), [start_id(&fake), id(1), id(2)]);
    assert!(
        stored(&store).iter().any(|(event, _)| event == &id(1)),
        "no early deletion without an acknowledgement"
    );
    holding(&relay, 1).await;
    tokio::time::advance(Duration::from_secs(60)).await;
    until(|| relay.snapshot()["observations"]["parked"] == 2).await;
    assert_eq!(
        sent_event_ids(&fake),
        [start_id(&fake), id(1), id(2), id(1)]
    );
    assert_eq!(stored(&store)[0].0, id(1));

    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::task::yield_now().await;
    assert_eq!(
        sent_event_ids(&fake).len(),
        4,
        "the second retry waits longer"
    );
    tokio::time::advance(Duration::from_secs(60)).await;
    holding(&relay, 0).await;
    assert_eq!(
        sent_event_ids(&fake),
        [start_id(&fake), id(1), id(2), id(1), id(1)]
    );
    until(|| heard.lock().unwrap().last() == Some(&None)).await;
    assert_eq!(stored(&store), vec![]);

    // A daemon timeout still takes the existing short retry and holds FIFO order.
    fake.observation_replies
        .lock()
        .unwrap()
        .push_back(Err(CallFailure::Daemon(json!({"code":"module_timeout"}))));
    relay.report("s", 3, &exhausted());
    relay.report("s", 4, &exhausted());
    holding(&relay, 0).await;
    assert_eq!(&sent_event_ids(&fake)[5..], [id(3), id(3), id(4)]);
    assert_eq!(relay.snapshot()["observations"]["away"], 1);

    *fake.observation_answer.lock().unwrap() = Err(CallFailure::Unreadable);
    relay.report("s", 5, &exhausted());
    until(|| relay.snapshot()["observations"]["parked"] == 3).await;
    tokio::time::advance(Duration::from_secs(24 * 60 * 60)).await;
    holding(&relay, 0).await;
    assert_eq!(stored(&store), vec![]);
    assert_eq!(sent_event_ids(&fake).last(), Some(&id(5)));
    until(|| !log.warnings("account_limit_exhausted").is_empty()).await;
    assert_eq!(
        log.warnings("account_limit_exhausted"),
        vec![(
            "account observation lost after a day without a usable acknowledgement".to_owned(),
            id(5)
        )]
    );
}

#[tokio::test(start_paused = true)]
async fn a_parked_observation_does_not_delay_the_same_runs_next_admission() {
    let fake = Fake::new();
    fake.observation_replies.lock().unwrap().extend([
        Ok(json!({"observation":{"duplicate":false}})),
        Err(CallFailure::Unreadable),
    ]);
    let store = scratch_store("parked-admission-wait");
    let relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    relay.report("s", 1, &exhausted());
    until(|| relay.snapshot()["observations"]["parked"] == 1 && relay.outbox.held() == 1).await;
    assert!(stored(&store).iter().all(|(_, parked)| parked.is_some()));
    let before = tokio::time::Instant::now();
    let choice = relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    assert!(!choice.is_null());
    assert_eq!(
        before.elapsed(),
        Duration::ZERO,
        "selection waited on an observation the sender has parked"
    );
}

/// An outbox past 10,000 rows is logged at warning naming its count, when it grows past
/// that and at a start that finds it so, but not again for every observation. Nothing is
/// dropped to keep it smaller.
#[tokio::test(start_paused = true)]
async fn an_outbox_past_ten_thousand_rows_is_logged_with_its_count() {
    let log = RoutingLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let store = scratch_store("routing-large");
    // The migration first, then 10,000 rows at once, as a long absence of routing leaves.
    drop(outbox::Outbox::open(store.clone(), None).unwrap());
    store
        .with_conn_fenced(|tx| {
            let mut insert = tx.prepare(
                "INSERT INTO harness_runner_routing_outbox(event_id,module,kind,params,stored_at_ms) \
                 VALUES (?1,'router','run_finished','{}',0)",
            )?;
            for row in 0..outbox::WARN_ROWS {
                insert.execute([format!("seed:{row}:run_finished")])?;
            }
            Ok(())
        })
        .unwrap();
    let large = "the routing observation outbox holds more than 10,000 observations";
    let warned = || -> Vec<String> {
        log.at(tracing::Level::WARN)
            .into_iter()
            .filter(|fields| fields["message"] == large)
            .map(|fields| fields["held"].clone())
            .collect()
    };
    let fake = Fake::new();
    fake.observation_pending.store(true, Ordering::Relaxed);
    let relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
    // Exactly 10,000 is not more than 10,000.
    assert_eq!(warned(), Vec::<String>::new());
    // Stand in for a scheduled flusher so the explicit flush below captures the
    // threshold warning on the test's tracing context, not a blocking worker's.
    relay.start_flusher_pending.store(true, Ordering::Relaxed);
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    flush_starts(&relay);
    assert_eq!(warned(), vec!["10001"]);
    relay.report("s", 1, &exhausted());
    assert_eq!(warned(), vec!["10001"]);
    relay.report("s", 2, &exhausted());
    assert_eq!(warned(), vec!["10001"]);
    drop(relay);
    let stalled = Fake::new();
    stalled.observation_pending.store(true, Ordering::Relaxed);
    let restarted = Relay::open(stalled, store, None).unwrap();
    assert_eq!(warned(), vec!["10001", "10003"]);
    assert_eq!(restarted.snapshot()["observations"]["held"], 10_003);
}

/// What storing an observation in the outbox adds to it, and what deleting it once
/// routing has it adds: one insert, and later one delete, each in a short transaction of
/// its own on a file-backed store, timed one by one over 5,000 observations shaped like
/// an `account_limit_exhausted` with its rate-limit headers. Prints the mean, the 50th
/// and 99th percentiles and the largest. A timing sample, not a check: run alone in
/// release mode with --nocapture.
#[test]
#[ignore = "a timing sample: run alone in release mode with --nocapture"]
fn outbox_write_cost_per_observation() {
    const ROWS: usize = 5_000;
    let outbox = outbox::Outbox::open(scratch_store("routing-cost"), None).unwrap();
    let admission = uuid::Uuid::new_v4();
    let params = json!({
        "kind":"account_limit_exhausted","admission_id":admission.to_string(),
        "limit_window":"five_hour","resets_at_ms":1_750_000_000_000u64,"resets_at_source":"header",
        "upstream_origin":"upstream",
        "headers":{
            "anthropic-ratelimit-unified-status":"rejected",
            "anthropic-ratelimit-unified-5h-status":"rejected",
            "anthropic-ratelimit-unified-5h-reset":"1750000000",
            "anthropic-ratelimit-unified-5h-utilization":"1.02",
            "anthropic-ratelimit-unified-7d-status":"allowed",
            "anthropic-ratelimit-unified-7d-reset":"1750400000",
            "anthropic-ratelimit-unified-7d-utilization":"0.41",
            "retry-after":"3600",
        },
    });
    let observations: Vec<Queued> = (0..ROWS)
        .map(|sequence| {
            let event_id = format!("{admission}:{sequence}:account_limit_exhausted");
            let mut params = params.clone();
            params["event_id"] = json!(event_id);
            Queued {
                session: None,
                module: "prefrontal-routing".into(),
                event_id,
                kind: "account_limit_exhausted".into(),
                params,
            }
        })
        .collect();
    let mut stored: Vec<Duration> = observations
        .iter()
        .map(|observation| {
            let started = std::time::Instant::now();
            assert_eq!(
                outbox
                    .push(observation, 0, false, false, admissions::Change::None)
                    .unwrap(),
                outbox::Pushed::Stored
            );
            started.elapsed()
        })
        .collect();
    // Each row as the sending task takes it, the oldest first; only its delete is timed.
    let mut deleted = Vec::with_capacity(ROWS);
    while let outbox::Next::Send(row) = outbox.next().unwrap() {
        let started = std::time::Instant::now();
        outbox.remove(&row).unwrap();
        deleted.push(started.elapsed());
    }
    assert_eq!(deleted.len(), ROWS);
    stored.sort();
    deleted.sort();
    for (write, taken) in [("insert", stored), ("delete", deleted)] {
        let mean = taken.iter().sum::<Duration>() / ROWS as u32;
        println!(
            "routing outbox {write} per observation over {ROWS}: mean {mean:?}, p50 {:?}, p99 {:?}, max {:?}",
            taken[ROWS / 2],
            taken[ROWS * 99 / 100],
            taken[ROWS - 1]
        );
    }
    assert_eq!(outbox.held(), 0);
}

#[tokio::test]
async fn the_plugins_hold_cap_is_forwarded_only_when_it_sent_one() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    relay
        .account_for("s", "r", "anthropic", "opus", Some(120), || 100)
        .await;
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    let calls = fake.calls.lock().unwrap();
    assert_eq!(calls[0].2["hold_wait_max_s"], 120);
    assert!(
        calls[1].2.get("hold_wait_max_s").is_none(),
        "routing keeps its default"
    );
}

#[tokio::test]
async fn warm_hint_is_validated_gated_and_never_logged() {
    let log = RoutingLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    let cases = [
        None,
        Some(json!("")),
        Some(json!("private-too-long-".repeat(20))),
        Some(json!("é".repeat(129))),
        Some(json!({"private":"do-not-log"})),
        Some(json!(7)),
        Some(Value::Null),
        Some(json!("oauth:anthropic:private-valid-hint")),
        Some(json!("v".repeat(256))),
    ];
    for (i, value) in cases.iter().enumerate() {
        let hint = relay
            .warm_hint(warm_credential("warm-validation-session", value.as_ref()))
            .await;
        let result = relay
            .select_with_hint(
                "warm-validation-session",
                "r",
                "anthropic",
                "opus",
                Some(30),
                hint.as_deref(),
                None,
                Some(format!("sample-admission-{i}")),
                || 100,
            )
            .await;
        assert!(matches!(result.admission, Admission::Chosen(_)));
        let params = fake
            .calls
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(_, op, _)| op == "route.account_for")
            .unwrap()
            .2
            .clone();
        let expected = if i >= 7 {
            value.as_ref().cloned()
        } else {
            None
        };
        assert_eq!(params.get("warm_credential").cloned(), expected);
        assert_eq!(params["hold_wait_max_s"], 30);
        assert_eq!(params["provider"], "anthropic");
        assert_eq!(params["model"], "opus");
    }
    let warnings: Vec<_> = log
        .at(tracing::Level::WARN)
        .into_iter()
        .filter(|line| {
            line.get("session_ref").map(String::as_str) == Some("warm-validation-session")
        })
        .collect();
    assert_eq!(warnings.len(), 6, "{warnings:?}");
    for line in warnings {
        assert!(line["message"].contains("warm_credential"));
        assert!(!format!("{line:?}").contains("private"));
        assert!(!format!("{line:?}").contains('é'));
    }
    let info = log.at(tracing::Level::INFO);
    assert!(!format!("{info:?}").contains("private-valid-hint"));
    let answers: Vec<_> = info
        .iter()
        .filter(|line| {
            line["message"] == "account request answered"
                && line.get("session_ref").map(String::as_str) == Some("warm-validation-session")
        })
        .collect();
    assert_eq!(answers.len(), 9);
    assert!(answers
        .iter()
        .all(|line| line.contains_key("warm_hint_present")));
    for names in [None, Some(BTreeSet::new())] {
        *fake.capabilities.lock().unwrap() = names;
        assert_eq!(relay.warm_hint(Some("x")).await, None);
        let result = relay
            .select_with_hint(
                "s",
                "r",
                "anthropic",
                "opus",
                None,
                relay.warm_hint(Some("x")).await.as_deref(),
                None,
                None,
                || 100,
            )
            .await;
        assert!(matches!(result.admission, Admission::Chosen(_)));
        assert!(fake
            .calls
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(_, op, _)| op == "route.account_for")
            .unwrap()
            .2
            .get("warm_credential")
            .is_none());
    }
}

pub(crate) fn warm_vector(name: &str, bytes: &[u8]) {
    let root = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("test-vectors/routing-warm-credential-v1");
    if std::env::var_os("THALAMUS_WRITE_WARM_VECTORS").is_some() {
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join(name), bytes).unwrap();
    } else {
        assert_eq!(std::fs::read(root.join(name)).unwrap(), bytes, "{name}");
    }
}

#[test]
fn warm_samples_have_checksums() {
    use sha2::{Digest, Sha256};
    let root = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("test-vectors/routing-warm-credential-v1");
    let sums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    assert_eq!(sums.lines().count(), 3);
    for line in sums.lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        assert_eq!(
            digest,
            format!(
                "{:x}",
                Sha256::digest(std::fs::read(root.join(name)).unwrap())
            )
        );
    }
}

#[tokio::test]
async fn warm_account_params_are_recorded_from_the_real_serializer() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    for hint in [Some("oauth:anthropic:made-up-cache"), None] {
        let hint = relay.warm_hint(hint).await;
        relay
            .select_with_hint(
                "made-up-session",
                "made-up-run",
                "anthropic",
                "made-up-model",
                Some(30),
                hint.as_deref(),
                None,
                Some("made-up-admission".into()),
                || 100,
            )
            .await;
        let params = fake
            .calls
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(_, op, _)| op == "route.account_for")
            .unwrap()
            .2
            .clone();
        assert_eq!(params.get("warm_credential").is_some(), hint.is_some());
        warm_vector(
            if hint.is_some() {
                "account-with-hint.json"
            } else {
                "account-without-hint.json"
            },
            &serde_json::to_vec(&params).unwrap(),
        );
    }
}

/// A fork attempt's account request carries exactly the head's frozen route, its own
/// conversation key and admission id, the head's account as a request, and no wait for a
/// held account (llm-runner `fork_answer.routing_admission`); its release is the same
/// `run_finished` observation a head run's admission gets. Nothing is kept for the head's
/// session, so a head report or run end never touches it.
#[tokio::test]
async fn a_fork_admission_asks_for_the_heads_account_and_is_released_on_its_own() {
    let fake = Fake::new();
    *fake.capabilities.lock().unwrap() = Some(["account_head_turn".into()].into());
    let relay = Relay::new(fake.clone());
    let requested = Choice {
        account_id: "a".into(),
        credential_id: "c".into(),
        paid_credits: false,
        method: None,
        provider: None,
    };
    let admitted = relay
        .fork_account_for(ForkAccountRequest {
            fork_id: "fork",
            run_id: "fork-run",
            head_session: "head",
            provider: "anthropic",
            model: "opus",
            conversation_key: "fork:k",
            admission_id: "fork:a",
            requested: Some(&requested),
        })
        .await;
    assert_eq!(
        admitted,
        ForkAdmission::Admitted(ForkAdmitted {
            admission_id: "fork:a".into(),
            module: "router".into(),
            account: requested.clone(),
            service_tier: None,
            decision_lease_until_ms: None,
            budget_hold: None,
        })
    );
    {
        let calls = fake.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].1, "route.account_for");
        assert_eq!(
            calls[0].2,
            json!({
                "provider": "anthropic",
                "model": "opus",
                "conversation_key": "fork:k",
                "admission_id": "fork:a",
                "hold_wait_max_s": 0,
                "requested_account": {"account_id": "a", "credential_id": "c"},
            })
        );
    }
    assert!(
        relay.latest_admission("fork:k").is_none(),
        "a fork's admission is never a session's latest"
    );
    relay.fork_release("router", "fork:a", "fork-run");
    assert_eq!(
        fake.observations(1).await,
        vec![json!({
            "kind": "run_finished",
            "admission_id": "fork:a",
            "event_id": "fork:a:end:run_finished",
            "run_id": "fork-run",
        })]
    );
    // Routing's refusal keeps its code, and a tier routing chose comes back as chosen.
    *fake.answer.lock().unwrap() = Err(json!({"code": "account_hold"}));
    assert_eq!(
        relay
            .fork_account_for(ForkAccountRequest {
                fork_id: "fork",
                run_id: "fork-run-b",
                head_session: "head",
                provider: "anthropic",
                model: "opus",
                conversation_key: "fork:k",
                admission_id: "fork:b",
                requested: Some(&requested),
            })
            .await,
        ForkAdmission::Refused(json!({"code": "account_hold"}))
    );
    *fake.answer.lock().unwrap() =
        Ok(json!({"account":{"account_id":"a","credential_id":"c"},"service_tier_chosen":"fast"}));
    let ForkAdmission::Admitted(fast) = relay
        .fork_account_for(ForkAccountRequest {
            fork_id: "fork",
            run_id: "fork-run-c",
            head_session: "head",
            provider: "anthropic",
            model: "opus",
            conversation_key: "fork:k",
            admission_id: "fork:c",
            requested: Some(&requested),
        })
        .await
    else {
        panic!("admitted");
    };
    assert_eq!(fast.service_tier.as_deref(), Some("fast"));
}

#[tokio::test]
async fn fork_admission_keeps_its_budget_hold_and_rejects_a_malformed_hold() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    let request = || ForkAccountRequest {
        fork_id: "fork",
        run_id: "fork-run",
        head_session: "head",
        provider: "anthropic",
        model: "opus",
        conversation_key: "fork:k",
        admission_id: "fork:a",
        requested: None,
    };
    let answer = |hold| {
        Ok(json!({
            "account": {"account_id": "a", "credential_id": "c"},
            "budget_hold": hold,
        }))
    };
    *fake.answer.lock().unwrap() =
        answer(json!({"hold_id": "question-hold", "expires_at_ms": 1234}));
    let ForkAdmission::Admitted(admitted) = relay.fork_account_for(request()).await else {
        panic!("expected a held admission");
    };
    assert_eq!(
        admitted.budget_hold,
        Some(PlacedHold {
            hold_id: "question-hold".into(),
            expires_at_ms: 1234,
            admission_id: "fork:a".into(),
            owner: None,
            first_step: None,
        }),
    );

    *fake.answer.lock().unwrap() = answer(json!({"hold_id": "question-hold"}));
    assert_eq!(
        relay.fork_account_for(request()).await,
        ForkAdmission::Unavailable("malformed"),
    );
}

#[tokio::test]
async fn head_turn_account_params_are_recorded_from_the_real_serializer() {
    use sha2::{Digest, Sha256};
    let fake = Fake::new();
    *fake.capabilities.lock().unwrap() = Some(["account_head_turn".into()].into());
    let relay = Relay::new(fake.clone());
    let root = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("test-vectors/routing-head-turn-v1");
    let rewrite = std::env::var_os("THALAMUS_WRITE_HEAD_TURN_VECTORS").is_some();
    let mut sums = String::new();
    for (name, session, id, head) in [
        (
            "head-admission.json",
            "synthetic-head-session",
            "synthetic-admission",
            true,
        ),
        (
            "head-later-question.json",
            "synthetic-head-session",
            "synthetic-later",
            true,
        ),
        (
            "non-head-admission.json",
            "synthetic-worker-session",
            "synthetic-worker-admission",
            false,
        ),
    ] {
        let selection = relay
            .select_with_hint_until(
                session,
                "synthetic-run",
                "anthropic",
                "synthetic-model",
                None,
                None,
                None,
                None,
                Some(id.into()),
                head,
                None,
                tokio::time::Instant::now() + TIMEOUT,
                || 100,
            )
            .await;
        assert!(matches!(selection.admission, Admission::Chosen(_)));
        let params = fake
            .calls
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(_, method, _)| method == "route.account_for")
            .unwrap()
            .2
            .clone();
        let typed = cortexkit_role_routing::account::AccountForRequest::new(
            "anthropic",
            "synthetic-model",
            session,
            id,
        )
        .with_head_turn(head);
        assert_eq!(params, serde_json::to_value(typed).unwrap());
        let bytes = serde_json::to_vec(&params).unwrap();
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
        if rewrite {
            std::fs::create_dir_all(&root).unwrap();
            std::fs::write(root.join(name), &bytes).unwrap();
        } else {
            assert_eq!(std::fs::read(root.join(name)).unwrap(), bytes, "{name}");
        }
    }
    if rewrite {
        std::fs::write(root.join("SHA256SUMS"), sums).unwrap();
    } else {
        assert_eq!(
            std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
            sums
        );
    }
}

/// Which run endings back the run's account off, and until when, for the run errors both
/// hosts write: Claude Code's from the status on its `result` and the wait its gateway
/// saw, OpenCode 2's from its error type. Only a transient provider failure does, and a
/// rate limit never does here: routing hears of a 429 as `account_limit_exhausted`, or,
/// when it never did, from [`RunEnd::rate_limit_until`].
#[test]
fn only_a_transient_failure_that_is_no_rate_limit_backs_off() {
    let ended = |state: &str, error: Value| RunEnd {
        state: state.into(),
        error: Some(error),
        ended_at_ms: Some(10_000),
    };
    let error = |fields: Value| {
        let mut error = json!({"class": "transient", "message": "m", "provider_code": "x"});
        for (name, value) in fields.as_object().unwrap() {
            error[name] = value.clone();
        }
        error
    };
    for (fields, until) in [
        // Claude Code: an overloaded provider that asked for a wait, a 5xx that didn't,
        // and a request that got no answer after Claude Code's own retries.
        (
            json!({"provider_code": "overloaded", "status": 529, "retry_after_secs": 1.5}),
            Some(11_500),
        ),
        (
            json!({"provider_code": "server_error", "status": 503}),
            Some(15_000),
        ),
        (json!({"provider_code": "connection_failed"}), None),
        (json!({"provider_code": "no_response"}), None),
        // A stream timeout can follow an HTTP answer, so that code alone is not proof.
        (
            json!({"provider_code": "stream_idle_timeout"}),
            Some(15_000),
        ),
        // A rate limit, by status or by OpenCode 2's type without one.
        (
            json!({"provider_code": "rate_limit", "status": 429, "retry_after_secs": 30.0}),
            None,
        ),
        (json!({"provider_code": "provider.rate-limit"}), None),
        // Not transient: a sign-in or a request that fails the same way again.
        (json!({"class": "auth_required", "status": 401}), None),
        (json!({"class": "permanent", "status": 400}), None),
    ] {
        assert_eq!(
            ended("error", error(fields.clone())).backoff_until(),
            until,
            "{fields}"
        );
    }
    // A cancelled run keeps the failure it was cancelled during, but didn't end on it.
    let transient = error(json!({"status": 503}));
    assert_eq!(ended("cancelled", transient.clone()).backoff_until(), None);
    // Without the end's time there is nothing to count the wait from.
    let untimed = RunEnd {
        ended_at_ms: None,
        ..ended("error", transient)
    };
    assert_eq!(untimed.backoff_until(), None);
    assert_eq!(RunEnd::default().backoff_until(), None);
}

#[test]
fn only_the_gateway_connect_failure_tuple_excludes_a_502_from_backoff() {
    let unreachable = "thalamus.claude_code.upstream_unreachable";
    for (code, status, detail, until) in [
        ("provider_error", 502, unreachable, None),
        ("provider_error", 502, "api_error", Some(15_000)),
        ("provider_error", 502, "upstream_unreachable", Some(15_000)),
        ("provider_error", 504, unreachable, Some(15_000)),
        ("other_error", 502, unreachable, Some(15_000)),
    ] {
        let error = json!({"class": "transient", "status": status, "provider_code": code,
            "provider_detail_code": detail, "message": "the provider could not be reached"});
        let end = RunEnd {
            state: "error".into(),
            error: Some(error.clone()),
            ended_at_ms: Some(10_000),
        };
        assert_eq!(end.backoff_until(), until, "{error}");
    }
}

/// Which run endings count as a rate limit the account backs off for when routing never
/// heard of it as `account_limit_exhausted`, and until when: exactly the transient failures
/// [`RunEnd::backoff_until`] leaves out. Without gateway receipt evidence, time them
/// from the error's structured status, type and retry wait.
#[test]
fn a_rate_limit_ending_a_run_is_timed_like_any_transient_failure() {
    let ended = |state: &str, error: Value| RunEnd {
        state: state.into(),
        error: Some(error),
        ended_at_ms: Some(10_000),
    };
    for (error, until) in [
        // Claude Code's 429 with the wait its gateway saw, and OpenCode 2's rate-limit
        // type with no status and no wait.
        (
            json!({"class": "transient", "message": "m", "provider_code": "rate_limit",
                "status": 429, "retry_after_secs": 30.0}),
            Some(40_000),
        ),
        (
            json!({"class": "transient", "message": "m", "provider_code": "provider.rate-limit"}),
            Some(15_000),
        ),
        // Transient failures that are no rate limit, and a 429-sounding message.
        (
            json!({"class": "transient", "message": "m", "provider_code": "overloaded",
                "status": 529}),
            None,
        ),
        (
            json!({"class": "transient", "message": "429 rate limited",
                "provider_code": "provider.transport"}),
            None,
        ),
        // Not transient.
        (
            json!({"class": "permanent", "message": "m", "provider_code": "x", "status": 429}),
            None,
        ),
    ] {
        assert_eq!(
            ended("error", error.clone()).rate_limit_until(None),
            until,
            "{error}"
        );
        if until.is_some() {
            assert_eq!(
                ended("error", error.clone()).backoff_until(),
                None,
                "{error}"
            );
        }
    }
    let limited = json!({"class": "transient", "message": "m", "provider_code": "rate_limit",
        "status": 429});
    assert_eq!(
        ended("cancelled", limited.clone()).rate_limit_until(None),
        None
    );
    let untimed = RunEnd {
        ended_at_ms: None,
        ..ended("error", limited)
    };
    assert_eq!(untimed.rate_limit_until(None), None);
    assert_eq!(RunEnd::default().rate_limit_until(None), None);
}

/// A run ended by routing's own refusal, relayed by the sign-in plugin as the run's error
/// (its capacity wait gave up on `concurrency_full`, or every account was fenced), fences
/// no account: neither as a backoff nor as an unreported rate limit. On 27 Nov 2026 such
/// endings were relayed as `transient_backoff` and fenced the one OpenCode Go key for
/// every runner, which ended the other capped runs the same way.
#[test]
fn a_run_ended_by_a_routing_refusal_fences_no_account() {
    let ended = |error: Value| RunEnd {
        state: "error".into(),
        error: Some(error),
        ended_at_ms: Some(10_000),
    };
    for error in [
        json!({"class": "transient", "message": "m", "provider_code": "concurrency_full",
            "routing_code": "no_route", "resets_at_ms": 20_000}),
        json!({"class": "transient", "message": "m", "provider_code": "account_limit_exhausted",
            "routing_code": "account_pool_exhausted", "retry_after_secs": 4.0}),
    ] {
        assert_eq!(ended(error.clone()).backoff_until(), None, "{error}");
        assert_eq!(ended(error.clone()).rate_limit_until(None), None, "{error}");
    }
    // The same provider failure without a routing code still backs the account off.
    let provider = json!({"class": "transient", "message": "m", "provider_code": "server_error",
        "status": 503, "routing_code": null});
    assert_eq!(ended(provider).backoff_until(), Some(15_000));
}

/// Which run endings count as the provider refusing the run's credential, for the run
/// errors both hosts write: Claude Code's `auth_required` from a 401 or 403 on its
/// `result`, and OpenCode 2's from its `provider.auth` type, with or without a status.
/// Only the error's structured class, status and code decide, never its message.
#[test]
fn only_a_structured_auth_refusal_ending_the_run_refuses_the_credential() {
    let ended = |state: &str, error: Value| RunEnd {
        state: state.into(),
        error: Some(error),
        ended_at_ms: Some(10_000),
    };
    let refused = |error: Value| ended("error", error).credential_refused();
    for error in [
        // Claude Code, from the status on its `result`.
        json!({"class": "auth_required", "message": "m", "provider_code": "authentication_failed",
            "status": 401, "provider_detail_code": "authentication_error"}),
        json!({"class": "auth_required", "message": "m", "provider_code": "authentication_failed",
            "status": 403}),
        // OpenCode 2's auth type, with the provider's status and without one.
        json!({"class": "auth_required", "message": "m", "provider_code": "provider.auth",
            "status": 401}),
        json!({"class": "auth_required", "message": "m", "provider_code": "provider.auth"}),
    ] {
        assert!(refused(error.clone()), "{error}");
    }
    for error in [
        // A rate limit, a transient failure and a request that fails the same way again
        // all leave the credential in use.
        json!({"class": "transient", "message": "m", "provider_code": "rate_limit", "status": 429}),
        json!({"class": "transient", "message": "m", "provider_code": "provider.transport",
            "status": 503}),
        json!({"class": "permanent", "message": "invalid x-api-key", "provider_code": "invalid_request",
            "status": 400}),
        // A 401 the host didn't class as a sign-in failure, and a sign-in failure the
        // provider never answered with a status or auth type: neither is the provider's
        // structured word that it refused the credential.
        json!({"class": "permanent", "message": "m", "provider_code": "provider.unknown",
            "status": 401}),
        json!({"class": "auth_required", "message": "401 invalid api key",
            "provider_code": "missing_credential"}),
        // An error the runner can't read as a run error at all.
        json!({"status": 401}),
    ] {
        assert!(!refused(error.clone()), "{error}");
    }
    // A cancelled run keeps the failure it was cancelled during, but didn't end on it.
    let claude = json!({"class": "auth_required", "message": "m",
        "provider_code": "authentication_failed", "status": 401});
    assert!(!ended("cancelled", claude).credential_refused());
    assert!(!RunEnd::default().credential_refused());
}

#[tokio::test]
async fn typed_gateway_credential_refusal_requires_the_matching_live_gateway_admission() {
    for method in ["oauth", "apikey", "gateway"] {
        let fake = Fake::new();
        *fake.answer.lock().unwrap() =
            Ok(json!({"account":{"account_id":"a","credential_id":"c","method":method}}));
        let relay = Relay::new(fake.clone());
        relay
            .account_for("s", "r", "anthropic", "opus", None, || 100)
            .await;
        let refused = GatewayCredentialRefused {
            request_id: "gateway-attempt".into(),
            account: Choice {
                account_id: "a".into(),
                credential_id: "c".into(),
                paid_credits: false,
                method: Some(method.into()),
                provider: None,
            },
            status: GatewayAuthRefusal::Unauthorized,
            provider_code: Some("authentication_error".into()),
        };
        relay.gateway_credential_refused("missing", 1, &refused);
        let mut other = refused.clone();
        other.account.credential_id = "other".into();
        relay.gateway_credential_refused("s", 2, &other);
        relay.gateway_credential_refused("s", 3, &refused);
        relay.run_finished("s", "r");
        relay.gateway_credential_refused("s", 4, &refused);
        let expected_count = if method == "gateway" { 3 } else { 2 };
        let observations = fake.observations(expected_count).await;
        assert_eq!(
            observations.len(),
            expected_count,
            "{method}: {observations:?}"
        );
        assert_start(&observations[0], &observations[0]["admission_id"], "r");
        let observations = &observations[1..];
        if method == "gateway" {
            let admission = observations[0]["admission_id"].as_str().unwrap();
            let key = request_uuid(["account-report", "gateway-attempt", "3"]);
            assert_eq!(
                observations[0],
                json!({"kind":"credential_refused", "admission_id":admission, "event_id":format!("{admission}:{key}:credential_refused"), "provider_code":"authentication_error"})
            );
        }
        assert_eq!(observations.last().unwrap()["kind"], "run_finished");
    }
}

/// The llm-runner contract's reference mapping from routing's `route.account_for` refusal
/// codes to a run error's `provider_code` (`cortexkit-role-llm-runner`'s CONTRACT.md,
/// §12.1), row by row, and every code the table doesn't name, routing's own
/// `auth_required` among them, final rather than a wait.
#[test]
fn routing_codes_map_to_run_error_codes_as_the_contract_table_says() {
    let rows: [(&[&str], &str); 3] = [
        (
            &[
                "account_pool_exhausted",
                "account_pool_reserve_limited",
                "account_hold",
                "account_quota_unknown",
                "no_eligible_account",
            ],
            "account_limit_exhausted",
        ),
        (
            &[
                "account_selection_unavailable",
                "pin_generation_conflict",
                "store_error",
                "internal_error",
            ],
            "account_selection_refused",
        ),
        (
            &[
                "account_not_authorized",
                "invalid_request",
                "admission_conflict",
                "unknown_decision",
                "unscoped_caller",
                "account_selection_unsupported",
            ],
            "account_selection_final",
        ),
    ];
    for (codes, expected) in rows {
        for code in codes {
            assert_eq!(run_error_code(code), expected, "{code}");
        }
    }
    for unknown in [
        "route_state_unavailable",
        "auth_required",
        "",
        "ACCOUNT_HOLD",
    ] {
        assert_eq!(
            run_error_code(unknown),
            "account_selection_final",
            "{unknown}"
        );
    }
}

/// The run error each account event builds: our own sentence, never another's text; the
/// contract's class for its code; routing's code only for a refusal; a refusal's wait as
/// `retry_after_secs` and never as a reset, since routing's times say when to ask again;
/// a limit's reset as the limit named it, and none it didn't name; and the usage limit a
/// refusal or a limit named, as `limit_window`.
#[test]
fn each_account_event_builds_its_run_error() {
    let error = |event: AccountEvent| serde_json::to_value(event.run_error()).unwrap();
    assert_eq!(
        error(AccountEvent::Refused {
            pool_reset: None,
            code: "account_pool_exhausted".into(),
            provider_code: "account_limit_exhausted",
            retry_after_secs: Some(120.0),
            limit_window: Some("seven_day".into()),
            cause: None,
            origin_causes: Vec::new(),
            withheld: true,
        }),
        json!({"class": "transient",
            "message": "the account's usage limit is reached; continue the work once it resets",
            "provider_code": "account_limit_exhausted", "retry_after_secs": 120.0,
            "routing_code": "account_pool_exhausted", "limit_window": "seven_day"})
    );
    assert_eq!(
        error(AccountEvent::Refused {
            pool_reset: None,
            code: "account_selection_unavailable".into(),
            provider_code: "account_selection_refused",
            retry_after_secs: Some(30.0),
            limit_window: None,
            cause: None,
            origin_causes: Vec::new(),
            withheld: true,
        }),
        json!({"class": "transient",
            "message": "no account could be chosen for the run's model request; continue the work later",
            "provider_code": "account_selection_refused", "retry_after_secs": 30.0,
            "routing_code": "account_selection_unavailable"})
    );
    assert_eq!(
        error(AccountEvent::Refused {
            pool_reset: None,
            code: "route_state_unavailable".into(),
            provider_code: "account_selection_final",
            retry_after_secs: Some(60.0),
            limit_window: None,
            cause: None,
            origin_causes: Vec::new(),
            withheld: true,
        }),
        json!({"class": "permanent",
            "message": "routing refused an account for the run's model request, and waiting will not change that",
            "provider_code": "account_selection_final", "retry_after_secs": 60.0,
            "routing_code": "route_state_unavailable"})
    );
    assert_eq!(
        error(AccountEvent::Unreachable { withheld: true }),
        json!({"class": "transient",
            "message": "no account could be chosen for the run's model request; continue the work later",
            "provider_code": "account_selection_refused"})
    );
    assert_eq!(
        error(AccountEvent::Selection(SelectionWait {
            since_ms: 1_000,
            next_ms: 3_000,
            delay_ms: 2_000,
        })),
        json!({"class": "transient",
            "message": "no account could be chosen for the run's model request; continue the work later",
            "provider_code": "account_selection_refused",
            "routing_code": "account_selection_unavailable"})
    );
    assert_eq!(
        error(AccountEvent::Refused {
            pool_reset: None,
            code: "auth_required".into(),
            provider_code: "auth_required",
            retry_after_secs: None,
            limit_window: None,
            cause: None,
            origin_causes: Vec::new(),
            withheld: true,
        }),
        json!({"class": "auth_required",
            "message": "the account for the run's model request needs a new sign-in; continue the work once the person has signed in",
            "provider_code": "auth_required", "routing_code": "auth_required"})
    );
    assert_eq!(
        error(AccountEvent::Limit {
            pool_reset: None,
            resets_at_ms: Some(9_000),
            status: Some(429),
            limit_window: Some("five_hour"),
        }),
        json!({"class": "transient",
            "message": "the account's usage limit is reached; continue the work once it resets",
            "provider_code": "account_limit_exhausted", "status": 429, "resets_at_ms": 9_000,
            "limit_window": "five_hour"})
    );
    assert_eq!(
        error(AccountEvent::Limit {
            pool_reset: None,
            resets_at_ms: None,
            status: None,
            limit_window: None,
        }),
        json!({"class": "transient",
            "message": "the account's usage limit is reached; continue the work once it resets",
            "provider_code": "account_limit_exhausted"})
    );
}

/// A recheck time wins over both longer and shorter delays. The original timestamp
/// stays available to plugins; a delay alone doesn't manufacture one.
#[test]
fn refusal_timing_reads_each_spelling_into_its_own_member() {
    assert_eq!(
        refusal_timing(&json!({"retry_after_s": 120, "reset_at_ms": 9_000}), 100),
        (Some(9.0), Some(9_000))
    );
    assert_eq!(
        refusal_timing(
            &json!({"retry_after_secs": 1.5, "resets_at_ms": 7_000}),
            100
        ),
        (Some(7.0), Some(7_000))
    );
    assert_eq!(
        refusal_timing(&json!({"retry_after_secs":1.5}), 100),
        (Some(1.5), None)
    );
    // A wait named in milliseconds becomes whole seconds, rounded up.
    assert_eq!(
        refusal_timing(&json!({"retry_after_ms": 1_500, "reset_at_ms": 9_000}), 100),
        (Some(9.0), Some(9_000))
    );
    assert_eq!(
        refusal_timing(&json!({"retry_after_ms":1_500}), 100),
        (Some(2.0), None)
    );
    // A hold naming `until_ms` only: 5_100 - 100 is 5 s; 5_101 rounds up to 6 s.
    assert_eq!(
        refusal_timing(&json!({"until_ms": 5_100}), 100),
        (Some(5.0), None)
    );
    assert_eq!(
        refusal_timing(&json!({"until_ms": 5_101}), 100),
        (Some(6.0), None)
    );
    // A hold time already past means ask again at once, never a negative wait.
    assert_eq!(
        refusal_timing(&json!({"until_ms": 50}), 100),
        (Some(0.0), None)
    );
    // A hold that names routing's time too sets both members; `until_ms` gives the wait.
    assert_eq!(
        refusal_timing(&json!({"until_ms": 5_100, "reset_at_ms": 9_000}), 100),
        (Some(5.0), Some(9_000))
    );
    // Only routing's time: the wait counts to it (8_900 ms rounds up to 9 s).
    assert_eq!(
        refusal_timing(&json!({"reset_at_ms": 9_000}), 100),
        (Some(9.0), Some(9_000))
    );
    assert_eq!(
        refusal_timing(&json!({"until_ms": 5_100, "retry_after_s": 2}), 100),
        (Some(5.0), None)
    );
    assert_eq!(
        refusal_timing(&json!({"retry_after_secs": -1.0, "reset_at_ms": -5}), 100),
        (None, None)
    );
    assert_eq!(refusal_timing(&json!({}), 100), (None, None));
}

#[test]
fn a_fork_uses_the_pool_recheck_or_the_end_of_its_own_hold() {
    let mut error = json!({"code":"account_pool_exhausted", "detail":{"reset_at_ms":120_099, "retry_after_s":180}});
    assert_eq!(hold_seconds(&error, 100), Some(120));
    assert_eq!(error["detail"]["retry_after_s"], 180);
    error["code"] = json!("account_hold");
    error["detail"]["until_ms"] = json!(10_101);
    assert_eq!(hold_seconds(&error, 100), Some(11));
}

#[tokio::test]
async fn pool_and_reserve_rechecks_outrank_the_margin_without_becoming_a_reset() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    for (code, offset, delay, wait) in [
        ("account_pool_exhausted", Some(120_000), 180, 120.0),
        ("account_pool_exhausted", Some(120_001), 181, 121.0),
        ("account_pool_reserve_limited", Some(90_000), 150, 90.0),
        ("account_pool_reserve_limited", None, 150, 150.0),
    ] {
        let mut detail = json!({"retry_after_s":delay});
        if let Some(ms) = offset {
            detail["reset_at_ms"] = json!(100 + ms);
        }
        *fake.answer.lock().unwrap() = Err(json!({"code":code,"detail":detail}));
        let selection = relay
            .select("s", "r", "anthropic", "opus", None, None, None, || 100)
            .await;
        relay.note_selection("s", "r", &selection, true, false);
        let error = relay.account_wait("s", "r").unwrap().run_error();
        assert_eq!(error.retry_after_secs, Some(wait), "{detail}");
        assert_eq!(error.resets_at_ms, None, "{detail}");
    }
}

/// The refusal that a sign-in plugin gets names the limit that is used up, as the run error
/// does. A refusal for another reason names none.
#[tokio::test]
async fn a_plugins_refusal_names_the_limit_that_is_used_up() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    for (code, detail, told) in [
        (
            "account_pool_exhausted",
            json!({"limit_window": "credit"}),
            json!({"code": "account_limit_exhausted", "routing_code": "account_pool_exhausted",
                "limit_window": "credit"}),
        ),
        (
            "account_pool_exhausted",
            json!({}),
            json!({"code": "account_limit_exhausted", "routing_code": "account_pool_exhausted"}),
        ),
        (
            "auth_required",
            json!({"limit_window": "credit"}),
            json!({"code": "account_selection_final", "routing_code": "auth_required"}),
        ),
    ] {
        *fake.answer.lock().unwrap() = Err(json!({"code": code, "detail": detail}));
        let selection = relay
            .select("s", "r", "openai-platform", "m", None, None, None, || 100)
            .await;
        assert_eq!(selection.refusal(true), Some(told), "{code}");
    }
}

/// What the relay keeps of a run's account answers, and when it builds a run's error from
/// one: a refusal or an unreachable router only when the request was withheld; a usage
/// limit always. A later account chosen, a `served` report for the session (even one that
/// matches no admission), a stored answer or the run's release each clears it.
#[tokio::test]
async fn account_events_build_a_run_error_only_when_they_explain_its_end() {
    use std::sync::atomic::Ordering::Relaxed;
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    let ask = |withheld: bool| {
        let relay = relay.clone();
        async move {
            let selection = relay
                .select("s", "r", "anthropic", "opus", None, None, None, || 100)
                .await;
            relay.note_selection("s", "r", &selection, withheld, false);
            selection.admission
        }
    };
    *fake.answer.lock().unwrap() = Err(json!({"code": "account_pool_exhausted",
            "detail": {"reset_at_ms": 9_000, "retry_after_s": 30, "limit_window": "seven_day"}}));
    ask(false).await;
    assert_eq!(
        relay.account_wait("s", "r"),
        None,
        "a refusal the request went out despite"
    );
    ask(true).await;
    assert_eq!(
        relay.account_wait("s", "r"),
        Some(AccountEvent::Refused {
            pool_reset: None,
            code: "account_pool_exhausted".into(),
            provider_code: "account_limit_exhausted",
            retry_after_secs: Some(9.0),
            limit_window: Some("seven_day".into()),
            cause: None,
            origin_causes: Vec::new(),
            withheld: true,
        })
    );
    // A hold names when to ask again, here 5 s after the answer that came at 100; routing's
    // code for it maps like any refusal.
    *fake.answer.lock().unwrap() =
        Err(json!({"code": "account_hold", "detail": {"until_ms": 5_100}}));
    ask(true).await;
    assert_eq!(
        relay.account_wait("s", "r"),
        Some(AccountEvent::Refused {
            pool_reset: None,
            code: "account_hold".into(),
            provider_code: "account_limit_exhausted",
            retry_after_secs: Some(5.0),
            limit_window: None,
            cause: None,
            origin_causes: Vec::new(),
            withheld: true,
        })
    );
    // An account chosen later clears it.
    *fake.answer.lock().unwrap() =
        Ok(json!({"account": {"account_id": "a", "credential_id": "c"}}));
    assert!(matches!(ask(true).await, Admission::Chosen(_)));
    assert_eq!(relay.account_wait("s", "r"), None);
    // Unreachable, withheld or not.
    fake.unreachable.store(true, Relaxed);
    ask(false).await;
    assert_eq!(relay.account_wait("s", "r"), None);
    ask(true).await;
    assert_eq!(
        relay.account_wait("s", "r"),
        Some(AccountEvent::Unreachable { withheld: true })
    );
    fake.unreachable.store(false, Relaxed);
    // A sign-in routing asks for ends a run whose request was withheld for it, asking the
    // person to sign in: no host here can hold the request while they do.
    *fake.answer.lock().unwrap() = Err(json!({"code": "auth_required"}));
    ask(true).await;
    assert_eq!(
        relay.account_wait("s", "r"),
        Some(AccountEvent::Refused {
            pool_reset: None,
            code: "auth_required".into(),
            provider_code: "auth_required",
            retry_after_secs: None,
            limit_window: None,
            cause: None,
            origin_causes: Vec::new(),
            withheld: true,
        })
    );
    // Routing says that it may not see a group of keys: the run error names that, because
    // signing in again wouldn't help. The words come from Model Routing's published samples.
    *fake.answer.lock().unwrap() = Err(json!({"code": "auth_required",
        "detail": {"cause": "keys_withheld", "categories": ["llm-gateway"]}}));
    ask(true).await;
    let error = relay.account_wait("s", "r").unwrap().run_error();
    assert_eq!(error.provider_code, "auth_required");
    assert_eq!(error.cause.as_deref(), Some("keys_withheld"));
    assert!(!error.message.contains("sign"), "{}", error.message);
    // The word means nothing beside another refusal.
    *fake.answer.lock().unwrap() = Err(json!({"code": "account_unservable",
        "detail": {"cause": "keys_withheld"}}));
    ask(true).await;
    let error = relay.account_wait("s", "r").unwrap().run_error();
    assert_eq!(error.cause, None);
    // A `served` report clears the session's runs even when it matches no admission, as
    // when a plugin sent on an account of its own.
    *fake.answer.lock().unwrap() = Err(json!({"code": "account_selection_unavailable"}));
    ask(true).await;
    assert!(relay.account_wait("s", "r").is_some());
    relay.report("s", 1, &json!({"account_id": "own", "outcome": "served"}));
    assert_eq!(relay.account_wait("s", "r"), None);
    // A stored answer clears it.
    ask(true).await;
    relay.answered("s", "r", None);
    assert_eq!(relay.account_wait("s", "r"), None);
    // No router, or no run, leaves the newest event as it was.
    ask(true).await;
    *fake.module.lock().unwrap() = None;
    assert_eq!(ask(true).await, Admission::NoRouter);
    assert!(relay.account_wait("s", "r").is_some());
    // The run's release drops it.
    relay.run_finished("s", "r");
    assert_eq!(relay.account_wait("s", "r"), None);
}

/// A usage limit builds the run's error whether or not a refusal withheld anything: a
/// plugin's `exhausted` report for the run's held admission, with or without a reset time
/// and the status it names, or the gateway's own 429. A limit report the relay drops
/// leaves nothing.
#[tokio::test]
async fn a_usage_limit_builds_the_run_error_with_the_time_it_carried() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    relay
        .select("s", "r", "openai", "gpt", None, None, None, || 100)
        .await;
    relay.report(
        "s",
        1,
        &json!({"account_id": "a", "credential_id": "c", "outcome": "exhausted", "window": "8h"}),
    );
    assert_eq!(relay.account_wait("s", "r"), None, "a dropped report");
    relay.report(
        "s",
        2,
        &json!({"account_id": "a", "credential_id": "c", "outcome": "exhausted", "window": "5h",
            "resets_at": 9_000, "status": 429}),
    );
    assert_eq!(
        relay.account_wait("s", "r"),
        Some(AccountEvent::Limit {
            pool_reset: None,
            resets_at_ms: Some(9_000),
            status: Some(429),
            limit_window: Some("five_hour"),
        })
    );
    relay.report(
        "s",
        3,
        &json!({"account_id": "a", "credential_id": "c", "outcome": "exhausted", "window": "7d"}),
    );
    assert_eq!(
        relay.account_wait("s", "r"),
        Some(AccountEvent::Limit {
            pool_reset: None,
            resets_at_ms: None,
            status: None,
            limit_window: Some("seven_day"),
        })
    );
    // The host sent this request, and heard of the limit, before the runner had stored the
    // step before it. A step that ends later went out after the limit.
    let now = crate::now().0;
    relay.answered("s", "r", Some(now - 60_000));
    assert!(relay.account_wait("s", "r").is_some());
    relay.answered("s", "r", Some(now + 60_000));
    assert!(relay.account_wait("s", "r").is_none());
    relay.rate_limited(
        "s",
        4,
        &RateLimited {
            account: Choice {
                account_id: "a".into(),
                credential_id: "c".into(),
                paid_credits: false,
                method: None,
                provider: None,
            },
            limit_window: Some("credit"),
            pool: None,
            resets_at: Some((7_000, ResetSource::Header)),
            headers: BTreeMap::new(),
        },
    );
    assert_eq!(
        relay.account_wait("s", "r"),
        Some(AccountEvent::Limit {
            pool_reset: None,
            resets_at_ms: Some(7_000),
            status: Some(429),
            limit_window: Some("credit"),
        })
    );
}

/// An observation of a run whose scope can no longer be carried (a provider's child
/// session freed after its run) goes out without the scope, so it never holds the
/// observations stored behind it.
#[tokio::test]
async fn an_observation_whose_run_scope_is_gone_is_sent_unscoped() {
    let store = scratch_store("routing-scope-gone");
    crate::store_schema::migrate_main(&store).unwrap();
    let scope =
        json!({"epoch":1,"owner":{"kind":"reserved","module_id":"magic-context"},"ref":"child"});
    store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO harness_runner_run(session_ref,run_id,seq,record,summary) VALUES ('s','r',1,'{}',?1)",
                [json!({"state":"cancelled","scope":scope}).to_string()],
            )?;
            let row = |event: &str, kind: &str, params: Value| {
                tx.execute(
                    "INSERT INTO harness_runner_routing_outbox(event_id,module,kind,params,stored_at_ms) VALUES (?1,'router',?2,?3,1)",
                    rusqlite::params![event, kind, params.to_string()],
                )
            };
            row("a:end:run_finished", "run_finished",
                json!({"admission_id":"a","event_id":"a:end:run_finished","kind":"run_finished","run_id":"r"}))?;
            row("b:1:attempt", "attempt",
                json!({"admission_id":"b","event_id":"b:1:attempt","kind":"attempt","run_id":"r"}))?;
            row("c:handed:admission_started", "admission_started",
                json!({"admission_id":"c","event_id":"c:handed:admission_started","kind":"admission_started"}))
        })
        .unwrap();
    let fake = Fake::new();
    fake.scoped_unreachable.store(true, Ordering::SeqCst);
    let relay = Relay::open(fake.clone(), store, None).unwrap();
    holding(&relay, 0).await;
    assert_eq!(
        sent_event_ids(&fake),
        [
            "a:end:run_finished",
            "b:1:attempt",
            "c:handed:admission_started"
        ],
        "the scoped rows went out without their scope, and the row behind them followed"
    );
    assert_eq!(
        fake.scoped_calls.lock().unwrap().len(),
        1,
        "only the first row of the gone scope was tried under it"
    );
}
