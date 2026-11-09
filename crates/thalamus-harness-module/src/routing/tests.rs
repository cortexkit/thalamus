use super::*;

pub(crate) struct Fake {
    pub calls: Mutex<Vec<(String, String, Value)>>,
    pub answer: Mutex<Result<Value, Value>>,
    pub module: Mutex<Option<String>>,
    /// Discovery fails as when the daemon can't be reached.
    pub unreachable: std::sync::atomic::AtomicBool,
    account_pending: std::sync::atomic::AtomicBool,
    observation_pending: std::sync::atomic::AtomicBool,
    observation_answer: Mutex<Result<Value, Value>>,
    changed: tokio::sync::Notify,
}
impl Fake {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(vec![]),
            answer: Mutex::new(Ok(
                json!({"account":{"account_id":"a","credential_id":"c"}}),
            )),
            module: Mutex::new(Some("router".into())),
            unreachable: std::sync::atomic::AtomicBool::new(false),
            account_pending: std::sync::atomic::AtomicBool::new(false),
            observation_pending: std::sync::atomic::AtomicBool::new(false),
            observation_answer: Mutex::new(Ok(json!({"observation":{"duplicate":false}}))),
            changed: tokio::sync::Notify::new(),
        })
    }
    pub(crate) async fn observations(&self, count: usize) -> Vec<Value> {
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
#[async_trait]
impl Provider for Fake {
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
    async fn call(&self, module: &str, method: &str, params: Value) -> Result<Value, Value> {
        self.calls
            .lock()
            .unwrap()
            .push((module.into(), method.into(), params));
        self.changed.notify_one();
        if method == "route.account_observe" {
            if self.observation_pending.load(Ordering::Relaxed) {
                return std::future::pending().await;
            }
            self.observation_answer.lock().unwrap().clone()
        } else {
            if self.account_pending.load(Ordering::Relaxed) {
                return std::future::pending().await;
            }
            self.answer.lock().unwrap().clone()
        }
    }
}

#[tokio::test]
async fn account_for_sends_session_and_fresh_admissions_without_a_caller() {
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
    let calls = fake.calls.lock().unwrap();
    for (module, method, params) in calls.iter() {
        assert_eq!(module, "router");
        assert_eq!(method, "route.account_for");
        assert_eq!(params["provider"], "anthropic");
        assert_eq!(params["model"], "opus");
        assert_eq!(params["conversation_key"], "session-ref");
        assert_eq!(params.as_object().unwrap().len(), 4);
        uuid::Uuid::parse_str(params["admission_id"].as_str().unwrap()).unwrap();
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
    let select = || relay.select("s", "r", "anthropic", "opus", None, None, || 100);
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

#[tokio::test(start_paused = true)]
async fn a_router_that_never_answers_is_unavailable() {
    struct Hung;
    #[async_trait]
    impl Provider for Hung {
        async fn discover(&self) -> Result<String, Undiscovered> {
            std::future::pending().await
        }
        async fn call(&self, _: &str, _: &str, _: Value) -> Result<Value, Value> {
            unreachable!()
        }
    }
    let relay = Relay::new(Arc::new(Hung));
    let admission = relay
        .select("s", "r", "anthropic", "opus", None, None, || 100)
        .await
        .admission;
    assert_eq!(admission, Admission::Unavailable("timeout"));
    assert_eq!(admission.choice(), Value::Null);
}

#[tokio::test]
async fn served_maps_both_observations_preserves_headers_and_repeat_event_ids() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    let report = json!({"account_id":"a","credential_id":"c","outcome":"served","headers":{"Anthropic-Ratelimit-Future":"  raw ","X-Unknown":"UNCHANGED"}});
    relay.report("s", 7, &report);
    relay.report("s", 7, &report);
    let observations = fake.observations(4).await;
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
    assert_eq!(observations[0], observations[2]);
    assert_eq!(observations[1], observations[3]);
    let calls = fake.calls.lock().unwrap();
    assert_eq!(observations[0]["admission_id"], calls[0].2["admission_id"]);
}

#[tokio::test]
async fn exhausted_maps_all_windows_and_optional_reset() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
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
    let o = fake.observations(4).await;
    for entry in &o {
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
/// window when one was named, the reset with its own source, and the refusal's headers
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
    };
    let headers: BTreeMap<String, String> = [("retry-after".to_owned(), "30".to_owned())].into();
    relay.rate_limited(
        "s",
        1,
        &RateLimited {
            account: account.clone(),
            limit_window: None,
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
            },
            limit_window: None,
            resets_at: None,
            headers: BTreeMap::new(),
        },
    );
    let o = fake.observations(2).await;
    assert_eq!(
        o[0],
        json!({"kind": "account_limit_exhausted", "admission_id": o[0]["admission_id"],
            "event_id": format!("{}:1:account_limit_exhausted", o[0]["admission_id"].as_str().unwrap()),
            "resets_at_ms": 130_000, "resets_at_source": "retry_after",
            "headers": {"retry-after": "30"}, "upstream_origin": "upstream"})
    );
    assert_eq!(o[1]["limit_window"], "seven_day");
    assert_eq!(o[1]["resets_at_source"], "header");
    assert!(o[1].get("headers").is_none());
    relay.run_finished("s", "r");
    relay.rate_limited(
        "s",
        4,
        &RateLimited {
            account,
            limit_window: None,
            resets_at: None,
            headers,
        },
    );
    let o = fake.observations(3).await;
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
            "reports":{"total":0,"served":0,"exhausted":0,"ignored_no_admission":0,"ignored_account_mismatch":0,"ignored_run_ended":0,"ignored_auth_failed":0},
            "observations":{"total":0,"sent":0,"failed":0,"dropped_queue_full":0},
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

    let exhausted = json!({"account_id":"a","outcome":"exhausted","window":"5h"});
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
    fake.observations(5).await;
    assert_eq!(
        relay.snapshot()["reports"],
        json!({
            "total":10,"served":2,"exhausted":2,"ignored_no_admission":1,"ignored_account_mismatch":2,"ignored_run_ended":1,"ignored_auth_failed":1,
        })
    );
    assert_eq!(
        relay.snapshot()["observations"],
        json!({"total":5,"sent":5,"failed":0,"dropped_queue_full":0})
    );

    *fake.module.lock().unwrap() = Some("router".into());
    *fake.answer.lock().unwrap() = Ok(json!({"account":{"account_id":"a","credential_id":"c"}}));
    relay
        .account_for("s", "r2", "anthropic", "opus", None, || 100)
        .await;
    *fake.observation_answer.lock().unwrap() = Err(json!({"code":"unavailable"}));
    relay.report("s", 11, &exhausted);
    fake.observations(6).await;
    assert_eq!(
        relay.snapshot()["observations"],
        json!({"total":6,"sent":5,"failed":1,"dropped_queue_full":0})
    );

    // One blocked send leaves exactly 128 queue slots; the next observation is dropped.
    fake.observation_pending.store(true, Ordering::Relaxed);
    relay.report("s", 12, &exhausted);
    fake.observations(7).await;
    for sequence in 13..=141 {
        relay.report("s", sequence, &exhausted);
    }
    assert_eq!(
        relay.snapshot()["observations"],
        json!({"total":136,"sent":5,"failed":1,"dropped_queue_full":1})
    );
    fake.observation_pending.store(false, Ordering::Relaxed);
    *fake.observation_answer.lock().unwrap() = Ok(json!({}));
    tokio::time::advance(TIMEOUT).await;
    fake.observations(135).await;
    assert_eq!(
        relay.snapshot(),
        json!({
            "account_for":{"total":12,"chosen":2,"hold":3,"no_router":3,"refused":1,"unavailable":0,"timeout":1,"malformed":2},
            "reports":{"total":141,"served":2,"exhausted":133,"ignored_no_admission":1,"ignored_account_mismatch":2,"ignored_run_ended":1,"ignored_auth_failed":1},
            "observations":{"total":136,"sent":133,"failed":2,"dropped_queue_full":1},
        })
    );
}

/// Every log line the relay writes under its `routing` target, in order: its level and
/// its fields by name.
#[derive(Clone, Default)]
struct RoutingLog(Arc<Mutex<Vec<Line>>>);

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
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(level, _)| *level == tracing::Level::WARN)
            .map(|(_, fields)| {
                assert_eq!(
                    fields.get("kind").map(String::as_str),
                    Some(kind),
                    "{fields:?}"
                );
                (fields["message"].clone(), fields["event_id"].clone())
            })
            .collect()
    }
}

/// The event ids of the observations routing was sent so far, in the order it was sent
/// them.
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

/// A stop sends every observation still queued, each once and in the order they were
/// queued, before its drain returns, and returns as soon as the queue is empty instead
/// of waiting out its bound. The queue then takes nothing more: an observation after
/// the stop is logged by its event id.
#[tokio::test(start_paused = true)]
async fn a_stop_sends_every_queued_observation_in_order_before_it_returns() {
    let log = RoutingLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    let exhausted = json!({"account_id":"a","outcome":"exhausted","window":"5h"});
    for sequence in 1..=100 {
        relay.report("s", sequence, &exhausted);
    }
    relay.run_finished("s", "r");
    // The sending task hasn't run yet, so the stop finds all 101 still queued.
    assert_eq!(sent_event_ids(&fake), Vec::<String>::new());
    let started = tokio::time::Instant::now();
    relay.drain(started + DRAIN_BUDGET).await;
    assert_eq!(started.elapsed(), Duration::ZERO);
    let admission = admission_id(&fake);
    let expected: Vec<String> = (1..=100)
        .map(|sequence| format!("{admission}:{sequence}:account_limit_exhausted"))
        .chain([format!("{admission}:end:run_finished")])
        .collect();
    assert_eq!(sent_event_ids(&fake), expected);
    assert_eq!(
        relay.snapshot()["observations"],
        json!({"total":101,"sent":101,"failed":0,"dropped_queue_full":0})
    );
    assert_eq!(log.warnings("run_finished"), vec![]);

    relay.fork_release("router", "fork-admission", "fork-run");
    assert_eq!(
        log.warnings("run_finished"),
        vec![(
            "account observation queue closed; observation dropped".to_owned(),
            "fork-admission:end:run_finished".to_owned(),
        )]
    );
    assert_eq!(
        relay.snapshot()["observations"],
        json!({"total":102,"sent":101,"failed":1,"dropped_queue_full":0})
    );
    assert_eq!(sent_event_ids(&fake).len(), 101);
}

/// A router that answers nothing holds each send for its whole timeout, so a stop's
/// drain ends at its bound and no later. The sends it started time out or, the last one,
/// are cut short at the bound, and every observation still queued then is logged by
/// event id and kind, in order: none is dropped silently.
#[tokio::test(start_paused = true)]
async fn a_stalled_router_ends_the_drain_at_its_bound_and_logs_what_it_did_not_send() {
    let log = RoutingLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let fake = Fake::new();
    fake.observation_pending.store(true, Ordering::Relaxed);
    let relay = Relay::new(fake.clone());
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    let exhausted = json!({"account_id":"a","outcome":"exhausted","window":"5h"});
    for sequence in 1..=10 {
        relay.report("s", sequence, &exhausted);
    }
    let started = tokio::time::Instant::now();
    relay.drain(started + DRAIN_BUDGET).await;
    assert_eq!(started.elapsed(), DRAIN_BUDGET);
    let admission = admission_id(&fake);
    let id = |sequence: u64| format!("{admission}:{sequence}:account_limit_exhausted");
    // Two sends waited out their two-second timeout; the third was still waiting at five.
    assert_eq!(sent_event_ids(&fake), vec![id(1), id(2), id(3)]);
    let failed = "account observation failed; not retried";
    let in_flight =
        "account observation still unanswered at the stop's drain deadline; routing may not have it";
    let not_sent = "account observation not sent before the stop's drain deadline; dropped";
    let expected: Vec<(String, String)> = [(failed, id(1)), (failed, id(2)), (in_flight, id(3))]
        .into_iter()
        .chain((4..=10).map(|sequence| (not_sent, id(sequence))))
        .map(|(message, event_id)| (message.to_owned(), event_id))
        .collect();
    assert_eq!(log.warnings("account_limit_exhausted"), expected);
    assert_eq!(
        relay.snapshot()["observations"],
        json!({"total":10,"sent":0,"failed":10,"dropped_queue_full":0})
    );
}

/// A stop whose budget is already spent sends nothing more, but still logs every
/// observation it leaves unsent.
#[tokio::test(start_paused = true)]
async fn a_drain_deadline_already_past_sends_nothing_and_logs_every_observation() {
    let log = RoutingLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    let exhausted = json!({"account_id":"a","outcome":"exhausted","window":"5h"});
    for sequence in 1..=3 {
        relay.report("s", sequence, &exhausted);
    }
    let started = tokio::time::Instant::now();
    relay.drain(started).await;
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!(sent_event_ids(&fake), Vec::<String>::new());
    let admission = admission_id(&fake);
    let not_sent = "account observation not sent before the stop's drain deadline; dropped";
    assert_eq!(
        log.warnings("account_limit_exhausted"),
        (1..=3)
            .map(|sequence| (
                not_sent.to_owned(),
                format!("{admission}:{sequence}:account_limit_exhausted")
            ))
            .collect::<Vec<_>>()
    );
}

/// While routing stalls, the queue fills: one observation is in flight and
/// [`QUEUE_CAPACITY`] more wait. Each one past that is dropped and logged by its event
/// id, never silently.
#[tokio::test(start_paused = true)]
async fn a_full_queue_logs_each_dropped_observation_by_event_id() {
    let log = RoutingLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let fake = Fake::new();
    fake.observation_pending.store(true, Ordering::Relaxed);
    let relay = Relay::new(fake.clone());
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    let exhausted = json!({"account_id":"a","outcome":"exhausted","window":"5h"});
    relay.report("s", 1, &exhausted);
    fake.observations(1).await;
    let capacity = QUEUE_CAPACITY as u64;
    for sequence in 2..=capacity + 3 {
        relay.report("s", sequence, &exhausted);
    }
    let admission = admission_id(&fake);
    assert_eq!(
        log.warnings("account_limit_exhausted"),
        [capacity + 2, capacity + 3]
            .map(|sequence| (
                "account observation queue full; observation dropped".to_owned(),
                format!("{admission}:{sequence}:account_limit_exhausted")
            ))
            .to_vec()
    );
    assert_eq!(relay.snapshot()["observations"]["dropped_queue_full"], 2);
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

/// A fork attempt's account request carries exactly the head's frozen route, its own
/// conversation key and admission id, the head's account as a request, and no wait for a
/// held account (llm-runner `fork_answer.routing_admission`); its release is the same
/// `run_finished` observation a head run's admission gets. Nothing is kept for the head's
/// session, so a head report or run end never touches it.
#[tokio::test]
async fn a_fork_admission_asks_for_the_heads_account_and_is_released_on_its_own() {
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    let requested = Choice {
        account_id: "a".into(),
        credential_id: "c".into(),
    };
    let admitted = relay
        .fork_account_for(ForkAccountRequest {
            provider: "anthropic",
            model: "opus",
            conversation_key: "fork:k",
            admission_id: "fork:a",
            requested: &requested,
        })
        .await;
    assert_eq!(
        admitted,
        ForkAdmission::Admitted(ForkAdmitted {
            admission_id: "fork:a".into(),
            module: "router".into(),
            account: requested.clone(),
            service_tier: None,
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
                provider: "anthropic",
                model: "opus",
                conversation_key: "fork:k",
                admission_id: "fork:b",
                requested: &requested,
            })
            .await,
        ForkAdmission::Refused("account_hold".into())
    );
    *fake.answer.lock().unwrap() =
        Ok(json!({"account":{"account_id":"a","credential_id":"c"},"service_tier_chosen":"fast"}));
    let ForkAdmission::Admitted(fast) = relay
        .fork_account_for(ForkAccountRequest {
            provider: "anthropic",
            model: "opus",
            conversation_key: "fork:k",
            admission_id: "fork:c",
            requested: &requested,
        })
        .await
    else {
        panic!("admitted");
    };
    assert_eq!(fast.service_tier.as_deref(), Some("fast"));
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
        (json!({"provider_code": "connection_failed"}), Some(15_000)),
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

/// Which run endings count as a rate limit the account backs off for when routing never
/// heard of it as `account_limit_exhausted`, and until when: exactly the transient failures
/// [`RunEnd::backoff_until`] leaves out, timed the same way, from the error's structured
/// status, type and retry wait alone.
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
            ended("error", error.clone()).rate_limit_until(),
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
    assert_eq!(ended("cancelled", limited.clone()).rate_limit_until(), None);
    let untimed = RunEnd {
        ended_at_ms: None,
        ..ended("error", limited)
    };
    assert_eq!(untimed.rate_limit_until(), None);
    assert_eq!(RunEnd::default().rate_limit_until(), None);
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
