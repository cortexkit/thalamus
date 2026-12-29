//! Session cache policy (`cache_policy`) on OpenCode 2 sessions, run on the stand-in
//! host: which requests are refused and naming what, how a request is frozen per run,
//! what a model request's answer lists, and what the auth plugin's reports move.
use super::super::compaction::rig::{surface, Rig, Shape};
use super::super::tests::{fixture, owner, send, worker_plan, Fixture};
use super::*;

/// The provider the fixture's sends name, listed as one whose auth plugin reads the
/// request.
const LISTED: &str = "anthropic";

/// A fixture whose OpenCode 2 sessions take a cache policy, as a configuration listing
/// `anthropic` declares.
fn declared() -> Fixture {
    let f = fixture();
    f.runner
        .declare_cache_policy(crate::runner::host::OPENCODE2, &[LISTED.to_owned()]);
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "You are a worker.".into());
    f
}

fn session_ref() -> String {
    owner().session_ref().unwrap()
}

/// A creating send carrying the worker plan with `cache` as its `plan.cache`.
fn plan_send(id: &str, cache: Value) -> Value {
    let mut params = send("hello", id);
    params["plan"] = worker_plan();
    params["plan"]["cache"] = cache;
    params
}

/// A planless creating send carrying `cache`.
fn cache_send(id: &str, cache: Value) -> Value {
    let mut params = send("hello", id);
    params["cache"] = cache;
    params
}

/// The field an `invalid_params` refusal names.
fn refused_field(refusal: Refusal) -> String {
    assert_eq!(refusal.code, errors::INVALID_PARAMS, "{refusal:?}");
    refusal.detail.unwrap()["field"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// What a model request to `provider` lists as its `cache`.
fn answered(f: &Fixture, provider: &str) -> Value {
    let mut answer = json!({});
    f.runner
        .answer_cache(
            &session_ref(),
            crate::runner::host::OPENCODE2,
            Some(provider),
            &mut answer,
        )
        .unwrap();
    answer["cache"].clone()
}

fn run(f: &Fixture, run_id: &Value) -> RunRecord {
    f.runner
        .store
        .read(&session_ref(), |tx| tx.run(run_id.as_str().unwrap()))
        .unwrap()
        .unwrap()
}

/// The auth plugin's report, as the routing accessor forwards it.
async fn report(f: &Fixture, report: Value) {
    let answer = f
        .runner
        .route_account(
            &session_ref(),
            &json!({"op": "report", "sequence": 1, "report": report}),
        )
        .await;
    assert_eq!(answer, Value::Null);
}

/// A runner whose configuration lists no provider declares nothing: it refuses `cache`
/// in either place by name, as it did before the group existed, describes no
/// `cache_policy`, and lists no request in a model request's answer.
#[tokio::test]
async fn a_runner_listing_no_provider_refuses_cache_by_name() {
    let f = fixture();
    let policy = json!({"ttl": "long"});
    let refusal = f
        .call(
            &owner(),
            "session.send",
            plan_send("planned", policy.clone()),
        )
        .await
        .unwrap_err();
    assert_eq!(refused_field(refusal), "plan.cache");
    let refusal = f
        .call(&owner(), "session.send", cache_send("planless", policy))
        .await
        .unwrap_err();
    assert_eq!(refused_field(refusal), "cache");
    // Even one that isn't a cache request at all: the contract's decode of a send takes
    // `cache` typed, and refuses a malformed one as the whole send.
    let refusal = f
        .call(
            &owner(),
            "session.send",
            cache_send("malformed", json!(true)),
        )
        .await
        .unwrap_err();
    assert_eq!(refused_field(refusal), "cache");
    let describe = f.call(&owner(), "role.describe", json!({})).await.unwrap();
    assert!(
        !describe["capabilities"]
            .as_array()
            .unwrap()
            .contains(&json!("cache_policy")),
        "{describe}"
    );
    f.call(&owner(), "session.send", send("hello", "plain"))
        .await
        .unwrap();
    assert_eq!(answered(&f, LISTED), Value::Null);
}

/// Every malformed request is refused `invalid_params` naming the contract's field,
/// before anything is written: a planless creating send names `cache.*`, a plan
/// `plan.cache.*`. A zone this build's IANA database doesn't hold is refused too.
#[tokio::test]
async fn each_malformed_request_is_refused_naming_its_field_before_anything_is_written() {
    let hours = |from: &str, to: &str, tz: &str| json!({"from": from, "to": to, "tz": tz});
    let cases = [
        (json!({"ttl": "none", "keep_warm": "always"}), "keep_warm"),
        (json!({"ttl": "none", "keep_warm": "auto"}), "keep_warm"),
        (json!({"keep_warm": "hours"}), "hours"),
        (
            json!({"keep_warm": "always", "hours": hours("22:00", "06:00", "Etc/UTC")}),
            "hours",
        ),
        (
            json!({"keep_warm": "hours", "hours": hours("24:00", "06:00", "Etc/UTC")}),
            "hours.from",
        ),
        (
            json!({"keep_warm": "hours", "hours": hours("9:00", "17:00", "Etc/UTC")}),
            "hours.from",
        ),
        (
            json!({"keep_warm": "hours", "hours": hours("09:00", "17:60", "Etc/UTC")}),
            "hours.to",
        ),
        (
            json!({"keep_warm": "hours", "hours": hours("09:00", "09:00", "Etc/UTC")}),
            "hours.to",
        ),
        (
            json!({"keep_warm": "hours", "hours": hours("09:00", "17:00", "Mars/Olympus_Mons")}),
            "hours.tz",
        ),
    ];
    for (policy, field) in cases {
        let f = declared();
        let refusal = f
            .call(
                &owner(),
                "session.send",
                cache_send("planless", policy.clone()),
            )
            .await
            .unwrap_err();
        assert_eq!(refused_field(refusal), format!("cache.{field}"), "{policy}");
        let refusal = f
            .call(
                &owner(),
                "session.send",
                plan_send("planned", policy.clone()),
            )
            .await
            .unwrap_err();
        assert_eq!(
            refused_field(refusal),
            format!("plan.cache.{field}"),
            "{policy}"
        );
        assert!(
            f.runner.session(&session_ref()).unwrap().is_none(),
            "a refused send wrote the session: {policy}"
        );
    }
    // A value that isn't a cache request at all names the member itself.
    let f = declared();
    for (params, field) in [
        (cache_send("planless", json!("long")), "cache"),
        (
            plan_send("planned", json!({"ttl": "forever"})),
            "plan.cache",
        ),
    ] {
        let refusal = f.call(&owner(), "session.send", params).await.unwrap_err();
        assert_eq!(refused_field(refusal), field);
    }
    // A window may cross midnight, in any zone the database holds.
    for tz in [
        "Etc/UTC",
        "Europe/Istanbul",
        "America/Argentina/Buenos_Aires",
    ] {
        let f = declared();
        let policy = json!({"keep_warm": "hours", "hours": hours("22:00", "06:00", tz)});
        f.call(&owner(), "session.send", cache_send("planless", policy))
            .await
            .unwrap_or_else(|refusal| panic!("{tz} refused: {refusal:?}"));
    }
}

/// With a plan, the only place for a request is `plan.cache`: a send carrying both is
/// refused naming `cache`. A planless session's request is fixed by its creating send,
/// so a later send carrying one is refused naming `cache` even when it repeats the same
/// value, and writes nothing. The creating send itself, sent again, is answered as before.
#[tokio::test]
async fn a_cache_beside_a_plan_or_on_a_later_send_is_refused_naming_cache() {
    let f = declared();
    let policy = json!({"ttl": "long", "keep_warm": "auto"});
    let mut both = plan_send("both", policy.clone());
    both["cache"] = policy.clone();
    let refusal = f.call(&owner(), "session.send", both).await.unwrap_err();
    assert_eq!(refused_field(refusal), "cache");
    assert!(f.runner.session(&session_ref()).unwrap().is_none());

    let creating = cache_send("first", policy.clone());
    let accepted = f
        .call(&owner(), "session.send", creating.clone())
        .await
        .unwrap();
    let sends = || {
        f.runner
            .store
            .read(&session_ref(), |tx| tx.sends::<SendRecord>())
            .unwrap()
            .len()
    };
    let before = sends();
    let mut later = send("again", "second");
    later["cache"] = policy;
    let refusal = f.call(&owner(), "session.send", later).await.unwrap_err();
    assert_eq!(refused_field(refusal), "cache");
    assert_eq!(sends(), before, "a refused later send was written");
    let repeated = f.call(&owner(), "session.send", creating).await.unwrap();
    assert_eq!(repeated["run_id"], accepted["run_id"], "{repeated}");
}

/// A planless session's request, from its creating send, is what its run renders under,
/// listed in each model request's answer with `keep_warm` stated, and kept on the run.
#[tokio::test]
async fn a_planless_sessions_request_comes_from_its_creating_send() {
    let f = declared();
    let policy = json!({"ttl": "long", "keep_warm": "hours",
        "hours": {"from": "22:00", "to": "06:00", "tz": "Europe/Istanbul"}});
    let accepted = f
        .call(
            &owner(),
            "session.send",
            cache_send("first", policy.clone()),
        )
        .await
        .unwrap();
    f.observe(&session_ref()).await;
    assert_eq!(answered(&f, LISTED), policy);
    assert_eq!(
        serde_json::to_value(run(&f, &accepted["run_id"]).cache).unwrap(),
        policy
    );
    let describe = f.call(&owner(), "role.describe", json!({})).await.unwrap();
    assert!(
        describe["capabilities"]
            .as_array()
            .unwrap()
            .contains(&json!("cache_policy")),
        "{describe}"
    );
}

/// When nothing carries a request, the answer is `null`, so the auth plugin keeps its own
/// settings: a session core created before it sent requests keeps the warming it had. A
/// request leaving `keep_warm` out is answered with it stated as `off`, the contract's
/// reading of an omitted mode. A request to a provider the configuration doesn't list
/// answers `null` too.
#[tokio::test]
async fn without_a_request_a_run_answers_null() {
    let f = declared();
    let accepted = f
        .call(&owner(), "session.send", send("hello", "plain"))
        .await
        .unwrap();
    f.observe(&session_ref()).await;
    assert_eq!(run(&f, &accepted["run_id"]).cache, None);
    assert_eq!(answered(&f, LISTED), Value::Null);
    assert_eq!(answered(&f, "openai"), Value::Null);

    let f = declared();
    f.call(
        &owner(),
        "session.send",
        plan_send("planned", json!({"ttl": "long"})),
    )
    .await
    .unwrap();
    f.observe(&session_ref()).await;
    assert_eq!(
        answered(&f, LISTED),
        json!({"ttl": "long", "keep_warm": "off"})
    );
}

/// A plan's request is frozen per run: a refresh accepted while a run is in progress
/// changes nothing that run's requests list, and the next run to start takes it, even
/// one whose send was accepted before the refresh and waited behind the running turn.
#[tokio::test]
async fn a_refresh_reaches_the_next_run_and_never_the_one_in_progress() {
    let f = declared();
    let reference = session_ref();
    let first = json!({"ttl": "long", "keep_warm": "always"});
    let second = json!({"ttl": "short", "keep_warm": "auto"});
    let started = f
        .call(&owner(), "session.send", plan_send("first", first.clone()))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    assert_eq!(run(&f, &started["run_id"]).state, "active");
    assert_eq!(answered(&f, LISTED), first);
    // The next turn's send waits behind the running one.
    let queued = f
        .call(&owner(), "session.send", send("next", "queued"))
        .await
        .unwrap();
    assert_eq!(queued["state"], "pending", "{queued}");
    assert!(queued["submission_id"].is_string(), "{queued}");
    assert!(queued.get("run_id").is_none(), "{queued}");
    let mut plan = worker_plan();
    plan["cache"] = second.clone();
    let refreshed = f
        .call(
            &owner(),
            "session.refresh",
            json!({"plan": plan, "policy": "immediately", "generation": 1}),
        )
        .await
        .unwrap();
    assert!(refreshed.get("code").is_none(), "{refreshed}");
    // The running turn keeps what it started with.
    assert_eq!(answered(&f, LISTED), first);
    assert_eq!(
        serde_json::to_value(run(&f, &started["run_id"]).cache).unwrap(),
        first
    );
    // Its end starts the queued turn, under the refreshed request.
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    f.observe(&reference).await;
    let status = f
        .call(
            &owner(),
            "session.send_status",
            json!({"send_id": "queued"}),
        )
        .await
        .unwrap();
    assert!(status["run_id"].is_string(), "{status}");
    let next = run(&f, &status["run_id"]);
    assert_eq!(next.state, "active", "{next:?}");
    assert_eq!(serde_json::to_value(next.cache).unwrap(), second);
    assert_eq!(answered(&f, LISTED), second);
    // A refresh to a plan without one leaves the next run to the plugin's own settings.
    let refreshed = f
        .call(
            &owner(),
            "session.refresh",
            json!({"plan": worker_plan(), "policy": "immediately", "generation": 2}),
        )
        .await
        .unwrap();
    assert!(refreshed.get("code").is_none(), "{refreshed}");
    assert_eq!(answered(&f, LISTED), second);
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    let third = f
        .call(&owner(), "session.send", send("later", "third"))
        .await
        .unwrap();
    f.observe(&reference).await;
    assert_eq!(run(&f, &third["run_id"]).cache, None);
    assert_eq!(answered(&f, LISTED), Value::Null);
}

/// A refresh's `plan.cache` is checked like an admission's, before it is accepted.
#[tokio::test]
async fn a_refresh_with_a_malformed_request_is_refused_naming_its_field() {
    let f = declared();
    let policy = json!({"ttl": "long"});
    f.call(&owner(), "session.send", plan_send("first", policy.clone()))
        .await
        .unwrap();
    let mut plan = worker_plan();
    plan["cache"] = json!({"keep_warm": "hours",
        "hours": {"from": "08:00", "to": "18:00", "tz": "Nowhere/Atlantis"}});
    let refusal = f
        .call(
            &owner(),
            "session.refresh",
            json!({"plan": plan, "policy": "immediately", "generation": 1}),
        )
        .await
        .unwrap_err();
    assert_eq!(refused_field(refusal), "plan.cache.hours.tz");
    let session = f.runner.session(&session_ref()).unwrap().unwrap();
    assert_eq!(
        of_frozen(&session.frozen).map(|cache| serde_json::to_value(cache).unwrap()),
        Some(policy)
    );
}

/// The auth plugin's touches set the session's expiry clock from the newest one: an
/// older touch arriving late changes nothing, and an implicit lifetime leaves the expiry
/// unknown. A warm touch moves only the clock: the session's spend and steps, and its
/// record, stay exactly as they were. A stop is recorded with its reason as given.
#[tokio::test]
async fn touches_move_only_the_clock_and_stops_are_recorded() {
    let f = declared();
    let reference = session_ref();
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    f.observe(&reference).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    assert_eq!(
        f.runner.cache_facts(&reference),
        None,
        "unknown before a touch"
    );

    let head = || async { f.call(&owner(), "session.head", json!({})).await.unwrap() };
    let live_runs = || {
        f.runner
            .store
            .read(&reference, |tx| tx.live_runs::<RunRecord>())
            .unwrap()
            .len()
    };
    let spend = head().await["usage"].clone();
    let record = serde_json::to_value(
        f.runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .frozen
            .clone(),
    )
    .unwrap();
    let last_activity = f.runner.session(&reference).unwrap().unwrap().last_activity;
    let live = live_runs();

    report(
        &f,
        json!({"kind": "cache_touch", "at": 5_000, "ttl_ms": 3_600_000, "source": "response"}),
    )
    .await;
    assert_eq!(
        f.runner.cache_facts(&reference).unwrap().expires_at(),
        Some(3_605_000)
    );
    // A touch older than the newest, delivered late, is ignored.
    report(
        &f,
        json!({"kind": "cache_touch", "at": 4_000, "ttl_ms": 300_000, "source": "response"}),
    )
    .await;
    assert_eq!(
        f.runner.cache_facts(&reference).unwrap().expires_at(),
        Some(3_605_000)
    );
    // A warm moves the clock, and nothing else.
    report(
        &f,
        json!({"kind": "cache_touch", "at": 3_570_000, "ttl_ms": 3_600_000, "source": "warm"}),
    )
    .await;
    let facts = f.runner.cache_facts(&reference).unwrap();
    assert_eq!(facts.expires_at(), Some(7_170_000));
    assert_eq!(facts.touch.unwrap().source, Source::Warm);
    assert_eq!(head().await["usage"], spend, "a warm counted as spend");
    assert_eq!(live_runs(), live);
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(session.frozen.clone()).unwrap(),
        record
    );
    assert_eq!(
        session.last_activity, last_activity,
        "a warm counted as activity"
    );

    // Malformed touches are dropped, and leave routing out of it.
    for malformed in [
        json!({"kind": "cache_touch", "at": 8_000.5, "ttl_ms": 1_000, "source": "warm"}),
        json!({"kind": "cache_touch", "at": 8_000, "ttl_ms": "forever", "source": "warm"}),
        json!({"kind": "cache_touch", "at": 8_000, "ttl_ms": 1_000, "source": "idle"}),
    ] {
        report(&f, malformed).await;
    }
    assert_eq!(
        f.runner.cache_facts(&reference).unwrap().expires_at(),
        Some(7_170_000)
    );
    // An implicit lifetime has no provable expiry.
    report(
        &f,
        json!({"kind": "cache_touch", "at": 8_000_000, "ttl_ms": "implicit", "source": "response"}),
    )
    .await;
    let facts = f.runner.cache_facts(&reference).unwrap();
    assert_eq!(facts.touch.as_ref().unwrap().lifetime, Lifetime::Implicit);
    assert_eq!(facts.expires_at(), None);

    report(
        &f,
        json!({"kind": "cache_warm_stopped", "at": 9_000_000, "reason": "count-cap"}),
    )
    .await;
    report(
        &f,
        json!({"kind": "cache_warm_stopped", "at": 8_500_000, "reason": "cost-cap"}),
    )
    .await;
    assert_eq!(
        f.runner.cache_facts(&reference).unwrap().stopped,
        Some(Stop {
            at: 9_000_000,
            reason: "count-cap".into()
        })
    );
    // A reason this runner doesn't know is kept as given.
    report(
        &f,
        json!({"kind": "cache_warm_stopped", "at": 9_500_000, "reason": "budget-exhausted"}),
    )
    .await;
    assert_eq!(
        f.runner
            .cache_facts(&reference)
            .unwrap()
            .stopped
            .unwrap()
            .reason,
        "budget-exhausted"
    );
    // A module start knows no clock until the next touch.
    let mut f = f;
    f.restart();
    assert_eq!(f.runner.cache_facts(&reference), None);
}

/// A compaction session on OpenCode 2 whose model's provider is `anthropic`, with
/// `listed` as the providers the configuration lists, recording what its compaction
/// provider is asked.
async fn compaction_rig(listed: &[&str]) -> Rig {
    let rig = Rig::new(Shape::Opencode2, Shape::Opencode2.turns(0, 2, 2, 1_000)).await;
    rig.runner.declare_cache_policy(
        crate::runner::host::OPENCODE2,
        &listed.iter().map(|p| (*p).to_owned()).collect::<Vec<_>>(),
    );
    rig.mc
        .unrecorded
        .store(false, std::sync::atomic::Ordering::Relaxed);
    rig
}

/// A cache touch for the rig's session, as the routing accessor forwards it.
async fn touch(rig: &Rig, at: u64, ttl_ms: Value, source: &str) {
    let answer = rig
        .runner
        .route_account(
            &rig.key,
            &json!({"op": "report", "sequence": 1, "report":
                {"kind": "cache_touch", "at": at, "ttl_ms": ttl_ms, "source": source}}),
        )
        .await;
    assert_eq!(answer, Value::Null);
}

/// The causes of each ride the compaction provider was asked for so far.
fn rides(rig: &Rig) -> Vec<Value> {
    rig.mc
        .calls_to("compaction.ride")
        .into_iter()
        .map(|call| call["params"]["causes"].clone())
        .collect()
}

/// For a provider whose auth plugin reports its cache touches, Setup lists
/// `cache_expired`, and a step rides with it exactly when the runner's clock proves the
/// cache expired: the newest touch since this module started states a lifetime that has
/// passed. No touch yet, an implicit lifetime, a lifetime still running, or a warm that
/// renewed it proves nothing, and the step goes out without a ride.
#[tokio::test]
async fn a_step_rides_cache_expired_only_when_the_clock_proves_it() {
    let mut rig = compaction_rig(&[LISTED]).await;
    let now = rig.runner.now();
    let (system, tools) = surface();
    rig.step(&system, &tools).await;
    let setups = rig.mc.calls_to("compaction.setup");
    assert_eq!(setups.len(), 1, "{setups:?}");
    super::super::service_tier::capture("compaction.setup-opencode2", &setups[0]);
    assert_eq!(
        setups[0]["params"]["detects"],
        json!([
            "cache_expired",
            "model_change",
            "effort_change",
            "tier_change",
            "surface_change",
            "over_limit"
        ])
    );
    // No touch since this module started: the clock is unknown.
    rig.step(&system, &tools).await;
    assert_eq!(rides(&rig), Vec::<Value>::new());
    // An implicit cache is never proven expired, however old its touch.
    touch(&rig, 100, json!("implicit"), "response").await;
    rig.step(&system, &tools).await;
    assert_eq!(rides(&rig), Vec::<Value>::new());
    // A lifetime still running.
    touch(&rig, 200, json!(now), "response").await;
    rig.step(&system, &tools).await;
    assert_eq!(rides(&rig), Vec::<Value>::new());
    // The newest touch's lifetime has passed.
    touch(&rig, 300, json!(1_000), "response").await;
    assert!(now > 1_300);
    rig.step(&system, &tools).await;
    assert_eq!(rides(&rig), vec![json!(["cache_expired"])]);
    // A warm renews it: the next step goes out without a ride.
    touch(&rig, 400, json!(now), "warm").await;
    rig.step(&system, &tools).await;
    assert_eq!(rides(&rig).len(), 1);
}

/// A provider the configuration doesn't list gives the runner no clock it can trust: its
/// Setup leaves `cache_expired` out, and a touch whose lifetime has passed rides nothing.
#[tokio::test]
async fn an_unlisted_providers_session_never_detects_cache_expiry() {
    for listed in [&[][..], &["openai"][..]] {
        let mut rig = compaction_rig(listed).await;
        let (system, tools) = surface();
        rig.step(&system, &tools).await;
        let setups = rig.mc.calls_to("compaction.setup");
        assert_eq!(
            setups[0]["params"]["detects"],
            json!([
                "model_change",
                "effort_change",
                "tier_change",
                "surface_change",
                "over_limit"
            ]),
            "{listed:?}"
        );
        touch(&rig, 300, json!(1_000), "response").await;
        rig.step(&system, &tools).await;
        assert_eq!(rides(&rig), Vec::<Value>::new(), "{listed:?}");
    }
}

/// A prompt cache belongs to one model, so a touch dates only the cache of the model that
/// served the session when it arrived. After the serving model changes, the clock proves
/// nothing until a touch on the model now serving (compaction contract RD3).
#[tokio::test]
async fn a_touch_on_another_model_proves_no_expiry() {
    let f = declared();
    let reference = session_ref();
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    f.observe(&reference).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    let now = f.runner.now();
    report(
        &f,
        json!({"kind": "cache_touch", "at": 300, "ttl_ms": 1_000, "source": "response"}),
    )
    .await;
    assert!(
        f.runner.cache_expired(&reference, now),
        "the touch's lifetime passed"
    );
    // Another model now serves the session.
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    session.head_selection.current = Some(crate::runner::head_selection::Choice {
        provider: "anthropic".into(),
        model: "another-model".into(),
        variant: None,
        service_tier: Default::default(),
        at_ms: now,
    });
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, now))
        .unwrap();
    assert!(
        !f.runner.cache_expired(&reference, now),
        "a touch on the earlier model dated the new model's cache"
    );
    // A touch on the model now serving dates its cache again.
    report(
        &f,
        json!({"kind": "cache_touch", "at": 400, "ttl_ms": 1_000, "source": "response"}),
    )
    .await;
    assert!(f.runner.cache_expired(&reference, now));
}

#[tokio::test]
async fn a_markerless_response_does_not_replace_a_cache_touch() {
    let f = declared();
    let reference = session_ref();
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    f.observe(&reference).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    session.head_selection.current = Some(crate::runner::head_selection::Choice {
        provider: LISTED.into(),
        model: "claude-opus-5-5".into(),
        variant: None,
        service_tier: Default::default(),
        at_ms: f.runner.now(),
    });
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();

    report(
        &f,
        json!({"kind": "cache_touch", "at": 1_000, "ttl_ms": 3_600_000, "source": "response"}),
    )
    .await;
    report(
        &f,
        json!({"kind": "cache_touch", "at": 2_000, "ttl_ms": 0, "source": "response"}),
    )
    .await;
    assert!(
        !f.runner.cache_expired(&reference, 2_001),
        "the markerless response cannot expire the earlier cached prefix"
    );
    assert!(f.runner.cache_expired(&reference, 3_601_001));
}

/// A session that expires drops its cache facts, so the map holds only sessions that may
/// still run; another session's facts stay.
#[tokio::test]
async fn an_expired_session_drops_its_cache_facts() {
    let f = declared();
    let reference = session_ref();
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    f.observe(&reference).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    report(
        &f,
        json!({"kind": "cache_touch", "at": 5_000, "ttl_ms": 3_600_000, "source": "response"}),
    )
    .await;
    report(
        &f,
        json!({"kind": "cache_warm_stopped", "at": 6_000, "reason": "count-cap"}),
    )
    .await;
    let other = "another-session";
    assert!(f.runner.take_cache_report(
        other,
        &json!({"kind": "cache_touch", "at": 5_000, "ttl_ms": 1_000, "source": "warm"})
    ));
    assert!(f.runner.cache_facts(&reference).is_some());
    let session = f.runner.session(&reference).unwrap().unwrap();
    let mut guard = Some(f.runner.lock(&reference).await);
    f.runner
        .expire(&reference, session, &mut guard)
        .await
        .unwrap();
    drop(guard);
    assert_eq!(f.runner.cache_facts(&reference), None);
    assert!(f.runner.cache_facts(other).is_some());
}

/// Each harness declares the group from its own configuration: a provider listed for
/// OpenCode 2 leaves Pi undeclared, and a Pi listing declares it for Pi alone, with Pi's
/// `role.describe` naming `cache_policy`.
#[tokio::test]
async fn each_harness_declares_from_its_own_providers() {
    let f = declared();
    let pi = crate::runner::host::PI;
    assert!(f
        .runner
        .declares_cache_policy(crate::runner::host::OPENCODE2));
    assert!(!f.runner.declares_cache_policy(pi));
    assert!(!f.runner.lists_cache_provider(pi, LISTED));
    let undeclared = f
        .runner
        .describe_cache_policy(pi, json!({"capabilities": []}));
    assert_eq!(undeclared["capabilities"], json!([]));
    f.runner.declare_cache_policy(pi, &[LISTED.to_owned()]);
    assert!(f.runner.declares_cache_policy(pi));
    assert!(f.runner.lists_cache_provider(pi, LISTED));
    assert!(!f.runner.lists_cache_provider(pi, "openai"));
    let described = f
        .runner
        .describe_cache_policy(pi, json!({"capabilities": []}));
    assert_eq!(described["capabilities"], json!(["cache_policy"]));
}

/// A Claude Code session's `role.describe` names `cache_policy` once the Claude Code host
/// declares it, as OpenCode 2's and Pi's do: a caller that reads the capability before it
/// sends a cache request would otherwise never send one to a Claude Code session.
#[tokio::test]
async fn a_claude_code_describe_names_cache_policy_once_declared() {
    let cc = super::super::stand_in::fixture_for(crate::runner::host::CLAUDE_CODE);
    let mut binding = owner();
    binding.identity.harness = crate::runner::host::CLAUDE_CODE.into();
    let capabilities = |described: Value| described["capabilities"].clone();
    let names = |capabilities: &Value| {
        capabilities
            .as_array()
            .unwrap()
            .iter()
            .any(|name| name == "cache_policy")
    };
    let before = capabilities(cc.call(&binding, "role.describe", json!({})).await.unwrap());
    assert!(!names(&before), "{before}");
    cc.runner
        .declare_cache_policy(crate::runner::host::CLAUDE_CODE, &[LISTED.to_owned()]);
    let after = capabilities(cc.call(&binding, "role.describe", json!({})).await.unwrap());
    assert!(names(&after), "{after}");
}

/// `keep_warm: tool_waits` reaches a session only on a harness that declares
/// `cache_tool_waits` beside `cache_policy`. Elsewhere the runner doesn't know the mode,
/// so the policy is refused before acceptance, naming `plan.cache`, with nothing written.
#[tokio::test]
async fn tool_waits_is_taken_only_where_the_harness_declares_it() {
    let f = declared();
    let harness = crate::runner::host::OPENCODE2;
    let policy = json!({"ttl": "long", "keep_warm": "tool_waits"});
    let refused = f
        .call(
            &owner(),
            "session.send",
            plan_send("planned", policy.clone()),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::INVALID_PARAMS, "{refused:?}");
    assert_eq!(refused.detail, Some(json!({"field": "plan.cache"})));
    assert!(f.runner.session(&session_ref()).unwrap().is_none());
    let described = f
        .runner
        .describe_cache_policy(harness, json!({"capabilities": []}));
    assert_eq!(described["capabilities"], json!(["cache_policy"]));

    f.runner.declare_cache_tool_waits(harness);
    let described = f
        .runner
        .describe_cache_policy(harness, json!({"capabilities": []}));
    assert_eq!(
        described["capabilities"],
        json!(["cache_policy", "cache_tool_waits"])
    );
    f.call(&owner(), "session.send", plan_send("planned", policy))
        .await
        .unwrap();
}

/// The answer at a run's start lists the request of the run, for the provider of the
/// model serving the session: a run's first request that goes out without asking
/// renders under it, so a refresh that changed only the request reaches that run too.
#[tokio::test]
async fn a_run_start_answer_lists_the_runs_request() {
    let f = declared();
    let policy = json!({"ttl": "long", "keep_warm": "auto"});
    f.call(
        &owner(),
        "session.send",
        plan_send("planned", policy.clone()),
    )
    .await
    .unwrap();
    f.observe(&session_ref()).await;
    let mut answer = json!({});
    f.runner
        .answer_run_cache(&session_ref(), crate::runner::host::OPENCODE2, &mut answer)
        .unwrap();
    assert_eq!(answer["cache"], policy);
}

/// A creating send's bad `cache.key` is refused naming `cache.key`, as a plan's names
/// `plan.cache.key`: empty, too long, holding a space or a control byte, or not a string.
#[tokio::test]
async fn a_sends_bad_cache_key_is_refused_naming_the_key() {
    let f = declared();
    let long = "k".repeat(129);
    for (n, key) in [
        json!(""),
        json!(long),
        json!("a key"),
        json!("a\u{1}b"),
        json!(5),
    ]
    .into_iter()
    .enumerate()
    {
        let refused = f
            .call(
                &owner(),
                "session.send",
                cache_send(&format!("bad-key-{n}"), json!({"ttl": "long", "key": key})),
            )
            .await
            .unwrap_err();
        assert_eq!(refused_field(refused), "cache.key", "{key}");
    }
}
