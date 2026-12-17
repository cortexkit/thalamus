use super::*;
use cortexkit_role_routing::capabilities::{OBSERVE_BACKOFF, OBSERVE_MODEL_RETIRED};

const BOTH: &[&str] = &[OBSERVE_BACKOFF, OBSERVE_MODEL_RETIRED];
const MODEL: &str = "fixture-retired-model";

fn caps(fake: &Fake, names: &[&str]) {
    *fake.capabilities.lock().unwrap() = Some(names.iter().map(|name| (*name).into()).collect());
}

fn ask(request: &str, model: &str) -> Value {
    json!({"op":"account_for", "provider":"opencode-go", "model": model, "request_id":request})
}

fn report(id: &Value) -> Value {
    json!({"op":"report", "sequence": 1, "report":{
        "kind":"model_retired", "admission_id":id, "provider":"opencode-go", "model":MODEL,
        "status":410, "provider_code":"ModelDeprecated", "account_id":"a", "credential_id":"c"
    }})
}

fn sample(name: &str, value: &Value) {
    if std::env::var_os("THALAMUS_MODEL_RETIREMENT_SAMPLES").is_some() {
        println!("model-retirement-sample {name} {value}");
    }
}

fn observation_total(runner: &Runner) -> Value {
    runner.routing_relay_snapshot().unwrap()["observations"]["total"].clone()
}

async fn wait_for_empty_outbox(runner: &Runner) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while runner.routing_relay_snapshot().unwrap()["observations"]["held"] != 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the observations are delivered and removed from the outbox");
}

#[tokio::test]
async fn model_retirement_observes_the_offered_attempt_not_the_latest_and_dedupes() {
    let (f, _, session, fake) = started(false).await;
    caps(&fake, BOTH);
    let first = f
        .runner
        .route_account_reply(&session, &ask("first", MODEL))
        .await;
    let id = first["ask"].as_str().expect("the original ask id");
    assert_eq!(
        first["choice"]["admission_id"], id,
        "the choice must offer its exact admission id"
    );
    assert_eq!(
        first["choice"],
        json!({"account_id":"a", "credential_id":"c", "admission_id":id})
    );

    *fake.answer.lock().unwrap() = Ok(json!({"account": {"account_id":"b", "credential_id":"d"}}));
    let latest = f
        .runner
        .route_account_reply(&session, &ask("second", "another-model"))
        .await;
    assert_eq!(latest["choice"]["account_id"], "b");
    assert_ne!(latest["ask"], id);
    let run = f.runner.active_run_id(&session).unwrap();
    assert_eq!(fake.account_requests().len(), 2);

    let input = report(&first["choice"]["admission_id"]);
    let mut with_extras = input.clone();
    with_extras["report"]["message"] = json!("fixture raw response that must stay private");
    with_extras["report"]["replacement"] = json!("fixture successor");
    with_extras["report"]["retry_at_ms"] = json!(12345);
    with_extras["report"]["extra"] = json!({"trace":"fixture detail"});
    assert_eq!(
        f.runner.route_account_reply(&session, &with_extras).await,
        json!({"choice":null})
    );
    with_extras["sequence"] = json!(2);
    f.runner.route_account_reply(&session, &with_extras).await;

    let seen = fake.observations(3).await;
    assert_eq!(
        kinds(&seen),
        ["admission_started", "admission_started", "model_retired"]
    );
    let params = &seen[2];
    assert_eq!(
        params,
        &json!({"kind":"model_retired", "event_id":format!("{id}:plugin:model_retired"),
        "admission_id":id, "provider":"opencode-go", "model":MODEL, "status":410,
        "provider_code":"ModelDeprecated"})
    );
    let parsed =
        cortexkit_role_routing::observe::parse_account_observe_request_serving(params, BOTH)
            .expect("the routing 0.9.2 contract accepts the observation");
    assert_eq!(
        parsed.kind,
        cortexkit_role_routing::observe::ObserveKind::ModelRetired
    );

    wait_for_empty_outbox(&f.runner).await;
    f.runner.route_account_reply(&session, &input).await;
    assert_eq!(observation_total(&f.runner), 3);
    assert_eq!(
        f.runner.active_run_id(&session).as_deref(),
        Some(run.as_str())
    );
    assert_eq!(fake.account_requests().len(), 2);

    sample("choice", &first);
    sample("report", &input);
    sample(
        "account-observe",
        &json!({"op":"route.account_observe", "params":params}),
    );
}

#[tokio::test]
async fn model_retirement_omits_the_offer_when_unsupported_or_not_a_chosen_go_account() {
    let (f, _, session, fake) = started(false).await;
    let mut unoffered = Vec::new();
    for (i, names) in [&[][..], &[OBSERVE_BACKOFF], &[OBSERVE_MODEL_RETIRED]]
        .into_iter()
        .enumerate()
    {
        caps(&fake, names);
        let body = continuing(ask(&format!("legacy-{i}"), MODEL));
        let reply = f.runner.route_account_reply(&session, &body).await;
        assert_eq!(
            serde_json::to_string(&reply["choice"]).unwrap(),
            r#"{"account_id":"a","credential_id":"c"}"#
        );
        unoffered.push(reply["ask"].clone());
        if i == 2 {
            sample("declined-unsupported-choice", &reply);
        }
    }
    caps(&fake, BOTH);
    fake.observations(3).await;
    for id in &unoffered {
        assert!(id.is_string());
        f.runner.route_account_reply(&session, &report(id)).await;
    }
    assert_eq!(
        observation_total(&f.runner),
        3,
        "top-level ask is not an offer"
    );

    let go = f
        .runner
        .route_account_reply(&session, &ask("go", MODEL))
        .await;
    assert_eq!(go["choice"]["admission_id"], go["ask"]);
    let other = f
        .runner
        .route_account_reply(&session, &account_for("other-provider"))
        .await;
    assert!(other["ask"].is_string());
    assert!(other["choice"].get("admission_id").is_none());

    *fake.answer.lock().unwrap() =
        Err(json!({"code":"account_hold", "detail":{"until_ms":f.runner.now()+10_000}}));
    let hold = f
        .runner
        .route_account_reply(&session, &continuing(ask("hold", MODEL)))
        .await;
    assert_eq!(hold["choice"]["account_id"], "a");
    assert!(hold["choice"]["hold"].is_object(), "{hold}");
    assert!(hold["choice"].get("admission_id").is_none());

    *fake.answer.lock().unwrap() = Err(json!({"code":"account_pool_exhausted"}));
    let mut refused_ask = continuing(ask("refused", MODEL));
    refused_ask["refusals"] = json!(true);
    let refused = f.runner.route_account_reply(&session, &refused_ask).await;
    assert_eq!(refused["choice"], Value::Null);
    assert!(refused["refused"].is_object());
    assert!(refused.get("ask").is_none());
    assert_eq!(
        f.runner
            .route_account_reply("no-run", &ask("local", MODEL))
            .await,
        json!({"choice":null})
    );
}

#[tokio::test]
async fn model_retirement_rejects_malformed_mismatched_and_unsupported_reports() {
    let (f, _, session, fake) = started(false).await;
    caps(&fake, BOTH);
    let choice = f
        .runner
        .route_account_reply(&session, &ask("go", MODEL))
        .await;
    let mut good = report(&choice["choice"]["admission_id"]);
    // Extra fields cannot make a rejected retirement become a legacy served report,
    // or substitute for structured evidence. Keep them on the accepted control too.
    good["report"]["outcome"] = json!("served");
    good["report"]["message"] = json!("410 ModelDeprecated");
    fake.observations(1).await;
    for (key, wrong) in [
        ("admission_id", json!(123)),
        ("admission_id", json!("")),
        ("admission_id", json!("x".repeat(129))),
        ("admission_id", json!("unknown-admission")),
        ("provider", json!("opencode")),
        ("model", json!("other-model")),
        ("account_id", json!("other-account")),
        ("credential_id", json!("other-credential")),
        ("status", json!(409)),
        ("status", json!("410")),
        ("status", json!(410.0)),
        ("provider_code", json!("modeldeprecated")),
        ("provider_code", json!("prefix ModelDeprecated")),
    ] {
        let mut bad = good.clone();
        bad["report"][key] = wrong;
        let reply = f.runner.route_account_reply(&session, &bad).await;
        assert_eq!(reply, json!({"choice":null}));
        assert_eq!(observation_total(&f.runner), 1, "accepted {key}: {bad}");
        if key == "account_id" {
            sample("declined-wrong-account-report", &bad);
            sample("declined-report-reply", &reply);
        }
    }
    for key in [
        "admission_id",
        "provider",
        "model",
        "account_id",
        "credential_id",
        "status",
        "provider_code",
    ] {
        let mut bad = good.clone();
        bad["report"].as_object_mut().unwrap().remove(key);
        f.runner.route_account_reply(&session, &bad).await;
        assert_eq!(
            observation_total(&f.runner),
            1,
            "accepted without {key}: {bad}"
        );
        if key == "provider_code" {
            sample("declined-unstructured-report", &bad);
        }
    }
    f.runner.route_account_reply("another-session", &good).await;
    assert_eq!(observation_total(&f.runner), 1);
    for names in [&[OBSERVE_BACKOFF][..], &[OBSERVE_MODEL_RETIRED]] {
        caps(&fake, names);
        f.runner.route_account_reply(&session, &good).await;
        assert_eq!(observation_total(&f.runner), 1);
    }
    // A withdrawn capability did not consume the report's binding.
    caps(&fake, BOTH);
    f.runner.route_account_reply(&session, &good).await;
    assert_eq!(
        kinds(&fake.observations(2).await),
        ["admission_started", "model_retired"]
    );
    sample("declined-report-baseline-choice", &choice);
    sample("declined-report-baseline", &good);
}

#[tokio::test]
async fn model_retirement_rejects_expired_dropped_and_ended_admissions() {
    let (f, _, session, fake) = started(false).await;
    caps(&fake, BOTH);
    fake.account_script.lock().unwrap().push_back(Box::new(|| {
        Ok(json!({
            "account":{"account_id":"a", "credential_id":"c"}, "admission":{"state":"expired"}
        }))
    }));
    let choice = f
        .runner
        .route_account_reply(&session, &ask("expires-once", MODEL))
        .await;
    let asked = fake.account_requests();
    assert_eq!(asked.len(), 2);
    let expired = &asked[0]["admission_id"];
    assert_ne!(expired, &choice["ask"]);
    assert_eq!(choice["choice"]["admission_id"], choice["ask"]);
    fake.observations(1).await;
    f.runner
        .route_account_reply(&session, &report(expired))
        .await;
    assert_eq!(observation_total(&f.runner), 1);

    let dropped = choice["ask"].clone();
    f.runner
        .route_account_reply(&session, &json!({"op":"unused", "ask":dropped}))
        .await;
    f.runner
        .route_account_reply(&session, &report(&dropped))
        .await;
    assert_eq!(observation_total(&f.runner), 2);

    let ending = f
        .runner
        .route_account_reply(&session, &ask("ending", MODEL))
        .await;
    let ended = &ending["choice"]["admission_id"];
    assert!(ended.is_string());
    f.host.answer(&f.host.only(), "done");
    f.observe(&session).await;
    let seen = fake.observations(4).await;
    assert_eq!(
        kinds(&seen),
        [
            "admission_started",
            "run_finished",
            "admission_started",
            "run_finished"
        ]
    );
    assert_eq!(seen[3]["admission_id"], *ended);
    f.runner.route_account_reply(&session, &report(ended)).await;
    assert_eq!(observation_total(&f.runner), 4);
}

#[tokio::test]
async fn model_retirement_restored_admission_requires_a_fresh_plugin_offer() {
    let (f, _, session, fake) = started(false).await;
    caps(&fake, BOTH);
    let store = crate::routing::tests::scratch_store("retirement-restore");
    let relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
    f.runner.set_routing(relay.clone());
    let question = ask("restore", MODEL);
    let first = f.runner.route_account_reply(&session, &question).await;
    assert_eq!(first["choice"]["admission_id"], first["ask"]);
    fake.observations(1).await;
    wait_for_empty_outbox(&f.runner).await;

    let after = Fake::new();
    caps(&after, BOTH);
    let restored = Relay::open(after.clone(), store, None).unwrap();
    let run = f.runner.active_run_id(&session).unwrap();
    assert_eq!(
        restored
            .run_choice(&session, &run, "opencode-go", MODEL)
            .unwrap()
            .account_id,
        "a"
    );
    f.runner.set_routing(restored);
    drop(relay);
    let input = report(&first["ask"]);
    f.runner.route_account_reply(&session, &input).await;
    assert_eq!(observation_total(&f.runner), 0);

    assert_eq!(
        f.runner.route_account_reply(&session, &question).await,
        first
    );
    f.runner.route_account_reply(&session, &input).await;
    assert_eq!(
        kinds(&after.observations(2).await),
        ["admission_started", "model_retired"]
    );
}
