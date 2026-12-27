use super::*;
use crate::routing::{tests::Fake, BudgetCatalog, Relay};
use crate::runner::{stand_in, Binding};
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc};

const VECTORS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../thalamus-harness-module/test-vectors/thalamus-spend-check-v1"
);

fn attach(f: &stand_in::Fixture, fake: &Arc<Fake>) {
    f.runner
        .set_routing(Relay::open(fake.clone(), f.store.clone(), None).unwrap());
    f.runner.set_spend_check_waits(true);
    f.runner.set_spend_limit_refusals(true);
}

fn outage(fake: &Fake) {
    *fake.answer.lock().unwrap() = Err(json!({"code":UNAVAILABLE, "message":MESSAGE}));
    *fake.budget_catalog.lock().unwrap() = BudgetCatalog::Away;
}

async fn start(f: &stand_in::Fixture, owner: &Binding, refuses_limit: bool) -> String {
    let mut send = json!({"send_id":"first", "prompt":"hello", "model":{"provider":"anthropic","model":"opus"}});
    if refuses_limit {
        send["on_spend_limit"] = json!("refuse");
    }
    let reply = f.call(owner, "session.send", send).await.unwrap();
    let session = owner.session_ref().unwrap();
    f.handover_finished(&session).await;
    f.observe(&session).await;
    reply["run_id"].as_str().unwrap().to_owned()
}

async fn finish_step(f: &stand_in::Fixture, session: &str) {
    f.host.push(json!({"id":"m_first", "type":"assistant", "time":{"created":100,"completed":200},
        "model":{"providerID":"anthropic","id":"opus"}, "finish":"stop", "content":[], "tokens":{"input":100,"output":20}}));
    f.observe(session).await;
}

async fn ask(f: &stand_in::Fixture, session: &str) -> Value {
    f.runner
        .route_account_reply(
            session,
            &json!({"op":"account_for", "provider":"anthropic", "model":"opus",
        "request_id":"paused-step", "step":"main", "refusals":true}),
        )
        .await
}

async fn status(f: &stand_in::Fixture, owner: &Binding, run: &str) -> Value {
    f.call(owner, "run.status", json!({"run_id":run}))
        .await
        .unwrap()
}

fn tick(f: &stand_in::Fixture, ms: u64) {
    f.clock.fetch_add(ms, Ordering::SeqCst);
}

#[tokio::test(start_paused = true)]
async fn spend_check_first_step_does_not_get_another_minute_after_restart() {
    let mut f = stand_in::fixture();
    let fake = Fake::new();
    attach(&f, &fake);
    let owner = stand_in::owner();
    let session = owner.session_ref().unwrap();
    let run = start(&f, &owner, false).await;
    outage(&fake);
    let began = f.runner.now();
    assert_eq!(
        ask(&f, &session).await["refused"]["routing_code"],
        UNAVAILABLE
    );
    let first = status(&f, &owner, &run).await;
    assert_eq!(first["awaits"]["deadline_ms"], began + BOUND_MS);
    tick(&f, 40_000);
    f.restart();
    attach(&f, &fake);
    assert_eq!(status(&f, &owner, &run).await["awaits"], first["awaits"]);
    tick(&f, 19_999);
    assert_eq!(status(&f, &owner, &run).await["state"], "paused");
    tick(&f, 1);
    f.runner.schedule_spend_reask(&session).unwrap();
    let ended = status(&f, &owner, &run).await;
    assert_eq!(ended["error"]["provider_code"], UNAVAILABLE);
    assert_eq!(ended["awaits"]["party"], "caller");
    assert_eq!(ended["usage"]["steps"], 0);
    assert_eq!(
        f.call(&owner, "session.send_status", json!({"send_id":"first"}))
            .await
            .unwrap()["state"],
        "finished"
    );
}

#[tokio::test(start_paused = true)]
async fn spend_check_preflight_retries_the_same_admission_after_restart() {
    let mut f = stand_in::fixture();
    let fake = Fake::new();
    outage(&fake);
    attach(&f, &fake);
    let owner = stand_in::owner();
    let session = owner.session_ref().unwrap();
    let reply = f
        .call(
            &owner,
            "session.send",
            json!({"send_id":"first", "route_decision_id":"held-decision",
        "prompt":"hello", "model":{"provider":"anthropic","model":"opus"}}),
        )
        .await
        .unwrap();
    assert_eq!(reply["state"], "pending");
    assert_eq!(reply["send_awaits"]["reason"], REASON);
    let first = fake.account_requests().first().unwrap().clone();
    tick(&f, 40_000);
    f.restart();
    attach(&f, &fake);
    f.observe(&session).await;
    assert!(fake.account_requests().len() >= 2);
    assert!(fake.account_requests().iter().all(|other| other == &first));
    let queued = f
        .call(&owner, "session.send_status", json!({"send_id":"first"}))
        .await
        .unwrap();
    assert_eq!(queued["send_awaits"], reply["send_awaits"]);
}

#[tokio::test(start_paused = true)]
async fn spend_check_published_wire_samples() {
    let owner = stand_in::owner();
    let session = owner.session_ref().unwrap();
    let mut samples = BTreeMap::new();
    let mut add = |name: &str, body: Value| {
        samples.insert(
            format!("{name}.json"),
            serde_json::to_string_pretty(&body).unwrap() + "\n",
        );
    };

    for (name, refuses_limit, finished) in [
        ("paused", false, true),
        ("started", true, true),
        ("unstarted", false, false),
    ] {
        let f = stand_in::fixture();
        let fake = Fake::new();
        attach(&f, &fake);
        let run = start(&f, &owner, refuses_limit).await;
        if finished {
            finish_step(&f, &session).await;
            assert_eq!(status(&f, &owner, &run).await["usage"]["steps"], 1);
        }
        f.runner.set_account_reuse(false);
        outage(&fake);
        assert_eq!(
            ask(&f, &session).await["refused"]["routing_code"],
            UNAVAILABLE
        );
        let paused = status(&f, &owner, &run).await;
        assert_eq!(paused["state"], "paused");
        assert_eq!(paused["reason"], REASON);
        assert_eq!(paused["awaits"]["party"], "runner");
        assert_eq!(
            paused["awaits"].get("deadline_ms").is_some(),
            name != "paused"
        );
        assert!(paused.get("spend_limit").is_none());
        if name == "paused" {
            let head = f.call(&owner, "session.head", json!({})).await.unwrap();
            assert_eq!(head["last_run_state"]["awaits"], paused["awaits"]);
            let mut live = f
                .runner
                .subscribe(&owner, &json!({"from":"start"}))
                .await
                .unwrap();
            let frames = f.runner.poll_later(&mut live).await.unwrap();
            let frame = frames
                .into_iter()
                .find(|frame| frame["event"]["type"] == "run_paused")
                .expect("spend check pause frame");
            assert_eq!(frame["event"]["awaits"], paused["awaits"]);
            assert!(frame["event"].get("spend_limit").is_none());
            add("paused.session-head.reply", head);
            add("paused.run-status.reply", paused);
            add("paused.run-paused.frame", frame);
        } else {
            tick(&f, BOUND_MS);
            f.runner.schedule_spend_reask(&session).unwrap();
            let status = status(&f, &owner, &run).await;
            let result = f
                .call(&owner, "run.result", json!({"run_id":run}))
                .await
                .unwrap();
            assert_eq!(result["error"]["provider_code"], UNAVAILABLE);
            assert!(result["error"].get("cause").is_none());
            assert_eq!(result["awaits"]["party"], "caller");
            assert_eq!(result["usage"]["steps"], u64::from(finished));
            let delivered = f
                .call(&owner, "session.send_status", json!({"send_id":"first"}))
                .await
                .unwrap();
            assert_eq!(delivered["state"], "finished");
            assert_eq!(delivered["delivered"]["as"], "turn");
            add(&format!("{name}.run-status.reply"), status);
            add(&format!("{name}.run-result.reply"), result);
        }
    }

    let f = stand_in::fixture();
    let fake = Fake::new();
    outage(&fake);
    attach(&f, &fake);
    let reply = f
        .call(
            &owner,
            "session.send",
            json!({"send_id":"first", "route_decision_id":"held-decision",
        "prompt":"hello", "model":{"provider":"anthropic","model":"opus"}}),
        )
        .await
        .unwrap();
    let sent = f
        .call(&owner, "session.send_status", json!({"send_id":"first"}))
        .await
        .unwrap();
    assert_eq!(sent["state"], "pending");
    assert_eq!(sent["send_awaits"], reply["send_awaits"]);
    let queued_run = sent["run_id"].as_str().unwrap();
    let active = status(&f, &owner, queued_run).await;
    let head = f.call(&owner, "session.head", json!({})).await.unwrap();
    assert_eq!(active["state"], "active");
    assert_eq!(active["awaits"], sent["send_awaits"]);
    assert_eq!(head["last_run_state"]["awaits"], sent["send_awaits"]);
    let queued_run = queued_run.to_owned();
    add("queued.session-send.reply", reply);
    add("queued.session-send-status.reply", sent);
    tick(&f, BOUND_MS);
    f.observe(&session).await;
    let sent = f
        .call(&owner, "session.send_status", json!({"send_id":"first"}))
        .await
        .unwrap();
    assert_eq!(sent["state"], "not_delivered");
    assert_eq!(sent["reason"], UNAVAILABLE);
    let ended = status(&f, &owner, &queued_run).await;
    assert_eq!(ended["error"]["provider_code"], UNAVAILABLE);
    assert_eq!(ended["awaits"]["party"], "caller");
    assert_eq!(ended["usage"]["steps"], 0);
    add("unstarted.session-send-status.reply", sent);

    add(
        "side-question.refusal",
        serde_json::to_value(side_question().await).unwrap(),
    );
    crate::runner::tests::check_samples(VECTORS, "THALAMUS_SPEND_CHECK_SAMPLES", samples);
}

async fn side_question() -> crate::runner::Refusal {
    use cortexkit_role_llm_runner::ops;

    let f = stand_in::fixture();
    assert!(f
        .host
        .forks
        .set(Arc::new(
            crate::runner::fork::stand_in::StandInForks::default()
        ))
        .is_ok());
    let owner = stand_in::owner();
    let session = owner.session_ref().unwrap();
    let mut params = crate::runner::tests::send("hello", "first");
    params["plan"] = crate::runner::tests::worker_plan();
    params["plan"]["fork_callers"] = json!(["prefrontal-core"]);
    f.call(&owner, ops::SESSION_SEND, params).await.unwrap();
    f.handover_finished(&session).await;
    f.host.answer(&f.host.only(), "answer");
    f.observe(&session).await;
    let prepared = f
        .call(&owner, ops::SESSION_FORK_PREPARE, json!({}))
        .await
        .unwrap();
    f.runner.set_fork_tools_on(owner.harness(), true);
    let fake = Fake::new();
    outage(&fake);
    attach(&f, &fake);
    let body = json!({"method": ops::SESSION_FORK_ASK,
        "params": {"fork_id":prepared["fork_id"], "ask_id":"side", "question":"side", "allowed_tools":["test"]}}).to_string();
    let began = Instant::now();
    let budget = Duration::from_secs(3);
    let answer = f
        .runner
        .dispatch_with_deadline(&owner, body.as_bytes(), began + budget)
        .await
        .unwrap_err();
    assert_eq!(answer.code, UNAVAILABLE);
    assert!(began.elapsed() >= budget && began.elapsed() < budget + Duration::from_millis(100));
    let calls = fake.account_requests();
    assert!(calls.len() >= 2);
    assert!(calls.iter().all(|other| other == &calls[0]));
    answer
}
