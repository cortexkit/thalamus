use super::*;
use crate::routing::{tests::Fake, BudgetCatalog, Relay};
use crate::runner::{stand_in, Binding};
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc};

const VECTORS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../thalamus-harness-module/test-vectors/thalamus-spend-check-v1.1"
);
const UNSETTLED_VECTORS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../thalamus-harness-module/test-vectors/thalamus-spending-unsettled-v1.1"
);
const CHOICE_MARKER: &str = "opaque-route-marker-not-for-a-reader";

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

fn unsettled(fake: &Fake) {
    *fake.answer.lock().unwrap() = Err(json!({"code":UNSETTLED,
        "detail":{"choice":CHOICE_MARKER,"retry_after_ms":250}}));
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

/// A chat can change while routing is asked about a message that waits for its start. The runner
/// looks at the chat again then, and a reader isn't refused for it.
#[tokio::test(start_paused = true)]
async fn a_chat_that_changes_during_the_question_before_a_start_stays_readable() {
    let f = stand_in::fixture();
    let fake = Fake::new();
    let answer = fake.answer.lock().unwrap().clone();
    outage(&fake);
    attach(&f, &fake);
    let owner = stand_in::owner();
    let session = owner.session_ref().unwrap();
    let send = json!({"send_id":"first", "route_decision_id":"held-decision", "prompt":"hello",
        "model":{"provider":"anthropic","model":"opus"}});
    let reply = f.call(&owner, "session.send", send).await.unwrap();
    assert_eq!(reply["send_awaits"]["reason"], REASON);
    let (runner, changed) = (f.runner.clone(), session.clone());
    let then = answer.clone();
    let meanwhile = move || {
        let write = |tx: &mut crate::runner::store::Tx<'_>| {
            let mut state = tx.transport()?.1;
            state["changed"] = json!("meanwhile");
            tx.put_transport(&state)
        };
        runner.store.write(&changed, write).unwrap();
        then
    };
    let script = &fake.account_script;
    script.lock().unwrap().push_back(Box::new(meanwhile));
    *fake.answer.lock().unwrap() = answer;
    tick(&f, 10_000);
    f.observe(&session).await;
    assert!(script.lock().unwrap().is_empty(), "routing was asked");
    f.runner.observed(&session).unwrap();
    f.observe(&session).await;
    let run = reply["run_id"].as_str().unwrap();
    assert_eq!(status(&f, &owner, run).await["state"], "active");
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
async fn spending_unsettled_restart_and_silence_keep_the_first_deadline_and_choice() {
    let mut f = stand_in::fixture();
    let fake = Fake::new();
    unsettled(&fake);
    attach(&f, &fake);
    f.runner.set_spending_unsettled(true);
    let owner = stand_in::owner();
    let session = owner.session_ref().unwrap();
    let began = f.runner.now();
    let queued = f
        .call(
            &owner,
            "session.send",
            json!({"send_id":"first",
        "route_decision_id":"held-decision", "prompt":"hello",
        "model":{"provider":"anthropic","model":"opus"}}),
        )
        .await
        .unwrap();
    let run = queued["run_id"].as_str().unwrap();
    assert_eq!(queued["send_awaits"]["deadline_ms"], began + 30_000);
    assert_eq!(queued["send_awaits"]["reason"], UNSETTLED);
    let first = fake.account_requests().first().unwrap().clone();
    tick(&f, 20_000);
    f.restart();
    attach(&f, &fake);
    f.runner.set_spending_unsettled(true);
    f.observe(&session).await;
    let requests = fake.account_requests();
    assert!(requests.len() >= 2);
    let mut repeat = first;
    repeat[ROUTING_CHOICE] = CHOICE_MARKER.into();
    assert!(requests[1..].iter().all(|other| other == &repeat));
    outage(&fake);
    tick(&f, 1_000);
    f.observe(&session).await;
    assert_eq!(
        status(&f, &owner, run).await["awaits"],
        without_causes(&queued["send_awaits"], UNSETTLED)
    );
    fake.unreachable.store(true, Ordering::SeqCst);
    tick(&f, 8_999);
    f.observe(&session).await;
    assert_eq!(
        status(&f, &owner, run).await["awaits"],
        without_causes(&queued["send_awaits"], UNSETTLED)
    );
    tick(&f, 1);
    f.observe(&session).await;
    assert_eq!(
        status(&f, &owner, run).await["error"]["provider_code"],
        UNSETTLED
    );
    let send = f
        .call(&owner, "session.send_status", json!({"send_id":"first"}))
        .await
        .unwrap();
    assert_eq!(send["state"], "not_delivered");
    assert_eq!(send["reason"], UNSETTLED);
}

#[tokio::test(start_paused = true)]
async fn spending_unsettled_no_choice_or_invalid_choice_ends_without_another_try() {
    for (first, next, asks) in [
        (
            json!({"code":UNSETTLED,"detail":{"retry_after_ms":250}}),
            Value::Null,
            1,
        ),
        (
            json!({"code":UNSETTLED,"detail":{"choice":CHOICE_MARKER,"retry_after_ms":250}}),
            json!({"code":"invalid_request","detail":{"field":"choice"}}),
            2,
        ),
    ] {
        let f = stand_in::fixture();
        let fake = Fake::new();
        *fake.answer.lock().unwrap() = Err(first);
        attach(&f, &fake);
        f.runner.set_spending_unsettled(true);
        let owner = stand_in::owner();
        let session = owner.session_ref().unwrap();
        f.call(
            &owner,
            "session.send",
            json!({"send_id":"first",
            "route_decision_id":"held-decision", "prompt":"hello",
            "model":{"provider":"anthropic","model":"opus"}}),
        )
        .await
        .unwrap();
        if asks == 2 {
            *fake.answer.lock().unwrap() = Err(next);
            tick(&f, 250);
            f.observe(&session).await;
        }
        let send = f
            .call(&owner, "session.send_status", json!({"send_id":"first"}))
            .await
            .unwrap();
        assert_eq!(send["state"], "not_delivered");
        assert_eq!(send["reason"], UNSETTLED);
        tick(&f, 30_000);
        f.observe(&session).await;
        assert_eq!(fake.account_requests().len(), asks);
    }
}

#[tokio::test(start_paused = true)]
async fn spending_unsettled_legacy_side_answer_does_not_clear_a_main_wait() {
    let f = stand_in::fixture();
    let fake = Fake::new();
    attach(&f, &fake);
    f.runner.set_spending_unsettled(true);
    let owner = stand_in::owner();
    let session = owner.session_ref().unwrap();
    let run = start(&f, &owner, false).await;
    f.runner.set_account_reuse(false);
    unsettled(&fake);
    assert_eq!(
        ask(&f, &session).await["refused"]["routing_code"],
        UNSETTLED
    );
    let paused = status(&f, &owner, &run).await;
    *fake.answer.lock().unwrap() =
        Ok(json!({"account":{"account_id":"side","credential_id":"side-key"}}));
    let before = fake.account_requests().len();
    f.runner
        .route_account_reply(
            &session,
            &json!({"op":"account_for","provider":"anthropic","model":"sonnet",
        "request_id":"legacy-side","step":"side"}),
        )
        .await;
    assert_eq!(fake.account_requests().len(), before + 1);
    assert_eq!(status(&f, &owner, &run).await["awaits"], paused["awaits"]);
    assert!(!f
        .runner
        .routing_relay_snapshot()
        .unwrap()
        .to_string()
        .contains(CHOICE_MARKER));
}

#[tokio::test]
async fn spending_unsettled_describe_needs_both_switches() {
    use cortexkit_role_llm_runner::capabilities::{SPENDING_UNSETTLED, SPEND_CHECK_WAIT};
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    for (outage, unsettled) in [(false, false), (true, false), (false, true), (true, true)] {
        f.runner.set_spend_check_waits(outage);
        f.runner.set_spending_unsettled(unsettled);
        let reply = f.call(&owner, "role.describe", json!({})).await.unwrap();
        let capabilities = reply["capabilities"].as_array().unwrap();
        assert_eq!(
            capabilities.contains(&json!(SPENDING_UNSETTLED)),
            outage && unsettled
        );
        if outage && unsettled {
            assert!(capabilities.contains(&json!(SPEND_CHECK_WAIT)));
        }
    }
}

#[test]
fn spending_unsettled_keeps_an_earlier_outage_end() {
    let original = json!({"provider":"anthropic","model":"opus","admission_id":"first"});
    let mut pause = UncheckedPause {
        ask: UncheckedAsk::Routing { question: original },
        deadline_ms: Some(60_000),
        plugin_request_id: None,
        unsettled: None,
    };
    pause.observe_unsettled(50_000, Unsettled::routing(&json!({"choice":CHOICE_MARKER})));
    assert_eq!(pause.deadline_ms, Some(60_000));
    assert_eq!(pause.reason(), UNSETTLED);
    pause.observe_unsettled(
        55_000,
        Unsettled::routing(&json!({"choice":"changed","retry_after_ms":250})),
    );
    assert_eq!(pause.deadline_ms, Some(60_000));
    assert_eq!(pause.unsettled.unwrap().choice(), Some(CHOICE_MARKER));
}

#[tokio::test(start_paused = true)]
async fn spend_check_published_wire_samples() {
    published_samples(false).await;
}

#[tokio::test(start_paused = true)]
async fn spending_unsettled_published_wire_samples_keep_choice_private() {
    #[derive(Clone, Default)]
    struct Logs(Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for Logs {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(data);
            Ok(data.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let logs = Logs::default();
    let writer = logs.clone();
    let _capture = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish(),
    );
    let wait = Unsettled::routing(&json!({"choice":CHOICE_MARKER}));
    tracing::warn!(?wait, "captured private routing wait for logging");
    published_samples(true).await;
    let output = logs.0.lock().unwrap();
    let text = std::str::from_utf8(&output).unwrap();
    assert!(text.contains("captured private routing wait for logging"));
    assert!(!text.contains(CHOICE_MARKER));
}

/// A waiting send says its cause in the wait; its run says the cause beside the wait.
fn without_causes(awaits: &Value, cause: &str) -> Value {
    let mut awaits = awaits.clone();
    let causes = awaits.as_object_mut().unwrap().remove("causes").unwrap();
    assert_eq!(causes[0]["code"], cause);
    awaits
}

async fn published_samples(new: bool) {
    let owner = stand_in::owner();
    let session = owner.session_ref().unwrap();
    let reason = reason(new);
    let code = code(new);
    let bound = if new {
        cortexkit_role_budget::SPENDING_UNSETTLED_WAIT.as_secs() * 1_000
    } else {
        BOUND_MS
    };
    let mut samples = BTreeMap::new();
    let mut add = |name: &str, body: Value| {
        assert!(
            !body.to_string().contains(CHOICE_MARKER),
            "choice in {name}"
        );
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
        f.runner.set_spending_unsettled(new);
        let run = start(&f, &owner, refuses_limit).await;
        if finished {
            finish_step(&f, &session).await;
            assert_eq!(status(&f, &owner, &run).await["usage"]["steps"], 1);
        }
        f.runner.set_account_reuse(false);
        if new {
            unsettled(&fake);
        } else {
            outage(&fake);
        }
        assert_eq!(ask(&f, &session).await["refused"]["routing_code"], code);
        let paused = status(&f, &owner, &run).await;
        assert_eq!(paused["state"], "paused");
        assert_eq!(paused["reason"], reason);
        assert_eq!(paused["awaits"]["party"], "runner");
        assert_eq!(
            paused["awaits"].get("deadline_ms").is_some(),
            new || name != "paused"
        );
        assert!(paused.get("spend_limit").is_none());
        if new && name == "started" {
            add(
                "bounded.session-head.reply",
                f.call(&owner, "session.head", json!({})).await.unwrap(),
            );
            add("bounded.run-status.reply", paused.clone());
        }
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
            if new {
                let exported = f
                    .call(&owner, "session.export", json!({"session_ref":session}))
                    .await
                    .unwrap_err();
                assert!(!serde_json::to_string(&exported)
                    .unwrap()
                    .contains(CHOICE_MARKER));
                let snapshot = f
                    .runner
                    .store
                    .read(&session, |tx| {
                        Ok(crate::runner_snapshot::snapshot(tx.tx, &session))
                    })
                    .unwrap()
                    .unwrap_err();
                assert!(!snapshot.to_string().contains(CHOICE_MARKER));
            }
            add("paused.session-head.reply", head);
            add("paused.run-status.reply", paused);
            add("paused.run-paused.frame", frame);
        } else {
            tick(&f, bound);
            f.runner.schedule_spend_reask(&session).unwrap();
            let status = status(&f, &owner, &run).await;
            let result = f
                .call(&owner, "run.result", json!({"run_id":run}))
                .await
                .unwrap();
            assert_eq!(result["error"]["provider_code"], code);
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
            if new && finished {
                add("started.session-send-status.reply", delivered);
            }
        }
    }

    let f = stand_in::fixture();
    let fake = Fake::new();
    if new {
        unsettled(&fake);
    } else {
        outage(&fake);
    }
    attach(&f, &fake);
    f.runner.set_spending_unsettled(new);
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
    let cause = if new {
        UNSETTLED
    } else {
        "spending_check_away"
    };
    let awaits = without_causes(&sent["send_awaits"], cause);
    assert_eq!(active["causes"], sent["send_awaits"]["causes"]);
    assert_eq!(active["awaits"], awaits);
    assert_eq!(head["last_run_state"]["awaits"], awaits);
    let queued_run = queued_run.to_owned();
    add("queued.session-send.reply", reply);
    add("queued.session-send-status.reply", sent);
    tick(&f, bound);
    f.observe(&session).await;
    let sent = f
        .call(&owner, "session.send_status", json!({"send_id":"first"}))
        .await
        .unwrap();
    assert_eq!(sent["state"], "not_delivered");
    assert_eq!(sent["reason"], code);
    let ended = status(&f, &owner, &queued_run).await;
    assert_eq!(ended["error"]["provider_code"], code);
    assert_eq!(ended["awaits"]["party"], "caller");
    assert_eq!(ended["usage"]["steps"], 0);
    add("unstarted.session-send-status.reply", sent);
    if new {
        add("undelivered.run-status.reply", ended);
        add(
            "undelivered.run-result.reply",
            f.call(&owner, "run.result", json!({"run_id":queued_run}))
                .await
                .unwrap(),
        );
    }

    add(
        "side-question.refusal",
        serde_json::to_value(side_question(new).await).unwrap(),
    );
    let (folder, variable) = if new {
        (UNSETTLED_VECTORS, "THALAMUS_SPENDING_UNSETTLED_SAMPLES")
    } else {
        (VECTORS, "THALAMUS_SPEND_CHECK_SAMPLES")
    };
    crate::runner::tests::check_samples(folder, variable, samples);
}

async fn side_question(new: bool) -> crate::runner::Refusal {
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
    if new {
        unsettled(&fake);
    } else {
        outage(&fake);
    }
    attach(&f, &fake);
    f.runner.set_spending_unsettled(new);
    let body = json!({"method": ops::SESSION_FORK_ASK,
        "params": {"fork_id":prepared["fork_id"], "ask_id":"side", "question":"side", "allowed_tools":["test"]}}).to_string();
    let began = Instant::now();
    let budget = Duration::from_secs(3);
    let answer = f
        .runner
        .dispatch_with_deadline(&owner, body.as_bytes(), began + budget)
        .await
        .unwrap_err();
    assert_eq!(answer.code, code(new));
    assert!(began.elapsed() >= budget && began.elapsed() < budget + Duration::from_millis(100));
    let calls = fake.account_requests();
    assert!(calls.len() >= 2);
    if new {
        assert!(calls[0].get(ROUTING_CHOICE).is_none());
        let mut repeated = calls[0].clone();
        repeated[ROUTING_CHOICE] = CHOICE_MARKER.into();
        assert!(calls[1..].iter().all(|other| other == &repeated));
    } else {
        assert!(calls.iter().all(|other| other == &calls[0]));
    }
    answer
}
