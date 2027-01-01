use super::*;
use crate::routing::{tests::Fake, CallFailure, Relay};
use crate::runner::{stand_in::Fixture, tests::owner, Binding};
use std::sync::{atomic::Ordering::SeqCst, Arc};

const START: u64 = 1_000_000;
const MINUTE: u64 = 60_000;
const RESET: u64 = START + 10 * MINUTE;

const VECTORS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../thalamus-harness-module/test-vectors/thalamus-plan-wait-v1"
);

async fn capture(rig: &Rig, name: &str, values: &mut Vec<(String, Value)>) {
    values.push((format!("{name}.run-status.json"), rig.status().await));
    values.push((
        format!("{name}.run-result.json"),
        rig.call("run.result", json!({"run_id":rig.run})).await,
    ));
    let mut head = rig.call("session.head", json!({})).await;
    // The sample keeps the shape of the random incarnation without pinning a random value.
    assert!(head["incarnation"]
        .as_str()
        .is_some_and(|id| id.starts_with("inc_")));
    let sample_id = if name.starts_with("06-") { 2 } else { 1 };
    head["incarnation"] = json!(format!("inc_{sample_id:032x}"));
    values.push((format!("{name}.session-head.json"), head));
}

#[tokio::test]
async fn plan_pause_recorded_reader_sequence() {
    crate::runner::causes::without_causes_for_test(record_plan_pause()).await;
}

async fn record_plan_pause() {
    let rig = Rig::new(true).await;
    let mut values = Vec::new();
    rig.says(json!({"blocked":true,"resets_at_ms":RESET}));
    rig.fail("failure-timed", Some(RESET)).await;
    capture(&rig, "01-timed", &mut values).await;
    let frames = rig.frames().await;
    let pause = frames
        .iter()
        .find(|frame| frame["event"]["type"] == "run_paused")
        .expect("pause frame");
    assert_eq!(pause["event"]["resume_not_before_ms"], RESET);
    values.push(("01-timed.run-paused.json".into(), pause.clone()));

    rig.at(START).await;
    let later = RESET + MINUTE;
    rig.says(json!({"blocked":true,"resets_at_ms":later}));
    rig.at(START + MINUTE).await;
    capture(&rig, "02-reset-moved", &mut values).await;
    assert_eq!(rig.status().await["resume_not_before_ms"], later);

    rig.says(json!({"blocked":false}));
    rig.at(later).await;
    capture(&rig, "03-resumed", &mut values).await;
    assert_eq!(rig.status().await["state"], "active");

    rig.fail("failure-untimed", None).await;
    capture(&rig, "04-untimed", &mut values).await;
    assert_eq!(rig.status().await["state"], "paused");
    assert!(rig.status().await.get("resume_not_before_ms").is_none());

    rig.at(later + 5 * MINUTE).await;
    rig.f
        .host
        .answer(&rig.f.host.only(), "The same answer finished.");
    rig.f.observe(&rig.session).await;
    capture(&rig, "05-ended", &mut values).await;
    assert_eq!(rig.status().await["state"], "completed");

    let stream = rig.frames().await;
    assert!(
        stream.iter().any(|frame| {
            frame["runner_event"] == "run_status"
                && frame["reason"] == "account_limit"
                && frame["resume_not_before_ms"] == later
        }),
        "{stream:?}"
    );
    values.push(("session-subscribe.json".into(), json!(stream)));

    let stopped = Rig::named(true, "stop-this").await;
    stopped.fail("failure-stopped", None).await;
    assert_eq!(stopped.status().await["state"], "paused");
    assert_eq!(
        stopped
            .call("run.cancel", json!({"run_id":stopped.run}))
            .await,
        "ack"
    );
    capture(&stopped, "06-stopped", &mut values).await;
    assert_eq!(stopped.status().await["state"], "cancelled");
    values.push((
        "06-stopped.session-subscribe.json".into(),
        json!(stopped.frames().await),
    ));
    pin(&values);
}

fn pin(values: &[(String, Value)]) {
    use sha2::{Digest, Sha256};
    use std::{fs, path::Path};
    let published = Path::new(VECTORS);
    let record = std::env::var_os("THALAMUS_RECORD_PLAN_WAIT").map(|dir| {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(dir)
    });
    if let Some(dir) = &record {
        fs::create_dir_all(dir).unwrap();
    }
    let mut checksums = String::new();
    for (name, value) in values {
        let mut value = value.clone();
        // `run_started` names its send since `run_cause`, which the published set is older than.
        for frame in value.as_array_mut().into_iter().flatten() {
            if record.is_none() && frame["event"]["type"] == "run_started" {
                frame["event"].as_object_mut().unwrap().remove("send_id");
            }
        }
        let text = serde_json::to_string(&value).unwrap() + "\n";
        if let Some(dir) = &record {
            fs::write(dir.join(name), &text).unwrap();
        } else {
            assert_eq!(
                fs::read_to_string(published.join(name)).unwrap(),
                text,
                "{name}"
            );
        }
        checksums.push_str(&format!("{:x}  {name}\n", Sha256::digest(text)));
    }
    let readme = fs::read(published.join("README.md")).unwrap();
    checksums.push_str(&format!("{:x}  README.md\n", Sha256::digest(readme)));
    if let Some(dir) = &record {
        fs::write(dir.join("SHA256SUMS"), checksums).unwrap();
    } else {
        assert_eq!(
            fs::read_to_string(published.join("SHA256SUMS")).unwrap(),
            checksums
        );
    }
}

struct Rig {
    f: Fixture,
    binding: Binding,
    session: String,
    run: String,
    router: Arc<Fake>,
}

impl Rig {
    async fn new(chat: bool) -> Self {
        Self::named(chat, "first").await
    }

    async fn named(chat: bool, send_id: &str) -> Self {
        let binding = owner();
        let f = crate::runner::stand_in::fixture();
        let session = binding.session_ref().unwrap();
        let router = Fake::new();
        *router.capabilities.lock().unwrap() = Some(["pool_block_runner".into()].into());
        f.runner.set_plan_pauses(true);
        f.runner.set_routing(Relay::new(router.clone()));
        f.call(&binding, "session.send", json!({"send_id":send_id, "prompt":send_id, "model":{"provider":"openai", "model":"model-a"}})).await.unwrap();
        f.handover_finished(&session).await;
        f.observe(&session).await;
        f.runner
            .store
            .write(&session, |tx| {
                let mut session: SessionRecord = tx.session()?.unwrap();
                session.head_scope = chat;
                tx.put_session(&session, START)
            })
            .unwrap();
        let run = f.runner.active_run_id(&session).unwrap();
        Self {
            f,
            binding,
            session,
            run,
            router,
        }
    }

    fn restart(&mut self) {
        self.f.restart();
        self.f.runner.set_plan_pauses(true);
        self.f.runner.set_routing(Relay::new(self.router.clone()));
    }

    async fn call(&self, method: &str, params: Value) -> Value {
        self.f
            .call(&self.binding, method, params)
            .await
            .unwrap_or_else(|err| panic!("{method}: {err:?}"))
    }

    async fn fail(&self, id: &str, time: Option<u64>) {
        let mut error = super::super::read::recorded_chatgpt_usage_limit();
        let mut body: Value =
            serde_json::from_str(error["response"]["body"].as_str().unwrap()).unwrap();
        body["error"]["resets_at"] = json!(time.map(|ms| ms / 1_000));
        error["response"]["body"] = json!(body.to_string());
        self.fail_with(id, error).await;
    }

    async fn fail_with(&self, id: &str, error: Value) {
        self.f.host.push(json!({"id":id,"type":"assistant","time":{"created":9000,"completed":9001},
            "finish":"error", "content":[{"type":"text","text":"API Error: synthetic failure"}], "error":error}));
        self.f.host.stop_turn(&self.f.host.only());
        self.f.observe(&self.session).await;
    }

    fn says(&self, answer: Value) {
        *self.router.pool_block.lock().unwrap() = Ok(answer);
    }

    fn offers(&self) -> usize {
        self.f.host.restart_offers.load(SeqCst)
    }

    async fn status(&self) -> Value {
        self.call("run.status", json!({"run_id": self.run})).await
    }

    async fn at(&self, now: u64) {
        self.f.clock.store(now, SeqCst);
        self.f.runner.sweep().await;
    }

    async fn frames(&self) -> Vec<Value> {
        let mut stream = self
            .f
            .runner
            .subscribe(&self.binding, &json!({"from":"start"}))
            .await
            .unwrap();
        self.f.runner.poll_later(&mut stream).await.unwrap()
    }
}

#[tokio::test]
async fn sends_queue_behind_the_same_account_paused_run_with_or_without_opt_in() {
    for opt_in in [false, true] {
        let rig = Rig::new(true).await;
        rig.f.runner.set_plan_waits(true);
        rig.says(json!({"blocked":true,"resets_at_ms":RESET}));
        rig.fail("failure", Some(RESET)).await;
        let before = rig.status().await;
        assert_eq!(before["state"], "paused");
        let mut send = json!({"send_id":"after", "prompt":"after"});
        if opt_in {
            send["wait_for_account"] = json!(true);
        }
        let reply = rig.call("session.send", send).await;
        assert_eq!(reply["state"], "pending");
        rig.f.handover_finished(&rig.session).await;
        rig.f.observe(&rig.session).await;
        assert_eq!(rig.status().await, before);
        assert_eq!(rig.offers(), 0);
        let run_id = reply["run_id"].as_str().expect("the queued send has a run");
        let _guard = rig.f.runner.lock(&rig.session).await;
        let (session, queued) = rig
            .f
            .runner
            .store
            .snapshot(&rig.session, |tx| {
                let run = tx.run_state::<RunRecord>(run_id)?.unwrap();
                Ok((
                    tx.session::<SessionRecord>()?.unwrap(),
                    tx.send::<crate::runner::SendRecord>(&run.send_id)?.unwrap(),
                ))
            })
            .unwrap();
        // An observation can defer the send for other reasons too. The immediate send path
        // must independently keep the send queued while the run is paused.
        assert!(!rig
            .f
            .runner
            .starter_has_turn(&rig.session, &session, &queued)
            .unwrap());
        let native = rig.f.host.only();
        let hosts = rig.f.host.sessions.lock().unwrap();
        assert!(hosts[&native].rows.iter().all(|row| row["text"] != "after"));
        assert!(hosts[&native].inbox.is_empty());
    }
}

#[tokio::test]
async fn pool_reset_follows_only_the_latest_account_answer_through_a_pause() {
    let mut rig = Rig::new(true).await;
    let pool = json!({"accounts":2,"resets_at_ms":START + 7_000,"limit_window":"five_hour"});
    *rig.router.answer.lock().unwrap() = Err(json!({"code":"account_pool_exhausted",
        "detail":{"pool_reset":pool,"retry_after_s":120}}));
    let decision = rig
        .f
        .runner
        .admit_account(&rig.session, "openai", "model-a", None, None, true)
        .await;
    assert!(
        matches!(decision, crate::routing::Admission::Refused(_)),
        "{decision:?}"
    );
    rig.fail("failure", Some(RESET)).await;
    for restart in [false, true] {
        if restart {
            rig.restart();
        }
        let status = rig.status().await;
        assert_eq!(status["state"], "paused", "{status}");
        assert_eq!(status["awaits"]["next_ms"], RESET);
        assert_eq!(status["awaits"]["pool_reset"], pool, "{status}");
        let head = rig.call("session.head", json!({})).await;
        assert_eq!(head["last_run_state"]["awaits"], status["awaits"]);
        let result = rig.call("run.result", json!({"run_id":rig.run})).await;
        assert_eq!(result["awaits"], status["awaits"]);
        if restart {
            use crate::runner::routing::tests_routing::record_pool_read;
            record_pool_read("paused", "run.status", &status);
            record_pool_read("paused", "run.result", &result);
            record_pool_read("paused", "session.head", &head);
        }
    }
    let first = PlanPause::new(
        &json!({"pool_reset":pool,"resets_at_ms":RESET}),
        START,
        None,
    );
    let next = PlanPause::new(
        &json!({"pool_reset":{"accounts":4},"resets_at_ms":RESET}),
        START,
        Some(&first),
    );
    assert_eq!(next.awaits().pool_reset.unwrap().accounts().get(), 4);
    let cleared = PlanPause::new(&json!({"resets_at_ms":RESET}), START, Some(&next));
    assert!(cleared.awaits().pool_reset.is_none());
    assert_eq!(cleared.resume_floor(), first.resume_floor());
}

#[tokio::test]
async fn session_hold_keeps_a_run_paused_after_the_plan_limit_resets() {
    let rig = Rig::new(true).await;
    rig.says(json!({"blocked":true,"resets_at_ms":RESET}));
    rig.fail("failure", Some(RESET)).await;
    rig.f.runner.set_session_holds(true);
    rig.call("session.hold", json!({"on":true,"rev":1})).await;
    rig.says(json!({"blocked":false}));
    rig.at(RESET + MINUTE).await;
    assert_eq!(rig.status().await["state"], "paused");
    assert_eq!(rig.status().await["awaits"]["reason"], "session_hold");
    assert_eq!(rig.offers(), 0);
    rig.call("session.hold", json!({"on":false,"rev":2})).await;
    rig.at(RESET + MINUTE).await;
    assert_eq!(rig.offers(), 1);
}

#[tokio::test]
async fn plan_pause_follows_a_new_reset_then_uses_prior_proof_to_resume_early() {
    let rig = Rig::new(true).await;
    rig.says(json!({"blocked":true,"resets_at_ms":RESET}));
    rig.fail("failure", Some(RESET)).await;
    rig.at(START).await;
    rig.says(json!({"blocked":true,"resets_at_ms":RESET + MINUTE}));
    rig.at(START + MINUTE).await;
    assert_eq!(rig.status().await["resume_not_before_ms"], RESET + MINUTE);
    assert_eq!(rig.status().await["error"]["resets_at_ms"], RESET);
    assert_eq!(rig.offers(), 0);
    rig.says(json!({"blocked":false}));
    rig.at(START + 2 * MINUTE).await;
    assert_eq!(rig.offers(), 1);
}

#[tokio::test]
async fn plan_pause_with_an_unreadable_router_waits_for_the_known_reset() {
    let rig = Rig::new(true).await;
    *rig.router.pool_block.lock().unwrap() = Err(CallFailure::Unreadable);
    rig.fail("failure", Some(RESET)).await;
    rig.at(START + MINUTE).await;
    rig.at(RESET - 1).await;
    assert_eq!(rig.status().await["state"], "paused");
    assert_eq!(rig.offers(), 0);
    rig.at(RESET).await;
    assert_eq!(rig.offers(), 1);
}

#[tokio::test]
async fn plan_pause_uses_a_fresh_recheck_instead_of_waiting_out_an_hour() {
    let mut rig = Rig::new(true).await;
    rig.says(json!({"blocked":false}));
    rig.fail("failure-0", None).await;
    let mut now = START;
    for (n, delay) in [1, 5, 15, 30].into_iter().enumerate() {
        now += delay * MINUTE;
        rig.at(now).await;
        assert_eq!(rig.offers(), n + 1);
        if n < 3 {
            rig.fail(&format!("untimed-{n}"), None).await;
        }
    }
    let reset = now + 11 * MINUTE;
    rig.fail("timed", Some(reset)).await;
    let due = rig.status().await["awaits"]["next_ms"].as_u64().unwrap();
    assert!((reset..=reset + 3000).contains(&due), "{due}");
    rig.restart();
    assert_eq!(rig.status().await["resume_not_before_ms"], due);
    let before = rig.offers();
    rig.at(due - 1).await;
    assert_eq!(rig.offers(), before);
    rig.at(due).await;
    assert_eq!(rig.offers(), before + 1);
    let head = rig.call("session.head", json!({})).await;
    assert_eq!(head["last_run_state"]["run_id"], rig.run, "{head}");
}

#[test]
fn a_nearby_reset_has_a_small_per_run_margin_and_keeps_its_original_time() {
    let mut due = std::collections::BTreeSet::new();
    for run in ["run-a", "run-b", "run-c"] {
        let mut pause = PlanPause::new(&json!({"resets_at_ms":RESET}), RESET - 10_000, None);
        pause.spread_early_retry(run);
        let wake = pause.resume_floor().unwrap();
        assert!((RESET + 1..=RESET + 3000).contains(&wake));
        assert_eq!(pause.cause_reset(), Some(RESET));
        assert_eq!(pause.awaits().next_ms, Some(wake));
        due.insert(wake);
    }
    assert_eq!(due.len(), 3);
}

#[test]
fn a_routing_delay_can_beat_backoff_but_a_stale_reset_cannot_loop() {
    let mut pause = PlanPause::new(&json!({}), START, None);
    pause.tries = 4;
    let mut timed = PlanPause::new(&json!({"retry_after_secs":660}), START, Some(&pause));
    let when = START + 11 * MINUTE;
    assert_eq!(timed.resume_floor(), Some(when));
    assert!(matches!(timed.look(PlanBlock::Open, when - 1), Look::Again(next) if next == when));
    assert!(matches!(timed.look(PlanBlock::Open, when), Look::Resume));
    timed.go_on(when);
    for error in [
        json!({"resets_at_ms":when}),
        json!({"retry_after_secs":0}),
        json!({}),
    ] {
        let mut stale = PlanPause::new(&error, when, Some(&timed));
        assert!(matches!(
            stale.look(PlanBlock::Open, when + MINUTE),
            Look::Again(_)
        ));
    }
}

#[test]
fn a_block_that_lifts_can_advance_one_late_retry_but_not_the_next_refusal() {
    let mut pause = PlanPause::new(&json!({}), START, None);
    pause.tries = 4;
    let blocked = PlanBlock::Blocked {
        retry_after_ms: None,
        resets_at_ms: Some(RESET),
    };
    assert!(matches!(pause.look(blocked, START), Look::Again(_)));
    let now = START + 2 * MINUTE;
    assert!(matches!(pause.look(PlanBlock::Open, now), Look::Resume));
    pause.go_on(now);
    let mut again = PlanPause::new(&json!({}), now, Some(&pause));
    assert!(matches!(
        again.look(PlanBlock::Open, now + MINUTE),
        Look::Again(_)
    ));
}

#[tokio::test]
async fn plan_pause_repeated_without_a_reset_backs_off_and_keeps_its_beginning_and_error() {
    let rig = Rig::new(true).await;
    rig.says(json!({"blocked":false}));
    rig.fail("failure-0", None).await;
    let original = rig.status().await;
    assert!(original.get("resume_not_before_ms").is_none());
    assert_eq!(original["awaits"]["since_ms"], START);
    let mut last_try = START;
    for (attempt, delay) in [1, 5, 15, 30, 60, 60].into_iter().enumerate() {
        let due = last_try + delay * MINUTE;
        rig.at(due - 1).await;
        assert_eq!(rig.offers(), attempt);
        rig.at(due).await;
        assert_eq!(rig.offers(), attempt + 1);
        rig.fail(&format!("failure-{}", attempt + 1), None).await;
        let paused = rig.status().await;
        assert_eq!(paused["state"], "paused", "{paused}");
        assert_eq!(paused["awaits"]["since_ms"], START);
        assert_eq!(paused["error"], original["error"]);
        last_try = due;
    }
    rig.at(START + restart::MAX_CHAT_PAUSE_MS).await;
    let ended = rig.status().await;
    assert_eq!(ended["state"], "error");
    assert_plan_pause_ended(&ended, &original, None);
    assert_eq!(rig.offers(), 6);
}

#[tokio::test]
async fn plan_pause_survives_restart_before_looking_and_before_the_replacement_step() {
    let mut rig = Rig::new(true).await;
    rig.says(json!({"blocked":false}));
    rig.fail("failure", Some(RESET)).await;
    let before = rig.status().await;
    rig.restart();
    rig.at(START + MINUTE).await;
    assert_eq!(rig.status().await, before);
    assert_eq!(rig.offers(), 0);
    rig.f.host.restart_waits_for_step.store(true, SeqCst);
    rig.at(RESET).await;
    let trigger = rig
        .f
        .runner
        .waiting_run(&rig.session)
        .unwrap()
        .unwrap()
        .restart
        .unwrap()
        .trigger()
        .unwrap()
        .to_owned();
    rig.restart();
    rig.f.host.stop_turn(&rig.f.host.only());
    rig.at(RESET).await;
    assert_eq!(
        rig.f
            .runner
            .waiting_run(&rig.session)
            .unwrap()
            .unwrap()
            .restart
            .unwrap()
            .trigger(),
        Some(trigger.as_str())
    );
    rig.f
        .runner
        .confirm_restart_step(&rig.session, &[&trigger])
        .await
        .unwrap();
    assert!(rig.f.runner.waiting_run(&rig.session).unwrap().is_none());
    assert_eq!(rig.status().await["state"], "active");
    let offers = rig.offers();
    rig.f
        .host
        .answer(&rig.f.host.only(), "The replacement step finished.");
    rig.restart();
    rig.f.observe(&rig.session).await;
    assert_eq!(rig.status().await["state"], "completed");
    assert_eq!(rig.offers(), offers);
}

fn assert_plan_pause_ended(ended: &Value, pause: &Value, reset: Option<u64>) {
    let mut values = json!({"provider":{"id":"openai"}});
    if let Some(reset) = reset {
        values["until"] = json!(reset);
    }
    assert_eq!(
        pause["error"]["detail"]["causes"],
        json!([{
            "code":"waits_for_plan","group":"wait","module":"llm-runner","started":"yes","values":values
        }])
    );
    values["window"] = json!("seven_day");
    let mut expected = pause["error"].clone();
    expected["detail"]["causes"] = json!([{
        "code":"plan_used_up","group":"limit","module":"llm-runner","started":"yes","values":values
    }]);
    assert_eq!(ended["error"], expected);
}

#[tokio::test]
async fn plan_pause_can_be_cancelled_before_the_reset() {
    let rig = Rig::new(true).await;
    rig.fail("failure", Some(RESET)).await;
    assert_eq!(rig.status().await["state"], "paused");
    assert_eq!(
        rig.call("run.cancel", json!({"run_id":rig.run})).await,
        "ack"
    );
    rig.at(RESET).await;
    assert_eq!(rig.status().await["state"], "cancelled");
    assert_eq!(rig.offers(), 0);
    assert_eq!(
        rig.frames()
            .await
            .iter()
            .filter(|frame| frame["event"]["type"] == "run_finished")
            .count(),
        1
    );
}

#[tokio::test]
async fn plan_pause_owns_the_idle_boundary_until_the_retry_settles() {
    let mut rig = Rig::new(true).await;
    rig.binding.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
    rig.f.host.held.store(true, SeqCst);
    rig.says(json!({"blocked":false}));
    rig.fail("failure", Some(RESET)).await;
    rig.call(
        "session.send",
        json!({"send_id":"next", "prompt":"next", "delivery":["idle_start"]}),
    )
    .await;
    rig.f.handover_finished(&rig.session).await;
    let offers = rig.f.host.delivery_offers.load(SeqCst);
    assert_eq!(rig.status().await["state"], "paused");
    rig.at(RESET).await;
    assert_eq!(rig.offers(), 1);
    assert_eq!(
        rig.f.host.delivery_offers.load(SeqCst),
        offers,
        "during restart"
    );
    let active = rig.status().await;
    assert_eq!(active["state"], "active", "{active}");
    // The host now reports idle and a second refusal in the same observation.
    // Starting the next turn first would give its account request the refusal.
    rig.fail("refused-again", Some(RESET + MINUTE)).await;
    let state = rig.status().await;
    assert_eq!(state["state"], "paused", "{state}");
    assert_eq!(rig.f.host.delivery_offers.load(SeqCst), offers, "{state}");
    rig.at(RESET + 5 * MINUTE).await;
    assert_eq!(rig.offers(), 2);
    rig.f.host.answer(&rig.f.host.only(), "finished");
    rig.f.observe(&rig.session).await;
    assert_eq!(rig.status().await["state"], "completed");
    rig.f.observe(&rig.session).await;
    assert_eq!(rig.f.host.delivery_offers.load(SeqCst), offers + 1);
}

#[tokio::test]
async fn plan_pause_queues_a_same_model_message_but_a_new_model_ends_the_wait() {
    let rig = Rig::new(true).await;
    rig.fail("failure", Some(RESET)).await;
    let pause = rig.status().await;
    rig.call(
        "session.send",
        json!({"send_id":"behind","prompt":"behind"}),
    )
    .await;
    rig.f.handover_finished(&rig.session).await;
    assert_eq!(
        rig.call("session.send_status", json!({"send_id":"behind"}))
            .await["state"],
        "pending"
    );
    assert_eq!(rig.status().await["state"], "paused");
    rig.call("session.send", json!({"send_id":"switch","prompt":"new model","model":{"provider":"openai","model":"model-b"}})).await;
    let ended = rig.status().await;
    assert_eq!(ended["state"], "error", "{ended}");
    assert_plan_pause_ended(&ended, &pause, Some(RESET));
    assert_eq!(rig.offers(), 0);
}

#[tokio::test]
async fn plan_pause_is_not_used_for_jobs_or_spent_billing() {
    let job = Rig::new(false).await;
    job.fail("failure", Some(RESET)).await;
    let status = job.status().await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["provider_code"], "account_limit_exhausted");
    let chat = Rig::new(true).await;
    chat.fail_with(
        "failure",
        json!({"type":"provider.quota","message":"credit spent"}),
    )
    .await;
    let status = chat.status().await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["provider_code"], "billing_exhausted");
}

#[tokio::test]
async fn plan_pause_record_without_its_new_member_is_an_ordinary_restart_wait() {
    let rig = Rig::new(true).await;
    rig.fail("failure", Some(RESET)).await;
    rig.f
        .runner
        .store
        .write(&rig.session, |tx| {
            let mut run: RunRecord = tx.run(&rig.run)?.unwrap();
            let mut old = serde_json::to_value(run.restart.take()).unwrap();
            assert!(old.as_object_mut().unwrap().remove("plan").is_some());
            assert!(old.get("kind").is_none());
            run.restart = Some(serde_json::from_value(old).unwrap());
            tx.put_run(&rig.run, &run)
        })
        .unwrap();
    rig.at(START).await;
    assert_eq!(rig.offers(), 1);
}

#[tokio::test]
async fn plan_pause_does_not_count_as_a_turn_a_host_update_must_drain() {
    let rig = Rig::new(true).await;
    rig.fail("failure", Some(RESET)).await;
    let counts = rig
        .f
        .runner
        .store
        .snapshot(&rig.session, |tx| {
            let session: SessionRecord = tx.session()?.unwrap();
            tx.drain_counts(&session.lineage)
        })
        .unwrap();
    assert_eq!(counts.0, 0);
    assert_eq!(rig.status().await["state"], "paused");
}

#[tokio::test]
async fn plan_pause_does_not_keep_an_idle_private_host_up() {
    let rig = Rig::new(true).await;
    *rig.f.host.idle_heads.lock().unwrap() = Some(std::time::Duration::from_secs(2));
    rig.f
        .runner
        .store
        .write(&rig.session, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.head = true;
            tx.put_session(&session, START)
        })
        .unwrap();
    rig.says(json!({"blocked":true,"resets_at_ms":RESET}));
    rig.fail("failure", Some(RESET)).await;
    rig.at(START + MINUTE).await;
    assert!(rig.f.runner.session(&rig.session).unwrap().unwrap().parked);
    assert_eq!(rig.status().await["state"], "paused");
    assert_eq!(rig.offers(), 0);
}

#[tokio::test]
async fn plan_pause_and_waiting_sends_are_independently_enabled() {
    let rig = Rig::new(true).await;
    rig.f.runner.set_plan_waits(true);
    rig.f.runner.set_plan_pauses(false);
    rig.fail("failure", Some(RESET)).await;
    assert_eq!(rig.status().await["state"], "error");
    assert_eq!(rig.offers(), 0);
}

#[tokio::test]
async fn plan_pause_refuses_a_late_account_request_without_saying_the_run_ended() {
    let rig = Rig::new(true).await;
    rig.fail("failure", Some(RESET)).await;
    let asks = rig.router.account_requests().len();
    let reply = rig.f.runner.route_account_reply(&rig.session, &json!({
        "op":"account_for", "provider":"openai", "model":"model-a", "step":"main", "refusals":true
    })).await;
    assert!(reply["choice"].is_null(), "{reply}");
    assert_eq!(reply["refused"]["routing_code"], "account_limit");
    assert_eq!(rig.router.account_requests().len(), asks);
    assert_eq!(rig.status().await["state"], "paused");
}

#[tokio::test]
async fn plan_pause_reads_and_replay_agree_and_the_run_ends_only_after_one_resume() {
    let rig = Rig::new(true).await;
    rig.says(json!({"blocked":false}));
    rig.f.host.answer_calling(
        &rig.f.host.only(),
        "using a tool before the limit",
        "kept-call",
    );
    rig.f.observe(&rig.session).await;
    rig.fail("failure", Some(RESET)).await;
    let status = rig.status().await;
    let result = rig.call("run.result", json!({"run_id":rig.run})).await;
    let head = rig.call("session.head", json!({})).await;
    let frames = rig.frames().await;
    let events: Vec<_> = frames.iter().map(|frame| &frame["event"]).collect();
    let paused: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "run_paused")
        .collect();
    assert_eq!(paused.len(), 1, "{events:?}");
    assert!(
        !events.iter().any(|e| e["type"] == "run_finished"),
        "{events:?}"
    );
    assert_eq!(status["state"], "paused", "{status}");
    assert_eq!(result["state"], "paused");
    assert_eq!(result["error"], status["error"]);
    assert!(result.get("resume_not_before_ms").is_none());
    assert!(head.get("last_run_error").is_none());
    assert_eq!(head["last_run_state"]["run_id"], rig.run);
    assert_eq!(
        status["awaits"],
        json!({"party":"runner","reason":"account_limit","since_ms":START,"next_ms":RESET})
    );
    for surface in [&result, &head["last_run_state"], paused[0]] {
        assert_eq!(surface["reason"], "account_limit");
        assert_eq!(surface["awaits"], status["awaits"]);
    }
    for surface in [&status, &head["last_run_state"], paused[0]] {
        assert_eq!(surface["resume_not_before_ms"], RESET);
    }
    rig.at(RESET - 1).await;
    assert_eq!(rig.offers(), 0);
    rig.at(RESET).await;
    rig.at(RESET + MINUTE).await;
    assert_eq!(rig.offers(), 1);
    assert_eq!(rig.status().await["state"], "active");
    rig.f.host.answer(&rig.f.host.only(), "answer after reset");
    rig.f.observe(&rig.session).await;
    let status = rig.status().await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(status.get("error").is_none());
    assert_eq!(
        rig.frames()
            .await
            .iter()
            .filter(|frame| frame["event"]["type"] == "run_finished")
            .count(),
        1
    );
    let page = rig.call("session.read", json!({})).await;
    assert!(
        !page.to_string().contains("API Error: synthetic failure"),
        "{page}"
    );
    assert!(page.to_string().contains("answer after reset"), "{page}");
}
