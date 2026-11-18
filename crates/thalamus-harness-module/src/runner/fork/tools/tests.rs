use super::*;
use crate::native_tools::Registration;
use crate::opencode2::{Opencode2Host, HARNESS};
use crate::runner::{stand_in, tests::send};
use std::time::Duration;
use tokio::sync::{mpsc, Notify};

const GENERATION: u64 = 4;
const UNAVAILABLE: &str = "This tool isn't available on a quick question.";
const DIGEST: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

#[derive(Default)]
struct Probe {
    opens: Mutex<Vec<(String, BindIdentity, SessionScope)>>,
    requests: Mutex<Vec<Value>>,
    sent: Notify,
    withdrawn: Notify,
    let_withdraw_finish: Notify,
    pending: bool,
}

#[async_trait::async_trait]
impl Provider for Arc<Probe> {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        Ok(vec!["read-provider".into()])
    }

    async fn open(
        &self,
        provider: &str,
        bind: Option<&BindIdentity>,
        scope: Option<&SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        self.opens.lock().unwrap().push((
            provider.to_owned(),
            bind.unwrap().clone(),
            scope.unwrap().clone(),
        ));
        Ok(OpenedRoute {
            route: self.clone(),
            pushes: mpsc::channel(1).1,
        })
    }
}

#[async_trait::async_trait]
impl Route for Probe {
    async fn request(&self, body: Value, _budget: Duration) -> Result<Value, Outcome> {
        let is_withdraw = body["name"] == "tool.withdraw";
        let earlier_withdrawals = {
            let mut requests = self.requests.lock().unwrap();
            let earlier = requests
                .iter()
                .filter(|request| request["name"] == "tool.withdraw")
                .count();
            requests.push(body);
            earlier
        };
        if is_withdraw {
            self.withdrawn.notify_one();
            if self.pending && earlier_withdrawals == 0 {
                return Err(Outcome::ProviderError {
                    code: "withdraw_pending".into(),
                    message: String::new(),
                    detail: Value::Null,
                });
            }
            if self.pending {
                self.let_withdraw_finish.notified().await;
            }
            return Ok(json!({"answer": "withdrawn"}));
        }
        self.sent.notify_one();
        if self.pending {
            std::future::pending().await
        } else {
            Ok(json!({"content": [{"type": "text", "text": "snapshot read"}]}))
        }
    }

    async fn close(&self) {}
}

struct Rig {
    _fixture: stand_in::Fixture,
    runner: Arc<Runner>,
    probe: Arc<Probe>,
    forks: Arc<Forks>,
    owner: Binding,
    fork: ForkRecord,
}

impl Rig {
    async fn new(pending: bool) -> Self {
        let fixture = stand_in::fixture();
        let owner = stand_in::owner();
        let reference = owner.session_ref().unwrap();
        fixture
            .call(&owner, "session.send", send("head", "send"))
            .await
            .unwrap();
        fixture.handover_finished(&reference).await;
        fixture.host.answer(&fixture.host.only(), "head reply");
        fixture.observe(&reference).await;
        let session = fixture.runner.session(&reference).unwrap().unwrap();
        let at = fixture
            .runner
            .store
            .read(&reference, |tx| tx.newest_host_mid(&session.lineage))
            .unwrap()
            .unwrap();
        let fork: ForkRecord = serde_json::from_value(json!({
            "fork_id":"fork_probe", "session_ref":reference, "principal":"prefrontal-core",
            "head":session.host.as_ref().unwrap().id.0, "child":"ses_fork_probe",
            "at":at, "prepared_at_ms":0, "active_at_ms":0,
        }))
        .unwrap();
        let host = Arc::new(Opencode2Host::new(
            fixture.ledger.clone(),
            serde_json::from_value(json!({"executable":"unused", "plugin":"unused"})).unwrap(),
            fixture._dir.path(),
        ));
        let forks = host.forks().clone();
        let probe = Arc::new(Probe {
            pending,
            ..Probe::default()
        });
        let runner = Runner::with_hosts_and_clock(
            fixture.store.clone(),
            crate::high_water::test_handle(&fixture.store),
            fixture.ledger.clone(),
            BTreeMap::from([(HARNESS.into(), host as Arc<dyn host::Host>)]),
            Some(Arc::new(probe.clone())),
            Arc::new(|| 1_000_000),
        )
        .unwrap();
        runner
            .store
            .write(&reference, |tx| {
                tx.put_fork(&fork.fork_id, &fork.child, &fork)
            })
            .unwrap();
        let rig = Self {
            _fixture: fixture,
            runner,
            probe,
            forks,
            owner,
            fork,
        };
        rig.set_generation(GENERATION, "read-provider", true);
        rig
    }

    fn head(&self) -> SessionRecord {
        self.runner
            .session(&self.fork.session_ref)
            .unwrap()
            .unwrap()
    }

    fn write_head(&self, head: &SessionRecord) {
        self.runner
            .store
            .write(&self.fork.session_ref, |tx| tx.put_session(head, 1_000_000))
            .unwrap();
    }

    fn set_generation(&self, generation: u64, provider: &str, read_only: bool) {
        let mut head = self.head();
        let mut read = CatalogTool::new("read", DIGEST, generation, json!({"type":"object"}));
        read.read_only = read_only;
        head.baseline.applied_generation = generation;
        head.registrations_generation = Some(generation);
        head.registrations = vec![Registration {
            module_id: provider.into(),
            preset: Some("preset".into()),
            names: vec!["read".into(), "write".into(), "unlisted".into()],
            dropped: vec![],
        }];
        head.frozen.make_mut().insert(
            super::session_change::HOST_TOOLS.into(),
            json!([
                read,
                CatalogTool::new("write", DIGEST, 1, json!({"type":"object"})),
                CatalogTool::new("unlisted", DIGEST, 1, json!({"type":"object"})).with_read_only(),
            ]),
        );
        self.write_head(&head);
    }

    fn flight(
        &self,
        run_id: &str,
        allowed_tools: Option<Vec<String>>,
        limit: Duration,
    ) -> (super::state::Claim, Arc<Flight>) {
        let mut claim = self.forks.claim(&self.fork.fork_id).unwrap();
        let flight = Arc::new(Flight::new(
            self.fork.fork_id.clone(),
            format!("ask-{run_id}"),
            1,
            run_id.into(),
            self.fork.session_ref.clone(),
            self.fork.child.clone(),
            json!({"at":self.fork.at}),
            None,
            json!({"managed":true, "tools":[]}),
        ));
        if allowed_tools.is_some() {
            let run = ToolRun::new(
                &flight,
                AskPolicy {
                    allowed_tools,
                    framing: None,
                },
                Instant::now() + limit,
            );
            assert!(flight.tool_run.set(Arc::new(run)).is_ok());
        }
        claim.fly(flight.clone());
        (claim, flight)
    }

    fn with_tools(&self, run_id: &str) -> (super::state::Claim, Arc<Flight>) {
        self.flight(
            run_id,
            Some(vec!["read".into(), "write".into()]),
            Duration::from_secs(600),
        )
    }

    fn freeze(&self, flight: &Flight, generation: Option<u64>) {
        self.runner
            .fork_tool_base(HARNESS, &flight.fork_id, &flight.run_id, generation);
    }

    async fn step(&self, flight: &Flight) -> Value {
        self.runner
            .fork_step_for(HARNESS, &flight.fork_id, &flight.run_id)
            .await
    }

    async fn call(&self, flight: &Flight, step: u64, name: &str, args: Value) -> Outcome {
        self.runner
            .fork_tool_execute(
                HARNESS,
                &flight.fork_id,
                &flight.run_id,
                step,
                name,
                "model-call",
                args,
            )
            .await
    }
}

fn completed(text: &str) -> Outcome {
    Outcome::Completed {
        result: json!({"content":[{"type":"text","text":text}]}),
    }
}

#[tokio::test]
async fn catalog_mismatch_after_a_refresh_or_unknown_generation_dispatches_nothing() {
    for generation in [Some(GENERATION), None] {
        let rig = Rig::new(false).await;
        rig.set_generation(GENERATION + 1, "new-provider", true);
        let (_claim, flight) = rig.with_tools("run-a");
        rig.freeze(&flight, generation);
        assert_eq!(rig.step(&flight).await["step"], 1);
        assert_eq!(
            rig.call(&flight, 1, "read", json!({})).await,
            completed(UNAVAILABLE)
        );
        assert!(rig.probe.opens.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn frozen_catalog_controls_dispatch_and_leaves_the_head_untouched() {
    let rig = Rig::new(false).await;
    let (_claim, flight) = rig.with_tools("run-a");
    let original = rig.head();
    let pin = format!(
        "tp1:read:{}:{GENERATION}",
        original.frozen["host_tools"][0]["schema_digest"]
            .as_str()
            .unwrap()
    );
    rig.freeze(&flight, Some(GENERATION));
    rig.set_generation(GENERATION + 1, "new-provider", false);
    let before = serde_json::to_value(rig.head()).unwrap();
    assert_eq!(rig.step(&flight).await["step"], 1);
    for refused in ["write", "unlisted", "unoffered"] {
        assert_eq!(
            rig.call(&flight, 1, refused, json!({})).await,
            completed(UNAVAILABLE)
        );
    }
    assert_eq!(
        rig.call(&flight, 1, "read", json!({})).await,
        completed("snapshot read")
    );
    assert_eq!(
        rig.call(&flight, 1, "read", json!({})).await,
        completed("snapshot read")
    );
    let requests = rig.probe.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    for request in requests.iter() {
        let key = request["call_key"].as_str().unwrap();
        assert!(key.starts_with("run-a/"));
        assert_eq!(
            *request,
            json!({"name":"read", "schema_pin":pin, "preset":"preset",
            "arguments":{}, "tool_call_id":"model-call", "fork_id":rig.fork.fork_id, "call_key":key})
        );
        assert!(rig
            .runner
            .store
            .read(&rig.fork.session_ref, |tx| tx.tool_call_record(key))
            .unwrap()
            .is_none());
    }
    assert_ne!(requests[0]["call_key"], requests[1]["call_key"]);
    let opens = rig.probe.opens.lock().unwrap();
    assert_eq!(opens.len(), 2);
    for (provider, bind, scope) in opens.iter() {
        assert_eq!(provider, "read-provider");
        assert_eq!(*bind, original.session_bind().identity);
        assert_eq!(Some(scope), original.launch.scope.as_ref());
    }
    assert_eq!(serde_json::to_value(rig.head()).unwrap(), before);
    assert!(!rig
        .runner
        .live_events
        .lock()
        .unwrap()
        .contains_key(&rig.fork.session_ref));
}

#[tokio::test]
async fn routing_argument_is_refused_even_when_null_and_not_forwarded() {
    let rig = Rig::new(false).await;
    let (_claim, flight) = rig.with_tools("run-a");
    let mut catalog = FrozenCatalog::from_session(&rig.head(), GENERATION).unwrap();
    catalog.tools.get_mut("read").unwrap().routing_arg = Some("computer".into());
    flight
        .tool_run
        .get()
        .unwrap()
        .freeze_catalog(&flight, || Some(Arc::new(catalog)));
    assert_eq!(rig.step(&flight).await["step"], 1);
    for value in [json!("local"), Value::Null] {
        assert_eq!(
            rig.call(&flight, 1, "read", json!({"computer": value}))
                .await,
            completed(UNAVAILABLE)
        );
    }
    assert!(rig.probe.opens.lock().unwrap().is_empty());
}

#[tokio::test]
async fn only_step_one_checks_the_base_and_reply_eight_can_finish_without_a_ninth_send() {
    let rig = Rig::new(false).await;
    let (_claim, flight) = rig.with_tools("run-a");
    rig.freeze(&flight, Some(GENERATION));
    assert_eq!(rig.step(&flight).await["step"], 1);
    assert!(matches!(flight.gate.get(), Some(Ok(()))));
    let mut head = rig.head();
    head.lineage = "no-new-lineage-entries".into();
    rig.write_head(&head);
    assert!(!rig.runner.fork_base_stands(&flight));
    for step in 2..=8 {
        let answer = rig.step(&flight).await;
        assert_eq!(answer["step"], step, "{answer}");
        assert_eq!(answer["run_id"], "run-a");
        assert_eq!(answer["fork_id"], rig.fork.fork_id);
        assert_eq!(answer["tools"], json!([]));
        if step == 8 {
            assert_eq!(
                answer["append"],
                "Answer now from what you have; no more tools."
            );
        } else {
            assert!(answer.get("append").is_none());
        }
    }
    assert_eq!(
        rig.call(&flight, 8, "read", json!({})).await,
        completed(UNAVAILABLE)
    );
    assert!(rig.probe.opens.lock().unwrap().is_empty());
    assert_eq!(rig.step(&flight).await["refused"], STEP_LIMIT);
    assert_eq!(flight.steps(), 8);

    let run = flight.tool_run.get().unwrap();
    for (content, finish) in [
        (
            json!([{"type":"text","text":"reply eight"}]),
            ForkFinish::EndTurn,
        ),
        (
            json!([{"type":"text","text":"reply eight"}, {"type":"tool"},
            {"type":"text","text":"not pre-call text"}]),
            ForkFinish::StepLimit,
        ),
    ] {
        let eighth = json!({"type":"assistant", "id":"eighth", "model":{"providerID":"p","id":"m"},
            "time":{"completed":7}, "tokens":{"input":50,"output":2,"cache":{"read":0,"write":0}},
            "content":content});
        let mut rows: Vec<_> = (1..8).map(|step| json!({
            "type":"assistant", "id":format!("earlier-{step}"), "model":{"providerID":"p","id":"m"},
            "time":{"completed":step}, "tokens":{"input":3,"output":2,"cache":{"read":0,"write":0}},
            "content":[{"type":"text","text":"earlier tool reply"}, {"type":"tool"}]
        })).collect();
        rows.push(eighth.clone());
        if finish == ForkFinish::StepLimit {
            rows.push(json!({"type":"assistant", "id":"error", "error":{"message":STEP_LIMIT}}));
        }
        let hosted = rows_reply_for_steps(&rows, flight.steps());
        assert_eq!(hosted.usage.steps, 8);
        assert_eq!(hosted.messages.len(), 8);
        assert_eq!(hosted.messages.last().unwrap(), "eighth");
        let direct = run.finish_reply(&flight, rows_reply(&[eighth]));
        for reply in [hosted, direct] {
            let decided = decide_reply("question", reply);
            assert_eq!(decided.reply.finish, finish);
            assert_eq!(decided.reply.answer, "reply eight");
            assert!(!decided.ends);
        }
    }
}

#[tokio::test]
async fn no_opt_in_preserves_the_legacy_single_send_and_refusal() {
    let rig = Rig::new(false).await;
    let base_params = json!({"fork_id":"fork_probe", "ask_id":"quick", "question":"hello"});
    assert!(!rig.runner.fork_tools_on(HARNESS));
    for field in ["allowed_tools", "framing"] {
        let mut params = base_params.clone();
        params[field] = json!("unavailable");
        let refused = rig.runner.fork_ask(&rig.owner, &params).await.unwrap_err();
        assert_eq!(refused.detail, Some(json!({"field":field})));
    }
    rig.runner.set_fork_tools_on(HARNESS, true);
    let (_claim, flight) = rig.flight("legacy", None, Duration::from_secs(1));
    // No continuation or run marker is added to the legacy reply, even with the
    // capability configured for the harness.
    assert_eq!(
        rig.runner.fork_step(&flight).await,
        json!({
            "managed":true, "tools":[], "fork":{"at":rig.fork.at},
        })
    );
    assert_eq!(
        rig.runner.fork_step(&flight).await,
        json!({"managed":true, "refused":"fork_step_limit"})
    );
    assert_eq!(
        rig.call(&flight, 1, "read", json!({})).await,
        Outcome::Cancelled
    );
    assert!(rig.probe.opens.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn stale_attempt_one_cannot_join_cancel_or_answer_the_next_attempt_one() {
    let rig = Rig::new(true).await;
    let (claim, first) = rig.with_tools("run-a");
    rig.freeze(&first, Some(GENERATION));
    assert_eq!(rig.step(&first).await["step"], 1);
    drop(claim);
    let (_claim, second) = rig.with_tools("run-b");
    assert_eq!(first.attempt, second.attempt);
    rig.freeze(&first, None);
    rig.freeze(&second, Some(GENERATION));
    assert_eq!(rig.step(&first).await["refused"], NOT_ASKING);
    assert_eq!(rig.step(&second).await["step"], 1);
    assert_eq!(
        rig.call(&first, 1, "read", json!({})).await,
        Outcome::Cancelled
    );
    assert!(!rig
        .runner
        .fork_tool_cancel(HARNESS, &first.fork_id, &first.run_id));
    assert!(rig.probe.opens.lock().unwrap().is_empty());

    let execute = rig.call(&second, 1, "read", json!({}));
    let check = async {
        rig.probe.sent.notified().await;
        let run = second.tool_run.get().unwrap();
        let key = rig.probe.requests.lock().unwrap()[0]["call_key"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(!run.result(
            &first.fork_id,
            &first.run_id,
            &key,
            completed("wrong answer")
        ));
        assert_eq!(
            run.wait(&first.fork_id, &first.run_id, &key).await,
            Outcome::Cancelled
        );
        assert!(run.result(
            &second.fork_id,
            &second.run_id,
            &key,
            completed("right answer")
        ));
    };
    let (outcome, ()) = tokio::join!(execute, check);
    assert_eq!(outcome, completed("right answer"));
}

#[derive(Clone, Copy, Debug)]
enum Stop {
    Timeout,
    End,
    Revoke,
    Finish,
    Cancel,
}

#[tokio::test(start_paused = true)]
async fn every_run_boundary_rejects_late_work_and_withdraws_dispatched_calls() {
    for stop in [
        Stop::Timeout,
        Stop::End,
        Stop::Revoke,
        Stop::Finish,
        Stop::Cancel,
    ] {
        let rig = Rig::new(true).await;
        let (claim, flight) =
            rig.flight("run-a", Some(vec!["read".into()]), Duration::from_secs(20));
        rig.freeze(&flight, Some(GENERATION));
        assert_eq!(rig.step(&flight).await["step"], 1);
        let execute = rig.call(&flight, 1, "read", json!({}));
        let stop_run = async {
            rig.probe.sent.notified().await;
            match stop {
                Stop::Timeout => tokio::time::advance(Duration::from_secs(20)).await,
                Stop::End => {
                    rig.runner
                        .fork_end(&rig.owner, &json!({"fork_id":rig.fork.fork_id}))
                        .await
                        .unwrap();
                }
                Stop::Revoke => rig
                    .runner
                    .fork_refreshed(&rig.owner, &json!({"fork_callers":[]})),
                Stop::Finish => {
                    flight.tool_run.get().unwrap().close(RunClose::Finished);
                }
                Stop::Cancel => {
                    assert!(rig
                        .runner
                        .fork_tool_cancel(HARNESS, &flight.fork_id, &flight.run_id))
                }
            }
        };
        let (outcome, ()) = tokio::join!(execute, stop_run);
        assert_eq!(outcome, Outcome::Cancelled, "{stop:?}");
        assert_eq!(
            rig.call(&flight, 1, "read", json!({})).await,
            Outcome::Cancelled
        );
        assert_eq!(rig.step(&flight).await["refused"], NOT_ASKING);
        let (key, call) = flight
            .tool_run
            .get()
            .unwrap()
            .calls()
            .by_key
            .iter()
            .map(|(key, state)| (key.clone(), state.call.clone()))
            .next()
            .unwrap();
        let run = flight.tool_run.get().unwrap();
        assert!(!run.result(&flight.fork_id, &flight.run_id, &key, completed("late")));
        drop(claim);
        assert!(!rig.forks.busy(&flight.fork_id));
        rig.probe.withdrawn.notified().await;
        {
            let requests = rig.probe.requests.lock().unwrap();
            assert_eq!(
                requests[1],
                json!({"name":"tool.withdraw","arguments":{"call_key":key}})
            );
        }
        // The first withdrawal is pending. It retries after the claim is gone.
        if matches!(stop, Stop::Timeout) {
            let (_new_claim, successor) = rig.with_tools("run-b");
            rig.freeze(&successor, Some(GENERATION));
            assert_eq!(rig.step(&successor).await["step"], 1);
            assert!(call.withdrawal.lock().unwrap().is_none());
        }
        rig.probe.withdrawn.notified().await;
        rig.probe.let_withdraw_finish.notify_one();
        tokio::task::yield_now().await;
        assert_eq!(
            *call.withdrawal.lock().unwrap(),
            Some(json!({"answer":"withdrawn"}))
        );
        assert!(!run.result(
            &flight.fork_id,
            &flight.run_id,
            &key,
            completed("after withdrawal")
        ));
    }
}

#[tokio::test]
async fn revocation_between_send_and_callback_never_opens_a_route() {
    let rig = Rig::new(false).await;
    let (_claim, flight) = rig.with_tools("run-a");
    rig.freeze(&flight, Some(GENERATION));
    assert_eq!(rig.step(&flight).await["step"], 1);
    rig.runner
        .fork_refreshed(&rig.owner, &json!({"fork_callers":["someone-else"]}));
    assert_eq!(
        rig.call(&flight, 1, "read", json!({})).await,
        Outcome::Cancelled
    );
    assert!(rig.probe.opens.lock().unwrap().is_empty());
    assert!(rig.probe.requests.lock().unwrap().is_empty());
}
