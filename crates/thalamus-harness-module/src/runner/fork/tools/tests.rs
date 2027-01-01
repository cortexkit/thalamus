use crate::management::SessionScope;
use crate::native_tools;
use crate::native_tools::OpenedRoute;
use crate::native_tools::Outcome;
use crate::native_tools::Provider;
use crate::native_tools::Registration;
use crate::native_tools::Route;
use crate::opencode2::{Opencode2Host, HARNESS};
use crate::payer::report::Row;
use crate::runner::fork::decide_reply;
use crate::runner::fork::fork_answer_row;
use crate::runner::fork::rows_reply;
use crate::runner::fork::rows_reply_for_steps;
use crate::runner::fork::state::Flight;
use crate::runner::fork::state::Forks;
use crate::runner::fork::tools::CallRoute;
use crate::runner::fork::tools::FrozenCatalog;
use crate::runner::fork::tools::RunClose;
use crate::runner::fork::tools::*;
use crate::runner::fork::AskRecord;
use crate::runner::fork::FlightRecord;
use crate::runner::fork::ForkBill;
use crate::runner::fork::ForkRecord;
use crate::runner::fork::ForkReply;
use crate::runner::fork::ReplyFinish;
use crate::runner::fork::NOT_ASKING;
use crate::runner::fork::STEP_LIMIT;
use crate::runner::host;
use crate::runner::Binding;
use crate::runner::Runner;
use crate::runner::SessionRecord;
use crate::runner::HOST_TOOLS;
use crate::runner::{stand_in, tests::send};
use crate::RunnerAssembly;
use cortexkit_role_llm_runner::errors;
use cortexkit_role_llm_runner::fork_answer::ForkFinish;
use cortexkit_role_llm_runner::run::StepUsage;
use cortexkit_role_llm_runner::usage::RunUsage;
use cortexkit_role_tool_provider::catalog::CatalogTool;
use serde::Deserialize;
use serde_json::json;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use subc_protocol::BindIdentity;
use tokio::sync::{mpsc, Notify};
use tokio::time::Instant;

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
    reply: Mutex<Option<Value>>,
    withdraw_reply: Option<Value>,
}

/// The provider around a [`Probe`]. (`Provider` belongs to the runner crate, so it can't
/// be implemented for `Arc<Probe>` directly.)
struct ProbeProvider(Arc<Probe>);

#[async_trait::async_trait]
impl Provider for ProbeProvider {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        Ok(vec!["read-provider".into()])
    }

    async fn open(
        &self,
        provider: &str,
        bind: Option<&BindIdentity>,
        scope: Option<&SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        self.0.opens.lock().unwrap().push((
            provider.to_owned(),
            bind.unwrap().clone(),
            scope.unwrap().clone(),
        ));
        Ok(OpenedRoute {
            route: self.0.clone(),
            pushes: mpsc::channel(1).1,
        })
    }
}

#[async_trait::async_trait]
impl Route for Probe {
    fn declares_tool_result_v1(&self) -> bool {
        true
    }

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
            return Ok(self
                .withdraw_reply
                .clone()
                .unwrap_or_else(|| json!({"answer": "withdrawn"})));
        }
        self.sent.notify_one();
        if self.pending {
            std::future::pending().await
        } else {
            Ok(self
                .reply
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(|| json!({"content": [{"type": "text", "text": "snapshot read"}]})))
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
        let pi = Arc::new(crate::pi_head::PiHeadHost::new(fixture.ledger.clone()).unwrap());
        let probe = Arc::new(Probe {
            pending,
            ..Probe::default()
        });
        let runner = Runner::with_hosts_and_clock(
            fixture.store.clone(),
            crate::high_water::test_handle(&fixture.store),
            fixture.ledger.clone(),
            BTreeMap::from([
                (HARNESS.into(), host as Arc<dyn host::Host>),
                (crate::runner::host::PI.into(), pi as Arc<dyn host::Host>),
            ]),
            Some(Arc::new(ProbeProvider(probe.clone()))),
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

    fn restart(&self, probe: Arc<Probe>) -> (Arc<Runner>, std::path::PathBuf) {
        // Open a snapshot through a new store and host. The first instance stays alive
        // solely to keep its provider request outstanding at the snapshot boundary.
        let dir = self._fixture._dir.path().join("restarted");
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("store.db");
        rusqlite::Connection::open(self._fixture._dir.path().join("store.db"))
            .unwrap()
            .execute("VACUUM INTO ?1", [path.to_str().unwrap()])
            .unwrap();
        let (store, ledger) = crate::tests::open(&path);
        let host = Arc::new(Opencode2Host::new(
            ledger.clone(),
            serde_json::from_value(json!({"executable":"unused", "plugin":"unused"})).unwrap(),
            &dir,
        ));
        let runner = Runner::with_hosts_and_clock(
            store.clone(),
            crate::high_water::test_handle(&store),
            ledger,
            BTreeMap::from([(HARNESS.into(), host as Arc<dyn host::Host>)]),
            Some(Arc::new(ProbeProvider(probe))),
            Arc::new(|| 1_000_000),
        )
        .unwrap();
        runner.set_fork_tools_on(HARNESS, true);
        (runner, path)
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
            crate::runner::HOST_TOOLS.into(),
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
    ) -> (crate::runner::fork::tools::state::Claim, Arc<Flight>) {
        self.flight_on(HARNESS, run_id, allowed_tools, limit)
    }

    fn flight_on(
        &self,
        harness: &str,
        run_id: &str,
        allowed_tools: Option<Vec<String>>,
        limit: Duration,
    ) -> (crate::runner::fork::tools::state::Claim, Arc<Flight>) {
        let mut claim = self
            .runner
            .fork_host(harness)
            .unwrap()
            .forks()
            .claim(&self.fork.fork_id)
            .unwrap();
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
            let policy = AskPolicy {
                allowed_tools,
                framing: None,
            };
            let ask = AskRecord {
                question: "Question?".into(),
                effort: None,
                policy: policy.clone(),
                attempts: 1,
                answer: None,
                written: None,
                run_id: None,
                flight: Some(FlightRecord::new(1, run_id.into(), "question".into())),
            };
            self.runner
                .store
                .write(&flight.session_ref, |tx| {
                    tx.put_fork_ask(&flight.fork_id, &flight.ask_id, &ask)
                })
                .unwrap();
            let run = ToolRun::new(&flight, policy, Instant::now() + limit);
            assert!(flight.tool_run.set(Arc::new(run)).is_ok());
        }
        claim.fly(flight.clone());
        (claim, flight)
    }

    pub(crate) fn with_tools(
        &self,
        run_id: &str,
    ) -> (crate::runner::fork::tools::state::Claim, Arc<Flight>) {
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
                None,
            )
            .await
    }

    fn ask_record(&self, flight: &Flight) -> AskRecord {
        self.runner
            .store
            .read(&flight.session_ref, |tx| {
                tx.fork_ask(&flight.fork_id, &flight.ask_id)
            })
            .unwrap()
            .unwrap()
    }

    fn payer_rows(&self) -> Vec<Row> {
        payer_rows(&self._fixture._dir.path().join("store.db"))
    }
}

fn payer_rows(path: &std::path::Path) -> Vec<Row> {
    rusqlite::Connection::open(path)
        .unwrap()
        .prepare("SELECT row FROM harness_runner_payer_outbox ORDER BY seq")
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .map(|row| serde_json::from_str(&row.unwrap()).unwrap())
        .collect()
}

fn completed(text: &str) -> Outcome {
    Outcome::Completed {
        result: json!({"content":[{"type":"text","text":text}]}),
    }
}

#[tokio::test]
async fn fork_call_route_advertises_only_tool_result_v1() {
    let route = CallRoute {
        provider: "read-provider".into(),
        bind: BindIdentity::new(HARNESS, "ses_host"),
        scope: native_tools::tests::scope(),
        pre_tool: None,
    };
    let (opened, _peer, body, _connection) =
        native_tools::tests::sdk::opened_with(|provider| async move {
            route.open(provider.as_ref()).await.unwrap()
        })
        .await;
    assert_eq!(body["consumer_capabilities"], json!(["tool-result/v1"]));
    opened.route.close().await;
}

#[tokio::test]
async fn fork_call_refuses_unsolicited_held_and_yielded_replies() {
    let rig = Rig::new(false).await;
    let mut head = rig.head();
    head.frozen
        .make_mut()
        .get_mut(crate::runner::HOST_TOOLS)
        .unwrap()[0]["result_format"] = json!("tool-result/v1");
    rig.write_head(&head);
    let (_claim, flight) = rig.with_tools("run-a");
    rig.freeze(&flight, Some(GENERATION));
    assert_eq!(rig.step(&flight).await["step"], 1);

    for held in [
        json!({"reason": "running"}),
        json!({"reason": "running", "yielded": true}),
    ] {
        *rig.probe.reply.lock().unwrap() = Some(json!({
            "content": [{"type": "text", "text": "interim result"}], "held": held,
        }));
        assert_eq!(
            tokio::time::timeout(
                Duration::from_secs(2),
                rig.call(&flight, 1, "read", json!({}))
            )
            .await
            .expect("fork waited after an unsolicited held or yielded reply"),
            completed(UNAVAILABLE),
            "held marker: {held}",
        );
    }
    assert_eq!(rig.probe.requests.lock().unwrap().len(), 2);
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

/// A fork's tool calls pass the checks that the head's plan names: they run with the arguments
/// a check left, and a denied one is never sent. Neither can make the fork's call choose a
/// computer.
#[tokio::test]
async fn a_forks_calls_pass_the_checks_of_the_heads_plan() {
    let rig = Rig::new(false).await;
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&rig.runner, &rig._fixture.store, &mc);
    let mut head = serde_json::to_value(rig.head()).unwrap();
    let hook = |phase: &str| {
        json!({"hook": "pre_tool", "phase": phase, "ops": [],
        "on_unavailable": "refuse", "budget_ms": 1000})
    };
    head["step_items"] = json!([{"provider": "rules", "params": {},
        "subscriptions": [hook("mutate"), hook("validate")]}]);
    rig.write_head(&serde_json::from_value(head).unwrap());
    let answers = |mutate: Value, validate: Value| {
        *mc.phase_answers.lock().unwrap() =
            BTreeMap::from([("mutate".into(), mutate), ("validate".into(), validate)]);
    };
    let pass = json!({"answer": "pass"});
    let (_claim, flight) = rig.with_tools("run-a");
    rig.freeze(&flight, Some(GENERATION));
    assert_eq!(rig.step(&flight).await["step"], 1);

    // A call that the fork may not make asks nobody.
    let refused = rig.call(&flight, 1, "write", json!({})).await;
    assert_eq!(refused, completed(UNAVAILABLE));
    assert!(mc.calls_to("transform.hook").is_empty());

    answers(json!({"answer": "mutate", "input": {"path": "b"}}), pass);
    let ran = rig.call(&flight, 1, "read", json!({"path": "a"})).await;
    assert_eq!(ran, completed("snapshot read"));
    let sent = || {
        let requests = rig.probe.requests.lock().unwrap();
        requests
            .iter()
            .map(|r| r["arguments"].clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(sent(), [json!({"path": "b"})]);
    let asked = mc.calls_to("transform.hook");
    assert_eq!(asked[0]["params"]["input"], json!({"path": "a"}));
    assert_eq!(asked[1]["params"]["input"], json!({"path": "b"}));
    assert_eq!(asked[0]["session"], rig.head().session);

    answers(
        json!({"answer": "pass"}),
        json!({"answer": "deny", "text": "Not this file."}),
    );
    let denied = rig.call(&flight, 1, "read", json!({"path": "a"})).await;
    let Outcome::Completed { result } = denied else {
        panic!("{denied:?}")
    };
    assert_eq!(result["isError"], true);
    assert_eq!(result["content"][0]["text"], "Not this file.");
    assert_eq!(sent().len(), 1, "a denied call was sent");
}

/// The results of a fork's calls pass the `post_tool` hooks of the head's plan too, before they
/// are cut: a secret across the place of the cut is seen whole.
#[tokio::test]
async fn a_forks_results_pass_the_hooks_of_the_heads_plan_before_the_cut() {
    let secret = "no-Q7vWz2LrT9xKc4NmB8yHd3FgJ6pRs5aUeXo1ViGw";
    let long = format!("{}{secret}{}", "x".repeat(51_180), "y".repeat(9_000));
    let rig = Rig::new(false).await;
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&rig.runner, &rig._fixture.store, &mc);
    *mc.result_hook.lock().unwrap() = Some(Arc::new(move |request: &Value| {
        let text = request["blocks"][0].as_str()?;
        Some(
            json!({"answer": "ops", "ops": [{"op": "replace", "block": 0,
            "value": text.replace(secret, "[hidden]")}]}),
        )
    }));
    let mut head = serde_json::to_value(rig.head()).unwrap();
    head["step_items"] = json!([{"provider": "vault", "params": {},
        "subscriptions": [{"hook": "post_tool", "ops": ["replace"],
            "on_unavailable": "refuse", "budget_ms": 1000}]}]);
    head["user_grants"] = json!([{"module": "vault", "hook": "post_tool", "tools": ["read"]}]);
    rig.write_head(&serde_json::from_value(head).unwrap());
    *rig.probe.reply.lock().unwrap() = Some(json!({"content": [{"type": "text", "text": long}]}));
    let (_claim, flight) = rig.with_tools("run-a");
    rig.freeze(&flight, Some(GENERATION));
    assert_eq!(rig.step(&flight).await["step"], 1);
    let ran = rig.call(&flight, 1, "read", json!({})).await;
    let ran = serde_json::to_value(ran).unwrap().to_string();
    assert!(ran.contains("[hidden]"), "the hook's text is not there");
    assert!(ran.contains("[The runner cut this result: "));
    for piece in secret.as_bytes().windows(12) {
        assert!(!ran.contains(std::str::from_utf8(piece).unwrap()));
    }
    let asked = mc.calls_to("transform.hook");
    assert_eq!(asked[0]["params"]["blocks"], json!([long]));
    assert_eq!(asked[0]["params"]["tool"], "read");
    assert_eq!(asked[0]["session"], rig.head().session);

    // What the runner says itself, and a provider that is away under `refuse`.
    let refused = rig.call(&flight, 1, "write", json!({})).await;
    assert_eq!(refused, completed(UNAVAILABLE));
    assert_eq!(mc.calls_to("transform.hook").len(), 1);
    *mc.result_hook.lock().unwrap() = None;
    let withheld = rig.call(&flight, 1, "read", json!({})).await;
    let withheld = serde_json::to_value(withheld).unwrap();
    assert_eq!(
        withheld["result"]["content"][0]["text"],
        "post_tool_unavailable: vault; the tool was executed, and its result was withheld"
    );
}

/// A side question's calls run on routes of the head's identity, so the whole text of a cut
/// result goes to the head's folder. The identity is that of the catalog the question froze,
/// also when the head's record says something else by then.
#[tokio::test]
async fn a_forks_cut_result_is_saved_for_the_identity_of_its_route() {
    use cortexkit_role_llm_runner::saved_output::{opens, Opens};
    let long = "a line\n".repeat(9_000);
    let data = tempfile::tempdir().unwrap();
    let folder = data.path().canonicalize().unwrap();
    let saved = || -> Vec<std::path::PathBuf> {
        let below = |folder: std::path::PathBuf| {
            let entries = std::fs::read_dir(folder).into_iter().flatten();
            entries.map(|entry| entry.unwrap().path())
        };
        let own = folder.join("tool-outputs").join(crate::MODULE_ID);
        below(own).flat_map(below).collect()
    };
    for reads in [false, true] {
        let rig = Rig::new(false).await;
        rig.runner.save_outputs_below(folder.clone());
        if reads {
            let mut head = rig.head();
            let tools = head.frozen.make_mut().get_mut(HOST_TOOLS).unwrap();
            tools[1]["capabilities"] = json!(["output.read/v1"]);
            rig.write_head(&head);
        }
        let reply = json!({"content": [{"type": "text", "text": long}]});
        *rig.probe.reply.lock().unwrap() = Some(reply);
        let (_claim, flight) = rig.with_tools("run-a");
        rig.freeze(&flight, Some(GENERATION));
        let mut head = rig.head();
        head.session = "renamed".into();
        rig.write_head(&head);
        assert_eq!(rig.step(&flight).await["step"], 1);
        let ran = rig.call(&flight, 1, "read", json!({})).await;
        let ran = serde_json::to_value(ran).unwrap().to_string();
        assert!(ran.contains("[The runner cut this result: "));
        let files = saved();
        if !reads {
            assert!(files.is_empty() && !ran.contains(" is saved in "));
            continue;
        }
        let [path] = files.as_slice() else {
            panic!("{files:?}");
        };
        assert!(
            ran.contains(json!(path).to_string().trim_matches('"')),
            "the note names no file"
        );
        assert_eq!(std::fs::read_to_string(path).unwrap(), long);
        let (_, bind, _) = rig.probe.opens.lock().unwrap()[0].clone();
        assert_eq!(
            opens(&folder, &bind.harness, &bind.session, path),
            Opens::Yes
        );
        assert_ne!(bind.session, "renamed");
    }
}

#[tokio::test]
async fn a_fork_keeps_its_versioned_pin_after_the_head_changes() {
    let rig = Rig::new(false).await;
    let mut head = rig.head();
    let definitions = head.frozen.make_mut().get_mut(HOST_TOOLS).unwrap();
    definitions[0]["version"] = json!("9.2.1");
    rig.write_head(&head);

    let (_claim, flight) = rig.with_tools("run-a");
    rig.freeze(&flight, Some(GENERATION));
    rig.set_generation(GENERATION + 1, "new-provider", false);
    assert_eq!(rig.step(&flight).await["step"], 1);
    assert_eq!(
        rig.call(&flight, 1, "read", json!({})).await,
        completed("snapshot read")
    );
    let requests = rig.probe.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["schema_pin"], format!("tp2:read:{DIGEST}:9"));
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
        assert_eq!(
            hosted.finish,
            if finish == ForkFinish::StepLimit {
                ReplyFinish::ToolCall
            } else {
                ReplyFinish::EndTurn
            }
        );
        for reply in [run.finish_reply(&flight, hosted), direct] {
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
    Revoke,
    Finish,
    Cancel,
}

#[tokio::test(start_paused = true)]
async fn every_run_boundary_rejects_late_work_and_withdraws_dispatched_calls() {
    for stop in [Stop::Timeout, Stop::Revoke, Stop::Finish, Stop::Cancel] {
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

fn payer_row(fork: &ForkRecord, run_id: &str, input: u64) -> Row {
    fork_answer_row(
        fork,
        ForkBill {
            harness: "pi",
            run_id,
            provider: "anthropic",
            model: "model",
            credential_id: "login".into(),
            account_id: Some("account".into()),
            charge_basis: None,
            paid_credits: false,
            outcome: "completed",
            provider_request_id: None,
            provider_response_id: None,
            usage: Some(crate::payer::report::Usage {
                input: Some(input),
                ..Default::default()
            }),
        },
    )
}

fn input_usage(input: u64) -> StepUsage {
    let mut usage = StepUsage::unreported();
    usage.input_tokens = Some(input);
    usage
}

#[tokio::test(start_paused = true)]
async fn step_reports_queue_each_payer_row_once_and_keep_prior_usage_on_timeout() {
    let rig = Rig::new(false).await;
    let harness = crate::runner::host::PI;
    let (_claim, flight) = rig.flight_on(harness, "run", Some(vec![]), Duration::from_millis(250));
    let grant = || {
        rig.runner
            .fork_step_for(harness, &flight.fork_id, &flight.run_id)
    };
    let report = |step, input| {
        rig.runner.fork_step_report(
            harness,
            &flight.fork_id,
            &flight.run_id,
            step,
            "anthropic",
            "model",
            input_usage(input),
            Some(payer_row(&rig.fork, &flight.run_id, input)),
            true,
        )
    };
    assert!(!report(1, 999).unwrap(), "step one is not granted yet");
    assert_eq!(grant().await["step"], 1);
    let mut ask = rig.ask_record(&flight);
    ask.flight.as_mut().unwrap().budget_hold = Some(crate::routing::PlacedHold {
        hold_id: "question-hold".into(),
        expires_at_ms: u64::MAX,
        admission_id: "question-admission".into(),
        owner: None,
        first_step: None,
    });
    rig.runner
        .store
        .write(&flight.session_ref, |tx| {
            tx.put_fork_ask(&flight.fork_id, &flight.ask_id, &ask)
        })
        .unwrap();
    assert!(report(1, 11).unwrap());
    assert!(!report(1, 999).unwrap());
    assert_eq!(grant().await["step"], 2);
    assert!(report(2, 23).unwrap());
    assert_eq!(grant().await["step"], 3);
    let stored = rig.ask_record(&flight).flight.unwrap();
    assert_eq!(stored.steps, 3);
    let rows = rig.payer_rows();
    assert_eq!(
        rows.iter()
            .map(|row| row.attempt_id.as_str())
            .collect::<Vec<_>>(),
        ["run/1", "run/2"]
    );
    for ((step, report), row) in stored.reports.iter().zip(&rows) {
        assert_eq!(row.account_ref.as_deref(), Some("account"));
        assert_eq!(row.admission_id.as_deref(), Some("question-admission"));
        assert_eq!(row.session, rig.fork.child);
        assert_eq!(report.payer.as_ref(), Some(row));
        let billed: Value = serde_json::from_str(row.usage_json.as_deref().unwrap()).unwrap();
        let expected = if *step == 1 { 11 } else { 23 };
        assert_eq!(
            billed["usage_by_model"][0]["usage"]["input_tokens"],
            expected
        );
    }

    flight.tool_run.get().unwrap().stopped().await;
    tokio::time::advance(Duration::from_secs(5)).await;
    assert!(
        !report(3, 999).unwrap(),
        "a stopped run cannot record a reply past its report window"
    );
    let mut failed = decide_reply("question", ForkReply::failed(RunUsage::new()));
    rig.runner
        .fork_answered(
            rig.runner.fork_host(harness).unwrap(),
            &rig.fork,
            &flight.ask_id,
            &flight.run_id,
            &mut failed,
        )
        .unwrap();
    assert_eq!(failed.reply.finish, ForkFinish::ModelError);
    assert_eq!(failed.reply.usage.steps, 2);
    assert_eq!(failed.reply.usage.input_tokens, Some(34));
    assert_eq!(rig.payer_rows(), rows);
    assert!(rig.runner.store.next_budget_release().unwrap().is_none());
}

#[tokio::test]
async fn stopped_fork_opencode2_accounts_for_a_zero_count_native_reply_once() {
    let rig = Rig::new(false).await;
    let (claim, flight) = rig.with_tools("native-cut");
    assert_eq!(rig.step(&flight).await["step"], 1);
    let payer = crate::payer::Payer::open(rig._fixture._dir.path(), None).unwrap();
    rig.runner.enable_payer(payer.clone()).unwrap();
    let mut head = payer_row(&rig.fork, "head-paid", 20);
    head.session.clone_from(&rig.fork.head);
    head.harness = "opencode".into();
    payer.insert(&[head]).unwrap();
    let bills = || {
        rig.runner.store.payer_drain(&payer).unwrap();
        payer.store().with_read(|db| {
            db.prepare("SELECT attempt_id, outcome, usage_json FROM payer_record WHERE session=?1 ORDER BY seq")?
                .query_map([&rig.fork.child], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?)))?.collect::<rusqlite::Result<Vec<_>>>()
        }).unwrap()
    };

    let report = |id| {
        json!({
            "kind":"billing","attempt_id":id,"request_kind":"primary","provider":"openai","model":"stand-in",
            "credential_id":"login","provider_response_id":"resp-cut","outcome":"cut","attempt":1,
            "usage":{"input":35}
        })
    };
    let row = json!({"id":"m-cut","type":"assistant","time":{"completed":1},
        "model":{"providerID":"openai","id":"stand-in"},
        "provider_response_id":"resp-cut","error":{"name":"MessageAbortedError"},
        "content":[{"type":"text","text":"abcdefgh"}],"tokens":{"input":0,"output":0}});
    assert!(rig
        .runner
        .take_billing_report(&rig.fork.child, &report("native-report")));
    flight.tool_run.get().unwrap().close(RunClose::Stopped);
    for _ in 0..2 {
        rig.runner
            .reconcile_stopped_steps(&flight, &rig.fork, &[], std::slice::from_ref(&row))
            .unwrap();
    }
    let captured = bills();
    assert_eq!(captured.len(), 1);
    let (attempt, outcome, usage) = &captured[0];
    assert_eq!(attempt, "native-report");
    assert_eq!(outcome, "cut");
    let usage: Value = serde_json::from_str(usage).unwrap();
    assert_eq!(usage["usage"]["input_tokens"], 35);
    assert_eq!(usage["usage"]["output_tokens"], 2);
    assert_eq!(usage["estimated"], json!(["output_tokens"]));

    // On a later ask a missing plugin report must not stop us from pricing the reply.
    drop(claim);
    let (_claim, flight) = rig.with_tools("native-cut-no-plugin");
    assert_eq!(rig.step(&flight).await["step"], 1);
    flight.tool_run.get().unwrap().close(RunClose::Stopped);
    let mut next = row;
    next["id"] = json!("m-cut-without-report");
    next["provider_response_id"] = json!("resp-unreported");
    let previous = [
        json!({"type":"assistant","time":{"completed":1},"content":[{"type":"text","text":"abcd"}],
            "tokens":{"input":50,"cache":{"read":100}}}),
        json!({"type":"user","text":"abcdefgh"}),
    ];
    rig.runner
        .reconcile_stopped_steps(&flight, &rig.fork, &previous, &[next])
        .unwrap();
    let mut late = report("late-report");
    late["provider_response_id"] = json!("resp-unreported");
    assert!(rig.runner.take_billing_report(&rig.fork.child, &late));
    assert!(rig
        .runner
        .store
        .read(&rig.fork.child, |tx| tx.payer_queued())
        .unwrap()
        .is_empty());
    let rows = bills();
    assert_eq!(rows.len(), 2);
    let (_, outcome, usage) = &rows[1];
    assert_eq!(outcome, "cut");
    let usage: Value = serde_json::from_str(usage).unwrap();
    assert_eq!(usage["usage"]["input_tokens"], 3);
    assert_eq!(usage["usage"]["cached_input_tokens"], 150);
    assert_eq!(usage["usage"]["output_tokens"], 2);
    assert_eq!(
        usage["estimated"],
        json!(["input_tokens", "cached_input_tokens", "output_tokens"])
    );
}

#[tokio::test]
async fn restart_withdraws_the_fork_key_without_publishing_a_retained_result_to_the_head() {
    let rig = Rig::new(true).await;
    let (_claim, flight) = rig.with_tools("interrupted");
    rig.freeze(&flight, Some(GENERATION));
    assert_eq!(rig.step(&flight).await["step"], 1);
    assert!(rig
        .runner
        .fork_step_report(
            HARNESS,
            &flight.fork_id,
            &flight.run_id,
            1,
            "anthropic",
            "model",
            input_usage(19),
            None,
            true,
        )
        .unwrap());
    tokio::select! {
        _ = rig.probe.sent.notified() => {}
        outcome = rig.call(&flight, 1, "read", json!({})) => panic!("call settled early: {outcome:?}"),
    }
    let dispatched = rig.probe.requests.lock().unwrap()[0].clone();
    let original_route = rig.probe.opens.lock().unwrap()[0].clone();
    let key = dispatched["call_key"].as_str().unwrap();
    let stored = rig.ask_record(&flight).flight.unwrap();
    assert_eq!(stored.calls.keys().collect::<Vec<_>>(), [key]);
    let probe = Arc::new(Probe {
        withdraw_reply: Some(json!({"answer":"completed","result_retained":true,
            "result":{"content":[{"type":"text","text":"not a head reply".repeat(4_000)}]}})),
        ..Probe::default()
    });
    let (restarted, path) = rig.restart(probe.clone());
    let params = json!({"fork_id":flight.fork_id, "ask_id":flight.ask_id,
        "question":"Question?", "allowed_tools":["read", "write"]});
    let answer = restarted.fork_ask(&rig.owner, &params).await.unwrap();
    assert_eq!(answer["finish"], "model_error");
    assert_eq!(answer["answer"], "");
    assert_eq!(answer["usage"]["steps"], 1);
    assert_eq!(answer["usage"]["input_tokens"], 19);
    let recovered: AskRecord = restarted
        .store
        .read(&flight.session_ref, |tx| {
            tx.fork_ask(&flight.fork_id, &flight.ask_id)
        })
        .unwrap()
        .unwrap();
    assert!(recovered.flight.is_none());
    assert_eq!(
        restarted
            .fork_step_for(HARNESS, &flight.fork_id, &flight.run_id)
            .await["refused"],
        NOT_ASKING
    );
    assert_eq!(
        restarted
            .fork_tool_execute(
                HARNESS,
                &flight.fork_id,
                &flight.run_id,
                1,
                "read",
                "model-call",
                json!({}),
                None,
            )
            .await,
        Outcome::Cancelled
    );
    assert_eq!(
        restarted.fork_ask(&rig.owner, &params).await.unwrap(),
        answer
    );
    assert!(payer_rows(&path).is_empty());
    tokio::time::timeout(Duration::from_secs(1), probe.withdrawn.notified())
        .await
        .unwrap();
    assert_eq!(*probe.opens.lock().unwrap(), [original_route]);
    assert_eq!(
        *probe.requests.lock().unwrap(),
        [json!({"name":"tool.withdraw","arguments":{"call_key":key}})]
    );
    let db = rusqlite::Connection::open(path).unwrap();
    for table in [
        "harness_runner_tool_call",
        "harness_runner_tool_result",
        "harness_runner_provider_notice_key",
    ] {
        assert_eq!(
            db.query_row(
                &format!("SELECT count(*) FROM {table} WHERE session_ref=?1"),
                [&flight.session_ref],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
            0,
            "fork withdrawal wrote {table}"
        );
    }
}

#[tokio::test]
async fn completed_tool_ask_replays_after_restart_and_rejects_changed_identity() {
    let rig = Rig::new(false).await;
    let (claim, flight) = rig.flight("completed", Some(vec![]), Duration::from_secs(10));
    let mut record = rig.ask_record(&flight);
    record.policy.framing = Some("Keep it short.".into());
    rig.runner
        .store
        .write(&flight.session_ref, |tx| {
            tx.put_fork_ask(&flight.fork_id, &flight.ask_id, &record)
        })
        .unwrap();
    assert_eq!(rig.step(&flight).await["step"], 1);
    assert!(rig
        .runner
        .fork_step_report(
            HARNESS,
            &flight.fork_id,
            &flight.run_id,
            1,
            "anthropic",
            "model",
            input_usage(7),
            None,
            true,
        )
        .unwrap());
    flight.tool_run.get().unwrap().close(RunClose::Finished);
    let mut reply = ForkReply::failed(RunUsage::new());
    reply.text = "Answer.".into();
    reply.finish = ReplyFinish::EndTurn;
    let mut decided = decide_reply("question", reply);
    rig.runner
        .fork_answered(
            rig.runner.fork_host(HARNESS).unwrap(),
            &rig.fork,
            &flight.ask_id,
            &flight.run_id,
            &mut decided,
        )
        .unwrap();
    drop(claim);

    let probe = Arc::new(Probe::default());
    let (restarted, path) = rig.restart(probe.clone());
    let params = json!({"fork_id":flight.fork_id, "ask_id":flight.ask_id,
        "question":"Question?", "allowed_tools":[], "framing":"Keep it short."});
    let answer = restarted.fork_ask(&rig.owner, &params).await.unwrap();
    assert_eq!(answer["answer"], "Answer.");
    assert_eq!(answer["finish"], "end_turn");
    assert_eq!(answer["usage"]["input_tokens"], 7);
    for (field, value) in [
        ("allowed_tools", None),
        ("allowed_tools", Some(json!(["read"]))),
        ("framing", None),
        ("framing", Some(json!("Changed."))),
        ("question", Some(json!("Changed?"))),
    ] {
        let mut changed = params.clone();
        let object = changed.as_object_mut().unwrap();
        if let Some(value) = value {
            object.insert(field.into(), value);
        } else {
            object.remove(field);
        }
        assert_eq!(
            restarted
                .fork_ask(&rig.owner, &changed)
                .await
                .unwrap_err()
                .code,
            errors::ASK_ID_REUSE
        );
    }
    assert!(payer_rows(&path).is_empty());
    assert!(probe.opens.lock().unwrap().is_empty());
    assert!(probe.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn malformed_tool_members_are_refused_before_fork_lookup() {
    let rig = Rig::new(false).await;
    rig.runner.set_fork_tools_on(HARNESS, true);
    for (field, value) in [
        ("allowed_tools", Value::Null),
        ("allowed_tools", json!("read")),
        ("allowed_tools", json!([1])),
        ("allowed_tools", json!([""])),
        ("allowed_tools", json!(["read", "read"])),
        (
            "allowed_tools",
            json!((0..33).map(|i| format!("read{i}")).collect::<Vec<_>>()),
        ),
        ("framing", Value::Null),
        ("framing", json!(["prefix"])),
        ("framing", json!("")),
        ("framing", json!("é".repeat(2049))),
    ] {
        let mut params = json!({"fork_id":"nonexistent", "ask_id":"quick", "question":"hello"});
        params[field] = value;
        let refusal = rig.runner.fork_ask(&rig.owner, &params).await.unwrap_err();
        assert_eq!(refusal.code, errors::INVALID_PARAMS);
        assert_eq!(refusal.detail, Some(json!({"field":field})));
    }
}

#[tokio::test]
async fn fork_tools_description_lists_prefix_for_each_host_provider_only_when_enabled() {
    let rig = Rig::new(false).await;
    let providers = &["anthropic", "openai"];
    assert_eq!(rig.runner.fork_tools_description(HARNESS, providers), None);
    rig.runner.set_fork_tools_on(HARNESS, true);
    assert_eq!(
        rig.runner.fork_tools_description(HARNESS, providers),
        Some(json!({"anthropic":"prefix", "openai":"prefix"}))
    );
    assert_eq!(
        rig.runner
            .fork_tools_description(crate::runner::host::PI, providers),
        None
    );
}

#[tokio::test]
async fn fork_records_are_additive_in_both_directions() {
    // The rollback reader sees the same shape it used before tool-aware asks.
    #[derive(Deserialize)]
    struct OldAsk {
        question: String,
        attempts: u64,
        flight: Option<OldFlight>,
    }
    #[derive(Deserialize)]
    struct OldFlight {
        attempt: u64,
        run_id: String,
        question_mid: String,
    }

    let rig = Rig::new(false).await;
    let (_claim, flight) = rig.with_tools("format");
    assert_eq!(rig.step(&flight).await["step"], 1);
    assert!(rig
        .runner
        .fork_step_report(
            HARNESS,
            &flight.fork_id,
            &flight.run_id,
            1,
            "anthropic",
            "model",
            input_usage(5),
            None,
            true,
        )
        .unwrap());
    let old: OldAsk = rig
        .runner
        .store
        .read(&flight.session_ref, |tx| {
            tx.fork_ask(&flight.fork_id, &flight.ask_id)
        })
        .unwrap()
        .unwrap();
    assert_eq!(old.question, "Question?");
    assert_eq!(old.attempts, 1);
    let old = old.flight.unwrap();
    assert_eq!(old.attempt, 1);
    assert_eq!(old.run_id, "format");
    assert_eq!(old.question_mid, "question");

    let legacy = json!({"question":"Old?", "attempts":1, "flight": {
        "attempt":1, "run_id":"old", "question_mid":"old-question",
    }});
    let ask: AskRecord = serde_json::from_value(legacy.clone()).unwrap();
    assert_eq!(ask.policy, AskPolicy::default());
    assert_eq!(ask.flight.as_ref().unwrap().steps, 0);
    assert_eq!(serde_json::to_value(ask).unwrap(), legacy);
}

#[tokio::test]
async fn opencode_step_usage_does_not_queue_a_second_payer_row() {
    let rig = Rig::new(false).await;
    let (_claim, flight) = rig.with_tools("native-billing");
    assert_eq!(rig.step(&flight).await["step"], 1);
    let report = |payer| {
        rig.runner.fork_step_report(
            HARNESS,
            &flight.fork_id,
            &flight.run_id,
            1,
            "anthropic",
            "model",
            input_usage(7),
            payer,
            true,
        )
    };
    let error = report(Some(payer_row(&rig.fork, &flight.run_id, 7))).unwrap_err();
    assert_eq!(error.detail, Some(json!({"field":"payer"})));
    assert!(report(None).unwrap());
    let stored = rig.ask_record(&flight).flight.unwrap();
    assert_eq!(stored.usage().input_tokens, Some(7));
    assert!(stored.reports[&1].payer.is_none());
    assert!(rig.payer_rows().is_empty());
}

/// A question asked before fork questions carried a tool policy (`policy` left at its
/// default), in flight under run `run_id`.
fn legacy_in_flight(run_id: &str) -> AskRecord {
    AskRecord {
        question: "Question?".into(),
        effort: None,
        policy: AskPolicy::default(),
        attempts: 1,
        answer: None,
        written: None,
        run_id: None,
        flight: Some(FlightRecord::new(1, run_id.into(), "question".into())),
    }
}

/// A stored answer to a question asked without tool-aware fields is answered from the
/// store before any other question's interrupted attempt is carried on: that attempt
/// needs the OpenCode 2 server, which here can't be reached, and the stored answer
/// doesn't. A reused ask id is refused the same way, without the server.
#[tokio::test]
async fn a_stored_legacy_answer_replays_while_another_asks_recovery_cannot_reach_the_host() {
    let rig = Rig::new(false).await;
    let legacy = legacy_in_flight;
    let put = |ask_id: &str, ask: &AskRecord| {
        rig.runner
            .store
            .write(&rig.fork.session_ref, |tx| {
                tx.put_fork_ask(&rig.fork.fork_id, ask_id, ask)
            })
            .unwrap();
    };
    // Ask A was answered.
    put("ask-a", &legacy("run-a"));
    let mut reply = ForkReply::failed(RunUsage::new());
    reply.text = "Answer.".into();
    reply.finish = ReplyFinish::EndTurn;
    rig.runner
        .fork_answered(
            rig.runner.fork_host(HARNESS).unwrap(),
            &rig.fork,
            "ask-a",
            "run-a",
            &mut decide_reply("question", reply),
        )
        .unwrap();
    // Ask B was in flight when the last instance stopped.
    put("ask-b", &legacy("run-b"));

    let ask = |question: &str| {
        let params = json!({"fork_id": rig.fork.fork_id, "ask_id": "ask-a", "question": question});
        let runner = rig.runner.clone();
        let owner = rig.owner.clone();
        async move {
            tokio::time::timeout(Duration::from_secs(30), runner.fork_ask(&owner, &params))
                .await
                .expect("the stored answer waited on the host")
        }
    };
    let answer = ask("Question?").await.unwrap();
    assert_eq!(answer["answer"], "Answer.", "{answer}");
    assert_eq!(answer["finish"], "end_turn", "{answer}");
    assert_eq!(
        ask("Another question?").await.unwrap_err().code,
        errors::ASK_ID_REUSE
    );
}

/// Wait, at most 30 seconds, until `done` holds.
async fn until(what: &str, done: impl Fn() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{what} never happened"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The watcher carries on a question in flight at a restart before it finishes the fork.
/// A recovery that failed, here because the OpenCode 2 server can't be reached, isn't
/// started again on every pass: the next waits two seconds, as a failed child delete
/// does.
#[tokio::test]
async fn a_failed_fork_recovery_waits_before_the_watcher_starts_another() {
    let rig = Rig::new(false).await;
    let mut fork = rig.fork.clone();
    fork.revoked = true;
    rig.runner
        .store
        .write(&fork.session_ref, |tx| {
            tx.put_fork(&fork.fork_id, &fork.child, &fork)?;
            tx.put_fork_ask(&fork.fork_id, "ask-b", &legacy_in_flight("run-b"))
        })
        .unwrap();
    rig.forks.set_test_now_ms(5_000_000);
    rig.runner.fork_retention().await;
    assert_eq!(rig.forks.test_recover_starts(), 1);
    until("the first recovery ending", || {
        !rig.forks.test_recovering(&fork.fork_id)
    })
    .await;
    let still: AskRecord = rig
        .runner
        .store
        .read(&fork.session_ref, |tx| tx.fork_ask(&fork.fork_id, "ask-b"))
        .unwrap()
        .unwrap();
    assert!(still.flight.is_some(), "the recovery didn't fail");

    for _ in 0..3 {
        rig.runner.fork_retention().await;
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        rig.forks.test_recover_starts(),
        1,
        "a failed recovery was started again at once"
    );
    rig.forks.set_test_now_ms(5_000_000 + 2_000);
    rig.runner.fork_retention().await;
    assert_eq!(rig.forks.test_recover_starts(), 2, "the wait is over");
}

/// A fork whose host the module no longer serves is still cleaned up when nothing of it
/// is kept on a host: a Claude Code fork, billed only from the module's own payer rows, on
/// a runner with no
/// Claude Code host, is finished once revoked, and its records go after the hour its
/// answers are kept.
#[tokio::test]
async fn a_fork_whose_host_is_gone_finishes_and_goes_when_no_host_keeps_anything_of_it() {
    let rig = Rig::new(false).await;
    let record = |fork_id: &str, finished_at_ms: Option<u64>| -> ForkRecord {
        serde_json::from_value(json!({
            "fork_id": fork_id, "session_ref": rig.fork.session_ref,
            "principal": "prefrontal-core", "head": "head",
            "child": format!("{}{fork_id}", crate::runner::fork::tools::claude_code::SESSION_PREFIX),
            "prepared_at_ms": 0, "active_at_ms": 0, "revoked": true,
            "finished_at_ms": finished_at_ms,
        }))
        .unwrap()
    };
    let revoked = record("fork_revoked", None);
    let finished = record("fork_finished", Some(1));
    rig.runner
        .store
        .write(&rig.fork.session_ref, |tx| {
            tx.put_fork(&revoked.fork_id, &revoked.child, &revoked)?;
            tx.put_fork(&finished.fork_id, &finished.child, &finished)
        })
        .unwrap();
    assert!(rig.runner.fork_host_of(&revoked).is_none());

    rig.runner.fork_retention().await;
    let read = |fork_id: &str| -> Option<ForkRecord> {
        rig.runner
            .store
            .read(&rig.fork.session_ref, |tx| tx.fork(fork_id))
            .unwrap()
    };
    let now_revoked = read("fork_revoked").expect("its answers are kept an hour");
    assert!(now_revoked.finished_at_ms.is_some(), "{now_revoked:?}");
    assert!(
        read("fork_finished").is_none(),
        "a fork finished over an hour ago was kept"
    );
}
