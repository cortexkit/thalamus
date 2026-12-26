//! `session.stop_all` on a Claude Code session, mirroring the conformance kit's
//! `stop_all` cases: the shared runner code serves the op for every host, and on Claude
//! Code the turn ends through the host's interrupt. The session's host is a stand-in that
//! reports its turns' endings as Claude Code's host does ([`ReportingHost`]). The module's
//! runner also hosts an OpenCode 2 session on the stand-in OpenCode 2 host, which a stop of
//! the Claude Code session leaves running. Each test names the kit cases it repeats.
use super::*;
use crate::RunnerAssembly;
use cortexkit_role_llm_runner::delivery_order::PlanSender;
use serde_json::json;
use std::sync::atomic::Ordering;

/// One module's runner over an OpenCode 2 session and a Claude Code session, each with a
/// running turn.
struct Stopping {
    f: stand_in::Fixture,
    runner: Arc<Runner>,
    reporting: Arc<ReportingHost>,
    /// The Claude Code session's owner, and its sender `app`, which the plan grants
    /// `interrupt`.
    owner: Binding,
    app: Binding,
    reference: String,
    /// The Claude Code session's running turn.
    run: String,
    /// The OpenCode 2 session's running turn.
    alongside: String,
}

/// Core's worker plan (tool providers `aft` and `prefrontal-core`), naming `app` as a
/// sender granted `interrupt` and `peer` as one that is not.
fn plan() -> Value {
    let mut plan = super::super::tests::worker_plan();
    plan["senders"] = json!([
        PlanSender::new("app").with_interrupt().with_idle_start(),
        PlanSender::new("peer").with_idle_start(),
    ]);
    plan
}

fn model() -> Value {
    json!({"provider": "anthropic", "model": "claude-haiku-5-5"})
}

/// `binding`, moved to the Claude Code session `session` in `project`.
fn on_claude_code(mut binding: Binding, session: &str, project: &std::path::Path) -> Binding {
    binding.identity = subc_protocol::BindIdentity::new(crate::runner::host::CLAUDE_CODE, session);
    binding.set_folder(project);
    binding
}

impl Stopping {
    /// The module's runner, its OpenCode 2 session's turn started on the plan, and the
    /// Claude Code session `session`'s first turn running. Both plan providers serve
    /// `tool.stop_session` and answer it with an item each. `magic-context` serves it too
    /// and answers, but no plan names it.
    async fn started(session: &str) -> Self {
        let f = stand_in::fixture();
        let reporting = Arc::new(ReportingHost::new(f.ledger.clone()));
        reporting.in_place.store(true, Ordering::SeqCst);
        let tick = f.clock.clone();
        let runner = Runner::with_hosts_and_clock(
            f.store.clone(),
            crate::high_water::test_handle(&f.store),
            f.ledger.clone(),
            BTreeMap::from([
                (
                    crate::runner::host::OPENCODE2.to_owned(),
                    f.host.clone() as Arc<dyn host::Host>,
                ),
                (
                    crate::runner::host::CLAUDE_CODE.to_owned(),
                    reporting.clone() as Arc<dyn host::Host>,
                ),
            ]),
            Some(Arc::new(stand_in::ProviderHandle(f.provider.clone()))),
            Arc::new(move || tick.load(Ordering::SeqCst)),
        )
        .unwrap();
        crate::runner::test_providers::attach_to_runner(
            &runner,
            &f.store,
            &Arc::new(crate::runner::test_providers::Mc::default()),
        );
        f.host.serve(&runner);
        {
            let providers = ["aft", "prefrontal-core", "magic-context"];
            f.provider
                .stop_session
                .lock()
                .unwrap()
                .extend(providers.map(str::to_owned));
            let mut replies = f.provider.stop_replies.lock().unwrap();
            for provider in providers {
                replies.insert(
                    provider.into(),
                    json!({"items": [{"kind": "shell", "id": format!("{provider}-task"),
                        "label": format!("{provider}'s work"), "outcome": "stopped",
                        "progress": 0.5}], "more": 1}),
                );
            }
        }
        let alongside = dispatch(
            &runner,
            &stand_in::owner(),
            "session.send",
            json!({"prompt": "keep working", "send_id": "oc-1", "plan": plan()}),
        )
        .await["run_id"]
            .as_str()
            .expect("the OpenCode 2 session's turn started")
            .to_owned();
        let project = f._dir.path().join("cc-project");
        std::fs::create_dir_all(&project).unwrap();
        let owner = on_claude_code(stand_in::owner(), session, &project);
        let app = on_claude_code(stand_in::binding_as("app"), session, &project);
        let reference = owner.session_ref().unwrap();
        let mut stopping = Self {
            f,
            runner,
            reporting,
            owner,
            app,
            reference,
            run: String::new(),
            alongside,
        };
        stopping.run = stopping.turn("cc-1", plan(), 0, "m-1").await;
        stopping
    }

    /// Send `send_id` on the Claude Code session (with `plan` when it isn't null), and
    /// start its turn, the `index`th prompt the host was handed, as host message `mid`.
    async fn turn(&self, send_id: &str, plan: Value, index: usize, mid: &str) -> String {
        let mut send = json!({"prompt": format!("work on {send_id}"), "send_id": send_id,
            "model": model()});
        if !plan.is_null() {
            send["plan"] = plan;
        }
        dispatch(&self.runner, &self.owner, "session.send", send).await;
        let run = dispatch(
            &self.runner,
            &self.owner,
            "session.send_status",
            json!({"send_id": send_id}),
        )
        .await["run_id"]
            .as_str()
            .unwrap()
            .to_owned();
        start_reported_turn(
            &self.runner,
            &self.reporting,
            &self.reference,
            index,
            mid,
            &run,
        )
        .await;
        self.reporting.busy.store(true, Ordering::SeqCst);
        run
    }

    async fn stop_all(&self, binding: &Binding, params: Value) -> Result<Value, Refusal> {
        let body = json!({"method": "session.stop_all", "params": params}).to_string();
        self.runner
            .dispatch(binding, body.as_bytes())
            .await
            .map(|text| serde_json::from_str(&text).unwrap())
    }

    /// The providers asked to stop work, each with its request, in the order asked.
    fn stop_requests(&self) -> Vec<(String, Value)> {
        self.f
            .provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body["name"] == "tool.stop_session")
            .cloned()
            .collect()
    }

    async fn state(&self, binding: &Binding, run: &str) -> Value {
        dispatch(&self.runner, binding, "run.status", json!({"run_id": run})).await["state"].clone()
    }

    /// The store's total change count.
    fn writes(&self) -> u64 {
        self.f
            .store
            .with_conn(|conn| Ok(conn.total_changes()))
            .unwrap()
    }

    /// The OpenCode 2 session's turn is still running, its host never asked to stop it;
    /// and it goes on to its answer.
    async fn alongside_runs_on(&self) {
        let oc = stand_in::owner();
        assert_eq!(self.state(&oc, &self.alongside).await, "active");
        assert_eq!(self.f.host.session(|s| s.interrupts), 0);
        self.f.host.answer(&self.f.host.only(), "still working");
        let reference = oc.session_ref().unwrap();
        self.runner.catch_up(&reference).await;
        self.runner.observe(&reference).await;
        assert_eq!(self.state(&oc, &self.alongside).await, "completed");
    }
}

/// The reply every plan provider gives in [`Stopping::started`], as the stop's reply
/// carries it.
fn answered(provider: &str) -> Value {
    json!({"provider": provider, "outcome": "answered",
        "items": [{"kind": "shell", "id": format!("{provider}-task"),
            "label": format!("{provider}'s work"), "outcome": "stopped", "progress": 0.5}],
        "more": 1})
}

/// Kit cases `stop_all_after_durable_turn_end` and `stop_all_plan_union_only`: the
/// granted sender's stop ends the Claude Code turn with the host's interrupt, and no
/// provider is asked to stop before the turn's end is stored. Then each provider of the
/// session's plan is asked once, on the session's own route, and only those: a provider
/// the plan doesn't name is never asked, though it serves the op. Each provider's items
/// pass through unchanged, and the reply is stored as answered. The OpenCode 2 session in
/// the same module keeps running.
#[tokio::test]
async fn stop_all_asks_the_plans_providers_only_once_the_turn_has_ended() {
    let stopping = Stopping::started("cc-stop-all-ends").await;
    let stopped = {
        let runner = stopping.runner.clone();
        let app = stopping.app.clone();
        let params = json!({"request_id": "cc-stop-1", "run_id": stopping.run});
        tokio::spawn(async move {
            let body = json!({"method": "session.stop_all", "params": params}).to_string();
            runner.dispatch(&app, body.as_bytes()).await
        })
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while stopping.reporting.interrupts.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the stop never asked the host to stop the turn");
    // Until Claude Code says the turn ended, it hasn't, and no provider is asked.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(
        stopping.state(&stopping.owner, &stopping.run).await,
        "active"
    );
    assert!(
        stopping.stop_requests().is_empty(),
        "a provider was asked before the turn's end was stored"
    );
    *stopping.reporting.ended.lock().unwrap() = Some(host::TurnEnding::Interrupted);
    stopping.reporting.busy.store(false, Ordering::SeqCst);
    let reply: Value = serde_json::from_str(&stopped.await.unwrap().unwrap()).unwrap();
    assert_eq!(
        stopping.state(&stopping.owner, &stopping.run).await,
        "cancelled"
    );
    assert_eq!(
        reply,
        json!({"providers": [answered("aft"), answered("prefrontal-core")],
            "runner": {"items": []}})
    );
    let request = json!({"name": "tool.stop_session", "arguments": {"request_id": "cc-stop-1"}});
    assert_eq!(
        stopping.stop_requests(),
        vec![
            ("aft".to_owned(), request.clone()),
            ("prefrontal-core".to_owned(), request),
        ]
    );
    let session = stopping
        .runner
        .session(&stopping.reference)
        .unwrap()
        .unwrap();
    let bound = session.session_bind().identity.session;
    let opened = stopping.f.provider.opened.lock().unwrap().clone();
    for provider in ["aft", "prefrontal-core"] {
        assert!(
            opened
                .iter()
                .any(|(module, bind, _)| module == provider && bind.as_deref() == Some(&bound)),
            "{provider} was not asked on the session's route: {opened:?}"
        );
    }
    let stored = stopping
        .runner
        .store
        .read(&stopping.reference, |tx| tx.stop_all_reply("cc-stop-1"))
        .unwrap();
    assert_eq!(stored, Some(reply));
    stopping.alongside_runs_on().await;
}

/// Kit case `stop_all_request_id_replays`: a repeated request id is answered the first
/// reply, unchanged. No provider is asked again, and the turn started since goes on.
#[tokio::test]
async fn a_repeated_stop_all_is_answered_its_first_reply_and_stops_nothing_new() {
    let stopping = Stopping::started("cc-stop-all-replays").await;
    stopping
        .reporting
        .ends_on_interrupt
        .store(true, Ordering::SeqCst);
    let request = json!({"request_id": "cc-stop-2"});
    let first = stopping
        .stop_all(&stopping.app, request.clone())
        .await
        .unwrap();
    assert_eq!(
        stopping.state(&stopping.owner, &stopping.run).await,
        "cancelled"
    );
    let asked = stopping.stop_requests().len();
    assert_eq!(asked, 2);
    // New work starts, which the providers would now answer otherwise.
    stopping.f.provider.stop_replies.lock().unwrap().clear();
    *stopping.reporting.ended.lock().unwrap() = None;
    let next = stopping.turn("cc-2", Value::Null, 1, "m-2").await;
    let repeat = stopping.stop_all(&stopping.app, request).await.unwrap();
    assert_eq!(repeat, first);
    assert_eq!(
        stopping.stop_requests().len(),
        asked,
        "a repeat asked again"
    );
    assert_eq!(stopping.reporting.interrupts.load(Ordering::SeqCst), 1);
    assert_eq!(stopping.state(&stopping.owner, &next).await, "active");
    stopping.alongside_runs_on().await;
}

/// Kit case `stop_all_provider_failure_isolated`: a provider that never answers is
/// reported `no_answer` within the one budget, and the other provider's answer is
/// passed through all the same.
#[tokio::test]
async fn a_provider_that_never_answers_leaves_the_others_answered() {
    let stopping = Stopping::started("cc-stop-all-isolated").await;
    stopping
        .reporting
        .ends_on_interrupt
        .store(true, Ordering::SeqCst);
    stopping
        .f
        .provider
        .stop_hangs
        .lock()
        .unwrap()
        .insert("prefrontal-core".into());
    let begun = std::time::Instant::now();
    let reply = stopping
        .stop_all(&stopping.owner, json!({"request_id": "cc-stop-3"}))
        .await
        .unwrap();
    let took = begun.elapsed();
    assert!(
        took < std::time::Duration::from_millis(
            cortexkit_role_llm_runner::stop_all::BUDGET_MS + 2_000
        ),
        "the reply waited past the budget: {took:?}"
    );
    assert_eq!(
        reply,
        json!({"providers": [answered("aft"),
            {"provider": "prefrontal-core", "outcome": "no_answer"}],
            "runner": {"items": []}})
    );
    assert_eq!(
        stopping.state(&stopping.owner, &stopping.run).await,
        "cancelled"
    );
}

/// A turn that hasn't ended within the budget: no provider is asked, and nothing is kept, so
/// the same request asks them once the turn has ended.
#[tokio::test]
async fn a_stop_whose_turn_doesnt_end_in_time_can_be_repeated() {
    let stopping = Stopping::started("cc-stop-all-late").await;
    let request = json!({"request_id": "cc-stop-late"});
    let refused = stopping.stop_all(&stopping.app, request.clone()).await;
    assert_eq!(refused.unwrap_err().code, errors::STOP_ALL_TURN_NOT_ENDED);
    assert!(stopping.stop_requests().is_empty());
    *stopping.reporting.ended.lock().unwrap() = Some(host::TurnEnding::Interrupted);
    stopping.reporting.busy.store(false, Ordering::SeqCst);
    let reply = stopping.stop_all(&stopping.app, request).await.unwrap();
    assert_eq!(
        reply["providers"],
        json!([answered("aft"), answered("prefrontal-core")])
    );
    assert_eq!(
        stopping.state(&stopping.owner, &stopping.run).await,
        "cancelled"
    );
}

/// The turn ended after the refusal, and the next message has its own by the time the request is
/// repeated. The person stopped the first one: the second goes on, and so does its work, also
/// what still runs after that turn has ended. The refusal is final; a new request stops the
/// second turn.
#[tokio::test]
async fn a_repeated_stop_leaves_the_turn_that_began_after_it_alone() {
    for over in [false, true] {
        repeated_stop_after_the_next_turn(over).await;
    }
}

async fn repeated_stop_after_the_next_turn(over: bool) {
    let stopping = Stopping::started("cc-stop-all-next").await;
    let rows = || -> i64 {
        let count = "SELECT count(*) FROM harness_runner_stop_all";
        let store = &stopping.f.store;
        store
            .with_read(|conn| conn.query_row(count, [], |row| row.get(0)))
            .unwrap()
    };
    let request = json!({"request_id": "cc-stop-next"});
    let refused = stopping.stop_all(&stopping.app, request.clone()).await;
    assert_eq!(refused.unwrap_err().code, errors::STOP_ALL_TURN_NOT_ENDED);
    // The run that the stop is for is in the store, so a restart doesn't lose it.
    assert_eq!(rows(), 1);
    let interrupts = stopping.reporting.interrupts.load(Ordering::SeqCst);
    *stopping.reporting.ended.lock().unwrap() = Some(host::TurnEnding::Interrupted);
    stopping.reporting.busy.store(false, Ordering::SeqCst);
    stopping.runner.catch_up(&stopping.reference).await;
    stopping.runner.observe(&stopping.reference).await;
    let first = stopping.state(&stopping.owner, &stopping.run).await;
    assert_eq!(first, "cancelled");
    *stopping.reporting.ended.lock().unwrap() = None;
    let next = stopping.turn("cc-2", Value::Null, 1, "m-2").await;
    if over {
        *stopping.reporting.ended.lock().unwrap() = Some(host::TurnEnding::Interrupted);
        stopping.reporting.busy.store(false, Ordering::SeqCst);
        stopping.runner.catch_up(&stopping.reference).await;
        stopping.runner.observe(&stopping.reference).await;
    }
    let state = stopping.state(&stopping.owner, &next).await;
    assert_eq!(state == "active", !over, "{state}");

    for _ in 0..2 {
        let refused = stopping.stop_all(&stopping.app, request.clone()).await;
        assert_eq!(refused.unwrap_err().code, errors::STOP_ALL_SUPERSEDED);
        assert!(stopping.stop_requests().is_empty());
        let now = stopping.reporting.interrupts.load(Ordering::SeqCst);
        assert_eq!(now, interrupts, "the next turn was interrupted");
        assert_eq!(stopping.state(&stopping.owner, &next).await, state);
        assert_eq!(rows(), 1, "nothing more is kept");
    }
    *stopping.reporting.ended.lock().unwrap() = Some(host::TurnEnding::Interrupted);
    stopping.reporting.busy.store(false, Ordering::SeqCst);
    let reply = stopping
        .stop_all(&stopping.app, json!({"request_id": "cc-stop-next-2"}))
        .await
        .unwrap();
    assert_eq!(
        reply["providers"],
        json!([answered("aft"), answered("prefrontal-core")])
    );
}

/// Kit case `stop_all_interrupt_grant_required`: a sender the plan names without the
/// `interrupt` grant, and a module it doesn't name, are refused `scope_owner_mismatch`
/// before anything is written: the turn runs on, the host is never asked to stop it, and
/// no provider is asked.
#[tokio::test]
async fn a_sender_without_the_interrupt_grant_is_refused_and_stops_nothing() {
    let stopping = Stopping::started("cc-stop-all-grant").await;
    let project = stopping.f._dir.path().join("cc-project");
    for module in ["peer", "stranger"] {
        let binding = on_claude_code(stand_in::binding_as(module), "cc-stop-all-grant", &project);
        let before = stopping.writes();
        let refusal = stopping
            .stop_all(
                &binding,
                json!({"request_id": "cc-stop-4", "run_id": stopping.run}),
            )
            .await
            .unwrap_err();
        assert_eq!(refusal.code, errors::SCOPE_OWNER_MISMATCH, "{module}");
        assert_eq!(stopping.writes(), before, "{module}'s refused stop wrote");
    }
    assert!(stopping.stop_requests().is_empty());
    assert_eq!(stopping.reporting.interrupts.load(Ordering::SeqCst), 0);
    assert_eq!(
        stopping.state(&stopping.owner, &stopping.run).await,
        "active"
    );
}
