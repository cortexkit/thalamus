use super::*;
use crate::routing::{tests::Fake, CallFailure};
use std::sync::atomic::Ordering::SeqCst;

const EXPIRES: u64 = 2_000_000;

async fn start(f: &stand_in::Fixture, binding: &Binding) -> String {
    let session = binding.session_ref().unwrap();
    f.call(
        binding,
        "session.send",
        json!({
            "prompt":"hello", "send_id":"first",
            "model":{"provider":"anthropic","model":"opus"}
        }),
    )
    .await
    .unwrap();
    f.handover_finished(&session).await;
    f.observe(&session).await;
    session
}

async fn ask(runner: &Runner, session: &str, mode: &str, request_id: Option<&str>) -> Value {
    let mut request = json!({
        "op":"account_for", "provider":"anthropic", "model":"opus", "mode":mode,
        "refusals":true, "step":"main", "agent_id":"also-forged"
    });
    if let Some(id) = request_id {
        request["request_id"] = json!(id);
    }
    let reply = runner.route_account_reply(session, &request).await;
    assert!(reply["choice"]["credential_id"].is_string(), "{reply}");
    reply
}

fn admit_with(fake: &Fake, hold_id: &str) {
    *fake.answer.lock().unwrap() = Ok(json!({
        "account":{"account_id":"a","credential_id":"a-key","method":"apikey"},
        "reason":{"decision_id":"decision-a"},
        "budget_hold":{"hold_id": hold_id,"expires_at_ms": EXPIRES}
    }));
}

fn run(runner: &Runner, session: &str) -> RunRecord {
    runner.admitted_run(session).unwrap().unwrap()
}

fn end(runner: &Runner, session: &str, id: &str, state: &str, reason: Option<&str>) {
    runner
        .store
        .write(session, |tx| {
            let mut run: RunRecord = tx.run_state(id)?.unwrap();
            run.state = state.into();
            run.reason = reason.map(str::to_owned);
            run.ended_at = Some(runner.now());
            tx.put_run_state(id, &run)
        })
        .unwrap();
}

async fn ask_new_account(f: &stand_in::Fixture, session: &str, step: &str) -> Value {
    f.runner
        .route_account_reply(
            session,
            &json!({"op":"account_for", "provider":"anthropic",
        "model":"opus", "request_id":step, "refusals":true, "step":"main"}),
        )
        .await
}

#[tokio::test]
async fn held_spend_ends_before_asking_routing_at_a_different_budget_owner() {
    let f = stand_in::fixture();
    let fake = Fake::new();
    f.runner
        .set_routing(Relay::open(fake.clone(), f.store.clone(), None).unwrap());
    f.runner.set_spend_check_waits(true);
    f.runner.set_account_reuse(false);
    let owner = stand_in::owner();
    let session = start(&f, &owner).await;
    admit_with(&fake, "hold-a");
    ask(&f.runner, &session, "admit", Some("first")).await;
    let run = run(&f.runner, &session);
    assert_eq!(run.budget_hold.as_ref().unwrap().owner(), "astrocyte");
    let count = fake.account_requests().len();
    *fake.budget_owner.lock().unwrap() = "new-budget".into();

    let reply = ask_new_account(&f, &session, "next").await;
    assert!(reply["choice"].is_null(), "{reply}");
    assert_eq!(fake.account_requests().len(), count);
    let status = f
        .call(&owner, "run.status", json!({"run_id": run.run_id}))
        .await
        .unwrap();
    assert_eq!(status["state"], "error");
    assert_eq!(status["error"]["provider_code"], "spend_check_unavailable");
    let release = f.runner.store.next_budget_release().unwrap().unwrap();
    assert_eq!(
        (release.owner.as_str(), release.hold_id.as_str()),
        ("astrocyte", "hold-a")
    );
}

#[tokio::test]
async fn budget_owner_away_does_not_clear_a_hold_or_end_the_run() {
    let f = stand_in::fixture();
    let fake = Fake::new();
    f.runner
        .set_routing(Relay::open(fake.clone(), f.store.clone(), None).unwrap());
    f.runner.set_spend_check_waits(true);
    f.runner.set_account_reuse(false);
    let session = start(&f, &stand_in::owner()).await;
    admit_with(&fake, "hold-a");
    ask(&f.runner, &session, "admit", Some("first")).await;
    let old = run(&f.runner, &session).budget_hold.unwrap();
    fake.budget_missing.store(true, SeqCst);
    *fake.answer.lock().unwrap() =
        Ok(json!({"account":{"account_id":"a","credential_id":"a-key","method":"apikey"}}));
    let count = fake.account_requests().len();
    let away = ask_new_account(&f, &session, "while-away").await;
    assert_eq!(away["refused"]["routing_code"], "spend_check_unavailable");
    assert_eq!(fake.account_requests().len(), count + 1);
    let paused = run(&f.runner, &session);
    assert!(paused.is_spend_paused());
    assert_eq!(paused.budget_hold.as_ref(), Some(&old));
    assert!(f.runner.store.next_budget_release().unwrap().is_none());

    fake.budget_missing.store(false, SeqCst);
    f.clock.fetch_add(10_000, SeqCst);
    f.runner.schedule_spend_reask(&session).unwrap();
    let current = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let current = run(&f.runner, &session);
            if current
                .restart
                .as_ref()
                .and_then(|restart| restart.spend_grant())
                .is_some()
            {
                break current;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the same owner clears the spending wait");
    assert!(!current.terminal());
    assert_eq!(current.budget_hold, Some(old));
}

#[tokio::test]
async fn routing_cannot_replace_a_hold_with_one_from_a_different_budget_owner() {
    let f = stand_in::fixture();
    let fake = Fake::new();
    let relay = Relay::open(fake.clone(), f.store.clone(), None).unwrap();
    f.runner.set_routing(relay.clone());
    f.runner.set_spend_check_waits(true);
    f.runner.set_account_reuse(false);
    let owner = stand_in::owner();
    let session = start(&f, &owner).await;
    admit_with(&fake, "hold-a");
    ask(&f.runner, &session, "admit", Some("first")).await;
    let run = run(&f.runner, &session);
    *fake.answer.lock().unwrap() = Ok(json!({
        "account":{"account_id":"a","credential_id":"a-key","method":"apikey"},
        "budget_hold":{"hold_id":"hold-b","expires_at_ms":EXPIRES,"owner":"new-budget"}
    }));
    let reply = ask_new_account(&f, &session, "next").await;
    assert!(reply["choice"].is_null(), "{reply}");
    let status = f
        .call(&owner, "run.status", json!({"run_id": run.run_id}))
        .await
        .unwrap();
    assert_eq!(status["state"], "error");
    assert_eq!(status["error"]["provider_code"], "spend_check_unavailable");
    for _ in 0..2 {
        release_once(&f.runner.store, &relay, &f.runner.clock)
            .await
            .unwrap();
    }
    let calls = fake.calls.lock().unwrap();
    let releases: Vec<_> = calls
        .iter()
        .filter(|(_, method, _)| method == "budget.release")
        .map(|(owner, _, body)| (owner.as_str(), &body["hold_id"]))
        .collect();
    assert_eq!(
        releases,
        [
            ("astrocyte", &json!("hold-a")),
            ("new-budget", &json!("hold-b"))
        ]
    );
}

#[test]
fn legacy_budget_release_migration_preserves_rows_and_backoff() {
    let dir = crate::tests::module_data_dir();
    let path = dir.path().join("store.db");
    let descriptor = serde_json::from_value(crate::tests::ack(&path).storage.unwrap()).unwrap();
    let old = crate::removals::open(&descriptor).unwrap();
    for (name, chain) in crate::store_schema::CHAINS {
        if name != "thalamus_budget_release_owner" {
            thalamus_high_water::restore_install::apply(&old, name, chain).unwrap();
        }
    }
    old.with_conn_fenced(|tx| tx.execute(
        "INSERT INTO harness_runner_budget_release(hold_id, expires_at_ms, due_ms, backoff_ms, ended_run_id)
         VALUES ('legacy-hold', 60000, 7000, 10000, 'legacy-run')", [],
    )).unwrap();
    drop(old);

    let (upgraded, _) = crate::tests::open(&path);
    let row = upgraded
        .with_read(|conn| {
            conn.query_row(
                "SELECT hold_id, expires_at_ms, due_ms, backoff_ms, ended_run_id, owner
         FROM harness_runner_budget_release",
                [],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, i64>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, Option<String>>(5)?,
                    ))
                },
            )
        })
        .unwrap();
    assert_eq!(
        row,
        (
            "legacy-hold".into(),
            60_000,
            7_000,
            10_000,
            "legacy-run".into(),
            None
        )
    );
}

#[tokio::test]
async fn budget_owner_change_during_continuation_does_not_install_the_offer() {
    let f = stand_in::fixture();
    let fake = Fake::new();
    f.runner
        .set_routing(Relay::open(fake.clone(), f.store.clone(), None).unwrap());
    f.runner.set_spend_check_waits(true);
    f.runner.set_account_reuse(false);
    *fake.capabilities.lock().unwrap() =
        Some([cortexkit_role_routing::capabilities::ACCOUNT_CONTINUE.into()].into());
    let owner = stand_in::owner();
    let session = start(&f, &owner).await;
    admit_with(&fake, "hold-a");
    ask(&f.runner, &session, "admit", Some("first")).await;
    let run = run(&f.runner, &session);
    f.runner
        .route_account_reply(
            &session,
            &json!({"op":"report","sequence":1,"report":{
                "outcome":"exhausted","account_id":"a","credential_id":"a-key",
                "window":"5h","pool":"opus","resets_at":EXPIRES,"retry_after_s":60
            }}),
        )
        .await;
    *fake.answer.lock().unwrap() = Ok(
        json!({"kind":"offer", "account":"b", "credential_id":"b-key",
        "decision_id":"decision-b", "valid_until_ms":EXPIRES,
        "budget_hold":{"hold_id":"hold-b","expires_at_ms":EXPIRES,"owner":"new-budget"}}),
    );
    let reply = f.runner.route_account_reply(&session, &json!({"op":"account_for", "provider":"anthropic",
        "model":"opus", "request_id":"new-login", "mode":"continue", "refusals":true, "step":"main"})).await;
    assert!(reply["choice"].is_null(), "{reply}");
    assert_eq!(fake.account_requests().last().unwrap()["mode"], "continue");
    let status = f
        .call(&owner, "run.status", json!({"run_id": run.run_id}))
        .await
        .unwrap();
    assert_eq!(status["state"], "error");
    assert_eq!(status["error"]["provider_code"], "spend_check_unavailable");
}

#[tokio::test]
async fn legacy_budget_release_never_retargets_or_takes_another_owners_run_id() {
    let f = stand_in::fixture();
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    *fake.budget_owner.lock().unwrap() = "new-budget".into();
    fake.budget_lists
        .lock()
        .unwrap()
        .insert(cortexkit_role_budget::BUDGET_RUN_APPROVAL_CAPABILITY.into());
    let owner = stand_in::owner();
    let session = start(&f, &owner).await;
    let legacy: PlacedHold = serde_json::from_value(json!({"hold_id":"repeated-id",
        "expires_at_ms":EXPIRES,"admission_id":"old-admission"}))
    .unwrap();
    assert_eq!(legacy.owner(), "astrocyte");
    assert!(serde_json::to_value(&legacy)
        .unwrap()
        .get("owner")
        .is_none());
    let other = PlacedHold {
        owner: Some("new-budget".into()),
        ..legacy.clone()
    };
    f.runner
        .store
        .write(&session, |tx| {
            tx.owe_ended_budget_release(&legacy, None, "old-run")?;
            tx.owe_ended_budget_release(&other, None, "new-run")
        })
        .unwrap();
    *fake.budget_release_reply.lock().unwrap() = Err(CallFailure::Unreachable);
    release_once(&f.runner.store, &relay, &f.runner.clock)
        .await
        .unwrap();
    let work = f.runner.store.next_budget_release().unwrap().unwrap();
    assert_eq!(work.owner, "astrocyte");
    assert_eq!(work.ended_run_id.as_deref(), Some("old-run"));
    assert!(fake
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(module, method, body)| module == "astrocyte"
            && method == "budget.release"
            && *body == json!({"hold_id":"repeated-id", "ended_run_id":"old-run"})));
    f.clock.store(EXPIRES, SeqCst);
    release_once(&f.runner.store, &relay, &f.runner.clock)
        .await
        .unwrap();
    assert!(f.runner.store.next_budget_release().unwrap().is_none());
    assert_eq!(fake.budget_discoveries.load(SeqCst), 0);
}

#[tokio::test]
async fn budget_hold_survives_loss_between_the_hold_commit_and_routing_observation() {
    let mut f = stand_in::fixture();
    let fake = Fake::new();
    let relay = Relay::open(fake.clone(), f.store.clone(), None).unwrap();
    f.runner.set_routing(relay.clone());
    let session = start(&f, &stand_in::owner()).await;
    admit_with(&fake, "hold-before-crash");
    relay.stop_after_hold_commit.store(true, SeqCst);
    let reply = f
        .runner
        .route_account_reply(
            &session,
            &json!({
                "op":"account_for", "provider":"anthropic", "model":"opus", "refusals": true, "step":"main",
            }),
        )
        .await;
    assert!(reply["choice"].is_null(), "{reply}");
    let id = run(&f.runner, &session).run_id;
    assert!(relay
        .recorded_choice(&session, &id, "anthropic", "opus")
        .is_none());
    assert!(!fake
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(_, method, _)| method == "route.account_observe"));
    drop(relay);
    f.restart();
    assert_eq!(
        run(&f.runner, &session).budget_hold.unwrap().hold_id,
        "hold-before-crash"
    );
    end(&f.runner, &session, &id, "cancelled", None);
    assert_eq!(
        f.runner
            .store
            .next_budget_release()
            .unwrap()
            .unwrap()
            .hold_id,
        "hold-before-crash"
    );
}

#[tokio::test]
async fn budget_hold_continues_keeps_replaces_and_clears_the_durable_hold() {
    use cortexkit_role_routing::capabilities::ACCOUNT_CONTINUE;
    let f = stand_in::fixture();
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    f.runner.set_routing(relay);
    f.runner.set_account_reuse(false);
    *fake.capabilities.lock().unwrap() = Some([ACCOUNT_CONTINUE.into()].into());
    let session = start(&f, &stand_in::owner()).await;
    admit_with(&fake, "hold-a");
    let first = ask(&f.runner, &session, "admit", Some("first")).await;
    let original = run(&f.runner, &session).budget_hold.unwrap();
    assert_eq!(original.hold_id, "hold-a");
    assert_eq!(first["ask"], original.admission_id);
    let mut previous = "a";
    let mut previous_key = "a-key";
    for (index, account, key, hold) in [
        (1, "b", "b-key", Some(("hold-a", EXPIRES + 100))),
        (2, "c", "c-key", Some(("hold-c", EXPIRES + 200))),
        // The run's own account again, after its limit was set back.
        (3, "c", "c-key", Some(("hold-c", EXPIRES + 300))),
        (4, "d", "d-key", None),
    ] {
        f.runner
            .route_account_reply(
                &session,
                &json!({"op":"report","sequence":index,"report":{
                    "outcome":"exhausted","account_id":previous,"credential_id":previous_key,
                    "window":"5h","pool":"opus","resets_at":EXPIRES,"retry_after_s":60
                }}),
            )
            .await;
        let mut offer = json!({"kind":"offer", "account":account,"credential_id":key,
            "decision_id":format!("decision-{account}"), "valid_until_ms":EXPIRES});
        if let Some((id, expiry)) = hold {
            offer["budget_hold"] = json!({"hold_id":id,"expires_at_ms":expiry});
        }
        *fake.answer.lock().unwrap() = Ok(offer);
        let reply = ask(&f.runner, &session, "continue", Some(key)).await;
        assert_eq!(reply["choice"]["account_id"], account);
        assert_eq!(fake.account_requests().last().unwrap()["mode"], "continue");
        let recorded = run(&f.runner, &session).budget_hold;
        let queue = || f.runner.store.next_budget_release().unwrap();
        match index {
            1 => {
                assert_eq!(recorded, Some(original.clone()));
                assert!(queue().is_none());
            }
            2 => {
                let replacement = recorded.unwrap();
                assert_eq!(replacement.hold_id, "hold-c");
                assert_eq!(reply["ask"], replacement.admission_id);
                let owed = queue().unwrap();
                assert_eq!(owed.hold_id, "hold-a");
                assert_eq!(owed.expires_at_ms, EXPIRES);
                assert_eq!(owed.ended_run_id, None, "the run goes on");
                f.runner
                    .store
                    .settle_budget_release(&owed, true, f.runner.now())
                    .unwrap();
            }
            3 => {
                assert_eq!(recorded.unwrap().hold_id, "hold-c");
                assert!(queue().is_none(), "the hold the run keeps is not released");
            }
            _ => {
                assert!(recorded.is_none());
                assert_eq!(queue().unwrap().hold_id, "hold-c");
            }
        }
        previous = account;
        previous_key = key;
    }
}

#[tokio::test]
async fn app_started_work_checks_the_sessions_agent_and_project_from_zero() {
    use crate::runner::tests::{send, worker_plan};
    let mut samples = Vec::new();
    let mut placements = std::collections::BTreeSet::new();
    for (name, worker, agent, project) in [
        ("head", false, Some("agent-a"), Some("project-a")),
        ("worker", true, Some("agent-a"), Some("project-a")),
        ("project", false, None, Some("project-a")),
        ("personal", false, None, None),
    ] {
        let f = stand_in::fixture();
        let mut owner = stand_in::owner();
        owner.identity.session = format!("billing-{name}");
        let stamp = owner.stamp.as_mut().unwrap();
        stamp.scope_ref = format!("scope-{name}");
        stamp.project_id = project.map(str::to_owned);
        if worker {
            stamp.attributes.on_behalf_of_agent = agent.map(str::to_owned);
        } else {
            stamp.kind = subc_protocol::scope::ScopeKind::Head;
            stamp.attributes.agent_id = agent.map(str::to_owned);
        }
        let reference = owner.session_ref().unwrap();
        let mut first = send("first", "first");
        first["model"]["model"] = json!("opus");
        first["plan"] = worker_plan();
        first["plan"]["senders"] = json!([{"module":"sender", "idle_start":true}]);
        f.call(&owner, "session.send", first).await.unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        f.host.answer(&f.host.only(), "done");
        f.observe(&reference).await;

        let fake = Fake::new();
        *fake.answer.lock().unwrap() =
            Ok(json!({"account":{"account_id":"a","credential_id":"a-key","method":"apikey"}}));
        f.runner.set_routing(Relay::new(fake.clone()));
        let mut sender = stand_in::binding_as("sender");
        sender.identity.session.clone_from(&owner.identity.session);
        if worker {
            let other = sender.stamp.as_mut().unwrap();
            other.scope_ref = "elsewhere".into();
            other.project_id = Some("project-b".into());
            other.attributes.agent_id = Some("agent-b".into());
        } else {
            sender.stamp = None;
        }
        f.call(
            &sender,
            "session.send",
            json!({"send_id":"app", "prompt":"question", "delivery":["idle_start"]}),
        )
        .await
        .unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        let active = run(&f.runner, &reference);
        assert_eq!(active.agent_id.as_deref(), agent);
        ask(&f.runner, &reference, "admit", Some("paid-app-step")).await;
        let calls = fake.scoped_calls.lock().unwrap();
        let (scope, _, body) = calls
            .iter()
            .find(|(_, method, _)| method == cortexkit_role_budget::VERDICT)
            .expect("zero placement");
        assert_eq!(scope.scope_ref, format!("scope-{name}"));
        assert_eq!(body["est_cost_nanos"], 0);
        assert_eq!(body.get("agent_id").cloned(), agent.map(Value::from));
        assert_eq!(body.get("project_id").cloned(), project.map(Value::from));
        assert!(body.get("on_behalf_of_agent").is_none());
        assert!(placements.insert(body["request_id"].as_str().unwrap().to_owned()));
        samples.push(json!({"case": name, "scope": scope, "verdict": body}));
    }
    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_BILLING_OWNER") {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("requests.json"),
            serde_json::to_string_pretty(&samples).unwrap() + "\n",
        )
        .unwrap();
    }
}

#[tokio::test]
async fn budget_hold_records_only_the_starting_binding_agent() {
    let f = stand_in::fixture();
    let fake = Fake::new();
    f.runner.set_routing(Relay::new(fake.clone()));
    for (native, agent, worker, expected) in [
        ("head", Some("head-agent"), None, Some("head-agent")),
        ("worker", None, Some("worker-agent"), Some("worker-agent")),
        ("operator", None, None, None),
    ] {
        let mut binding = stand_in::owner();
        binding.identity.session = native.into();
        let stamp = binding.stamp.as_mut().unwrap();
        stamp.scope_ref = native.into();
        if agent.is_some() {
            stamp.kind = subc_protocol::scope::ScopeKind::Head;
        }
        stamp.attributes.agent_id = agent.map(str::to_owned);
        stamp.attributes.on_behalf_of_agent = worker.map(str::to_owned);
        let session = start(&f, &binding).await;
        admit_with(&fake, native);
        ask(&f.runner, &session, "admit", None).await;
        assert_eq!(run(&f.runner, &session).agent_id.as_deref(), expected);
    }
}

#[tokio::test]
async fn budget_hold_is_recorded_before_a_decision_started_run_reuses_its_choice() {
    let f = stand_in::fixture();
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    f.runner.set_routing(relay);
    f.runner.set_account_reuse(false);
    let binding = stand_in::owner();
    let session = binding.session_ref().unwrap();
    admit_with(&fake, "decision-hold");
    fake.answer.lock().unwrap().as_mut().unwrap()["reason"]["decision_id"] =
        json!("decision-start");
    f.call(
        &binding,
        "session.send",
        json!({
            "prompt":"hello", "send_id":"first", "route_decision_id":"decision-start",
            "model":{"provider":"anthropic","model":"opus"}
        }),
    )
    .await
    .unwrap();
    f.handover_finished(&session).await;
    f.observe(&session).await;
    let recorded = run(&f.runner, &session).budget_hold.unwrap();
    assert_eq!(recorded.hold_id, "decision-hold");
    let before = f.runner.store.write_transactions();
    let replay = ask(&f.runner, &session, "admit", Some("cached-step")).await;
    assert_eq!(replay["ask"], recorded.admission_id);
    assert_eq!(run(&f.runner, &session).budget_hold, Some(recorded));
    assert_eq!(
        f.runner.store.write_transactions(),
        before + 1,
        "the first held main step records only its ordinal and empty estimate"
    );
    ask(&f.runner, &session, "admit", Some("cached-step")).await;
    assert_eq!(
        f.runner.store.write_transactions(),
        before + 1,
        "a retry does not rewrite the check"
    );
    assert_eq!(fake.account_requests().len(), 1);
    assert!(f.runner.store.next_budget_release().unwrap().is_none());
}

#[tokio::test]
async fn budget_hold_terminal_release_commits_rolls_back_and_retries_after_restart() {
    let mut f = stand_in::fixture();
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    f.runner.set_routing(relay.clone());
    let session = start(&f, &stand_in::owner()).await;
    admit_with(&fake, "hold-a");
    ask(&f.runner, &session, "admit", None).await;
    let run = run(&f.runner, &session);
    assert!(f.runner.store.next_budget_release().unwrap().is_none());
    let rolled_back = f.runner.store.write(&session, |tx| {
        let mut ended: RunRecord = tx.run_state(&run.run_id)?.unwrap();
        ended.state = "cancelled".into();
        tx.put_run_state(&ended.run_id, &ended)?;
        Err::<(), _>(rusqlite::Error::InvalidQuery)
    });
    assert!(rolled_back.is_err());
    assert!(f.runner.store.next_budget_release().unwrap().is_none());
    end(&f.runner, &session, &run.run_id, "cancelled", None);
    let pending = f
        .runner
        .store
        .next_budget_release()
        .unwrap()
        .expect("the terminal transaction durably queued the budget release");
    assert_eq!(pending.scope, run.scope);

    *fake.budget_release_reply.lock().unwrap() = Err(CallFailure::Unreachable);
    release_once(&f.runner.store, &relay, &f.runner.clock)
        .await
        .unwrap();
    let due = f.runner.now() + 30_000;
    assert_eq!(
        f.runner
            .store
            .next_budget_release()
            .unwrap()
            .unwrap()
            .due_ms,
        due
    );
    f.restart();
    let next = Fake::new();
    let relay = Relay::new(next.clone());
    assert_eq!(
        release_once(&f.runner.store, &relay, &f.runner.clock)
            .await
            .unwrap(),
        Some(Duration::from_secs(30))
    );
    assert_eq!(next.budget_discoveries.load(SeqCst), 0);
    f.clock.store(due, SeqCst);
    release_once(&f.runner.store, &relay, &f.runner.clock)
        .await
        .unwrap();
    assert_eq!(next.budget_discoveries.load(SeqCst), 0);
    assert_eq!(
        next.scoped_calls.lock().unwrap().as_slice(),
        &[(
            run.scope.unwrap(),
            "budget.release".into(),
            json!({"hold_id":"hold-a"})
        )]
    );
    assert!(f.runner.store.next_budget_release().unwrap().is_none());
    end(&f.runner, &session, &run.run_id, "cancelled", None);
    assert!(f.runner.store.next_budget_release().unwrap().is_none());
}

/// An approval can cover a whole run, so an owner that offers this is told when the run is over.
#[tokio::test]
async fn budget_hold_release_names_the_ended_run_to_an_owner_that_approves_runs() {
    for approves_runs in [true, false] {
        let f = stand_in::fixture();
        let fake = Fake::new();
        let relay = Relay::new(fake.clone());
        f.runner.set_routing(relay.clone());
        let session = start(&f, &stand_in::owner()).await;
        admit_with(&fake, "hold-a");
        ask(&f.runner, &session, "admit", None).await;
        let id = run(&f.runner, &session).run_id;
        end(&f.runner, &session, &id, "completed", None);
        let mut expected = json!({"hold_id":"hold-a"});
        if approves_runs {
            fake.budget_lists
                .lock()
                .unwrap()
                .insert(cortexkit_role_budget::BUDGET_RUN_APPROVAL_CAPABILITY.into());
            expected["ended_run_id"] = json!(id);
        }
        release_once(&f.runner.store, &relay, &f.runner.clock)
            .await
            .unwrap();
        let calls = fake.scoped_calls.lock().unwrap();
        let (_, _, released) = calls
            .iter()
            .find(|(_, op, _)| op == "budget.release")
            .unwrap();
        assert_eq!(*released, expected);
    }
}

/// The person stops a message, and the account that it waited for comes afterwards. Nothing goes
/// out on that hold, so its owner needn't go on counting it.
#[tokio::test]
async fn a_hold_that_comes_after_its_run_ended_is_given_back_as_unused() {
    for takes_the_word in [true, false] {
        let f = stand_in::fixture();
        let fake = Fake::new();
        let relay = Relay::new(fake.clone());
        f.runner.set_routing(relay.clone());
        if takes_the_word {
            let mut lists = fake.budget_lists.lock().unwrap();
            lists.insert(cortexkit_role_budget::BUDGET_RELEASE_UNUSED_CAPABILITY.into());
        }
        let session = start(&f, &stand_in::owner()).await;
        admit_with(&fake, "hold-a");
        ask(&f.runner, &session, "admit", None).await;
        let running = run(&f.runner, &session);
        let id = running.run_id;
        end(&f.runner, &session, &id, "cancelled", None);
        let late = PlacedHold {
            hold_id: "hold-late".into(),
            ..running.budget_hold.unwrap()
        };
        let taken = f.runner.record_selection(
            &session,
            &id,
            None,
            Some(&late),
            Some("a-key"),
            None,
            None,
            || {},
        );
        assert_eq!(taken.unwrap(), None);
        for _ in 0..2 {
            release_once(&f.runner.store, &relay, &f.runner.clock)
                .await
                .unwrap();
        }
        let calls = fake.calls.lock().unwrap();
        let released: Vec<_> = calls
            .iter()
            .filter(|(_, op, _)| op == "budget.release")
            .map(|(_, _, body)| (body["hold_id"].clone(), body.get("nothing_sent").cloned()))
            .collect();
        assert_eq!(
            released,
            [
                (json!("hold-a"), None),
                (json!("hold-late"), takes_the_word.then_some(json!(true)))
            ]
        );
    }
}

/// The next try is due by the wall clock, which goes on while the computer sleeps.
#[tokio::test]
async fn budget_hold_release_looks_at_the_clock_again_within_a_minute() {
    let f = stand_in::fixture();
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    f.runner.set_routing(relay.clone());
    let session = start(&f, &stand_in::owner()).await;
    admit_with(&fake, "hold-a");
    ask(&f.runner, &session, "admit", None).await;
    let id = run(&f.runner, &session).run_id;
    end(&f.runner, &session, &id, "cancelled", None);
    *fake.budget_release_reply.lock().unwrap() = Err(CallFailure::Unreachable);
    for backoff_ms in [30_000, 60_000, 120_000] {
        release_once(&f.runner.store, &relay, &f.runner.clock)
            .await
            .unwrap();
        let pending = f.runner.store.next_budget_release().unwrap().unwrap();
        assert_eq!(pending.due_ms, f.runner.now() + backoff_ms);
        assert_eq!(
            release_once(&f.runner.store, &relay, &f.runner.clock)
                .await
                .unwrap(),
            Some(Duration::from_millis(backoff_ms.min(60_000)))
        );
        f.clock.store(pending.due_ms, SeqCst);
    }
}

#[tokio::test]
async fn budget_hold_every_terminal_state_owes_release_and_expiry_stops_retries() {
    let f = stand_in::fixture();
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    f.runner.set_routing(relay.clone());
    for (native, state, reason) in [
        ("complete", "completed", None),
        ("error", "error", None),
        ("interrupt", "interrupted", None),
        ("expire", "interrupted", Some("restart_expired")),
        ("loop", "interrupted", Some("restart_loop")),
    ] {
        let mut binding = stand_in::owner();
        binding.identity.session = native.into();
        let session = start(&f, &binding).await;
        admit_with(&fake, native);
        ask(&f.runner, &session, "admit", None).await;
        end(
            &f.runner,
            &session,
            &run(&f.runner, &session).run_id,
            state,
            reason,
        );
        let pending = f.runner.store.next_budget_release().unwrap().unwrap();
        assert_eq!(pending.hold_id, native);
        // The store does not need the session or run to dispatch its release.
        f.store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "DELETE FROM harness_runner_run WHERE session_ref=?1",
                    [&session],
                )?;
                Ok(())
            })
            .unwrap();
        assert_eq!(
            f.runner
                .store
                .next_budget_release()
                .unwrap()
                .unwrap()
                .hold_id,
            native
        );
        f.clock.store(EXPIRES, SeqCst);
        release_once(&f.runner.store, &relay, &f.runner.clock)
            .await
            .unwrap();
        assert!(f.runner.store.next_budget_release().unwrap().is_none());
        f.clock.store(1_000_000, SeqCst);
    }
    assert_eq!(fake.budget_discoveries.load(SeqCst), 0);
}

#[tokio::test]
async fn budget_holdless_routing_adds_no_store_transaction_or_budget_discovery() {
    let f = stand_in::fixture();
    let fake = Fake::new();
    // No limit counts a sign-in to a subscription.
    *fake.answer.lock().unwrap() =
        Ok(json!({"account": {"account_id": "a", "credential_id": "c", "method": "oauth"}}));
    let relay = Relay::new(fake.clone());
    f.runner.set_routing(relay.clone());
    f.runner.set_account_reuse(false);
    let session = start(&f, &stand_in::owner()).await;
    let before = f.runner.store.write_transactions();
    // No request ID, so the existing routing attempt journal does not write either.
    assert_eq!(
        ask(&f.runner, &session, "admit", None).await["choice"]["credential_id"],
        "c"
    );
    assert_eq!(f.runner.store.write_transactions(), before);
    assert_eq!(fake.account_requests().len(), 1);
    // The in-process gateway question waits for capacity, but a successful holdless
    // answer still has no budget-side work.
    let gateway = f
        .runner
        .admit_account_until_capacity(
            &session,
            "anthropic",
            "opus",
            None,
            None,
            std::future::pending(),
        )
        .await;
    assert!(matches!(gateway, crate::routing::Admission::Chosen(_)));
    assert_eq!(f.runner.store.write_transactions(), before);
    let run = run(&f.runner, &session);
    assert!(run.budget_hold.is_none());
    assert_eq!(run.agent_id, None);
    end(&f.runner, &session, &run.run_id, "cancelled", None);
    assert!(release_once(&f.runner.store, &relay, &f.runner.clock)
        .await
        .unwrap()
        .is_none());
    assert_eq!(fake.budget_discoveries.load(SeqCst), 0);
}
