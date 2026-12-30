use super::*;
use crate::runner::{
    stand_in,
    tests::{send, worker_plan},
};
use serde_json::json;
use std::sync::{Arc, Mutex};

struct Service(Mutex<ScopeStamp>);

#[async_trait::async_trait]
impl crate::scope_epochs::Describe for Service {
    async fn describe(
        &self,
        owner: &subc_protocol::Principal,
        scope_ref: &str,
    ) -> Result<crate::scope_epochs::Described, crate::scope_epochs::NoAnswer> {
        let stamp = self.0.lock().unwrap().clone();
        assert_eq!(&stamp.owner, owner);
        assert_eq!(stamp.scope_ref, scope_ref);
        Ok(crate::scope_epochs::Described {
            live: Some(stamp),
            owner_synced: true,
            owner_configured: true,
            gone: false,
        })
    }
}

fn linked(f: &stand_in::Fixture) -> (Binding, Arc<Service>) {
    let mut binding = stand_in::owner();
    let stamp = binding.stamp.as_mut().unwrap();
    stamp.billed_to_parent = true;
    stamp.parent_state = Some(ParentState::Linked);
    stamp.attributes.on_behalf_of_agent = Some("a".into());
    stamp.project_id = Some("one".into());
    let service = Arc::new(Service(Mutex::new(stamp.clone())));
    f.runner.daemon_upgrade.scopes.ask_through(service.clone());
    (binding, service)
}

#[tokio::test]
async fn linked_work_without_routing_does_not_invite_a_local_account_choice() {
    let f = stand_in::fixture();
    let (binding, _service) = linked(&f);
    let reference = binding.session_ref().unwrap();
    f.call(
        &binding,
        "session.send",
        json!({
            "send_id":"first", "prompt":"question", "model":{"provider":"anthropic","model":"opus"}
        }),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let answer = f.runner.route_account_reply(&reference, &json!({"op":"account_for", "provider":"anthropic", "model":"opus", "request_id":"first", "refusals":true, "step":"main", "waits_for_selection":true})).await;
    assert!(answer["choice"].is_null(), "{answer}");
    assert_eq!(
        answer["refused"]["routing_code"], "account_selection_unavailable",
        "{answer}"
    );
}

#[tokio::test]
async fn gateway_never_asks_for_an_account_while_the_parent_is_unverified() {
    use crate::routing::{tests::Fake, Admission, Relay};
    use std::time::Duration;
    let f = stand_in::fixture();
    let (binding, service) = linked(&f);
    let reference = binding.session_ref().unwrap();
    let route = Fake::new();
    f.runner.set_routing(Relay::new(route.clone()));
    f.call(
        &binding,
        "session.send",
        json!({
            "send_id":"first", "prompt":"question", "model":{"provider":"anthropic","model":"opus"}
        }),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let live = service.0.lock().unwrap().clone();
    {
        let mut stamp = service.0.lock().unwrap();
        stamp.parent_state = Some(ParentState::Pending);
        stamp.project_id = None;
        stamp.attributes.on_behalf_of_agent = None;
    }
    let count = route.account_requests().len();
    let (stop, cancelled) = tokio::sync::oneshot::channel();
    let ask = f.runner.admit_gateway_request(
        &reference,
        "anthropic",
        "opus",
        None,
        None,
        Some("cancelled"),
        false,
        async {
            let _ = cancelled.await;
        },
    );
    tokio::pin!(ask);
    assert!(tokio::time::timeout(Duration::from_millis(100), &mut ask)
        .await
        .is_err());
    stop.send(()).unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), ask)
            .await
            .unwrap(),
        Admission::NoRun
    ));
    let retry = f.runner.admit_gateway_request(
        &reference,
        "anthropic",
        "opus",
        None,
        None,
        Some("restored"),
        false,
        std::future::pending(),
    );
    tokio::pin!(retry);
    assert!(tokio::time::timeout(Duration::from_millis(100), &mut retry)
        .await
        .is_err());
    assert_eq!(route.account_requests().len(), count);
    *service.0.lock().unwrap() = live;
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), retry)
            .await
            .unwrap(),
        Admission::Chosen(_)
    ));
    assert_eq!(route.account_requests().len(), count + 1);
}

#[tokio::test]
async fn a_changed_parent_releases_the_paid_reservation_with_its_original_run() {
    let ordinary = released_after_change(false).await;
    let approval = released_after_change(true).await;
    assert_ne!(
        ordinary["payer"]["admission_id"],
        approval["payer"]["admission_id"]
    );
    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_PARENT_RELEASE") {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(dir);
        std::fs::create_dir_all(&dir).unwrap();
        let both = json!({"ordinary": ordinary, "run_approval": approval});
        std::fs::write(
            dir.join("release.json"),
            serde_json::to_string_pretty(&both).unwrap() + "\n",
        )
        .unwrap();
    }
}

async fn released_after_change(approves_runs: bool) -> serde_json::Value {
    use crate::routing::{tests::Fake, Relay};
    let f = stand_in::fixture();
    let (mut binding, service) = linked(&f);
    let case = if approves_runs {
        "approval"
    } else {
        "ordinary"
    };
    binding.identity.session = format!("release-{case}");
    let hold_id = format!("hold-{case}");
    let reference = binding.session_ref().unwrap();
    let route = Fake::new();
    if approves_runs {
        route
            .budget_lists
            .lock()
            .unwrap()
            .insert(cortexkit_role_budget::BUDGET_RUN_APPROVAL_CAPABILITY.into());
    }
    *route.budget_release_reply.lock().unwrap() = Ok(json!({"released":true}));
    *route.answer.lock().unwrap() = Ok(json!({
        "account":{"account_id":"a", "credential_id":"a-key", "method":"apikey"},
        "reason":{"decision_id":"decision-a"},
        "budget_hold":{"hold_id":hold_id, "expires_at_ms":2_000_000}
    }));
    let relay = Relay::open(route.clone(), f.store.clone(), None).unwrap();
    f.runner.set_routing(relay.clone());
    f.call(
        &binding,
        "session.send",
        json!({
            "send_id":"first", "prompt":"question", "model":{"provider":"anthropic","model":"opus"}
        }),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let request = |id: &str| json!({"op":"account_for", "provider":"anthropic", "model":"opus", "request_id": id, "refusals":true, "step":"main"});
    let first = f
        .runner
        .route_account_reply(&reference, &request("first"))
        .await;
    assert_eq!(first["choice"]["credential_id"], "a-key", "{first}");
    let active = f.runner.admitted_run(&reference).unwrap().unwrap();
    let hold = active.budget_hold.unwrap();
    assert_eq!(hold.hold_id, hold_id);
    assert!(f.runner.store.next_budget_release().unwrap().is_none());
    let calls = route.account_requests().len();
    service.0.lock().unwrap().attributes.on_behalf_of_agent = Some("b".into());
    let second = f
        .runner
        .route_account_reply(&reference, &request("second"))
        .await;
    assert!(second["choice"].is_null(), "{second}");
    assert_eq!(route.account_requests().len(), calls);
    let release = f.runner.store.next_budget_release().unwrap().unwrap();
    assert_eq!(release.hold_id, hold_id);
    assert_eq!(release.ended_run_id.as_ref(), Some(&active.run_id));
    assert_eq!(release.scope.unwrap().project_id.as_deref(), Some("one"));
    crate::runner::spend_holds::release_once(&f.runner.store, &relay, &f.runner.clock)
        .await
        .unwrap();
    assert!(f.runner.store.next_budget_release().unwrap().is_none());
    let calls = route.scoped_calls.lock().unwrap();
    let mut releases = calls.iter().filter(|(_, op, _)| op == "budget.release");
    let (scope, _, body) = releases
        .next()
        .expect("the budget owner received the release");
    assert!(releases.next().is_none());
    let mut expected = json!({"hold_id": hold_id});
    if approves_runs {
        expected["ended_run_id"] = json!(active.run_id);
    }
    assert_eq!(*body, expected);
    let original = route.account_requests();
    assert_eq!(original.len(), 1);
    assert_eq!(original[0]["admission_id"], hold.admission_id);

    // Both the report and the matching reply can arrive after the owner changed.
    // Use the step's original run, not the current stamp or the report's admission_id.
    let mut report =
        crate::payer::report::stand_in(&format!("late-{case}"), "primary", "completed");
    report["model"] = json!("opus");
    report["charge_basis"] = json!("metered_api");
    report["account_id"] = json!("a");
    report["credential_id"] = json!("a-key");
    report["usage"] = json!({"input":5, "output":6});
    report["admission_id"] = json!("not-the-placement");
    let row = json!({"id":"late", "type":"assistant", "finish":"stop", "provider_response_id":report["provider_response_id"],
        "time":{"created":10,"completed":20}, "tokens":{"input":5,"output":6},
        "model":{"providerID":"anthropic","id":"opus"}});
    assert!(f.runner.take_billing_report(&reference, &report));
    let billed = f
        .runner
        .store
        .write(&reference, |tx| {
            tx.count_step(&active.lineage, 2, "late", &active.run_id, &row.to_string())?;
            tx.payer_outbox(10)
        })
        .unwrap();
    assert_eq!(billed.len(), 1);
    assert_eq!(billed[0].1.admission_id.as_ref(), Some(&hold.admission_id));
    assert_eq!(billed[0].1.run_id.as_ref(), Some(&active.run_id));
    json!({"admission": original[0], "scope": scope, "release": body, "payer": billed[0].1})
}

#[tokio::test]
async fn a_finished_answer_survives_a_changed_payer_and_restart_on_an_admitted_owner_route() {
    use std::sync::atomic::Ordering::SeqCst;

    let mut f = stand_in::fixture();
    let (binding, service) = linked(&f);
    let reference = binding.session_ref().unwrap();
    let mut request = send("summarize", "original");
    request["plan"] = worker_plan();
    f.call(&binding, "session.send", request).await.unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let run = f.runner.admitted_run(&reference).unwrap().unwrap().run_id;
    f.host.answer(&f.host.only(), "the original summary");
    f.observe(&reference).await;
    let receipt = json!({"send_id":"original"});
    let original = f
        .call(&binding, "session.send_status", receipt.clone())
        .await
        .unwrap();
    assert_eq!(original["run_id"], run, "{original}");

    // The service has admitted the owner on a new, linked epoch. A refused
    // route for an ended parent never reaches the runner.
    let mut later = binding.clone();
    let stamp = later.stamp.as_mut().unwrap();
    stamp.scope_epoch += 1;
    stamp.project_id = Some("two".into());
    *service.0.lock().unwrap() = stamp.clone();
    f.call(&later, "session.head", json!({})).await.unwrap();
    f.restart();
    f.runner.daemon_upgrade.scopes.ask_through(service.clone());
    assert!(
        f.runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .billing_owner_changed
    );
    let mut read = binding.clone();
    read.stamp = None;
    // A live link still allows ordinary reads on a route with no scope.
    f.call(&read, "session.head", json!({})).await.unwrap();
    let mut subscribed = f
        .runner
        .subscribe(&read, &json!({"from":"start"}))
        .await
        .unwrap();
    {
        let mut stamp = service.0.lock().unwrap();
        stamp.parent_state = Some(ParentState::Ended);
        stamp.attributes.on_behalf_of_agent = None;
        stamp.project_id = None;
    }
    // The original owner can recover the same answer without the ended scope.
    let revoked = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        f.runner.next_events(&mut subscribed),
    )
    .await
    .expect("revoke before sending even the first stored page")
    .unwrap_err();
    assert_eq!(
        revoked
            .downcast_ref::<crate::runner::subscribe::ReadRevoked>()
            .unwrap()
            .0
            .code,
        "scope_owner_mismatch"
    );
    let result = f
        .call(&read, "run.result", json!({"run_id":run}))
        .await
        .unwrap();
    assert_eq!(result["state"], "completed", "{result}");
    assert_eq!(result["final_message"]["text"], "the original summary");
    let after = f
        .call(&read, "session.send_status", receipt.clone())
        .await
        .unwrap();
    assert_eq!(after["run_id"], run);
    assert_eq!(after["state"], original["state"]);
    for (method, body) in [
        ("session.send", send("summarize", "duplicate")),
        ("session.head", json!({})),
        ("session.read", json!({})),
        ("run.status", json!({"run_id":run})),
        ("session.fork_prepare", json!({})),
    ] {
        let error = f.call(&read, method, body).await.unwrap_err();
        assert_eq!(error.code, "scope_owner_mismatch", "{method}: {error:?}");
    }
    assert!(matches!(f.runner.subscribe(&read,&json!({})).await,
        Err(error) if error.code == "scope_owner_mismatch"));
    let mut other = stand_in::binding_as("other");
    other.stamp = None;
    for (method, body) in [
        ("run.result", json!({"run_id":run})),
        ("session.send_status", receipt),
        ("session.release", json!({})),
    ] {
        assert!(f.call(&other, method, body).await.is_err(), "{method}");
    }
    let closed = f.call(&read, "session.release", json!({})).await.unwrap();
    assert!(
        matches!(closed["state"].as_str(), Some("deleted" | "pending")),
        "{closed}"
    );
    assert_eq!(f.host.delivery_offers.load(SeqCst), 1);
}

#[tokio::test]
async fn owner_change_ends_live_work_and_survives_a_restart_and_a_return_to_the_first_owner() {
    let mut f = stand_in::fixture();
    let (binding, service) = linked(&f);
    let reference = binding.session_ref().unwrap();
    let mut first = send("first", "first");
    first["plan"] = worker_plan();
    f.call(&binding, "session.send", first).await.unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let run = f.runner.admitted_run(&reference).unwrap().unwrap().run_id;
    f.call(
        &binding,
        "session.send",
        json!({"send_id":"behind", "prompt":"later", "delivery":["idle_start"]}),
    )
    .await
    .unwrap();
    let mut later = binding.clone();
    later.stamp.as_mut().unwrap().scope_epoch += 1;
    *service.0.lock().unwrap() = later.stamp.clone().unwrap();
    f.call(&later, "session.head", json!({})).await.unwrap();
    assert!(
        !f.runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .billing_owner_changed
    );
    later.stamp.as_mut().unwrap().scope_epoch += 1;
    later.stamp.as_mut().unwrap().project_id = Some("two".into());
    *service.0.lock().unwrap() = later.stamp.clone().unwrap();
    f.call(&later, "session.head", json!({})).await.unwrap();
    let status = f
        .call(&later, "run.status", json!({"run_id":run}))
        .await
        .unwrap();
    assert_eq!(
        status["error"]["provider_code"], "billing_owner_changed",
        "{status}"
    );
    let behind = f
        .call(&later, "session.send_status", json!({"send_id":"behind"}))
        .await
        .unwrap();
    assert_eq!(behind["state"], "not_delivered", "{behind}");
    let prior = f
        .call(&later, "session.send_status", json!({"send_id":"first"}))
        .await
        .unwrap();
    assert_ne!(prior["state"], "not_delivered", "{prior}");
    f.restart();
    let stored = f.runner.session(&reference).unwrap().unwrap();
    assert!(stored.billing_owner_changed);
    assert_eq!(stored.launch.scope.as_ref().unwrap().epoch, 2);
    assert_eq!(
        stored.launch.scope.as_ref().unwrap().project_id.as_deref(),
        Some("one")
    );
    assert_eq!(
        stored.billing_owner.unwrap().project_id.as_deref(),
        Some("one")
    );
    let refusal = f
        .call(
            &binding,
            "session.send",
            json!({"send_id":"new","prompt":"new", "delivery":["idle_start"]}),
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "billing_owner_changed", "{refusal:?}");
}

#[test]
fn a_missing_parent_is_not_a_verified_unnamed_parent() {
    let mut stamp = super::super::stand_in::owner().stamp.unwrap();
    stamp.billed_to_parent = true;
    stamp.attributes = Default::default();
    stamp.project_id = None;
    for (state, problem) in [
        (None, Problem::Pending),
        (Some(ParentState::Pending), Problem::Pending),
        (Some(ParentState::Ended), Problem::Ended),
    ] {
        stamp.parent_state = state;
        assert_eq!(verified(&stamp), Err(problem));
    }
    stamp.parent_state = Some(ParentState::Linked);
    assert_eq!(
        verified(&stamp).unwrap(),
        BillingOwner::from_stamp(None, None, None, true)
    );
}

#[tokio::test(start_paused = true)]
async fn no_cached_choice_while_the_parent_is_pending_and_no_replay_after_sixty_seconds() {
    use std::time::Duration;
    let f = stand_in::fixture();
    let (binding, service) = linked(&f);
    let reference = binding.session_ref().unwrap();
    let mut first = send("first", "first");
    first["plan"] = worker_plan();
    f.call(&binding, "session.send", first).await.unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let run = f.runner.admitted_run(&reference).unwrap().unwrap().run_id;
    {
        let mut stamp = service.0.lock().unwrap();
        stamp.parent_state = Some(ParentState::Pending);
        stamp.project_id = None;
        stamp.attributes.on_behalf_of_agent = None;
    }
    let session = f.runner.session(&reference).unwrap().unwrap();
    let missing = f
        .runner
        .check_parent(&reference, &session)
        .await
        .unwrap_err();
    assert_eq!(missing.code, "scope_parent_pending");
    tokio::task::yield_now().await;
    for _ in 0..59 {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert!(f.runner.admitted_run(&reference).unwrap().is_some());
    tokio::time::sleep(Duration::from_secs(2)).await;
    let status = f
        .call(&binding, "run.status", json!({"run_id":run}))
        .await
        .unwrap();
    assert_eq!(
        status["error"]["provider_code"], "scope_parent_pending",
        "{status}"
    );
    assert_eq!(status["error"]["class"], "transient");
    assert!(
        !f.runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .billing_owner_changed
    );
}

#[test]
fn linked_service_stamps_carry_billing_identity_but_not_authority() {
    // The service's three sample binds show who pays for a child scope:
    // an agent and project, a worker's agent, or neither.
    let samples: serde_json::Value =
        serde_json::from_str(include_str!("scope-stamps.json")).unwrap();
    for (key, agent, project) in [
        (
            "bind_linked_agent_and_project",
            Some("agent-1"),
            Some("project-1"),
        ),
        ("bind_linked_worker_parent", Some("agent-2"), None),
        ("bind_linked_unnamed_parent", None, None),
    ] {
        let stamp = serde_json::from_value(samples[key].clone()).unwrap();
        let owner = verified(&stamp).unwrap();
        assert_eq!(owner, BillingOwner::from_stamp(agent, None, project, true));
        assert!(!stamp.owner_authorized);
        assert!(stamp.attributes.agent_id.is_none());
        assert!(!BillingOwner::stays(None, &owner, true));
        assert!(BillingOwner::stays(Some(&owner), &owner, true));
    }
}
