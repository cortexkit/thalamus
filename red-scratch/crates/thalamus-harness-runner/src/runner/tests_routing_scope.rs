use super::*;
use crate::management::SessionScope;
use subc_protocol::scope::ScopeKind;

#[tokio::test]
async fn routing_scope_runs_keep_their_carrier_for_interleaved_asks_and_replayed_reports() {
    let f = super::super::super::tests::fixture();
    let fake = Fake::new();
    let relay = Relay::open(fake.clone(), f.store.clone(), None).unwrap();
    f.runner.set_routing(relay.clone());
    f.runner.set_account_reuse(false);

    let make_binding = |session, kind, reference: &str| {
        let mut binding = super::super::super::tests::owner();
        binding.identity = BindIdentity::new(crate::runner::host::OPENCODE2, session);
        let stamp = binding.stamp.as_mut().unwrap();
        stamp.kind = kind;
        stamp.scope_ref = reference.into();
        stamp.project_id = Some("project-at-start".into());
        binding
    };
    let head = make_binding("head", ScopeKind::Head, "head-scope");
    let worker = make_binding("worker", ScopeKind::Worker, "worker-scope");
    let legacy = make_binding("legacy", ScopeKind::Worker, "legacy-scope");
    let head_ref = head.session_ref().unwrap();
    let worker_ref = worker.session_ref().unwrap();
    let legacy_ref = legacy.session_ref().unwrap();
    for (binding, reference) in [
        (&head, &head_ref),
        (&worker, &worker_ref),
        (&legacy, &legacy_ref),
    ] {
        send(&f, binding, reference, "first").await;
    }
    let read_scope = |reference: &str| {
        let run = f.runner.admitted_run(reference).unwrap().unwrap();
        (run.run_id, run.scope)
    };
    let (head_run, head_scope) = read_scope(&head_ref);
    let (worker_run, worker_scope) = read_scope(&worker_ref);
    let (legacy_run, _) = read_scope(&legacy_ref);
    let expected = |scope_ref: &str| SessionScope {
        owner: Principal::Reserved {
            module_id: "prefrontal-core".into(),
        },
        scope_ref: scope_ref.into(),
        epoch: 1,
        project_id: Some("project-at-start".into()),
    };
    assert_eq!(head_scope, Some(expected("head-scope")));
    assert_eq!(worker_scope, Some(expected("worker-scope")));

    // Simulate a run recorded by a build that did not persist scope, while its
    // session still has one. The absence of the run member is authoritative.
    f.runner
        .store
        .write(&legacy_ref, |tx| {
            let mut run: RunRecord = tx.run(&legacy_run)?.unwrap();
            run.scope = None;
            tx.put_run_state(&legacy_run, &run)
        })
        .unwrap();
    for (reference, continues) in [
        (&head_ref, false),
        (&worker_ref, false),
        (&legacy_ref, false),
        (&worker_ref, true),
        (&head_ref, true),
    ] {
        let answer = f
            .runner
            .route_account_reply(
                reference,
                &json!({
                    "op":"account_for", "provider":"anthropic", "model":"opus",
                    "mode": if continues { "continue" } else { "admit" },
                }),
            )
            .await;
        assert_eq!(answer["choice"]["credential_id"], "c", "{answer}");
    }
    let carriers: Vec<_> = fake
        .scoped_calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, method, _)| method == "route.account_for")
        .map(|(scope, _, params)| {
            assert!(params.get("scope").is_none());
            (
                scope.scope_ref.clone(),
                params["conversation_key"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    assert_eq!(
        carriers,
        [
            ("head-scope".into(), head_ref.clone()),
            ("worker-scope".into(), worker_ref.clone()),
            ("worker-scope".into(), worker_ref.clone()),
            ("head-scope".into(), head_ref.clone()),
        ]
    );
    assert_eq!(fake.account_requests().len(), 5);

    relay
        .drain(tokio::time::Instant::now() + Duration::from_secs(3))
        .await;
    assert_eq!(relay.snapshot()["observations"]["held"], 0);
    for reference in [&head_ref, &worker_ref, &legacy_ref] {
        relay.report(
            reference,
            1,
            &json!({"outcome":"served", "account_id":"a", "credential_id":"c"}),
        );
    }
    relay.report(
        &head_ref,
        2,
        &json!({"outcome":"exhausted", "account_id":"a", "credential_id":"c", "window":"5h"}),
    );
    for (reference, id) in [
        (&head_ref, &head_run),
        (&worker_ref, &worker_run),
        (&legacy_ref, &legacy_run),
    ] {
        f.runner
            .store
            .write(reference, |tx| {
                let mut run: RunRecord = tx.run(id)?.unwrap();
                run.state = "completed".into();
                run.ended_at = Some(FAILED_AT);
                tx.put_run_state(id, &run)
            })
            .unwrap();
    }
    // Move the head session without changing the historical run. Keeping the
    // runner detached from the replay also verifies the outbox needs no live host.
    f.runner
        .store
        .write(&head_ref, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.launch.scope.as_mut().unwrap().epoch = 2;
            tx.put_session(&session, FAILED_AT)
        })
        .unwrap();

    let restarted = Fake::new();
    let replay = Relay::open(restarted.clone(), f.store.clone(), None).unwrap();
    let bodies = restarted.observations(9).await;
    {
        let stamped = restarted.scoped_calls.lock().unwrap();
        for body in bodies {
            let carrier = stamped
                .iter()
                .find(|(_, _, candidate)| *candidate == body)
                .map(|(scope, _, _)| scope);
            let expected = match body["run_id"].as_str() {
                Some(id) if id == head_run => head_scope.as_ref(),
                Some(id) if id == worker_run => worker_scope.as_ref(),
                Some(id) if id == legacy_run => None,
                None if body["kind"] == "account_limit_exhausted" => None,
                _ => panic!("unexpected replay: {body}"),
            };
            assert_eq!(carrier, expected, "{body}");
        }
    }
    replay
        .drain(tokio::time::Instant::now() + Duration::from_secs(3))
        .await;
}

/// The daemon opens no route under an epoch that has ended. A turn that is under way takes the
/// later one from whatever its owner asks next, and reaches an account again.
#[tokio::test]
async fn a_running_turn_takes_the_later_epoch_of_its_scope_from_any_route_of_the_owner() {
    let (f, owner, session, fake) = started(false).await;
    f.runner.set_account_reuse(false);
    let at = |epoch: u64| {
        let mut binding = owner.clone();
        binding.stamp.as_mut().unwrap().scope_epoch = epoch;
        binding
    };
    let ask = || async {
        let ask = json!({"op": "account_for", "provider": "anthropic", "model": "opus"});
        f.runner.route_account_reply(&session, &ask).await;
        let calls = fake.scoped_calls.lock().unwrap();
        let mut asked = calls.iter().filter(|call| call.1 == "route.account_for");
        asked.next_back().unwrap().0.epoch
    };
    let recorded = || {
        let run = f.runner.admitted_run(&session).unwrap().unwrap();
        let session = f.runner.session(&session).unwrap().unwrap();
        [run.scope, session.launch.scope].map(|scope| scope.unwrap().epoch)
    };
    assert_eq!((ask().await, recorded()), (1, [1, 1]));

    f.runner
        .subscribe(&at(2), &json!({"from": "live"}))
        .await
        .unwrap();
    assert_eq!((ask().await, recorded()), (2, [2, 2]), "a subscription");

    f.call(&at(3), "session.head", json!({})).await.unwrap();
    assert_eq!((ask().await, recorded()), (3, [3, 3]), "a read");

    // An earlier epoch has ended, and another module's scope says nothing of this one.
    f.call(&at(2), "session.head", json!({})).await.unwrap();
    let mut other = at(4);
    other.stamp.as_mut().unwrap().scope_ref = "another-scope".into();
    f.call(&other, "session.head", json!({})).await.unwrap();
    assert_eq!((ask().await, recorded()), (3, [3, 3]));
}
