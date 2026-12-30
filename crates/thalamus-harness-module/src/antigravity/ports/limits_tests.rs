use super::*;
use crate::antigravity::gateway::RunBinding;
use crate::runner::{stand_in, tests::send, HOST_TOOLS};

fn session(reference: &str, run: &str) -> Session {
    Session {
        session_ref: reference.into(),
        run: RunBinding {
            run_id: run.into(),
            turn_id: String::new(),
            model: "claude-opus-5".into(),
            route_id: "route".into(),
            input_token_limit: 0,
            output_token_limit: 0,
            spend_admission_id: None,
        },
    }
}

/// A chat with a run that has no account yet, and the gateway's port to it.
async fn chat() -> (stand_in::Fixture, HistoryPort, Session) {
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    let reference = owner.session_ref().unwrap();
    f.call(&owner, "session.send", send("first", "first"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    let run = f.runner.admitted_run(&reference).unwrap().unwrap().run_id;
    let port = HistoryPort {
        runner: Arc::downgrade(&f.runner),
        host: Weak::new(),
        rendered: Default::default(),
    };
    (f, port, session(&reference, &run))
}

#[tokio::test]
async fn a_reply_is_held_to_the_lower_of_the_sends_limit_and_routings() {
    for (asked, routed, held) in [
        (None, None, None),
        (Some(300), None, Some(300)),
        (None, Some(4_000), Some(4_000)),
        (Some(300), Some(4_000), Some(300)),
        (Some(9_000), Some(4_000), Some(4_000)),
    ] {
        let (f, port, session) = chat().await;
        let reference = &session.session_ref;
        if asked.is_some() {
            f.runner.freeze_run_limits(reference, asked, None);
        }
        let routes = crate::routing::tests::Fake::new();
        let mut answer = json!({"account": {"account_id": "a", "credential_id": "c"}});
        if let Some(limit) = routed {
            answer["limits"] =
                json!({"output_tokens": limit, "source": {"output_tokens": {"from": "catalog"}}});
        }
        *routes.answer.lock().unwrap() = Ok(answer);
        f.runner
            .set_routing(crate::routing::Relay::new(routes.clone()));
        let admitted = f
            .runner
            .admit_gateway_request(
                reference,
                "anthropic",
                "claude-opus-5",
                None,
                None,
                Some("request"),
                true,
                std::future::pending::<()>(),
            )
            .await;
        assert!(matches!(admitted, crate::routing::Admission::Chosen(_)));
        assert_eq!(
            port.output_limit(&session).await,
            Ok(held),
            "asked {asked:?}, routed {routed:?}"
        );
    }
}

/// The run's later steps go out on the account that its first request asked for, so each of them
/// is checked against that answer's hold. A title beside the run has a hold of its own.
#[tokio::test]
async fn a_run_keeps_the_spending_hold_of_the_account_it_asked_for() {
    for new_rules in [false, true] {
        for for_run in [true, false] {
            let (f, _port, session) = chat().await;
            f.runner.set_spend_check_waits(new_rules);
            f.runner.set_spending_unsettled(new_rules);
            let routes = crate::routing::tests::Fake::new();
            *routes.answer.lock().unwrap() = Ok(json!({
                "account": {"account_id": "a", "credential_id": "c", "method": "oauth"},
                "budget_hold": {"hold_id": "h", "expires_at_ms": u64::MAX, "owner": "striatum"},
            }));
            f.runner
                .set_routing(crate::routing::Relay::new(routes.clone()));
            let admitted = f
                .runner
                .admit_gateway_request(
                    &session.session_ref,
                    "anthropic",
                    "claude-opus-5",
                    None,
                    None,
                    Some("request"),
                    for_run,
                    std::future::pending::<()>(),
                )
                .await;
            assert!(matches!(admitted, crate::routing::Admission::Chosen(_)));
            let run = f
                .runner
                .admitted_run(&session.session_ref)
                .unwrap()
                .unwrap();
            let kept = run.budget_hold.map(|hold| hold.hold_id);
            let expected = (for_run || !new_rules).then(|| "h".to_owned());
            assert_eq!(
                kept, expected,
                "new rules {new_rules}, for the run {for_run}"
            );
        }
    }
}

#[tokio::test]
async fn only_a_session_started_without_tools_names_the_tools_it_may_offer() {
    let (f, port, session) = chat().await;
    assert_eq!(port.only_tools(&session).await, Ok(None));
    let mut record = f.runner.session(&session.session_ref).unwrap().unwrap();
    record.launch.no_tools = true;
    record
        .frozen
        .make_mut()
        .insert(HOST_TOOLS.into(), json!([{"name": "echo"}]));
    f.runner
        .fork_store()
        .write(&session.session_ref, |tx| tx.put_session(&record, 1))
        .unwrap();
    assert_eq!(port.only_tools(&session).await, Ok(Some(Vec::new())));
}

/// The billing store refuses a write, because the disk is full, say. The row waits in the
/// runner's store and is written once the billing store takes it.
#[tokio::test]
async fn a_billing_row_that_cannot_be_stored_now_is_stored_later() {
    let (f, _port, session) = chat().await;
    let folder = tempfile::tempdir().unwrap();
    let (store, high_water) =
        crate::payer::store::open(&crate::payer::store::path(folder.path())).unwrap();
    let clock = Box::new(|| 1_000);
    let payer = crate::payer::Payer::with(store, high_water, None, clock, Default::default());
    let payer = Arc::new(payer);
    *f.runner.store.payer.write().unwrap() = Some(payer.clone());
    let refuse = |sql: &str| payer.store().with_conn_fenced(|db| db.execute_batch(sql));
    refuse(
        "CREATE TRIGGER full BEFORE INSERT ON payer_record BEGIN SELECT RAISE(ABORT,'full'); END",
    )
    .unwrap();
    let rows = || {
        let count = "SELECT count(*) FROM payer_record";
        let read = |db: &rusqlite::Connection| db.query_row(count, [], |row| row.get::<_, i64>(0));
        payer.store().with_read(read).unwrap()
    };

    let port = PayerPort {
        runner: Arc::downgrade(&f.runner),
        host: Weak::new(),
    };
    port.record(crate::payer::report::Row {
        attempt_id: "attempt".into(),
        harness: "antigravity".into(),
        session: session.session_ref.clone(),
        request_kind: "main".into(),
        step_ref: None,
        provider: "google".into(),
        model: session.run.model.clone(),
        charge_basis: None,
        paid_credits: false,
        auth_selection: "c".into(),
        sign_in: None,
        account_ref: Some("a".into()),
        admission_id: None,
        run_id: Some(session.run.run_id.clone()),
        turn_id: None,
        outcome: Some("completed".into()),
        provider_request_id: None,
        provider_response_id: None,
        usage_json: Some("{}".into()),
    });
    assert!(f.runner.store.payer_drain(&payer).is_err());
    assert_eq!(rows(), 0);
    refuse("DROP TRIGGER full").unwrap();
    assert_eq!(f.runner.store.payer_drain(&payer).unwrap(), 1);
    assert_eq!(rows(), 1);
}
