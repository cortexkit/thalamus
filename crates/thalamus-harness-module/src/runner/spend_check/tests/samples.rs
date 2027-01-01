use super::*;
use crate::routing::VERDICT_WAIT;
use crate::runner::spend_check::verdict_id;
use crate::runner::stand_in;
use serde_json::json;
use serde_json::Value;

#[tokio::test(start_paused = true)]
async fn spend_pause_reader_samples_match_all_four_projections() {
    crate::runner::causes::without_causes_for_test(read_legacy_spend_pause()).await;
}

async fn read_legacy_spend_pause() {
    macro_rules! sample {
        ($file:literal) => {
            serde_json::from_str::<Value>(include_str!(concat!(
                "../../../../../thalamus-harness-module/test-vectors/spend-pause-readers-v2/",
                $file
            )))
            .unwrap()
        };
    }
    let rig = Rig::start(stand_in::owner(), false, true).await;
    let runner = &rig.f.runner;
    let mut live = runner.subscribe(&rig.owner, &json!({})).await.unwrap();
    rig.pause().await;
    let params = json!({"run_id": rig.run});
    let status = rig
        .f
        .call(&rig.owner, "run.status", params.clone())
        .await
        .unwrap();
    let mut result = rig.f.call(&rig.owner, "run.result", params).await.unwrap();
    let mut head = rig
        .f
        .call(&rig.owner, "session.head", json!({}))
        .await
        .unwrap();
    let [mut event]: [Value; 1] = runner
        .poll(&mut live)
        .unwrap()
        .into_iter()
        .filter_map(|frame| {
            (frame["event"]["type"] == "run_paused").then(|| frame["event"].clone())
        })
        .collect::<Vec<_>>()
        .try_into()
        .expect("one pause is streamed");
    for id in [
        &mut result["run_id"],
        &mut event["run_id"],
        &mut head["last_run_state"]["run_id"],
    ] {
        assert_eq!(*id, rig.run);
        *id = json!("run_000000000000000000000001");
    }
    assert_eq!(head["usage"]["since"], rig.run);
    head["usage"]["since"] = head["last_run_state"]["run_id"].clone();
    assert!(head["incarnation"].as_str().is_some());
    assert!(head["head"]["session"].as_str().is_some());
    head["incarnation"] = json!("inc_00000000000000000000000000000001");
    head["head"]["session"] = json!("0000000000000001");
    assert_eq!(status, sample!("run-status.json"));
    assert_eq!(result, sample!("run-result.json"));
    assert_eq!(event, sample!("run-paused.json"));
    // Speed declaration was switched on after v1 was published. Assert the new member
    // separately so the rest of the head still matches the published sample.
    assert_eq!(
        head.as_object_mut().unwrap().remove("service_tier"),
        Some(json!("standard"))
    );
    assert_eq!(head, sample!("session-head.json"));
}

#[test]
fn budget_check_verdict_uuid_has_length_prefixed_parts_and_ordinal() {
    assert_eq!(
        verdict_id("example-admission", "run_example", 2, "key-a"),
        "13c2725f-49cd-8eed-a254-88c33422a975"
    );
    assert_ne!(
        verdict_id("ab", "c", 2, "key-a"),
        verdict_id("a", "bc", 2, "key-a")
    );
}

#[tokio::test(start_paused = true)]
async fn budget_check_samples_record_body_and_carrier_for_head_worker_and_scopeless_runs() {
    let vectors: Value = serde_json::from_str(include_str!(
        "../../../../../thalamus-harness-module/test-vectors/thalamus-budget-bodies-v1/requests.json"
    ))
    .unwrap();
    for (name, agent, worker, scoped) in [
        ("head", Some("head-agent"), None, true),
        ("worker", None, Some("worker-agent"), true),
        ("scopeless", None, None, false),
    ] {
        let mut binding = stand_in::owner();
        let stamp = binding.stamp.as_mut().unwrap();
        if agent.is_some() {
            stamp.kind = subc_protocol::scope::ScopeKind::Head;
        }
        stamp.attributes.agent_id = agent.map(str::to_owned);
        stamp.attributes.on_behalf_of_agent = worker.map(str::to_owned);
        let rig = Rig::start(binding, false, true).await;
        if !scoped {
            rig.rewrite(|run| run.scope = None);
        }
        rig.first_step().await;
        assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
        let run = rig.stored();
        assert_eq!(run.scope.is_some(), scoped);
        let wire = rig.calls("budget.verdict");
        let [body] = wire.as_slice() else {
            panic!("expected one verdict: {wire:?}")
        };
        let request_id = verdict_id(
            &run.budget_hold.as_ref().unwrap().admission_id,
            &run.run_id,
            2,
            "key-a",
        );
        assert_eq!(body["request_id"], request_id);
        let mut recorded = body.clone();
        recorded["request_id"] = vectors[name]["verdict"]["request_id"].clone();
        assert_eq!(recorded, vectors[name]["verdict"]);

        let relay = rig.f.runner.store.routing.read().unwrap().clone().unwrap();
        assert!(
            relay
                .release_budget_hold(
                    run.scope.as_ref(),
                    "astrocyte",
                    "hold-a",
                    None,
                    false,
                    VERDICT_WAIT
                )
                .await
        );
        assert_eq!(
            rig.calls("budget.release"),
            [vectors[name]["release"].clone()]
        );
        let seen = rig.fake.scoped_calls.lock().unwrap();
        for method in ["budget.verdict", "budget.release"] {
            let carriers = seen
                .iter()
                .filter(|(_, op, _)| op == method)
                .map(|(scope, _, _)| scope)
                .collect::<Vec<_>>();
            assert_eq!(carriers, run.scope.iter().collect::<Vec<_>>());
        }
    }
}

/// `test-vectors/thalamus-budget-bodies-v3`, as Astrocyte reads it.
#[tokio::test(start_paused = true)]
async fn budget_check_samples_of_an_owner_whose_approvals_cover_a_turn() {
    let approves_runs = |rig: &Rig| {
        let mut lists = rig.fake.budget_lists.lock().unwrap();
        lists.insert(cortexkit_role_budget::BUDGET_RUN_APPROVAL_CAPABILITY.into());
    };
    let rig = Rig::start(stand_in::owner(), false, true).await;
    approves_runs(&rig);
    rig.pause().await;
    let step = rig.calls("budget.verdict").pop().unwrap();
    assert_eq!(step["run_id"], json!(rig.run));
    rig.f
        .call(&rig.owner, "run.cancel", json!({"run_id": rig.run}))
        .await
        .unwrap();
    let owed = rig.f.runner.store.next_budget_release().unwrap().unwrap();
    let relay = rig.f.runner.store.routing.read().unwrap().clone().unwrap();
    let ended = owed.ended_run_id.as_deref();
    assert_eq!(ended, Some(rig.run.as_str()));
    assert!(
        relay
            .release_budget_hold(
                rig.stored().scope.as_ref(),
                &owed.owner,
                &owed.hold_id,
                ended,
                owed.nothing_sent,
                VERDICT_WAIT
            )
            .await
    );
    let release = rig.calls("budget.release").pop().unwrap();

    let chat = super::claude_gate::claude_rig(true).await;
    approves_runs(&chat);
    *chat.fake.verdict_reply.lock().unwrap() = Ok(json!({"decision":"allow"}));
    super::warming::ask(&chat, "apikey", Some(40_000)).await;
    let warm = chat.calls("budget.verdict").pop().unwrap();

    let turn = json!("run_000000000000000000000001");
    let mut bodies = json!({"step": step, "release-of-an-ended-turn": release, "warm": warm});
    bodies["step"]["run_id"] = turn.clone();
    bodies["step"]["request_id"] = json!("00000000-0000-4000-8000-000000000001");
    bodies["release-of-an-ended-turn"]["ended_run_id"] = turn;
    bodies["warm"]["request_id"] = json!("warm-00000000-0000-4000-8000-000000000002");
    let recorded = serde_json::to_string_pretty(&bodies).unwrap() + "\n";
    let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors/thalamus-budget-bodies-v3/requests.json");
    if std::env::var_os("THALAMUS_BUDGET_BODIES_WRITE").is_some() {
        std::fs::write(file, recorded).unwrap();
        return;
    }
    assert_eq!(recorded, std::fs::read_to_string(file).unwrap());
}
