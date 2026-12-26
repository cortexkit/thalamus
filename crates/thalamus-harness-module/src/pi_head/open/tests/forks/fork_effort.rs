use super::*;
use crate::runner::fork::{effort::RecordedModel, AskRecord};
use cortexkit_role_llm_runner::fork_answer::ForkEffort;

fn list(f: &Fixture, provider: &'static str, model: &'static str) {
    f.endpoint
        .host
        .fork_flights()
        .set_effort_models(vec![RecordedModel {
            host: crate::pi_head::HARNESS,
            provider,
            model,
            requires_adaptive: true,
        }]);
}

fn params(fork_id: &str, ask_id: &str, effort: Option<&str>) -> Value {
    let mut params = json!({"fork_id": fork_id, "ask_id": ask_id, "question": "Question?"});
    if let Some(effort) = effort {
        params["effort"] = json!(effort);
    }
    params
}

#[tokio::test]
async fn fork_effort_pi_handoff_confirmation_replay_and_identity() {
    let f = fixture();
    let (reference, core) = head(&f, true).await;
    list(&f, "test", "pi-model");
    let runner = f.endpoint.runner.clone();
    let description = call_as(&runner, &core, ops::ROLE_DESCRIBE, json!({}))
        .await
        .unwrap();
    assert!(description["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("fork_effort")));
    let fork_id = prepare(&f, &core).await.unwrap();
    let request = params(&fork_id, "a", Some("low"));
    let pending = {
        let runner = runner.clone();
        let core = core.clone();
        let request = request.clone();
        tokio::spawn(async move { call_as(&runner, &core, ops::SESSION_FORK_ASK, request).await })
    };
    until_commands(&f, 1).await;
    let take = take(&f, &fork_id, 1).await;
    assert_eq!(take["effort"], "low");
    assert_eq!(take["requires_adaptive"], true);
    head_request(&f.endpoint, HEAD, shim_v4::PI_FORK_ANSWER,
        json!({"fork_id": fork_id, "attempt": 1, "run_id": take["run_id"], "message": message("stop", json!([{"type":"text", "text":"Answer."}])), "effort_applied": "low"})).await.unwrap();
    let reply = pending.await.unwrap().unwrap();
    assert_eq!(reply["effort_applied"], "low");
    let stored: AskRecord = store(&f)
        .read(&reference, |tx| tx.fork_ask(&fork_id, "a"))
        .unwrap()
        .unwrap();
    assert_eq!(stored.effort, Some(ForkEffort::Low));
    call_as(
        &runner,
        &core,
        ops::SESSION_FORK_END,
        json!({"fork_id":fork_id}),
    )
    .await
    .unwrap();
    assert_eq!(
        call_as(&runner, &core, ops::SESSION_FORK_ASK, request)
            .await
            .unwrap(),
        reply
    );
    for effort in [None, Some("medium"), Some("high")] {
        let refused = call_as(
            &runner,
            &core,
            ops::SESSION_FORK_ASK,
            params(&fork_id, "a", effort),
        )
        .await
        .unwrap_err();
        assert_eq!(refused.code, errors::ASK_ID_REUSE);
    }
    assert_eq!(fork_commands(&f).len(), 1, "retries make no host call");
}

#[tokio::test]
async fn fork_effort_pi_unlisted_model_and_unconfirmed_effort_are_omitted() {
    let f = fixture();
    let (_, core) = head(&f, true).await;
    list(&f, "test", "another-model");
    let fork_id = prepare(&f, &core).await.unwrap();
    for (index, applied) in [Some("low"), None].into_iter().enumerate() {
        let runner = f.endpoint.runner.clone();
        let core = core.clone();
        let request = params(&fork_id, &format!("a{index}"), Some("low"));
        let pending =
            tokio::spawn(
                async move { call_as(&runner, &core, ops::SESSION_FORK_ASK, request).await },
            );
        until_commands(&f, index + 1).await;
        let take = take(&f, &fork_id, 1).await;
        assert!(take.get("effort").is_none());
        let mut body = json!({"fork_id":fork_id, "attempt":1, "run_id":take["run_id"], "message":message("stop", json!([]))});
        if let Some(applied) = applied {
            body["effort_applied"] = json!(applied);
        }
        head_request(&f.endpoint, HEAD, shim_v4::PI_FORK_ANSWER, body)
            .await
            .unwrap();
        assert!(pending
            .await
            .unwrap()
            .unwrap()
            .get("effort_applied")
            .is_none());
    }
}

#[tokio::test]
async fn fork_effort_rollback_reader_opens_store_and_serves_additive_ask_json() {
    // These are the record and answer fields read by the pre-effort build. Serde ignored
    // unknown members then, so the unchanged namespace can serve new answers on rollback.
    #[derive(serde::Deserialize)]
    struct OldReply {
        answer: String,
        finish: String,
        usage: Value,
    }
    #[derive(serde::Deserialize)]
    struct OldAsk {
        question: String,
        attempts: u64,
        answer: Option<OldReply>,
        run_id: Option<String>,
        flight: Option<Value>,
    }
    let f = fixture();
    let (reference, core) = head(&f, true).await;
    let fork_id = prepare(&f, &core).await.unwrap();
    let mut reply = cortexkit_role_llm_runner::fork_answer::ForkAskReply::new(
        "Stored.",
        cortexkit_role_llm_runner::fork_answer::ForkFinish::EndTurn,
        Default::default(),
    );
    reply.effort_applied = Some(ForkEffort::Low);
    let ask = AskRecord {
        question: "Question?".into(),
        effort: Some(ForkEffort::Low),
        policy: Default::default(),
        attempts: 1,
        answer: Some(reply),
        written: None,
        run_id: Some("fork-run".into()),
        flight: None,
    };
    store(&f)
        .write(&reference, |tx| tx.put_fork_ask(&fork_id, "a", &ask))
        .unwrap();
    let reopened = store(&f);
    let old: OldAsk = reopened
        .read(&reference, |tx| tx.fork_ask(&fork_id, "a"))
        .unwrap()
        .unwrap();
    assert_eq!(old.question, "Question?");
    assert_eq!(old.attempts, 1);
    assert_eq!(old.run_id.as_deref(), Some("fork-run"));
    assert!(old.flight.is_none());
    let old = old.answer.unwrap();
    assert_eq!(old.answer, "Stored.");
    assert_eq!(old.finish, "end_turn");
    assert_eq!(old.usage["steps"], 0);
    let legacy = json!({"question":"old", "attempts":1, "answer":{"answer":"old", "finish":"end_turn", "usage":{"steps":0,"unreported_steps":0,"by_model":[]}}});
    let read: AskRecord = serde_json::from_value(legacy.clone()).unwrap();
    assert_eq!(read.effort, None);
    assert_eq!(serde_json::to_value(read).unwrap(), legacy);
}

/// The extension still owns marker insertion. Its real command must take the module's
/// gated hint; until it confirms a change, the module must omit effort_applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_fork_effort_hint_reaches_the_extension() {
    let f = fixture();
    let (mut pi, core) = real_head(&f).await;
    list(&f, "probe", "probe-think");
    core_turn(&f.endpoint.runner, &core, &mut pi, "head", "PLAIN_TURN").await;
    let fork_id = prepare(&f, &core).await.unwrap();
    let mut request = params(&fork_id, "effort", Some("low"));
    request["question"] = json!("FORK_EFFORT_QUESTION");
    let reply = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        call_as(&f.endpoint.runner, &core, ops::SESSION_FORK_ASK, request),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(reply["finish"], "end_turn", "{reply}");
    let handoffs = f.endpoint.host.fork_flights().take_effort_handoffs();
    assert_eq!(handoffs.len(), 1, "{handoffs:?}");
    assert_eq!(handoffs[0]["effort"], "low");
    assert_eq!(handoffs[0]["requires_adaptive"], true);
    assert!(
        reply.get("effort_applied").is_none(),
        "the current extension has not confirmed a change: {reply}"
    );
    assert!(request_ending_with(pi.port, "FORK_EFFORT_QUESTION").is_some());
}
