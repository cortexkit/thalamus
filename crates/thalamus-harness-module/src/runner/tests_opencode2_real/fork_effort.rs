use super::*;
use crate::runner::fork::effort::RecordedModel;

/// The marker renderer is owned by the plugin. This checks its module-side input and
/// the matching question variant on real OpenCode, not provider-side marker bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.3.0 (THALAMUS_OPENCODE2_BIN) and python3"]
async fn real_opencode2_fork_effort_handoff_lowers_the_question_variant() {
    let rig = Rig::start_claude("real-opencode2-fork-effort").await;
    let binding = rig.binding("fork-effort");
    let forks = rig
        .runner
        .hosts
        .get(crate::opencode2::HARNESS)
        .unwrap()
        .fork_host()
        .unwrap()
        .forks();
    forks.set_effort_models(vec![RecordedModel {
        host: crate::opencode2::HARNESS,
        provider: "claude",
        model: "claude-opus-5-5",
        requires_adaptive: true,
    }]);
    let mut head_plan = plan(&["aft", "prefrontal-core"]);
    head_plan["fork_callers"] = json!(["prefrontal-core"]);
    let status = rig
        .turn(
            &binding,
            json!({"prompt":"HEAD_EFFORT", "send_id":"head", "plan":head_plan,
        "model":{"provider":"claude", "model":"claude-opus-5-5", "variant":"high"}}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let prepared = rig.call(&binding, "session.fork_prepare", json!({})).await;
    let fork_id = prepared["fork_id"].as_str().unwrap();
    let native = native_of(&rig, &binding);
    let reference = binding.session_ref().unwrap();
    let record = rig
        .runner
        .store
        .read(&reference, |tx| {
            tx.fork::<super::super::fork::ForkRecord>(fork_id)
        })
        .unwrap()
        .unwrap();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let mid = rig
        .runner
        .store
        .read(&reference, |tx| {
            tx.fork_request_mid(&session.lineage, &record.at)
        })
        .unwrap()
        .expect("the indexed head assistant message");
    let request = server_api(
        &rig,
        "GET",
        &format!("/api/session/{native}/message/{mid}"),
        None,
    );
    assert_eq!(request["data"]["model"]["variant"], "high", "{request}");
    let models = server_api(
        &rig,
        "GET",
        &format!(
            "/api/model?location%5Bdirectory%5D={}",
            session.launch.project_root
        ),
        None,
    );
    let offered = models["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|model| model["providerID"] == "claude" && model["id"] == "claude-opus-5-5")
        .expect("the head model is listed");
    assert!(
        offered["variants"]
            .as_array()
            .is_some_and(|variants| variants.iter().any(|variant| variant["id"] == "low")),
        "{offered}"
    );
    server_api(
        &rig,
        "POST",
        &format!("/api/session/{native}/model"),
        Some(&json!({"model":{"providerID":"claude", "id":"claude-opus-5-5", "variant":"low"}})),
    );
    let params = json!({"fork_id":fork_id, "ask_id":"question", "question":"FORK_EFFORT_QUESTION", "effort":"low"});
    let call = json!({"method":"session.fork_ask", "params":params}).to_string();
    let reply: Value = serde_json::from_str(
        &rig.runner
            .dispatch(&binding, call.as_bytes())
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(reply["finish"], "end_turn", "{reply}");
    assert_eq!(reply["effort_applied"], "low", "{reply}");
    let handoffs = forks.take_effort_handoffs();
    assert_eq!(handoffs.len(), 1, "{handoffs:?}");
    assert_eq!(
        handoffs[0]["effort"],
        json!({"effort":"low", "previous":"high"})
    );
    let fork = rig
        .runner
        .store
        .read(&reference, |tx| {
            tx.fork::<super::super::fork::ForkRecord>(fork_id)
        })
        .unwrap()
        .unwrap();
    let messages = server_api(
        &rig,
        "GET",
        &format!("/api/session/{}/message?order=asc&limit=50", fork.child),
        None,
    );
    let prompt = messages["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["type"] == "user")
        .unwrap();
    assert_eq!(prompt["text"], "FORK_EFFORT_QUESTION");
    let request = messages["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["type"] == "assistant")
        .unwrap();
    assert_eq!(
        request["model"]["variant"], "low",
        "the question's request ran on the lowered variant: {request}"
    );
    let replay: Value = serde_json::from_str(
        &rig.runner
            .dispatch(&binding, call.as_bytes())
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(replay, reply);
    assert!(forks.take_effort_handoffs().is_empty());
    let unchanged = fork_ask(&rig, &binding, fork_id, "unchanged", "NEXT_QUESTION")
        .await
        .unwrap();
    assert!(unchanged.get("effort_applied").is_none(), "{unchanged}");
    assert_eq!(
        unchanged["usage"]["by_model"][0]["variant"], "high",
        "a hint belongs only to its own ask: {unchanged}"
    );
    assert!(forks.take_effort_handoffs().is_empty());
    rig.running.shutdown().await;
}
