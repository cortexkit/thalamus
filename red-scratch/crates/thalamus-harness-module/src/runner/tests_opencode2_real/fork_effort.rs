use super::*;
use crate::runner::fork::effort::RecordedModel;

/// The module's hand-off and the plugin's marker, on real OpenCode: the question's request
/// carries the head's request as its prefix and one inline effort change before the question,
/// and keeps the head's top-level effort, so the head's cached prefix still matches.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN and python3"]
async fn real_opencode2_fork_effort_handoff_lowers_the_question_variant() {
    let rig = Rig::start_claude("real-opencode2-fork-effort").await;
    let binding = rig.binding("fork-effort");
    let forks = rig
        .runner
        .hosts
        .get(crate::runner::host::OPENCODE2)
        .unwrap()
        .fork_host()
        .unwrap()
        .forks();
    forks.set_effort_models(vec![RecordedModel {
        host: crate::runner::host::OPENCODE2,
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
    let lowered_body = rig
        .runner
        .dispatch(&binding, call.as_bytes())
        .await
        .unwrap();
    let reply: Value = serde_json::from_str(&lowered_body).unwrap();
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
    let sent = super::claude_requests(&rig);
    let last_user = |body: &Value, text: &str| {
        body["messages"].as_array().is_some_and(|messages| {
            messages
                .iter()
                .rev()
                .find(|message| message["role"] == "user")
                .is_some_and(|message| message.to_string().contains(text))
        })
    };
    let head = sent
        .iter()
        .rfind(|body| last_user(body, "HEAD_EFFORT"))
        .expect("the head's request");
    let lowered = sent
        .iter()
        .find(|body| last_user(body, "FORK_EFFORT_QUESTION"))
        .expect("the fork question's request");
    let head_messages = head["messages"].as_array().unwrap();
    let fork_messages = lowered["messages"].as_array().unwrap();
    assert_eq!(
        &fork_messages[..head_messages.len()],
        &head_messages[..],
        "the fork's request starts with the head's"
    );
    assert_eq!(
        fork_messages[fork_messages.len() - 2],
        json!({"role":"system","content":[],"output_config":{"effort":"low"}}),
        "one inline effort change right before the question"
    );
    assert_eq!(
        lowered["output_config"]["effort"], head["output_config"]["effort"],
        "the top-level effort stays the head's"
    );
    assert_eq!(lowered["thinking"], head["thinking"]);
    let replay: Value = serde_json::from_str(
        &rig.runner
            .dispatch(&binding, call.as_bytes())
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(replay, reply);
    assert!(forks.take_effort_handoffs().is_empty());
    let unchanged_call = json!({"method":"session.fork_ask",
        "params":{"fork_id":fork_id, "ask_id":"unchanged", "question":"NEXT_QUESTION"}})
    .to_string();
    let unchanged_body = rig
        .runner
        .dispatch(&binding, unchanged_call.as_bytes())
        .await
        .unwrap();
    let unchanged: Value = serde_json::from_str(&unchanged_body).unwrap();
    assert!(unchanged.get("effort_applied").is_none(), "{unchanged}");
    assert_eq!(
        unchanged["usage"]["by_model"][0]["variant"], "high",
        "a hint belongs only to its own ask: {unchanged}"
    );
    let sent = super::claude_requests(&rig);
    let next = sent
        .iter()
        .find(|body| last_user(body, "NEXT_QUESTION"))
        .expect("the unlowered question's request");
    assert!(
        !next["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message.get("output_config").is_some()),
        "an unlowered question carries no effort change, not even the earlier one: {next}"
    );
    assert_eq!(
        next["output_config"]["effort"],
        head["output_config"]["effort"]
    );
    assert!(forks.take_effort_handoffs().is_empty());
    // Reader samples: the describe a fork caller reads, and both answers, as dispatch
    // returned them. Written only when a folder is named.
    if let Ok(folder) = std::env::var("THALAMUS_FORK_EFFORT_SAMPLES") {
        let describe = rig
            .runner
            .dispatch(&binding, br#"{"method":"role.describe","params":{}}"#)
            .await
            .unwrap();
        let folder = std::path::Path::new(&folder);
        std::fs::create_dir_all(folder).unwrap();
        for (name, body) in [
            ("role-describe.json", describe.as_str()),
            ("fork-ask-lowered-request.json", call.as_str()),
            ("fork-ask-lowered-answer.json", lowered_body.as_str()),
            ("fork-ask-unlowered-request.json", unchanged_call.as_str()),
            ("fork-ask-unlowered-answer.json", unchanged_body.as_str()),
        ] {
            std::fs::write(folder.join(name), body).unwrap();
        }
    }
    rig.running.shutdown().await;
}
