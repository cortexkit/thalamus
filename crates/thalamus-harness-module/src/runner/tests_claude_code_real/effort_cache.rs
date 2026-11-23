use super::*;

/// What Claude Code 2.1.330 sends, through the gateway, when a session's effort changes
/// on a model that takes effort per message. Records for every request: the request-level
/// effort, the thinking mode, and where each `role: system` control message stands with
/// the effort it names. The effort rule (llm-runner §9.3.6) needs a run at a new effort to
/// keep the previous run's request as its prefix: earlier control messages kept in place,
/// and the request-level effort and thinking unchanged. A first test, recording what
/// Claude Code does before the gateway changes anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.330 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_records_its_requests_across_effort_changes() {
    let rig = Rig::start("real-claude-code-effort-cache").await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-effort-cache");
    let at = |variant: Option<&str>| {
        let mut selected = json!({"provider": "anthropic", "model": "claude-haiku-5-5"});
        if let Some(variant) = variant {
            selected["variant"] = json!(variant);
        }
        selected
    };
    let runs = [
        ("RUN_ONE", None),
        ("RUN_TWO", Some("high")),
        ("RUN_THREE", Some("high")),
        ("RUN_FOUR", Some("low")),
    ];
    for (index, (prompt, variant)) in runs.iter().enumerate() {
        let mut send = json!({"prompt": format!("[[script:cc-echo]] {prompt}"),
            "send_id": format!("effort-{index}"), "model": at(*variant)});
        if index == 0 {
            send["plan"] = plan();
        }
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{prompt}: {status}");
    }
    let requests = rig.requests();
    let record: Vec<Value> = requests
        .iter()
        .map(|request| {
            let messages = request["messages"].as_array().unwrap();
            json!({
                "messages": messages.len(),
                "effort": request["output_config"]["effort"],
                "thinking": request["thinking"],
                "control": messages.iter().enumerate()
                    .filter(|(_, message)| message["role"] == "system")
                    .map(|(index, message)| json!([index, message["output_config"]["effort"]]))
                    .collect::<Vec<_>>(),
            })
        })
        .collect();
    eprintln!(
        "EFFORT_RECORD {}",
        serde_json::to_string_pretty(&record).unwrap()
    );
    // Where each request first differs from the one before it, and what each held there.
    for pair in requests.windows(2) {
        let (before, after) = (
            pair[0]["messages"].as_array().unwrap(),
            pair[1]["messages"].as_array().unwrap(),
        );
        let shared = before.len().saturating_sub(1).min(after.len());
        match (0..shared).find(|&at| before[at] != after[at]) {
            Some(at) => eprintln!(
                "PREFIX_BREAK at {at}:\n before: {}\n after: {}",
                before[at], after[at]
            ),
            None => eprintln!("PREFIX_KEPT through {shared}"),
        }
    }
    assert_eq!(requests.len(), 8, "two steps per run: {record:?}");
}
