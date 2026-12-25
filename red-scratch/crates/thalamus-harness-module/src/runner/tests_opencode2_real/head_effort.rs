use super::*;

/// What OpenCode 2.3.2 sends when a head's effort changes on a model that takes effort per
/// message (Claude Opus 5.5 with adaptive thinking), through the plugin's render. The
/// effort rule (llm-runner §9.3.6) counts on the request carrying the change as Anthropic's
/// per-message form: one inline `role: system` message with `output_config.effort` before
/// the turn's prompt, with the request-level effort and thinking unchanged, so the cached
/// prefix of the previous request still matches.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.3.2 (THALAMUS_OPENCODE2_BIN) and python3"]
async fn real_opencode2_head_effort_change_keeps_the_previous_request_as_prefix() {
    let rig = Rig::start_claude("real-opencode2-head-effort").await;
    let binding = rig.binding("head-effort");
    let model =
        |variant: &str| json!({"provider":"claude", "model":"claude-opus-5-5", "variant": variant});
    let turns = [
        ("EFFORT_ONE", "high"),
        ("EFFORT_TWO", "high"),
        ("EFFORT_THREE", "low"),
    ];
    for (index, (prompt, variant)) in turns.iter().enumerate() {
        let mut send = json!({"prompt": prompt, "send_id": format!("effort-{index}"), "model": model(variant)});
        if index == 0 {
            send["plan"] = plan(&["aft"]);
        }
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{prompt}: {status}");
    }
    let sent = claude_requests(&rig);
    let carrying = |text: &str| -> Value {
        sent.iter()
            .rfind(|body| body["messages"].to_string().contains(text))
            .unwrap_or_else(|| panic!("no request carried {text}"))
            .clone()
    };
    let before = carrying("EFFORT_TWO");
    let after = carrying("EFFORT_THREE");
    eprintln!(
        "request before the change: top-level {} thinking {}\nrequest after it: top-level {} thinking {}\nlast messages after: {}",
        before["output_config"], before["thinking"], after["output_config"], after["thinking"],
        serde_json::to_string_pretty(&after["messages"].as_array().unwrap().iter().rev().take(3).collect::<Vec<_>>()).unwrap()
    );
    let before_messages = before["messages"].as_array().unwrap();
    let after_messages = after["messages"].as_array().unwrap();
    // The previous turn's request is the prefix, up to the reply it was answered with.
    let shared = before_messages.len() - 1;
    if let Some(at) = (0..shared).find(|&at| after_messages[at] != before_messages[at]) {
        panic!(
            "the effort change rewrote message {at}:\n after: {}\nbefore: {}",
            after_messages[at], before_messages[at]
        );
    }
    let inline = json!({"role":"system","content":[],"output_config":{"effort":"low"}});
    let prompt_at = after_messages
        .iter()
        .rposition(|message| message.to_string().contains("EFFORT_THREE"))
        .unwrap();
    assert_eq!(
        after_messages[prompt_at - 1],
        inline,
        "the change goes as one inline effort message right before the turn's prompt"
    );
    assert_eq!(
        after["output_config"]["effort"], before["output_config"]["effort"],
        "the request-level effort stays the session's"
    );
    assert_eq!(
        after["thinking"], before["thinking"],
        "the thinking mode is unchanged"
    );
    rig.running.shutdown().await;
}

/// The same after a view's cut, where OpenCode loads only the rows after its compaction
/// marker and the plugin rebuilds the rows kept below it: the turn that changes the effort
/// still keeps the previous turn's request as its prefix, carries the inline effort
/// message, and keeps the request-level effort and thinking.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.3.2 (THALAMUS_OPENCODE2_BIN) and python3"]
async fn real_opencode2_head_effort_change_below_a_marker_keeps_the_previous_request_as_prefix() {
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let mc = Arc::new(super::super::test_providers::Mc::default());
    let rig = Rig::start_full(
        "real-opencode2-head-effort-marker",
        Some(mc),
        Default::default(),
        true,
        None,
    )
    .await;
    let binding = rig.binding("ses_headeffortmarker");
    let model =
        |variant: &str| json!({"provider":"claude", "model":"claude-opus-5-5", "variant": variant});
    let mut managed = plan(&["aft"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let turn = |prompt: &'static str, index: usize, variant: &'static str, first: bool| {
        let mut send = json!({"prompt": prompt, "send_id": format!("marker-effort-{index}"), "model": model(variant)});
        if first {
            send["plan"] = managed.clone();
        }
        send
    };
    for (index, prompt) in ["MARKER_ONE", "MARKER_TWO"].iter().enumerate() {
        let status = rig
            .turn(&binding, turn(prompt, index, "high", index == 0))
            .await;
        assert_eq!(status["state"], "completed", "{prompt}: {status}");
    }

    // The provider cuts the first turn, so the second turn is kept below the marker.
    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let provider_call = |method: &'static str, params: Value| {
        let runner = rig.runner.clone();
        let provider = provider.clone();
        async move {
            let body = json!({"method": method, "params": params}).to_string();
            let text = runner
                .dispatch(&provider, body.as_bytes())
                .await
                .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
            serde_json::from_str::<Value>(&text).unwrap()
        }
    };
    let page = provider_call(
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    )
    .await;
    let through = page["entries"]
        .as_array()
        .and_then(|entries| entries.iter().find(|entry| entry["ordinal"] == 2))
        .and_then(|entry| entry["mid"].as_str())
        .unwrap_or_else(|| panic!("no second entry: {page}"))
        .to_owned();
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec!["SUMMARY of the first turn.".into()],
                    ),
                },
            ),
            Edit::new(1, EditOp::Cut { through }),
        ],
    );
    let accepted = provider_call("session.apply_view", json!({"view": view})).await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");
    let status = rig
        .turn(&binding, turn("MARKER_THREE", 2, "high", false))
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let host = rig.runner.host_for(&session).unwrap().clone();
    let handle = session.host.clone().unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    while !host
        .transcript(&session.key, &handle.id)
        .await
        .unwrap()
        .iter()
        .any(|row| row["type"] == "compaction" && row["status"] == "completed")
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no compaction marker was written"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    drop(host);

    // Both turns below render the kept rows through the plugin's rebuild.
    for (index, (prompt, variant)) in [("MARKER_FOUR", "high"), ("MARKER_FIVE", "low")]
        .iter()
        .enumerate()
    {
        let status = rig
            .turn(&binding, turn(prompt, index + 3, variant, false))
            .await;
        assert_eq!(status["state"], "completed", "{prompt}: {status}");
    }
    let sent = claude_requests(&rig);
    let carrying = |text: &str| -> Value {
        sent.iter()
            .rfind(|body| body["messages"].to_string().contains(text))
            .unwrap_or_else(|| panic!("no request carried {text}"))
            .clone()
    };
    let before = carrying("MARKER_FOUR");
    let after = carrying("MARKER_FIVE");
    let before_messages = before["messages"].as_array().unwrap();
    let after_messages = after["messages"].as_array().unwrap();
    assert!(
        !before["messages"].to_string().contains("MARKER_ONE"),
        "the request after the marker still carried the cut turn"
    );
    let shared = before_messages.len() - 1;
    if let Some(at) = (0..shared).find(|&at| after_messages[at] != before_messages[at]) {
        panic!(
            "the effort change rewrote message {at}:\n after: {}\nbefore: {}",
            after_messages[at], before_messages[at]
        );
    }
    let prompt_at = after_messages
        .iter()
        .rposition(|message| message.to_string().contains("MARKER_FIVE"))
        .unwrap();
    assert_eq!(
        after_messages[prompt_at - 1],
        json!({"role":"system","content":[],"output_config":{"effort":"low"}}),
        "the change goes as one inline effort message right before the turn's prompt"
    );
    assert_eq!(
        after["output_config"]["effort"],
        before["output_config"]["effort"]
    );
    assert_eq!(after["thinking"], before["thinking"]);
    rig.running.shutdown().await;
}
