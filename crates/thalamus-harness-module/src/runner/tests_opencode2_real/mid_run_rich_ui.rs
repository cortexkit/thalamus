use super::*;
use cortexkit_role_compaction::view::{Edit, EditOp, View};
use cortexkit_role_llm_runner::live::LiveEvent;

fn stamp(digit: char) -> Value {
    json!({"dialect": "1.0", "catalog_digest": digit.to_string().repeat(64)})
}

/// A view that drops the first prompt while a tool call is in progress invalidates
/// the cached history. The pending plan can then apply before the next request, so
/// the live frame announces the new stamp and display history preserves both stamps.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.6 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_announces_the_stamp_changed_during_a_run() {
    let mc = Arc::new(super::super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-mid-run-rich-ui", Some(mc.clone())).await;
    let binding = rig.binding("ses_syntheticrichui");
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    rig.provider
        .rich_ui
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), stamp('a'));
    let warmup = rig
        .turn(
            &binding,
            json!({"prompt": "Synthetic warmup.", "send_id": "warmup",
        "model": model(), "plan": managed}),
        )
        .await;
    assert_eq!(warmup["state"], "completed", "{warmup}");

    // The provider parks only scripted replies; its default reply returns immediately.
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "Synthetic tool result."}]}),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let mut live = rig.runner.subscribe(&binding, &json!({})).await.unwrap();
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN synthetic example.",
        "send_id": "sample"}),
        )
        .await;
    let run = &started["run_id"];
    assert!(run.is_string(), "{started}");
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        while !rig
            .provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(module, body)| module == "aft" && body["name"] == "bash")
        {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the scripted tool did not reach its gate");

    let before = rig.call(&binding, "session.head", json!({})).await;
    assert_eq!(before["last_run_state"]["run_id"], *run);
    assert_eq!(before["last_run_state"]["state"], "active", "{before}");
    assert_eq!(before["last_run_rich_ui"], stamp('a'));
    rig.provider
        .rich_ui
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), stamp('b'));
    let changed = rig
        .call(
            &binding,
            "session.refresh",
            json!({"plan": without_tool(managed, "edit"),
        "generation": 1, "policy": "on_history_rebuild"}),
        )
        .await;
    assert_eq!(changed["accepted_generation"], 1, "{changed}");
    assert_eq!(changed["run_in_progress"], true, "{changed}");

    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let page = rig
        .call(
            &provider,
            "session.entries",
            json!({"select": {"by": "after"}, "detail": "full"}),
        )
        .await;
    let first = page["entries"][0]["mid"]
        .as_str()
        .unwrap_or_else(|| panic!("{page}"));
    let view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Drop {
                mid: first.into(),
                part: None,
            },
        )],
    );
    let applied = rig
        .call(&provider, "session.apply_view", json!({"view": view}))
        .await;
    assert_eq!(applied["answer"], "accepted", "{applied}");
    gate.add_permits(1);

    let status = settle(&rig.runner, &binding, run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    let rides = mc.calls_to("compaction.ride");
    assert_eq!(
        baseline["baseline"]["applied_generation"], 1,
        "{baseline}; rides: {rides:?}"
    );
    let frames = rig.runner.poll(&mut live).unwrap();
    let stamp_frame = frames
        .iter()
        .find(|frame| frame["event"]["type"] == "rich_ui_changed")
        .unwrap_or_else(|| panic!("no stamp change: {frames:?}"));
    assert!(matches!(
        LiveEvent::decode_strict(&stamp_frame["event"]),
        Ok(LiveEvent::RichUiChanged(_))
    ));
    assert_eq!(stamp_frame["event"]["rich_ui"], stamp('b'));

    let display = rig
        .call(
            &binding,
            "session.history",
            json!({"form": "display", "limit": 100}),
        )
        .await;
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 100}),
        )
        .await;
    let writing_run = |entry: &Value| {
        read["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["mid"] == entry["mid"] && message["run"]["run_id"] == *run)
    };
    let replies: Vec<_> = display["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry["row"]["role"] == "assistant" && writing_run(entry))
        .collect();
    assert_eq!(replies.len(), 2, "{display}");
    assert_eq!(replies[0]["row"]["rich_ui"], stamp('a'));
    assert_eq!(replies[1]["row"]["rich_ui"], stamp('b'));
    let after = rig.call(&binding, "session.head", json!({})).await;
    assert_eq!(after["last_run_rich_ui"], stamp('b'));

    if std::env::var_os("THALAMUS_PRINT_RICH_UI_SAMPLE").is_some() {
        println!(
            "RICH_UI_SAMPLE {}",
            json!({"head_before": before, "head_after": after,
            "display_rows": replies, "live_frame": stamp_frame})
        );
    }
    rig.running.shutdown().await;
}
