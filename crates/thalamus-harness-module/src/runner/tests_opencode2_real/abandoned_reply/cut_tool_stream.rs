use super::*;
use cortexkit_role_compaction::COMPACTION_OMITTED_PARTS_PROVIDES;
use std::time::Duration;
use tracing_subscriber::prelude::*;

fn tool<'a>(row: &'a Value, id: &str) -> Option<&'a Value> {
    row["content"]
        .as_array()?
        .iter()
        .find(|item| item["type"] == "tool" && item["id"] == id)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_omits_a_cut_tool_before_continuing_the_turn() {
    let reports = super::super::moved_script_marker::Reports::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(reports.clone()))
        .unwrap();
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    mc.provides
        .lock()
        .unwrap()
        .push(COMPACTION_OMITTED_PARTS_PROVIDES.into());
    // Anthropic's stream closes each tool input block separately, so the first
    // tool can run before the second block, and the response, have finished.
    let rig = Rig::start_full(
        "real-opencode2-cut-tool",
        Some(mc.clone()),
        Default::default(),
        true,
        None,
    )
    .await;
    // Recording step records makes the plugin render every request in full and compare
    // the part numbers it counted with the module's. Otherwise the plugin may send a request built
    // by appending to the session's previous one, and such a request is never compared.
    let records = rig.root.join("cut-tool-step-records");
    std::fs::create_dir_all(rig.root.join("opencode2-server/state")).unwrap();
    std::fs::write(
        rig.root
            .join("opencode2-server/state/thalamus-step-records.json"),
        json!({"until_ms": u64::MAX / 2, "dir": records}).to_string(),
    )
    .unwrap();
    let binding = rig.binding("ses_cut_tool_stream");
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider":"magic-context","preset":"head"});
    let run = started(
        &rig,
        &binding,
        json!({
            "prompt":"RESET_DURING_SECOND_TOOL Check the example.", "send_id":"cut-tool",
            "model":{"provider":"claude","model":"claude-opus-5-5"}, "plan":managed,
        }),
    )
    .await;
    let native = native_of(&rig, &binding);
    let mid = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Some(row) = rows(&rig, &native).into_iter().find(|row| {
                tool(row, "call_ran").is_some_and(|item| {
                    item["state"]["status"] == "completed" && !item["time"]["ran"].is_null()
                }) && tool(row, "call_unrun").is_some_and(|item| {
                    item["state"]["status"] == "streaming" && item["time"]["ran"].is_null()
                })
            }) {
                assert!(row["error"].is_null(), "{row}");
                break row["id"].as_str().unwrap().to_owned();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "the two tools never reached the cut shape: {:?}",
            rows(&rig, &native)
        )
    });

    let captured = rig.captures().len();
    // Hold the continuation before it can create another assistant row. The
    // first notice for the cut row must be correct while its run is active.
    model_control(&rig, "hold-next");
    model_control(&rig, "reset-tool-stream");
    let request = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(request) = rig.captures().get(captured) {
                break request.clone();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no continuation request: {:?}", rows(&rig, &native)));
    let messages = request["body"]["messages"].to_string();
    assert!(
        messages.contains("call_ran") && messages.contains("PROBE_RAN"),
        "{messages}"
    );
    assert!(!messages.contains("call_unrun"), "{messages}");

    let cut = rows(&rig, &native).pop().unwrap();
    assert_eq!(cut["id"], mid, "{cut}");
    assert_eq!(cut["error"]["type"], "provider.transport", "{cut}");
    let unrun = tool(&cut, "call_unrun").unwrap();
    assert_eq!(unrun["state"]["status"], "error", "{unrun}");
    assert!(unrun["time"]["ran"].is_null(), "{unrun}");
    assert!(!stored_run(&rig, &binding, &run).terminal());

    let notice = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(entry) = mc
                .calls_to("compaction.notice")
                .into_iter()
                .filter_map(|notice| notice["params"]["entries"].as_array().cloned())
                .flatten()
                .find(|entry| entry["mid"] == mid)
            {
                break entry;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "no notice carried the cut row: {:?}",
            mc.calls_to("compaction.notice")
        )
    });
    let part = notice["parts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["call_id"] == "call_unrun")
        .unwrap_or_else(|| panic!("first notice lacked the cut tool: {notice}"));

    model_control(&rig, "release");
    let status = settle(&rig.runner, &binding, &run, 30).await;
    assert_eq!(status["state"], "completed", "{status}");
    let finished = rows(&rig, &native);
    let index = finished.iter().position(|row| row["id"] == mid).unwrap();
    assert_eq!(finished[index]["error"], cut["error"], "{finished:?}");
    assert_eq!(finished[index]["content"], cut["content"], "{finished:?}");
    assert!(
        finished[index + 1..]
            .iter()
            .any(|row| row["type"] == "assistant"),
        "{finished:?}"
    );

    assert_eq!(part["omitted"], true, "first notice's cut tool: {part}");
    assert!(part["tag"].is_null(), "first notice's cut tool: {part}");
    // The plugin sends each render's report after its request has gone out.
    let compared = || {
        reports
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|fields| {
                fields.get("session") == Some(&native) && fields["message"] == "step numbers"
            })
            .count()
    };
    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        while compared() < 2 {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    {
        let comparisons = reports.0.lock().unwrap();
        let own: Vec<_> = comparisons
            .iter()
            .filter(|fields| fields.get("session") == Some(&native))
            .collect();
        // The first request, and the continuation that carries the cut row.
        assert!(
            own.iter()
                .filter(|fields| fields["message"] == "step numbers")
                .count()
                >= 2,
            "{comparisons:?}"
        );
        assert!(
            !own.iter()
                .any(|fields| fields["message"] == "step numbers differ"),
            "{comparisons:?}"
        );
    }
    rig.running.shutdown().await;
}
