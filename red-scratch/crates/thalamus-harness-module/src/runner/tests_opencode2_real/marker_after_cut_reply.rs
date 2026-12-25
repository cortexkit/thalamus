//! A compaction marker written after a reply a killed server left unfinished must not
//! refuse the session's steps.
use super::*;

fn rows(rig: &Rig, native: &str) -> Vec<Value> {
    server_api(
        rig,
        "GET",
        &format!("/api/session/{native}/message?order=asc&limit=200"),
        None,
    )["data"]
        .as_array()
        .unwrap()
        .clone()
}

/// The server dies while it streams a reply, and the new server never completes that
/// reply on its own: only the server that streamed it could. A compaction marker was due
/// and not yet written, so the runner asks for it again once the new server runs, and
/// OpenCode writes it after the cut-off reply. The next prompt's request starts from the
/// marker, so the plugin asks for the rows below it. The window the runner reads must
/// reach past the cut-off reply to the marker. If it stops at the reply, every such step
/// is refused (`thalamus_rows_unavailable`), no turn reaches the model, and so OpenCode
/// never gets to complete the reply either: the session stays stuck.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_marker_after_a_killed_servers_reply_answers_its_rows() {
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let recording = crate::opencode2::retry_observation::start().await;
    let mc = Arc::new(super::super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-marker-after-cut", Some(mc.clone())).await;
    let binding = rig.binding("ses_markeraftercut");
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    for (index, (prompt, send)) in [
        ("First turn.", json!({"model": model(), "plan": managed})),
        ("Second turn.", json!({})),
    ]
    .into_iter()
    .enumerate()
    {
        let mut send = send;
        send["prompt"] = json!(prompt);
        send["send_id"] = json!(format!("cut-{index}"));
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{prompt}: {status}");
    }

    // The provider cuts the first turn. The marker for that cut is asked for once the view
    // applies, at the slow turn's first step, and OpenCode can't write it while that turn
    // runs.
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
        .unwrap_or_else(|| panic!("{page}"))
        .iter()
        .find(|entry| entry["ordinal"] == 2)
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
                        vec!["SUMMARY_MARKER of the first turn.".into()],
                    ),
                },
            ),
            Edit::new(1, EditOp::Cut { through }),
        ],
    );
    let accepted = provider_call("session.apply_view", json!({"view": view})).await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");

    // The third turn streams slowly, and the server is killed mid-reply.
    let run = started(
        &rig,
        &binding,
        json!({"prompt": "SLOW_STREAM before the server dies.", "send_id": "cut-2"}),
    )
    .await;
    let native = native_of(&rig, &binding);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    let cut =
        loop {
            // Streaming text is published before OpenCode flushes its content into the row.
            if recording.rows(&native).iter().any(|row| {
                row["kind"] == "host_event" && row["event"]["type"] == "session.text.delta"
            }) {
                if let Some(reply) = rows(&rig, &native)
                    .into_iter()
                    .find(|row| row["type"] == "assistant" && !row["time"]["completed"].is_number())
                {
                    break reply["id"].as_str().unwrap().to_owned();
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the model never streamed a partial reply"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        };
    let pid = rig.running.server_pid().await.unwrap();
    assert!(std::process::Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()
        .unwrap()
        .success());
    new_server(&rig, pid).await;
    // No tool call was in flight, so the run keeps its run id and the new server takes
    // the cut step again (ARCHITECTURE.md, Lifecycle, Stop).
    let status = settle(&rig.runner, &binding, &run, 60).await;
    assert_resumed(
        &rig,
        &binding,
        &run,
        &status,
        "SLOW_STREAM before the server dies.",
    );

    // The new server holds the killed server's reply. The resumed step ran on it and the
    // runner asked for the marker again once the session was idle, so OpenCode wrote the
    // marker after the cut-off reply.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    let marker = loop {
        rig.running.driver().bring_in(&native).await.unwrap();
        let now = rows(&rig, &native);
        if let Some(marker) = now
            .iter()
            .find(|row| row["type"] == "compaction" && row["status"] == "completed")
        {
            break marker["id"].as_str().unwrap().to_owned();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no compaction marker was written after the server replacement: {now:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    let now = rows(&rig, &native);
    let at = |mid: &str| now.iter().position(|row| row["id"] == mid).unwrap();
    assert!(
        at(&cut) < at(&marker),
        "the marker is not after the cut-off reply"
    );

    // The next turn's request starts from the marker, and must run.
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Answer after the server replacement.", "send_id": "cut-3"}),
        )
        .await;
    assert_eq!(
        status["state"], "completed",
        "a marker written after a killed server's reply refused the turn: {status}"
    );
    let carried = rig
        .captures()
        .iter()
        .rev()
        .find(|request| {
            request["body"]["messages"]
                .to_string()
                .contains("Answer after the server replacement.")
        })
        .map(|request| request["body"]["messages"].to_string())
        .expect("the turn's request");
    assert!(carried.contains("SUMMARY_MARKER"), "{carried}");
    assert!(
        !carried.contains("First turn."),
        "the cut turn reached the model: {carried}"
    );
    rig.running.shutdown().await;
}
