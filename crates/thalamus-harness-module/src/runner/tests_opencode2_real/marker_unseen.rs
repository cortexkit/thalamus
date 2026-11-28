//! A compaction marker the host's kept copy of a session's window missed must not refuse
//! the session's steps.
use super::*;

/// The marker the runner asked for is in OpenCode's history, but the copy of the window the
/// host keeps doesn't hold it: OpenCode wrote it while no driver followed the server's events
/// (as during a module start). The plugin then asks for the rows below a marker the window
/// doesn't show. The runner reads the window from the server once more, finds the marker and
/// answers, so the session's next turn completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_marker_the_kept_window_missed_still_answers_its_rows() {
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let mc = Arc::new(super::super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-marker-unseen", Some(mc.clone())).await;
    let binding = rig.binding("ses_markerunseen");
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
        send["send_id"] = json!(format!("unseen-{index}"));
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{prompt}: {status}");
    }

    // The provider cuts the first turn.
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
    let entries = page["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"));
    let through = entries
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

    // The third turn renders from the view, and the marker is written after it.
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Third turn.", "send_id": "unseen-3"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let host = rig.runner.host_for(&session).unwrap().clone();
    let handle = session.host.clone().unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    let marker = loop {
        let rows = host.transcript(&session.key, &handle.id).await.unwrap();
        if let Some(row) = rows
            .iter()
            .find(|row| row["type"] == "compaction" && row["status"] == "completed")
        {
            break row["id"].as_str().unwrap().to_owned();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no compaction marker was written: {rows:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };

    // The kept copy loses the marker and the driver's passes don't bring it back, so it
    // stays missing once newer messages are stored after it; OpenCode's history holds it.
    assert!(
        rig.running
            .host()
            .miss_kept_row(&handle.id.0, &marker)
            .await,
        "the kept window didn't hold the marker"
    );

    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Fourth turn.", "send_id": "unseen-4"}),
        )
        .await;
    assert_eq!(
        status["state"], "completed",
        "a marker the kept window missed refused the turn: {status}"
    );
    let carried = rig
        .captures()
        .iter()
        .rev()
        .find(|request| {
            request["body"]["messages"]
                .to_string()
                .contains("Fourth turn.")
        })
        .map(|request| request["body"]["messages"].to_string())
        .expect("the fourth turn's request");
    assert!(carried.contains("SUMMARY_MARKER"), "{carried}");
    assert!(
        carried.contains("Second turn."),
        "a kept turn is missing: {carried}"
    );
    assert!(
        !carried.contains("First turn."),
        "the cut turn reached the model: {carried}"
    );
}
