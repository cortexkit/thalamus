use super::*;

/// The first request after a summary marker, on a server started fresh after the marker
/// was written, still carries a photo the view keeps below the marker. That request holds
/// only OpenCode's summary and the new prompt, copied by OpenCode without their classes,
/// so the plugin can't learn OpenCode's media class from it. It waits until another
/// session's request in the same server process teaches the class, as another agent's
/// does on a shared server, rather than refusing the step at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_first_request_after_a_marker_on_a_fresh_server_keeps_the_photo() {
    use base64::Engine;
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let mc = Arc::new(super::super::test_providers::Mc::default());
    let mut rig = Rig::start_full(
        "real-opencode2-fresh-marker-photo",
        Some(mc),
        Default::default(),
        true,
        None,
    )
    .await;
    let binding = rig.binding("ses_freshmarkerphoto");
    // Another agent on the same server, with one finished turn.
    let other = rig.binding("ses_freshmarkerother");
    let first_other = rig
        .turn(
            &other,
            json!({"prompt": "Another agent's first turn.", "send_id": "other-0",
                "model": {"provider": "claude", "model": "claude-opus-5-5", "variant": "high"},
                "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    assert_eq!(first_other["state"], "completed", "{first_other}");
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "photo-0",
                "model": {"provider": "claude", "model": "claude-opus-5-5", "variant": "high"},
                "plan": managed}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let png = base64::engine::general_purpose::STANDARD
        .decode(PNG)
        .unwrap();
    let id = upload(&rig, &binding, &png).await;
    let photo = rig
        .turn(
            &binding,
            json!({"prompt": "Look at this.", "send_id": "photo-1",
                "content": [{"type": "upload", "upload_id": id}]}),
        )
        .await;
    assert_eq!(photo["state"], "completed", "{photo}");

    // The provider cuts the first turn, so the photo's turn is kept below the marker.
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
                        vec!["SUMMARY_MARKER of the first turn.".into()],
                    ),
                },
            ),
            Edit::new(1, EditOp::Cut { through }),
        ],
    );
    let accepted = provider_call("session.apply_view", json!({"view": view})).await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");

    // This turn renders from the view, and the marker is written after it.
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Third turn.", "send_id": "photo-2"}),
        )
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

    // A fresh server, whose plugin has seen no request at all yet. The first request
    // after the marker holds only OpenCode's summary and the new prompt: no reply follows
    // the marker, so no message of the request is an instance of a class that can hold a
    // photo. The photo kept below the marker must still go out as the image it was.
    let original_pid = rig.running.server_pid().await.expect("the original server");
    rig.restart().await;
    let fresh_pid = rig
        .running
        .server_pid()
        .await
        .expect("the restarted server");
    assert_ne!(original_pid, fresh_pid, "OpenCode reused the old process");
    // The photo session asks first; the other agent's request, whose finished reply keeps
    // its class, follows two seconds later.
    let (status, second_other) = tokio::join!(
        rig.turn(
            &binding,
            json!({"prompt": "Fourth turn.", "send_id": "photo-3"}),
        ),
        async {
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            rig.turn(
                &other,
                json!({"prompt": "Another agent's second turn.", "send_id": "other-1"}),
            )
            .await
        }
    );
    assert_eq!(second_other["state"], "completed", "{second_other}");
    assert_photo_replay_completed(&rig, &status, "Fourth turn.");
    let messages = claude_requests(&rig)
        .iter()
        .rfind(|body| body["messages"].to_string().contains("Fourth turn."))
        .unwrap_or_else(|| panic!("no request carried the fourth turn"))["messages"]
        .as_array()
        .unwrap()
        .clone();
    assert!(
        messages
            .iter()
            .filter(|message| message["role"] == "user")
            .filter_map(|message| message["content"].as_array())
            .flatten()
            .any(|part| part["type"] == "image"
                && part["source"]["type"] == "base64"
                && part["source"]["media_type"] == "image/png"
                && part["source"]["data"] == PNG),
        "the user's PNG didn't reach the model as an image block: {messages:?}"
    );
    rig.running.shutdown().await;
}
