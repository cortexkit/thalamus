use super::*;
use crate::runner::stand_in::{fixture, owner};
use crate::runner::test_providers::{manage_transcript, transcript_changes};
use serde_json::json;

#[tokio::test]
async fn an_opencode_rewrite_is_noticed_only_after_its_first_intake() {
    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    f.host
        .compaction
        .store(true, std::sync::atomic::Ordering::SeqCst);
    f.call(
        &binding,
        "session.send",
        json!({"prompt": "first", "send_id": "first",
            "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    let native = f.host.only();
    f.host.answer(&native, "original answer");
    f.observe(&reference).await;
    let mc = manage_transcript(&f.runner, &f.store, &reference).await;
    f.runner.drain_compaction_notices(&reference).await;

    let driver = TestDriver::hosting(&f.runner, &reference);
    driver.newest_reply_checked();
    let host = f.host.clone();
    let server = super::super::prompt_tests::server_replying(12, false, false, move |request| {
        if request.starts_with("GET /api/session/active ") {
            return (200, json!({"data": {}}));
        }
        if request.contains("/message?") {
            return (
                200,
                host.session(|s| json!({"data": s.rows.iter().rev().collect::<Vec<_>>()})),
            );
        }
        let mid = request
            .split_whitespace()
            .nth(1)
            .unwrap()
            .rsplit('/')
            .next()
            .unwrap();
        host.session(|s| match s.rows.iter().find(|row| row["id"] == mid) {
            Some(row) => (200, json!({"data": row})),
            None => panic!("unexpected request: {request}"),
        })
    })
    .await;

    driver
        .driver
        .pass_on_server(
            f.runner.clone(),
            server.client.clone(),
            &driver.native,
            reference.clone(),
            true,
        )
        .await
        .unwrap();
    let before = f.call(&binding, "session.read", json!({})).await.unwrap();
    let answer = &before["messages"][1];
    let mid = answer["mid"].as_str().unwrap();
    assert_eq!(answer["ordinal"], 2);
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&native)
        .unwrap()
        .rows[1]["content"][0]["text"] = json!("answer rewritten in place");
    driver.rewrote(mid);
    driver
        .driver
        .pass_on_server(
            f.runner.clone(),
            server.client.clone(),
            &driver.native,
            reference.clone(),
            true,
        )
        .await
        .unwrap();
    f.runner.drain_compaction_notices(&reference).await;
    let warm = f.call(&binding, "session.read", json!({})).await;
    f.runner.forget_cached_bodies(&reference);
    let read = f.call(&binding, "session.read", json!({})).await;
    assert_eq!(
        transcript_changes(&mc),
        [json!({"event": "transcript_changed", "from_ordinal": 2})],
        "session.read after the rewrite: {read:?}"
    );
    let read = read.unwrap();
    assert_eq!(warm.unwrap()["messages"], read["messages"]);
    assert_eq!(read["messages"][1]["mid"], mid);
    assert_eq!(read["messages"][1]["ordinal"], 2);
    assert_eq!(
        read["messages"][1]["message"]["content"][0]["text"],
        "answer rewritten in place"
    );

    // The host edited the next row before the runner ever saw it. The list already
    // carries the final body; this is an append, not a rewrite of the transcript.
    let fresh = "msg_rewritten_before_intake";
    assert!(!f.runner.message_stored(&reference, fresh).unwrap());
    f.host
        .push(json!({"id": fresh, "type": "user", "text": "new prompt", "time": {"created": 100}}));
    driver.rewrote(fresh);
    driver
        .driver
        .pass_on_server(
            f.runner.clone(),
            server.client.clone(),
            &driver.native,
            reference.clone(),
            true,
        )
        .await
        .unwrap();
    f.runner.drain_compaction_notices(&reference).await;
    assert!(f.runner.message_stored(&reference, fresh).unwrap());
    assert_eq!(
        transcript_changes(&mc),
        [json!({"event": "transcript_changed", "from_ordinal": 2})]
    );
    driver.driver.forget(&driver.native);
}
