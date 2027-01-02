use super::*;
use crate::runner::stand_in::{fixture, owner};
use serde_json::json;

/// OpenCode 2 runs a compaction marker the runner asked for once the turn is over, in the
/// same drain, and a marker the module refuses (its view was dropped meanwhile) fails that
/// drain. When the module's pass reads the turn's final reply, the failed marker and the
/// drain's failed `idle` row together, while the server still lists the session as active,
/// the turn must still end as its reply says: the host reports no failure for it. Reported
/// as failed, the runner would end the run `error` with `thalamus_compaction_refused`,
/// since a host's failed ending outranks a finished reply while the host is busy.
#[tokio::test]
async fn a_refused_marker_read_with_the_final_reply_does_not_fail_the_turn() {
    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    f.call(
        &binding,
        "session.send",
        json!({"prompt": "first", "send_id": "first",
            "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let native = f.host.only();
    let prompt = f.host.session(|s| {
        s.rows
            .iter()
            .find(|row| row["type"] == "user")
            .and_then(|row| row["id"].as_str())
            .unwrap()
            .to_owned()
    });

    let driver = TestDriver::hosting(&f.runner, &reference);
    driver.marker_asked("msg_marker");
    // The turn's final reply, then the marker the module refused, then the drain's end.
    let refused = json!({"type": "unknown", "message": "thalamus_compaction_refused"});
    f.host.answer(&native, "the final answer");
    let reply = f
        .host
        .session(|s| s.rows.last().unwrap()["id"].as_str().unwrap().to_owned());
    f.host.push(
        json!({"id": "msg_marker", "type": "compaction", "status": "failed",
        "reason": "manual", "error": refused, "time": {"created": 900}}),
    );
    f.host.push(
        json!({"id": "msg_idle", "type": "idle", "outcome": "failed",
        "error": refused, "time": {"created": 901}}),
    );

    let host = f.host.clone();
    let hosted = driver.native.clone();
    let server = super::super::prompt_tests::server_replying(12, false, false, move |request| {
        // The server still lists the session as active: its drain hasn't settled yet.
        if request.starts_with("GET /api/session/active ") {
            return (200, json!({"data": {(hosted.as_str()): {}}}));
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
    let pass = driver
        .driver
        .pass_on_server(
            f.runner.clone(),
            server.client.clone(),
            &driver.native,
            reference.clone(),
            false,
        )
        .await
        .unwrap();
    assert_eq!(pass.activity, Activity::Busy);
    assert!(
        f.runner.message_stored(&reference, &reply).unwrap(),
        "the pass didn't take the final reply in"
    );
    assert_eq!(
        driver.turn_ending(&prompt),
        None,
        "the refused marker was reported as the finished turn's failure"
    );

    // A failure the runner asked for no marker by still fails the turn it ends.
    f.host.push(
        json!({"id": "msg_other", "type": "compaction", "status": "failed",
        "reason": "auto", "error": refused, "time": {"created": 902}}),
    );
    f.host.push(
        json!({"id": "msg_idle_2", "type": "idle", "outcome": "failed",
        "error": refused, "time": {"created": 903}}),
    );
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
    assert!(
        matches!(
            driver.turn_ending(&prompt),
            Some(crate::runner::host::TurnEnding::Failed(_))
        ),
        "a compaction the runner never asked for no longer fails its turn"
    );
    driver.driver.forget(&driver.native);
}
