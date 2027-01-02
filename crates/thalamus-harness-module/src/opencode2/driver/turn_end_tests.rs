use super::*;
use crate::runner::host::TurnEnding;
use crate::runner::stand_in::{fixture, owner};
use serde_json::json;

/// The `idle` row that says how a turn ended comes in the same page as the turn's last
/// messages. The runner may look at its runs before the pass has stored those, and must not
/// end the run without them: an answer given with `submit_result` completes the run, and
/// OpenCode reports that turn as failed, because the plugin refuses its next model request.
#[tokio::test]
async fn a_turns_end_waits_until_its_last_messages_are_stored() {
    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let send = json!({"prompt": "first", "send_id": "first"});
    f.call(&binding, "session.send", send).await.unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let native = f.host.only();
    let newest = || {
        f.host
            .session(|s| s.rows.last().unwrap()["id"].as_str().unwrap().to_owned())
    };
    let prompt = newest();
    f.host.answer(&native, "the last answer");
    let reply = newest();
    f.host.push(
        json!({"id": "msg_idle", "type": "idle", "outcome": "failed",
        "error": {"type": "unknown", "message": "thalamus_submit_done"}, "time": {"created": 901}}),
    );

    let host = f.host.clone();
    let server = super::super::prompt_tests::server_replying(12, false, false, move |request| {
        if request.starts_with("GET /api/session/active ") {
            return (200, json!({"data": {}}));
        }
        assert!(
            request.contains("/message?"),
            "unexpected request: {request}"
        );
        (
            200,
            host.session(|s| json!({"data": s.rows.iter().rev().collect::<Vec<_>>()})),
        )
    })
    .await;
    let driver = TestDriver::hosting(&f.runner, &reference);
    let (published, read) = tokio::sync::oneshot::channel();
    let (go_on, resume) = tokio::sync::oneshot::channel();
    *driver.driver.hand_over_pause.lock().unwrap() =
        Some(provisional::RetakePause { published, resume });
    let pass = driver.driver.pass_on_server(
        f.runner.clone(),
        server.client.clone(),
        &driver.native,
        reference.clone(),
        true,
    );
    let look = async {
        read.await.unwrap();
        assert!(!f.runner.message_stored(&reference, &reply).unwrap());
        assert!(driver.turn_end_waits(&prompt));
        go_on.send(()).unwrap();
    };
    tokio::join!(async { pass.await.unwrap() }, look);
    assert!(f.runner.message_stored(&reference, &reply).unwrap());
    assert!(!driver.turn_end_waits(&prompt));
    assert!(matches!(
        driver.turn_ending(&prompt),
        Some(TurnEnding::Failed(_))
    ));
    driver.driver.forget(&driver.native);
}
