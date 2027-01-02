//! New messages are taken in while the server is busy with the turns of its other chats.

use serde_json::{json, Value};

use super::*;
use crate::runner::stand_in::{fixture, owner};

/// The server answers nothing at all, as while it is busy with other chats' turns.
#[tokio::test]
async fn a_pass_stores_new_messages_while_the_server_answers_nothing() {
    let fixture = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let first = json!({"prompt": "first", "send_id": "first",
        "model": {"provider": "anthropic", "model": "claude-opus-5"}});
    let sent = fixture.call(&binding, "session.send", first).await;
    sent.unwrap();
    fixture.handover_finished(&reference).await;
    let hosted = TestDriver::hosting(&fixture.runner, &reference);
    let (driver, native) = (&hosted.driver, hosted.native.as_str());
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let client = Client::through_holder(thalamus_harness_opencode::http::HolderEndpoint {
        base_url: format!("http://{}", silent.local_addr().unwrap()),
        token: "unused".into(),
        generation: Some(1),
    });
    assert!(driver.event_client.set(Arc::new(client.unwrap())).is_ok());

    let chat = crate::opencode2::stored_media::TestChat::new(&driver.host.server_key(), native);
    let write = |id, kind, seq, data: Value| chat.write(id, kind, seq, &data.to_string());
    let model = json!({"providerID": "anthropic", "id": "claude-opus-5"});
    let text = json!([{"type": "text", "text": "Done."}]);
    let asked = json!({"text": "one more thing", "time": {"created": 3}});
    write("msg_asked", "user", 1, asked);
    let reply = json!({"agent": "build", "model": model, "content": text, "finish": "stop",
        "time": {"created": 4, "completed": 5}});
    write("msg_reply", "assistant", 2, reply);
    let writing = json!({"agent": "build", "model": model, "content": [], "time": {"created": 6}});
    write("msg_writing", "assistant", 3, writing);
    let behind = json!({"text": "behind it", "time": {"created": 7}});
    write("msg_behind", "user", 4, behind);

    // A model request or a reader that waits for the messages waits for nothing else.
    let brought = tokio::time::timeout(ACTIVE_WAIT / 2, driver.bring_in(native)).await;
    assert!(brought.expect("the pass waited for the server").unwrap());
    let holds = |mid: &str| fixture.runner.message_stored(&reference, mid).unwrap();
    assert!(holds("msg_asked") && holds("msg_reply"));
    // A reply that is being written isn't taken in, and neither is what follows it.
    assert!(!holds("msg_writing") && !holds("msg_behind"));

    // What OpenCode rewrote is read again the same way, unless the server knows more of it.
    let rewritten = async |mid| driver.finished_on_disk(native, mid).await;
    assert_eq!(
        rewritten("msg_asked").await.unwrap()["text"],
        "one more thing"
    );
    assert!(rewritten("msg_reply").await.is_some());
    assert!(rewritten("msg_writing").await.is_none());
    driver.forget(native);
}
