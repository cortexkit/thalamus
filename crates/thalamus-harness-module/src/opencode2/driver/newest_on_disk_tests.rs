//! New messages are taken in while the server is busy with the turns of its other chats.

use serde_json::json;

use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};

/// A chat whose first message the runner holds, and whose next two only OpenCode has stored: one
/// more message and its reply. OpenCode's server is at `address`.
async fn chat_with_new_messages(
    fixture: &Fixture,
    address: std::net::SocketAddr,
) -> (TestDriver, crate::opencode2::stored_media::TestChat) {
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let first = json!({"prompt": "first", "send_id": "first",
        "model": {"provider": "anthropic", "model": "claude-opus-5"}});
    let sent = fixture.call(&binding, "session.send", first).await;
    sent.unwrap();
    fixture.handover_finished(&reference).await;
    let hosted = TestDriver::hosting(&fixture.runner, &reference);
    let (driver, native) = (&hosted.driver, hosted.native.as_str());
    let client = Client::through_holder(thalamus_harness_opencode::http::HolderEndpoint {
        base_url: format!("http://{address}"),
        token: "unused".into(),
        generation: Some(1),
    });
    assert!(driver.event_client.set(Arc::new(client.unwrap())).is_ok());
    let chat = crate::opencode2::stored_media::TestChat::new(&driver.host.server_key(), native);
    let asked = json!({"text": "one more thing", "time": {"created": 3}});
    chat.write("msg_asked", "user", 1, &asked.to_string());
    let reply = json!({"agent": "build", "finish": "stop", "time": {"created": 4, "completed": 5},
        "model": {"providerID": "anthropic", "id": "claude-opus-5"},
        "content": [{"type": "text", "text": "Done."}]});
    chat.write("msg_reply", "assistant", 2, &reply.to_string());
    (hosted, chat)
}

/// The server answers nothing at all, as while it is busy with other chats' turns.
#[tokio::test]
async fn a_pass_stores_new_messages_while_the_server_answers_nothing() {
    let fixture = fixture();
    let reference = owner().session_ref().unwrap();
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = silent.local_addr().unwrap();
    let (hosted, chat) = chat_with_new_messages(&fixture, address).await;
    let (driver, native) = (&hosted.driver, hosted.native.as_str());
    let writing = json!({"agent": "build", "content": [], "time": {"created": 6},
        "model": {"providerID": "anthropic", "id": "claude-opus-5"}});
    chat.write("msg_writing", "assistant", 3, &writing.to_string());
    let behind = json!({"text": "behind it", "time": {"created": 7}});
    chat.write("msg_behind", "user", 4, &behind.to_string());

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

/// The server says afterwards that the chat rests. Nobody waited for that, and the chat's backup
/// still hears that the turn ended.
#[tokio::test]
async fn the_backup_hears_of_a_turns_end_that_the_pass_did_not_wait_for() {
    use crate::agent_streams::Change;
    let fixture = fixture();
    let reference = owner().session_ref().unwrap();
    let resting = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = resting.local_addr().unwrap();
    let server = tokio::spawn(async move {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        loop {
            let (mut asked, _) = resting.accept().await.unwrap();
            let _ = asked.read(&mut [0; 4096]).await;
            let (body, kind) = (r#"{"data":{}}"#, "content-type: application/json");
            let answer = format!(
                "HTTP/1.1 200 OK\r\n{kind}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = asked.write_all(answer.as_bytes()).await;
        }
    });
    let (hosted, _chat) = chat_with_new_messages(&fixture, address).await;
    let heard = crate::agent_streams::changes_for_test(&fixture.store);
    let brought = hosted.driver.bring_in(&hosted.native).await;
    assert!(brought.unwrap());
    let ended = || heard().contains(&(reference.clone(), Change::RunEnded));
    let most = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !ended() && std::time::Instant::now() < most {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(ended(), "{:?}", heard());
    hosted.driver.forget(&hosted.native);
    server.abort();
}
