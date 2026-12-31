//! Which messages a reply saw, for the reminder after a turn without an answer. Claude Code can
//! write a request's newest message to its file only after it has sent the request.
use super::live::played;
use super::*;
use crate::claude_code::gateway::{GatewaySessions, RequestReach};
use crate::claude_code::journal::RequestTail;
use crate::runner::AnswerCheckRequest;
use serde_json::json;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_whose_request_reaches_the_file_late_still_says_what_it_saw() {
    let rig = played("cc-reminder-evidence").await;
    let uuid = rig
        .handed(json!({"prompt": "the question", "send_id": "asked"}))
        .await;
    let question = says("user", "the question");
    // The whole reply has passed the gateway, and the file has neither the question nor the reply.
    GatewaySessions::answer_check_reply(
        rig.host.as_ref(),
        &rig.reference(),
        "the-run",
        "msg_reply",
        RequestReach::Tail(RequestTail::of(std::slice::from_ref(&question))),
    );
    let seen = || {
        rig.runner
            .answer_check_seen_for_test(&rig.reference(), "the-run", "msg_reply")
    };
    rig.catch_up().await;
    assert!(seen().is_none(), "nothing says yet what the reply saw");

    rig.took(&uuid, &question, "the-request");
    rig.settled_send("asked").await;
    let page = rig.call("session.read", json!({})).await;
    let asked = page["messages"][0]["mid"].as_str().unwrap().to_owned();
    match seen() {
        Some(AnswerCheckRequest::Through { first: None, last }) => assert_eq!(last, asked),
        other => panic!("{other:?}"),
    }
}
