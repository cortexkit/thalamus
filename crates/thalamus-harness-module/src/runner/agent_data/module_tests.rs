//! Runner agent-data tests whose sessions are read through the module's OpenCode content
//! adapters, which the runner crate's own tests don't have.
use crate::agent_streams::{door::Door, producer, stand_in::StandInDoor};
use crate::runner::agent_data::tests::{assert_send_refused, cut, idle_export, request, stream};
use crate::runner::{ops, tests::send};
use cortexkit_role_agent_data::prepare::PrepareReply;
use serde_json::json;
use std::sync::Arc;

#[tokio::test]
async fn harness_move_reads_during_computer_move_freeze() {
    crate::runner_assembly::use_for_stand_in();
    let (f, binding, reference) = idle_export().await;
    let _producer = stream(&f, &Arc::new(StandInDoor::new()), &reference).await;
    let selection = json!({"from_ordinal":1,"limit":2});
    let before = f
        .call(&binding, ops::SESSION_READ, selection.clone())
        .await
        .unwrap();
    cut(&f.runner, "prepare", &reference).await.unwrap();
    let head = f
        .call(&binding, ops::SESSION_READ, json!({}))
        .await
        .unwrap();
    let frozen = f
        .call(&binding, ops::SESSION_READ, selection)
        .await
        .unwrap();
    assert_eq!(frozen["messages"], before["messages"]);
    assert_eq!(frozen["messages"].as_array().unwrap().len(), 2);
    assert_eq!(head["history_version"], frozen["history_version"]);
    cut(&f.runner, "abort", &reference).await.unwrap();
}

#[tokio::test]
async fn prepared_freeze_survives_restart_replays_and_abort_reopens() {
    crate::runner_assembly::use_for_stand_in();
    let (mut f, binding, reference) = idle_export().await;
    let door = Arc::new(StandInDoor::new());
    let producer = stream(&f, &door, &reference).await;
    let first = cut(&f.runner, "prepare", &reference).await.unwrap();
    let reply: PrepareReply = serde_json::from_value(first.clone()).unwrap();
    let item = &reply.items[0];
    assert!(item.frozen && reply.external.is_empty());
    assert_eq!(item.session_ref, binding.session_ref().unwrap());
    let actual = Door::new(door.clone())
        .digest(&producer::move_container(&reference.r#ref), None)
        .await
        .unwrap();
    assert_eq!(
        (item.end_offset, item.digest.as_str()),
        (actual.end, actual.digest.as_str())
    );
    assert_send_refused(&f, &binding).await;

    drop(producer);
    f.restart();
    assert_send_refused(&f, &binding).await;
    assert_eq!(
        cut(&f.runner, "status", &reference).await.unwrap(),
        json!({"step":"prepared"})
    );
    assert_eq!(cut(&f.runner, "prepare", &reference).await.unwrap(), first);
    let different = f
        .runner
        .agent_data(request("prepare", &[]))
        .await
        .unwrap_err();
    assert_eq!(different.code.as_str(), "id_reused");
    let mismatch = f
        .runner
        .agent_data(request("abort", &[]))
        .await
        .unwrap_err();
    assert_eq!(mismatch.code.as_str(), "invalid_state");
    assert_eq!(
        mismatch.detail.unwrap(),
        json!({"step":"prepared","refs":[reference.clone()]})
    );
    for _ in 0..2 {
        assert_eq!(
            cut(&f.runner, "abort", &reference).await.unwrap(),
            json!({})
        );
    }
    assert_eq!(
        cut(&f.runner, "status", &reference).await.unwrap(),
        json!({"step":"aborted"})
    );
    assert_eq!(cut(&f.runner, "prepare", &reference).await.unwrap(), first);
    Box::pin(f.call(&binding, ops::SESSION_SEND, send("After abort", "unfrozen")))
        .await
        .unwrap();
}
