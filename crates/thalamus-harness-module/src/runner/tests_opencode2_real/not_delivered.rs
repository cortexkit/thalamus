#[cfg(all(feature = "test-support", debug_assertions))]
use super::*;

/// The real server stays available for reads. Only the holder's prompt connection is
/// refused, before forwarding, so the retry rests on its typed answer, not a timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.3.2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_unreachable_server_retries_once_then_never_receives_the_prompt() {
    #[cfg(all(feature = "test-support", debug_assertions))]
    run().await;
    #[cfg(not(all(feature = "test-support", debug_assertions)))]
    panic!("requires a debug build with --features test-support and a matching holder image");
}

#[cfg(all(feature = "test-support", debug_assertions))]
async fn run() {
    let mut rig = Rig::start("real-opencode2-unreachable-send").await;
    let binding = rig.binding("ses_unreachable_send");
    let first = rig
        .turn(
            &binding,
            json!({"prompt":"Before the unreachable server.", "send_id":"before", "model":model()}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    rig._watcher.abort();
    assert!((&mut rig._watcher).await.unwrap_err().is_cancelled());
    let key = binding.session_ref().unwrap();
    let native = native_of(&rig, &binding);
    let before_ids = server_message_ids(&rig, &native);
    let attachment = rig.running.host().holder_for_test().await;
    attachment
        .refuse_prompts_for_test()
        .await
        .expect("the holder image was built with test-support");
    let pending = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt":"NEVER_REACHED_SERVER", "send_id":"unreachable"}),
        )
        .await;
    assert_eq!(pending["state"], "pending", "{pending}");
    // An idle send answers before its hand-over task finishes. Join that task at the
    // admission gate before driving observations; a status read does not drive them.
    drop(rig.runner.send_gate(&key).await);
    let send_id = json!(["prefrontal-core", "unreachable"]).to_string();
    rig.runner.observe(&key).await;
    rig.runner.observe(&key).await;
    let answer = rig
        .call(
            &binding,
            "session.send_status",
            json!({"send_id":"unreachable"}),
        )
        .await;
    assert_eq!(answer["state"], "not_delivered", "{answer}");
    assert_eq!(answer["reason"], "handover_failed", "{answer}");
    let ended: super::super::SendRecord = rig
        .runner
        .store
        .read(&key, |tx| tx.send(&send_id))
        .unwrap()
        .unwrap();
    assert!(ended.redelivered && ended.delivery_id.contains(":again:start"));
    let result = rig
        .call(&binding, "run.result", json!({"run_id":ended.run_id}))
        .await;
    assert_eq!(result["state"], "error", "{result}");
    assert_eq!(result["error"]["class"], "handover_failed", "{result}");
    assert_eq!(result["error"]["cause"], "host_unreachable", "{result}");
    assert_eq!(server_message_ids(&rig, &native), before_ids);
    rig.restart_keeping_hosts(None).await.unwrap();
    assert!(
        attachment.refuse_prompts_for_test().await.is_err(),
        "the displaced generation cannot set the seam"
    );
    assert_eq!(
        rig.call(
            &binding,
            "session.send_status",
            json!({"send_id":"unreachable"})
        )
        .await,
        answer
    );
    rig.restart().await;
    rig.runner.observe(&key).await;
    assert_eq!(
        rig.call(
            &binding,
            "session.send_status",
            json!({"send_id":"unreachable"})
        )
        .await,
        answer
    );
    assert_eq!(server_message_ids(&rig, &native), before_ids);
    let inbox = server_api(&rig, "GET", &format!("/api/session/{native}/inbox"), None);
    assert_eq!(
        inbox["data"],
        json!([]),
        "the failed hand-over cannot run later"
    );
    assert!(!rig
        .captures()
        .iter()
        .any(|request| request.to_string().contains("NEVER_REACHED_SERVER")));
    rig.running.shutdown().await;
}
