use super::*;

fn lineage(rig: &Rig) -> String {
    let key = rig
        .mids
        .current_conversation_key("step-session", None)
        .unwrap();
    rig.inner
        .ledger
        .current_scope("/w/p", &key)
        .unwrap()
        .lineage_id()
}

async fn query(rig: &Rig, lineage_id: &str) -> subc_protocol::Frame {
    let status = Arc::new(crate::tests::status_with_storage(None));
    *status.replay_lane.lock().unwrap() = Some(StepLane {
        inner: Arc::clone(&rig.inner),
    });
    crate::tests::management_frame(
        &status,
        3,
        json!({
            "method": "replay.mc_session_status", "params": {"lineage_id": lineage_id}
        }),
    )
    .await
}

async fn assert_status_route(rig: &Rig, lineage_id: &str, provider_session: &str) {
    let step_route = rig
        .mc
        .route_calls
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|(body, _, _)| body["method"] == "compaction.step")
        .map(|(_, target, bind)| (target.clone(), bind.clone()))
        .unwrap();
    let reply = query(rig, lineage_id).await;
    assert_eq!(reply.header.ty, subc_protocol::FrameType::Response);
    assert_eq!(reply.header.epoch, 17);
    assert_eq!(reply.header.corr, 123);
    let prefix = format!(
        "{{\"provider_session\":{},\"mc\":",
        serde_json::to_string(provider_session).unwrap()
    );
    let mut expected = prefix.into_bytes();
    expected.extend_from_slice(b" { \"admission_tags\" : {\"enabled\":true,\"reason\":\"enabled\"}, \"cc_pending\":null }\n}");
    assert_eq!(
        reply.body, expected,
        "MC reply bytes must not be re-encoded"
    );
    let calls = rig.mc.route_calls.lock().unwrap();
    let (request, target, bind) = calls.last().unwrap();
    assert_eq!(
        *request,
        json!({"method":"session.status", "v":1, "session_id":provider_session})
    );
    assert_eq!((target.clone(), bind.clone()), step_route);
    assert_eq!(bind["harness"], "claude-code");
    assert_eq!(bind["project_root"], "/w/p");
    assert_eq!(bind["session"], provider_session);
}

#[tokio::test]
async fn replay_status_uses_attested_lineage_client_and_verbatim_reply() {
    let rig = rig().await;
    assert!(rig
        .turn(r#"[{"role":"user","content":"hello"}]"#)
        .await
        .starts_with("HTTP/1.1 200"));
    let lineage = lineage(&rig);
    let provider_session = rig
        .inner
        .provider_contexts
        .load(&lineage)
        .unwrap()
        .unwrap()
        .session;
    assert_ne!(provider_session, "step-session");
    assert_status_route(&rig, &lineage, &provider_session).await;
}

#[tokio::test]
async fn replay_status_unknown_lineage_never_binds() {
    let rig = rig().await;
    let reply = query(&rig, "unknown").await;
    assert_eq!(reply.header.ty, subc_protocol::FrameType::Error);
    let body: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(body["code"], "lineage_unknown");
    assert!(rig.mc.route_calls.lock().unwrap().is_empty());
    assert!(rig.inner.clients.lock().unwrap().is_empty());
}

#[tokio::test]
async fn replay_status_retained_prefix_fork_uses_inherited_provider_session() {
    let rig = rig().await;
    let first = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"answer"},{"role":"user","content":"old"}]"#;
    let edited = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"edited answer"},{"role":"user","content":"new"},{"role":"assistant","content":"continued"}]"#;
    assert!(rig.turn(first).await.starts_with("HTTP/1.1 200"));
    let parent = lineage(&rig);
    let provider_session = rig
        .inner
        .provider_contexts
        .load(&parent)
        .unwrap()
        .unwrap()
        .session;
    assert!(rig.turn(edited).await.starts_with("HTTP/1.1 200"));
    let child = lineage(&rig);
    assert_ne!(child, parent);
    assert_eq!(
        rig.inner
            .provider_contexts
            .load(&child)
            .unwrap()
            .unwrap()
            .session,
        provider_session
    );
    assert_status_route(&rig, &child, &provider_session).await;
}
