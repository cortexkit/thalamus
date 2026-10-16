use super::*;
use thalamus_core::{GuidanceMaterial, GuidanceProvider, GuidanceVariant, ReduceCall};

const DROP: &str = " 03-5, 9\n99 ";

struct Guidance;
#[async_trait]
impl GuidanceProvider for Guidance {
    async fn resolve_guidance(
        &self,
        _: &str,
        _: Option<&str>,
        _: GuidanceVariant,
    ) -> GuidanceMaterial {
        GuidanceMaterial {
            hash16: "0123456789abcdef".into(),
            block: Some(br#"{"type":"text","text":"ctx_reduce guidance"}"#.to_vec()),
        }
    }
}

fn request(text: &str) -> Vec<u8> {
    let mut request: Value =
        serde_json::from_slice(&body(&json!([{"role":"user","content":text}]).to_string()))
            .unwrap();
    request["tools"] = json!([{"name":"mcp__subc__magic-context_ctx_reduce","input_schema":{
        "type":"object","properties":{"drop":{"type":"string"}},"required":["drop"],"additionalProperties":false
    }}]);
    serde_json::to_vec(&request).unwrap()
}

fn sse() -> Vec<u8> {
    let start = json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_step_drop","name":"mcp__subc__magic-context_ctx_reduce","input":{}}});
    let delta = json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":json!({"drop":DROP}).to_string()}});
    format!("event: content_block_start\ndata: {start}\n\nevent: content_block_delta\ndata: {delta}\n\nevent: content_block_stop\ndata: {{\"type\":\"content_block_stop\",\"index\":0}}\n\nevent: message_stop\ndata: {{\"type\":\"message_stop\"}}\n\n").into_bytes()
}

async fn resolved(rig: &Rig, count: u64) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while rig.reduce_stats.snapshot().resolved < count {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("bounded reduce worker reached a verdict");
}

#[tokio::test]
async fn step_drop_uses_same_route_and_exact_string_across_lineage_switch() {
    let rig = rig().await;
    *rig.guidance.write().unwrap() = Some(Arc::new(Guidance));
    rig.provider.responses.lock().unwrap().push_back(sse());
    let (release, gate) = tokio::sync::oneshot::channel();
    *rig.provider.eof_gate.lock().unwrap() = Some(gate);
    let mut old = TcpStream::connect(("127.0.0.1", rig.port)).await.unwrap();
    let request = request("old lineage");
    old.write_all(format!("POST /v1/messages HTTP/1.1\r\nHost: api.anthropic.com\r\nX-Claude-Code-Session-Id: step-session\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", request.len()).as_bytes()).await.unwrap();
    old.write_all(&request).await.unwrap();
    let mut headers = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !headers.ends_with(b"\r\n\r\n") {
            headers.push(old.read_u8().await.unwrap());
        }
    })
    .await
    .unwrap();
    assert!(headers.starts_with(b"HTTP/1.1 200"));
    let old_step = rig
        .mc
        .route_calls
        .lock()
        .unwrap()
        .iter()
        .find(|(op, _, _)| op["method"] == "compaction.step")
        .unwrap()
        .clone();
    let old_key = rig
        .mids
        .current_conversation_key("step-session", None)
        .unwrap();
    assert_eq!(
        rig.reduce_stats.snapshot().resolved,
        0,
        "drop is not sent before EOF"
    );
    rig.provider.responses.lock().unwrap().push_back(sse());
    assert!(rig
        .post("/v1/messages", &self::request("new unrelated lineage"))
        .await
        .starts_with("HTTP/1.1 200"));
    assert_ne!(
        rig.mids
            .current_conversation_key("step-session", None)
            .unwrap(),
        old_key
    );
    let latest_step = rig
        .mc
        .route_calls
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|(op, _, _)| op["method"] == "compaction.step")
        .unwrap()
        .clone();
    assert_ne!(
        latest_step.2, old_step.2,
        "fork must open a different provider route"
    );
    resolved(&rig, 1).await;
    release.send(()).unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), old.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    resolved(&rig, 2).await;
    let calls = rig.mc.route_calls.lock().unwrap();
    assert!(!calls
        .iter()
        .any(|(op, _, _)| op["method"] == "agent_drops.append"));
    let drops: Vec<_> = calls
        .iter()
        .filter(|(op, _, _)| op["name"] == "ctx_reduce")
        .collect();
    assert_eq!(drops.len(), 2);
    assert_eq!(
        drops[0].0,
        json!({"name":"ctx_reduce","arguments":{"drop":DROP}})
    );
    assert_eq!(
        (&drops[1].1, &drops[1].2),
        (&old_step.1, &old_step.2),
        "same fake MC channel (target and binding)"
    );
    assert_eq!(
        drops[1].0,
        json!({"name":"ctx_reduce","arguments":{"drop":DROP}})
    );
    assert_eq!((&drops[0].1, &drops[0].2), (&latest_step.1, &latest_step.2));
    let stats = rig.reduce_stats.snapshot();
    assert_eq!((stats.step_tags_acknowledged, stats.step_delivered), (4, 2));
    assert_eq!((stats.server_noop, stats.server_duplicate), (0, 0));
    assert_eq!((stats.intercepted, stats.queued, stats.resolved), (2, 2, 2));
    assert_eq!(
        (
            stats.server_queued,
            stats.server_unknown,
            stats.enqueue_failed
        ),
        (0, 2, 0)
    );
}

#[tokio::test]
async fn step_drop_retries_lost_reply_and_suppresses_delivered_tool_id() {
    let rig = rig().await;
    assert!(rig
        .turn(r#"[{"role":"user","content":"hello"}]"#)
        .await
        .starts_with("HTTP/1.1 200"));
    let client = rig
        .inner
        .clients
        .lock()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .clone();
    rig.mc.reduce_replies.lock().unwrap().extend([
        Ok(json!({"lose_reply":true})),
        Ok(json!({"content":[{"type":"text","text":"Refused: no valid tags to queue. tags 9, 99 not found"}],"isError":true})),
    ]);
    let sink = rig
        .inner
        .reduce_queue
        .capture("old-lineage".into(), Some(client));
    let call = ReduceCall {
        tool_use_id: "toolu_retry".into(),
        drop_ranges_raw: "9,99".into(),
    };
    sink.0
        .try_enqueue("key".into(), vec![call.clone(), call])
        .unwrap();
    resolved(&rig, 2).await;
    let stats = rig.reduce_stats.snapshot();
    assert_eq!(
        (
            stats.server_unknown,
            stats.server_unknown_after_retry,
            stats.step_duplicate,
            stats.enqueue_failed
        ),
        (0, 2, 1, 0)
    );
    assert_eq!(
        (
            stats.server_queued,
            stats.server_noop,
            stats.server_duplicate
        ),
        (0, 0, 0)
    );
    assert_eq!(stats.step_delivered, 1);
    assert_eq!(
        rig.mc
            .route_calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(op, _, _)| op["name"] == "ctx_reduce")
            .count(),
        2
    );
}

#[tokio::test]
async fn step_drop_missing_client_fails_without_fallback() {
    let rig = rig().await;
    let sink = rig
        .inner
        .reduce_queue
        .capture("restarted-lineage".into(), None);
    sink.0
        .try_enqueue(
            "old-key".into(),
            vec![ReduceCall {
                tool_use_id: "missing".into(),
                drop_ranges_raw: "1".into(),
            }],
        )
        .unwrap();
    resolved(&rig, 1).await;
    assert_eq!(rig.reduce_stats.snapshot().enqueue_failed, 1);
    assert!(rig.mc.route_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn step_drop_delivery_is_bounded_and_nonblocking() {
    let rig = rig().await;
    let sink = rig.inner.reduce_queue.capture("missing".into(), None);
    for _ in 0..1024 {
        sink.0.try_enqueue("key".into(), Vec::new()).unwrap();
    }
    assert_eq!(
        sink.0.try_enqueue("key".into(), Vec::new()),
        Err(thalamus_core::ReduceQueueError::Full)
    );
}

#[tokio::test]
async fn step_drop_in_flight_does_not_block_next_turn() {
    let rig = rig().await;
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    completion_tests::completed(&rig).await;
    let (lineage, client) = rig
        .inner
        .clients
        .lock()
        .unwrap()
        .iter()
        .next()
        .map(|(lineage, client)| (lineage.clone(), Arc::clone(client)))
        .unwrap();
    let original_step = rig.mc.statuses.lock().unwrap().last().unwrap().clone();
    let (entered, in_flight) = tokio::sync::oneshot::channel();
    let (release, gate) = tokio::sync::oneshot::channel();
    *rig.mc.reduce_gate.lock().unwrap() = Some(ReduceGate {
        entered,
        release: gate,
    });
    let sink = rig
        .inner
        .reduce_queue
        .capture(lineage.clone(), Some(client));
    sink.0
        .try_enqueue(
            "step-session".into(),
            vec![ReduceCall {
                tool_use_id: "toolu_in_flight".into(),
                drop_ranges_raw: "3,4".into(),
            }],
        )
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), in_flight)
        .await
        .expect("facade delivery started")
        .unwrap();
    assert_eq!(rig.reduce_stats.snapshot().resolved, 0);

    let response = tokio::time::timeout(Duration::from_secs(5), rig.turn(HELLO_NEXT))
        .await
        .expect("an in-flight reduction must not block the next turn");
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let steps = rig.mc.statuses.lock().unwrap().clone();
    assert_eq!(
        steps.len(),
        2,
        "the next turn must complete its step before releasing the drop"
    );
    assert_eq!(steps[1]["lineage_id"], original_step["lineage_id"]);
    assert_eq!(steps[1]["session"], original_step["session"]);
    assert_eq!(rig.inner.clients.lock().unwrap().len(), 1);
    assert!(rig.inner.clients.lock().unwrap().contains_key(&lineage));
    assert_eq!(
        rig.reduce_stats.snapshot().resolved,
        0,
        "drop remains in flight"
    );

    release.send(()).unwrap();
    resolved(&rig, 1).await;
    let stats = rig.reduce_stats.snapshot();
    assert_eq!(
        (
            stats.step_delivered,
            stats.step_tags_acknowledged,
            stats.enqueue_failed
        ),
        (1, 2, 0)
    );
}
