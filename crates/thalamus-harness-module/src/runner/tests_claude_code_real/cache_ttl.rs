//! The cache lifetime a session's plan asks for, applied by the gateway to the markers
//! real Claude Code writes.

use super::*;

/// A plan asking for `ttl: long` makes every cache marker the gateway forwards an
/// hour long, on the system text, the tools and the messages. The forwarded beta list is
/// recorded: a 1-hour marker needs `extended-cache-ttl-2025-04-11` on routes that check
/// it, and the gateway forwards Claude Code's own list.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.330 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_long_cache_makes_every_marker_an_hour() {
    let rig = Rig::start("real-claude-code-cache-ttl").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-cache-ttl");
    routed.answer([
        named_reply("msg_one", "One."),
        named_reply("msg_two", "Two."),
    ]);
    let mut long = plan();
    long["cache"] = json!({"ttl": "long"});
    for (index, prompt) in ["first turn", "second turn"].iter().enumerate() {
        let mut send =
            json!({"prompt": prompt, "send_id": format!("ttl-{index}"), "model": model()});
        if index == 0 {
            send["plan"] = long.clone();
        }
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{prompt}: {status}");
    }
    let received = routed.upstream.received.lock().unwrap();
    assert_eq!(received.len(), 2, "one request per turn");
    for request in received.iter() {
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        eprintln!(
            "CACHE_TTL beta={:?}",
            request
                .headers
                .get("anthropic-beta")
                .map(|value| value.to_str().unwrap())
        );
        let mut markers = Vec::new();
        let mut collect = |holders: &Value| {
            for holder in holders.as_array().into_iter().flatten() {
                if let Some(marker) = holder.get("cache_control") {
                    markers.push(marker.clone());
                }
            }
        };
        collect(&body["system"]);
        collect(&body["tools"]);
        for message in body["messages"].as_array().unwrap() {
            collect(&message["content"]);
        }
        assert!(
            !markers.is_empty(),
            "Claude Code wrote no cache marker: {body}"
        );
        for marker in &markers {
            assert_eq!(marker, &json!({"type": "ephemeral", "ttl": "1h"}), "{body}");
        }
    }
}
