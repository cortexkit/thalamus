//! The tool gate record on the window's open and watch replies, against the real
//! runner and bridge: what it says, and that a watch answers at once when the session
//! ends, is retired or its launch is revoked, instead of after the long poll.
use super::*;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;

const WATCH_PROMPTLY: std::time::Duration = std::time::Duration::from_secs(5);

async fn call(url: &str, token: &str, method: &str, path: &str, body: Value) -> (u16, Value) {
    let address = url.strip_prefix("http://").unwrap();
    let stream = tokio::net::TcpStream::connect(address).await.unwrap();
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    let task = tokio::spawn(async move {
        let _ = connection.await;
    });
    let request = hyper::Request::builder()
        .method(method)
        .uri(path)
        .header("Host", address)
        .header("Authorization", format!("Bearer {token}"))
        .header("Content-Type", "application/json")
        .body(Full::new(Bytes::from(if method == "GET" {
            String::new()
        } else {
            body.to_string()
        })))
        .unwrap();
    let response = sender.send_request(request).await.unwrap();
    let status = response.status().as_u16();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    task.abort();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

struct Gate {
    f: Fixture,
    session_ref: String,
    native: String,
    bridge: crate::bridge::Bridge,
    launch: crate::bridge::Launch,
}

/// An admitted runner session whose launch the plugin has checked in with.
async fn admitted() -> Gate {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "tool-gate"))
        .await
        .unwrap();
    let session_ref = owner().session_ref().unwrap();
    let bridge = crate::bridge::Bridge::with_shim_store_for_tests(
        Arc::new(crate::health::Health::default()),
        f.store.clone(),
    )
    .unwrap();
    bridge.set_runner(&f.runner);
    let launch = bridge.launch().unwrap();
    launch.set_runner_session(Some(&session_ref));
    // The launch is admitted for the native session the runner's record is bound to,
    // as the private host's plugin is.
    let native = f
        .runner
        .session(&session_ref)
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .native_id
        .0;
    let (status, reply) = call(&bridge.url, &launch.token, "POST", "/bridge/v2/admit",
        json!({"protocol_version":2,"request_id":uuid::Uuid::new_v4().to_string(),"session_id":native,
            "plugin_version":"0.1.0","bridge_protocols":crate::bridge::bridge_protocols(),"opencode_version":crate::lanes::VERSION,"capabilities":crate::lanes::capabilities(false)})).await;
    assert_eq!(
        (status, &reply["decision"]),
        (200, &json!("allow")),
        "{reply}"
    );
    Gate {
        f,
        session_ref,
        native,
        bridge,
        launch,
    }
}

impl Gate {
    async fn open(&self) -> Value {
        let (status, reply) = call(&self.bridge.url, &self.launch.token, "POST", "/bridge/v4/shim/open",
            json!({"protocol_version":4,"request_id":uuid::Uuid::new_v4().to_string(),"session_id":self.native})).await;
        assert_eq!(status, 200, "{reply}");
        reply
    }
    fn watch(&self, after: u64) -> impl std::future::Future<Output = (u16, Value)> + 'static {
        let path = format!(
            "/bridge/v4/shim/watch?protocol_version=4&request_id={}&session_id={}&session={}&after_seq={after}",
            uuid::Uuid::new_v4(),
            self.native,
            self.native
        );
        let (url, token) = (self.bridge.url.clone(), self.launch.token.clone());
        async move { call(&url, &token, "GET", &path, Value::Null).await }
    }
    fn change_record(&self, change: impl FnOnce(&mut SessionRecord)) {
        let mut session = self.f.runner.session(&self.session_ref).unwrap().unwrap();
        change(&mut session);
        self.f
            .runner
            .store
            .write(&self.session_ref, |tx| tx.put_session(&session, 1))
            .unwrap();
    }
}

fn assert_record(gate: &Value, native: &str, active: bool, serving: &str) {
    assert_eq!(gate["schema"], 1, "{gate}");
    assert!(
        uuid::Uuid::parse_str(gate["launch_epoch"].as_str().unwrap()).is_ok(),
        "{gate}"
    );
    assert!(gate["revision"].as_u64().is_some_and(|r| r >= 1), "{gate}");
    assert_eq!(gate["session_id"], native, "{gate}");
    assert_eq!(gate["active"], active, "{gate}");
    assert_eq!(gate["recorded"], active, "{gate}");
    assert_eq!(gate["serving"], serving, "{gate}");
    assert_eq!(gate.as_object().unwrap().len(), 7, "{gate}");
    assert!(gate.to_string().len() <= 4096, "{gate}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_carries_a_live_constant_size_tool_gate_record() {
    let g = admitted().await;
    let opened = g.open().await;
    assert_record(&opened["tool_gate"], &g.native, true, "live");
    // Repeating the open publishes the same facts under the same revision.
    let again = g.open().await;
    assert_eq!(again["tool_gate"], opened["tool_gate"]);
    // The record does not grow with the conversation: it names no message or tool.
    assert!(
        opened["tool_gate"].to_string().len() < 300,
        "{}",
        opened["tool_gate"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parking_revokes_the_tool_gate_and_relaunch_open_restores_it() {
    let g = admitted().await;
    g.f.host.answer(&g.f.host.only(), "done", None);
    g.f.observe(&g.session_ref).await;
    let opened = g.open().await;
    let watching = tokio::spawn(g.watch(opened["seq"].as_u64().unwrap()));
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    g.f.clock.fetch_add(60_001, Ordering::SeqCst);
    g.f.runner.sweep().await;
    let (status, pushed) = tokio::time::timeout(WATCH_PROMPTLY, watching)
        .await
        .expect("parking did not revoke a waiting tool-gate watch")
        .unwrap();
    assert_eq!(status, 200);
    assert_record(&pushed["tool_gate"], &g.native, true, "parked");
    let parked = g.open().await;
    assert_record(&parked["tool_gate"], &g.native, true, "parked");
    assert_eq!(g.f.host.launches.lock().unwrap().len(), 1);
    g.f.call(&owner(), "session.send", send("resume", "resume"))
        .await
        .unwrap();
    let resumed = g.f.runner.session(&g.session_ref).unwrap().unwrap();
    assert!(!resumed.parked);
    assert_eq!(resumed.host.unwrap().native_id.0, g.native);
    assert_eq!(g.f.host.launches.lock().unwrap().len(), 2);
    let live = g.open().await;
    assert_record(&live["tool_gate"], &g.native, true, "live");
    assert!(live["tool_gate"]["revision"].as_u64() > parked["tool_gate"]["revision"].as_u64());
    assert!(live["tool_gate"].to_string().len() < 300);
    assert!(parked["tool_gate"].to_string().len() < 300);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watch_publishes_an_ended_session_at_once() {
    let g = admitted().await;
    let opened = g.open().await;
    let seq = opened["seq"].as_u64().unwrap();
    let watching = tokio::spawn(g.watch(seq));
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    g.change_record(|session| session.ended_reason = Some("session_gone".into()));
    let (status, reply) = tokio::time::timeout(WATCH_PROMPTLY, watching)
        .await
        .expect("the watch waited out its long poll after the session ended")
        .unwrap();
    assert_eq!(status, 200, "{reply}");
    assert_record(&reply["tool_gate"], &g.native, true, "ended");
    assert!(
        reply["tool_gate"]["revision"].as_u64() > opened["tool_gate"]["revision"].as_u64(),
        "an ended session kept the live record's revision"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watch_publishes_a_retired_session_at_once() {
    let g = admitted().await;
    let opened = g.open().await;
    let watching = tokio::spawn(g.watch(opened["seq"].as_u64().unwrap()));
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    g.change_record(|session| session.expired_at = Some(1));
    let (_, reply) = tokio::time::timeout(WATCH_PROMPTLY, watching)
        .await
        .expect("the watch waited out its long poll after retirement")
        .unwrap();
    // A retired lifetime is published as such, or the watch fails, which the plugin
    // treats as no record; it never stays live.
    if reply["accepted"] != false {
        assert_record(&reply["tool_gate"], &g.native, true, "retired");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revoking_the_launch_answers_a_pending_watch_with_the_denial() {
    let g = admitted().await;
    let opened = g.open().await;
    let watching = tokio::spawn(g.watch(opened["seq"].as_u64().unwrap()));
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    g.launch.revoke();
    let (status, reply) = tokio::time::timeout(WATCH_PROMPTLY, watching)
        .await
        .expect("a revocation waited out the watch's long poll")
        .unwrap();
    assert_eq!(status, 200, "{reply}");
    assert_record(&reply["tool_gate"], &g.native, false, "live");
    assert_eq!(
        reply["seq"], opened["seq"],
        "the denial invented a window change"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_sink_is_reported_before_the_lifetime_fence() {
    let g = admitted().await;
    // A launch with a native lane, admitted for the same session but never attached
    // to the runner's host session, whose runner record has ended.
    let ledger_root = tempfile::tempdir().unwrap();
    let (_, ledger) = crate::tests::open(&ledger_root.path().join("ledger.db"));
    let lane = crate::native_tools::Lane::freeze(
        crate::native_tools::tests::FakeAft::new(1000),
        ledger,
        crate::native_tools::tests::scope(),
        &crate::native_tools::tests::selections(),
        None,
    )
    .await
    .unwrap();
    let launch = g.bridge.launch_with_native_tools(Some(lane)).unwrap();
    launch.set_runner_session(Some(&g.session_ref));
    let (_, reply) = call(&g.bridge.url, &launch.token, "POST", "/bridge/v2/admit",
        json!({"protocol_version":2,"request_id":uuid::Uuid::new_v4().to_string(),"session_id":g.native,
            "plugin_version":"0.1.0","bridge_protocols":crate::bridge::bridge_protocols(),"opencode_version":crate::lanes::VERSION,"capabilities":crate::lanes::capabilities(true)})).await;
    assert_eq!(reply["decision"], "allow", "{reply}");
    g.change_record(|session| session.ended_reason = Some("session_gone".into()));
    let (status, reply) = call(&g.bridge.url, &launch.token, "POST", "/bridge/v2/native-tools/execute",
        json!({"protocol_version":2,"request_id":uuid::Uuid::new_v4().to_string(),"session_id":g.native,
            "tool":"read","call_id":"call_unattached","args":{}})).await;
    assert_eq!(
        (status, reply),
        (409, json!({"error":"session_not_attached"}))
    );
}
