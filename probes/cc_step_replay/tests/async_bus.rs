//! Full claim-check path over an isolated daemon and bus, with no production credentials.
use cortexkit_bus_testkit::{trust, BusOptions, BusServer, DaemonOptions, Module, PrivateDaemon};
use cortexkit_role_compaction_provider::{
    lineage::MessageRef,
    notice::{AdvanceNotice, ViewReady},
    view::{CompactionView, ViewRange},
};
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use subc_client_rs::{CallOptions, ConsumerIdentity, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};

const LIMIT: Duration = Duration::from_secs(60);
async fn wait_file(path: &Path) -> Value {
    timeout(LIMIT, async {
        loop {
            if let Ok(bytes) = std::fs::read(path) {
                if let Ok(value) = serde_json::from_slice(&bytes) {
                    return value;
                }
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}
async fn status(consumer: &SubcConsumer, root: &Path) -> Value {
    let bytes = consumer
        .call(
            RouteTarget::ManagementSurface {
                module_id: "thalamus".into(),
            },
            BindIdentity::new(root, "runner", "private-replay"),
            json!({"method":"proxy.status"}).to_string().into_bytes(),
            CallOptions::default(),
        )
        .await
        .unwrap();
    serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone()
}
async fn request(addr: &str, root: &Path) -> String {
    let body=json!({"model":"claude-sonnet-5","max_tokens":1000,"system":[{"type":"text","text":format!("Primary working directory: {}",root.display())}],"messages":[{"role":"user","content":"hello private bus"}]}).to_string();
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(format!("POST /v1/messages HTTP/1.1\r\nHost: api.anthropic.com\r\nX-Claude-Code-Session-Id: bus-session\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    String::from_utf8(response).unwrap()
}
async fn observer(
    bus: &BusServer,
    daemon: &PrivateDaemon,
    evidence: &Path,
) -> (async_nats::Client, String) {
    let core = wait_file(evidence).await;
    let consumer = SubcConsumer::connect(&daemon.connection_file, ConsumerOptions::default())
        .await
        .unwrap();
    let options = CallOptions {
        consumer_identity: Some(ConsumerIdentity {
            module_id: "prefrontal-core".into(),
            launch_nonce: core["consumer_identity"]["launch_nonce"]
                .as_str()
                .unwrap()
                .into(),
        }),
        timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let credential = timeout(LIMIT, async {
        loop {
            if let Ok(bytes) = consumer
                .call(
                    RouteTarget::ManagementSurface {
                        module_id: "ckbus".into(),
                    },
                    BindIdentity::new(daemon.root(), "private-bus-smoke", "observer"),
                    json!({"method":"ckbus.credential","params":{}})
                        .to_string()
                        .into_bytes(),
                    options.clone(),
                )
                .await
            {
                let value: Value = serde_json::from_slice(&bytes).unwrap();
                if value["result"]["jwt"].is_string() {
                    break value["result"].clone();
                }
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let key = nkeys::KeyPair::new_user();
    let jwt = bus.trust.user_jwt(
        &trust::box_root_id(),
        credential["account_public"].as_str().unwrap(),
        &key,
        trust::unix_now() - 60,
    );
    let client = async_nats::ConnectOptions::with_jwt(jwt, move |nonce| {
        let signature = key.sign(&nonce);
        async move { signature.map_err(async_nats::AuthError::new) }
    })
    .connect(&bus.url)
    .await
    .unwrap();
    (client, credential["acct"].as_str().unwrap().into())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires CK_SUBC_BIN, CK_BUS_BIN, CK_THALAMUS_BIN and private NATS; see README"]
async fn private_async_gateway_fetches_and_applies_view_ready() {
    timeout(Duration::from_secs(120), check())
        .await
        .expect("private async gateway proof completed");
}
async fn check() {
    // Missing prerequisites are errors when explicitly running this proof. A skipped
    // fixture cannot be mistaken for evidence of the production gateway's bus path.
    let gateway = PathBuf::from(std::env::var_os("CK_THALAMUS_BIN").expect("CK_THALAMUS_BIN"));
    assert!(gateway.is_file());
    let bus = BusServer::start(BusOptions::default()).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let evidence = root.path().join("core.json");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = listener.local_addr().unwrap();
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let seen = bodies.clone();
    let upstream_task = tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let seen = seen.clone();
            tokio::spawn(async move {
                let mut bytes = Vec::new();
                let (end, length) = loop {
                    let mut chunk = [0u8; 4096];
                    let n = stream.read(&mut chunk).await.unwrap();
                    assert!(n > 0);
                    bytes.extend_from_slice(&chunk[..n]);
                    if let Some(end) = bytes.windows(4).position(|s| s == b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&bytes[..end]).to_ascii_lowercase();
                        let length = head
                            .lines()
                            .find_map(|line| line.strip_prefix("content-length:"))
                            .unwrap()
                            .trim()
                            .parse::<usize>()
                            .unwrap();
                        break (end + 4, length);
                    }
                };
                while bytes.len() < end + length {
                    let mut chunk = [0u8; 4096];
                    let n = stream.read(&mut chunk).await.unwrap();
                    assert!(n > 0);
                    bytes.extend_from_slice(&chunk[..n]);
                }
                seen.lock().unwrap().push(bytes[end..end + length].to_vec());
                let response="event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":1,\"output_tokens\":0}}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n";
                stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",response.len()).as_bytes()).await.unwrap();
            });
        }
    });
    let mut provider = Module::new("magic-context", env!("CARGO_BIN_EXE_fake-async-provider"));
    provider.env.insert(
        "ASYNC_FIXTURE_ROOT".into(),
        root.path().display().to_string(),
    );
    let mut gateway = Module::new("thalamus", gateway);
    gateway.reserved = true;
    for (key, value) in [
        ("AIPROXY_LISTEN", "127.0.0.1:0".into()),
        (
            "AIPROXY_STATE_DIR",
            root.path().join("state").display().to_string(),
        ),
        ("AIPROXY_TRANSFORM_TARGET", "magic-context".into()),
        ("AIPROXY_UPSTREAM_HTTP", upstream.to_string()),
    ] {
        gateway.env.insert(key.into(), value);
    }
    let mut core = Module::new("prefrontal-core", env!("CARGO_BIN_EXE_scope-owner-fixture"));
    core.reserved = true;
    core.env
        .insert("FIXTURE_EVIDENCE".into(), evidence.display().to_string());
    let daemon = PrivateDaemon::start(
        &bus,
        DaemonOptions {
            modules: vec![provider, gateway, core],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let (observer, acct) = observer(&bus, &daemon, &evidence).await;
    let mut notices = observer
        .subscribe(format!("ck.{acct}.event.thalamus.compaction.advanced.v1"))
        .await
        .unwrap();
    observer.flush().await.unwrap();
    let consumer = SubcConsumer::connect(&daemon.connection_file, ConsumerOptions::default())
        .await
        .unwrap();
    let ready = timeout(LIMIT, async {
        loop {
            let s = status(&consumer, daemon.root()).await;
            if s["transform_installed"] == true {
                break s;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let addr = ready["bound_addr"].as_str().unwrap();
    assert!(request(addr, root.path()).await.starts_with("HTTP/1.1 200"));
    let event = timeout(LIMIT, notices.next()).await.unwrap().unwrap();
    assert!(event.payload.is_empty());
    let headers: BTreeMap<_, _> = event
        .headers
        .as_ref()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.to_string(), v[0].to_string()))
        .collect();
    let notice = AdvanceNotice::from_headers(&headers).unwrap();
    assert_eq!(headers["Nats-Msg-Id"], notice.message_id());
    assert_eq!(headers["Ck-Content-Digest"], notice.digest());
    let setup = wait_file(&root.path().join("setup.json")).await;
    let view = CompactionView::new(
        &notice.session_ref,
        1,
        &notice.lineage_id,
        serde_json::from_value::<MessageRef>(setup["newest"].clone()).unwrap(),
        vec![ViewRange::replace(
            0,
            1,
            r#"[{"role":"user","content":"private compact head"}]"#,
        )],
    );
    std::fs::write(
        root.path().join("view.json"),
        serde_json::to_vec(&view).unwrap(),
    )
    .unwrap();
    let ready = ViewReady::for_view(&view);
    let mut headers = async_nats::HeaderMap::new();
    for (k, v) in ready.to_headers() {
        headers.insert(k.as_str(), v.as_str());
    }
    headers.insert("Nats-Msg-Id", ready.message_id());
    headers.insert("Ck-Content-Digest", view.digest.clone());
    async_nats::jetstream::new(observer)
        .publish_with_headers(
            format!("ck.{acct}.event.magic-context.compaction.view_ready.v1"),
            headers,
            Vec::new().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    timeout(LIMIT, async {
        while !root.path().join("fetched").is_file() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    // view.get runs before the consumer commits intake. Retry until a later request
    // observes that durable boundary, not merely the provider's fetch receipt.
    timeout(LIMIT, async {
        loop {
            assert!(request(addr, root.path()).await.starts_with("HTTP/1.1 200"));
            if bodies
                .lock()
                .unwrap()
                .last()
                .is_some_and(|b| String::from_utf8_lossy(b).contains("private compact head"))
            {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert!(String::from_utf8_lossy(&bodies.lock().unwrap()[0]).contains("§1§"));
    consumer.close().await;
    upstream_task.abort();
}
