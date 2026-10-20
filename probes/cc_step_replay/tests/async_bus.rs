//! Full claim-check path over an isolated daemon and bus, with no production credentials.
use cortexkit_bus_testkit::{trust, BusOptions, BusServer, DaemonOptions, Module, PrivateDaemon};
use cortexkit_role_compaction_provider::{
    lineage::MessageRef,
    notice::{AdvanceNotice, ViewReady},
    view::{CompactionView, ViewRange},
};
use futures_util::StreamExt;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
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
/// Every log segment under the proof's private root: the gateway's (written to
/// `<state dir>/../logs`, a sibling of `AIPROXY_STATE_DIR`) and the provider's,
/// staged or fake. The gateway runs at `CK_LOG=debug`, where the NATS client's own
/// debug lines would fill any tail, so only lines at info and above are kept, plus
/// the gateway's debug record of each catalog request's exact bytes.
fn gateway_logs(root: &Path) -> String {
    let mut pending = vec![root.to_path_buf()];
    let mut result = String::new();
    while let Some(path) = pending.pop() {
        if path.is_dir() {
            if let Ok(entries) = std::fs::read_dir(&path) {
                pending.extend(entries.flatten().map(|entry| entry.path()));
            }
        } else if path.extension().is_some_and(|extension| extension == "log") {
            if let Ok(text) = std::fs::read_to_string(&path) {
                let kept: Vec<_> = text
                    .lines()
                    .filter(|line| {
                        line.contains("tool.catalog request")
                            || !(line.contains(" DEBUG ") || line.contains(" TRACE "))
                    })
                    .collect();
                result.push_str(&format!(
                    "\n{}:\n{}",
                    path.display(),
                    kept[kept.len().saturating_sub(80)..].join("\n")
                ));
            }
        }
    }
    result
}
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
    request_with_model(addr, root, "claude-sonnet-5").await
}
async fn request_with_model(addr: &str, root: &Path, model: &str) -> String {
    let body=json!({"model":model,"max_tokens":1000,"system":[{"type":"text","text":format!("Primary working directory: {}",root.display())}],"messages":[{"role":"user","content":"hello private bus"}]}).to_string();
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
    timeout(Duration::from_secs(120), check(false))
        .await
        .expect("private async gateway proof completed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the staged CK_MC_BIN/CK_MC_FIXTURE plus private daemon/bus binaries"]
async fn private_magic_context_uses_copied_fixture_and_async_bus() {
    timeout(Duration::from_secs(180), check(true))
        .await
        .expect("real Magic Context async proof completed");
}

fn staged_magic_context(root: &Path) -> Module {
    let binary = PathBuf::from(std::env::var_os("CK_MC_BIN").expect("CK_MC_BIN"));
    let fixture = PathBuf::from(std::env::var_os("CK_MC_FIXTURE").expect("CK_MC_FIXTURE"));
    const BINARY_SHA: &str = "08f6e159013320d531c8784ee3d2d45b8bfa34c658352e6ccc5db3406120a64c";
    const FIXTURE_SHA: &str = "f058171fe81bd7767abbca0f796f05e6f4c4f41a9c3e4f66d851a6d4a925e04b";
    assert_eq!(
        format!("{:x}", Sha256::digest(std::fs::read(&binary).unwrap())),
        BINARY_SHA
    );
    assert_eq!(
        format!("{:x}", Sha256::digest(std::fs::read(&fixture).unwrap())),
        FIXTURE_SHA
    );
    let program = root.join("ckdev-mc");
    let storage = root.join("magic-context");
    std::fs::create_dir_all(&storage).unwrap();
    std::fs::copy(&binary, &program).unwrap();
    // Only the private copy is ever supplied to Magic Context. The original is
    // read for its checksum and is never opened as a database by the fixture.
    let database = storage.join("context.db");
    std::fs::copy(&fixture, &database).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(std::fs::read(&database).unwrap())),
        FIXTURE_SHA
    );
    let mut module = Module::new("magic-context", program);
    module.env.insert(
        "MAGIC_CONTEXT_STORAGE_DIR".into(),
        storage.display().to_string(),
    );
    module
}

struct AbortTask(tokio::task::JoinHandle<()>);
impl Drop for AbortTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn check(real_mc: bool) {
    // Missing prerequisites are errors when explicitly running this proof. A skipped
    // fixture cannot be mistaken for evidence of the production gateway's bus path.
    let gateway = PathBuf::from(std::env::var_os("CK_THALAMUS_BIN").expect("CK_THALAMUS_BIN"));
    assert!(gateway.is_file());
    let root = tempfile::tempdir().unwrap();
    let mut provider = if real_mc {
        staged_magic_context(root.path())
    } else {
        let mut module = Module::new("magic-context", env!("CARGO_BIN_EXE_fake-async-provider"));
        module.env.insert(
            "ASYNC_FIXTURE_ROOT".into(),
            root.path().display().to_string(),
        );
        module
    };
    provider.reserved = true;
    let bus = BusServer::start(BusOptions::default()).await.unwrap();
    let evidence = root.path().join("core.json");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = listener.local_addr().unwrap();
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let seen = bodies.clone();
    let _upstream_task = AbortTask(tokio::spawn(async move {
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
    }));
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
        ("CK_LOG", "debug".into()),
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
    let mut view_events = observer
        .subscribe(format!(
            "ck.{acct}.event.magic-context.compaction.view_ready.v1"
        ))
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
            // A refused attach never installs the transform; name the refusal now
            // instead of waiting out the deadline.
            assert_ne!(
                s["attach_check"]["status"], "structural",
                "attach refused: {}",
                s["attach_check"]["detail"]
            );
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let addr = ready["bound_addr"].as_str().unwrap();
    let mut response = request(addr, root.path()).await;
    if real_mc {
        // Magic Context connects its compaction bus in the background after it
        // registers, and refuses Setup as `provider_busy` until then. The gateway
        // answers that turn with a retryable 503, which Claude Code retries. Only
        // that exact refusal is waited out; any other refusal fails below.
        const NOT_READY: &str = "provider_busy: Async compaction bus not ready";
        timeout(LIMIT, async {
            while !response.starts_with("HTTP/1.1 200")
                && status(&consumer, daemon.root()).await["transform"]["last_unavailable_reason"]
                    == NOT_READY
            {
                sleep(Duration::from_millis(100)).await;
                response = request(addr, root.path()).await;
            }
        })
        .await
        .expect("Magic Context's compaction bus became ready");
    }
    assert!(
        response.starts_with("HTTP/1.1 200"),
        "{response}\nstatus={}\n{}\n{}",
        status(&consumer, daemon.root()).await,
        gateway_logs(root.path()),
        daemon.log_text()
    );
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
    let context = async_nats::jetstream::new(observer.clone());
    let stream_name = context
        .stream_by_subject(event.subject.to_string())
        .await
        .unwrap();
    let stream = context.get_stream(stream_name).await.unwrap();
    let mut durable: async_nats::jetstream::consumer::PullConsumer = stream
        .get_consumer("m_thalamus")
        .await
        .expect("ck-bus must provision thalamus's durable");
    eprintln!(
        "private thalamus durable: {:?}",
        durable.info().await.unwrap()
    );
    if real_mc {
        check_real_view(&daemon, &mut view_events, addr, root.path(), &notice).await;
        consumer.close().await;
        return;
    }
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
    .unwrap_or_else(|error| {
        panic!(
            "view.get was not observed: {error}\n{}\n{}",
            gateway_logs(root.path()),
            daemon.log_text()
        )
    });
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
}

async fn check_real_view(
    daemon: &PrivateDaemon,
    events: &mut async_nats::Subscriber,
    addr: &str,
    root: &Path,
    notice: &AdvanceNotice,
) {
    // Magic Context answers compaction ops only to the runner that owns the
    // conversation, the gateway's reserved principal, so this probe cannot ride
    // for itself. A model change makes the gateway ride on the next request, and
    // Magic Context announces the view that ride publishes.
    let response = request_with_model(addr, root, "claude-haiku-4-5").await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let ready = timeout(LIMIT, async {
        loop {
            let event = events.next().await.unwrap();
            assert!(event.payload.is_empty());
            let headers: BTreeMap<_, _> = event
                .headers
                .as_ref()
                .unwrap()
                .iter()
                .map(|(k, v)| (k.to_string(), v[0].to_string()))
                .collect();
            let ready = ViewReady::from_headers(&headers).unwrap();
            if ready.session_ref == notice.session_ref {
                assert_eq!(headers["Nats-Msg-Id"], ready.message_id());
                break ready;
            }
        }
    })
    .await
    .unwrap_or_else(|error| {
        panic!(
            "no real view_ready for the gateway's session: {error}\n{}\n{}",
            gateway_logs(root),
            daemon.log_text()
        )
    });
    let database = daemon.data_home.join("cortexkit/thalamus/store.db");
    timeout(LIMIT, async {
        loop {
            assert!(request_with_model(addr, root, "claude-haiku-4-5")
                .await
                .starts_with("HTTP/1.1 200"));
            let applied = {
                use rusqlite::OptionalExtension;
                let connection = rusqlite::Connection::open_with_flags(
                    &database,
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                )
                .unwrap();
                connection
                    .query_row(
                        "SELECT version FROM runner_compaction_applied WHERE session=?1",
                        [&notice.session_ref],
                        |r| r.get::<_, String>(0),
                    )
                    .optional()
                    .unwrap()
            };
            if applied.is_some_and(|version| version.parse::<u64>().unwrap() >= ready.view_version)
            {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("gateway fetches and durably applies the real provider view");
}
