//! Full claim-check path over an isolated daemon and bus, with no production credentials.
use cortexkit_bus_testkit::{trust, BusOptions, BusServer, DaemonOptions, Module, PrivateDaemon};
use cortexkit_role_compaction_provider::{
    lineage::MessageRef,
    notice::{AdvanceNotice, ViewReady},
    view::{CompactionView, ViewRange},
};
use futures_util::{Stream, StreamExt};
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
/// The gateway's context window in the real Magic Context proof.
const REAL_VIEW_WINDOW_TOKENS: u64 = 40_000;
/// Every log segment under the proof's private root: the gateway's (written to
/// `<state dir>/../logs`, a sibling of `AIPROXY_STATE_DIR`) and the provider's,
/// staged or fake. The gateway runs at `CK_LOG=debug`, where the NATS client's own
/// debug lines would fill any tail, so only lines at info and above are kept, plus
/// the gateway's debug record of each catalog request's exact bytes.
fn gateway_logs(root: &Path) -> String {
    log_tails(root, false, 80)
}
/// The log segments under `root`. `everything` keeps debug lines too; `lines` is
/// how many of the last kept lines each segment contributes.
fn log_tails(root: &Path, everything: bool, lines: usize) -> String {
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
                        everything
                            || line.contains("tool.catalog request")
                            || !(line.contains(" DEBUG ") || line.contains(" TRACE "))
                    })
                    .collect();
                result.push_str(&format!(
                    "\n{}:\n{}",
                    path.display(),
                    kept[kept.len().saturating_sub(lines)..].join("\n")
                ));
            }
        }
    }
    result
}
/// Everything a failed step should print: the gateway's segments under the
/// proof's root, the provider's own segments (a supervised module logs under
/// `<daemon data home>/cortexkit/<module id>/logs`, which the daemon deletes when
/// it stops), and the daemon's log with the modules' stderr.
fn proof_logs(root: &Path, daemon: &PrivateDaemon) -> String {
    format!(
        "{}\n\nmagic-context segments:{}\n\ndaemon:\n{}",
        gateway_logs(root),
        log_tails(&daemon.data_home.join("cortexkit/magic-context"), true, 400),
        daemon.log_text()
    )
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
    request_messages(
        addr,
        root,
        model,
        &json!([{"role":"user","content":"hello private bus"}]),
    )
    .await
}
async fn request_messages(addr: &str, root: &Path, model: &str, messages: &Value) -> String {
    request_raw_messages(addr, root, model, &messages.to_string()).await
}
async fn request_raw_messages(addr: &str, root: &Path, model: &str, messages: &str) -> String {
    let mut body=json!({"model":model,"max_tokens":1000,"system":[{"type":"text","text":format!("Primary working directory: {}",root.display())}]}).to_string();
    body.pop();
    body.push_str(&format!(",\"messages\":{messages}}}"));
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
    timeout(Duration::from_secs(120), check(false, false))
        .await
        .expect("private async gateway proof completed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the staged CK_MC_BIN/CK_MC_FIXTURE plus private daemon/bus binaries"]
async fn private_magic_context_uses_copied_fixture_and_async_bus() {
    timeout(Duration::from_secs(180), check(true, false))
        .await
        .expect("real Magic Context async proof completed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires staged stack 24 MC, private daemon/bus and a replay-harness gateway"]
async fn private_magic_context_catches_up_drop_before_advance_notice() {
    timeout(Duration::from_secs(180), check(true, true))
        .await
        .expect("unknown-tag catch-up proof completed");
}

/// Where the staged Magic Context keeps its storage for this test process.
fn kept_storage(root: &Path) -> PathBuf {
    std::env::temp_dir().join(format!(
        "ck-async-bus-proof-{}-{}/magic-context",
        std::process::id(),
        root.file_name().unwrap().to_string_lossy()
    ))
}

fn staged_magic_context(root: &Path) -> Module {
    let binary = PathBuf::from(std::env::var_os("CK_MC_BIN").expect("CK_MC_BIN"));
    let fixture = PathBuf::from(std::env::var_os("CK_MC_FIXTURE").expect("CK_MC_FIXTURE"));
    // Magic Context test build ckdev-mc.b2bc512a (stack 24) and its
    // ckdev-mc.b2bc512a.context-v102.db fixture. This build is the first that, when a
    // drop names a tag Magic Context hasn't read yet, reads the conversation again
    // before answering, so the held-notice scenario needs at least this build.
    const BINARY_SHA: &str = "8eeeaae339d2db3d1942f5b6b151ba9735a9b202cb59a598a99f41104ff9bfdc";
    const FIXTURE_SHA: &str = "c84e26b0d4e394dcc2288dc9290539633e890c0c564bd7dba7309d5e5edd2060";
    assert_eq!(
        format!("{:x}", Sha256::digest(std::fs::read(&binary).unwrap())),
        BINARY_SHA
    );
    assert_eq!(
        format!("{:x}", Sha256::digest(std::fs::read(&fixture).unwrap())),
        FIXTURE_SHA
    );
    let program = root.join("ckdev-mc");
    // Magic Context's storage lives outside the proof's temporary root, so a
    // failed run leaves it to inspect; a passing run removes it.
    let storage = kept_storage(root);
    let _ = std::fs::remove_dir_all(&storage);
    std::fs::create_dir_all(&storage).unwrap();
    eprintln!("Magic Context storage: {}", storage.display());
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
    module.env.insert("CK_LOG".into(), "debug".into());
    module
}

struct AbortTask(tokio::task::JoinHandle<()>);
impl Drop for AbortTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn check(real_mc: bool, hold_notice: bool) {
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
    if real_mc {
        // A small window lets a short conversation reach Magic Context's execute
        // threshold (65% of the window), where it applies queued ctx_reduce drops.
        gateway.env.insert(
            "AIPROXY_CONTEXT_LIMIT_TOKENS".into(),
            REAL_VIEW_WINDOW_TOKENS.to_string(),
        );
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
        .subscribe(format!("ck.{acct}.event.magic-context.>"))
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
        // registers, and refuses Setup as provider_busy with its own code
        // bus_not_ready until then. ck-bus itself can take a further bootstrap
        // period when its first attempt races the private signer's registration.
        // The gateway answers that turn with a retryable 503, which Claude Code
        // retries. Only that typed refusal is waited out, read from the gateway's
        // status rather than from Magic Context's reason text; any other refusal
        // fails below.
        timeout(LIMIT, async {
            while !response.starts_with("HTTP/1.1 200")
                && status(&consumer, daemon.root()).await["cc_step"]["last_setup_refusal"]
                    == json!({"code": "provider_busy", "provider_code": "bus_not_ready"})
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
        "{response}\nstatus={}\n{}",
        status(&consumer, daemon.root()).await,
        proof_logs(root.path(), &daemon)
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
        check_real_view(
            &daemon,
            &consumer,
            &mut view_events,
            addr,
            root.path(),
            RealViewScenario {
                notice: &notice,
                hold_notice,
                notices: &mut notices,
            },
            &bodies,
        )
        .await;
        consumer.close().await;
        let _ = std::fs::remove_dir_all(kept_storage(root.path()).parent().unwrap());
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
            "view.get was not observed: {error}\n{}",
            proof_logs(root.path(), &daemon)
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

/// A conversation that extends the first request's single message, with three
/// large user messages so it reaches Magic Context's execute threshold in the
/// proof's small window while its oldest large message is outside the protected
/// tail Magic Context never drops.
fn long_conversation() -> Value {
    let large = |label: &str| format!("{label}: {}", "context to reduce. ".repeat(1_900));
    json!([
        {"role":"user","content":"hello private bus"},
        {"role":"assistant","content":"first answer"},
        {"role":"user","content":large("oldest")},
        {"role":"assistant","content":"second answer"},
        {"role":"user","content":large("middle")},
        {"role":"assistant","content":"third answer"},
        {"role":"user","content":large("newest")},
        {"role":"assistant","content":"fourth answer"},
        {"role":"user","content":"next"}
    ])
}

/// The admission tag the gateway rendered on the message beginning with `label`,
/// read from the body it forwarded (`"§<n>§ <text>"`).
fn tag_of(body: &[u8], label: &str) -> Option<u64> {
    let text = String::from_utf8_lossy(body);
    let at = text.find(&format!("§ {label}: "))?;
    let head = &text[..at];
    let start = head.rfind('§')? + '§'.len_utf8();
    head[start..].parse().ok()
}

const SIGNED_REASONING: &str = r#"{ "signature" : "signed\u002freplay==", "type":"thinking", "thinking" : "retain \u006d e exactly" }"#;

fn signed_conversation() -> String {
    let mut conversation = long_conversation();
    conversation[7]["content"] =
        json!(["SIGNED_REASONING", {"type":"text","text":"fourth answer"}]);
    conversation
        .to_string()
        .replace("\"SIGNED_REASONING\"", SIGNED_REASONING)
}

async fn advance_control(
    consumer: &SubcConsumer,
    root: &Path,
    reference: &str,
    action: &str,
) -> Value {
    let bytes = consumer.call(
        RouteTarget::ManagementSurface { module_id: "thalamus".into() },
        BindIdentity::new(root, "runner", "private-replay"),
        json!({"method":"replay.advance_notices","params":{"session_ref":reference,"action":action}}).to_string().into_bytes(),
        CallOptions::default(),
    ).await.expect("replay-harness notice control must be compiled into this gateway");
    let reply: Value = serde_json::from_slice(&bytes).unwrap();
    assert!(reply["result"]["held"].is_boolean(), "{reply}");
    reply["result"].clone()
}

async fn ctx_reduce(consumer: &SubcConsumer, root: &Path, tag: u64) -> Value {
    // This is Claude Code's MCP tool-provider route and named-request envelope,
    // not a compaction-provider management operation or a fake provider call.
    let bytes = consumer
        .call(
            RouteTarget::ToolProvider {
                module_id: "magic-context".into(),
            },
            BindIdentity::new(root.canonicalize().unwrap(), "claude-code", "bus-session"),
            json!({"name":"ctx_reduce","arguments":{"drop":tag.to_string()}})
                .to_string()
                .into_bytes(),
            CallOptions {
                timeout: Duration::from_secs(10),
                role_versions: Some(
                    [("tool-provider".into(), "v1".into())]
                        .into_iter()
                        .collect(),
                ),
                ..Default::default()
            },
        )
        .await
        .expect("ctx_reduce tool call answered");
    serde_json::from_slice(&bytes).unwrap()
}

#[derive(Debug, PartialEq)]
enum DropAnswer {
    Accepted,
    Retry,
}

fn drop_answer(reply: &Value) -> DropAnswer {
    let envelope = reply.to_string().to_ascii_lowercase();
    let text = reply["content"]
        .as_array()
        .expect("MCP content")
        .iter()
        .filter_map(|block| block["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n")
        .to_ascii_lowercase();
    assert!(
        !envelope.contains("not found")
            && !envelope.contains("not_found")
            && !envelope.contains("not-found"),
        "unknown tag refused as not found: {reply}"
    );
    if reply["isError"] != true && text.contains("1 tag stamped") {
        DropAnswer::Accepted
    } else {
        assert!(
            text.contains("try again"),
            "drop was neither accepted nor retryable: {reply}"
        );
        DropAnswer::Retry
    }
}

fn assert_retained_reasoning(body: &[u8]) {
    let text = std::str::from_utf8(body).unwrap();
    assert_eq!(
        text.matches(SIGNED_REASONING).count(),
        1,
        "retained signed reasoning bytes changed"
    );
}

struct RealViewScenario<'a> {
    notice: &'a AdvanceNotice,
    hold_notice: bool,
    notices: &'a mut async_nats::Subscriber,
}

fn notice_from_event(event: async_nats::Message) -> AdvanceNotice {
    assert!(event.payload.is_empty());
    let headers: BTreeMap<_, _> = event
        .headers
        .as_ref()
        .unwrap()
        .iter()
        .map(|(key, values)| (key.to_string(), values[0].to_string()))
        .collect();
    let notice = AdvanceNotice::from_headers(&headers).unwrap();
    assert_eq!(headers["Nats-Msg-Id"], notice.message_id());
    assert_eq!(headers["Ck-Content-Digest"], notice.digest());
    notice
}

fn notice_summary(notice: &AdvanceNotice) -> Value {
    json!({"event_id":notice.message_id(),"seq":notice.seq,"through_ordinal":notice.through_ordinal,
        "session_ref":notice.session_ref,"lineage_id":notice.lineage_id})
}

fn durable_outbox(database: &Path, reference: &str) -> Value {
    let read = || -> Result<Value, Box<dyn std::error::Error>> {
        let mut connection = rusqlite::Connection::open_with_flags(
            database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;
        let transaction = connection.transaction()?;
        let seq: String = transaction.query_row(
            "SELECT seq FROM runner_compaction_state WHERE session=?1",
            [reference],
            |row| row.get(0),
        )?;
        let mut query = transaction.prepare(
            "SELECT headers FROM runner_compaction_notice WHERE session=?1 ORDER BY rowid",
        )?;
        let headers = query.query_map([reference], |row| row.get::<_, String>(0))?;
        let mut pending = Vec::new();
        for headers in headers {
            let headers: BTreeMap<String, String> = serde_json::from_str(&headers?)?;
            let notice = AdvanceNotice::from_headers(&headers)
                .map_err(|error| format!("invalid durable notice: {}", error.name()))?;
            pending.push(notice_summary(&notice));
        }
        Ok(json!({"session_ref":reference,"recorded_seq":seq.parse::<u64>()?,"pending":pending}))
    };
    read().unwrap_or_else(|error| json!({"session_ref":reference,"read_error":error.to_string()}))
}

struct NoticeBoundary<'a> {
    initial: &'a AdvanceNotice,
    recorded_seq: u64,
}

impl NoticeBoundary<'_> {
    fn is_pre_hold(&self, notice: &AdvanceNotice) -> bool {
        notice.session_ref == self.initial.session_ref
            && notice.lineage_id == self.initial.lineage_id
            && notice.seq <= self.recorded_seq
            && notice.through_ordinal <= self.initial.through_ordinal
    }
}

async fn next_after_hold(
    notices: &mut (impl Stream<Item = AdvanceNotice> + Unpin),
    boundary: &NoticeBoundary<'_>,
) -> Option<AdvanceNotice> {
    while let Some(notice) = notices.next().await {
        if boundary.is_pre_hold(&notice) {
            eprintln!("buffered pre-hold advance: {}", notice_summary(&notice));
            continue;
        }
        return Some(notice);
    }
    None
}

async fn assert_advance_held(
    notices: &mut async_nats::Subscriber,
    boundary: &NoticeBoundary<'_>,
    database: &Path,
) {
    let mut notices = notices.map(notice_from_event);
    // A single deadline covers draining old deliveries and watching for a leak;
    // receiving a stale notice must not restart or shorten the 150 ms window.
    match timeout(
        Duration::from_millis(150),
        next_after_hold(&mut notices, boundary),
    )
    .await
    {
        Err(_) => {}
        Ok(Some(escaped)) => panic!(
            "advance escaped while held: notice={} pre_hold_seq={} durable_outbox={}",
            notice_summary(&escaped),
            boundary.recorded_seq,
            durable_outbox(database, &boundary.initial.session_ref)
        ),
        Ok(None) => panic!(
            "advance subscriber closed while held: durable_outbox={}",
            durable_outbox(database, &boundary.initial.session_ref)
        ),
    }
}

fn test_notice(seq: u64, through_ordinal: u64) -> AdvanceNotice {
    AdvanceNotice::new(
        "a".repeat(32),
        seq,
        "lineage",
        through_ordinal,
        "b".repeat(64),
        100,
        "claude-sonnet-5",
    )
}

#[tokio::test]
async fn held_notice_filter_ignores_buffered_initial_advances_but_keeps_new_turn() {
    let initial = test_notice(1, 0);
    let boundary = NoticeBoundary {
        initial: &initial,
        recorded_seq: 2,
    };
    let mut notices = futures_util::stream::iter([test_notice(2, 0), test_notice(3, 8)]);
    let next = next_after_hold(&mut notices, &boundary).await.unwrap();
    assert_eq!(
        next.seq, 3,
        "the second initial advance was published before hold"
    );
    assert_eq!(next.through_ordinal, 8);
}

#[test]
fn held_notice_filter_never_discards_a_post_hold_sequence_or_new_ordinal() {
    let initial = test_notice(1, 0);
    let boundary = NoticeBoundary {
        initial: &initial,
        recorded_seq: 2,
    };
    assert!(boundary.is_pre_hold(&test_notice(2, 0)));
    assert!(
        !boundary.is_pre_hold(&test_notice(3, 0)),
        "a post-hold sequence must escape the filter even at the old ordinal"
    );
    assert!(
        !boundary.is_pre_hold(&test_notice(2, 8)),
        "a held-turn ordinal must escape the filter even with an old sequence"
    );
    let mut foreign = test_notice(1, 0);
    foreign.session_ref = "c".repeat(32);
    assert!(!boundary.is_pre_hold(&foreign));
    foreign.session_ref.clone_from(&initial.session_ref);
    foreign.lineage_id = "other-lineage".into();
    assert!(!boundary.is_pre_hold(&foreign));
}

#[tokio::test]
async fn held_notice_filter_waits_the_same_window_after_stale_deliveries() {
    let initial = test_notice(1, 0);
    let boundary = NoticeBoundary {
        initial: &initial,
        recorded_seq: 2,
    };
    let mut notices =
        futures_util::stream::iter([test_notice(2, 0)]).chain(futures_util::stream::pending());
    assert!(timeout(
        Duration::from_millis(150),
        next_after_hold(&mut notices, &boundary)
    )
    .await
    .is_err());
}

#[test]
fn durable_outbox_diagnostics_include_sequence_and_pending_notice_identity() {
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("outbox.db");
    let connection = rusqlite::Connection::open(&database).unwrap();
    connection.execute_batch("CREATE TABLE runner_compaction_state (session TEXT, seq TEXT); CREATE TABLE runner_compaction_notice (session TEXT, seq TEXT, headers TEXT);").unwrap();
    let notice = test_notice(3, 8);
    connection
        .execute(
            "INSERT INTO runner_compaction_state VALUES (?1,'3')",
            [&notice.session_ref],
        )
        .unwrap();
    connection
        .execute(
            "INSERT INTO runner_compaction_notice VALUES (?1,'3',?2)",
            rusqlite::params![
                notice.session_ref,
                serde_json::to_string(&notice.to_headers()).unwrap()
            ],
        )
        .unwrap();
    let state = durable_outbox(&database, &notice.session_ref);
    assert_eq!(state["recorded_seq"], 3);
    assert_eq!(state["pending"][0]["event_id"], notice.message_id());
    assert_eq!(state["pending"][0]["seq"], 3);
    assert_eq!(state["pending"][0]["through_ordinal"], 8);
}

async fn check_real_view(
    daemon: &PrivateDaemon,
    consumer: &SubcConsumer,
    events: &mut async_nats::Subscriber,
    addr: &str,
    root: &Path,
    scenario: RealViewScenario<'_>,
    bodies: &Arc<Mutex<Vec<Vec<u8>>>>,
) {
    let RealViewScenario {
        notice,
        hold_notice,
        notices,
    } = scenario;
    let database = daemon.data_home.join("cortexkit/thalamus/store.db");
    // A two-message history gives Magic Context nothing to replace: its engine
    // answers a ride with no view when the candidate equals what is served. Its
    // LLM-free path to a view is the model's own ctx_reduce: drops queued against
    // the gateway's tags, applied once a request reaches its execute threshold.
    // Magic Context also answers compaction ops only to the runner that owns the
    // conversation, so the probe makes the gateway ride by changing the model.
    let boundary = if hold_notice {
        timeout(LIMIT, async {
            loop {
                let state = advance_control(consumer, root, &notice.session_ref, "status").await;
                if state["session_read"]["through_ordinal"] == 0 {
                    break;
                }
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("Magic Context read the initial one-message conversation");
        assert_eq!(
            advance_control(consumer, root, &notice.session_ref, "hold").await["held"],
            true
        );
        // The initial request records advances before its ceiling checks and
        // again before forwarding. Only one was consumed above; another may be
        // buffered by NATS. Holding cannot retract an earlier publication.
        let outbox = durable_outbox(&database, &notice.session_ref);
        eprintln!("durable outbox at hold: {outbox}");
        Some(NoticeBoundary {
            initial: notice,
            recorded_seq: outbox["recorded_seq"]
                .as_u64()
                .expect("read pre-hold durable sequence"),
        })
    } else {
        None
    };
    let conversation = if hold_notice {
        signed_conversation()
    } else {
        long_conversation().to_string()
    };
    let response = request_raw_messages(addr, root, "claude-sonnet-5", &conversation).await;
    assert!(
        response.starts_with("HTTP/1.1 200"),
        "{response}\n{}",
        proof_logs(root, daemon)
    );
    let forwarded = bodies.lock().unwrap().last().unwrap().clone();
    let oldest = tag_of(&forwarded, "oldest").unwrap_or_else(|| {
        panic!(
            "no admission tag on the oldest large message in the forwarded body:\n{}",
            String::from_utf8_lossy(&forwarded[..forwarded.len().min(2_000)])
        )
    });
    let before = if hold_notice {
        assert_retained_reasoning(&forwarded);
        assert_advance_held(notices, boundary.as_ref().unwrap(), &database).await;
        let state = advance_control(consumer, root, &notice.session_ref, "status").await;
        assert_eq!(state["held"], true);
        // Ordinal two is the newly tagged oldest message. No successful reader
        // page has exposed it: the model has the tag, but Magic Context has not
        // read its message while the advance notice is held.
        assert!(
            state["session_read"]["through_ordinal"].as_u64().unwrap() < 2,
            "message was already read before ctx_reduce: {state}"
        );
        Some(state)
    } else {
        None
    };
    let reduced = ctx_reduce(consumer, root, oldest).await;
    eprintln!("ctx_reduce drop {oldest}: {reduced}");
    if let Some(before) = before {
        let answer = drop_answer(&reduced);
        let after = advance_control(consumer, root, &notice.session_ref, "status").await;
        assert_eq!(after["held"], true);
        assert_advance_held(notices, boundary.as_ref().unwrap(), &database).await;
        eprintln!(
            "ctx_reduce answered {answer:?} while notice held; session.read before={} after={}",
            before["session_read"], after["session_read"]
        );
        if answer == DropAnswer::Accepted {
            assert!(
                after["session_read"]["count"].as_u64().unwrap()
                    > before["session_read"]["count"].as_u64().unwrap()
            );
            assert!(after["session_read"]["through_ordinal"].as_u64().unwrap() >= 2);
            eprintln!("catch-up path: Magic Context read the unknown tag through gateway session.read, without the advance notice");
        }
        assert_eq!(
            advance_control(consumer, root, &notice.session_ref, "release").await["held"],
            false
        );
        let boundary = boundary.as_ref().unwrap();
        let mut decoded = (&mut *notices).map(notice_from_event);
        let released = timeout(LIMIT, next_after_hold(&mut decoded, boundary))
            .await
            .expect("released advance notice published")
            .unwrap();
        assert_eq!(released.session_ref, notice.session_ref);
        assert_eq!(released.lineage_id, notice.lineage_id);
        assert!(
            released.seq > boundary.recorded_seq && released.through_ordinal >= 2,
            "release must publish the new turn, not the initial notice"
        );
        if answer == DropAnswer::Retry {
            timeout(LIMIT, async {
                loop {
                    let retry = ctx_reduce(consumer, root, oldest).await;
                    eprintln!("ctx_reduce retry after release: {retry}");
                    if drop_answer(&retry) == DropAnswer::Accepted {
                        break;
                    }
                    sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .expect("drop accepted after releasing advance notice");
        }
    } else {
        assert_ne!(
            reduced["isError"],
            true,
            "ctx_reduce refused: {reduced}\n{}",
            proof_logs(root, daemon)
        );
    }
    let response = request_raw_messages(addr, root, "claude-haiku-4-5", &conversation).await;
    assert!(
        response.starts_with("HTTP/1.1 200"),
        "{response}\n{}",
        proof_logs(root, daemon)
    );
    // Record every event Magic Context publishes, so a failure shows whether it
    // published no view_ready at all or one for another session_ref or subject.
    let mut seen = Vec::new();
    let ready = timeout(LIMIT, async {
        loop {
            let event = events.next().await.unwrap();
            let headers: BTreeMap<_, _> = event
                .headers
                .as_ref()
                .map(|headers| {
                    headers
                        .iter()
                        .map(|(k, v)| (k.to_string(), v[0].to_string()))
                        .collect()
                })
                .unwrap_or_default();
            seen.push(format!("{} {headers:?}", event.subject));
            if !event.subject.ends_with(".compaction.view_ready.v1") {
                continue;
            }
            assert!(event.payload.is_empty());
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
            "no real view_ready for the gateway's session {} (lineage {}): {error}\nMagic Context events seen:\n{}\n{}",
            notice.session_ref,
            notice.lineage_id,
            seen.join("\n"),
            proof_logs(root, daemon)
        )
    });
    timeout(LIMIT, async {
        loop {
            assert!(
                request_raw_messages(addr, root, "claude-haiku-4-5", &conversation)
                    .await
                    .starts_with("HTTP/1.1 200")
            );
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
    if hold_notice {
        // A durable apply receipt alone cannot prove the right message vanished.
        // Check the applied request and two later forwards for both properties.
        for _ in 0..3 {
            assert!(
                request_raw_messages(addr, root, "claude-haiku-4-5", &conversation)
                    .await
                    .starts_with("HTTP/1.1 200")
            );
            let body = bodies.lock().unwrap().last().unwrap().clone();
            assert!(
                tag_of(&body, "oldest").is_none(),
                "dropped admission tag survived in a later forward"
            );
            assert!(
                !String::from_utf8_lossy(&body).contains("oldest: "),
                "marked message survived without its tag"
            );
            assert_retained_reasoning(&body);
        }
    }
}

#[test]
fn tag_of_reads_the_rendered_admission_tag() {
    let body = r#"{"messages":[{"role":"user","content":[{"type":"text","text":"§1§ hello"}]},{"role":"user","content":[{"type":"text","text":"§12§ oldest: context"}]}]}"#;
    assert_eq!(tag_of(body.as_bytes(), "oldest"), Some(12));
    assert_eq!(tag_of(body.as_bytes(), "newest"), None);
}

#[test]
fn signed_conversation_keeps_literal_reasoning_bytes() {
    let conversation = signed_conversation();
    let messages: Value = serde_json::from_str(&conversation).unwrap();
    assert_eq!(messages[7]["content"][0]["type"], "thinking");
    assert_eq!(messages[7]["content"][0]["signature"], "signed/replay==");
    assert_retained_reasoning(conversation.as_bytes());
}

#[test]
fn drop_answer_requires_stamped_tag_or_explicit_try_again() {
    assert_eq!(
        drop_answer(&json!({"content":[{"type":"text","text":"1 tag stamped"}],"isError":false})),
        DropAnswer::Accepted
    );
    assert_eq!(
        drop_answer(
            &json!({"content":[{"type":"text","text":"Catch-up busy; try again"}],"isError":true})
        ),
        DropAnswer::Retry
    );
}

#[test]
#[should_panic(expected = "unknown tag refused as not found")]
fn drop_answer_rejects_not_found_even_with_retry_words() {
    drop_answer(
        &json!({"content":[{"type":"text","text":"Tag not found; try again"}],"isError":true}),
    );
}

#[test]
#[should_panic(expected = "unknown tag refused as not found")]
fn drop_answer_rejects_not_found_code_even_with_retry_words() {
    drop_answer(
        &json!({"code":"tag_not_found","content":[{"type":"text","text":"Try again"}],"isError":true}),
    );
}

#[test]
#[should_panic(expected = "drop was neither accepted nor retryable")]
fn drop_answer_rejects_unrelated_error() {
    drop_answer(&json!({"content":[{"type":"text","text":"permission denied"}],"isError":true}));
}
