#![deny(unsafe_code)]

//! End-to-end supervision + forwarding proof: a real ckdev-subc daemon supervises
//! the thalamus module, and real HTTP traffic flows THROUGH the proxy
//! byte-verbatim to a mock upstream, captured to disk.
//!
//! What this proves:
//!   - the standalone `ck-subc` binary, staged as `ckdev-subc`, reads a `subc.jsonc`,
//!     spawns + supervises `ckdev-thalamus`, and the module HELLO-registers;
//!   - `proxy.status` routes end-to-end (real spawn + route), reporting the
//!     module's live bound listener address;
//!   - a real HTTP request sent to that listener is forwarded VERBATIM to the
//!     upstream and the response streamed back;
//!   - the exchange is captured to the dump dir.
//!
//! Hermetic: no network, no TLS, no real Claude Code — a loopback mock upstream
//! stands in for api.anthropic.com (via the AIPROXY_UPSTREAM_HTTP escape hatch). A
//! drive against a real Claude Code binary is verified separately, out of band.
//! `#[ignore]` because it builds ck-subc in the sibling ../subconscious checkout
//! and binds loopback ports.

mod common;
#[path = "support/evidence.rs"]
mod evidence;
#[path = "support/orphan_sweep.rs"]
mod orphan_sweep;
#[path = "support/pinned_daemon.rs"]
mod pinned_daemon;
use pinned_daemon::build_ck_subc;

use std::{
    convert::Infallible,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use cortexkit_test_support::ckdev_binary;
use http_body_util::{combinators::BoxBody, BodyExt, StreamBody};
use hyper::{
    body::{Frame, Incoming},
    Request, Response,
};
use hyper_util::rt::TokioIo;
use subc_client_rs::{serve_with, HandlerOutcome, ModuleHandler, RequestCtx};
use subc_protocol::manifest::{
    build_provenance_from_source, Bindings, BuildGitShaSource, IdentityBinding, ModuleManifest,
    ProviderRole, StorageBinding, StorageKind, StorageScope, Tool, TrustTier,
};
use tokio::{
    net::{TcpListener, TcpStream},
    process::{Child, Command},
    sync::mpsc,
};

use common::{
    connect_consumer, proxy_status, route_open, session_resolve, unique_temp_dir, wait_for_catalog,
    DAEMON_START_TIMEOUT, MODULE_ID, SETUP_TIMEOUT,
};

/// The module id the mock transform registers under (the proxy is pointed here
/// via AIPROXY_TRANSFORM_TARGET).
const MOCK_TRANSFORM_ID: &str = "mock-transform";

/// A real `ckdev-subc` daemon process plus its isolated rig dir; killed on drop.
struct RealDaemon {
    child: Child,
    process_group: u32,
    rig: PathBuf,
    connection_file: PathBuf,
    capture_dir: PathBuf,
    data_home: PathBuf,
}

impl Drop for RealDaemon {
    fn drop(&mut self) {
        let process_group = format!("-{}", self.process_group);
        let _ = std::process::Command::new("/bin/kill")
            .args(["-TERM", "--", &process_group])
            .status();
        for _ in 0..20 {
            match self.child.try_wait() {
                Ok(Some(_)) => break,
                Ok(None) => std::thread::sleep(Duration::from_millis(10)),
                Err(_) => break,
            }
        }
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = std::process::Command::new("/bin/kill")
                .args(["-KILL", "--", &process_group])
                .status();
        }
        let _ = self.child.start_kill();
        let _ = self.child.try_wait();
        // Retain the isolated captures and state for review after a failed assertion.
        eprintln!("real-daemon evidence retained at {}", self.rig.display());
    }
}

/// Reap daemons and gateways that killed earlier runs of this harness left behind, once
/// per test process and before this process starts a daemon of its own.
///
/// `RealDaemon`'s `Drop` is the ordinary cleanup, and a harness killed outright never
/// runs it, so the only point that reliably follows such a death is the next start.
fn sweep_orphans_from_earlier_runs() {
    static SWEEP: std::sync::Once = std::sync::Once::new();
    SWEEP.call_once(|| {
        let runs_root = evidence::runs_root();
        orphan_sweep::sweep(&runs_root);
        orphan_sweep::prune_finished_runs(&runs_root);
    });
}

fn new_real_daemon_run(label: &str) -> PathBuf {
    sweep_orphans_from_earlier_runs();
    evidence::new_run(label)
}

/// A loopback mock upstream that records the request it received and streams back
/// a two-event SSE response. Returns (bound port, record handle). Plain SSE.
async fn spawn_mock_upstream() -> (u16, Arc<Mutex<Option<Vec<u8>>>>) {
    spawn_mock_upstream_encoded(false).await
}

/// Like [`spawn_mock_upstream`] but wraps the SSE body in gzip with a
/// `content-encoding: gzip` header (the exact shape real Anthropic sends). The path
/// that records usage from a response and reads it back on the next turn must decode it.
async fn spawn_mock_upstream_encoded(gzip: bool) -> (u16, Arc<Mutex<Option<Vec<u8>>>>) {
    spawn_mock_upstream_with_sse(gzip, MOCK_SSE).await
}

async fn spawn_mock_upstream_with_sse(
    gzip: bool,
    sse: &'static [u8],
) -> (u16, Arc<Mutex<Option<Vec<u8>>>>) {
    let record: Arc<Mutex<Option<Vec<u8>>>> = Arc::new(Mutex::new(None));
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let rec = Arc::clone(&record);
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let rec = Arc::clone(&rec);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                    let rec = Arc::clone(&rec);
                    async move { Ok::<_, Infallible>(mock_respond(req, rec, gzip, sse).await) }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(io, service)
                    .await;
            });
        }
    });
    (port, record)
}

/// The SSE the mock upstream streams: a realistic message_start carrying usage.
/// input=100 + cache_read=35000 + cache_creation=120 → total_input 35220.
const MOCK_SSE: &[u8] = b"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"model\":\"claude-e2e\",\"usage\":{\"input_tokens\":100,\"cache_read_input_tokens\":35000,\"cache_creation_input_tokens\":120,\"output_tokens\":5}}}\n\nevent: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":9}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n";

const REDUCE_SSE: &[u8] = b"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":10,\"cache_read_input_tokens\":100,\"cache_creation_input_tokens\":0,\"output_tokens\":5}}}\n\nevent: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_reduce_e2e\",\"name\":\"mcp__subc__magic-context_ctx_reduce\"}}\n\nevent: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"drop\\\":\\\"3-5,9\\\"}\"}}\n\nevent: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n";

async fn mock_respond(
    req: Request<Incoming>,
    rec: Arc<Mutex<Option<Vec<u8>>>>,
    gzip: bool,
    sse: &'static [u8],
) -> Response<BoxBody<Bytes, Infallible>> {
    let body = req.into_body().collect().await.unwrap().to_bytes().to_vec();
    *rec.lock().unwrap() = Some(body);
    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Infallible>>(4);
    tokio::spawn(async move {
        if gzip {
            // The whole SSE body gzipped as one blob (as Anthropic sends it).
            use flate2::{write::GzEncoder, Compression};
            use std::io::Write;
            let mut enc = GzEncoder::new(Vec::new(), Compression::default());
            enc.write_all(sse).unwrap();
            let gz = enc.finish().unwrap();
            let _ = tx.send(Ok(Frame::data(Bytes::from(gz)))).await;
        } else {
            // Plain SSE split across two frames to exercise streaming accumulation.
            let split = sse.len() / 2;
            let _ = tx
                .send(Ok(Frame::data(Bytes::from_static(&sse[..split]))))
                .await;
            tokio::time::sleep(Duration::from_millis(40)).await;
            let _ = tx
                .send(Ok(Frame::data(Bytes::from_static(&sse[split..]))))
                .await;
        }
    });
    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    let mut builder = Response::builder()
        .status(200)
        .header("content-type", "text/event-stream")
        .header("request-id", "req-real-daemon-e2e");
    if gzip {
        builder = builder.header("content-encoding", "gzip");
    }
    builder.body(StreamBody::new(stream).boxed()).unwrap()
}

/// Launch a real ckdev-subc daemon whose subc.jsonc supervises our freshly-built
/// ckdev-thalamus, configured to bind an ephemeral proxy port, capture to a dump
/// dir, and forward to the mock upstream. `transform_target` sets
/// AIPROXY_TRANSFORM_TARGET: `None` disables the transform (pure pass-through, for
/// the supervision/storage tests); `Some(id)` routes the pipeline to that module.
async fn start_real_daemon(upstream_port: u16, transform_target: Option<&str>) -> RealDaemon {
    let rig = new_real_daemon_run("http");
    let thalamus_module = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus"));
    start_real_daemon_running(upstream_port, transform_target, thalamus_module, rig).await
}

/// Like `start_real_daemon`, but the daemon supervises `program` as the gateway module.
/// Lets a test put a wrapper between the daemon and the gateway so it can observe how the
/// gateway process ends, which the daemon would otherwise be the only witness to.
async fn start_real_daemon_running(
    upstream_port: u16,
    transform_target: Option<&str>,
    thalamus_module: PathBuf,
    rig: PathBuf,
) -> RealDaemon {
    sweep_orphans_from_earlier_runs();
    let ck_subc = ckdev_binary(build_ck_subc());
    let config_dir = rig.join("config/cortexkit");
    let runtime_dir = rig.join("runtime");
    let capture_dir = rig.join("captures");
    let data_home = rig.join("data");
    common::create_private_dir_all(&config_dir).unwrap();
    common::create_private_dir_all(&runtime_dir).unwrap();
    common::create_private_dir_all(&data_home).unwrap();

    // A top-level storage section makes the daemon resolve a MANAGED sqlite
    // descriptor to <data_home>/cortexkit/<module_id>/store.db and deliver it in
    // the HELLO_ACK, which the module uses for durable MID and lineage state.
    // Port 0 → the module binds an ephemeral port and reports it via proxy.status.
    // AIPROXY_TRANSFORM_TARGET="" disables the transform; a target id enables it.
    let subc_jsonc = serde_json::json!({
        "version": 1,
        "storage": { "backend": "sqlite", "data_home": data_home },
        "modules": {
            MODULE_ID: {
                "program": thalamus_module,
                // Require nonce admission so a missing HELLO nonce cannot pass
                // unnoticed while the descriptor-only startup test opens a route.
                "reserved": true,
                "args": [],
                "env": {
                    "AIPROXY_LISTEN": "127.0.0.1:0",
                    "AIPROXY_CAPTURE_DIR": capture_dir,
                    "AIPROXY_STATE_DIR": rig.join("state"),
                    "AIPROXY_UPSTREAM_HTTP": format!("127.0.0.1:{upstream_port}"),
                    "AIPROXY_TRANSFORM_TARGET": transform_target.unwrap_or(""),
                }
            }
        }
    });
    std::fs::write(
        config_dir.join("subc.jsonc"),
        serde_json::to_vec_pretty(&subc_jsonc).unwrap(),
    )
    .unwrap();

    // The daemon's diagnostics go to its own dated log file under the data home,
    // `<data_home>/cortexkit/run/logs/subc.<date>.log`, which sits inside this rig so a
    // daemon that refused a bind, a route or a handshake leaves its evidence beside
    // the test that hit it. A harness with no record is indistinguishable from a daemon
    // with nothing to say, which is why the wait below requires that file to fill.
    // Stdout is still kept in daemon.log so anything printed there is not lost.
    // stderr stays inherited so a fatal bootstrap `eprintln!` (including a failure
    // to set up that log file) still surfaces in the test output directly.
    let daemon_log = rig.join("daemon.log");
    let log = std::fs::File::create(&daemon_log).unwrap();
    let mut child = Command::new(&ck_subc);
    child
        .process_group(0)
        .env("XDG_CONFIG_HOME", rig.join("config"))
        .env("XDG_RUNTIME_DIR", &runtime_dir)
        .env("XDG_DATA_HOME", &data_home)
        .env("SUBC_PORT", "0")
        .stdout(log)
        .stderr(Stdio::inherit());
    common::set_test_child_umask(child.as_std_mut());
    let child = child
        .kill_on_drop(true)
        .spawn()
        .expect("spawn real ckdev-subc daemon");

    let process_group = child.id().expect("spawned daemon must have a process id");
    let connection_file = runtime_dir.join("subc-connection.json");
    // Allow far longer than a daemon needs to publish its connection file. The first
    // execution of a freshly copied test binary can stall for several seconds on systems
    // that verify executables on first launch, and that delay lands inside this window
    // rather than at build time. The generous budget absorbs it; a daemon that is
    // genuinely failing to start still trips the assertion with a clear message.
    let deadline = tokio::time::Instant::now() + DAEMON_START_TIMEOUT;
    while !connection_file.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "daemon did not publish a connection file within {DAEMON_START_TIMEOUT:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Assert the capture actually captured. A log that lands somewhere other than
    // this rig leaves an empty directory here, so the only way the rig distinguishes
    // a quiet daemon from a discarded one is to require a line from a daemon that has
    // demonstrably started.
    //
    // Bounded rather than immediate: the startup line names the connection file, so
    // it is emitted around the same instant the file appears and can land just after
    // it. Reading once caught that window on the fastest run of the suite. The wait
    // is far longer than the gap between the two writes, so a daemon whose output is
    // genuinely being discarded still fails here rather than passing slowly.
    let log_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if common::daemon_has_logged(&data_home) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < log_deadline,
            "daemon published its connection file but wrote no log under {}, so \
             daemon-side diagnostics are being discarded and any failure here \
             will have no daemon-side evidence",
            data_home.join("cortexkit/run/logs").display()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    RealDaemon {
        child,
        process_group,
        rig,
        connection_file,
        capture_dir,
        data_home,
    }
}

/// Drive a raw HTTP/1.1 POST through the proxy at `proxy_addr` and return the
/// response body (chunked-decoded if needed).
async fn drive_through_proxy(proxy_addr: &str, body: &[u8]) -> Vec<u8> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = TcpStream::connect(proxy_addr).await.unwrap();
    let request = format!(
        "POST /v1/messages?beta=true HTTP/1.1\r\n\
         Host: api.anthropic.com\r\n\
         Authorization: Bearer sk-ant-oat01-E2ETOKEN\r\n\
         Content-Type: application/json\r\n\
         X-Claude-Code-Session-Id: sess-e2e\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    stream.flush().await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    buf
}

/// The fleet removes the environment copy of the launch nonce at its final rollout
/// step. Withhold it here so every route the gateway opens must work from the descriptor.
#[cfg(unix)]
fn descriptor_only_gateway(rig: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let gateway = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus"));
    let wrapper = rig.join("descriptor-only-gateway.sh");
    // Remove the transitional environment copy so HELLO must use the cached
    // reader of the inherited, single-read nonce pipe, not the old env lookup.
    std::fs::write(
        &wrapper,
        format!(
            "#!/bin/sh\nunset SUBC_LAUNCH_NONCE\nexec '{}' \"$@\"\n",
            gateway.to_str().unwrap().replace('\'', "'\\''")
        ),
    )
    .unwrap();
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
    wrapper
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "builds ck-subc in the pinned checkout and binds loopback ports"]
async fn real_daemon_descriptor_nonce_completes_hello_and_opens_route() {
    let rig = new_real_daemon_run("descriptor-nonce");
    let wrapper = descriptor_only_gateway(&rig);
    let (upstream_port, _) = spawn_mock_upstream().await;
    let daemon = start_real_daemon_running(upstream_port, None, wrapper, rig).await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    let response = common::control_rpc(
        &mut consumer,
        1,
        serde_json::json!({ "op": "supervisor.provenance", "module_id": MODULE_ID }),
    )
    .await;
    let provenance: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(
        provenance["modules"][0]["module_declared"]["build"]["launch_nonce_source"], "fd",
        "gateway must declare descriptor provenance: {provenance}"
    );
    let project_root = unique_temp_dir("descriptor-nonce-project");
    common::create_private_dir_all(&project_root).unwrap();
    let channel = route_open(&mut consumer, &project_root, "descriptor-nonce", 2).await;
    let _status = proxy_status(&mut consumer, channel, 3).await;
}

#[tokio::test]
#[ignore = "builds ck-subc in ../subconscious and binds loopback ports"]
async fn real_daemon_supervises_proxy_and_forwards_traffic() {
    let (upstream_port, upstream_record) = spawn_mock_upstream().await;
    // Pure pass-through: no transform installed, so the byte-honest path is asserted.
    let daemon = start_real_daemon(upstream_port, None).await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;

    // 1. Real supervision: the module registers in the catalog.
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;

    // 2. route.open + proxy.status routes end-to-end, revealing the bound listener.
    let project_root = unique_temp_dir("thalamus-e2e-project");
    common::create_private_dir_all(&project_root).unwrap();
    let route_channel = route_open(&mut consumer, &project_root, "sess-e2e", 1).await;
    let status = proxy_status(&mut consumer, route_channel, 2).await;
    // This key-authenticated client presents no consumer identity to the daemon.
    assert!(
        status["management_callers"]["proxy.status"]["direct"]
            .as_u64()
            .is_some_and(|count| count > 0),
        "proxy.status must count the direct caller: {status}"
    );
    let bound_addr = status["bound_addr"]
        .as_str()
        .expect("proxy.status must report the bound listener address")
        .to_string();
    assert!(
        bound_addr.starts_with("127.0.0.1:"),
        "bound_addr should be a loopback addr, got {bound_addr}"
    );
    assert_eq!(status["failure_count"], 0, "proxy should start healthy");

    // The module opened and migrated its managed MID store from the daemon-delivered
    // descriptor under the single-writer lease.
    let storage = &status["storage"];
    assert_eq!(
        storage["ok"], true,
        "MID store must boot under supervision: {storage}"
    );
    assert_eq!(
        storage["descriptor_source"], "daemon",
        "the descriptor must come from the daemon, not the dev fallback: {storage}"
    );
    let store_path = storage["store_path"]
        .as_str()
        .expect("storage.store_path must be reported");
    // The store lives under the daemon's data_home (managed path), proving the
    // HELLO_ACK descriptor drove the open — not a local dev dir.
    assert!(
        store_path.starts_with(&daemon.data_home.to_string_lossy().to_string()),
        "store path {store_path} must be under the daemon data_home {}",
        daemon.data_home.display()
    );
    // Independent verification: the store DB exists on disk, and the module holds
    // the single-writer lease — a second open from THIS test process is rejected.
    assert!(
        std::path::Path::new(store_path).exists(),
        "the MID store db must exist on disk at {store_path}"
    );
    // Reconstruct the EXACT descriptor the daemon delivered (module_id +
    // storage_namespace "default" + sqlite path) so the lease key matches; a
    // mismatched namespace would key a different lease and not contend.
    let descriptor = cortexkit_store::StorageDescriptor {
        module_id: MODULE_ID.to_string(),
        storage_namespace: "default".to_string(),
        isolation: cortexkit_store::Isolation::Module,
        backend: cortexkit_store::StorageBackend::Sqlite {
            path: store_path.to_string(),
        },
    };
    match cortexkit_store::open_sqlite(&descriptor) {
        Err(cortexkit_store::StoreError::Lease(_)) => {} // expected: module holds the lease
        Err(other) => panic!("second open failed for the wrong reason: {other:?}"),
        Ok(_) => panic!(
            "the supervised module must hold the single-writer lease, but a second open succeeded"
        ),
    }

    // 3. Real HTTP traffic THROUGH the proxy, forwarded verbatim to the upstream.
    let request_body =
        br#"{"model":"claude-haiku-4-5","messages":[{"role":"user","content":"e2e"}],"stream":true}"#;
    let response = drive_through_proxy(&bound_addr, request_body).await;
    let response_text = String::from_utf8_lossy(&response);
    assert!(
        response_text.contains("message_start") && response_text.contains("message_stop"),
        "SSE response must stream back through the proxy: {response_text}"
    );

    // Upstream received the body verbatim.
    let upstream_got = upstream_record
        .lock()
        .unwrap()
        .clone()
        .expect("upstream received the forwarded request");
    assert_eq!(
        upstream_got, request_body,
        "the proxy must forward the request body byte-verbatim"
    );

    // 4. The exchange is captured to disk (dump dir).
    let req_capture = std::fs::read(daemon.capture_dir.join("000-req-body")).unwrap();
    assert_eq!(
        req_capture, request_body,
        "the captured request body must be verbatim"
    );
    assert!(
        daemon.capture_dir.join("000-req-meta.json").exists(),
        "request metadata sidecar must be captured"
    );
    assert!(
        daemon.capture_dir.join("000-resp-body").exists(),
        "response body must be captured"
    );

    // The directory named on the status surface is the one the files above landed in.
    // Reported from the sink rather than from the configuration it was built with:
    // a sink that cannot create its directory degrades to disabled, and a status that
    // still named the configured path would send an investigator to an empty
    // directory to conclude nothing happened.
    let status_capture = proxy_status(&mut consumer, route_channel, 3).await;
    assert_eq!(
        status_capture["capture_dir"].as_str(),
        Some(daemon.capture_dir.to_string_lossy().as_ref()),
        "status must name the directory the captures were actually written to"
    );

    // Same property for the decision log, which is the durable per-turn trail an
    // investigation reads first. It degrades to silence rather than to an error, so a
    // log that never opened looks exactly like a gateway that served no turns unless
    // the surface distinguishes them.
    let logged = status_capture["decision_log_path"]
        .as_str()
        .expect("an enabled decision log must name its file");
    let logged = std::path::Path::new(logged);
    // A file, not the directory holding it: reporting the directory would pass an
    // existence check while naming something no writer ever opens, which is the
    // difference between saying where the trail is and saying where it was meant
    // to go.
    assert!(
        logged.is_file(),
        "the reported decision log must be the file being written: {}",
        logged.display()
    );

    // Both loss counters must EXIST on the surface, and read zero on a healthy run.
    // Existence is the load-bearing half: a negative assertion written as
    // `get(key).unwrap_or(0) == 0` passes just as well when the key is renamed away,
    // so it would keep reporting health about a field nobody publishes any more.
    for key in ["decision_log_dropped_rows", "decision_log_write_failures"] {
        let value = status_capture[key]
            .as_u64()
            .unwrap_or_else(|| panic!("proxy.status must publish {key}"));
        assert_eq!(
            value, 0,
            "a healthy run must lose no decision rows via {key}"
        );
    }

    // proxy.status reflects the successful exchange.
    let status2 = proxy_status(&mut consumer, route_channel, 38).await;
    assert!(
        status2["last_ok_at_ms"].is_number(),
        "proxy.status must record the successful exchange"
    );
    let _ = std::fs::remove_dir_all(&project_root);
}

/// The module-level error contract holds through a REAL daemon: an unknown method
/// on the route channel returns a canonical Error frame, not a Response.
#[tokio::test]
#[ignore = "builds ck-subc in ../subconscious and binds loopback ports"]
async fn real_daemon_unknown_method_returns_error_frame() {
    let (upstream_port, _rec) = spawn_mock_upstream().await;
    let daemon = start_real_daemon(upstream_port, None).await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;

    let project_root = unique_temp_dir("thalamus-e2e-err");
    common::create_private_dir_all(&project_root).unwrap();
    let route_channel = route_open(&mut consumer, &project_root, "sess-err", 1).await;

    let frame = common::raw_route_frame(
        &mut consumer,
        route_channel,
        2,
        serde_json::json!({ "method": "does.not.exist" }),
    )
    .await;
    assert_eq!(
        frame.header.ty,
        subc_protocol::FrameType::Error,
        "unknown method must return an Error frame"
    );
    let body: subc_protocol::ErrorBody = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(body.code, "unknown_method");

    let _ = std::fs::remove_dir_all(&project_root);
}

// The transform pipeline over a real subc consumer: the proxy routes a request
// to a mock transform module, forwards its output, and degrades correctly when
// the transform goes down.

/// A mock magic-context transform speaking the v2 wire: parse the TransformRequest,
/// FOLD the first submitted message into one synthetic summary and keep the rest as
/// the verbatim tail (echoing their `ck` unchanged so the proxy's tripwire passes),
/// and return a TransformResponse. An `unavailable` flag flips it to an Error frame.
struct MockTransform {
    unavailable: Arc<AtomicBool>,
    /// Startup status probes that mimic Magic Context opening its store after boot.
    status_failures_remaining: Arc<AtomicU64>,
    /// Script retryable guidance failures independently of the epoch probe.
    guidance_failures_remaining: Arc<AtomicU64>,
    /// Every request's `usage` field, in call order, so a test can assert the usage
    /// values the proxy actually sends to the transform across turns.
    usage_seen: UsageCapture,
    reduce_seen: ReduceCapture,
    transform_seen: TransformCapture,
    /// The answer to `session.fold_boundary` and every such request received.
    fold_boundary: FoldBoundaryMock,
    /// Whether and how large transform replies are sent as pages.
    reply_pages: Arc<MockReplyPages>,
}

/// Magic Context's paged replies, reproduced for the gateway to receive.
///
/// When enabled, a transform reply larger than Magic Context's 512 KiB frame target, to
/// a request carrying `accept_reply_pages: true`, is cut into slices of at most 64 KiB
/// that each end on a character boundary. The transform call is answered with page 0
/// and `reply.page` serves the rest, only on the route and epoch the reply was sent on.
/// Those are the rules of `reply_pages.rs` in Magic Context's module crate.
#[derive(Default)]
struct MockReplyPages {
    enabled: AtomicBool,
    /// Change one character of page 1 before serving it, keeping its length and the
    /// reply valid JSON, so only the reply's digest can show it is not the original.
    corrupt: AtomicBool,
    state: Mutex<MockReplyPagesState>,
}

/// A route as Magic Context keys its pages: `(channel, epoch)`.
type MockRoute = (u16, u32);

#[derive(Default)]
struct MockReplyPagesState {
    /// Page frames by owning route and reply id.
    replies: std::collections::HashMap<(MockRoute, String), Vec<Vec<u8>>>,
    /// Replies sent as pages: each complete reply's size and its number of pages.
    paged_replies: Vec<(usize, usize)>,
    /// `reply.page` requests answered with a page.
    pages_served: usize,
}

const MOCK_PAGE_FRAME_TARGET: usize = 512 * 1024;
const MOCK_PAGE_CHUNK: usize = 64 * 1024;

impl MockReplyPages {
    /// The transform's reply as it goes on the wire: whole, or page 0 of a series.
    fn send(&self, route: MockRoute, req: &serde_json::Value, reply: Vec<u8>) -> HandlerOutcome {
        if !self.enabled.load(Ordering::SeqCst)
            || req.get("accept_reply_pages") != Some(&serde_json::Value::Bool(true))
            || reply.len() <= MOCK_PAGE_FRAME_TARGET
        {
            return HandlerOutcome::Response(reply);
        }
        use sha2::{Digest, Sha256};
        let text = String::from_utf8(reply).expect("transform replies are UTF-8 JSON");
        let id = format!("{:x}", Sha256::digest(text.as_bytes()));
        let mut bounds = vec![0];
        while *bounds.last().unwrap() < text.len() {
            let mut end = (bounds.last().unwrap() + MOCK_PAGE_CHUNK).min(text.len());
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            bounds.push(end);
        }
        let total = bounds.len() - 1;
        let mut frames: Vec<Vec<u8>> = (0..total)
            .map(|index| {
                serde_json::to_vec(&serde_json::json!({"reply_page": {
                    "id": id,
                    "index": index,
                    "total": total,
                    "bytes": text.len(),
                    "data": &text[bounds[index]..bounds[index + 1]],
                }}))
                .unwrap()
            })
            .collect();
        if self.corrupt.load(Ordering::SeqCst) {
            let mut page: serde_json::Value = serde_json::from_slice(&frames[1]).unwrap();
            let data = page["reply_page"]["data"].as_str().unwrap();
            let corrupted = data.replacen('x', "y", 1);
            assert_ne!(corrupted, data, "page 1 holds no character to corrupt");
            page["reply_page"]["data"] = corrupted.into();
            frames[1] = serde_json::to_vec(&page).unwrap();
        }
        let first = frames[0].clone();
        let mut state = self.state.lock().unwrap();
        state.paged_replies.push((text.len(), total));
        state.replies.insert((route, id), frames);
        HandlerOutcome::Response(first)
    }

    fn page(&self, route: MockRoute, req: &serde_json::Value) -> HandlerOutcome {
        let id = req["reply_page_id"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        let index = req["reply_page_index"].as_u64().unwrap_or(u64::MAX);
        let mut state = self.state.lock().unwrap();
        let frame = state
            .replies
            .get(&(route, id))
            .and_then(|frames| frames.get(index as usize))
            .cloned();
        match frame {
            Some(frame) => {
                state.pages_served += 1;
                HandlerOutcome::Response(frame)
            }
            None => HandlerOutcome::Error {
                code: "reply_page_missing".into(),
                message: "Reply unavailable; abandon this pass rather than resending the transform"
                    .into(),
            },
        }
    }
}

/// What the mock answers to `session.fold_boundary` (none set: `unknown_session`), and
/// the requests it received, in order.
type FoldBoundaryMock = Arc<Mutex<(Option<serde_json::Value>, Vec<serde_json::Value>)>>;

#[async_trait]
impl ModuleHandler for MockTransform {
    async fn handle(&self, ctx: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        let route = (ctx.route_handle().channel, ctx.route_handle().epoch);
        if self.unavailable.load(Ordering::SeqCst) {
            // `store_unavailable` is Magic Context's outage-class code. Required
            // transforms must refuse the turn rather than forward raw history.
            return HandlerOutcome::Error {
                code: "store_unavailable".to_string(),
                message: "mock transform is down".to_string(),
            };
        }
        let req: serde_json::Value = match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(e) => {
                return HandlerOutcome::Error {
                    code: "bad_request".into(),
                    message: e.to_string(),
                }
            }
        };
        if req.get("method").and_then(|method| method.as_str()) == Some("reply.page") {
            return self.reply_pages.page(route, &req);
        }
        if req.get("method").and_then(|method| method.as_str()) == Some("session.wrapup") {
            self.reduce_seen.lock().unwrap().push(req);
            return HandlerOutcome::Response(
                serde_json::to_vec(&serde_json::json!({
                    "disposition": "completed",
                    "rounds": 1,
                    "summary": "wrapped"
                }))
                .unwrap(),
            );
        }
        if req.get("method").and_then(|method| method.as_str()) == Some("session.fold_boundary") {
            let mut boundary = self.fold_boundary.lock().unwrap();
            boundary.1.push(req);
            let answer = boundary.0.clone().unwrap_or_else(|| {
                serde_json::json!({"state": "unknown_session", "served_mid": null, "row_version": 0})
            });
            return HandlerOutcome::Response(serde_json::to_vec(&answer).unwrap());
        }
        if req.get("method").and_then(|method| method.as_str()) == Some("agent_drops.append") {
            self.reduce_seen.lock().unwrap().push(req);
            return HandlerOutcome::Response(
                serde_json::to_vec(&serde_json::json!({ "ok": true, "queued": 1 })).unwrap(),
            );
        }
        // Dispatch on the op kind. The proxy makes three kinds of call on this route:
        // an attach-time `status` (epoch compatibility read), a `guidance.get` (per
        // variant, for the freeze + deploy-gate smoke), and the `transform` itself.
        match req.get("kind").and_then(|k| k.as_str()) {
            Some("status") => {
                if thalamus_core::atomic_try_update(
                    &self.status_failures_remaining,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                    |n| n.checked_sub(1),
                )
                .is_ok()
                {
                    return HandlerOutcome::Error {
                        code: "store_opening".into(),
                        message: "storage open is still in flight (retryable)".into(),
                    };
                }
                // Report the complete epoch vocabulary matching this build's attach pins.
                //
                // thalamus-module is a binary with no library target, so these cannot be
                // imported from the constants they mirror: they are hand-copied and must be
                // updated in the same change. The drive below asserts the resulting
                // attach_epoch_check is `ok`, which is what makes that mirroring checkable
                // rather than a claim -- a value skew is deliberately non-disabling, so
                // without that assertion a stale literal here changes nothing observable.
                return HandlerOutcome::Response(
                    serde_json::to_vec(&serde_json::json!({
                                    "ok": true,
                                    "store_open": true,
                                    "initialized": true,
                                    "row_version": 1,
                                    "epochs": {
                    "profile_epoch": 3,
                    "tagger_epoch": 4,
                    "memory_render_epoch": 3,
                                        "compartment_render_epoch": 2,
                                    },
                                }))
                    .unwrap(),
                );
            }
            Some("guidance.get") => {
                if thalamus_core::atomic_try_update(
                    &self.guidance_failures_remaining,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                    |n| n.checked_sub(1),
                )
                .is_ok()
                {
                    return HandlerOutcome::Error {
                        code: "store_opening".into(),
                        message: "storage open is still in flight (retryable)".into(),
                    };
                }
                // Return distinct content per variant so the guidance smoke passes: the
                // variants must differ, and the `no_reduce` response must contain neither
                // `ctx_reduce` nor the section-sign (`§`) marker.
                let variant = req
                    .get("variant")
                    .and_then(|v| v.as_str())
                    .unwrap_or("full");
                let expected_tool_present = variant == "full";
                if req.get("serializer_profile").and_then(|v| v.as_str())
                    != Some("claude-code-anthropic")
                    || req.get("tool_present").and_then(|v| v.as_bool())
                        != Some(expected_tool_present)
                {
                    return HandlerOutcome::Error {
                        code: "bad_request".to_string(),
                        message: "guidance variant contradicts request-local surface".to_string(),
                    };
                }
                let (text, hash) = if variant == "no_reduce" {
                    ("REDUCE-LESS GUIDANCE\n[date: 2026-07-10]", "b".repeat(64))
                } else {
                    (
                        "FULL GUIDANCE ctx_reduce\n[date: 2026-07-10]",
                        "a".repeat(64),
                    )
                };
                return HandlerOutcome::Response(
                    serde_json::to_vec(&serde_json::json!({
                        "ok": true,
                        "bytes": text,
                        "hash": "f".repeat(64),
                        "content_hash": hash,
                    }))
                    .unwrap(),
                );
            }
            _ => {}
        }
        self.usage_seen
            .lock()
            .unwrap()
            .push(req.get("usage").cloned());
        self.transform_seen.lock().unwrap().push(req.clone());
        let echo = req.get("full_array_fingerprint").cloned();
        let msgs = req["messages"].as_array().cloned().unwrap_or_default();
        // Fewer than 2 messages means no fold, but the full-array contract still
        // returns every CK message. The full-array path applies healthy output on every pass because
        // tags and queued reductions can change bytes without a new fold.
        if msgs.len() < 2 {
            let ck_out = msgs.iter().map(|message| message["ck"].clone()).collect();
            return self.reply_pages.send(
                route,
                &req,
                serde_json::to_vec(&transform_response(
                    echo,
                    None,
                    Some(ck_out),
                    req["tool_present"].as_bool().unwrap_or(false),
                ))
                .unwrap(),
            );
        }
        // Fold message[0]; keep [1..] as the verbatim tail (echo their ck).
        let coverage = msgs[0]["ordinal"].as_u64();
        let mut ck_out = vec![synthetic_summary_ck()];
        for m in &msgs[1..] {
            ck_out.push(m["ck"].clone());
        }
        self.reply_pages.send(
            route,
            &req,
            serde_json::to_vec(&transform_response(
                echo,
                coverage,
                Some(ck_out),
                req["tool_present"].as_bool().unwrap_or(false),
            ))
            .unwrap(),
        )
    }
}

/// A synthetic summary CkMessage as JSON, built from the real broca_ck type so it
/// deserializes back into a CkMessage with `meta.synthetic == true` in the proxy.
fn synthetic_summary_ck() -> serde_json::Value {
    use broca_ck::{CkMessage, ContentBlock, ContentKind, HarnessMeta, Role};
    let msg = CkMessage {
        role: Role::User,
        content: vec![ContentBlock {
            kind: ContentKind::Text {
                text: "SUMMARY".to_string(),
            },
            provider_extras: Default::default(),
        }],
        origin: None,
        provider_extras: Default::default(),
        meta: HarnessMeta {
            synthetic: true,
            ..Default::default()
        },
    };
    serde_json::to_value(&msg).unwrap()
}

/// Build a minimal v2 TransformResponse JSON (only the fields the proxy reads plus
/// the required ones; diagnostics filled with benign values).
fn transform_response(
    full_array_fingerprint: Option<serde_json::Value>,
    coverage_ordinal: Option<u64>,
    ck_messages: Option<Vec<serde_json::Value>>,
    tool_present: bool,
) -> serde_json::Value {
    let boundary_id = coverage_ordinal
        .map(|ordinal| format!("ccm-{ordinal}#0"))
        .unwrap_or_default();
    let mut resp = serde_json::json!({
        "status": "ok",
        "served_from": "transform",
        "action": if coverage_ordinal.is_some() { "FOLD" } else { "PASSTHROUGH" },
        "boundary_id": boundary_id,
        "reconcile_pending": false,
        "version": 1,
        "row_version": 1,
        "surface_state": if tool_present { "active" } else { "inactive" },
        "committed": coverage_ordinal.is_some(),
    });
    if let Some(fp) = full_array_fingerprint {
        resp["full_array_fingerprint"] = fp;
    }
    if let Some(c) = coverage_ordinal {
        resp["coverage_ordinal"] = serde_json::json!(c);
    }
    if let Some(ck) = ck_messages {
        resp["ck_messages"] = serde_json::json!(ck);
    }
    resp
}

fn mock_transform_manifest() -> ModuleManifest {
    ModuleManifest::builder(MOCK_TRANSFORM_ID, "0.0.0")
        .trust_tier(Some(TrustTier::FirstParty))
        .provides(vec![ProviderRole::ToolProvider {
            tools: vec![Tool {
                name: "transform".to_string(),
                description: None,
                execution_mode: subc_protocol::manifest::ExecutionMode::Pure,
                schema: serde_json::json!({ "type": "object" }),
            }],
            identity_scope: Vec::new(),
            concurrency: subc_protocol::manifest::Concurrency::StatelessParallel,
            emits_push: false,
            sub_supervises: false,
        }])
        .bindings(Some(Bindings {
            storage: StorageBinding {
                kind: StorageKind::Sqlite,
                scope: StorageScope::Project,
                owns_schema: false,
            },
            vault_grants: Vec::new(),
            identity: IdentityBinding {
                requires: Vec::new(),
                optional: Vec::new(),
            },
        }))
        // Filled by the linked subc-protocol crate, so the declared wire version is
        // the one this mock actually speaks.
        .provenance(Some(
            build_provenance_from_source(BuildGitShaSource::NeverDerived, None, None)
                .expect("provenance with no supplied build facts has nothing to reject"),
        ))
        .build()
}

/// Spawn the in-process mock transform: it self-connects to the daemon and
/// HELLO-registers as `mock-transform`. Returns its shared unavailable flag.
fn spawn_mock_transform(connection_file: &Path) -> Arc<AtomicBool> {
    let (unavailable, _usage, _reduce, _transform) = spawn_mock_transform_full(connection_file);
    unavailable
}

/// The per-call `usage` capture: every request's `usage` field, in call order.
type UsageCapture = Arc<Mutex<Vec<Option<serde_json::Value>>>>;
type ReduceCapture = Arc<Mutex<Vec<serde_json::Value>>>;
type TransformCapture = Arc<Mutex<Vec<serde_json::Value>>>;

/// Like [`spawn_mock_transform`] but also returns the per-call `usage` capture, so
/// a test can assert the usage values the proxy sends across turns.
fn spawn_mock_transform_capturing(
    connection_file: &Path,
) -> (Arc<AtomicBool>, UsageCapture, TransformCapture) {
    let (unavailable, usage, _reduce, transform) = spawn_mock_transform_full(connection_file);
    (unavailable, usage, transform)
}

fn spawn_mock_transform_full(
    connection_file: &Path,
) -> (
    Arc<AtomicBool>,
    UsageCapture,
    ReduceCapture,
    TransformCapture,
) {
    let unavailable = Arc::new(AtomicBool::new(false));
    let usage_seen = Arc::new(Mutex::new(Vec::new()));
    let reduce_seen = Arc::new(Mutex::new(Vec::new()));
    let transform_seen = Arc::new(Mutex::new(Vec::new()));
    spawn_mock_transform_handler(
        connection_file,
        MockTransform {
            unavailable: Arc::clone(&unavailable),
            status_failures_remaining: Arc::default(),
            guidance_failures_remaining: Arc::default(),
            usage_seen: Arc::clone(&usage_seen),
            reduce_seen: Arc::clone(&reduce_seen),
            transform_seen: Arc::clone(&transform_seen),
            fold_boundary: Arc::new(Mutex::new((None, Vec::new()))),
            reply_pages: Arc::default(),
        },
    );
    (unavailable, usage_seen, reduce_seen, transform_seen)
}

fn spawn_mock_transform_handler(connection_file: &Path, handler: MockTransform) {
    let conn = connection_file.to_path_buf();
    tokio::spawn(async move {
        let _ = serve_with(&conn, mock_transform_manifest(), handler).await;
    });
}

/// A CC-shaped request body: the transform-relevant fields, a system block with
/// the "Primary working directory" line so the proxy extracts a project_root
/// (making it compactable), and TWO messages so the mock fold has a real prefix
/// (message 0, compacted) + verbatim tail (message 1).
fn cc_request_body(project_root: &str, marker: &str) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "model": "claude-haiku-4-5",
        "tools": [],
        "system": [
            { "type": "text", "text": format!("- Primary working directory: {project_root}") }
        ],
        "messages": [
            { "role": "user", "content": format!("first-{marker}") },
            { "role": "user", "content": format!("second-{marker}") }
        ],
        "stream": true
    }))
    .unwrap()
}

/// A Claude-Code-shaped request whose message array GROWS with `turn` — turn N
/// contains turns `0..=N` as user messages, so each turn is a prefix-extension of the
/// prior (the append semantics real CC uses). This keeps the lineage stable across
/// turns (no epoch switch), isolating usage-threading from lineage-switch behavior.
fn cc_request_body_with_reduce(project_root: &str, marker: &str) -> Vec<u8> {
    let mut body: serde_json::Value =
        serde_json::from_slice(&cc_request_body(project_root, marker)).unwrap();
    body["tools"] = serde_json::json!([{
        "name": "mcp__subc__magic-context_ctx_reduce",
        "description": "Queue context removal",
        "input_schema": {
            "type": "object",
            "properties": { "drop": { "type": "string" } },
            "required": ["drop"],
            "additionalProperties": false
        }
    }]);
    serde_json::to_vec(&body).unwrap()
}

fn cc_append_request_body(project_root: &str, turn: usize) -> Vec<u8> {
    let messages: Vec<serde_json::Value> = (0..=turn)
        .map(|t| serde_json::json!({ "role": "user", "content": format!("message-{t}") }))
        .collect();
    serde_json::to_vec(&serde_json::json!({
        "model": "claude-haiku-4-5",
        "tools": [],
        "system": [
            { "type": "text", "text": format!("- Primary working directory: {project_root}") }
        ],
        "messages": messages,
        "stream": true
    }))
    .unwrap()
}

/// Drive a CC request through the proxy carrying the given session-id header.
async fn drive_cc_request(proxy_addr: &str, session_id: &str, body: &[u8]) -> Vec<u8> {
    drive_cc_request_hdrs(proxy_addr, session_id, None, None, body).await
}

/// Drive a CC request carrying optional `x-ck-instance` (the per-launch instance
/// token) and `x-claude-code-agent-id` (present ⇒ a subagent turn) headers, on top
/// of the standard session-id. Used to exercise the session.resolve facade + the
/// parent/subagent lineage keying end-to-end.
async fn drive_cc_request_hdrs(
    proxy_addr: &str,
    session_id: &str,
    instance_token: Option<&str>,
    agent_id: Option<&str>,
    body: &[u8],
) -> Vec<u8> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    // See `common::CONNECT_TIMEOUT`: an unbounded connect can hang indefinitely rather
    // than fail when a listener's accept queue is saturated.
    let mut stream =
        match tokio::time::timeout(common::CONNECT_TIMEOUT, TcpStream::connect(proxy_addr)).await {
            Ok(result) => result.unwrap(),
            Err(_) => panic!(
                "could not connect to the gateway at {proxy_addr} within {:?} \
             (session {session_id})",
                common::CONNECT_TIMEOUT
            ),
        };
    let mut headers = format!(
        "POST /v1/messages?beta=true HTTP/1.1\r\n\
         Host: api.anthropic.com\r\n\
         Authorization: Bearer sk-ant-oat01-E2ETOKEN\r\n\
         Content-Type: application/json\r\n\
         X-Claude-Code-Session-Id: {session_id}\r\n",
    );
    if let Some(tok) = instance_token {
        headers.push_str(&format!("x-ck-instance: {tok}\r\n"));
    }
    if let Some(aid) = agent_id {
        headers.push_str(&format!("x-claude-code-agent-id: {aid}\r\n"));
    }
    headers.push_str(&format!(
        "Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    ));
    stream.write_all(headers.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    stream.flush().await.unwrap();
    let mut buf = Vec::new();
    // Read to EOF under a bound. The gateway closes the connection when the response
    // completes, so an unbounded read here waits forever if the response never
    // finishes, and the test then dies to an outer timeout that cannot say which of
    // its several requests stalled. The bound converts that into a named failure.
    // It is far above any legitimate response: every request in these tests is served
    // by a loopback mock, and the gateway's own transform budget is shorter still.
    match tokio::time::timeout(Duration::from_secs(90), stream.read_to_end(&mut buf)).await {
        Ok(result) => {
            result.unwrap();
        }
        Err(_) => panic!(
            "gateway response never completed within 90s (session {session_id}, \
             instance {instance_token:?}, agent {agent_id:?}); read {} bytes so far",
            buf.len()
        ),
    }
    buf
}

/// A real supervised gateway must finish its epoch check without a restart when
/// Magic Context's status op spends the entire startup budget opening its store.
#[tokio::test]
#[ignore = "builds ck-subc in ../subconscious and binds loopback ports"]
async fn attach_epoch_recheck_recovers_from_store_opening_without_restart() {
    let (upstream_port, _) = spawn_mock_upstream().await;
    let daemon = start_real_daemon(upstream_port, Some(MOCK_TRANSFORM_ID)).await;
    let refusals = Arc::new(AtomicU64::new(5));
    spawn_mock_transform_handler(
        &daemon.connection_file,
        MockTransform {
            unavailable: Arc::new(AtomicBool::new(false)),
            status_failures_remaining: Arc::clone(&refusals),
            guidance_failures_remaining: Arc::default(),
            usage_seen: Arc::default(),
            reduce_seen: Arc::default(),
            transform_seen: Arc::default(),
            fold_boundary: Arc::new(Mutex::new((None, Vec::new()))),
            reply_pages: Arc::default(),
        },
    );
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    wait_for_catalog(&mut consumer, MOCK_TRANSFORM_ID, SETUP_TIMEOUT).await;
    let project_root = unique_temp_dir("thalamus-epoch-recheck");
    common::create_private_dir_all(&project_root).unwrap();
    let route = route_open(&mut consumer, &project_root, "sess-epoch-recheck", 1).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut corr = 2;
    let startup = loop {
        let status = proxy_status(&mut consumer, route, corr).await;
        corr += 1;
        if status["transform_installed"] == true {
            assert_eq!(
                status["attach_epoch_check"]["status"], "unreachable",
                "{status}"
            );
            break status;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "pipeline never installed: {status}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let recovered = loop {
        let status = proxy_status(&mut consumer, route, corr).await;
        corr += 1;
        if status["attach_epoch_check"]["status"] == "ok" {
            break status;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "epoch check never recovered: {status}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(refusals.load(Ordering::SeqCst), 0);
    assert!(
        recovered["attach_epoch_check"]["rechecks"]
            .as_u64()
            .unwrap()
            > 0
    );
    assert!(
        recovered["attach_epoch_check"]["observed_at_ms"]
            .as_u64()
            .unwrap()
            > startup["attach_epoch_check"]["observed_at_ms"]
                .as_u64()
                .unwrap()
    );
    assert_eq!(recovered["transform_installed"], true);
}

/// A startup guidance outage must recover in the same gateway process. Until it
/// recovers, the advertised reduce surface cannot be forwarded without guidance.
#[tokio::test]
#[ignore = "builds ck-subc in ../subconscious and binds loopback ports"]
async fn guidance_recheck_recovers_from_store_opening_and_transforms_later_turn() {
    let (upstream_port, upstream_record) = spawn_mock_upstream().await;
    let daemon = start_real_daemon(upstream_port, Some(MOCK_TRANSFORM_ID)).await;
    let failures = Arc::new(AtomicU64::new(4));
    let transforms: TransformCapture = Arc::default();
    spawn_mock_transform_handler(
        &daemon.connection_file,
        MockTransform {
            unavailable: Arc::new(AtomicBool::new(false)),
            status_failures_remaining: Arc::default(),
            guidance_failures_remaining: Arc::clone(&failures),
            usage_seen: Arc::default(),
            reduce_seen: Arc::default(),
            transform_seen: Arc::clone(&transforms),
            fold_boundary: Arc::new(Mutex::new((None, Vec::new()))),
            reply_pages: Arc::default(),
        },
    );
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    wait_for_catalog(&mut consumer, MOCK_TRANSFORM_ID, SETUP_TIMEOUT).await;
    let project_root = unique_temp_dir("thalamus-guidance-recheck");
    common::create_private_dir_all(&project_root).unwrap();
    let route = route_open(&mut consumer, &project_root, "sess-guidance-recheck", 1).await;
    wait_installed(&mut consumer, route).await;
    let startup = proxy_status(&mut consumer, route, 100).await;
    assert_eq!(startup["guidance_smoke"]["enabled"], false, "{startup}");
    let addr = startup["bound_addr"].as_str().unwrap();
    let body = cc_request_body_with_reduce(&project_root.to_string_lossy(), "guidance-recovery");
    let refused = drive_cc_request(addr, "sess-guidance-recheck", &body).await;
    assert!(
        refused.starts_with(b"HTTP/1.1 503"),
        "{}",
        String::from_utf8_lossy(&refused)
    );
    assert!(
        upstream_record.lock().unwrap().is_none(),
        "guidance-off turn reached upstream"
    );
    assert!(
        transforms.lock().unwrap().is_empty(),
        "mismatched surface reached transform"
    );
    let counted = proxy_status(&mut consumer, route, 101).await;
    assert_eq!(counted["transform"]["turns_observed"], 1);
    assert_eq!(counted["transform"]["unavailable"], 1);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(40);
    let mut corr = 102;
    let recovered = loop {
        let status = proxy_status(&mut consumer, route, corr).await;
        corr += 1;
        if status["guidance_smoke"]["enabled"] == true {
            break status;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "guidance never recovered: {status}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(failures.load(Ordering::SeqCst), 0);
    assert_eq!(recovered["guidance_smoke"]["retries"], 2);
    let response = drive_cc_request(addr, "sess-guidance-recheck", &body).await;
    assert!(
        response.starts_with(b"HTTP/1.1 200"),
        "{}",
        String::from_utf8_lossy(&response)
    );
    assert_eq!(transforms.lock().unwrap().len(), 1);
    let sent: serde_json::Value =
        serde_json::from_slice(upstream_record.lock().unwrap().as_ref().unwrap()).unwrap();
    assert_eq!(sent["messages"][0]["content"][0]["text"], "SUMMARY");
    assert!(sent["system"].as_array().unwrap().last().unwrap()["text"]
        .as_str()
        .unwrap()
        .contains("FULL GUIDANCE"));
    let final_status = proxy_status(&mut consumer, route, corr).await;
    assert_eq!(final_status["transform"]["rewritten"], 1);
    assert_eq!(final_status["transform"]["turns_observed"], 2);
}

/// The module's consumer routes to a real transform over subc. Healthy output is
/// forwarded; when the transform cannot produce an array the turn is refused rather than
/// served from the harness's own.
#[tokio::test]
#[ignore = "builds ck-subc in ../subconscious and binds loopback ports"]
async fn transform_pipeline_forwards_transformed_and_refuses_when_unavailable() {
    let (upstream_port, upstream_record) = spawn_mock_upstream().await;
    let daemon = start_real_daemon(upstream_port, Some(MOCK_TRANSFORM_ID)).await;

    // Stand up the mock transform so the proxy's consumer route can bind to it.
    let unavailable = spawn_mock_transform(&daemon.connection_file);

    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    wait_for_catalog(&mut consumer, MOCK_TRANSFORM_ID, SETUP_TIMEOUT).await;

    // Discover the proxy's bound listener + confirm the pipeline installed.
    let project_root = unique_temp_dir("thalamus-p2-project");
    common::create_private_dir_all(&project_root).unwrap();
    let project_root_s = project_root.to_string_lossy().to_string();
    let route_channel = route_open(&mut consumer, &project_root, "sess-p2", 1).await;
    let status = proxy_status(&mut consumer, route_channel, 2).await;
    let bound_addr = status["bound_addr"].as_str().unwrap().to_string();

    let body = cc_request_body(&project_root_s, "turn-1");

    // The consumer route to the transform opens lazily on first request; retry the
    // healthy drive until the upstream sees Magic Context's complete output rendered through the
    // shared Anthropic encoder. m0 (synthetic, array-form) carries the message cache marker; the
    // newest tail here has scalar content provenance, so it is left scalar and UNMARKED — marking
    // it would force it to array form for one turn and flip its bytes back when the marker
    // relocated, busting the prompt-cache prefix (the scalar-tail cache-bust fix).
    let is_full_array = |bytes: &[u8]| -> bool {
        serde_json::from_slice::<serde_json::Value>(bytes)
            .ok()
            .and_then(|v| {
                let msgs = v["messages"].as_array()?.clone();
                Some(
                    msgs.len() == 2
                        && msgs[0]["content"][0]["text"] == "SUMMARY"
                        && msgs[0]["content"][0]["cache_control"]["type"] == "ephemeral"
                        && msgs[1]["content"] == "second-turn-1"
                        && msgs[1]["content"]["cache_control"].is_null(),
                )
            })
            .unwrap_or(false)
    };
    let mut healthy_ok = false;
    for _ in 0..40 {
        let _ = drive_cc_request(&bound_addr, "sess-p2", &body).await;
        let got = upstream_record.lock().unwrap().clone();
        if let Some(got) = got {
            if is_full_array(&got) {
                healthy_ok = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        healthy_ok,
        "healthy transform must forward MC's complete encoded output array"
    );
    // The upstream sees Magic Context's full output array, while the raw top-level system keeps
    // its authored first block and receives frozen guidance only at the end.
    let transformed = upstream_record.lock().unwrap().clone().unwrap();
    let tv: serde_json::Value = serde_json::from_slice(&transformed).unwrap();
    assert_eq!(tv["messages"][0]["content"][0]["text"], "SUMMARY");
    assert_eq!(
        tv["messages"][0]["content"][0]["cache_control"]["type"], "ephemeral",
        "m0 carries the message cache marker"
    );
    // The scalar-provenance tail stays a scalar string and is NOT marked, so its bytes do not
    // oscillate array<->scalar as the marker relocates across append-only turns.
    assert_eq!(tv["messages"][1]["content"], "second-turn-1");
    assert!(
        tv["messages"][1]["content"].is_string(),
        "scalar tail stays scalar (unmarked)"
    );
    assert!(tv["system"][0]["text"]
        .as_str()
        .unwrap()
        .contains("Primary working directory"));
    assert!(tv["system"].as_array().unwrap().last().unwrap()["text"]
        .as_str()
        .unwrap()
        .contains("REDUCE-LESS GUIDANCE"));

    // proxy.status telemetry proves the transform was REACHED and rewrote (not a
    // degrade that happened to look identical): exactly one rewritten, no
    // unavailable yet. This is what makes a live passthrough/fold drive non-vacuous.
    let status_rw = proxy_status(&mut consumer, route_channel, 5).await;
    assert_eq!(
        status_rw["transform"]["rewritten"], 1,
        "status must report the healthy rewrite"
    );
    assert_eq!(
        status_rw["transform"]["unavailable"], 0,
        "no degrade has happened yet"
    );
    // The mock reports the epoch vocabulary above; this build compares it against its own
    // pins at attach. Asserting `ok` here is what keeps those hand-copied literals honest:
    // a mismatch classifies as a value skew, which by design keeps serving, so nothing else
    // in this suite would notice the two drifting apart.
    assert_eq!(
        status_rw["attach_epoch_check"]["status"], "ok",
        "the mock's epochs must match this build's attach pins: {}",
        status_rw["attach_epoch_check"]
    );

    // Now flip the transform UNAVAILABLE. A conversation that has been folded knows only
    // the projection we served it, so forwarding the harness's own array would silently
    // substitute a different conversation: no overlay tags, no history block, and content
    // the agent removed restored. The turn is refused instead.
    unavailable.store(true, Ordering::SeqCst);
    *upstream_record.lock().unwrap() = None;
    let refused = String::from_utf8_lossy(&drive_cc_request(&bound_addr, "sess-p2", &body).await)
        .into_owned();
    assert!(
        refused.starts_with("HTTP/1.1 503"),
        "a turn with no transform must be refused rather than served from the harness's \
         own array: {}",
        refused.lines().next().unwrap_or("")
    );
    assert!(
        upstream_record.lock().unwrap().is_none(),
        "the harness's own array reached the provider while the transform was down"
    );

    // The same holds for a request this session has never seen. An earlier form of this
    // rule exempted conversations with no fold yet; that is wrong, because the guidance
    // variant differs between the transform path and a raw forward, so even a first pass
    // would be served a different system prompt than every later one.
    //
    // A second refusal on the same session also shows that refusals compose: they arrive
    // in runs, because refusing is what makes the harness retry. It does NOT prove the
    // guards were released, which was the first claim written here -- an unavailable
    // transform never acquired a permit, so there is nothing for this arm to leak. The
    // release is proven where a permit actually exists, over a rewrite fenced by the
    // outbound gate, in a_rewrite_the_provider_would_reject_is_not_sent_to_the_provider.
    let body2 = cc_request_body(&project_root_s, "turn-2-never-seen");
    *upstream_record.lock().unwrap() = None;
    let refused2 = String::from_utf8_lossy(&drive_cc_request(&bound_addr, "sess-p2", &body2).await)
        .into_owned();
    assert!(
        refused2.starts_with("HTTP/1.1 503"),
        "an unseen request with the transform down must also be refused: {}",
        refused2.lines().next().unwrap_or("")
    );
    assert!(
        upstream_record.lock().unwrap().is_none(),
        "a never-folded request was still forwarded raw"
    );

    // Both refusals stay visible: as degrades, and as turns somebody was told about.
    let status_deg = proxy_status(&mut consumer, route_channel, 6).await;
    assert_eq!(
        status_deg["transform"]["rewritten"], 1,
        "still exactly one rewrite"
    );
    assert_eq!(
        status_deg["transform"]["unavailable"], 2,
        "both degrades counted as unavailable"
    );
    assert_eq!(
        status_deg["transform"]["refusals"], 2,
        "a refused turn must be visible on the status surface"
    );

    let _ = std::fs::remove_dir_all(&project_root);
}

/// The first response queues under the bare parent key. A same-session non-prefix
/// rewrite then mints a parent epoch, and the second response must queue under that
/// exact composite key rather than the stale bare session id.
#[tokio::test]
#[ignore = "builds ck-subc in ../subconscious and binds loopback ports"]
async fn response_tee_enqueues_ctx_reduce_under_exact_conversation() {
    let (upstream_port, _upstream_record) = spawn_mock_upstream_with_sse(true, REDUCE_SSE).await;
    let daemon = start_real_daemon(upstream_port, Some(MOCK_TRANSFORM_ID)).await;
    let (_unavailable, _usage, reduce_seen, _transform) =
        spawn_mock_transform_full(&daemon.connection_file);

    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    wait_for_catalog(&mut consumer, MOCK_TRANSFORM_ID, SETUP_TIMEOUT).await;
    let project_root = unique_temp_dir("thalamus-reduce-project");
    common::create_private_dir_all(&project_root).unwrap();
    let route_channel = route_open(&mut consumer, &project_root, "sess-reduce", 1).await;
    let status = proxy_status(&mut consumer, route_channel, 2).await;
    let bound_addr = status["bound_addr"].as_str().unwrap().to_string();
    for text in ["reduce-first", "reduce-second"] {
        let body = cc_request_body_with_reduce(&project_root.to_string_lossy(), text);
        let response = drive_cc_request(&bound_addr, "sess-reduce", &body).await;
        assert!(
            String::from_utf8_lossy(&response).starts_with("HTTP/1.1 200"),
            "mock upstream response must complete cleanly"
        );
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if reduce_seen.lock().unwrap().len() >= 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "ctx_reduce management call did not reach mock MC"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let calls = reduce_seen.lock().unwrap().clone();
    assert_eq!(calls.len(), 2, "each response tool_use yields one enqueue");
    assert_eq!(calls[0]["method"], "agent_drops.append");
    assert_eq!(calls[0]["v"], 1);
    assert_eq!(calls[0]["session_id"], "sess-reduce");
    let switched_key = calls[1]["session_id"].as_str().unwrap();
    assert_ne!(switched_key, "sess-reduce");
    assert!(switched_key.starts_with("sess-reduce␟"));
    assert_eq!(calls[0]["command_id"], "toolu_reduce_e2e");
    assert_eq!(calls[1]["command_id"], "toolu_reduce_e2e");
    assert_eq!(calls[0]["drop"], "3-5,9");
    assert_eq!(calls[1]["drop"], "3-5,9");

    let status = proxy_status(&mut consumer, route_channel, 3).await;
    // Both requests must report their responses as watched. The counters below start from
    // a reduction call appearing in a response, so on their own they cannot say whether a
    // response was watched at all. The opposite case is asserted where the tool authorizer
    // is tested: a declaration this build refuses must leave this counter at zero.
    assert_eq!(status["ctx_reduce"]["armed"], 2);
    assert_eq!(status["ctx_reduce"]["intercepted"], 2);
    assert_eq!(status["ctx_reduce"]["queued"], 2);
    assert_eq!(status["ctx_reduce"]["queue_dropped"], 0);
    assert_eq!(status["ctx_reduce"]["server_queued"], 2);
    assert_eq!(status["ctx_reduce"]["server_duplicate"], 0);
    assert_eq!(status["ctx_reduce"]["enqueue_failed"], 0);
    // Both deliveries finished, so nothing is outstanding. This is the only place the
    // remainder is read the way an operator reads it -- off the status surface rather than
    // off the counters directly -- so it is also what catches the count being tracked
    // correctly and never published.
    assert_eq!(status["ctx_reduce"]["resolved"], 2);
    assert_eq!(
        status["ctx_reduce"]["queued"], status["ctx_reduce"]["resolved"],
        "a delivered call is still counted as outstanding"
    );
    let _ = std::fs::remove_dir_all(project_root);
}

#[tokio::test]
#[ignore = "builds ck-subc in ../subconscious and binds loopback ports"]
async fn deferred_wrapup_binds_parent_and_delivers_machine_disposition() {
    let (upstream_port, _record) = spawn_mock_upstream().await;
    let daemon = start_real_daemon(upstream_port, Some(MOCK_TRANSFORM_ID)).await;
    let (_unavailable, _usage, command_seen, _transform) =
        spawn_mock_transform_full(&daemon.connection_file);
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    wait_for_catalog(&mut consumer, MOCK_TRANSFORM_ID, SETUP_TIMEOUT).await;

    let project_root = unique_temp_dir("thalamus-wrapup-e2e");
    common::create_private_dir_all(&project_root).unwrap();
    let route = route_open(&mut consumer, &project_root, "management", 1).await;
    let enqueued = common::raw_route_request(
        &mut consumer,
        route,
        2,
        serde_json::json!({
            "method": "session.command.enqueue",
            "params": {
                "instance_token": "instance-wrapup",
                "command": "wrapup",
                "keep": 31
            }
        }),
    )
    .await;
    assert_eq!(enqueued["result"]["status"], "queued");
    let command_id = enqueued["result"]["command_id"]
        .as_str()
        .unwrap()
        .to_string();

    let status = proxy_status(&mut consumer, route, 3).await;
    let proxy_addr = status["bound_addr"].as_str().unwrap();
    let subagent_body = cc_subagent_request_body(project_root.to_str().unwrap(), 0);
    let subagent_response = drive_cc_request_hdrs(
        proxy_addr,
        "session-wrapup",
        Some("instance-wrapup"),
        Some("abc123"),
        &subagent_body,
    )
    .await;
    assert!(String::from_utf8_lossy(&subagent_response).starts_with("HTTP/1.1 200"));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!command_seen
        .lock()
        .unwrap()
        .iter()
        .any(|request| request["method"] == "session.wrapup"));

    let body = cc_request_body(
        project_root.to_str().unwrap(),
        "deferred wrapup parent trigger",
    );
    let response = drive_cc_request_hdrs(
        proxy_addr,
        "session-wrapup",
        Some("instance-wrapup"),
        None,
        &body,
    )
    .await;
    assert!(String::from_utf8_lossy(&response).starts_with("HTTP/1.1 200"));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(request) = command_seen
            .lock()
            .unwrap()
            .iter()
            .find(|request| request["method"] == "session.wrapup")
            .cloned()
        {
            assert_eq!(request["session_id"], "session-wrapup");
            assert_eq!(request["command_id"], command_id);
            assert_eq!(request["keep"], 31);
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "deferred session.wrapup was not delivered"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let status = proxy_status(&mut consumer, route, 4).await;
    assert_eq!(status["ctx_commands"]["current_boot"]["completed"], 1);
    assert_eq!(
        status["ctx_commands"]["durable"]["retry_pending"]["count"],
        0
    );
    let _ = std::fs::remove_dir_all(&project_root);
}

#[tokio::test]
#[ignore = "builds ck-subc in ../subconscious and binds loopback ports"]
async fn usage_signal_reaches_transform_across_turns() {
    usage_signal_across_turns(false).await;
}

/// The gzip variant: real Anthropic gzips the SSE body, and the path that records
/// usage from a response must decode it before reading it back on the next turn. If
/// it recorded the raw gzipped bytes instead, turn-2 usage would silently arrive
/// absent.
#[tokio::test]
#[ignore = "builds ck-subc in ../subconscious and binds loopback ports"]
async fn usage_signal_reaches_transform_across_turns_gzip() {
    usage_signal_across_turns(true).await;
}

async fn usage_signal_across_turns(gzip: bool) {
    let (upstream_port, _upstream_record) = spawn_mock_upstream_encoded(gzip).await;
    let daemon = start_real_daemon(upstream_port, Some(MOCK_TRANSFORM_ID)).await;
    let (_unavailable, usage_seen, transform_seen) =
        spawn_mock_transform_capturing(&daemon.connection_file);

    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    wait_for_catalog(&mut consumer, MOCK_TRANSFORM_ID, SETUP_TIMEOUT).await;

    let project_root = unique_temp_dir("thalamus-usage-project");
    common::create_private_dir_all(&project_root).unwrap();
    let project_root_s = project_root.to_string_lossy().to_string();
    let route_channel = route_open(&mut consumer, &project_root, "sess-usage", 1).await;
    let status = proxy_status(&mut consumer, route_channel, 2).await;
    let bound_addr = status["bound_addr"].as_str().unwrap().to_string();

    // Drive four turns on one stable session, each a Claude-Code-shaped request the
    // proxy will route to the transform. The turns APPEND (turn N+1's message array
    // contains turn N's as a prefix), exactly like real Claude Code — so the lineage
    // never switches and usage threads across turns. (A full-rewrite body every turn
    // would be read as a `/clear` lineage switch, which correctly starts a fresh
    // lineage with no carried usage; that is a different behavior, tested elsewhere.)
    // Between turns the prior response is fully streamed (drive_cc_request reads to
    // end), so the proxy has flushed and recorded that turn's usage before the next.
    let session = "usage-sess-1";
    for turn in 0..4 {
        let body = cc_append_request_body(&project_root_s, turn);
        // Retry the first turn until the transform is reached (its route binds lazily).
        // A retry re-sends the IDENTICAL body, which is not a lineage switch (the array
        // is unchanged), so retries never perturb the epoch.
        let mut reached = false;
        for _ in 0..40 {
            let before = usage_seen.lock().unwrap().len();
            let _ = drive_cc_request(&bound_addr, session, &body).await;
            if usage_seen.lock().unwrap().len() > before {
                reached = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(reached, "turn {turn} must reach the transform");
    }

    let seen = usage_seen.lock().unwrap().clone();
    assert!(
        seen.len() >= 4,
        "expected at least 4 transform calls, saw {}",
        seen.len()
    );
    // Turn 1 (first call): no prior response → usage absent, by design.
    assert!(
        seen[0].is_none(),
        "turn 1 must carry NO usage (no prior response observed), got {:?}",
        seen[0]
    );
    // Turn 2 onward: the prior turn's message_start usage must be present (total_input
    // = 100 + 35000 + 120 = 35220). The value matches the recorded usage and the
    // configured context limit (default 200000), proving usage is recorded from one
    // response and read back on the next request — independent of any compaction.
    let turn2 = seen[1]
        .as_ref()
        .expect("turn 2 MUST carry the usage recorded from turn 1's response");
    assert_eq!(
        turn2["current_total_input_tokens"], 35220,
        "turn 2 usage must be the prior turn's observed input tokens"
    );
    assert!(
        turn2["context_limit_tokens"].as_u64().unwrap() > 0,
        "turn 2 usage must carry a positive context limit"
    );

    let transform_requests = transform_seen.lock().unwrap();
    assert!(
        transform_requests[0]
            .get("prev_response_completed_at_ms")
            .is_none(),
        "the first actual transform request must omit an unknown predecessor completion"
    );
    let first_observed = transform_requests[0]["request_observed_at_ms"]
        .as_u64()
        .expect("the actual transform request must carry its ingress timestamp");
    let previous_completed = transform_requests[1]["prev_response_completed_at_ms"]
        .as_u64()
        .expect("the next actual transform request must carry the completed predecessor");
    let second_observed = transform_requests[1]["request_observed_at_ms"]
        .as_u64()
        .expect("the next actual transform request must carry its ingress timestamp");
    assert!(first_observed > 0);
    assert!(previous_completed > 0);
    assert!(second_observed >= previous_completed);
    drop(transform_requests);

    let _ = std::fs::remove_dir_all(&project_root);
}

/// A subagent-shaped CC request: like [`cc_append_request_body`] but with the
/// `cc_is_subagent=true` billing marker in `system[0]`, so the proxy classifies it as
/// a subagent turn (which, combined with the `x-claude-code-agent-id` header, keys it
/// as a distinct conversation and — crucially — does NOT upsert the instance map).
fn cc_subagent_request_body(project_root: &str, turn: usize) -> Vec<u8> {
    let mut messages: Vec<serde_json::Value> = (0..=turn)
        .map(|t| serde_json::json!({ "role": "user", "content": format!("sub-message-{t}") }))
        .collect();
    messages.push(serde_json::json!({
        "role": "system",
        "content": format!("runtime context\nWorking directory: {project_root}")
    }));
    serde_json::to_vec(&serde_json::json!({
        "model": "claude-haiku-4-5",
        "tools": [],
        "system": [
            { "type": "text", "text": "x-anthropic-billing-header: cc_version=2.1.187.94f; cc_entrypoint=sdk-cli; cc_is_subagent=true;" },
            { "type": "text", "text": "subagent instructions without a directory" }
        ],
        "messages": messages,
        "stream": true
    }))
    .unwrap()
}

/// Parent request in the newer native shape: the top-level prompt has no directory,
/// and the scope-bearing system message is part of the conversation array.
fn cc_native_parent_request_body(project_root: &str) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "model": "claude-haiku-4-5",
        "tools": [],
        "system": [
            { "type": "text", "text": "billing metadata" },
            { "type": "text", "text": "assistant instructions without a directory" }
        ],
        "messages": [
            { "role": "user", "content": "earlier message" },
            { "role": "system", "content": [
                { "type": "text", "text": format!("runtime context\n - Primary working directory: {project_root}") }
            ] },
            { "role": "user", "content": "current message" }
        ],
        "stream": true
    }))
    .unwrap()
}

/// session.resolve returns the human's PARENT conversation for an instance token —
/// never a subagent's — and follows a `/clear` to the new epoch. Exercised end to end
/// through the real module: the serve loop upserts the map on parent requests, and the
/// management op reads it. This is the facade contract the magic-context module (the
/// compaction transform that consumes this proxy) integrates against for its ctx_*
/// tools.
#[tokio::test]
#[ignore = "builds ck-subc in ../subconscious and binds loopback ports"]
async fn session_resolve_returns_parent_never_subagent_and_follows_clear() {
    let (upstream_port, _rec) = spawn_mock_upstream().await;
    let daemon = start_real_daemon(upstream_port, Some(MOCK_TRANSFORM_ID)).await;
    let (_unavailable, _usage_seen, transform_seen) =
        spawn_mock_transform_capturing(&daemon.connection_file);

    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    wait_for_catalog(&mut consumer, MOCK_TRANSFORM_ID, SETUP_TIMEOUT).await;

    let project_root = unique_temp_dir("thalamus-resolve-project");
    common::create_private_dir_all(&project_root).unwrap();
    let project_root_s = project_root.to_string_lossy().to_string();
    let route_channel = route_open(&mut consumer, &project_root, "sess-resolve", 1).await;
    let status = proxy_status(&mut consumer, route_channel, 2).await;
    let bound_addr = status["bound_addr"].as_str().unwrap().to_string();

    let session = "resolve-sess-1";
    let token = "inst-token-abc";
    let mut corr = 3u64;

    // (a) Drive a PARENT turn under the instance token; retry until the upsert lands
    // (the route binds lazily). session.resolve then returns the parent key, which at
    // epoch 0 is the BARE session_id (backward-compatible, no delimiter).
    let mut resolved = serde_json::Value::Null;
    for turn in 0..40 {
        let body = cc_native_parent_request_body(&project_root_s);
        let _ = drive_cc_request_hdrs(&bound_addr, session, Some(token), None, &body).await;
        let r = session_resolve(&mut consumer, route_channel, corr, token).await;
        corr += 1;
        if !r["session_id"].is_null() {
            resolved = r;
            break;
        }
        // A later turn appends so the lineage never switches during warm-up.
        let _ = turn;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let parent_key = resolved["session_id"]
        .as_str()
        .expect("session.resolve must resolve the parent after a parent request")
        .to_string();
    assert_eq!(
        parent_key, session,
        "parent at epoch 0 resolves to the bare session_id"
    );
    assert!(
        !parent_key.contains('\u{241f}'),
        "the parent key carries no delimiter at epoch 0"
    );
    assert!(
        !transform_seen.lock().unwrap().is_empty(),
        "the request with only an in-array scope must reach the real transform path before the instance mapping can publish"
    );

    // (a cont.) A SUBAGENT turn under the SAME instance token must NOT change the
    // resolution — a subagent shares the token but never becomes the resolve target.
    let sub_body = cc_subagent_request_body(&project_root_s, 0);
    let _ = drive_cc_request_hdrs(
        &bound_addr,
        session,
        Some(token),
        Some("a4668d5e43e7bd62d"),
        &sub_body,
    )
    .await;
    let after_sub = session_resolve(&mut consumer, route_channel, corr, token).await;
    corr += 1;
    assert_eq!(
        after_sub["session_id"].as_str(),
        Some(parent_key.as_str()),
        "a subagent turn must not change session.resolve (still the parent key)"
    );

    // (c) A parent `/clear` (a non-prefix body) bumps the epoch; the next parent
    // request upserts the NEW key, and session.resolve follows to it.
    let cleared_body = serde_json::to_vec(&serde_json::json!({
        "model": "claude-haiku-4-5",
        "tools": [],
        "system": [
            { "type": "text", "text": format!("- Primary working directory: {project_root_s}") }
        ],
        "messages": [ { "role": "user", "content": "fresh conversation after clear" } ],
        "stream": true
    }))
    .unwrap();
    let mut cleared_key = parent_key.clone();
    for _ in 0..40 {
        let _ = drive_cc_request_hdrs(&bound_addr, session, Some(token), None, &cleared_body).await;
        let r = session_resolve(&mut consumer, route_channel, corr, token).await;
        corr += 1;
        if let Some(k) = r["session_id"].as_str() {
            if k != parent_key {
                cleared_key = k.to_string();
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_ne!(
        cleared_key, parent_key,
        "a /clear must move session.resolve to a new epoch key"
    );
    assert!(
        cleared_key.starts_with(session) && cleared_key.contains('\u{241f}'),
        "the post-/clear key is the session_id plus an epoch suffix: {cleared_key}"
    );

    // (e) An unknown token resolves to null (magic-context then surfaces "launch via
    // the wrapper"), never a guess.
    let unknown = session_resolve(&mut consumer, route_channel, corr, "no-such-token").await;
    assert!(
        unknown["session_id"].is_null(),
        "an unknown instance token must resolve to null"
    );

    let _ = std::fs::remove_dir_all(&project_root);
}

async fn wait_installed(consumer: &mut TcpStream, route: common::Route) -> String {
    tokio::time::timeout(Duration::from_secs(30), async {
        for corr in 10.. {
            let status = proxy_status(consumer, route, corr).await;
            if status["transform_installed"] == true {
                return status["bound_addr"].as_str().unwrap().to_owned();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        unreachable!()
    })
    .await
    .expect("configured pipeline must install")
}

/// A production-shaped gateway serves an ordinary managed turn with nothing registered
/// beside the transform itself.
///
/// The gateway is configured to require its transform, and the only peer module offers
/// the `transform` tool and no internal service. The first turn after the pipeline
/// installs must be transformed and forwarded: the provider receives Magic Context's
/// folded array and the harness receives the provider's reply. A gateway that depended
/// on any further service would refuse this turn with a 503 and send the provider
/// nothing, which is what the assertions on the upstream catch.
#[tokio::test]
#[ignore = "builds the pinned daemon and binds loopback ports"]
async fn ordinary_managed_turn_is_transformed_and_forwarded_with_only_the_transform_registered() {
    let (upstream_port, upstream_record) = spawn_mock_upstream().await;
    let daemon = start_real_daemon(upstream_port, Some(MOCK_TRANSFORM_ID)).await;
    assert_ordinary_managed_turn(&daemon, upstream_record).await;
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "builds the pinned daemon and binds loopback ports"]
async fn real_daemon_descriptor_nonce_transforms_and_forwards_outbound_turn() {
    let rig = new_real_daemon_run("descriptor-outbound");
    let wrapper = descriptor_only_gateway(&rig);
    let (upstream_port, upstream_record) = spawn_mock_upstream().await;
    let daemon =
        start_real_daemon_running(upstream_port, Some(MOCK_TRANSFORM_ID), wrapper, rig).await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    let response = common::control_rpc(
        &mut consumer,
        1,
        serde_json::json!({ "op": "supervisor.provenance", "module_id": MODULE_ID }),
    )
    .await;
    let provenance: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(
        provenance["modules"][0]["module_declared"]["build"]["launch_nonce_source"], "fd",
        "gateway must declare descriptor provenance: {provenance}"
    );
    assert_ordinary_managed_turn(&daemon, upstream_record).await;
}

async fn assert_ordinary_managed_turn(
    daemon: &RealDaemon,
    upstream_record: Arc<Mutex<Option<Vec<u8>>>>,
) {
    let manifest = mock_transform_manifest();
    assert!(
        manifest
            .provides
            .iter()
            .all(|role| matches!(role, ProviderRole::ToolProvider { .. })),
        "the peer must register the transform tool and nothing else"
    );

    let (_unavailable, _usage, transform_seen) =
        spawn_mock_transform_capturing(&daemon.connection_file);
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    wait_for_catalog(&mut consumer, MOCK_TRANSFORM_ID, SETUP_TIMEOUT).await;
    let route = route_open(&mut consumer, &daemon.rig, "only-transform", 1).await;
    let bound = wait_installed(&mut consumer, route).await;

    let body = cc_request_body(daemon.rig.to_str().unwrap(), "only-transform");
    let response = drive_cc_request(&bound, "only-transform", &body).await;
    let response_text = String::from_utf8_lossy(&response);
    assert!(
        response_text.starts_with("HTTP/1.1 200"),
        "an ordinary managed turn must be served, not refused: {response_text}"
    );
    assert_eq!(
        transform_seen.lock().unwrap().len(),
        1,
        "the turn must go through the transform exactly once"
    );
    let sent = upstream_record
        .lock()
        .unwrap()
        .clone()
        .expect("the provider must receive the turn");
    assert_ne!(sent, body, "the provider must not receive the raw array");
    let sent: serde_json::Value = serde_json::from_slice(&sent).unwrap();
    assert_eq!(
        sent["messages"][0]["content"][0]["text"], "SUMMARY",
        "the provider must receive the transformed array"
    );
    let status = proxy_status(&mut consumer, route, 2).await;
    assert_eq!(status["transform"]["turns_observed"], 1);
    assert_eq!(status["transform"]["rewritten"], 1);
    assert_eq!(status["transform"]["refusals"], 0);
}

/// A gateway supervised by a real daemon, with a wrapper shell between them that records
/// the gateway's pid and, once it ends, its exit status. The daemon only ever sees the
/// wrapper, so the test -- not the daemon -- is the one witness to how the gateway ended.
struct WitnessedGateway {
    daemon: RealDaemon,
    pid_file: PathBuf,
    exit_file: PathBuf,
}

async fn start_witnessed_gateway() -> WitnessedGateway {
    let (upstream_port, _) = spawn_mock_upstream().await;
    let rig = new_real_daemon_run("lifecycle");
    let pid_file = rig.join("gateway.pid");
    let exit_file = rig.join("gateway.exit");
    let wrapper = rig.join("gateway-wrapper.sh");
    let gateway = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus"));
    // Backgrounded then waited on, so `$!` names the gateway itself rather than a
    // subshell, and `$?` after `wait` is its exit status: its own code for an exit,
    // 128 plus the signal number for a death by signal.
    let script = format!(
        "#!/bin/sh\n\"{gateway}\" \"$@\" &\nchild=$!\necho \"$child\" > \"{pid}\"\nwait \"$child\"\necho \"$?\" > \"{exit}\"\n",
        gateway = gateway.display(),
        pid = pid_file.display(),
        exit = exit_file.display(),
    );
    std::fs::write(&wrapper, script).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let daemon = start_real_daemon_running(upstream_port, None, wrapper, rig).await;
    // Registration means the handshake finished, so what follows exercises a serving
    // gateway rather than one that lost its daemon mid-handshake, which is an error exit
    // on a different path.
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    WitnessedGateway {
        daemon,
        pid_file,
        exit_file,
    }
}

impl WitnessedGateway {
    fn gateway_pid(&self) -> String {
        std::fs::read_to_string(&self.pid_file)
            .expect("the wrapper records the gateway pid before the gateway registers")
            .trim()
            .to_string()
    }

    /// The gateway's exit status once it has ended, or `None` if it is still running
    /// when `within` expires.
    async fn exit_status(&self, within: Duration) -> Option<i32> {
        let deadline = tokio::time::Instant::now() + within;
        loop {
            if let Ok(text) = std::fs::read_to_string(&self.exit_file) {
                if let Ok(code) = text.trim().parse() {
                    return Some(code);
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
}

/// The daemon asks a module to stop by closing its connection -- at a shutdown and at
/// every supervised restart -- so a gateway must end on its own when that happens.
///
/// The daemon is killed outright here rather than asked to shut down, because a daemon
/// shutting down gracefully signals its modules after a deadline and the test could not
/// tell a gateway that stopped from one that was stopped. A killed daemon sends nothing:
/// the only thing the gateway observes is its connection closing.
#[tokio::test]
#[ignore = "builds ck-subc in ../subconscious and binds loopback ports"]
async fn gateway_exits_cleanly_when_its_daemon_connection_closes() {
    let witnessed = start_witnessed_gateway().await;
    let daemon_pid = witnessed.daemon.process_group.to_string();
    let killed = std::process::Command::new("/bin/kill")
        .args(["-KILL", &daemon_pid])
        .status()
        .unwrap();
    assert!(killed.success(), "could not kill the daemon");

    // Every other module in the fleet exits within about three seconds of this; the
    // bound leaves room for a loaded host without approaching the daemon's own 25 s
    // shutdown deadline, which is the delay this exists to remove.
    let status = witnessed.exit_status(Duration::from_secs(10)).await;
    assert_eq!(
        status,
        Some(0),
        "gateway pid {} did not exit cleanly within 10 s of its daemon connection \
         closing (None means it is still running)",
        witnessed.gateway_pid()
    );
}

/// The counterpart: a gateway asked to stop by signal dies by that signal rather than
/// catching it and reporting success. Kept beside the EOF test so the two endings stay
/// distinguishable -- a change that turned SIGTERM into a clean exit, or EOF into a
/// signal death, fails one of them by name.
#[tokio::test]
#[ignore = "builds ck-subc in ../subconscious and binds loopback ports"]
async fn gateway_dies_by_signal_on_sigterm() {
    let witnessed = start_witnessed_gateway().await;
    let gateway_pid = witnessed.gateway_pid();
    let signalled = std::process::Command::new("/bin/kill")
        .args(["-TERM", &gateway_pid])
        .status()
        .unwrap();
    assert!(
        signalled.success(),
        "could not signal gateway pid {gateway_pid}"
    );

    let status = witnessed.exit_status(Duration::from_secs(10)).await;
    assert_eq!(
        status,
        Some(128 + 15),
        "gateway pid {gateway_pid} did not die by SIGTERM (None means it is still running)"
    );
}

/// Whether `pid` is still a running process. A zombie counts as ended: it has exited and
/// holds nothing, and one this test process spawned stays in the table as a zombie
/// because the test deliberately never waits on it.
fn process_is_running(pid: u32) -> bool {
    let output = std::process::Command::new("/bin/ps")
        .args(["-o", "stat=", "-p", &pid.to_string()])
        .output()
        .expect("run ps");
    let stat = String::from_utf8_lossy(&output.stdout);
    let stat = stat.trim();
    !stat.is_empty() && !stat.starts_with('Z')
}

fn print_orphan_sweep_timeout(
    daemon_pid: u32,
    gateway_pid: u32,
    before_sweep: &str,
    marker: &str,
    reaped: &[orphan_sweep::Reaped],
) {
    let signalled: Vec<_> = reaped.iter().map(|r| (r.pid, &r.line)).collect();
    eprintln!("orphan sweep timeout: reaped (pid, line) = {signalled:?}");
    let daemon_before = orphan_sweep::parse_listing(before_sweep)
        .into_iter()
        .find(|p| p.pid == daemon_pid);
    eprintln!(
        "daemon {daemon_pid} in pre-sweep listing = {}, daemon_run_owner = {:?}, line = {:?}",
        daemon_before.is_some(),
        daemon_before
            .as_ref()
            .and_then(|p| orphan_sweep::daemon_run_owner(&p.command, marker)),
        daemon_before.as_ref().map(|p| &p.command),
    );
    for pid in [daemon_pid, gateway_pid] {
        let proc_dir = PathBuf::from(format!("/proc/{pid}"));
        match std::fs::read_to_string(proc_dir.join("status")) {
            Ok(status) => {
                for line in status.lines().filter(|line| {
                    [
                        "State:", "PPid:", "Pgid:", "NSpgid:", "SigBlk:", "SigIgn:", "SigCgt:",
                    ]
                    .iter()
                    .any(|field| line.starts_with(field))
                }) {
                    eprintln!("/proc/{pid}/status {line}");
                }
            }
            Err(error) => eprintln!("/proc/{pid}/status unavailable: {error}"),
        }
        match std::fs::read(proc_dir.join("cmdline")) {
            Ok(cmdline) => eprintln!(
                "/proc/{pid}/cmdline = {:?}",
                String::from_utf8_lossy(&cmdline).replace('\0', " ")
            ),
            Err(error) => eprintln!("/proc/{pid}/cmdline unavailable: {error}"),
        }
        // Linux status has NSpgid rather than Pgid; ps also supplies the group on macOS.
        let identity = std::process::Command::new("/bin/ps")
            .args([
                "-o",
                "pid=,ppid=,pgid=,stat=,command=",
                "-p",
                &pid.to_string(),
            ])
            .output();
        eprintln!("pid {pid} identity (pid, ppid, pgid, stat, command) = {identity:?}");
        // /bin/kill -0 calls kill(pid, 0) without delivering a signal to the process.
        let probe = std::process::Command::new("/bin/kill")
            .args(["-0", "--", &pid.to_string()])
            .output();
        eprintln!("kill({pid}, 0) = {probe:?}");
    }
}

/// The production daemon and gateway in a listing, if they are running: the processes
/// the sweep must never touch however it is changed.
fn production_processes(listing: &str) -> Vec<(u32, String)> {
    let home = std::env::var("HOME").expect("HOME");
    let daemon = format!("{home}/.local/share/cortexkit/bin/ck-subc");
    let gateway = format!(
        "{home}/.local/share/cortexkit/bin/ck-thalamus --subc {home}/.local/share/cortexkit/run/subc-connection.json"
    );
    orphan_sweep::parse_listing(listing)
        .into_iter()
        .filter(|p| {
            p.command.split_whitespace().next() == Some(daemon.as_str())
                || p.command.starts_with(&format!("{gateway} "))
                || p.command == gateway
        })
        .map(|p| (p.pid, p.command))
        .collect()
}

/// A daemon whose harness died is reaped by the startup sweep, its gateway goes with
/// it, and nothing outside this harness's runs root is touched.
///
/// The harness's death is staged rather than performed: the run directory names as its
/// owner a stand-in process rather than this test, the `RealDaemon` is forgotten so its
/// `Drop` never runs, and the stand-in is then killed, which leaves exactly what a killed
/// harness leaves. Everything else is the ordinary rig. The stand-in lives until setup is
/// done because other tests' startup sweeps run concurrently and would, correctly, reap
/// a daemon whose owner was already dead while this test was still starting it.
///
/// A concurrent sweep may also reap the daemon in the moment between the stand-in's
/// death and this test's own sweep, so what is asserted is that the daemon and gateway
/// are gone, not which sweep signalled them.
#[tokio::test]
#[ignore = "builds ck-subc in ../subconscious and binds loopback ports"]
async fn startup_sweep_reaps_an_orphaned_daemon_and_its_gateway_and_nothing_else() {
    let runs_root = evidence::runs_root();
    let marker = runs_root.to_str().expect("runs root is UTF-8").to_string();
    let at_start = orphan_sweep::process_listing(&runs_root).expect("process listing");
    let production = production_processes(&at_start);
    eprintln!("production processes at start: {production:?}");

    let mut stand_in = std::process::Command::new("/bin/sleep")
        .arg("600")
        .spawn()
        .expect("spawn the stand-in harness");
    let dead_owner = stand_in.id();
    sweep_orphans_from_earlier_runs();
    let rig = evidence::new_run_owned_by("orphan", dead_owner);
    let (upstream_port, _) = spawn_mock_upstream().await;
    let gateway = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus"));
    let daemon = start_real_daemon_running(upstream_port, None, gateway, rig).await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    drop(consumer);

    let daemon_pid = daemon.process_group;
    let subc_arg = format!("--subc {}", daemon.connection_file.display());
    let before_sweep = orphan_sweep::process_listing(&runs_root).expect("process listing");
    let gateway_pid = orphan_sweep::parse_listing(&before_sweep)
        .into_iter()
        .find(|p| {
            orphan_sweep::gateway_run_owner(&p.command, &marker) == Some(dead_owner)
                && p.command.contains(&subc_arg)
        })
        .map(|p| p.pid)
        .expect("the registered gateway is in the listing");
    // Never dropped, so the daemon is left running exactly as a killed harness leaves it.
    std::mem::forget(daemon);
    stand_in.kill().expect("kill the stand-in harness");
    // Reaped so it leaves the process table rather than lingering as a zombie that would
    // still look like a running owner.
    stand_in.wait().expect("reap the stand-in harness");

    let reaped = orphan_sweep::sweep(&runs_root);
    let reaped_pids: Vec<u32> = reaped.iter().map(|r| r.pid).collect();
    for r in &reaped {
        assert!(
            orphan_sweep::daemon_run_owner(&r.line, &marker).is_some()
                || orphan_sweep::gateway_run_owner(&r.line, &marker).is_some(),
            "the sweep signalled pid {} which is not under the runs root: {}",
            r.pid,
            r.line
        );
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while process_is_running(daemon_pid) || process_is_running(gateway_pid) {
        if tokio::time::Instant::now() >= deadline {
            print_orphan_sweep_timeout(daemon_pid, gateway_pid, &before_sweep, &marker, &reaped);
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "within 10 s of the sweep: daemon {daemon_pid} running = {}, gateway {gateway_pid} running = {}",
            process_is_running(daemon_pid),
            process_is_running(gateway_pid)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let after = orphan_sweep::process_listing(&runs_root).expect("process listing");
    let still_there: Vec<(u32, String)> = production_processes(&after);
    for process in &production {
        assert!(
            still_there.contains(process),
            "production process {process:?} changed across the sweep; now {still_there:?}"
        );
    }
    // Processes come and go on a shared machine, so a vanished pid alone proves nothing;
    // what must hold is that none that vanished from outside the runs root was one the
    // sweep signalled.
    let after_pids: std::collections::HashSet<u32> = orphan_sweep::parse_listing(&after)
        .into_iter()
        .map(|p| p.pid)
        .collect();
    let vanished_outside: Vec<u32> = orphan_sweep::parse_listing(&before_sweep)
        .into_iter()
        .filter(|p| !after_pids.contains(&p.pid))
        .filter(|p| {
            orphan_sweep::daemon_run_owner(&p.command, &marker).is_none()
                && orphan_sweep::gateway_run_owner(&p.command, &marker).is_none()
        })
        .map(|p| p.pid)
        .collect();
    let touched_outside: Vec<&u32> = vanished_outside
        .iter()
        .filter(|pid| reaped_pids.contains(pid))
        .collect();
    assert!(
        touched_outside.is_empty(),
        "the sweep signalled processes outside the runs root: {touched_outside:?}"
    );
    eprintln!(
        "signalled {reaped_pids:?}; {} unrelated processes ended on their own meanwhile",
        vanished_outside.len()
    );
}

/// A conversation body with the given messages and a project scope the gateway can read.
fn cc_messages_body(project_root: &str, messages: serde_json::Value) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "model": "claude-haiku-4-5",
        "tools": [],
        "system": [
            { "type": "text", "text": format!("- Primary working directory: {project_root}") }
        ],
        "messages": messages,
        "stream": true
    }))
    .unwrap()
}

/// POST the compaction hook's request to the gateway's cut endpoint and return the
/// decoded JSON answer.
async fn post_compaction_cut(proxy_addr: &str, body: &serde_json::Value) -> serde_json::Value {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let body = serde_json::to_vec(body).unwrap();
    let mut stream = TcpStream::connect(proxy_addr).await.unwrap();
    let head = format!(
        "POST /thalamus/v1/compaction-cut HTTP/1.1\r\nHost: 127.0.0.1\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(&body).await.unwrap();
    let mut buf = Vec::new();
    tokio::time::timeout(Duration::from_secs(30), stream.read_to_end(&mut buf))
        .await
        .expect("the cut endpoint must answer")
        .unwrap();
    let text = String::from_utf8_lossy(&buf).into_owned();
    assert!(text.starts_with("HTTP/1.1 200"), "cut endpoint: {text}");
    // The body may arrive chunked, so read the one JSON object out of it.
    serde_json::from_str(&text[text.find('{').unwrap()..=text.rfind('}').unwrap()]).unwrap()
}

/// POST a JSON body to one of the gateway's own endpoints and return the response's
/// status code and decoded JSON body.
async fn post_gateway_json(
    proxy_addr: &str,
    path: &str,
    body: &serde_json::Value,
) -> (u16, serde_json::Value) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let body = serde_json::to_vec(body).unwrap();
    let mut stream = TcpStream::connect(proxy_addr).await.unwrap();
    let head = format!(
        "POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(&body).await.unwrap();
    let mut buf = Vec::new();
    tokio::time::timeout(Duration::from_secs(30), stream.read_to_end(&mut buf))
        .await
        .expect("the gateway must answer its own endpoint")
        .unwrap();
    let text = String::from_utf8_lossy(&buf).into_owned();
    let status: u16 = text[9..12].parse().unwrap();
    let json =
        serde_json::from_str(&text[text.find('{').unwrap()..=text.rfind('}').unwrap()]).unwrap();
    (status, json)
}

/// The gateway the module installs answers the plugin's steer endpoints from a real steer
/// ledger in its own store, not with the answer a gateway without one gives. The take
/// finds nothing and a report for a send the ledger does not hold is refused by the
/// ledger itself, and neither reaches the provider.
#[tokio::test]
#[ignore = "builds the pinned daemon and binds loopback ports"]
async fn the_installed_gateway_serves_the_steer_endpoints_from_its_ledger() {
    let (upstream_port, upstream_record) = spawn_mock_upstream().await;
    let daemon = start_real_daemon(upstream_port, Some(MOCK_TRANSFORM_ID)).await;
    spawn_mock_transform_handler(
        &daemon.connection_file,
        MockTransform {
            unavailable: Arc::new(AtomicBool::new(false)),
            status_failures_remaining: Arc::default(),
            guidance_failures_remaining: Arc::default(),
            usage_seen: Arc::new(Mutex::new(Vec::new())),
            reduce_seen: Arc::new(Mutex::new(Vec::new())),
            transform_seen: Arc::new(Mutex::new(Vec::new())),
            fold_boundary: Arc::new(Mutex::new((None, Vec::new()))),
            reply_pages: Arc::default(),
        },
    );
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    wait_for_catalog(&mut consumer, MOCK_TRANSFORM_ID, SETUP_TIMEOUT).await;
    let route = route_open(&mut consumer, &daemon.rig, "steers", 1).await;
    let bound = wait_installed(&mut consumer, route).await;

    let (status, take) = post_gateway_json(
        &bound,
        "/thalamus/v1/steers/take",
        &serde_json::json!({ "session_id": "steer-e2e", "agent_id": null }),
    )
    .await;
    assert_eq!(
        (status, take.clone()),
        (200, serde_json::json!({ "steers": [] })),
        "the installed gateway must have a steer ledger: {take}"
    );
    let (status, report) = post_gateway_json(
        &bound,
        "/thalamus/v1/steers/report",
        &serde_json::json!({
            "session_id": "steer-e2e",
            "agent_id": null,
            "send_id": "never-accepted",
            "outcome": { "as": "turn" }
        }),
    )
    .await;
    assert_eq!(status, 409, "{report}");
    assert_eq!(report["ok"], serde_json::json!(false));
    assert!(
        upstream_record.lock().unwrap().is_none(),
        "the steer endpoints must never reach the provider"
    );
}

/// A compaction cut through the real daemon: a turn, a cut the hook asks the gateway for
/// (Magic Context's mock serving `session.fold_boundary` over the transform route), and a
/// post-cut turn whose transform request carries the kept messages under their MIDs,
/// `folded_through`, and no boundary.
#[tokio::test]
#[ignore = "builds the pinned daemon and binds loopback ports"]
async fn a_hook_cut_reaches_magic_context_as_kept_mids_and_folded_through() {
    let (upstream_port, upstream_record) = spawn_mock_upstream().await;
    let daemon = start_real_daemon(upstream_port, Some(MOCK_TRANSFORM_ID)).await;
    let transform_seen: TransformCapture = Arc::new(Mutex::new(Vec::new()));
    let fold_boundary: FoldBoundaryMock = Arc::new(Mutex::new((None, Vec::new())));
    spawn_mock_transform_handler(
        &daemon.connection_file,
        MockTransform {
            unavailable: Arc::new(AtomicBool::new(false)),
            status_failures_remaining: Arc::default(),
            guidance_failures_remaining: Arc::default(),
            usage_seen: Arc::new(Mutex::new(Vec::new())),
            reduce_seen: Arc::new(Mutex::new(Vec::new())),
            transform_seen: Arc::clone(&transform_seen),
            fold_boundary: Arc::clone(&fold_boundary),
            reply_pages: Arc::default(),
        },
    );
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    wait_for_catalog(&mut consumer, MOCK_TRANSFORM_ID, SETUP_TIMEOUT).await;
    let route = route_open(&mut consumer, &daemon.rig, "hook-cut", 1).await;
    let bound = wait_installed(&mut consumer, route).await;
    let root = daemon.rig.to_str().unwrap().to_string();
    let session = "hook-cut-e2e";

    // A tool arc early on, then plain turns. The mock folds the first message it is sent
    // into a summary, so the kept tail starts with a plain assistant answer: folding a
    // tool call there would strand its result and the provider-validity gate would refuse.
    let kept = [
        serde_json::json!({ "role": "assistant", "content": "reading" }),
        serde_json::json!({ "role": "user", "content": "now summarise the file" }),
    ];
    let mut first_turn = vec![
        serde_json::json!({ "role": "user", "content": "open the project" }),
        serde_json::json!({
            "role": "assistant",
            "content": [{ "type": "tool_use", "id": "toolu_e2e_1", "name": "Read", "input": {} }]
        }),
        serde_json::json!({
            "role": "user",
            "content": [{ "type": "tool_result", "tool_use_id": "toolu_e2e_1", "content": "file" }]
        }),
        serde_json::json!({ "role": "assistant", "content": "opened it" }),
        serde_json::json!({ "role": "user", "content": "read the file" }),
    ];
    first_turn.extend(kept.iter().cloned());
    let response = drive_cc_request(
        &bound,
        session,
        &cc_messages_body(&root, serde_json::Value::Array(first_turn)),
    )
    .await;
    assert!(
        String::from_utf8_lossy(&response).starts_with("HTTP/1.1 200"),
        "{}",
        String::from_utf8_lossy(&response)
    );
    let pre = transform_seen.lock().unwrap()[0].clone();
    let key = pre["session_id"].as_str().unwrap().to_string();
    let pre_mids: Vec<String> = pre["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["mid"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(pre_mids.len(), 7);
    assert!(pre.get("folded_through").is_none());

    // Magic Context has served compartments through "read the file".
    fold_boundary.lock().unwrap().0 = Some(serde_json::json!({
        "state": "served", "served_mid": pre_mids[4], "row_version": 3
    }));
    let entry = |role: &str, text: &str, calls: &[&str], results: &[&str]| {
        serde_json::json!({
            "role": role, "text": text, "tool_use_ids": calls, "tool_result_ids": results
        })
    };
    let answer = post_compaction_cut(
        &bound,
        &serde_json::json!({
            "session_id": session,
            "agent_id": null,
            "trigger": "auto",
            "messages": [
                entry("user", "open the project", &[], &[]),
                entry("assistant", "", &["toolu_e2e_1"], &[]),
                entry("user", "", &[], &["toolu_e2e_1"]),
                entry("assistant", "opened it", &[], &[]),
                entry("user", "read the file", &[], &[]),
                entry("assistant", "reading", &[], &[]),
                entry("user", "now summarise the file", &[], &[]),
                entry("assistant", "it is a file", &[], &[]),
            ]
        }),
    )
    .await;
    assert_eq!(
        answer["cut"]["index"], 5,
        "the latest clean cut at or before the boundary: {answer}"
    );
    let boundary_text = answer["cut"]["boundary_text"].as_str().unwrap().to_string();
    assert_eq!(
        fold_boundary.lock().unwrap().1,
        vec![serde_json::json!({ "method": "session.fold_boundary", "session_id": key })],
        "the boundary is asked for with the exact session id the transform carries"
    );

    // What Claude Code sends after installing the hook's array.
    let mut after = vec![serde_json::json!({ "role": "user", "content": boundary_text })];
    after.extend(kept.iter().cloned());
    after.push(serde_json::json!({ "role": "assistant", "content": "it is a file" }));
    after.push(serde_json::json!({ "role": "user", "content": "thanks" }));
    let response = drive_cc_request(
        &bound,
        session,
        &cc_messages_body(&root, serde_json::Value::Array(after)),
    )
    .await;
    assert!(
        String::from_utf8_lossy(&response).starts_with("HTTP/1.1 200"),
        "{}",
        String::from_utf8_lossy(&response)
    );

    let post = transform_seen.lock().unwrap()[1].clone();
    assert_eq!(post["session_id"], key, "no epoch bump");
    assert!(post.get("lineage_switched").is_none(), "no lineage switch");
    assert_eq!(post["folded_through"], pre_mids[4]);
    let post_mids: Vec<String> = post["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["mid"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        post_mids.len(),
        4,
        "Magic Context receives the pass without the boundary"
    );
    assert_eq!(
        post_mids[..2],
        pre_mids[5..],
        "kept messages keep their MIDs"
    );
    assert!(!post.to_string().contains(&boundary_text));
    let sent = upstream_record.lock().unwrap().clone().unwrap();
    assert!(
        !String::from_utf8_lossy(&sent).contains(&boundary_text),
        "the boundary must never reach the provider"
    );
}

/// A two-message turn whose second message is about 800 KiB of text, so the transform's
/// reply (which carries that message back) is well past the size Magic Context pages.
/// The text mixes one-, two-, three- and four-byte characters so that page cuts land
/// next to multi-byte characters and have to move back to a boundary.
fn cc_request_body_large(project_root: &str, marker: &str) -> Vec<u8> {
    let mut large = String::with_capacity(820 * 1024);
    let mut line = 0;
    while large.len() < 800 * 1024 {
        large.push_str(&format!("{marker} line {line}: xxxxxxxx é 日本語 🦀\n"));
        line += 1;
    }
    serde_json::to_vec(&serde_json::json!({
        "model": "claude-haiku-4-5",
        "tools": [],
        "system": [
            { "type": "text", "text": format!("- Primary working directory: {project_root}") }
        ],
        "messages": [
            { "role": "user", "content": format!("first-{marker}") },
            { "role": "user", "content": large }
        ],
        "stream": true
    }))
    .unwrap()
}

/// A running gateway whose transform's reply paging the test controls.
struct PagingRig {
    daemon: RealDaemon,
    upstream_record: Arc<Mutex<Option<Vec<u8>>>>,
    reply_pages: Arc<MockReplyPages>,
    consumer: TcpStream,
    route: common::Route,
    /// The gateway's HTTP listener.
    bound: String,
}

/// Starts a daemon, the gateway and a mock transform whose reply paging the test
/// controls, and returns them once the gateway's pipeline is installed.
async fn start_paging_rig(label: &str) -> PagingRig {
    let (upstream_port, upstream_record) = spawn_mock_upstream().await;
    let daemon = start_real_daemon(upstream_port, Some(MOCK_TRANSFORM_ID)).await;
    let reply_pages: Arc<MockReplyPages> = Arc::default();
    spawn_mock_transform_handler(
        &daemon.connection_file,
        MockTransform {
            unavailable: Arc::new(AtomicBool::new(false)),
            status_failures_remaining: Arc::default(),
            guidance_failures_remaining: Arc::default(),
            usage_seen: Arc::new(Mutex::new(Vec::new())),
            reduce_seen: Arc::new(Mutex::new(Vec::new())),
            transform_seen: Arc::new(Mutex::new(Vec::new())),
            fold_boundary: Arc::new(Mutex::new((None, Vec::new()))),
            reply_pages: Arc::clone(&reply_pages),
        },
    );
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    wait_for_catalog(&mut consumer, MOCK_TRANSFORM_ID, SETUP_TIMEOUT).await;
    let route = route_open(&mut consumer, &daemon.rig, label, 1).await;
    let bound = wait_installed(&mut consumer, route).await;
    PagingRig {
        daemon,
        upstream_record,
        reply_pages,
        consumer,
        route,
        bound,
    }
}

/// Drive `body` on `session` until the provider receives the transformed array, with
/// the reply sent whole. The transform's route opens lazily, so the first turns of a
/// fresh gateway can be refused before it exists.
async fn drive_until_transformed(
    bound: &str,
    session: &str,
    body: &[u8],
    upstream_record: &Arc<Mutex<Option<Vec<u8>>>>,
) -> Vec<u8> {
    for _ in 0..40 {
        *upstream_record.lock().unwrap() = None;
        let _ = drive_cc_request(bound, session, body).await;
        if let Some(got) = upstream_record.lock().unwrap().clone() {
            let value: serde_json::Value = serde_json::from_slice(&got).unwrap();
            if value["messages"][0]["content"][0]["text"] == "SUMMARY" {
                return got;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the transformed array never reached the provider");
}

/// A transform reply too large for one frame reaches the provider exactly as the same
/// reply sent whole does: the gateway asks for pages, pulls every one on its route, and
/// applies the joined reply.
#[tokio::test]
#[ignore = "builds the pinned daemon and binds loopback ports"]
async fn a_paged_transform_reply_reaches_the_provider_byte_identical_to_a_whole_one() {
    let PagingRig {
        daemon,
        upstream_record,
        reply_pages,
        mut consumer,
        route,
        bound,
    } = start_paging_rig("reply-pages").await;
    let root = daemon.rig.to_str().unwrap().to_string();
    let body = cc_request_body_large(&root, "paged");

    // The reference: the same turn, with every reply sent whole.
    let whole = drive_until_transformed(&bound, "pages-whole", &body, &upstream_record).await;
    assert!(
        reply_pages.state.lock().unwrap().paged_replies.is_empty(),
        "the reference turn was paged, so it is not a reference"
    );

    let before = proxy_status(&mut consumer, route, 1000).await;

    // The same turn on a session of its own, with large replies paged.
    reply_pages.enabled.store(true, Ordering::SeqCst);
    *upstream_record.lock().unwrap() = None;
    let response = drive_cc_request(&bound, "pages-paged", &body).await;
    let response = String::from_utf8_lossy(&response);
    assert!(
        response.starts_with("HTTP/1.1 200"),
        "the paged turn was not served: {}",
        response.lines().next().unwrap_or("")
    );
    let paged = upstream_record
        .lock()
        .unwrap()
        .clone()
        .expect("the paged turn never reached the provider");

    {
        let state = reply_pages.state.lock().unwrap();
        assert_eq!(
            state.paged_replies.len(),
            1,
            "the transform reply was not sent as pages; was the request opted in?"
        );
        let (reply_bytes, pages) = state.paged_replies[0];
        assert!(
            reply_bytes > MOCK_PAGE_FRAME_TARGET,
            "the paged reply is only {reply_bytes} bytes"
        );
        assert_eq!(
            state.pages_served,
            pages - 1,
            "every page after the first must be fetched once"
        );
    }
    assert!(
        paged == whole,
        "the provider received different bytes from a paged reply ({} bytes) than from \
         the same reply sent whole ({} bytes)",
        paged.len(),
        whole.len()
    );

    let status = proxy_status(&mut consumer, route, 1001).await;
    let counter = |status: &serde_json::Value, name: &str| {
        status["transform"][name]
            .as_u64()
            .unwrap_or_else(|| panic!("proxy.status must publish transform.{name}"))
    };
    assert_eq!(
        counter(&status, "rewritten"),
        counter(&before, "rewritten") + 1,
        "{}",
        status["transform"]
    );
    assert_eq!(
        counter(&status, "unavailable"),
        counter(&before, "unavailable"),
        "{}",
        status["transform"]
    );
    assert_eq!(
        status["attach_epoch_check"]["status"], "ok",
        "the mock's epochs must match this build's attach pins: {}",
        status["attach_epoch_check"]
    );
}

/// A page that does not hash back to the reply it belongs to refuses the turn: the
/// harness gets a 503 and the provider receives nothing, neither the corrupt reply nor
/// the harness's own array.
#[tokio::test]
#[ignore = "builds the pinned daemon and binds loopback ports"]
async fn a_corrupt_transform_reply_page_refuses_the_turn() {
    let PagingRig {
        daemon,
        upstream_record,
        reply_pages,
        mut consumer,
        route,
        bound,
    } = start_paging_rig("reply-pages-corrupt").await;
    let root = daemon.rig.to_str().unwrap().to_string();
    let body = cc_request_body_large(&root, "corrupt");

    // A healthy turn first, so the refusal below cannot be the route not existing yet.
    let _ = drive_until_transformed(&bound, "pages-healthy", &body, &upstream_record).await;
    let before = proxy_status(&mut consumer, route, 1000).await;

    reply_pages.enabled.store(true, Ordering::SeqCst);
    reply_pages.corrupt.store(true, Ordering::SeqCst);
    *upstream_record.lock().unwrap() = None;
    let refused = drive_cc_request(&bound, "pages-corrupt", &body).await;
    let refused = String::from_utf8_lossy(&refused);
    assert!(
        refused.starts_with("HTTP/1.1 503"),
        "a corrupt reply page must refuse the turn: {}",
        refused.lines().next().unwrap_or("")
    );
    assert!(
        upstream_record.lock().unwrap().is_none(),
        "the provider received a request although the transform reply was corrupt"
    );
    assert_eq!(
        reply_pages.state.lock().unwrap().paged_replies.len(),
        1,
        "the corrupt turn's reply was not sent as pages"
    );

    let status = proxy_status(&mut consumer, route, 1001).await;
    let counter = |status: &serde_json::Value, name: &str| {
        status["transform"][name]
            .as_u64()
            .unwrap_or_else(|| panic!("proxy.status must publish transform.{name}"))
    };
    assert_eq!(
        counter(&status, "unavailable"),
        counter(&before, "unavailable") + 1,
        "{}",
        status["transform"]
    );
    assert_eq!(
        counter(&status, "refusals"),
        counter(&before, "refusals") + 1,
        "{}",
        status["transform"]
    );
    let reason = status["transform"]["last_unavailable_reason"]
        .as_str()
        .unwrap_or_default();
    assert!(
        reason.contains("transform reply pages") && reason.contains("digest"),
        "the refusal must be the reply failing its digest: {reason}"
    );
    assert_eq!(
        status["attach_epoch_check"]["status"], "ok",
        "the mock's epochs must match this build's attach pins: {}",
        status["attach_epoch_check"]
    );
}
