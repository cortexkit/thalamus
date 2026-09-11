#![forbid(unsafe_code)]

//! Hermetic byte-honesty proof for the proxy spine. No network, no TLS, no real
//! Claude Code: a loopback mock upstream stands in for api.anthropic.com, the
//! real proxy forwards to it, and we assert
//!   1. the upstream receives the request body + headers VERBATIM (minus the
//!      recomputed Host, and hop-by-hop framing);
//!   2. an SSE response is streamed back token-by-token, not buffered (proven by
//!      a mid-stream delay the client observes as separate reads);
//!   3. the exchange is captured to disk verbatim (request + response bodies).
//!
//! This is the CI leg; a drive against a real Claude Code binary is verified
//! separately, out of band.

use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use http_body_util::{combinators::BoxBody, BodyExt, StreamBody};
use hyper::{
    body::{Frame, Incoming},
    Request, Response,
};
use hyper_util::rt::TokioIo;
use thalamus_core::{
    build_upstream_client,
    capture::CaptureSink,
    default_connection_semaphore,
    failure::FailureSink,
    proxy::{run_listener, ProxyState, Upstream},
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc,
};

/// What the mock upstream recorded about the request it received.
#[derive(Debug, Clone)]
struct UpstreamRecord {
    method: String,
    path: String,
    host_header: String,
    body: Vec<u8>,
    had_content_length: bool,
}

/// Spawn a loopback mock upstream. It records the inbound request into `sink` and
/// responds with a chunked SSE stream that emits two events with a delay between
/// them (so a buffering proxy would be detectable). Returns the bound port.
async fn spawn_mock_upstream(
    sink: Arc<Mutex<Option<UpstreamRecord>>>,
) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let sink = Arc::clone(&sink);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                    let sink = Arc::clone(&sink);
                    async move { Ok::<_, Infallible>(mock_respond(req, sink).await) }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(io, service)
                    .await;
            });
        }
    });
    (port, task)
}

async fn mock_respond(
    req: Request<Incoming>,
    sink: Arc<Mutex<Option<UpstreamRecord>>>,
) -> Response<BoxBody<Bytes, Infallible>> {
    let method = req.method().to_string();
    let path = req
        .uri()
        .path_and_query()
        .map(|p| p.as_str().to_string())
        .unwrap_or_default();
    let host_header = req
        .headers()
        .get(hyper::header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let had_content_length = req.headers().contains_key(hyper::header::CONTENT_LENGTH);
    let body = req.into_body().collect().await.unwrap().to_bytes().to_vec();
    *sink.lock().unwrap() = Some(UpstreamRecord {
        method,
        path,
        host_header,
        body,
        had_content_length,
    });

    // Stream two SSE events with a gap, exercising the streaming path.
    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Infallible>>(4);
    tokio::spawn(async move {
        let _ = tx
            .send(Ok(Frame::data(Bytes::from_static(
                b"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"model\":\"claude-test\",\"usage\":{\"input_tokens\":0}}}\n\n",
            ))))
            .await;
        tokio::time::sleep(Duration::from_millis(80)).await;
        let _ = tx
            .send(Ok(Frame::data(Bytes::from_static(
                b"event: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":3}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
            ))))
            .await;
    });
    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    let body = StreamBody::new(stream).boxed();
    Response::builder()
        .status(200)
        .header("content-type", "text/event-stream")
        .header("request-id", "req-byte-honest")
        .header("x-upstream-proof", "preserved")
        .header("transfer-encoding", "chunked")
        .body(body)
        .unwrap()
}

/// Spawn the real proxy pointed at the mock upstream. Returns the proxy's port
/// and the capture dir.
async fn spawn_proxy(
    upstream_port: u16,
    capture_enabled: bool,
) -> (
    u16,
    std::path::PathBuf,
    Arc<thalamus_core::UsageFactStore>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let capture_dir =
        std::env::temp_dir().join(format!("thalamus-bh-{}-{}", std::process::id(), port));
    std::fs::create_dir_all(&capture_dir).unwrap();
    let descriptor = cortexkit_store::StorageDescriptor {
        module_id: "thalamus".into(),
        storage_namespace: format!("byte-honest-{port}"),
        isolation: cortexkit_store::Isolation::Module,
        backend: cortexkit_store::StorageBackend::Sqlite {
            path: capture_dir.join("store.db").to_string_lossy().into_owned(),
        },
    };
    let shared = Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap());
    let usage_facts = Arc::new(thalamus_core::UsageFactStore::from_shared(shared, 5_000).unwrap());
    let usage_fact_slot = thalamus_core::empty_usage_fact_slot();
    *usage_fact_slot.write().unwrap() = Some(Arc::clone(&usage_facts));
    let state = ProxyState {
        transform_required: false,
        channel2_ledger: Default::default(),
        upstream: Upstream::http_loopback(upstream_port),
        client: build_upstream_client(&Upstream::http_loopback(upstream_port)),
        capture: if capture_enabled {
            CaptureSink::to_dir(&capture_dir)
        } else {
            CaptureSink::disabled()
        },
        failure: Arc::new(Mutex::new(FailureSink::open(
            capture_dir.join("failure.json"),
        ))),
        // No transform: this test asserts the pure byte-honest pass-through path.
        pipeline: thalamus_core::empty_pipeline_slot(),
        usage_store: None,
        usage_facts: usage_fact_slot,
        usage_fact_stats: Arc::new(thalamus_core::UsageFactStats::default()),
        instance_map: None,
        context_limit_tokens: thalamus_core::proxy::DEFAULT_CONTEXT_LIMIT_TOKENS,
        subagent_parse_miss: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        compaction_seen: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        compaction_answered: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        compaction_observations: Default::default(),
        transcript_reads_before_compaction: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        transcript_reads_after_compaction: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        decision_log: thalamus_core::DecisionLog::disabled(),
        context_1m_seen: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        connection_semaphore: default_connection_semaphore(),
        // No guidance or reduce provider: this test asserts pure byte-honest pass-through.
        guidance: thalamus_core::empty_guidance_slot(),
        reduce_sink: thalamus_core::empty_reduce_sink_slot(),
        reduce_stats: Arc::new(thalamus_core::ReduceStats::default()),
        ingress_allocator: Arc::new(thalamus_core::IngressAllocator::with_boot_id("test-boot")),
    };
    let task = tokio::spawn(async move {
        let _ = run_listener(listener, state).await;
    });
    (port, capture_dir, usage_facts, task)
}

/// Send a raw HTTP/1.1 POST through the proxy and return (status line + headers,
/// body bytes, whether both SSE events arrived, whether the first arrived before
/// the delayed second event).
async fn drive_request(proxy_port: u16, body: &[u8]) -> (String, Vec<u8>, bool, bool) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut stream = TcpStream::connect(("127.0.0.1", proxy_port)).await.unwrap();
    let request = format!(
        "POST /v1/messages?beta=true HTTP/1.1\r\n\
         Host: api.anthropic.com\r\n\
         Authorization: Bearer sk-ant-oat01-TESTTOKEN\r\n\
         Content-Type: application/json\r\n\
         X-Claude-Code-Session-Id: sess-hermetic\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\
         \r\n",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    stream.flush().await.unwrap();

    // Read incrementally and record whether the first event is observed before the
    // delayed second event. A buffering proxy would return both markers together,
    // making this value false.
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let mut first_frame_seen = false;
    let mut first_frame_before_second = false;
    while let Ok(n) = stream.read(&mut tmp).await {
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
        let text = String::from_utf8_lossy(&buf);
        if !first_frame_seen && text.contains("message_start") {
            first_frame_seen = true;
            first_frame_before_second = !text.contains("message_stop");
        }
    }
    let text = String::from_utf8_lossy(&buf);
    let header_end = text.find("\r\n\r\n").unwrap();
    let head = text[..header_end].to_string();
    let raw_body = buf[header_end + 4..].to_vec();
    // The client leg re-frames Transfer-Encoding (hop-by-hop); decode it back to
    // the content bytes so byte-honesty is asserted on content, not framing.
    let body_bytes = if head.to_lowercase().contains("transfer-encoding: chunked") {
        dechunk(&raw_body)
    } else {
        raw_body
    };
    // Both events present in the streamed body.
    let both_events = {
        let bt = String::from_utf8_lossy(&body_bytes);
        bt.contains("message_start") && bt.contains("message_stop")
    };
    (head, body_bytes, both_events, first_frame_before_second)
}

/// Minimal HTTP/1.1 chunked-transfer decoder for the test's client leg.
fn dechunk(mut data: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    while let Some(nl) = find_crlf(data) {
        let size_line = &data[..nl];
        let size =
            usize::from_str_radix(std::str::from_utf8(size_line).unwrap().trim(), 16).unwrap();
        data = &data[nl + 2..];
        if size == 0 {
            break;
        }
        out.extend_from_slice(&data[..size]);
        data = &data[size + 2..]; // skip chunk data + trailing CRLF
    }
    out
}

fn find_crlf(data: &[u8]) -> Option<usize> {
    data.windows(2).position(|w| w == b"\r\n")
}

#[tokio::test]
async fn forwards_request_verbatim_and_streams_sse_back() {
    let record = Arc::new(Mutex::new(None));
    let (upstream_port, upstream_task) = spawn_mock_upstream(Arc::clone(&record)).await;
    let (proxy_port, capture_dir, usage_facts, proxy_task) = spawn_proxy(upstream_port, true).await;

    let request_body = br#"{"model":"claude-haiku-4-5","messages":[{"role":"user","content":"hi"}],"stream":true}"#;
    let (head, resp_body, both_events, first_frame_before_second) =
        drive_request(proxy_port, request_body).await;

    // --- 1. upstream received the body VERBATIM
    let rec = record
        .lock()
        .unwrap()
        .clone()
        .expect("upstream got a request");
    assert_eq!(rec.method, "POST");
    assert_eq!(rec.path, "/v1/messages?beta=true");
    assert_eq!(rec.body, request_body, "request body must forward verbatim");
    // Host was recomputed to the upstream target (127.0.0.1:port), not the client's.
    assert_eq!(rec.host_header, format!("127.0.0.1:{upstream_port}"));
    // Content-Length was restated from the exact bytes we forwarded.
    assert!(
        rec.had_content_length,
        "upstream must see a recomputed Content-Length"
    );

    // --- 2. SSE streamed back intact (both events present)
    assert!(head.starts_with("HTTP/1.1 200"), "status line: {head}");
    assert!(
        head.to_lowercase().contains("text/event-stream"),
        "content-type preserved: {head}"
    );
    assert!(
        head.to_lowercase().contains("x-upstream-proof: preserved"),
        "end-to-end headers must preserve upstream fields: {head}"
    );
    assert!(both_events, "both SSE events must reach the client");
    assert!(
        first_frame_before_second,
        "the first SSE frame must arrive before the delayed second frame"
    );

    // --- 3. captured to disk verbatim
    let req_body_capture = std::fs::read(capture_dir.join("000-req-body")).unwrap();
    assert_eq!(
        req_body_capture, request_body,
        "captured request body must be verbatim"
    );
    let resp_body_capture = std::fs::read(capture_dir.join("000-resp-body")).unwrap();
    assert_eq!(
        resp_body_capture, resp_body,
        "captured response body must equal what the client received"
    );

    let page = usage_facts.export(None, 10).unwrap();
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].producer_ref, "0");
    assert_eq!(
        page.events[0].vendor_request_id.as_deref(),
        Some("req-byte-honest")
    );
    assert_eq!(page.events[0].terminal_status.as_deref(), Some("completed"));
    assert!(page.events[0]
        .measurements
        .iter()
        .any(|measurement| measurement.role == "input" && measurement.quantity_units == 0));

    drop(usage_facts);
    let _ = std::fs::remove_dir_all(&capture_dir);
    proxy_task.abort();
    upstream_task.abort();
    let _ = proxy_task.await;
    let _ = upstream_task.await;
}

#[tokio::test]
async fn capture_disabled_still_records_provider_usage() {
    let record = Arc::new(Mutex::new(None));
    let (upstream_port, upstream_task) = spawn_mock_upstream(Arc::clone(&record)).await;
    let (proxy_port, capture_dir, usage_facts, proxy_task) =
        spawn_proxy(upstream_port, false).await;

    let request_body = br#"{"model":"claude-haiku-4-5","messages":[{"role":"user","content":"no capture"}],"stream":true}"#;
    let (_, response, both_events, _) = drive_request(proxy_port, request_body).await;
    assert!(both_events);
    assert!(!response.is_empty());
    assert!(
        !capture_dir.join("000-req-body").exists(),
        "the capture-disabled control must not create capture files"
    );

    let page = usage_facts.export(None, 10).unwrap();
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].producer_ref, "1");
    assert_eq!(page.events[0].terminal_status.as_deref(), Some("completed"));
    assert_eq!(page.events[0].measurements[0].quantity_units, 0);

    drop(usage_facts);
    let _ = std::fs::remove_dir_all(&capture_dir);
    proxy_task.abort();
    upstream_task.abort();
    let _ = proxy_task.await;
    let _ = upstream_task.await;
}
