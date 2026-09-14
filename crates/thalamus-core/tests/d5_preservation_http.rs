#![forbid(unsafe_code)]

//! Real ingress controls for preservation admission. The mock transform and
//! upstream expose effects; they do not certify remote MC custody.

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use thalamus_core::proxy::{ProxyState, Upstream};
use thalamus_core::{
    IdentityTransform, Transform, TransformInput, TransformPipeline, TransformResult,
};
use tokio::net::{TcpListener, TcpStream};

struct ObservedTransform(Arc<AtomicUsize>);

#[async_trait::async_trait]
impl Transform for ObservedTransform {
    async fn apply(&self, input: &TransformInput) -> TransformResult {
        self.0.fetch_add(1, Ordering::Relaxed);
        IdentityTransform.apply(input).await
    }
}

struct Harness {
    port: u16,
    upstream_bodies: Arc<Mutex<Vec<Vec<u8>>>>,
    transform_calls: Arc<AtomicUsize>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    _directory: tempfile::TempDir,
}

impl Drop for Harness {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl Harness {
    async fn start(configured: bool, pipeline: bool) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let upstream_port = listener.local_addr().unwrap().port();
        let upstream_bodies = Arc::new(Mutex::new(Vec::new()));
        let bodies = Arc::clone(&upstream_bodies);
        let upstream_task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let bodies = Arc::clone(&bodies);
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(
                        move |request: Request<hyper::body::Incoming>| {
                            let bodies = Arc::clone(&bodies);
                            async move {
                                let body = request.into_body().collect().await.unwrap().to_bytes();
                                bodies.lock().unwrap().push(body.to_vec());
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(201)
                                        .header("x-byte-control", "unchanged")
                                        .body(Full::new(Bytes::from_static(
                                            b"ordinary upstream\0response",
                                        )))
                                        .unwrap(),
                                )
                            }
                        },
                    );
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        let upstream = Upstream::http_loopback(upstream_port);
        let directory = tempfile::tempdir().unwrap();
        let transform_calls = Arc::new(AtomicUsize::new(0));
        let pipeline_slot = thalamus_core::empty_pipeline_slot();
        if pipeline {
            *pipeline_slot.write().unwrap() = Some(Arc::new(TransformPipeline::new(Box::new(
                ObservedTransform(Arc::clone(&transform_calls)),
            ))));
        }
        let state = ProxyState {
            transform_required: configured,
            channel2_ledger: Default::default(),
            client: thalamus_core::build_upstream_client(&upstream),
            upstream,
            capture: thalamus_core::CaptureSink::disabled(),
            failure: Arc::new(Mutex::new(thalamus_core::FailureSink::open(
                directory.path().join("failure.json"),
            ))),
            pipeline: pipeline_slot,
            usage_store: None,
            usage_facts: thalamus_core::usage_facts::empty_usage_fact_slot(),
            usage_fact_stats: Default::default(),
            instance_map: None,
            context_limit_tokens: 167_000,
            subagent_parse_miss: Default::default(),
            compaction_seen: Default::default(),
            compaction_observations: Default::default(),
            compaction_answered: Default::default(),
            transcript_reads_before_compaction: Default::default(),
            transcript_reads_after_compaction: Default::default(),
            decision_log: thalamus_core::DecisionLog::disabled(),
            context_1m_seen: Default::default(),
            connection_semaphore: thalamus_core::default_connection_semaphore(),
            guidance: thalamus_core::empty_guidance_slot(),
            reduce_sink: thalamus_core::empty_reduce_sink_slot(),
            reduce_stats: Default::default(),
            ingress_allocator: Arc::new(thalamus_core::IngressAllocator::with_boot_id(
                "http-control-boot",
            )),
        };
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let proxy_task = tokio::spawn(async move {
            thalamus_core::run_listener(listener, state).await.unwrap();
        });
        Self {
            port,
            upstream_bodies,
            transform_calls,
            tasks: vec![proxy_task, upstream_task],
            _directory: directory,
        }
    }

    async fn send(&self, body: &[u8], agents: &[&str]) -> (StatusCode, hyper::HeaderMap, Bytes) {
        let stream = TcpStream::connect(("127.0.0.1", self.port)).await.unwrap();
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap();
        let task = tokio::spawn(connection);
        let mut builder = Request::builder()
            .method("POST")
            .uri("/v1/messages")
            .header("host", "localhost")
            .header("connection", "close")
            .header("x-claude-code-session-id", "http-preservation-session")
            .header("x-ck-instance", "http-preservation-instance")
            .header("content-type", "application/json");
        for agent in agents {
            builder = builder.header("x-claude-code-agent-id", *agent);
        }
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            sender.send_request(
                builder
                    .body(Full::new(Bytes::copy_from_slice(body)))
                    .unwrap(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let (parts, body) = response.into_parts();
        let bytes = body.collect().await.unwrap().to_bytes();
        task.await.unwrap().unwrap();
        (parts.status, parts.headers, bytes)
    }
}

fn request(marked: bool, summary: bool) -> Vec<u8> {
    let marker = if marked { "cc_is_subagent=true\\n" } else { "" };
    let tail = if summary {
        "CRITICAL: Respond with TEXT ONLY. Do NOT call any tools. Summarise the conversation. REMINDER: Do NOT call any tools."
    } else {
        "ordinary input remains here"
    };
    format!(r#"{{ "model":"claude-sonnet-5", "system":"{marker}Primary working directory: /tmp", "messages":[{{"role":"user","content":"first"}},{{"role":"user","content":"{tail}"}}] }}"#).into_bytes()
}

fn assert_unavailable(status: StatusCode, headers: &hyper::HeaderMap, bytes: &[u8]) {
    let literals: serde_json::Value = serde_json::from_str(include_str!(
        "../../../e2e/fixtures/d5-preservation-refusal-envelopes.json"
    ))
    .unwrap();
    let literal = literals["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["code"] == "d5_preservation_unavailable")
        .unwrap();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(headers["content-type"], "application/json");
    assert_eq!(bytes, literal["body_utf8"].as_str().unwrap().as_bytes());
}

#[tokio::test]
async fn d5_managed_invalid_identity_ordinary_turn_refuses() {
    let harness = Harness::start(true, true).await;
    for (marked, agents) in [
        (false, vec!["not-hex"]),
        (true, vec![]),
        (true, vec!["abc123", "abc123"]),
    ] {
        let body = request(marked, false);
        let (status, headers, bytes) = harness.send(&body, &agents).await;
        assert_unavailable(status, &headers, &bytes);
    }
    assert_eq!(harness.transform_calls.load(Ordering::Relaxed), 0);
    assert!(harness.upstream_bodies.lock().unwrap().is_empty());
}

#[tokio::test]
async fn d5_managed_invalid_identity_never_bypasses() {
    for pipeline in [false, true] {
        let harness = Harness::start(true, pipeline).await;
        let body = request(true, true);
        let (status, headers, bytes) = harness.send(&body, &["not-hex"]).await;
        assert_unavailable(status, &headers, &bytes);
        assert_eq!(harness.transform_calls.load(Ordering::Relaxed), 0);
        assert!(harness.upstream_bodies.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn d5_unconfigured_invalid_identity_remains_byte_honest() {
    let harness = Harness::start(false, false).await;
    let body = request(false, false);
    let (status, headers, bytes) = harness.send(&body, &["not-hex"]).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(headers["x-byte-control"], "unchanged");
    assert_eq!(bytes.as_ref(), b"ordinary upstream\0response");
    assert_eq!(*harness.upstream_bodies.lock().unwrap(), vec![body]);
}

#[tokio::test]
async fn d5_configured_valid_parent_and_subagent_ordinary_forward_unchanged() {
    for (marked, agents) in [(false, vec![]), (true, vec!["ABCdef123"])] {
        let harness = Harness::start(true, true).await;
        let body = request(marked, false);
        let (status, headers, bytes) = harness.send(&body, &agents).await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(headers["x-byte-control"], "unchanged");
        assert_eq!(bytes.as_ref(), b"ordinary upstream\0response");
        assert_eq!(*harness.upstream_bodies.lock().unwrap(), vec![body]);
        assert_eq!(harness.transform_calls.load(Ordering::Relaxed), 1);
    }
}

#[tokio::test]
async fn d5_configured_no_pipeline_compaction_refuses_without_provider_bytes() {
    let harness = Harness::start(true, false).await;
    let body = request(false, true);
    let (status, headers, bytes) = harness.send(&body, &[]).await;
    assert_unavailable(status, &headers, &bytes);
    assert!(harness.upstream_bodies.lock().unwrap().is_empty());
    assert_eq!(harness.transform_calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn d5_unconfigured_no_pipeline_compaction_env_states_forward_unchanged() {
    struct RestoreEnvironment(Option<std::ffi::OsString>);
    impl Drop for RestoreEnvironment {
        fn drop(&mut self) {
            match &self.0 {
                Some(value) => std::env::set_var("AIPROXY_ANSWER_COMPACTION", value),
                None => std::env::remove_var("AIPROXY_ANSWER_COMPACTION"),
            }
        }
    }
    let _restore = RestoreEnvironment(std::env::var_os("AIPROXY_ANSWER_COMPACTION"));
    for setting in [None, Some("0"), Some("1")] {
        match setting {
            Some(value) => std::env::set_var("AIPROXY_ANSWER_COMPACTION", value),
            None => std::env::remove_var("AIPROXY_ANSWER_COMPACTION"),
        }
        let harness = Harness::start(false, false).await;
        let body = request(false, true);
        let (status, headers, bytes) = harness.send(&body, &[]).await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(headers["x-byte-control"], "unchanged");
        assert_eq!(bytes.as_ref(), b"ordinary upstream\0response");
        assert_eq!(*harness.upstream_bodies.lock().unwrap(), vec![body]);
        assert_eq!(harness.transform_calls.load(Ordering::Relaxed), 0);
    }
}
