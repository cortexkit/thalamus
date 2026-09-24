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

/// Test cases execute in isolated processes so each owns one real ingress allocator.
/// Reattachments inside a case share this object; changing a label is not a restart.
fn process_allocator() -> Arc<thalamus_core::IngressAllocator> {
    static ALLOCATOR: std::sync::OnceLock<Arc<thalamus_core::IngressAllocator>> =
        std::sync::OnceLock::new();
    Arc::clone(ALLOCATOR.get_or_init(|| {
        Arc::new(
            if std::env::var("D5_RESTART_PHASE").as_deref() == Ok("reader") {
                thalamus_core::IngressAllocator::new()
            } else {
                thalamus_core::IngressAllocator::with_boot_id("http-control-boot")
            },
        )
    }))
}

fn isolate_scenario(scenario: &str) -> bool {
    let thread = std::thread::current();
    let name = thread.name().expect("named libtest case");
    if let Ok(selected) = std::env::var("D5_HTTP_TEST") {
        assert_eq!(
            selected, name,
            "child must execute the requested exact test"
        );
        let selected = std::env::var("D5_HTTP_SCENARIO").unwrap();
        if selected == scenario {
            record_case_entry(scenario);
        }
        return selected != scenario;
    }
    run_isolated_child(name, scenario, &[]);
    true
}

fn record_case_entry(scenario: &str) {
    let path = std::env::var_os("D5_HTTP_ENTERED").expect("parent supplies the entry witness path");
    std::fs::write(path, scenario).unwrap();
}

fn run_isolated_child(name: &str, scenario: &str, environment: &[(&str, &str)]) {
    use std::os::unix::process::CommandExt;
    struct Child(std::process::Child);
    impl Drop for Child {
        fn drop(&mut self) {
            if !matches!(self.0.try_wait(), Ok(Some(_))) {
                let group = format!("-{}", self.0.id());
                let _ = std::process::Command::new("/bin/kill")
                    .args(["-KILL", "--", &group])
                    .status();
            }
            let _ = self.0.wait();
        }
    }
    let witness = tempfile::tempdir().unwrap();
    let entered = witness.path().join("entered");
    let mut child = Child(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", name, "--nocapture", "--test-threads=1"])
            .env("D5_HTTP_TEST", name)
            .env("D5_HTTP_SCENARIO", scenario)
            .envs(environment.iter().copied())
            .env("D5_HTTP_ENTERED", &entered)
            .process_group(0)
            .spawn()
            .unwrap(),
    );
    let status = child.0.wait().unwrap();
    assert!(
        status.success(),
        "child test {name}/{scenario} failed: {status}"
    );
    assert_eq!(
        std::fs::read_to_string(entered).expect("selected child scenario must actually execute"),
        scenario
    );
}

type HeaderPause = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

struct Harness {
    pipeline_slot: thalamus_core::PipelineSlot,
    port: u16,
    upstream_bodies: Arc<Mutex<Vec<Vec<u8>>>>,
    transform_calls: Arc<AtomicUsize>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    // Each served connection runs in its own detached task holding a clone of the
    // proxy state, and through it the pipeline and the store. Aborting the listener
    // stops new accepts but cannot reach those tasks, so shutdown waits on this instead:
    // a connection task drops its state before it returns its permit, so every permit
    // back means no connection still holds anything.
    connections: Arc<tokio::sync::Semaphore>,
    idle_permits: usize,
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
        Self::start_inner(configured, pipeline, None).await
    }

    async fn start_inner(
        configured: bool,
        pipeline: bool,
        override_pipeline: Option<TransformPipeline>,
    ) -> Self {
        Self::start_reattached(configured, pipeline, override_pipeline).await
    }

    async fn start_reattached(
        configured: bool,
        pipeline: bool,
        override_pipeline: Option<TransformPipeline>,
    ) -> Self {
        Self::start_with_header_pause(configured, pipeline, override_pipeline, None).await
    }

    async fn start_with_header_pause(
        configured: bool,
        pipeline: bool,
        override_pipeline: Option<TransformPipeline>,
        pause: Option<HeaderPause>,
    ) -> Self {
        let pause = Arc::new(Mutex::new(pause));
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let upstream_port = listener.local_addr().unwrap().port();
        let upstream_bodies = Arc::new(Mutex::new(Vec::new()));
        let bodies = Arc::clone(&upstream_bodies);
        let upstream_task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let bodies = Arc::clone(&bodies);
                let pause = Arc::clone(&pause);
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(
                        move |request: Request<hyper::body::Incoming>| {
                            let bodies = Arc::clone(&bodies);
                            let pause = Arc::clone(&pause);
                            async move {
                                let body = request.into_body().collect().await.unwrap().to_bytes();
                                bodies.lock().unwrap().push(body.to_vec());
                                let cut = pause.lock().unwrap().take();
                                if let Some((received, release)) = cut {
                                    received.send(()).unwrap();
                                    let _ = release.await;
                                }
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
        let allocator = process_allocator();
        if let Some(custom) = override_pipeline {
            if let Some(runtime) = custom.d5_runtime() {
                runtime
                    .register_allocator(Arc::clone(&allocator))
                    .await
                    .unwrap();
            }
            *pipeline_slot.write().unwrap() = Some(Arc::new(custom));
        } else if pipeline {
            *pipeline_slot.write().unwrap() = Some(Arc::new(TransformPipeline::new(Box::new(
                ObservedTransform(Arc::clone(&transform_calls)),
            ))));
        }
        let connections = thalamus_core::default_connection_semaphore();
        let idle_permits = connections.available_permits();
        let state = ProxyState {
            transform_required: configured,
            channel2_ledger: Default::default(),
            client: thalamus_core::build_upstream_client(&upstream),
            upstream,
            capture: thalamus_core::CaptureSink::disabled(),
            failure: Arc::new(Mutex::new(thalamus_core::FailureSink::open(
                directory.path().join("failure.json"),
            ))),
            pipeline: Arc::clone(&pipeline_slot),
            usage_store: None,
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
            connection_semaphore: Arc::clone(&connections),
            guidance: thalamus_core::empty_guidance_slot(),
            reduce_sink: thalamus_core::empty_reduce_sink_slot(),
            reduce_stats: Default::default(),
            ingress_allocator: allocator,
        };
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let proxy_task = tokio::spawn(async move {
            thalamus_core::run_listener(listener, state).await.unwrap();
        });
        Self {
            pipeline_slot,
            port,
            upstream_bodies,
            transform_calls,
            tasks: vec![proxy_task, upstream_task],
            connections,
            idle_permits,
            _directory: directory,
        }
    }

    async fn shutdown(mut self) {
        let tasks = std::mem::take(&mut self.tasks);
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            let _ = task.await;
        }
        // A response reaching the client does not mean the connection that served it has
        // finished: the server side ends only once it observes the close, and under load
        // that lands after a caller has moved on. Tests that follow shutdown by checking
        // they hold the last reference to the store, or by copying its file to simulate a
        // restart, need every connection gone first.
        //
        // Bounded, and loud on expiry: a connection that never finishes is a leak worth
        // failing on, not a delay to wait out.
        let drained = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while self.connections.available_permits() < self.idle_permits {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await;
        assert!(
            drained.is_ok(),
            "{} of {} served connections still running 10s after shutdown",
            self.idle_permits - self.connections.available_permits(),
            self.idle_permits
        );
    }

    async fn send(&self, body: &[u8], agents: &[&str]) -> (StatusCode, hyper::HeaderMap, Bytes) {
        self.send_with_timeout(body, agents, std::time::Duration::from_secs(5))
            .await
    }

    async fn send_with_timeout(
        &self,
        body: &[u8],
        agents: &[&str],
        timeout: std::time::Duration,
    ) -> (StatusCode, hyper::HeaderMap, Bytes) {
        self.send_options(body, agents, &["http-preservation-instance"], timeout)
            .await
    }

    async fn send_with_instances(
        &self,
        body: &[u8],
        instances: &[&str],
    ) -> (StatusCode, hyper::HeaderMap, Bytes) {
        self.send_options(body, &[], instances, std::time::Duration::from_secs(5))
            .await
    }

    async fn send_options(
        &self,
        body: &[u8],
        agents: &[&str],
        instances: &[&str],
        timeout: std::time::Duration,
    ) -> (StatusCode, hyper::HeaderMap, Bytes) {
        struct ConnectionTask(tokio::task::JoinHandle<Result<(), hyper::Error>>);
        impl Drop for ConnectionTask {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        let stream = tokio::time::timeout(timeout, TcpStream::connect(("127.0.0.1", self.port)))
            .await
            .expect("HTTP connect phase timed out")
            .unwrap();
        let (mut sender, connection) = tokio::time::timeout(
            timeout,
            hyper::client::conn::http1::handshake(TokioIo::new(stream)),
        )
        .await
        .expect("HTTP handshake phase timed out")
        .unwrap();
        let mut task = ConnectionTask(tokio::spawn(connection));
        let mut builder = Request::builder()
            .method("POST")
            .uri("/v1/messages")
            .header("host", "localhost")
            .header("connection", "close")
            .header("x-claude-code-session-id", "http-preservation-session")
            .header("content-type", "application/json");
        for instance in instances {
            builder = builder.header("x-ck-instance", *instance);
        }
        for agent in agents {
            builder = builder.header("x-claude-code-agent-id", *agent);
        }
        let response = tokio::time::timeout(
            timeout,
            sender.send_request(
                builder
                    .body(Full::new(Bytes::copy_from_slice(body)))
                    .unwrap(),
            ),
        )
        .await
        .expect("HTTP response-header phase timed out")
        .unwrap();
        let (parts, body) = response.into_parts();
        let bytes = tokio::time::timeout(timeout, body.collect())
            .await
            .expect("HTTP response-body phase timed out")
            .unwrap()
            .to_bytes();
        // No more requests follow. Close the request channel explicitly instead of
        // depending on a remote keep-alive decision to finish the connection task.
        drop(sender);
        tokio::time::timeout(timeout, &mut task.0)
            .await
            .expect("HTTP connection-teardown phase timed out")
            .unwrap()
            .unwrap();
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
    if isolate_scenario("default") {
        return;
    }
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
    if isolate_scenario("default") {
        return;
    }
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
    if isolate_scenario("default") {
        return;
    }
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
    if isolate_scenario("default") {
        return;
    }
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
async fn d5_unclassifiable_managed_body_cannot_hide_a_summary_instruction() {
    if isolate_scenario("default") {
        return;
    }
    let harness = Harness::start(true, true).await;
    let body = br#"{"model":"claude","system":"Primary working directory: /tmp","messages":[{"role":"user","content":[{"type":"future","n":1e999}]},{"role":"user","content":"CRITICAL: Respond with TEXT ONLY. Do NOT call any tools. summarize REMINDER: Do NOT call any tools."}]}"#;
    let (status, headers, bytes) = harness.send(body, &[]).await;
    assert_unavailable(status, &headers, &bytes);
    assert!(harness.upstream_bodies.lock().unwrap().is_empty());
    assert_eq!(harness.transform_calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn d5_configured_no_pipeline_compaction_refuses_without_provider_bytes() {
    if isolate_scenario("default") {
        return;
    }
    let harness = Harness::start(true, false).await;
    let body = request(false, true);
    let (status, headers, bytes) = harness.send(&body, &[]).await;
    assert_unavailable(status, &headers, &bytes);
    assert!(harness.upstream_bodies.lock().unwrap().is_empty());
    assert_eq!(harness.transform_calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn d5_unconfigured_no_pipeline_compaction_env_states_forward_unchanged() {
    if isolate_scenario("default") {
        return;
    }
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

mod carry_http {
    use super::*;
    use sha2::{Digest as _, Sha256};
    use thalamus_core::d5_admission::{D5Config, D5Runtime};
    use thalamus_core::d5_carry::{capture_returned, ReturnedCarryPass, ReturnedIdentity};
    use thalamus_core::d5_protocol as p;
    use thalamus_core::mid::d5_store as store;

    const SOURCE: &str = "f43d087af8af5879cea91356d8faa2722d01d97c7c2a87e3360c5060d88841ba";
    const SERVED: &str = "b669cfeaebf735597688f9216162d72ac102cd69f76dc1aba4760791e77c3a69";
    const MANIFEST: &str = "f6df3bd17a6bdf4de665546931c48373654139d0de71db600df9e835af61f25e";
    const MATERIAL: &str = "2d608f23d3f3405b7d35267cb1ab4cf4fe90bc79e369f6e7235978fcd6cd2d66";
    const PROJECTION: &str = "206589252db6dd8bc1aefcf2522b956a7e2e7400071fbfec5106783514b2e2b4";
    const RECEIPT: &str = "0f5c2d7e-1234-4abc-8def-0123456789ab";
    const TOKEN: &str = "aaisem2ekvthpcezvk5q";

    // These tiny-fixture CE1 hashes were calculated independently with Python
    // struct.pack/hashlib, not the production normalizer or manifest encoder.
    // The scripted receipt is local test custody, never evidence of MC storage.
    pub(super) fn database() -> (tempfile::TempDir, Arc<thalamus_core::MidStore>) {
        let directory = tempfile::tempdir().unwrap();
        let db = Arc::new(
            thalamus_core::MidStore::open(&cortexkit_store::StorageDescriptor {
                module_id: "thalamus".to_owned(),
                storage_namespace: "thalamus".to_owned(),
                isolation: cortexkit_store::Isolation::Module,
                backend: cortexkit_store::StorageBackend::Sqlite {
                    path: directory
                        .path()
                        .join("carry.db")
                        .to_string_lossy()
                        .into_owned(),
                },
            })
            .unwrap(),
        );
        (directory, db)
    }

    pub(super) fn seed() -> (
        tempfile::TempDir,
        Arc<thalamus_core::MidStore>,
        p::AttemptKey,
        p::CarryProjectionV1,
    ) {
        seed_aliases(false)
    }

    fn seed_aliases(
        observer: bool,
    ) -> (
        tempfile::TempDir,
        Arc<thalamus_core::MidStore>,
        p::AttemptKey,
        p::CarryProjectionV1,
    ) {
        seed_database(observer, database())
    }

    fn seed_database(
        observer: bool,
        database: (tempfile::TempDir, Arc<thalamus_core::MidStore>),
    ) -> (
        tempfile::TempDir,
        Arc<thalamus_core::MidStore>,
        p::AttemptKey,
        p::CarryProjectionV1,
    ) {
        let (directory, db) = database;
        let key = p::AttemptKey {
            predecessor_key: p::SessionKey::new("http-predecessor").unwrap(),
            agent: p::AgentId::new("parent").unwrap(),
            material_fingerprint: p::MaterialFingerprint {
                digest: p::Digest::new(MATERIAL).unwrap(),
                normalization_version: 1,
                excluded_additions: vec![],
            },
            attempt_id: p::AttemptId::new("http-attempt").unwrap(),
            incarnation: 1,
        };
        let scope = store::AttemptScope::from_key(&key);
        store::record_restart_fence(
            &db,
            &scope,
            &p::ResolveResult::Resolved {
                attempt_outcome: None,
                p_fence: p::PFence::None,
                fence_generation: 4,
                resolve_generation: 1,
            },
        )
        .unwrap();
        store::register_ingress_boot(&db, &scope, "fixture-boot").unwrap();
        store::record_ingress_ownership(
            &db,
            &store::IngressOwnership {
                scope,
                boot_id: "fixture-boot".to_owned(),
                watermark: 0,
                sequence_seen: 1,
                ownership_id: "fixture-owner".to_owned(),
                fence_generation: 4,
                acquired_at_ms: 1,
            },
        )
        .unwrap();
        let assigned = db
            .assign_and_persist_fps(
                "http-predecessor",
                &[thalamus_core::MessageFps {
                    content_fp: "kept".to_owned(),
                    identity_fp: Some("fixture-kept".to_owned()),
                }],
                1,
            )
            .unwrap();
        assert_eq!(assigned[0].mid, "ccm-0");
        store::persist_attempt(
            &db,
            &store::D5AttemptRecord {
                sealed_receipt: None,
                release_authorization: None,
                key: key.clone(),
                lineage_id: "fixture-lineage".to_owned(),
                ingress_ownership_id: "fixture-owner".to_owned(),
                allocation: store::PositionalAllocation {
                    allocation_id: "http-allocation".to_owned(),
                    messages: vec![store::PositionalIdentity {
                        source_position: 0,
                        mid: assigned[0].mid.clone(),
                        ordinal: assigned[0].ordinal,
                        source_digest: "fixture-kept".to_owned(),
                    }],
                    reservation_start: None,
                },
                admission_ticket: None,
                receipt_id: None,
                outcome: store::LocalAttemptOutcome::Unknown,
                attempt_outcome: None,
                redeemed_edge: None,
                outstanding_carry: None,
                aliases: vec![],
                may_have_replied: false,
                send_state: store::SendState::Open,
                alias_open: true,
                fence_generation: 4,
                created_at_ms: 1,
                updated_at_ms: 1,
            },
            store::AdmissionLimits {
                attempts: std::num::NonZeroU64::new(256).unwrap(),
                bytes: std::num::NonZeroU64::new(4_194_304).unwrap(),
            },
        )
        .unwrap();
        let ticket = p::AdmissionTicket {
            predecessor_key: key.predecessor_key.clone(),
            agent: key.agent.clone(),
            incarnation: 1,
            resolve_generation: 1,
        };
        store::bind_ticket_cas(&db, &key, &ticket).unwrap();
        let observer_key = if observer {
            let mut alias = store::load_attempt_by_key(&db, &key).unwrap().unwrap();
            alias.key.attempt_id = p::AttemptId::new("http-observer").unwrap();
            alias.ingress_ownership_id = "fixture-observer".to_owned();
            alias.admission_ticket = None;
            alias.created_at_ms = 2;
            alias.updated_at_ms = 2;
            store::record_ingress_ownership(
                &db,
                &store::IngressOwnership {
                    scope: store::AttemptScope::from_key(&key),
                    boot_id: "fixture-boot".to_owned(),
                    watermark: 0,
                    sequence_seen: 2,
                    ownership_id: alias.ingress_ownership_id.clone(),
                    fence_generation: 4,
                    acquired_at_ms: 2,
                },
            )
            .unwrap();
            store::persist_attempt(
                &db,
                &alias,
                store::AdmissionLimits {
                    attempts: std::num::NonZeroU64::new(256).unwrap(),
                    bytes: std::num::NonZeroU64::new(4_194_304).unwrap(),
                },
            )
            .unwrap();
            store::bind_ticket_cas(&db, &alias.key, &ticket).unwrap();
            Some(alias.key)
        } else {
            None
        };
        let known = |value: serde_json::Value| serde_json::json!({"kind":"known","value":value});
        let budget = serde_json::json!({
            "schema_version":1,"geometry_wire":{"usable_soft":167000,"usable_hard":200000,"absolute_wall":null,"derivation":"independent HTTP custody fixture","reserve_accounting":"once_carved"},"reserve_accounting":"once_carved",
            "output_reserve_mc":known(serde_json::json!({"model":"anthropic/claude-sonnet-4","tokens":20000,"source":"config","units":"tokens"})),
            "policy_reserve":known(serde_json::json!({"tokens_estimate":561,"reminder_tokens":100,"recognition_suffix_tokens":20,"recognition_suffix_bytes":64,"recognition_suffix_sha256":"7a677cf4b3833d9718f75e0a5703ef003216b33d675ad8d532ac4526a1ced678","estimator":{"name":"mc-tokenizer","version":"fixture"},"model":"anthropic/claude-sonnet-4","profile":"claude-code-anthropic","fixture_manifest_sha256":"66".repeat(32),"margin":{"numerator":3,"denominator":20},"supported_profiles":["claude-code-anthropic"],"dynamic_field_limits":[{"field":"transcript_path","limit":512}],"source":"fixtures"})),
            "estimator":known(serde_json::json!({"identity":"mc-tokenizer","version":"fixture","model":"anthropic/claude-sonnet-4","units":"tokens"})),
            "envelope_id":"fixture-envelope","request_sha256":"77".repeat(32),"budget_evidence":{"kind":"fresh"},
            "estimates":{"system":known(serde_json::json!(1)),"tools":known(serde_json::json!(1)),"m0":known(serde_json::json!(1)),"m1":known(serde_json::json!(1)),"carry":known(serde_json::json!(2)),"policy":known(serde_json::json!(561)),"total_input_X":known(serde_json::json!(567))},
            "soft_declared":known(serde_json::json!(167000)),"hard_declared":known(serde_json::json!(200000)),"soft_bounded":known(serde_json::json!(167000)),"fit_soft":known(serde_json::json!(167000)),"hard_required":known(serde_json::json!(20567)),"clamp_applied":known(serde_json::json!(false)),"soft_ok":known(serde_json::json!(true)),"hard_ok":known(serde_json::json!(true)),
            "encoded_bytes":known(serde_json::json!({"archive":1000,"carry_frame":1000,"gateway_limit":67108864,"mc_frame_page_limit":67108864,"configured_archive_limit":1048576})),"failed_caps":[],"unknown_inputs":[]
        });
        let mut receipt: p::ReceiptV1 = serde_json::from_value(serde_json::json!({
            "schema_version":1,"receipt_id":RECEIPT,"attempt_id":"http-attempt","predecessor_key":"http-predecessor","successor_key":null,"lineage_id":"fixture-lineage","owner_key":"http-predecessor","agent":"parent","incarnation":1,
            "aliases":[{"attempt_id":"http-attempt","ticket":ticket}],"F":key.material_fingerprint,"recognition_token":TOKEN,"admission_ticket":ticket,
            "sealed_state":{"P_state_version":1,"projection_key":"fixture-projection","applied_state_hash":"33".repeat(32),"epoch_before":0,"epoch_after":1,"fence_generation":5,"resolve_generation":2},
            "ingress":{"boot_id":"fixture-boot","watermark":0,"sequence_seen":1,"ownership_id":"fixture-owner"},
            "frontiers":{"folded_frontier":null,"first_inherited_ordinal":0,"source_frontier":0,"lineage_anchor":1,"rebase_base":0,"coverage_identity":null,"native_continuation_identity":{"mid":"ccm-1","index":0,"ordinal":1}},"representation":"carry","budget":budget,
            "manifest":{"schema_version":1,"normalization_version":1,"encoding_version":1,"messages":[{"ordinal":0,"native_mid":"ccm-0","native_position":0,"role":"user","blocks":[{"index":0,"kind":"text","predecessor_identity":{"mid":"ccm-0","index":0,"ordinal":0},"provenance":{"kind":"native","attempt_id":"http-attempt","predecessor_key":"http-predecessor","message_position":0},"source":{"len":15,"sha256":SOURCE},"served":{"len":15,"sha256":SERVED},"applied_unit":null,"tool_links":[]}]}]},
            "refs":{"archive_id":"88".repeat(32),"manifest_digest":MANIFEST,"applied_state_hash":"33".repeat(32)},"pending_drops":[],"post_seal_drops":[],"post_redeem":null,"state":"SEALED","refusal":null,"negative":null,"edge":null,"sealed_at":"2026-09-14T00:00:00.000Z","released_at":null,"cancelled_before_delivery":null
        })).unwrap();
        if let Some(observer) = &observer_key {
            receipt.aliases.push(p::ReceiptAlias {
                attempt_id: observer.attempt_id.clone(),
                ticket: ticket.clone(),
            });
        }
        store::record_prepare_result(
            &db,
            &key,
            &p::PrepareResult {
                attempt_outcome: p::AttemptOutcome::Sealed {
                    receipt: Box::new(receipt.clone()),
                },
                p_fence: p::PFence::Sealed {
                    receipt_id: receipt.receipt_id.clone(),
                },
                fence_generation: 5,
            },
        )
        .unwrap();
        let retry = p::RetryIdentity::new("fixture-reply").unwrap();
        store::acquire_send_authority(&db, &key, &ticket, &receipt, &key.attempt_id, &retry)
            .unwrap();
        store::complete_send_retry(&db, &key, &retry).unwrap();
        store::close_alias(&db, &key, &key.attempt_id).unwrap();
        if let Some(observer) = &observer_key {
            store::close_alias(&db, observer, &observer.attempt_id).unwrap();
        }
        let edge = p::LineageEdge {
            edge_id: p::EdgeId::new("fixture-edge").unwrap(),
            predecessor_key: key.predecessor_key.clone(),
            successor_key: p::SessionKey::new("http-successor").unwrap(),
            agent: key.agent.clone(),
            material_fingerprint: key.material_fingerprint.clone(),
            lineage_id: p::LineageId::new("fixture-lineage").unwrap(),
            continuation_identity: p::RecognitionIdentity {
                receipt_id: receipt.receipt_id.clone(),
                recognition_token: receipt.recognition_token.clone(),
            },
            native_continuation_identity: p::BlockIdentity {
                mid: p::Mid::new("ccm-1").unwrap(),
                index: 0,
                ordinal: 1,
            },
        };
        save_fixture_request(&db, &key, &edge);
        store::record_redeem_result(
            &db,
            &key,
            &p::RedeemResult::Redeemed {
                lineage_adopted_from: None,
                receipt_id: receipt.receipt_id.clone(),
                edge: Box::new(edge.clone()),
                existing: false,
                fence_generation: 6,
            },
        )
        .unwrap();
        let proof: p::CarryProjectionV1 = serde_json::from_value(serde_json::json!({"schema_version":1,"receipt_id":RECEIPT,"archive_id":"88".repeat(32),"manifest_digest":MANIFEST,"row_version":7,"coverage_identity":null,"native_continuation_identity":edge.native_continuation_identity,"members":[{"identity":{"mid":"ccm-0","index":0,"ordinal":0},"validation":{"kind":"frozen","served_sha256":SERVED}}],"projection_digest":{"sha256":PROJECTION,"row_version":7,"units":[]},"coverage_proof":[{"kind":"receipt_backed","covered":[{"mid":"ccm-0","index":0,"ordinal":0}]}]})).unwrap();
        (directory, db, key, proof)
    }

    fn save_fixture_request(
        db: &thalamus_core::MidStore,
        key: &p::AttemptKey,
        edge: &p::LineageEdge,
    ) {
        let body = serde_json::json!({"messages":[{"role":"user","content":format!("<summary>\nConversation history compacted and preserved by Magic Context. Full context continues to be served automatically. mc-d5:{}:{}\n</summary>", edge.continuation_identity.receipt_id, edge.continuation_identity.recognition_token)}]});
        let scan = thalamus_core::d5_recognition::scan_receipt_markers(
            body["messages"].as_array().unwrap(),
            &[thalamus_core::AssignedMid {
                mid: edge.native_continuation_identity.mid.to_string(),
                ordinal: edge.native_continuation_identity.ordinal,
            }],
        );
        let request = p::RedeemRequest {
            predecessor_key: key.predecessor_key.clone(),
            agent: key.agent.clone(),
            incarnation: key.incarnation,
            observation: scan.into_observation(true, None),
            candidate: Some(p::SuccessorCandidate {
                successor_key: edge.successor_key.clone(),
                continuation_identity: edge.continuation_identity.clone(),
                native_continuation_identity: edge.native_continuation_identity.clone(),
            }),
        };
        thalamus_core::d5_local_transfer::record_redeem_request(db, key, &request).unwrap();
    }

    fn second_receipt(db: &thalamus_core::MidStore, original: &p::AttemptKey) -> p::AttemptKey {
        let first = store::load_attempt_by_key(db, original).unwrap().unwrap();
        let mut receipt = first.sealed_receipt.clone().unwrap();
        let mut attempt = first;
        attempt.key.predecessor_key = p::SessionKey::new("other-predecessor").unwrap();
        attempt.key.attempt_id = p::AttemptId::new("other-attempt").unwrap();
        attempt.ingress_ownership_id = "other-owner".to_owned();
        attempt.allocation.allocation_id = "other-allocation".to_owned();
        attempt.aliases.clear();
        attempt.admission_ticket = None;
        attempt.receipt_id = None;
        attempt.sealed_receipt = None;
        attempt.release_authorization = None;
        attempt.outcome = store::LocalAttemptOutcome::Unknown;
        attempt.attempt_outcome = None;
        attempt.redeemed_edge = None;
        attempt.outstanding_carry = None;
        attempt.may_have_replied = false;
        attempt.send_state = store::SendState::Open;
        attempt.alias_open = true;
        attempt.fence_generation = 4;
        let scope = store::AttemptScope::from_key(&attempt.key);
        store::record_restart_fence(
            db,
            &scope,
            &p::ResolveResult::Resolved {
                attempt_outcome: None,
                p_fence: p::PFence::None,
                fence_generation: 4,
                resolve_generation: 1,
            },
        )
        .unwrap();
        store::register_ingress_boot(db, &scope, "fixture-boot").unwrap();
        store::record_ingress_ownership(
            db,
            &store::IngressOwnership {
                scope,
                boot_id: "fixture-boot".to_owned(),
                watermark: 0,
                sequence_seen: 1,
                ownership_id: "other-owner".to_owned(),
                fence_generation: 4,
                acquired_at_ms: 1,
            },
        )
        .unwrap();
        db.assign_and_persist_fps(
            "other-predecessor",
            &[thalamus_core::MessageFps {
                content_fp: "kept".to_owned(),
                identity_fp: Some("fixture-kept".to_owned()),
            }],
            1,
        )
        .unwrap();
        store::persist_attempt(
            db,
            &attempt,
            store::AdmissionLimits {
                attempts: std::num::NonZeroU64::new(256).unwrap(),
                bytes: std::num::NonZeroU64::new(4_194_304).unwrap(),
            },
        )
        .unwrap();
        let ticket = p::AdmissionTicket {
            predecessor_key: attempt.key.predecessor_key.clone(),
            agent: attempt.key.agent.clone(),
            incarnation: 1,
            resolve_generation: 1,
        };
        store::bind_ticket_cas(db, &attempt.key, &ticket).unwrap();
        receipt.receipt_id = p::ReceiptId::new("0f5c2d7e-1234-4abc-8def-0123456789ac").unwrap();
        receipt.attempt_id = attempt.key.attempt_id.clone();
        receipt.predecessor_key = attempt.key.predecessor_key.clone();
        receipt.owner_key = receipt.predecessor_key.clone();
        receipt.admission_ticket = ticket.clone();
        receipt.aliases = vec![p::ReceiptAlias {
            attempt_id: attempt.key.attempt_id.clone(),
            ticket: ticket.clone(),
        }];
        receipt.ingress.ownership_id = p::OwnershipId::new("other-owner").unwrap();
        receipt.refs.as_mut().unwrap().archive_id = p::ArchiveId::new("99".repeat(32)).unwrap();
        receipt.refs.as_mut().unwrap().manifest_digest =
            p::Digest::new("02173f5f7603b1b7bd16fb9de6156b203e50637b36e36291004739f8ca46f068")
                .unwrap();
        receipt.manifest.as_mut().unwrap().messages[0].blocks[0].provenance =
            p::ManifestProvenance::Native {
                attempt_id: attempt.key.attempt_id.clone(),
                predecessor_key: attempt.key.predecessor_key.clone(),
                message_position: 0,
            };
        store::record_prepare_result(
            db,
            &attempt.key,
            &p::PrepareResult {
                attempt_outcome: p::AttemptOutcome::Sealed {
                    receipt: Box::new(receipt.clone()),
                },
                p_fence: p::PFence::Sealed {
                    receipt_id: receipt.receipt_id.clone(),
                },
                fence_generation: 5,
            },
        )
        .unwrap();
        let retry = p::RetryIdentity::new("other-reply").unwrap();
        store::acquire_send_authority(
            db,
            &attempt.key,
            &ticket,
            &receipt,
            &attempt.key.attempt_id,
            &retry,
        )
        .unwrap();
        store::complete_send_retry(db, &attempt.key, &retry).unwrap();
        store::close_alias(db, &attempt.key, &attempt.key.attempt_id).unwrap();
        let edge = p::LineageEdge {
            edge_id: p::EdgeId::new("other-edge").unwrap(),
            predecessor_key: attempt.key.predecessor_key.clone(),
            successor_key: p::SessionKey::new("http-successor").unwrap(),
            agent: attempt.key.agent.clone(),
            material_fingerprint: attempt.key.material_fingerprint.clone(),
            lineage_id: p::LineageId::new("fixture-lineage").unwrap(),
            continuation_identity: p::RecognitionIdentity {
                receipt_id: receipt.receipt_id.clone(),
                recognition_token: receipt.recognition_token.clone(),
            },
            native_continuation_identity: p::BlockIdentity {
                mid: p::Mid::new("ccm-1").unwrap(),
                index: 0,
                ordinal: 1,
            },
        };
        save_fixture_request(db, &attempt.key, &edge);
        store::record_redeem_result(
            db,
            &attempt.key,
            &p::RedeemResult::Redeemed {
                lineage_adopted_from: None,
                receipt_id: receipt.receipt_id,
                edge: Box::new(edge),
                existing: false,
                fence_generation: 6,
            },
        )
        .unwrap();
        attempt.key
    }

    #[derive(Clone, Copy)]
    enum Mode {
        BodyDrift,
        WitnessDrift,
        Incomplete,
        EmptyReduction,
        Normal,
        Valid,
        Missing,
        Mismatch,
        DecodeMismatch,
        Overflow,
        Unavailable,
    }

    fn input() -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({"model":"claude-sonnet-4","system":"Primary working directory: /tmp/project","tools":[],"messages":[{"role":"user","content":format!("Native continuation <summary>\nConversation history compacted and preserved by Magic Context. Full context continues to be served automatically. mc-d5:{RECEIPT}:{TOKEN}\n</summary>")},{"role":"assistant","content":"continued"},{"role":"user","content":"new input"}]})).unwrap()
    }

    fn output(raw: &[u8]) -> (Vec<u8>, Vec<Box<serde_json::value::RawValue>>) {
        let mut body: serde_json::Value = serde_json::from_slice(raw).unwrap();
        body["messages"]
            .as_array_mut()
            .unwrap()
            .insert(0, serde_json::json!({"role":"user","content":"kept"}));
        let messages = body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|message| serde_json::value::to_raw_value(message).unwrap())
            .collect();
        (serde_json::to_vec(&body).unwrap(), messages)
    }

    struct Projection {
        proof: p::CarryProjectionV1,
        mode: Mode,
        versions: thalamus_core::RowVersionTracker,
    }
    #[async_trait::async_trait]
    impl Transform for Projection {
        async fn apply(&self, input: &TransformInput) -> TransformResult {
            let (mut bytes, encoded) = if matches!(self.mode, Mode::EmptyReduction) {
                let value: serde_json::Value = serde_json::from_slice(&input.body).unwrap();
                let messages = value["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|message| serde_json::value::to_raw_value(message).unwrap())
                    .collect();
                (input.body.clone(), messages)
            } else {
                output(&input.body)
            };
            let offset = usize::from(matches!(self.mode, Mode::EmptyReduction));
            let identities = encoded
                .iter()
                .enumerate()
                .map(|(index, _)| ReturnedIdentity {
                    harness_id: Some(format!("ccm-{}", index + offset)),
                    ordinal: Some((index + offset) as u64),
                    synthetic: false,
                })
                .collect::<Vec<_>>();
            let mut returned = capture_returned(&identities, &encoded).unwrap();
            if matches!(self.mode, Mode::BodyDrift) {
                let mut actual: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                actual["messages"][0]["content"] =
                    serde_json::json!("independently changed provider tail");
                bytes = serde_json::to_vec(&actual).unwrap();
            }
            if matches!(self.mode, Mode::WitnessDrift) {
                returned[0].blocks[0].bytes =
                    br#"{"text":"independently changed witness"}"#.to_vec();
            }
            let mut result = IdentityTransform.apply(input).await;
            let (_, permit) = self.versions.admit("http-successor", 7).await;
            result.outcome = thalamus_core::TransformOutcome::Rewritten(bytes);
            result.conversation_key = Some("http-successor".to_owned());
            result.resolved_conversation_key = Some("http-successor".to_owned());
            result.row_version = Some(7);
            result.send_permit = Some(permit);
            result.d5_returned = Some(ReturnedCarryPass {
                messages: returned,
                folded_frontier: None,
            });
            result.d5_carry = if matches!(self.mode, Mode::Missing) {
                None
            } else {
                let mut proof = self.proof.clone();
                if matches!(self.mode, Mode::EmptyReduction) {
                    for member in &mut proof.members {
                        member.validation = p::CarryMemberValidationV1::Projected {
                            unit: p::UnitKey::new("reduction-empty").unwrap(),
                            row_version: 7,
                            sha256: p::Digest::new(
                                "b77ac23a244e2bd2cf3efd37e3fb39a895e307006f6297b34b04a9b6e1501c46",
                            )
                            .unwrap(),
                        };
                    }
                    proof.projection_digest.sha256 = p::Digest::new(
                        "8bd266e82ca0344f38d4f454906b1350df3e53ef61e26f56a13d4cdefb2f569f",
                    )
                    .unwrap();
                    proof.projection_digest.units = serde_json::from_str(r#"[{"unit":"reduction-empty","kind":{"kind":"reduction"},"coverage":{"start":0,"end":0},"locator":null,"sha256":"b77ac23a244e2bd2cf3efd37e3fb39a895e307006f6297b34b04a9b6e1501c46"}]"#).unwrap();
                    proof.coverage_proof = serde_json::from_str(r#"[{"kind":"discharged","by":{"kind":"reduction","units":["reduction-empty"]}}]"#).unwrap();
                }
                if matches!(self.mode, Mode::Incomplete) {
                    proof.members.clear();
                }
                if matches!(self.mode, Mode::Mismatch) {
                    proof.manifest_digest = p::Digest::new("aa".repeat(32)).unwrap();
                }
                Some(proof)
            };
            if matches!(self.mode, Mode::Normal) {
                result.outcome = thalamus_core::TransformOutcome::Passthrough;
                result.d5_carry = None;
                result.d5_returned = None;
            }
            if matches!(self.mode, Mode::DecodeMismatch) {
                result.outcome = thalamus_core::TransformOutcome::RawOnlyFence(
                    "malformed peer carry field".to_owned(),
                );
                result.d5_carry = None;
                result.d5_returned = None;
                result.d5_failure = Some(thalamus_core::d5_carry::D5Failure::CarryMismatch);
            }
            result
        }
    }

    struct NormalProjection(thalamus_core::RowVersionTracker);
    #[async_trait::async_trait]
    impl Transform for NormalProjection {
        async fn apply(&self, input: &TransformInput) -> TransformResult {
            let mut result = IdentityTransform.apply(input).await;
            let (_, permit) = self.0.admit("http-successor", 7).await;
            result.conversation_key = Some("http-successor".to_owned());
            result.resolved_conversation_key = Some("http-successor".to_owned());
            result.row_version = Some(7);
            result.send_permit = Some(permit);
            result
        }
    }

    fn instance_cases() -> Vec<(&'static str, Vec<&'static str>)> {
        vec![
            ("wrapped", vec!["http-preservation-instance"]),
            ("omitted", vec![]),
            ("duplicate", vec!["same", "same"]),
            ("ambiguous", vec!["first", "second"]),
            ("invalid", vec!["not safe!"]),
        ]
    }

    struct CorrelationObservation {
        wire_message_count: usize,
        instance_token: Option<String>,
    }

    struct InstanceObservedProjection {
        seen: Arc<Mutex<Vec<CorrelationObservation>>>,
        normal: NormalProjection,
    }
    #[async_trait::async_trait]
    impl Transform for InstanceObservedProjection {
        async fn apply(&self, input: &TransformInput) -> TransformResult {
            self.seen.lock().unwrap().push(CorrelationObservation {
                wire_message_count: input.wire_message_count,
                instance_token: input.instance_token.clone(),
            });
            self.normal.apply(input).await
        }
    }

    #[tokio::test]
    async fn d5_resolved_ordinary_finalizes_with_optional_instance_and_one_message() {
        if isolate_scenario("default") {
            return;
        }
        for (label, instances) in instance_cases() {
            for single in [false, true] {
                let (_directory, db) = database();
                let mut value: serde_json::Value = serde_json::from_slice(&input()).unwrap();
                if single {
                    value["messages"] =
                        serde_json::json!([{"role":"user","content":"first scoped turn"}]);
                }
                let body = serde_json::to_vec(&value).unwrap();
                let peer = Arc::new(Peer {
                    timing: None,
                    capacity_pause: Mutex::new(None),
                    mode: Mode::Normal,
                    expected_body: body.clone(),
                    checks: AtomicUsize::new(0),
                });
                let runtime = Arc::new(D5Runtime::new(D5Config {
                    profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
                    store: Arc::clone(&db),
                    client: Some(peer.clone()),
                    durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
                }));
                let seen = Arc::new(Mutex::new(Vec::new()));
                let pipeline = TransformPipeline::new(Box::new(InstanceObservedProjection {
                    seen: Arc::clone(&seen),
                    normal: NormalProjection(Default::default()),
                }))
                .with_d5(runtime);
                let harness = Harness::start_inner(true, false, Some(pipeline)).await;
                let response = harness.send_with_instances(&body, &instances).await;
                assert_eq!(response.0, StatusCode::CREATED, "{label}/single={single}");
                assert_eq!(
                    harness.upstream_bodies.lock().unwrap().as_slice(),
                    std::slice::from_ref(&body)
                );
                assert_eq!(
                    peer.checks.load(Ordering::SeqCst),
                    1,
                    "resolved {label}/single={single} must price actual bytes"
                );
                let observations = seen.lock().unwrap();
                assert_eq!(observations.len(), 1);
                assert_eq!(
                    observations[0].wire_message_count,
                    if single { 1 } else { 3 }
                );
                assert_eq!(
                    observations[0].instance_token.as_deref(),
                    if label == "wrapped" {
                        Some("http-preservation-instance")
                    } else {
                        None
                    }
                );
                assert!(matches!(
                    thalamus_core::d5_authorization::authorization_attribution(
                        &db,
                        &p::SessionKey::new("http-successor").unwrap(),
                        &p::AgentId::new("parent").unwrap()
                    )
                    .unwrap(),
                    thalamus_core::d5_authorization::AuthorizationAttribution::Current(_)
                ));
            }
        }
    }

    #[tokio::test]
    async fn d5_required_carry_and_capacity_do_not_depend_on_instance_correlation() {
        if isolate_scenario("default") {
            return;
        }
        for (label, instances) in instance_cases() {
            for mode in [
                Mode::Valid,
                Mode::Missing,
                Mode::Mismatch,
                Mode::Unavailable,
            ] {
                let (_directory, db, key, proof) = seed();
                let body = input();
                let peer = Arc::new(Peer {
                    timing: None,
                    capacity_pause: Mutex::new(None),
                    mode,
                    expected_body: output(&body).0,
                    checks: AtomicUsize::new(0),
                });
                let runtime = Arc::new(D5Runtime::new(D5Config {
                    profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
                    store: Arc::clone(&db),
                    client: Some(peer.clone()),
                    durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
                }));
                let pipeline = TransformPipeline::new(Box::new(Projection {
                    proof,
                    mode,
                    versions: Default::default(),
                }))
                .with_d5(runtime);
                let harness = Harness::start_inner(true, false, Some(pipeline)).await;
                let before = store::load_attempt_by_key(&db, &key).unwrap();
                let response = harness.send_with_instances(&body, &instances).await;
                if matches!(mode, Mode::Valid) {
                    assert_eq!(response.0, StatusCode::CREATED, "{label}");
                    assert_eq!(peer.checks.load(Ordering::SeqCst), 1);
                    assert_eq!(
                        harness.upstream_bodies.lock().unwrap().as_slice(),
                        &[output(&body).0]
                    );
                    assert!(store::load_accepted_carry(&db, &key).unwrap().is_some());
                    assert!(matches!(
                        thalamus_core::d5_authorization::authorization_attribution(
                            &db,
                            &p::SessionKey::new("http-successor").unwrap(),
                            &p::AgentId::new("parent").unwrap()
                        )
                        .unwrap(),
                        thalamus_core::d5_authorization::AuthorizationAttribution::Current(_)
                    ));
                } else {
                    assert_eq!(response.0, StatusCode::SERVICE_UNAVAILABLE, "{label}");
                    assert!(harness.upstream_bodies.lock().unwrap().is_empty());
                    assert!(store::load_accepted_carry(&db, &key).unwrap().is_none());
                    assert_eq!(store::load_attempt_by_key(&db, &key).unwrap(), before);
                    assert_eq!(
                        thalamus_core::d5_authorization::authorization_attribution(
                            &db,
                            &p::SessionKey::new("http-successor").unwrap(),
                            &p::AgentId::new("parent").unwrap()
                        )
                        .unwrap(),
                        thalamus_core::d5_authorization::AuthorizationAttribution::RetiredOrUnknown
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn d5_no_client_and_failed_client_guards_ignore_instance_header_presence() {
        if isolate_scenario("default") {
            return;
        }
        for (label, instances) in instance_cases() {
            for custody in [
                "bound-owner",
                "sealed-owner",
                "incoming",
                "broken-store",
                "failed-client",
            ] {
                let (_directory, db, key) = match custody {
                    "sealed-owner" | "incoming" => {
                        let (directory, db, key, _) = seed();
                        (directory, db, Some(key))
                    }
                    "bound-owner" => {
                        let (directory, db) = database();
                        let key = seed_bound_unknown(&db);
                        (directory, db, Some(key))
                    }
                    _ => {
                        let (directory, db) = database();
                        (directory, db, None)
                    }
                };
                let owner = if matches!(custody, "bound-owner" | "sealed-owner") {
                    key.as_ref().unwrap().predecessor_key.to_string()
                } else {
                    "http-successor".to_owned()
                };
                let body = input();
                let before = key
                    .as_ref()
                    .map(|key| store::load_attempt_by_key(&db, key).unwrap());
                let peer = Arc::new(Peer {
                    timing: None,
                    capacity_pause: Mutex::new(None),
                    mode: Mode::Unavailable,
                    expected_body: body.clone(),
                    checks: AtomicUsize::new(0),
                });
                let runtime = Arc::new(D5Runtime::new(D5Config {
                    profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
                    store: Arc::clone(&db),
                    client: if custody == "failed-client" {
                        Some(peer.clone())
                    } else {
                        None
                    },
                    durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
                }));
                let pipeline = TransformPipeline::new(Box::new(OwnerProjection {
                    owner,
                    versions: Default::default(),
                }))
                .with_d5(runtime);
                let harness = Harness::start_inner(true, false, Some(pipeline)).await;
                if custody == "broken-store" {
                    db.shared_store()
                        .with_conn_fenced(|conn| conn.execute_batch("DROP TABLE d5_attempts"))
                        .unwrap();
                }
                let response = harness.send_with_instances(&body, &instances).await;
                assert_eq!(
                    response.0,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "{label}/{custody}"
                );
                assert!(harness.upstream_bodies.lock().unwrap().is_empty());
                if let Some(key) = &key {
                    assert_eq!(Some(store::load_attempt_by_key(&db, key).unwrap()), before);
                    assert!(store::load_accepted_carry(&db, key).unwrap().is_none());
                }
                if custody != "broken-store" {
                    assert_eq!(
                        thalamus_core::d5_authorization::authorization_attribution(
                            &db,
                            &p::SessionKey::new("http-successor").unwrap(),
                            &p::AgentId::new("parent").unwrap()
                        )
                        .unwrap(),
                        thalamus_core::d5_authorization::AuthorizationAttribution::RetiredOrUnknown
                    );
                }
                assert_eq!(
                    peer.checks.load(Ordering::SeqCst),
                    usize::from(custody == "failed-client")
                );
            }
        }
    }

    struct EmergencyDelayedProjection {
        entered: Arc<std::sync::atomic::AtomicBool>,
        completed: Arc<std::sync::atomic::AtomicBool>,
        normal: NormalProjection,
    }
    #[async_trait::async_trait]
    impl Transform for EmergencyDelayedProjection {
        async fn apply(&self, input: &TransformInput) -> TransformResult {
            // Script successful MC work within the unchanged emergency allowance.
            // A module unit test separately checks the real95% tier selector.
            let usage = thalamus_core::TransformUsage {
                current_total_input_tokens: 190000,
                context_limit_tokens: 200000,
            };
            assert!(usage.current_total_input_tokens * 100 >= usage.context_limit_tokens * 95);
            self.entered.store(true, Ordering::SeqCst);
            tokio::time::timeout(std::time::Duration::from_secs(1500), async {
                tokio::time::sleep(std::time::Duration::from_secs(121)).await;
                let result = self.normal.apply(input).await;
                self.completed.store(true, Ordering::SeqCst);
                result
            })
            .await
            .expect("scripted successful emergency transform stays within its existing budget")
        }
    }

    #[tokio::test]
    async fn d5_ordinary_phase_starts_after_mc_and_does_not_reset_between_operations() {
        if std::env::var("D5_HTTP_TEST").is_err() {
            let name = std::thread::current().name().unwrap().to_owned();
            let children = ["slow-transform", "slow-no-client", "phase-exhaustion"]
                .into_iter()
                .map(|phase| {
                    std::thread::Builder::new()
                        .name(name.clone())
                        .spawn(move || assert!(isolate_scenario(phase)))
                        .unwrap()
                })
                .collect::<Vec<_>>();
            let mut failed = false;
            for child in children {
                failed |= child.join().is_err();
            }
            assert!(!failed, "ordinary phase child control failed");
            return;
        }
        let phase = std::env::var("D5_HTTP_SCENARIO").unwrap();
        assert!(matches!(
            phase.as_str(),
            "slow-transform" | "slow-no-client" | "phase-exhaustion"
        ));
        record_case_entry(&phase);
        let (_directory, db) = database();
        let body = input();
        let timing = Arc::new(if phase == "phase-exhaustion" {
            OrdinaryTiming {
                scope_delay: std::time::Duration::from_secs(70),
                capacity_delay: std::time::Duration::from_secs(70),
                ..Default::default()
            }
        } else {
            OrdinaryTiming::default()
        });
        let peer = Arc::new(Peer {
            timing: Some(Arc::clone(&timing)),
            capacity_pause: Mutex::new(None),
            mode: Mode::Normal,
            expected_body: body.clone(),
            checks: AtomicUsize::new(0),
        });
        let runtime = Arc::new(D5Runtime::new(D5Config {
            profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
            store: Arc::clone(&db),
            client: if phase == "slow-no-client" {
                None
            } else {
                Some(peer.clone())
            },
            durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
        }));
        let entered = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let transform: Box<dyn Transform> = if phase.starts_with("slow-") {
            Box::new(EmergencyDelayedProjection {
                entered: Arc::clone(&entered),
                completed: Arc::clone(&completed),
                normal: NormalProjection(Default::default()),
            })
        } else {
            Box::new(NormalProjection(Default::default()))
        };
        let harness = Harness::start_inner(
            true,
            false,
            Some(TransformPipeline::new(transform).with_d5(runtime)),
        )
        .await;
        let started = std::time::Instant::now();
        let headers = if phase.starts_with("slow-") {
            vec![]
        } else {
            vec!["ambiguous-one", "ambiguous-two"]
        };
        let response = harness
            .send_options(&body, &[], &headers, std::time::Duration::from_secs(150))
            .await;
        eprintln!("ordinary phase={phase}, elapsed={:?}, transform_completed={}, scope_completed={}, capacity_started={}, capacity_completed={}",started.elapsed(),completed.load(Ordering::SeqCst),timing.scope_completed.load(Ordering::SeqCst),timing.capacity_started.load(Ordering::SeqCst),timing.capacity_completed.load(Ordering::SeqCst));
        if phase.starts_with("slow-") {
            assert!(entered.load(Ordering::SeqCst) && completed.load(Ordering::SeqCst));
            assert!(started.elapsed() >= std::time::Duration::from_secs(121));
        }
        if phase != "slow-no-client" {
            assert!(timing.scope_completed.load(Ordering::SeqCst));
            assert!(timing.capacity_started.load(Ordering::SeqCst));
            assert_eq!(peer.checks.load(Ordering::SeqCst), 1);
        } else {
            assert_eq!(peer.checks.load(Ordering::SeqCst), 0);
        }
        let attribution = thalamus_core::d5_authorization::authorization_attribution(
            &db,
            &p::SessionKey::new("http-successor").unwrap(),
            &p::AgentId::new("parent").unwrap(),
        )
        .unwrap();
        if phase.starts_with("slow-") {
            assert!(entered.load(Ordering::SeqCst) && completed.load(Ordering::SeqCst));
            assert!(started.elapsed() >= std::time::Duration::from_secs(121));
            assert_eq!(
                response.0,
                StatusCode::CREATED,
                "successful emergency transform must not inherit an expired pre-transform deadline"
            );
            if phase == "slow-no-client" {
                assert_eq!(
                    attribution,
                    thalamus_core::d5_authorization::AuthorizationAttribution::RetiredOrUnknown
                );
            } else {
                assert!(timing.capacity_completed.load(Ordering::SeqCst));
                assert!(matches!(
                    attribution,
                    thalamus_core::d5_authorization::AuthorizationAttribution::Current(_)
                ));
            }
            assert_eq!(harness.upstream_bodies.lock().unwrap().as_slice(), &[body]);
        } else {
            assert_unavailable(response.0, &response.1, &response.2);
            assert!(started.elapsed() >= std::time::Duration::from_secs(120));
            assert!(
                !timing.capacity_completed.load(Ordering::SeqCst),
                "70s scope plus70s capacity must not receive two fresh preservation budgets"
            );
            assert_eq!(
                attribution,
                thalamus_core::d5_authorization::AuthorizationAttribution::RetiredOrUnknown
            );
            assert!(harness.upstream_bodies.lock().unwrap().is_empty());
        }
    }

    struct FailedScopedTransform(Arc<AtomicUsize>);
    #[async_trait::async_trait]
    impl Transform for FailedScopedTransform {
        async fn apply(&self, input: &TransformInput) -> TransformResult {
            self.0.fetch_add(1, Ordering::SeqCst);
            let mut result = IdentityTransform.apply(input).await;
            result.outcome = thalamus_core::TransformOutcome::Unavailable(
                "declared MC transform failure".to_owned(),
            );
            result
        }
    }

    #[tokio::test]
    async fn d5_optional_instance_never_converts_required_transform_failure_to_raw_send() {
        if isolate_scenario("default") {
            return;
        }
        for (_, instances) in instance_cases() {
            for single in [false, true] {
                let (_directory, db) = database();
                let calls = Arc::new(AtomicUsize::new(0));
                let mut value: serde_json::Value = serde_json::from_slice(&input()).unwrap();
                if single {
                    value["messages"] =
                        serde_json::json!([{"role":"user","content":"scoped first turn"}]);
                }
                let body = serde_json::to_vec(&value).unwrap();
                let runtime = Arc::new(D5Runtime::new(D5Config {
                    profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
                    store: Arc::clone(&db),
                    client: None,
                    durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
                }));
                let pipeline =
                    TransformPipeline::new(Box::new(FailedScopedTransform(Arc::clone(&calls))))
                        .with_d5(runtime);
                let harness = Harness::start_inner(true, false, Some(pipeline)).await;
                let response = harness.send_with_instances(&body, &instances).await;
                assert_eq!(response.0, StatusCode::SERVICE_UNAVAILABLE);
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                assert!(harness.upstream_bodies.lock().unwrap().is_empty());
            }
        }
    }

    #[tokio::test]
    async fn d5_required_guidance_failure_is_not_unwrapped_raw_fallback() {
        if isolate_scenario("default") {
            return;
        }
        for (_, instances) in instance_cases() {
            let harness = Harness::start(true, true).await;
            let mut body: serde_json::Value = serde_json::from_slice(&input()).unwrap();
            body["tools"] = serde_json::json!([{"name":"mcp__subc__magic-context_ctx_reduce","input_schema":{"type":"object","properties":{"drop":{"type":"string"}},"required":["drop"],"additionalProperties":false}}]);
            assert!(matches!(
                thalamus_core::classify_ctx_reduce_tool(&body),
                thalamus_core::ReduceToolSurface::Authorized(_)
            ));
            let response = harness
                .send_with_instances(&serde_json::to_vec(&body).unwrap(), &instances)
                .await;
            assert_eq!(response.0, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(harness.transform_calls.load(Ordering::SeqCst), 0);
            assert!(harness.upstream_bodies.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn d5_instance_header_does_not_create_scope_for_title_or_liveness() {
        if isolate_scenario("default") {
            return;
        }
        for (_, instances) in instance_cases() {
            let (_directory, db) = database();
            let body=br#"{"model":"claude-sonnet-4","system":"title or liveness side request","tools":[],"messages":[{"role":"user","content":"title"}]}"#.to_vec();
            let peer = Arc::new(Peer {
                timing: None,
                capacity_pause: Mutex::new(None),
                mode: Mode::Normal,
                expected_body: body.clone(),
                checks: AtomicUsize::new(0),
            });
            let seen = Arc::new(Mutex::new(Vec::new()));
            let runtime = Arc::new(D5Runtime::new(D5Config {
                profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
                store: Arc::clone(&db),
                client: Some(peer.clone()),
                durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
            }));
            let pipeline = TransformPipeline::new(Box::new(InstanceObservedProjection {
                seen: Arc::clone(&seen),
                normal: NormalProjection(Default::default()),
            }))
            .with_d5(runtime);
            let harness = Harness::start_inner(true, false, Some(pipeline)).await;
            let response = harness.send_with_instances(&body, &instances).await;
            assert_eq!(response.0, StatusCode::CREATED);
            assert!(seen.lock().unwrap().is_empty());
            assert_eq!(peer.checks.load(Ordering::SeqCst), 0);
            assert_eq!(harness.upstream_bodies.lock().unwrap().as_slice(), &[body]);
        }
    }

    #[tokio::test]
    async fn d5_missing_scope_on_multimessage_required_turn_refuses_without_instance() {
        if isolate_scenario("default") {
            return;
        }
        for (_, instances) in instance_cases() {
            let harness = Harness::start(true, true).await;
            let body=br#"{"model":"claude-sonnet-4","system":"no native project root","messages":[{"role":"user","content":"earlier"},{"role":"assistant","content":"reply"},{"role":"user","content":"turn"}]}"#;
            let response = harness.send_with_instances(body, &instances).await;
            assert_eq!(response.0, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(harness.transform_calls.load(Ordering::SeqCst), 0);
            assert!(harness.upstream_bodies.lock().unwrap().is_empty());
        }
    }

    struct OwnerProjection {
        owner: String,
        versions: thalamus_core::RowVersionTracker,
    }
    #[async_trait::async_trait]
    impl Transform for OwnerProjection {
        async fn apply(&self, input: &TransformInput) -> TransformResult {
            let mut result = IdentityTransform.apply(input).await;
            let (_, permit) = self.versions.admit(&self.owner, 1).await;
            result.conversation_key = Some(self.owner.clone());
            result.resolved_conversation_key = Some(self.owner.clone());
            result.row_version = Some(1);
            result.send_permit = Some(permit);
            result
        }
    }

    // Seed a ticket-bound attempt whose preparation outcome is still unknown.
    // Removing the lineage client cannot prove that this earlier attempt never sealed.
    fn seed_bound_unknown(db: &thalamus_core::MidStore) -> p::AttemptKey {
        let key = p::AttemptKey {
            predecessor_key: p::SessionKey::new("unresolved-owner").unwrap(),
            agent: p::AgentId::new("parent").unwrap(),
            incarnation: 2,
            attempt_id: p::AttemptId::new("unresolved-attempt").unwrap(),
            material_fingerprint: p::MaterialFingerprint {
                digest: p::Digest::new(MATERIAL).unwrap(),
                normalization_version: 1,
                excluded_additions: vec![],
            },
        };
        let scope = store::AttemptScope::from_key(&key);
        store::record_restart_fence(
            db,
            &scope,
            &p::ResolveResult::Resolved {
                attempt_outcome: None,
                p_fence: p::PFence::None,
                fence_generation: 4,
                resolve_generation: 1,
            },
        )
        .unwrap();
        let boot = store::register_ingress_boot(db, &scope, "unresolved-fixture-boot").unwrap();
        store::record_ingress_ownership(
            db,
            &store::IngressOwnership {
                scope,
                boot_id: boot.boot_id,
                watermark: boot.durable_watermark,
                sequence_seen: 1,
                ownership_id: "unresolved-owner-job".to_owned(),
                fence_generation: 4,
                acquired_at_ms: 1,
            },
        )
        .unwrap();
        let issued = db
            .assign_and_persist_fps(
                key.predecessor_key.as_str(),
                &[thalamus_core::MessageFps {
                    content_fp: "kept".to_owned(),
                    identity_fp: Some("fixture-kept".to_owned()),
                }],
                1,
            )
            .unwrap();
        store::persist_attempt(
            db,
            &store::D5AttemptRecord {
                key: key.clone(),
                lineage_id: "fixture-lineage".to_owned(),
                ingress_ownership_id: "unresolved-owner-job".to_owned(),
                allocation: store::PositionalAllocation {
                    allocation_id: "unresolved-allocation".to_owned(),
                    messages: vec![store::PositionalIdentity {
                        source_position: 0,
                        mid: issued[0].mid.clone(),
                        ordinal: issued[0].ordinal,
                        source_digest: "fixture-kept".to_owned(),
                    }],
                    reservation_start: None,
                },
                admission_ticket: None,
                receipt_id: None,
                sealed_receipt: None,
                release_authorization: None,
                outcome: store::LocalAttemptOutcome::Unknown,
                attempt_outcome: None,
                redeemed_edge: None,
                outstanding_carry: None,
                aliases: vec![],
                may_have_replied: false,
                send_state: store::SendState::Open,
                alias_open: true,
                fence_generation: 4,
                created_at_ms: 1,
                updated_at_ms: 1,
            },
            store::AdmissionLimits {
                attempts: std::num::NonZeroU64::new(256).unwrap(),
                bytes: std::num::NonZeroU64::new(4194304).unwrap(),
            },
        )
        .unwrap();
        store::bind_ticket_cas(
            db,
            &key,
            &p::AdmissionTicket {
                predecessor_key: key.predecessor_key.clone(),
                agent: key.agent.clone(),
                incarnation: key.incarnation,
                resolve_generation: 1,
            },
        )
        .unwrap();
        key
    }

    #[tokio::test]
    async fn d5_no_client_owner_custody_and_installed_client_failure_cannot_fall_through() {
        if isolate_scenario("default") {
            return;
        }
        for sealed in [false, true] {
            let (_directory, db, key) = if sealed {
                let (directory, db, key, _) = seed();
                (directory, db, key)
            } else {
                let (directory, db) = database();
                let key = seed_bound_unknown(&db);
                (directory, db, key)
            };
            let before = store::load_attempt_by_key(&db, &key).unwrap();
            let runtime = Arc::new(D5Runtime::new(D5Config {
                profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
                store: Arc::clone(&db),
                client: None,
                durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
            }));
            let pipeline = TransformPipeline::new(Box::new(OwnerProjection {
                owner: key.predecessor_key.to_string(),
                versions: Default::default(),
            }))
            .with_d5(runtime);
            let harness = Harness::start_inner(true, false, Some(pipeline)).await;
            let response = harness.send(&input(), &[]).await;
            assert_unavailable(response.0, &response.1, &response.2);
            assert!(harness.upstream_bodies.lock().unwrap().is_empty());
            assert_eq!(store::load_attempt_by_key(&db, &key).unwrap(), before);
        }
        let (_directory, db) = database();
        let body = input();
        let peer = Arc::new(Peer {
            timing: None,
            capacity_pause: Mutex::new(None),
            mode: Mode::Unavailable,
            expected_body: body.clone(),
            checks: AtomicUsize::new(0),
        });
        let runtime = Arc::new(D5Runtime::new(D5Config {
            profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
            store: db,
            client: Some(peer.clone()),
            durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
        }));
        let pipeline =
            TransformPipeline::new(Box::new(NormalProjection(Default::default()))).with_d5(runtime);
        let harness = Harness::start_inner(true, false, Some(pipeline)).await;
        let response = harness.send(&body, &[]).await;
        assert_unavailable(response.0, &response.1, &response.2);
        assert_eq!(peer.checks.load(Ordering::SeqCst), 1);
        assert!(harness.upstream_bodies.lock().unwrap().is_empty());
    }

    struct NoEffectiveProjection {
        stale: p::CarryProjectionV1,
        normal: NormalProjection,
    }
    #[async_trait::async_trait]
    impl Transform for NoEffectiveProjection {
        async fn apply(&self, input: &TransformInput) -> TransformResult {
            let mut result = self.normal.apply(input).await;
            let mut stale = self.stale.clone();
            stale.row_version = 0;
            stale.manifest_digest = p::Digest::new("aa".repeat(32)).unwrap();
            result.d5_carry = Some(stale);
            result.d5_returned = None;
            result
        }
    }

    struct SequenceProjection {
        proof: p::CarryProjectionV1,
        modes: Mutex<std::collections::VecDeque<Mode>>,
        versions: thalamus_core::RowVersionTracker,
    }
    #[async_trait::async_trait]
    impl Transform for SequenceProjection {
        async fn apply(&self, input: &TransformInput) -> TransformResult {
            let mode = self
                .modes
                .lock()
                .unwrap()
                .pop_front()
                .expect("declared response sequence");
            Projection {
                proof: self.proof.clone(),
                mode,
                versions: self.versions.clone(),
            }
            .apply(input)
            .await
        }
    }

    #[derive(Default)]
    struct OrdinaryTiming {
        scope_delay: std::time::Duration,
        capacity_delay: std::time::Duration,
        scope_completed: std::sync::atomic::AtomicBool,
        capacity_started: std::sync::atomic::AtomicBool,
        capacity_completed: std::sync::atomic::AtomicBool,
    }

    struct Peer {
        timing: Option<Arc<OrdinaryTiming>>,
        capacity_pause: Mutex<
            Option<(
                tokio::sync::oneshot::Sender<()>,
                tokio::sync::oneshot::Receiver<()>,
            )>,
        >,
        mode: Mode,
        expected_body: Vec<u8>,
        checks: AtomicUsize,
    }
    #[async_trait::async_trait]
    impl p::D5LineageClient for Peer {
        async fn scope_open(
            &self,
            request: p::ScopeRequest,
        ) -> Result<p::ScopeResult, p::D5ClientError> {
            assert_eq!(request.predecessor_key.as_str(), "http-successor");
            assert_eq!(request.agent.as_str(), "parent");
            if let Some(timing) = &self.timing {
                tokio::time::sleep(timing.scope_delay).await;
                timing.scope_completed.store(true, Ordering::SeqCst);
            }
            Ok(p::ScopeResult::Opened {
                incarnation: 1,
                lineage_id: p::LineageId::new("fixture-lineage").unwrap(),
                resolve_generation: 1,
                created: false,
            })
        }
        async fn resolve(
            &self,
            request: p::ResolveRequest,
        ) -> Result<p::ResolveResult, p::D5ClientError> {
            assert_eq!(request.predecessor_key.as_str(), "http-successor");
            assert!(request.attempt_id.is_none());
            assert!(request.admission_ticket.is_none());
            Ok(p::ResolveResult::Resolved {
                attempt_outcome: None,
                p_fence: p::PFence::None,
                fence_generation: 4,
                resolve_generation: 1,
            })
        }
        async fn capacity_check(
            &self,
            request: p::CapacityCheckRequest,
        ) -> Result<p::CapacityResult, p::D5ClientError> {
            self.checks.fetch_add(1, Ordering::SeqCst);
            if let Some(timing) = &self.timing {
                timing.capacity_started.store(true, Ordering::SeqCst);
                tokio::time::sleep(timing.capacity_delay).await;
                timing.capacity_completed.store(true, Ordering::SeqCst);
            }
            let pause = self.capacity_pause.lock().unwrap().take();
            if let Some((entered, resume)) = pause {
                entered.send(()).unwrap();
                resume.await.unwrap();
            }
            let p::CapacityBody::Inline { bytes } = request.body else {
                panic!("small HTTP fixture must be inline")
            };
            assert_eq!(bytes, self.expected_body);
            assert_eq!(request.model.as_str(), "anthropic/claude-sonnet-4");
            assert_eq!(
                (request.geometry.usable_soft, request.geometry.usable_hard),
                (167000, 200000)
            );
            if matches!(self.mode, Mode::Unavailable) {
                return Err(p::D5ClientError::Timeout);
            }
            let overflow = matches!(self.mode, Mode::Overflow);
            Ok(p::CapacityResult::Checked {
                estimate: p::CapacityEstimateV1 {
                    schema_version: 1,
                    body_sha256: p::Digest::new(format!(
                        "{:x}",
                        Sha256::digest(&self.expected_body)
                    ))
                    .unwrap(),
                    body_bytes: self.expected_body.len() as u64,
                    model: request.model.clone(),
                    reserve_accounting: p::ReserveAccounting::NoneDeclared,
                    geometry_wire: request.geometry,
                    estimator: p::CapacityEstimatorIdentity {
                        identity: "mc-tokenizer".to_owned(),
                        version: "scripted-http-fixture".to_owned(),
                    },
                    x: if overflow { 200000 } else { 567 },
                    reserve: p::Known::Known {
                        value: p::ReserveRecord {
                            model: request.model,
                            tokens: 20000,
                            source: p::ReserveSource::Config,
                            units: p::TokenUnits::Tokens,
                        },
                    },
                    soft_bounded: 167000,
                    fit: if overflow {
                        p::CapacityFit::Overflow {
                            hard_required: 220000,
                        }
                    } else {
                        p::CapacityFit::Fits
                    },
                },
            })
        }
        async fn ticket(&self, _: p::TicketRequest) -> Result<p::TicketResult, p::D5ClientError> {
            panic!("ordinary successor must not sample")
        }
        async fn prepare(
            &self,
            _: p::PrepareRequest,
        ) -> Result<p::PrepareResult, p::D5ClientError> {
            panic!("ordinary successor must not prepare")
        }
        async fn redeem(&self, _: p::RedeemRequest) -> Result<p::RedeemResult, p::D5ClientError> {
            panic!("normal append must not redeem again")
        }
        async fn release(
            &self,
            _: p::ReleaseRequest,
        ) -> Result<p::ReleaseResult, p::D5ClientError> {
            panic!("redeemed carry must not release")
        }
        async fn cancel(&self, _: p::CancelRequest) -> Result<p::CancelResult, p::D5ClientError> {
            panic!("unexpected cancel")
        }
        async fn begin(&self, _: p::BeginRequest) -> Result<p::BeginResult, p::D5ClientError> {
            panic!("unexpected lineage upload")
        }
        async fn put(&self, _: p::PutRequest) -> Result<p::PutResult, p::D5ClientError> {
            panic!("unexpected lineage upload")
        }
        async fn finish(&self, _: p::FinishRequest) -> Result<p::FinishResult, p::D5ClientError> {
            panic!("unexpected lineage upload")
        }
        async fn capacity_begin(
            &self,
            _: p::CapacityBeginRequest,
        ) -> Result<p::BeginResult, p::D5ClientError> {
            panic!("small fixture must remain inline")
        }
        async fn capacity_put(&self, _: p::PutRequest) -> Result<p::PutResult, p::D5ClientError> {
            panic!("small fixture must remain inline")
        }
        async fn capacity_finish(
            &self,
            _: p::FinishRequest,
        ) -> Result<p::FinishResult, p::D5ClientError> {
            panic!("small fixture must remain inline")
        }
    }

    #[tokio::test]
    async fn d5_normal_committed_envelope_is_exact_and_forwarded_retries_advance_it() {
        if isolate_scenario("default") {
            return;
        }
        let (_directory, db) = database();
        let body = br#"{ "model":"claude-sonnet-4", "system" : [{"type":"text","text":"Primary working directory: /tmp/project"}], "tools": [ ], "messages":[{"role":"user","content":"earlier"},{"role":"assistant","content":"reply"},{"role":"user","content":"ordinary"}] }"#.to_vec();
        let peer = Arc::new(Peer {
            timing: None,
            capacity_pause: Mutex::new(None),
            mode: Mode::Normal,
            expected_body: body.clone(),
            checks: AtomicUsize::new(0),
        });
        let runtime = Arc::new(D5Runtime::new(D5Config {
            profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
            store: Arc::clone(&db),
            client: Some(peer.clone()),
            durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
        }));
        let pipeline =
            TransformPipeline::new(Box::new(NormalProjection(Default::default()))).with_d5(runtime);
        let harness = Harness::start_inner(true, false, Some(pipeline)).await;
        let scope = store::EnvelopeScope {
            predecessor_key: p::SessionKey::new("http-successor").unwrap(),
            agent: p::AgentId::new("parent").unwrap(),
            lineage_id: p::LineageId::new("fixture-lineage").unwrap(),
            incarnation: 1,
        };
        let mut ids = Vec::new();
        for sequence in [1, 2] {
            let (status, headers, response) = harness.send(&body, &[]).await;
            assert_eq!(status, StatusCode::CREATED);
            assert_eq!(headers["x-byte-control"], "unchanged");
            assert_eq!(response.as_ref(), b"ordinary upstream\0response");
            let record = store::load_latest_envelope(&db, &scope).unwrap().unwrap();
            assert_eq!(record.ingress_sequence, sequence);
            let p::KnownBytes::Present { bytes, sha256 } = &record.tools_bytes else {
                panic!("known-empty tools must not become unknown")
            };
            assert_eq!(bytes, b"[ ]");
            assert_eq!(sha256.as_str(), format!("{:x}", Sha256::digest(b"[ ]")));
            let p::KnownBytes::Present { bytes, .. } = &record.system_bytes else {
                panic!("normal system missing")
            };
            assert_eq!(
                bytes,
                br#"[{"type":"text","text":"Primary working directory: /tmp/project"}]"#
            );
            let mut hash = Sha256::new();
            hash.update(25_u32.to_be_bytes());
            hash.update(b"mc.d5.envelope-request.v1");
            hash.update(1_u32.to_be_bytes());
            hash.update((body.len() as u64).to_be_bytes());
            hash.update(&body);
            assert_eq!(
                record.request_sha256.as_str(),
                format!("{:x}", hash.finalize())
            );
            assert_eq!(
                record.geometry.reserve_accounting,
                p::ReserveAccounting::NoneDeclared
            );
            let thalamus_core::d5_authorization::AuthorizationAttribution::Current(head) =
                thalamus_core::d5_authorization::authorization_attribution(
                    &db,
                    &scope.predecessor_key,
                    &scope.agent,
                )
                .unwrap()
            else {
                panic!("actual normal send requires committed attribution");
            };
            assert_eq!(head.request_sequence, sequence);
            assert_eq!(head.envelope_digest, record.request_sha256);
            assert_eq!(
                head.estimate.body_sha256.as_str(),
                format!("{:x}", Sha256::digest(&body))
            );
            ids.push(record.request_id);
        }
        assert_ne!(ids[0], ids[1]);
        assert_eq!(
            *harness.upstream_bodies.lock().unwrap(),
            vec![body.clone(), body]
        );
        assert_eq!(peer.checks.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn d5_trusted_setup_rejects_request_boot_labels_and_second_allocator() {
        if isolate_scenario("default") {
            return;
        }
        let (_directory, db) = database();
        let body = input();
        let peer = Arc::new(Peer {
            timing: None,
            capacity_pause: Mutex::new(None),
            mode: Mode::Normal,
            expected_body: body.clone(),
            checks: AtomicUsize::new(0),
        });
        let runtime = D5Runtime::new(D5Config {
            profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
            store: Arc::clone(&db),
            client: Some(peer),
            durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
        });
        let allocator = Arc::new(thalamus_core::IngressAllocator::with_boot_id(
            "trusted-http-boot",
        ));
        runtime
            .register_allocator(Arc::clone(&allocator))
            .await
            .unwrap();
        runtime
            .register_allocator(Arc::clone(&allocator))
            .await
            .unwrap();
        assert!(runtime
            .register_allocator(Arc::new(thalamus_core::IngressAllocator::with_boot_id(
                "trusted-http-boot"
            )))
            .await
            .is_err());
        let opened = runtime
            .open_and_reconcile(p::ScopeRequest {
                predecessor_key: p::SessionKey::new("http-successor").unwrap(),
                agent: p::AgentId::new("parent").unwrap(),
            })
            .await
            .unwrap();
        let geometry = p::GeometryV1 {
            usable_soft: 167000,
            usable_hard: 200000,
            absolute_wall: None,
            derivation: "trusted setup test".to_owned(),
            reserve_accounting: p::ReserveAccounting::NoneDeclared,
        };
        let stamp = allocator.allocate().unwrap();
        runtime
            .prepare_normal_send(
                &opened,
                stamp,
                Bytes::from(body.clone()),
                geometry.clone(),
                None,
                p::SessionId::new("trusted-session").unwrap(),
            )
            .await
            .unwrap();
        let scope = store::EnvelopeScope {
            predecessor_key: p::SessionKey::new("http-successor").unwrap(),
            agent: p::AgentId::new("parent").unwrap(),
            lineage_id: p::LineageId::new("fixture-lineage").unwrap(),
            incarnation: 1,
        };
        let retained = store::load_latest_envelope(&db, &scope);
        let mut forged = allocator.allocate().unwrap();
        forged.boot_id = Arc::from("request-invented-boot");
        assert!(runtime
            .prepare_normal_send(
                &opened,
                forged,
                Bytes::from(body),
                geometry,
                None,
                p::SessionId::new("trusted-session").unwrap()
            )
            .await
            .is_err());
        assert_eq!(store::load_latest_envelope(&db, &scope), retained);
    }

    struct NoClientBarrier {
        db: Arc<thalamus_core::MidStore>,
        entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        resume: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
        projection: NormalProjection,
    }
    #[async_trait::async_trait]
    impl Transform for NoClientBarrier {
        async fn apply(&self, input: &TransformInput) -> TransformResult {
            store::require_no_client_custody(
                &self.db,
                &p::SessionKey::new("http-successor").unwrap(),
                &p::AgentId::new("parent").unwrap(),
            )
            .unwrap();
            self.entered
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .send(())
                .unwrap();
            let resume = self.resume.lock().unwrap().take().unwrap();
            resume.await.unwrap();
            self.projection.apply(input).await
        }
    }

    async fn final_input(
        runtime: &D5Runtime,
        opened: &thalamus_core::d5_admission::OpenedScope,
        peer: &Peer,
        stamp: thalamus_core::RequestStamp,
        body: &[u8],
        uri: &str,
    ) -> thalamus_core::d5_admission::FinalOrdinary {
        let deadline = thalamus_core::d5_admission::PreparationDeadline::start();
        let geometry = p::GeometryV1 {
            usable_soft: 167000,
            usable_hard: 200000,
            absolute_wall: None,
            derivation: "independent final-authorization caller fixture".to_owned(),
            reserve_accounting: p::ReserveAccounting::NoneDeclared,
        };
        let envelope = runtime
            .prepare_normal_send(
                opened,
                stamp,
                Bytes::copy_from_slice(body),
                geometry,
                None,
                p::SessionId::new("fixture-session").unwrap(),
            )
            .await
            .unwrap();
        let checked = thalamus_core::d5_carry::check_final_body(
            peer,
            envelope.record(),
            Bytes::copy_from_slice(body),
        )
        .await
        .unwrap();
        let request = Request::builder()
            .method("POST")
            .uri(uri)
            .header("content-type", "application/json")
            .header("content-length", body.len())
            .body(())
            .unwrap();
        thalamus_core::d5_admission::FinalOrdinary {
            envelope,
            checked,
            request,
            carry: None,
            deadline,
            max_body_bytes: 67_108_864,
        }
    }

    #[tokio::test]
    async fn d5_live_send_holds_scope_and_row_generation_until_provider_headers() {
        if isolate_scenario("default") {
            return;
        }
        use std::future::Future;
        let (_directory, db) = database();
        let body = input();
        let peer = Arc::new(Peer {
            timing: None,
            capacity_pause: Mutex::new(None),
            mode: Mode::Normal,
            expected_body: body.clone(),
            checks: AtomicUsize::new(0),
        });
        let runtime = Arc::new(D5Runtime::new(D5Config {
            profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
            store: Arc::clone(&db),
            client: Some(peer),
            durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
        }));
        let versions = thalamus_core::RowVersionTracker::default();
        let pipeline = TransformPipeline::new(Box::new(NormalProjection(versions.clone())))
            .with_d5(Arc::clone(&runtime));
        let (received_tx, received_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let harness = Harness::start_with_header_pause(
            true,
            false,
            Some(pipeline),
            Some((received_tx, release_rx)),
        )
        .await;
        let mut response = Box::pin(harness.send(&body, &[]));
        tokio::select! { result=&mut response => panic!("response completed before provider-header release: {}",result.0), result=received_rx => result.unwrap() }
        assert_eq!(
            harness.upstream_bodies.lock().unwrap().as_slice(),
            std::slice::from_ref(&body)
        );
        let owner = p::ScopeRequest {
            predecessor_key: p::SessionKey::new("http-successor").unwrap(),
            agent: p::AgentId::new("parent").unwrap(),
        };
        let mut waiting = Box::pin(runtime.open_and_reconcile(owner.clone()));
        std::future::poll_fn(|cx| {
            assert!(
                waiting.as_mut().poll(cx).is_pending(),
                "scope must remain owned while provider headers are pending"
            );
            std::task::Poll::Ready(())
        })
        .await;
        let mut excess = Box::pin(runtime.open_and_reconcile(owner));
        std::future::poll_fn(|cx| {
            assert!(matches!(
                excess.as_mut().poll(cx),
                std::task::Poll::Ready(Err(thalamus_core::d5_admission::RuntimeError::Admission(
                    thalamus_core::d5_admission::AdmissionError::Saturated
                )))
            ));
            std::task::Poll::Ready(())
        })
        .await;
        drop(excess);
        let mut generation = Box::pin(versions.admit("http-successor", 8));
        std::future::poll_fn(|cx| {
            assert!(
                generation.as_mut().poll(cx).is_pending(),
                "new row generation must not overtake provider headers"
            );
            std::task::Poll::Ready(())
        })
        .await;
        release_tx.send(()).unwrap();
        assert_eq!(response.await.0, StatusCode::CREATED);
        let _owner = waiting.await.unwrap();
        let _generation = generation.await;
        assert_eq!(harness.upstream_bodies.lock().unwrap().as_slice(), &[body]);
    }

    #[test]
    fn d5_cancelled_queued_final_authorization_retains_owner_until_commit() {
        if isolate_scenario("default") {
            return;
        }
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap()
            .block_on(async {
                use std::future::Future;
                let (_directory, db) = database();
                let body = input();
                let peer = Arc::new(Peer {
                    timing: None,
                    capacity_pause: Mutex::new(None),
                    mode: Mode::Normal,
                    expected_body: body.clone(),
                    checks: AtomicUsize::new(0),
                });
                let runtime = D5Runtime::new(D5Config {
                    profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
                    store: Arc::clone(&db),
                    client: Some(peer.clone()),
                    durable_jobs: thalamus_core::d5_admission::DurableJobGate::new(
                        std::num::NonZeroUsize::new(2).unwrap(),
                    ),
                });
                let allocator = process_allocator();
                runtime
                    .register_allocator(Arc::clone(&allocator))
                    .await
                    .unwrap();
                let owner = p::ScopeRequest {
                    predecessor_key: p::SessionKey::new("http-successor").unwrap(),
                    agent: p::AgentId::new("parent").unwrap(),
                };
                let opened = runtime.open_and_reconcile(owner.clone()).await.unwrap();
                let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
                let uri = format!(
                    "http://127.0.0.1:{}/v1/messages",
                    listener.local_addr().unwrap().port()
                );
                let final_request = final_input(
                    &runtime,
                    &opened,
                    &peer,
                    allocator.allocate().unwrap(),
                    &body,
                    &uri,
                )
                .await;
                let (started_tx, started_rx) = tokio::sync::oneshot::channel();
                let (finish_tx, finish_rx) = std::sync::mpsc::channel();
                let blocker = runtime
                    .jobs()
                    .submit(move || {
                        started_tx.send(()).unwrap();
                        finish_rx.recv().unwrap();
                    })
                    .unwrap();
                started_rx.await.unwrap();
                let mut caller = Box::pin(runtime.authorize_ordinary(final_request));
                std::future::poll_fn(|cx| {
                    assert!(caller.as_mut().poll(cx).is_pending());
                    std::task::Poll::Ready(())
                })
                .await;
                drop(caller);
                drop(opened);
                assert!(
                    runtime.jobs().try_reserve().is_err(),
                    "the submitted job owns its distinct admission token"
                );
                let mut waiting = Box::pin(runtime.open_and_reconcile(owner.clone()));
                std::future::poll_fn(|cx| {
                    assert!(waiting.as_mut().poll(cx).is_pending());
                    std::task::Poll::Ready(())
                })
                .await;
                let mut excess = Box::pin(runtime.open_and_reconcile(owner.clone()));
                std::future::poll_fn(|cx| {
                    assert!(matches!(
                        excess.as_mut().poll(cx),
                        std::task::Poll::Ready(Err(
                            thalamus_core::d5_admission::RuntimeError::Admission(
                                thalamus_core::d5_admission::AdmissionError::Saturated
                            )
                        ))
                    ));
                    std::task::Poll::Ready(())
                })
                .await;
                drop(excess);
                finish_tx.send(()).unwrap();
                blocker.await.unwrap();
                let _resumed = waiting.await.unwrap();
                assert!(
                    matches!(
                        thalamus_core::d5_authorization::authorization_attribution(
                            &db,
                            &owner.predecessor_key,
                            &owner.agent
                        )
                        .unwrap(),
                        thalamus_core::d5_authorization::AuthorizationAttribution::Current(_)
                    ),
                    "cancelled wait does not erase a completed authorization"
                );
                let mut accept = Box::pin(listener.accept());
                std::future::poll_fn(|cx| {
                    assert!(
                        accept.as_mut().poll(cx).is_pending(),
                        "detached authorization must not itself send"
                    );
                    std::task::Poll::Ready(())
                })
                .await;
            });
    }

    #[tokio::test]
    async fn d5_final_token_loss_retains_uncertainty_and_cannot_recreate_send_authority() {
        if isolate_scenario("default") {
            return;
        }
        let (_directory, db) = database();
        let body = input();
        let peer = Arc::new(Peer {
            timing: None,
            capacity_pause: Mutex::new(None),
            mode: Mode::Normal,
            expected_body: body.clone(),
            checks: AtomicUsize::new(0),
        });
        let runtime = D5Runtime::new(D5Config {
            profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
            store: Arc::clone(&db),
            client: Some(peer.clone()),
            durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
        });
        let allocator = process_allocator();
        runtime
            .register_allocator(Arc::clone(&allocator))
            .await
            .unwrap();
        let owner = p::ScopeRequest {
            predecessor_key: p::SessionKey::new("http-successor").unwrap(),
            agent: p::AgentId::new("parent").unwrap(),
        };
        let opened = runtime.open_and_reconcile(owner.clone()).await.unwrap();
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let uri = format!("http://127.0.0.1:{port}/v1/messages");
        let seen = Arc::new(AtomicUsize::new(0));
        let captured = Arc::clone(&seen);
        let expected = body.clone();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let service =
                hyper::service::service_fn(move |request: Request<hyper::body::Incoming>| {
                    let captured = Arc::clone(&captured);
                    let expected = expected.clone();
                    async move {
                        let actual = request.into_body().collect().await.unwrap().to_bytes();
                        assert_eq!(actual.as_ref(), expected.as_slice());
                        captured.fetch_add(1, Ordering::SeqCst);
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(201)
                                .header("connection", "close")
                                .body(Full::new(Bytes::from_static(b"authorized once")))
                                .unwrap(),
                        )
                    }
                });
            hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service)
                .await
                .unwrap();
        });
        let stamp = allocator.allocate().unwrap();
        let first = final_input(&runtime, &opened, &peer, stamp.clone(), &body, &uri).await;
        let token = runtime.authorize_ordinary(first).await.unwrap();
        let before = thalamus_core::d5_authorization::authorization_attribution(
            &db,
            &owner.predecessor_key,
            &owner.agent,
        )
        .unwrap();
        assert!(matches!(
            before,
            thalamus_core::d5_authorization::AuthorizationAttribution::Current(_)
        ));
        drop(token);
        assert_eq!(seen.load(Ordering::SeqCst), 0);
        let retry = final_input(&runtime, &opened, &peer, stamp, &body, &uri).await;
        assert!(
            runtime.authorize_ordinary(retry).await.is_err(),
            "equal-q durable attribution must not recreate the lost token"
        );
        assert_eq!(
            thalamus_core::d5_authorization::authorization_attribution(
                &db,
                &owner.predecessor_key,
                &owner.agent
            )
            .unwrap(),
            before
        );
        assert_eq!(seen.load(Ordering::SeqCst), 0);
        let next = final_input(
            &runtime,
            &opened,
            &peer,
            allocator.allocate().unwrap(),
            &body,
            &uri,
        )
        .await;
        let live = runtime.authorize_ordinary(next).await.unwrap();
        let upstream = Upstream::http_loopback(port);
        let client = thalamus_core::build_upstream_client(&upstream);
        let response = live.send(&client).await.unwrap();
        assert_eq!(response.status(), 201);
        assert_eq!(
            response
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .as_ref(),
            b"authorized once"
        );
        server.await.unwrap();
        assert_eq!(seen.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn d5_optional_instance_preserves_final_none_to_custody_race_checks() {
        if isolate_scenario("default") {
            return;
        }
        for (label, instances) in instance_cases() {
            for installed in [false, true] {
                let (directory, db) = database();
                let body = input();
                let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
                let (resume_tx, resume_rx) = tokio::sync::oneshot::channel();
                let (client, transform): (Option<Arc<dyn p::D5LineageClient>>, Box<dyn Transform>) =
                    if installed {
                        (
                            Some(Arc::new(Peer {
                                timing: None,
                                capacity_pause: Mutex::new(Some((entered_tx, resume_rx))),
                                mode: Mode::Normal,
                                expected_body: body.clone(),
                                checks: AtomicUsize::new(0),
                            })),
                            Box::new(NormalProjection(Default::default())),
                        )
                    } else {
                        (
                            None,
                            Box::new(NoClientBarrier {
                                db: Arc::clone(&db),
                                entered: Mutex::new(Some(entered_tx)),
                                resume: Mutex::new(Some(resume_rx)),
                                projection: NormalProjection(Default::default()),
                            }),
                        )
                    };
                let runtime = Arc::new(D5Runtime::new(D5Config {
                    profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
                    store: Arc::clone(&db),
                    client,
                    durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
                }));
                let harness = Harness::start_inner(
                    true,
                    false,
                    Some(TransformPipeline::new(transform).with_d5(runtime)),
                )
                .await;
                let mut response = Box::pin(harness.send_with_instances(&body, &instances));
                tokio::select! { response=&mut response => panic!("{label}/installed={installed} completed before final decision barrier: {}",response.0), entered=entered_rx => entered.unwrap() }
                let (_directory, _, key, _) = seed_database(false, (directory, Arc::clone(&db)));
                let before = store::load_attempt_by_key(&db, &key).unwrap();
                resume_tx.send(()).unwrap();
                let response = response.await;
                assert_eq!(
                    response.0,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "{label}/installed={installed}"
                );
                assert!(harness.upstream_bodies.lock().unwrap().is_empty());
                assert_eq!(store::load_attempt_by_key(&db, &key).unwrap(), before);
                assert!(store::load_accepted_carry(&db, &key).unwrap().is_none());
                assert_eq!(
                    thalamus_core::d5_authorization::authorization_attribution(
                        &db,
                        &p::SessionKey::new("http-successor").unwrap(),
                        &p::AgentId::new("parent").unwrap()
                    )
                    .unwrap(),
                    thalamus_core::d5_authorization::AuthorizationAttribution::RetiredOrUnknown
                );
            }
        }
    }

    #[tokio::test]
    async fn d5_final_authorization_rechecks_preliminary_none_after_capacity_wait() {
        if isolate_scenario("default") {
            return;
        }
        let (directory, db) = database();
        let body = input();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (resume_tx, resume_rx) = tokio::sync::oneshot::channel();
        let peer = Arc::new(Peer {
            timing: None,
            capacity_pause: Mutex::new(Some((entered_tx, resume_rx))),
            mode: Mode::Normal,
            expected_body: body.clone(),
            checks: AtomicUsize::new(0),
        });
        let runtime = Arc::new(D5Runtime::new(D5Config {
            profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
            store: Arc::clone(&db),
            client: Some(peer.clone()),
            durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
        }));
        let pipeline =
            TransformPipeline::new(Box::new(NormalProjection(Default::default()))).with_d5(runtime);
        let harness = Harness::start_inner(true, false, Some(pipeline)).await;
        let mut request = Box::pin(harness.send(&body, &[]));
        tokio::select! { result = &mut request => panic!("request completed before custody publication: {}", result.0), result = entered_rx => result.unwrap() }
        let (_directory, _, key, _) = seed_database(false, (directory, Arc::clone(&db)));
        let retained = store::load_attempt_by_key(&db, &key).unwrap();
        resume_tx.send(()).unwrap();
        let response = request.await;
        assert_eq!(response.0, StatusCode::SERVICE_UNAVAILABLE);
        assert!(std::str::from_utf8(&response.2)
            .unwrap()
            .contains("d5_carry_proof_missing"));
        assert!(harness.upstream_bodies.lock().unwrap().is_empty());
        assert_eq!(store::load_attempt_by_key(&db, &key).unwrap(), retained);
        assert!(store::load_accepted_carry(&db, &key).unwrap().is_none());
        let scope = store::EnvelopeScope {
            predecessor_key: p::SessionKey::new("http-successor").unwrap(),
            agent: p::AgentId::new("parent").unwrap(),
            lineage_id: p::LineageId::new("fixture-lineage").unwrap(),
            incarnation: 1,
        };
        assert!(matches!(
            store::load_latest_envelope(&db, &scope),
            Err(store::D5StoreError::NewerUnusable)
        ));
        assert_eq!(peer.checks.load(Ordering::SeqCst), 1);
        assert_eq!(
            thalamus_core::d5_authorization::authorization_attribution(
                &db,
                &scope.predecessor_key,
                &scope.agent
            )
            .unwrap(),
            thalamus_core::d5_authorization::AuthorizationAttribution::RetiredOrUnknown
        );
    }

    #[tokio::test]
    async fn d5_no_client_final_recheck_observes_redemption_after_preliminary_none() {
        if isolate_scenario("default") {
            return;
        }
        let (directory, db) = database();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (resume_tx, resume_rx) = tokio::sync::oneshot::channel();
        let runtime = Arc::new(D5Runtime::new(D5Config {
            profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
            store: Arc::clone(&db),
            client: None,
            durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
        }));
        let pipeline = TransformPipeline::new(Box::new(NoClientBarrier {
            db: Arc::clone(&db),
            entered: Mutex::new(Some(entered_tx)),
            resume: Mutex::new(Some(resume_rx)),
            projection: NormalProjection(Default::default()),
        }))
        .with_d5(runtime);
        let harness = Harness::start_inner(true, false, Some(pipeline)).await;
        let body = input();
        let mut request = Box::pin(harness.send(&body, &[]));
        tokio::select! { result = &mut request => panic!("request completed before scheduled publication: {}", result.0), result = entered_rx => result.unwrap() }
        let (_directory, _, key, _) = seed_database(false, (directory, Arc::clone(&db)));
        let before = store::load_attempt_by_key(&db, &key).unwrap();
        resume_tx.send(()).unwrap();
        let response = request.await;
        assert_unavailable(response.0, &response.1, &response.2);
        assert!(harness.upstream_bodies.lock().unwrap().is_empty());
        assert_eq!(store::load_attempt_by_key(&db, &key).unwrap(), before);
        assert!(store::load_accepted_carry(&db, &key).unwrap().is_none());
    }

    #[tokio::test]
    async fn d5_no_client_final_snapshot_refuses_incoming_or_corrupt_custody() {
        if isolate_scenario("default") {
            return;
        }
        for mode in ["empty", "incoming", "corrupt"] {
            let (_directory, db) = if mode == "incoming" {
                let (directory, db, key, _) = seed();
                assert!(
                    store::require_no_client_custody(&db, &key.predecessor_key, &key.agent)
                        .is_err()
                );
                (directory, db)
            } else {
                database()
            };
            let runtime = Arc::new(D5Runtime::new(D5Config {
                profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
                store: Arc::clone(&db),
                client: None,
                durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
            }));
            let pipeline = TransformPipeline::new(Box::new(NormalProjection(Default::default())))
                .with_d5(runtime);
            let harness = Harness::start_inner(true, false, Some(pipeline)).await;
            if mode == "corrupt" {
                db.shared_store()
                    .with_conn_fenced(|conn| conn.execute_batch("DROP TABLE d5_attempts"))
                    .unwrap();
            }
            let body = input();
            let response = harness.send(&body, &[]).await;
            if mode == "empty" {
                assert_eq!(response.0, StatusCode::CREATED);
                assert_eq!(harness.upstream_bodies.lock().unwrap().as_slice(), &[body]);
            } else {
                assert_unavailable(response.0, &response.1, &response.2);
                assert!(harness.upstream_bodies.lock().unwrap().is_empty());
            }
        }
    }

    #[tokio::test]
    async fn d5_normal_envelope_persistence_cuts_send_zero_provider_bytes() {
        for cut in ["pending", "record", "clear"] {
            if isolate_scenario(cut) {
                continue;
            }
            let (_directory, db) = database();
            let body = br#"{"model":"claude-sonnet-4","system":"Primary working directory: /tmp/project","tools":[],"messages":[{"role":"user","content":"earlier"},{"role":"user","content":"ordinary"}]}"#.to_vec();
            let peer = Arc::new(Peer {
                timing: None,
                capacity_pause: Mutex::new(None),
                mode: Mode::Normal,
                expected_body: body.clone(),
                checks: AtomicUsize::new(0),
            });
            let runtime = Arc::new(D5Runtime::new(D5Config {
                profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
                store: Arc::clone(&db),
                client: Some(peer),
                durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
            }));
            let pipeline = TransformPipeline::new(Box::new(NormalProjection(Default::default())))
                .with_d5(runtime);
            let harness = Harness::start_inner(true, false, Some(pipeline)).await;
            assert_eq!(harness.send(&body, &[]).await.0, StatusCode::CREATED);
            let sql = match cut {
            "pending" => "CREATE TRIGGER normal_cut BEFORE INSERT ON d5_envelope_pending BEGIN SELECT RAISE(ABORT,'pending cut'); END;",
            "record" => "CREATE TRIGGER normal_cut BEFORE UPDATE OF state ON d5_envelope_slots WHEN NEW.state='available' BEGIN SELECT RAISE(ABORT,'record cut'); END;",
            "clear" => "CREATE TRIGGER normal_cut BEFORE DELETE ON d5_envelope_pending BEGIN SELECT RAISE(ABORT,'clear cut'); END;",
            _ => unreachable!(),
        };
            db.shared_store()
                .with_conn_fenced(|transaction| transaction.execute_batch(sql))
                .unwrap();
            let (status, headers, bytes) = harness.send(&body, &[]).await;
            assert_unavailable(status, &headers, &bytes);
            assert_eq!(
                harness.upstream_bodies.lock().unwrap().len(),
                1,
                "{cut} must not submit the second body"
            );
            let scope = store::EnvelopeScope {
                predecessor_key: p::SessionKey::new("http-successor").unwrap(),
                agent: p::AgentId::new("parent").unwrap(),
                lineage_id: p::LineageId::new("fixture-lineage").unwrap(),
                incarnation: 1,
            };
            if cut == "pending" {
                assert_eq!(
                    store::load_latest_envelope(&db, &scope)
                        .unwrap()
                        .unwrap()
                        .ingress_sequence,
                    1
                );
            } else {
                assert!(
                    matches!(
                        store::load_latest_envelope(&db, &scope),
                        Err(store::D5StoreError::NewerUnusable)
                    ),
                    "{cut}"
                );
            }
        }
    }

    #[tokio::test]
    async fn d5_refusal_call_sites_use_exact_codes() {
        if isolate_scenario("default") {
            return;
        }
        let literals: serde_json::Value = serde_json::from_str(include_str!(
            "../../../e2e/fixtures/d5-preservation-refusal-envelopes.json"
        ))
        .unwrap();
        for (mode, code) in [
            (Mode::Missing, "d5_carry_proof_missing"),
            (Mode::Mismatch, "d5_carry_proof_mismatch"),
            (Mode::DecodeMismatch, "d5_carry_proof_mismatch"),
            (Mode::Overflow, "d5_post_seal_overflow"),
            (Mode::Unavailable, "d5_preservation_unavailable"),
        ] {
            let (_directory, db, key, proof) = seed();
            let body = input();
            let peer = Arc::new(Peer {
                timing: None,
                capacity_pause: Mutex::new(None),
                mode,
                expected_body: output(&body).0,
                checks: AtomicUsize::new(0),
            });
            let runtime = Arc::new(D5Runtime::new(D5Config {
                profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
                store: Arc::clone(&db),
                client: Some(peer.clone()),
                durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
            }));
            let pipeline = TransformPipeline::new(Box::new(Projection {
                proof,
                mode,
                versions: Default::default(),
            }))
            .with_d5(runtime);
            let harness = Harness::start_inner(true, false, Some(pipeline)).await;
            let (status, headers, bytes) = harness.send(&body, &[]).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{code}");
            assert_eq!(headers["content-type"], "application/json");
            let literal = literals["cases"]
                .as_array()
                .unwrap()
                .iter()
                .find(|case| case["code"] == code)
                .unwrap();
            assert_eq!(
                bytes.as_ref(),
                literal["body_utf8"].as_str().unwrap().as_bytes(),
                "{code}"
            );
            assert!(harness.upstream_bodies.lock().unwrap().is_empty());
            assert!(store::load_accepted_carry(&db, &key).unwrap().is_none());
            assert!(
                !store::load_attempt_by_key(&db, &key)
                    .unwrap()
                    .unwrap()
                    .outstanding_carry
                    .unwrap()
                    .discharged
            );
        }
    }

    #[tokio::test]
    async fn d5_configured_summary_cannot_reach_legacy_unpreserved_reply() {
        if isolate_scenario("default") {
            return;
        }
        let (_directory, db, _, proof) = seed();
        let body = request(false, true);
        let peer = Arc::new(Peer {
            timing: None,
            capacity_pause: Mutex::new(None),
            mode: Mode::Valid,
            expected_body: output(&body).0,
            checks: AtomicUsize::new(0),
        });
        let runtime = Arc::new(D5Runtime::new(D5Config {
            profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
            store: db,
            client: Some(peer.clone()),
            durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
        }));
        let pipeline = TransformPipeline::new(Box::new(Projection {
            proof,
            mode: Mode::Valid,
            versions: Default::default(),
        }))
        .with_d5(runtime);
        let harness = Harness::start_inner(true, false, Some(pipeline)).await;
        let (status, headers, bytes) = harness.send(&body, &[]).await;
        assert_unavailable(status, &headers, &bytes);
        assert!(harness.upstream_bodies.lock().unwrap().is_empty());
        assert_eq!(peer.checks.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn d5_http_aliases_share_one_receipt_but_distinct_receipts_never_partially_publish() {
        if isolate_scenario("default") {
            return;
        }
        let (_alias_dir, alias_db, alias_key, alias_proof) = seed_aliases(true);
        let body = input();
        let peer = Arc::new(Peer {
            timing: None,
            capacity_pause: Mutex::new(None),
            mode: Mode::Valid,
            expected_body: output(&body).0,
            checks: AtomicUsize::new(0),
        });
        let runtime = Arc::new(D5Runtime::new(D5Config {
            profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
            store: Arc::clone(&alias_db),
            client: Some(peer),
            durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
        }));
        let pipeline = TransformPipeline::new(Box::new(Projection {
            proof: alias_proof,
            mode: Mode::Valid,
            versions: Default::default(),
        }))
        .with_d5(runtime);
        let harness = Harness::start_inner(true, false, Some(pipeline)).await;
        assert_eq!(harness.send(&body, &[]).await.0, StatusCode::CREATED);
        let aliases = store::load_successor_carry_attempts(
            &alias_db,
            &p::SessionKey::new("http-successor").unwrap(),
            &p::AgentId::new("parent").unwrap(),
        )
        .unwrap();
        assert_eq!(aliases.len(), 2);
        assert!(aliases
            .iter()
            .all(|alias| store::load_accepted_carry(&alias_db, &alias.key)
                .unwrap()
                .is_some()));
        assert!(store::load_accepted_carry(&alias_db, &alias_key)
            .unwrap()
            .is_some());
        drop(harness);

        let (_directory, db, first, proof) = seed();
        let second = second_receipt(&db, &first);
        let peer = Arc::new(Peer {
            timing: None,
            capacity_pause: Mutex::new(None),
            mode: Mode::Valid,
            expected_body: output(&body).0,
            checks: AtomicUsize::new(0),
        });
        let runtime = Arc::new(D5Runtime::new(D5Config {
            profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
            store: Arc::clone(&db),
            client: Some(peer),
            durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
        }));
        let modes = [Mode::Valid, Mode::Missing, Mode::Incomplete, Mode::Valid]
            .into_iter()
            .collect();
        let pipeline = TransformPipeline::new(Box::new(SequenceProjection {
            proof: proof.clone(),
            modes: Mutex::new(modes),
            versions: Default::default(),
        }))
        .with_d5(runtime);
        let harness = Harness::start_inner(true, false, Some(pipeline)).await;
        for code in ["d5_preservation_unavailable", "d5_preservation_unavailable"] {
            let response = harness.send(&body, &[]).await;
            assert_eq!(response.0, StatusCode::SERVICE_UNAVAILABLE);
            assert!(std::str::from_utf8(&response.2).unwrap().contains(code));
            for key in [&first, &second] {
                assert!(store::load_accepted_carry(&db, key).unwrap().is_none());
                assert!(
                    !store::load_attempt_by_key(&db, key)
                        .unwrap()
                        .unwrap()
                        .outstanding_carry
                        .unwrap()
                        .discharged
                );
            }
            assert!(harness.upstream_bodies.lock().unwrap().is_empty());
        }
        let receipt = store::load_attempt_by_key(&db, &second)
            .unwrap()
            .unwrap()
            .sealed_receipt
            .unwrap();
        let mut discharged = proof;
        discharged.receipt_id = receipt.receipt_id;
        discharged.archive_id = receipt.refs.as_ref().unwrap().archive_id.clone();
        discharged.manifest_digest = receipt.refs.unwrap().manifest_digest;
        for member in &mut discharged.members {
            member.validation = p::CarryMemberValidationV1::Projected {
                unit: p::UnitKey::new("reduction-empty").unwrap(),
                row_version: 7,
                sha256: p::Digest::new(
                    "b77ac23a244e2bd2cf3efd37e3fb39a895e307006f6297b34b04a9b6e1501c46",
                )
                .unwrap(),
            };
        }
        discharged.projection_digest.sha256 =
            p::Digest::new("8bd266e82ca0344f38d4f454906b1350df3e53ef61e26f56a13d4cdefb2f569f")
                .unwrap();
        discharged.projection_digest.units = serde_json::from_str(r#"[{"unit":"reduction-empty","kind":{"kind":"reduction"},"coverage":{"start":0,"end":0},"locator":null,"sha256":"b77ac23a244e2bd2cf3efd37e3fb39a895e307006f6297b34b04a9b6e1501c46"}]"#).unwrap();
        discharged.coverage_proof = serde_json::from_str(
            r#"[{"kind":"discharged","by":{"kind":"reduction","units":["reduction-empty"]}}]"#,
        )
        .unwrap();
        store::accept_carry_pass(&db, &second, &discharged, &[], None).unwrap();
        let retained = store::load_accepted_carry(&db, &second).unwrap();
        let incomplete = harness.send(&body, &[]).await;
        assert_eq!(incomplete.0, StatusCode::SERVICE_UNAVAILABLE);
        assert!(std::str::from_utf8(&incomplete.2)
            .unwrap()
            .contains("d5_preservation_unavailable"));
        assert!(store::load_accepted_carry(&db, &first).unwrap().is_none());
        assert_eq!(store::load_accepted_carry(&db, &second).unwrap(), retained);
        // MC discharge alone does not complete the newly introduced local journal.
        // Two Pending targets remain unavailable even when one MC flag is discharged.
        assert_eq!(
            harness.send(&body, &[]).await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert!(store::load_accepted_carry(&db, &first).unwrap().is_none());
        assert_eq!(store::load_accepted_carry(&db, &second).unwrap(), retained);
        assert!(harness.upstream_bodies.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn d5_final_provider_messages_must_match_the_actual_returned_witness() {
        if isolate_scenario("default") {
            return;
        }
        for mode in [Mode::BodyDrift, Mode::WitnessDrift] {
            let (_directory, db, key, proof) = seed();
            let body = input();
            let mut priced: serde_json::Value = serde_json::from_slice(&output(&body).0).unwrap();
            if matches!(mode, Mode::BodyDrift) {
                priced["messages"][0]["content"] =
                    serde_json::json!("independently changed provider tail");
            }
            // The peer reports a fitting budget for the changed request bytes.
            // That does not prove the content matches Magic Context's returned
            // messages; the gateway's content comparison must reject the changed tail.
            let peer = Arc::new(Peer {
                timing: None,
                capacity_pause: Mutex::new(None),
                mode,
                expected_body: serde_json::to_vec(&priced).unwrap(),
                checks: AtomicUsize::new(0),
            });
            let runtime = Arc::new(D5Runtime::new(D5Config {
                profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
                store: Arc::clone(&db),
                client: Some(peer.clone()),
                durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
            }));
            let pipeline = TransformPipeline::new(Box::new(Projection {
                proof,
                mode,
                versions: Default::default(),
            }))
            .with_d5(runtime);
            let harness = Harness::start_inner(true, false, Some(pipeline)).await;
            let before = store::load_attempt_by_key(&db, &key).unwrap();
            let response = harness.send(&body, &[]).await;
            assert_eq!(response.0, StatusCode::SERVICE_UNAVAILABLE);
            assert!(std::str::from_utf8(&response.2)
                .unwrap()
                .contains("d5_carry_proof_mismatch"));
            assert_eq!(peer.checks.load(Ordering::SeqCst), 0);
            assert!(harness.upstream_bodies.lock().unwrap().is_empty());
            assert_eq!(store::load_attempt_by_key(&db, &key).unwrap(), before);
            assert!(store::load_accepted_carry(&db, &key).unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn d5_current_empty_reduction_discharges_without_faking_a_fold() {
        if isolate_scenario("default") {
            return;
        }
        let (_directory, db, key, proof) = seed();
        let body = input();
        let peer = Arc::new(Peer {
            timing: None,
            capacity_pause: Mutex::new(None),
            mode: Mode::EmptyReduction,
            expected_body: body.clone(),
            checks: AtomicUsize::new(0),
        });
        let runtime = Arc::new(D5Runtime::new(D5Config {
            profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
            store: Arc::clone(&db),
            client: Some(peer.clone()),
            durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
        }));
        let stale = proof.clone();
        let pipeline = TransformPipeline::new(Box::new(Projection {
            proof,
            mode: Mode::EmptyReduction,
            versions: Default::default(),
        }))
        .with_d5(Arc::clone(&runtime));
        let harness = Harness::start_inner(true, false, Some(pipeline)).await;
        let response = harness.send(&body, &[]).await;
        assert_eq!(response.0, StatusCode::CREATED);
        let accepted = store::load_accepted_carry(&db, &key).unwrap().unwrap();
        assert_eq!(accepted.units.len(), 1);
        assert!(accepted.units[0].record.locator.is_none());
        assert!(matches!(
            accepted.units[0].record.kind,
            p::UnitKindV1::Reduction
        ));
        assert_eq!(accepted.folded_frontier, None);
        assert!(
            store::load_attempt_by_key(&db, &key)
                .unwrap()
                .unwrap()
                .outstanding_carry
                .unwrap()
                .discharged
        );
        assert_eq!(
            harness.upstream_bodies.lock().unwrap().as_slice(),
            std::slice::from_ref(&body)
        );
        assert!(matches!(
            runtime
                .custody_requirements(
                    p::SessionKey::new("http-successor").unwrap(),
                    p::AgentId::new("parent").unwrap()
                )
                .await
                .unwrap(),
            thalamus_core::d5_local_transfer::CustodyRequirements::None
        ));
        *harness.pipeline_slot.write().unwrap() = Some(Arc::new(
            TransformPipeline::new(Box::new(NoEffectiveProjection {
                stale,
                normal: NormalProjection(Default::default()),
            }))
            .with_d5(runtime),
        ));
        assert_eq!(harness.send(&body, &[]).await.0, StatusCode::CREATED);
        assert_eq!(
            store::load_accepted_carry(&db, &key).unwrap().unwrap(),
            accepted,
            "no effective obligation means no new carry verdict"
        );
        assert_eq!(
            harness.upstream_bodies.lock().unwrap().as_slice(),
            &[body.clone(), body]
        );
        assert_eq!(peer.checks.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn d5_successor_http_accepts_verified_actual_carry_and_publishes_pass() {
        if isolate_scenario("default") {
            return;
        }
        let (_directory, db, key, proof) = seed();
        let body = input();
        let expected = output(&body).0;
        let peer = Arc::new(Peer {
            timing: None,
            capacity_pause: Mutex::new(None),
            mode: Mode::Valid,
            expected_body: expected.clone(),
            checks: AtomicUsize::new(0),
        });
        let runtime = Arc::new(D5Runtime::new(D5Config {
            profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
            store: Arc::clone(&db),
            client: Some(peer.clone()),
            durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
        }));
        let pipeline = TransformPipeline::new(Box::new(Projection {
            proof,
            mode: Mode::Valid,
            versions: Default::default(),
        }))
        .with_d5(runtime);
        let harness = Harness::start_inner(true, false, Some(pipeline)).await;
        let (status, _, response) = harness.send(&body, &[]).await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(response.as_ref(), b"ordinary upstream\0response");
        assert_eq!(*harness.upstream_bodies.lock().unwrap(), vec![expected]);
        assert_eq!(peer.checks.load(Ordering::SeqCst), 1);
        assert_eq!(
            store::load_accepted_carry(&db, &key)
                .unwrap()
                .unwrap()
                .proof
                .row_version,
            7
        );
    }
}

mod preparation_http {
    use super::*;
    use sha2::{Digest as _, Sha256};
    use thalamus_core::d5_admission::{D5Config, D5Runtime};
    use thalamus_core::d5_protocol as p;
    use thalamus_core::mid::d5_store as store;

    const F: &str = "66fe7e736c94b3b353a2768cb57e811e391395bf2260cdf57878cf09dd8be116";
    const MANIFEST: &str = "c9988784f949c91433d449838e065fc4854bd82c2ae9bc27957cb46112fd8f49";
    const P: &str = "http-preservation-session";

    struct SourceProjection {
        peer: Arc<Peer>,
        db: Arc<thalamus_core::MidStore>,
        versions: thalamus_core::RowVersionTracker,
    }
    fn fps(messages: &[serde_json::Value]) -> Vec<thalamus_core::MessageFps> {
        messages
            .iter()
            .map(|message| {
                let fp = thalamus_core::content_fingerprint(message);
                thalamus_core::MessageFps {
                    content_fp: fp.clone(),
                    identity_fp: Some(fp),
                }
            })
            .collect()
    }
    #[async_trait::async_trait]
    impl Transform for SourceProjection {
        async fn apply(&self, input: &TransformInput) -> TransformResult {
            let body: serde_json::Value = serde_json::from_slice(&input.body).unwrap();
            let fingerprints = fps(body["messages"].as_array().unwrap());
            let db = Arc::clone(&self.db);
            let session = input.session_id.clone();
            let agent = input.agent_id.clone();
            let resolved = input
                .d5_runtime
                .as_ref()
                .unwrap()
                .jobs()
                .submit(move || {
                    db.resolve_and_assign_fps(&session, agent.as_deref(), &fingerprints, 1)
                })
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let mut result = IdentityTransform.apply(input).await;
            result.conversation_key = Some(resolved.conversation_key.clone());
            result.resolved_conversation_key = Some(resolved.conversation_key.clone());
            let current = p::SessionKey::new(resolved.conversation_key.clone()).unwrap();
            let agent = p::AgentId::new(input.agent_id.as_deref().unwrap_or("parent")).unwrap();
            let runtime = input.d5_runtime.as_ref().unwrap();
            let discovery = runtime
                .native_predecessor(current.clone(), agent, input.agent_id.clone())
                .await
                .unwrap();
            if let Some(prior) = discovery {
                let messages = body["messages"].as_array().unwrap();
                let scan = thalamus_core::d5_recognition::scan_receipt_markers(
                    messages,
                    &resolved.assigned,
                );
                let continuation = thalamus_core::d5_admission::native_continuation_identity(
                    messages,
                    &resolved.assigned,
                );
                if let Err(error) = runtime
                    .observe_native(prior, current.clone(), scan, continuation)
                    .await
                {
                    result.outcome =
                        thalamus_core::TransformOutcome::Unavailable(format!("native: {error:?}"));
                    result.d5_failure = Some(thalamus_core::d5_carry::D5Failure::Unavailable);
                    return result;
                }
            }
            let (_, permit) = self.versions.admit(&resolved.conversation_key, 1).await;
            result.row_version = Some(1);
            result.send_permit = Some(permit);
            if self
                .peer
                .edge
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|edge| edge.successor_key == current)
            {
                let receipt = self.peer.receipt.lock().unwrap().clone().unwrap();
                let archive = self
                    .peer
                    .nested
                    .lock()
                    .unwrap()
                    .as_ref()
                    .filter(|_| {
                        receipt.receipt_id.as_str() == "0f5c2d7e-1234-4abc-8def-0123456789ac"
                    })
                    .map(|fixture| fixture.archive.clone())
                    .unwrap_or_else(|| {
                        serde_json::from_slice::<serde_json::Value>(&normal()).unwrap()["messages"]
                            .as_array()
                            .unwrap()
                            .clone()
                    });
                let (bytes, returned, proof) =
                    rendered_carry(body, &resolved.assigned, &receipt, &archive);
                result.outcome = thalamus_core::TransformOutcome::Rewritten(bytes);
                result.d5_returned = Some(returned);
                result.d5_carry = Some(proof);
                if let Some(fixture) = self.peer.nested.lock().unwrap().as_ref() {
                    match fixture.fault {
                        1 => {
                            result.d5_carry.as_mut().unwrap().members.remove(0);
                        }
                        2 => {
                            result.d5_carry.as_mut().unwrap().row_version = 0;
                        }
                        3 => {
                            result.d5_carry = None;
                        }
                        _ => {}
                    }
                }
            }
            result
        }
        async fn capture_compaction(
            &self,
            body: &[u8],
            identity: &thalamus_core::RequestIdentity,
            jobs: &thalamus_core::d5_admission::DurableJobGate,
        ) -> Result<thalamus_core::transform::D5SourceMaterial, String> {
            if self.peer.stalled_stage.load(Ordering::SeqCst) == 5 {
                self.peer
                    .calls
                    .lock()
                    .unwrap()
                    .push("stalled-capture".to_owned());
                return std::future::pending().await;
            }
            let reservation = jobs.try_reserve().map_err(|error| format!("{error:?}"))?;
            let captured = thalamus_core::d5_admission::capture_compaction_source(body)?;
            let values = captured
                .messages
                .iter()
                .map(|raw| serde_json::from_str(raw.get()).unwrap())
                .collect::<Vec<serde_json::Value>>();
            let fingerprints = fps(&values);
            let db = Arc::clone(&self.db);
            let session = identity.session_id.clone();
            let agent = identity.agent.clone();
            reservation
                .submit(move || {
                    let resolved = db
                        .resolve_and_assign_fps(&session, agent.agent_id(), &fingerprints, 1)
                        .unwrap();
                    let source = captured
                        .messages
                        .iter()
                        .zip(&resolved.assigned)
                        .enumerate()
                        .map(|(position, (raw, assigned))| {
                            thalamus_core::d5_normalize::SourceMessage::from_raw(
                                position as u64,
                                assigned.ordinal,
                                raw,
                            )
                            .unwrap()
                        })
                        .collect::<Vec<_>>();
                    let messages =
                        thalamus_core::d5_normalize::normalize_messages(&source).unwrap();
                    let positions = resolved
                        .assigned
                        .into_iter()
                        .zip(fingerprints)
                        .enumerate()
                        .map(|(position, (assigned, fp))| store::PositionalIdentity {
                            source_position: position as u64,
                            mid: assigned.mid,
                            ordinal: assigned.ordinal,
                            source_digest: fp.identity_fp.unwrap(),
                        })
                        .collect();
                    Ok(thalamus_core::transform::D5SourceMaterial {
                        predecessor_key: p::SessionKey::new(resolved.conversation_key).unwrap(),
                        agent: agent.d5_agent().unwrap(),
                        messages,
                        positions,
                    })
                })
                .await
                .map_err(|error| error.to_string())?
        }
    }

    fn rendered_carry(
        mut body: serde_json::Value,
        assigned: &[thalamus_core::AssignedMid],
        receipt: &p::ReceiptV1,
        archive: &[serde_json::Value],
    ) -> (
        Vec<u8>,
        thalamus_core::d5_carry::ReturnedCarryPass,
        p::CarryProjectionV1,
    ) {
        let messages = body["messages"].as_array_mut().unwrap();
        messages.splice(0..0, archive.iter().cloned());
        let encoded = messages
            .iter()
            .map(|message| serde_json::value::to_raw_value(message).unwrap())
            .collect::<Vec<_>>();
        let manifest = receipt.manifest.as_ref().unwrap();
        assert_eq!(manifest.messages.len(), archive.len());
        let mut stamps = manifest
            .messages
            .iter()
            .map(|message| thalamus_core::d5_carry::ReturnedIdentity {
                harness_id: Some(message.native_mid.to_string()),
                ordinal: Some(message.ordinal),
                synthetic: false,
            })
            .collect::<Vec<_>>();
        stamps.extend(
            assigned
                .iter()
                .map(|assigned| thalamus_core::d5_carry::ReturnedIdentity {
                    harness_id: Some(assigned.mid.clone()),
                    ordinal: Some(assigned.ordinal),
                    synthetic: false,
                }),
        );
        let returned = thalamus_core::d5_carry::ReturnedCarryPass {
            messages: thalamus_core::d5_carry::capture_returned(&stamps, &encoded).unwrap(),
            folded_frontier: None,
        };
        let identities = manifest
            .messages
            .iter()
            .flat_map(|message| {
                message
                    .blocks
                    .iter()
                    .map(|block| block.predecessor_identity.clone())
            })
            .collect::<Vec<_>>();
        let members = manifest.messages.iter().flat_map(|message| message.blocks.iter().map(|block| serde_json::json!({"identity":block.predecessor_identity,"validation":{"kind":"frozen","served_sha256":block.served.sha256}}))).collect::<Vec<_>>();
        let proof = serde_json::from_value(serde_json::json!({"schema_version":1,"receipt_id":receipt.receipt_id,"archive_id":receipt.refs.as_ref().unwrap().archive_id,"manifest_digest":receipt.refs.as_ref().unwrap().manifest_digest,"row_version":1,"coverage_identity":null,"native_continuation_identity":receipt.frontiers.as_ref().unwrap().native_continuation_identity,"members":members,"projection_digest":{"sha256":"9a1f6b40b573a877279f33c6e43539088ac62c4b4d52c1e949651400a71b959e","row_version":1,"units":[]},"coverage_proof":[{"kind":"receipt_backed","covered":identities}]})).unwrap();
        (serde_json::to_vec(&body).unwrap(), returned, proof)
    }

    struct NestedFixture {
        source: Vec<serde_json::Value>,
        archive: Vec<serde_json::Value>,
        origin_receipt: Option<p::ReceiptV1>,
        origin_edge: Option<p::LineageEdge>,
        fault: u8,
    }

    struct SourceUploadControl {
        expected: Vec<u8>,
        chunks: Vec<Vec<u8>>,
    }
    impl SourceUploadControl {
        fn reference(&self) -> p::UploadRef {
            p::UploadRef {
                upload_id: p::UploadId::new("source-upload-fixture").unwrap(),
                digest: p::Digest::new(format!("{:x}", Sha256::digest(&self.expected))).unwrap(),
                total_bytes: self.expected.len() as u64,
            }
        }
    }

    struct Peer {
        source_upload: Mutex<Option<SourceUploadControl>>,
        nested: Mutex<Option<NestedFixture>>,
        db: Mutex<std::sync::Weak<thalamus_core::MidStore>>,
        template: p::ReceiptV1,
        receipt: Arc<Mutex<Option<p::ReceiptV1>>>,
        delay_prepare: std::sync::atomic::AtomicBool,
        stalled_stage: std::sync::atomic::AtomicU8,
        pause_after_seal: Mutex<
            Option<(
                tokio::sync::oneshot::Sender<()>,
                tokio::sync::oneshot::Receiver<()>,
            )>,
        >,
        prepare_started: Mutex<Option<std::time::Instant>>,
        late_seal: Arc<tokio::sync::Notify>,
        calls: Mutex<Vec<String>>,
        lose_prepare: std::sync::atomic::AtomicBool,
        released: std::sync::atomic::AtomicBool,
        lose_release: std::sync::atomic::AtomicBool,
        release_ids: Mutex<Vec<p::ReleaseAttemptId>>,
        edge: Mutex<Option<p::LineageEdge>>,
        redeems: Mutex<Vec<p::RedeemRequest>>,
        lose_redeem: std::sync::atomic::AtomicBool,
        expected_marker_text: Mutex<Option<String>>,
        expected_successor_body: Mutex<Option<Vec<u8>>>,
        expected_ordinary_body: Mutex<Vec<u8>>,
    }
    impl Peer {
        fn prepare_nested(&self, request: p::PrepareRequest) -> p::PrepareResult {
            const F2: &str = "f6335ef79a3d7737d5fab06462ebf88d2950cf0d8616e4b8f22ac0116191e48b";
            const M2: &str = "5f731e40dc8c6903c84a47b084bfafd3b28fdbc82117c63709d55387dd50631e";
            assert_eq!(request.predecessor_key.as_str(), format!("{P}␟1"));
            assert_eq!(
                request.attempt_id.as_str(),
                "attempt:http-control-boot:0000000000000004"
            );
            assert_eq!(request.material_fingerprint.digest.as_str(), F2);
            let p::PrepareSource::Inline { segment } = &request.source_segment else {
                panic!("nested tiny fixture must be inline")
            };
            let mut nested = self.nested.lock().unwrap();
            let fixture = nested.as_mut().unwrap();
            assert_eq!(segment.messages.len(), 2);
            for (position, message) in segment.messages.iter().enumerate() {
                assert_eq!(message.ordinal, position as u64 + 2);
                assert_eq!(message.mid.as_str(), format!("ccm-{}", position + 2));
                let expected = serde_json::to_vec(
                    &serde_json::json!({"text":fixture.source[position]["content"]}),
                )
                .unwrap();
                assert_eq!(message.blocks[0].bytes, expected);
            }
            let origin = self.receipt.lock().unwrap().clone().unwrap();
            assert_eq!(
                origin.receipt_id.as_str(),
                "0f5c2d7e-1234-4abc-8def-0123456789ab"
            );
            fixture.origin_receipt = Some(origin.clone());
            fixture.origin_edge = self.edge.lock().unwrap().clone();
            let mut receipt = origin.clone();
            receipt.receipt_id = p::ReceiptId::new("0f5c2d7e-1234-4abc-8def-0123456789ac").unwrap();
            receipt.recognition_token = p::RecognitionToken::new("baisem2ekvthpcezvk5q").unwrap();
            receipt.predecessor_key = request.predecessor_key.clone();
            receipt.owner_key = request.predecessor_key.clone();
            receipt.attempt_id = request.attempt_id.clone();
            receipt.admission_ticket = request.admission_ticket.clone();
            receipt.material_fingerprint = request.material_fingerprint;
            receipt.ingress = request.ingress;
            receipt.aliases = vec![p::ReceiptAlias {
                attempt_id: request.attempt_id.clone(),
                ticket: request.admission_ticket,
            }];
            let p::EnvelopeSlot::Available { record } = &request.budget.envelope else {
                panic!("nested capture requires committed S envelope")
            };
            assert_eq!(
                record.envelope_id.as_str(),
                "env:http-control-boot:0000000000000003"
            );
            receipt.budget.envelope_id = Some(record.envelope_id.clone());
            receipt.budget.request_sha256 = Some(record.request_sha256.clone());
            receipt.budget.geometry_wire = request.budget.geometry;
            let manifest = receipt.manifest.as_mut().unwrap();
            for message in &mut manifest.messages {
                message.native_position = None;
                for block in &mut message.blocks {
                    block.provenance = p::ManifestProvenance::InheritedFrom {
                        receipt_id: origin.receipt_id.clone(),
                        origin_identity: block.predecessor_identity.clone(),
                    };
                }
            }
            for (position, (len, source, served)) in [
                (
                    211,
                    "d5a08c54f13990eb4a2d990b3b9d1d447eed91473c82f63f04caa985f7e3385a",
                    "eaaf33a51e0ed5c2f369934abbd2df458cbc58adca9bec4b8c0ed24a3a750fe5",
                ),
                (
                    19,
                    "59b88349d824cde907206f98ffeb6e6e81dda421c462037396acd44cffb4c88d",
                    "192faf7150b8b69785ac5e99d38dd5adf035782afc85b0b31caf5c87c313833b",
                ),
            ]
            .into_iter()
            .enumerate()
            {
                let ordinal = position as u64 + 2;
                let mut message = manifest.messages[0].clone();
                message.ordinal = ordinal;
                message.native_mid = p::Mid::new(format!("ccm-{ordinal}")).unwrap();
                message.native_position = Some(position as u64);
                let block = &mut message.blocks[0];
                block.predecessor_identity = p::BlockIdentity {
                    mid: message.native_mid.clone(),
                    index: 0,
                    ordinal,
                };
                block.provenance = p::ManifestProvenance::Native {
                    attempt_id: request.attempt_id.clone(),
                    predecessor_key: request.predecessor_key.clone(),
                    message_position: position as u64,
                };
                block.source = p::ManifestBlockSource {
                    len,
                    sha256: p::Digest::new(source).unwrap(),
                };
                block.served = p::ManifestBlockSource {
                    len,
                    sha256: p::Digest::new(served).unwrap(),
                };
                manifest.messages.push(message);
            }
            let frontiers = receipt.frontiers.as_mut().unwrap();
            frontiers.source_frontier = Some(3);
            frontiers.lineage_anchor = 4;
            frontiers.rebase_base = 3;
            frontiers.native_continuation_identity = p::BlockIdentity {
                mid: p::Mid::new("ccm-4").unwrap(),
                index: 0,
                ordinal: 4,
            };
            receipt.refs.as_mut().unwrap().archive_id = p::ArchiveId::new("99".repeat(32)).unwrap();
            receipt.refs.as_mut().unwrap().manifest_digest = p::Digest::new(M2).unwrap();
            *self.receipt.lock().unwrap() = Some(receipt.clone());
            self.calls
                .lock()
                .unwrap()
                .push(format!("prepare:{}", request.attempt_id));
            p::PrepareResult {
                attempt_outcome: p::AttemptOutcome::Sealed {
                    receipt: Box::new(receipt.clone()),
                },
                p_fence: p::PFence::Sealed {
                    receipt_id: receipt.receipt_id,
                },
                fence_generation: 5,
            }
        }

        fn database(&self) -> Arc<thalamus_core::MidStore> {
            self.db
                .lock()
                .unwrap()
                .upgrade()
                .expect("gateway store must be open during a request")
        }
    }
    #[async_trait::async_trait]
    impl p::D5LineageClient for Peer {
        async fn scope_open(
            &self,
            request: p::ScopeRequest,
        ) -> Result<p::ScopeResult, p::D5ClientError> {
            if request.predecessor_key.as_str() != P {
                if request.agent.as_str() == "abcdef0123456789" {
                    assert_eq!(
                        request.predecessor_key.as_str(),
                        format!("{P}␟abcdef0123456789␟0")
                    );
                } else {
                    assert_eq!(
                        self.edge
                            .lock()
                            .unwrap()
                            .as_ref()
                            .expect("MC must not open an unredeemed candidate scope")
                            .successor_key,
                        request.predecessor_key
                    );
                }
                self.calls
                    .lock()
                    .unwrap()
                    .push(format!("open:{}", request.predecessor_key));
                return Ok(p::ScopeResult::Opened {
                    incarnation: 1,
                    lineage_id: p::LineageId::new("fixture-lineage").unwrap(),
                    resolve_generation: if self
                        .receipt
                        .lock()
                        .unwrap()
                        .as_ref()
                        .is_some_and(|receipt| receipt.predecessor_key == request.predecessor_key)
                    {
                        2
                    } else {
                        1
                    },
                    created: false,
                });
            }
            assert_eq!(request.agent.as_str(), "parent");
            self.calls.lock().unwrap().push("open".to_owned());
            if self.stalled_stage.load(Ordering::SeqCst) == 4 {
                self.calls.lock().unwrap().push("slow-open".to_owned());
                tokio::time::sleep(std::time::Duration::from_secs(70)).await;
            }
            Ok(p::ScopeResult::Opened {
                incarnation: 1,
                lineage_id: p::LineageId::new("fixture-lineage").unwrap(),
                resolve_generation: if self.receipt.lock().unwrap().is_some() {
                    2
                } else {
                    1
                },
                created: false,
            })
        }
        async fn resolve(
            &self,
            request: p::ResolveRequest,
        ) -> Result<p::ResolveResult, p::D5ClientError> {
            if request.predecessor_key.as_str() != P
                && !self
                    .receipt
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|receipt| receipt.predecessor_key == request.predecessor_key)
            {
                assert!(request.attempt_id.is_none());
                assert!(request.admission_ticket.is_none());
                return Ok(p::ResolveResult::Resolved {
                    attempt_outcome: None,
                    p_fence: p::PFence::None,
                    fence_generation: 4,
                    resolve_generation: 1,
                });
            }
            if request.attempt_id.is_some() && self.stalled_stage.load(Ordering::SeqCst) == 1 {
                assert_eq!(
                    request.admission_ticket.as_ref(),
                    Some(
                        &self
                            .receipt
                            .lock()
                            .unwrap()
                            .as_ref()
                            .unwrap()
                            .admission_ticket
                    )
                );
                self.calls
                    .lock()
                    .unwrap()
                    .push("stalled-original-resolve".to_owned());
                return std::future::pending().await;
            }
            let edge = self
                .edge
                .lock()
                .unwrap()
                .clone()
                .filter(|edge| edge.predecessor_key == request.predecessor_key);
            let receipt = self.receipt.lock().unwrap().clone();
            let released = self.released.load(Ordering::SeqCst);
            let attempt_outcome = if let Some(attempt) = &request.attempt_id {
                self.calls
                    .lock()
                    .unwrap()
                    .push(format!("resolve:{attempt}"));
                let receipt = receipt
                    .as_ref()
                    .expect("only the deliberately lost SEALED response needs bound recovery");
                assert_eq!(attempt, &receipt.attempt_id);
                assert_eq!(
                    request.admission_ticket.as_ref(),
                    Some(&receipt.admission_ticket)
                );
                Some(p::AttemptOutcome::Sealed {
                    receipt: Box::new(receipt.clone()),
                })
            } else {
                self.calls.lock().unwrap().push("fence".to_owned());
                None
            };
            Ok(p::ResolveResult::Resolved {
                attempt_outcome,
                p_fence: if let Some(edge) = &edge {
                    p::PFence::Redeemed {
                        successor_key: edge.successor_key.clone(),
                    }
                } else if released {
                    p::PFence::None
                } else {
                    receipt
                        .as_ref()
                        .map_or(p::PFence::None, |receipt| p::PFence::Sealed {
                            receipt_id: receipt.receipt_id.clone(),
                        })
                },
                fence_generation: if released || edge.is_some() {
                    6
                } else if receipt.is_some() {
                    5
                } else {
                    4
                },
                resolve_generation: if receipt.is_some() { 2 } else { 1 },
            })
        }
        async fn ticket(
            &self,
            request: p::TicketRequest,
        ) -> Result<p::TicketResult, p::D5ClientError> {
            let records = store::load_owner_recovery_attempts(
                &self.database(),
                &request.predecessor_key,
                &request.agent,
            )
            .unwrap();
            let pending = records
                .iter()
                .filter(|record| record.alias_open && record.admission_ticket.is_none())
                .collect::<Vec<_>>();
            assert_eq!(pending.len(), 1, "actual admission must precede sampling");
            self.calls
                .lock()
                .unwrap()
                .push(format!("ticket:{}", pending[0].key.attempt_id));
            match self.stalled_stage.load(Ordering::SeqCst) {
                2 => {
                    self.calls.lock().unwrap().push("stalled-ticket".to_owned());
                    return std::future::pending().await;
                }
                4 => {
                    self.calls.lock().unwrap().push("slow-ticket".to_owned());
                    tokio::time::sleep(std::time::Duration::from_secs(70)).await;
                }
                _ => {}
            }
            Ok(p::TicketResult::Issued {
                ticket: p::AdmissionTicket {
                    predecessor_key: request.predecessor_key.clone(),
                    agent: request.agent,
                    incarnation: request.incarnation,
                    resolve_generation: if self
                        .receipt
                        .lock()
                        .unwrap()
                        .as_ref()
                        .is_some_and(|receipt| receipt.predecessor_key == request.predecessor_key)
                    {
                        2
                    } else {
                        1
                    },
                },
            })
        }
        async fn prepare(
            &self,
            request: p::PrepareRequest,
        ) -> Result<p::PrepareResult, p::D5ClientError> {
            if request.predecessor_key.as_str() != P && self.nested.lock().unwrap().is_some() {
                return Ok(self.prepare_nested(request));
            }
            if let p::PrepareSource::Ref { upload } = &request.source_segment {
                assert_eq!(
                    upload,
                    &self
                        .source_upload
                        .lock()
                        .unwrap()
                        .as_ref()
                        .expect("unexpected source upload")
                        .reference()
                );
                self.calls
                    .lock()
                    .unwrap()
                    .push("prepared-source-ref".to_owned());
                return Ok(p::PrepareResult {
                    attempt_outcome: p::AttemptOutcome::Refused {
                        refusal: p::Refusal {
                            reason: p::RefusalReason::BudgetUnknown,
                            receipt_id: None,
                            details: p::RefusalDetails::None,
                        },
                        negative: p::NegativeProof::TombstoneRow {
                            attempt_id: request.attempt_id,
                            incarnation: request.incarnation,
                        },
                    },
                    p_fence: p::PFence::None,
                    fence_generation: 4,
                });
            }
            if request.material_fingerprint.digest.as_str() != F {
                self.calls
                    .lock()
                    .unwrap()
                    .push(format!("prepare-refused:{}", request.attempt_id));
                let winner = self
                    .receipt
                    .lock()
                    .unwrap()
                    .as_ref()
                    .unwrap()
                    .receipt_id
                    .clone();
                return Ok(p::PrepareResult {
                    attempt_outcome: p::AttemptOutcome::Refused {
                        refusal: p::Refusal {
                            reason: p::RefusalReason::PAlreadySealed,
                            receipt_id: Some(winner.clone()),
                            details: p::RefusalDetails::Winner {
                                receipt_id: winner.clone(),
                            },
                        },
                        negative: p::NegativeProof::TombstoneRow {
                            attempt_id: request.attempt_id,
                            incarnation: request.incarnation,
                        },
                    },
                    p_fence: p::PFence::Sealed { receipt_id: winner },
                    fence_generation: 5,
                });
            }
            assert_eq!(request.material_fingerprint.digest.as_str(), F);
            let p::PrepareSource::Inline { segment } = &request.source_segment else {
                panic!("tiny independent fixture must be inline")
            };
            assert_eq!(segment.messages.len(), 2);
            assert_eq!(segment.messages[0].blocks[0].bytes, br#"{"text":"kept"}"#);
            assert_eq!(segment.messages[1].blocks[0].bytes, br#"{"text":"reply"}"#);
            assert_eq!(
                (
                    segment.messages[0].mid.as_str(),
                    segment.messages[0].ordinal
                ),
                ("ccm-0", 0)
            );
            assert_eq!(
                (
                    segment.messages[1].mid.as_str(),
                    segment.messages[1].ordinal
                ),
                ("ccm-1", 1)
            );
            let key = p::AttemptKey {
                predecessor_key: request.predecessor_key.clone(),
                agent: request.agent.clone(),
                material_fingerprint: request.material_fingerprint.clone(),
                attempt_id: request.attempt_id.clone(),
                incarnation: request.incarnation,
            };
            assert_eq!(
                store::load_attempt_by_key(&self.database(), &key)
                    .unwrap()
                    .unwrap()
                    .admission_ticket
                    .as_ref(),
                Some(&request.admission_ticket)
            );
            self.calls
                .lock()
                .unwrap()
                .push(format!("prepare:{}", request.attempt_id));
            let p::EnvelopeSlot::Available { record: envelope } = &request.budget.envelope else {
                panic!("normal evidence must be durable")
            };
            assert_eq!(
                envelope.envelope_id.as_str(),
                "env:http-control-boot:0000000000000001"
            );
            assert_eq!(envelope.model.as_str(), "anthropic/claude-sonnet-4");
            let delayed = self.delay_prepare.swap(false, Ordering::SeqCst);
            let receipt = {
                let mut slot = self.receipt.lock().unwrap();
                let mut receipt = if let Some(receipt) = slot.as_ref() {
                    receipt.clone()
                } else {
                    assert_eq!(
                        request.attempt_id.as_str(),
                        "attempt:http-control-boot:0000000000000002"
                    );
                    let mut receipt = self.template.clone();
                    receipt.predecessor_key = request.predecessor_key.clone();
                    receipt.owner_key = request.predecessor_key.clone();
                    receipt.attempt_id = request.attempt_id.clone();
                    receipt.agent = request.agent.clone();
                    receipt.incarnation = request.incarnation;
                    receipt.material_fingerprint = request.material_fingerprint.clone();
                    receipt.admission_ticket = request.admission_ticket.clone();
                    receipt.ingress = request.ingress.clone();
                    receipt.aliases.clear();
                    let frontiers = receipt.frontiers.as_mut().unwrap();
                    frontiers.source_frontier = Some(1);
                    frontiers.lineage_anchor = 2;
                    frontiers.rebase_base = 1;
                    frontiers.native_continuation_identity = p::BlockIdentity {
                        mid: p::Mid::new("ccm-2").unwrap(),
                        index: 0,
                        ordinal: 2,
                    };
                    receipt.budget.geometry_wire = request.budget.geometry.clone();
                    receipt.budget.reserve_accounting = p::ReserveAccounting::NoneDeclared;
                    receipt.budget.fit_soft = p::Known::Known { value: 147000 };
                    receipt.budget.hard_required = p::Known::Known { value: 20569 };
                    receipt.budget.estimates.carry = p::Known::Known { value: 4 };
                    receipt.budget.estimates.total_input_x = p::Known::Known { value: 569 };
                    receipt.budget.envelope_id = Some(envelope.envelope_id.clone());
                    receipt.budget.request_sha256 = Some(envelope.request_sha256.clone());
                    let manifest = receipt.manifest.as_mut().unwrap();
                    let mut first = manifest.messages[0].clone();
                    first.blocks[0].provenance = p::ManifestProvenance::Native {
                        attempt_id: request.attempt_id.clone(),
                        predecessor_key: request.predecessor_key.clone(),
                        message_position: 0,
                    };
                    let mut second = first.clone();
                    second.native_mid = p::Mid::new("ccm-1").unwrap();
                    second.ordinal = 1;
                    second.native_position = Some(1);
                    second.role = p::Role::Assistant;
                    second.blocks[0].predecessor_identity = p::BlockIdentity {
                        mid: p::Mid::new("ccm-1").unwrap(),
                        index: 0,
                        ordinal: 1,
                    };
                    second.blocks[0].provenance = p::ManifestProvenance::Native {
                        attempt_id: request.attempt_id.clone(),
                        predecessor_key: request.predecessor_key.clone(),
                        message_position: 1,
                    };
                    second.blocks[0].source = p::ManifestBlockSource {
                        len: 16,
                        sha256: p::Digest::new(
                            "262bdd589dca7c5d47946ed0499d58459af51e99475ab73c900c95a447751147",
                        )
                        .unwrap(),
                    };
                    second.blocks[0].served = p::ManifestBlockSource {
                        len: 16,
                        sha256: p::Digest::new(
                            "93f5d77b513d7a74b5f58af3e90321ce1d46490f11c11e997519d1bbcee6bbca",
                        )
                        .unwrap(),
                    };
                    manifest.messages = vec![first, second];
                    receipt.refs.as_mut().unwrap().manifest_digest =
                        p::Digest::new(MANIFEST).unwrap();
                    receipt
                };
                receipt.aliases.push(p::ReceiptAlias {
                    attempt_id: request.attempt_id,
                    ticket: request.admission_ticket,
                });
                if !delayed {
                    *slot = Some(receipt.clone());
                }
                receipt
            };
            if delayed {
                *self.prepare_started.lock().unwrap() = Some(std::time::Instant::now());
                let target = Arc::clone(&self.receipt);
                let completed = Arc::clone(&self.late_seal);
                tokio::spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_secs(121)).await;
                    *target.lock().unwrap() = Some(receipt);
                    completed.notify_one();
                });
                return std::future::pending().await;
            }
            let pause = self.pause_after_seal.lock().unwrap().take();
            if let Some((sealed, resume)) = pause {
                sealed.send(()).unwrap();
                let _ = resume.await;
            }
            if self.lose_prepare.swap(false, Ordering::SeqCst) {
                return Err(p::D5ClientError::Timeout);
            }
            Ok(p::PrepareResult {
                attempt_outcome: p::AttemptOutcome::Sealed {
                    receipt: Box::new(receipt.clone()),
                },
                p_fence: p::PFence::Sealed {
                    receipt_id: receipt.receipt_id,
                },
                fence_generation: 5,
            })
        }
        async fn redeem(
            &self,
            request: p::RedeemRequest,
        ) -> Result<p::RedeemResult, p::D5ClientError> {
            self.redeems.lock().unwrap().push(request.clone());
            let nested = self.nested.lock().unwrap().is_some();
            assert!(
                request.predecessor_key.as_str() == P
                    || (nested && request.predecessor_key.as_str() == format!("{P}␟1"))
            );
            assert_eq!(request.agent.as_str(), "parent");
            let receipt = self.receipt.lock().unwrap().clone().unwrap();
            if request.candidate.is_some() {
                let key = p::AttemptKey {
                    predecessor_key: receipt.predecessor_key.clone(),
                    agent: receipt.agent.clone(),
                    incarnation: receipt.incarnation,
                    attempt_id: receipt.attempt_id.clone(),
                    material_fingerprint: receipt.material_fingerprint.clone(),
                };
                let saved =
                    thalamus_core::d5_local_transfer::load_redeem_request(&self.database(), &key)
                        .unwrap()
                        .expect("actual request must be durable before the RPC");
                assert_eq!(saved, (key, request.clone()));
            }
            assert!(request.observation.may_have_replied);
            if let Some(existing) = self
                .edge
                .lock()
                .unwrap()
                .clone()
                .filter(|edge| edge.predecessor_key == request.predecessor_key)
            {
                let expected = p::SuccessorCandidate {
                    successor_key: existing.successor_key.clone(),
                    native_continuation_identity: existing.native_continuation_identity.clone(),
                    continuation_identity: existing.continuation_identity.clone(),
                };
                if request.candidate.as_ref() != Some(&expected) {
                    return Ok(p::RedeemResult::Refused {
                        refusal: p::Refusal {
                            reason: p::RefusalReason::AlreadyRedeemed,
                            receipt_id: Some(receipt.receipt_id),
                            details: p::RefusalDetails::None,
                        },
                    });
                }
            }
            let Some(candidate) = request.candidate else {
                let cause = if request.observation.scan_source == p::ScanSource::NoCandidateBlock {
                    assert!(request.observation.scanned_identity.is_none());
                    assert!(request.observation.scanned_bytes_sha256.is_none());
                    assert!(request.observation.scanned_kind.is_none());
                    assert!(request.observation.observed_markers.is_empty());
                    p::UnrecognizedCause::NoCandidateBlock
                } else {
                    assert!(request.observation.scanned_identity.is_some());
                    p::UnrecognizedCause::NoMarker
                };
                return Ok(p::RedeemResult::Unrecognized {
                    receipt_id: receipt.receipt_id,
                    cause,
                });
            };
            assert_eq!(request.observation.scanned_role, Some(p::Role::User));
            assert_eq!(request.observation.native_user_index, Some(0));
            assert_eq!(
                request.observation.scan_source,
                if nested {
                    p::ScanSource::DirectScalar
                } else {
                    p::ScanSource::TextBlock
                }
            );
            assert_eq!(request.observation.scanned_kind, Some(p::BlockKind::Text));
            assert_eq!(
                request.observation.scanned_identity.as_ref().unwrap().index,
                if nested { 0 } else { 1 }
            );
            assert_eq!(
                candidate.native_continuation_identity,
                receipt
                    .frontiers
                    .as_ref()
                    .unwrap()
                    .native_continuation_identity
            );
            assert_eq!(
                request.observation.scanned_identity.as_ref().unwrap().mid,
                candidate.native_continuation_identity.mid
            );
            let expected_text = self.expected_marker_text.lock().unwrap().clone().unwrap();
            assert_eq!(
                request
                    .observation
                    .scanned_bytes_sha256
                    .as_ref()
                    .unwrap()
                    .as_str(),
                format!("{:x}", Sha256::digest(expected_text.as_bytes()))
            );
            let edge = p::LineageEdge {
                edge_id: p::EdgeId::new(if request.predecessor_key.as_str() == P {
                    "native-fixture-edge"
                } else {
                    "native-fixture-edge-2"
                })
                .unwrap(),
                predecessor_key: request.predecessor_key,
                successor_key: candidate.successor_key,
                agent: request.agent,
                material_fingerprint: receipt.material_fingerprint,
                lineage_id: receipt.lineage_id,
                continuation_identity: candidate.continuation_identity,
                native_continuation_identity: candidate.native_continuation_identity,
            };
            let existing = self
                .edge
                .lock()
                .unwrap()
                .replace(edge.clone())
                .is_some_and(|old| old.predecessor_key == edge.predecessor_key);
            if self.lose_redeem.swap(false, Ordering::SeqCst) {
                return Err(p::D5ClientError::Timeout);
            }
            Ok(p::RedeemResult::Redeemed {
                lineage_adopted_from: None,
                receipt_id: receipt.receipt_id,
                edge: Box::new(edge),
                existing,
                fence_generation: 6,
            })
        }
        async fn release(
            &self,
            request: p::ReleaseRequest,
        ) -> Result<p::ReleaseResult, p::D5ClientError> {
            let records = store::load_owner_recovery_attempts(
                &self.database(),
                &p::SessionKey::new(P).unwrap(),
                &p::AgentId::new("parent").unwrap(),
            )
            .unwrap();
            assert!(records
                .iter()
                .all(|record| !record.may_have_replied && !record.alias_open));
            let authorization = records[0]
                .release_authorization
                .as_ref()
                .expect("revocation must precede release");
            assert_eq!(authorization.proof, request.never_send_proof);
            assert_eq!(authorization.release_attempt_id, request.release_attempt_id);
            let mut ids = self.release_ids.lock().unwrap();
            if let Some(first) = ids.first() {
                assert_eq!(first, &request.release_attempt_id);
            }
            ids.push(request.release_attempt_id);
            drop(ids);
            let already_released = self.released.swap(true, Ordering::SeqCst);
            if self.lose_release.swap(false, Ordering::SeqCst) {
                return Err(p::D5ClientError::Timeout);
            }
            Ok(p::ReleaseResult::Released {
                receipt_id: request.receipt_id,
                already_released,
                fence_generation: 6,
            })
        }
        async fn cancel(
            &self,
            request: p::CancelRequest,
        ) -> Result<p::CancelResult, p::D5ClientError> {
            let records = store::load_owner_recovery_attempts(
                &self.database(),
                &p::SessionKey::new(P).unwrap(),
                &p::AgentId::new("parent").unwrap(),
            )
            .unwrap();
            assert!(records
                .iter()
                .all(|record| record.send_state == store::SendState::NeverSend
                    && !record.may_have_replied));
            assert_eq!(
                request.assertion,
                p::CancelAssertion::CancelledBeforeDelivery
            );
            Ok(p::CancelResult::Recorded {
                receipt_id: request.receipt_id,
                receipt_state: p::ReceiptState::Sealed,
            })
        }
        async fn begin(
            &self,
            request: p::BeginRequest,
        ) -> Result<p::BeginResult, p::D5ClientError> {
            let controls = self.source_upload.lock().unwrap();
            let control = controls.as_ref().expect("tiny source stays inline");
            assert_eq!(request.kind, p::UploadKind::SourceSegment);
            assert_eq!(request.total_bytes, control.expected.len() as u64);
            assert_eq!(
                request.total_chunks,
                control.expected.len().div_ceil(1_048_576) as u64
            );
            assert_eq!(request.digest, control.reference().digest);
            assert_eq!(
                store::load_attempt_by_key(&self.database(), &request.attempt)
                    .unwrap()
                    .unwrap()
                    .admission_ticket
                    .as_ref(),
                Some(&request.ticket)
            );
            self.calls.lock().unwrap().push("source-begin".to_owned());
            Ok(p::BeginResult::Begun {
                upload_id: control.reference().upload_id,
            })
        }
        async fn put(&self, request: p::PutRequest) -> Result<p::PutResult, p::D5ClientError> {
            if self.stalled_stage.load(Ordering::SeqCst) == 3 {
                self.calls
                    .lock()
                    .unwrap()
                    .push("stalled-source-put".to_owned());
                return std::future::pending().await;
            }
            let mut controls = self.source_upload.lock().unwrap();
            let control = controls.as_mut().expect("tiny source stays inline");
            assert_eq!(request.upload_id, control.reference().upload_id);
            assert_eq!(request.seq as usize, control.chunks.len());
            let expected = control
                .expected
                .chunks(1_048_576)
                .nth(control.chunks.len())
                .unwrap();
            assert_eq!(request.bytes, expected);
            let chunk_digest = p::Digest::new(format!("{:x}", Sha256::digest(expected))).unwrap();
            control.chunks.push(request.bytes);
            self.calls.lock().unwrap().push("source-put".to_owned());
            Ok(p::PutResult::Stored {
                seq: request.seq,
                chunk_digest,
            })
        }
        async fn finish(
            &self,
            request: p::FinishRequest,
        ) -> Result<p::FinishResult, p::D5ClientError> {
            let controls = self.source_upload.lock().unwrap();
            let control = controls.as_ref().expect("tiny source stays inline");
            assert_eq!(request.upload_id, control.reference().upload_id);
            assert_eq!(request.digest, control.reference().digest);
            assert_eq!(control.chunks.concat(), control.expected);
            self.calls.lock().unwrap().push("source-finish".to_owned());
            Ok(p::FinishResult::Finished {
                upload: control.reference(),
            })
        }
        async fn capacity_begin(
            &self,
            _: p::CapacityBeginRequest,
        ) -> Result<p::BeginResult, p::D5ClientError> {
            panic!("pre-seal summary is not a successor body")
        }
        async fn capacity_put(&self, _: p::PutRequest) -> Result<p::PutResult, p::D5ClientError> {
            panic!("pre-seal summary is not a successor body")
        }
        async fn capacity_finish(
            &self,
            _: p::FinishRequest,
        ) -> Result<p::FinishResult, p::D5ClientError> {
            panic!("pre-seal summary is not a successor body")
        }
        async fn capacity_check(
            &self,
            request: p::CapacityCheckRequest,
        ) -> Result<p::CapacityResult, p::D5ClientError> {
            let p::CapacityBody::Inline { bytes } = request.body else {
                panic!("small successor is inline")
            };
            if let Some(expected) = self.expected_successor_body.lock().unwrap().as_ref() {
                assert_eq!(&bytes, expected);
            } else {
                assert!(
                    bytes == *self.expected_ordinary_body.lock().unwrap(),
                    "ordinary capacity subject differs from the independently prepared fixture"
                );
            }
            Ok(p::CapacityResult::Checked {
                estimate: p::CapacityEstimateV1 {
                    schema_version: 1,
                    body_sha256: p::Digest::new(format!("{:x}", Sha256::digest(&bytes))).unwrap(),
                    body_bytes: bytes.len() as u64,
                    model: request.model.clone(),
                    reserve_accounting: request.geometry.reserve_accounting.clone(),
                    geometry_wire: request.geometry,
                    estimator: p::CapacityEstimatorIdentity {
                        identity: "mc-tokenizer".to_owned(),
                        version: "scripted-r16-fixture".to_owned(),
                    },
                    x: 569,
                    reserve: p::Known::Known {
                        value: p::ReserveRecord {
                            model: request.model,
                            tokens: 20000,
                            source: p::ReserveSource::Config,
                            units: p::TokenUnits::Tokens,
                        },
                    },
                    soft_bounded: 167000,
                    fit: p::CapacityFit::Fits,
                },
            })
        }
    }

    fn normal() -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({"model":"claude-sonnet-4","system":"Primary working directory: /tmp/project","tools":[],"messages":[{"role":"user","content":"kept"},{"role":"assistant","content":"reply"}]})).unwrap()
    }
    fn summary() -> Vec<u8> {
        let mut body: serde_json::Value = serde_json::from_slice(&normal()).unwrap();
        body["messages"].as_array_mut().unwrap().push(serde_json::json!({"role":"user","content":"CRITICAL: Respond with TEXT ONLY. Do NOT call any tools. summarize REMINDER: Do NOT call any tools."}));
        body["tools"] = serde_json::json!([]);
        body["max_tokens"] = serde_json::json!(1);
        serde_json::to_vec(&body).unwrap()
    }

    async fn setup_native(
        lose_redeem: bool,
    ) -> (
        tempfile::TempDir,
        Arc<thalamus_core::MidStore>,
        Arc<Peer>,
        Harness,
    ) {
        let (_template_dir, template_db, template_key, _) = super::carry_http::seed();
        let template = store::load_attempt_by_key(&template_db, &template_key)
            .unwrap()
            .unwrap()
            .sealed_receipt
            .unwrap();
        let (directory, db) = super::carry_http::database();
        let peer = Arc::new(Peer {
            db: Mutex::new(Arc::downgrade(&db)),
            template,
            receipt: Arc::new(Mutex::new(None)),
            delay_prepare: std::sync::atomic::AtomicBool::new(false),
            stalled_stage: std::sync::atomic::AtomicU8::new(0),
            pause_after_seal: Mutex::new(None),
            prepare_started: Mutex::new(None),
            late_seal: Arc::new(tokio::sync::Notify::new()),
            calls: Mutex::new(Vec::new()),
            lose_prepare: std::sync::atomic::AtomicBool::new(false),
            released: std::sync::atomic::AtomicBool::new(false),
            lose_release: std::sync::atomic::AtomicBool::new(false),
            release_ids: Mutex::new(Vec::new()),
            edge: Mutex::new(None),
            redeems: Mutex::new(Vec::new()),
            lose_redeem: std::sync::atomic::AtomicBool::new(lose_redeem),
            expected_marker_text: Mutex::new(None),
            expected_successor_body: Mutex::new(None),
            expected_ordinary_body: Mutex::new(normal()),
            source_upload: Mutex::new(None),
            nested: Mutex::new(None),
        });
        let runtime = Arc::new(D5Runtime::new(D5Config {
            profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
            store: Arc::clone(&db),
            client: Some(peer.clone()),
            durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
        }));
        let pipeline = thalamus_core::TransformPipeline::new(Box::new(SourceProjection {
            peer: Arc::clone(&peer),
            db: Arc::clone(&db),
            versions: Default::default(),
        }))
        .with_d5(runtime);
        let harness = Harness::start_inner(true, false, Some(pipeline)).await;
        (directory, db, peer, harness)
    }

    async fn reopen_gateway(
        harness: Harness,
        db: Arc<thalamus_core::MidStore>,
        peer: &Arc<Peer>,
        directory: &tempfile::TempDir,
    ) -> (Arc<thalamus_core::MidStore>, Harness) {
        harness.shutdown().await;
        let weak = Arc::downgrade(&db);
        assert_eq!(
            Arc::strong_count(&db),
            1,
            "all request/runtime owners must end before disk reopen"
        );
        drop(Arc::try_unwrap(db).ok().expect("exclusive store owner"));
        assert!(
            weak.upgrade().is_none(),
            "the original MidStore must actually be destroyed"
        );
        let reopened = Arc::new(
            thalamus_core::MidStore::open(&cortexkit_store::StorageDescriptor {
                module_id: "thalamus".to_owned(),
                storage_namespace: "thalamus".to_owned(),
                isolation: cortexkit_store::Isolation::Module,
                backend: cortexkit_store::StorageBackend::Sqlite {
                    path: directory
                        .path()
                        .join("carry.db")
                        .to_string_lossy()
                        .into_owned(),
                },
            })
            .unwrap(),
        );
        *peer.db.lock().unwrap() = Arc::downgrade(&reopened);
        let runtime = Arc::new(D5Runtime::new(D5Config {
            profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
            store: Arc::clone(&reopened),
            client: Some(peer.clone()),
            durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
        }));
        let pipeline = TransformPipeline::new(Box::new(SourceProjection {
            peer: Arc::clone(peer),
            db: Arc::clone(&reopened),
            versions: Default::default(),
        }))
        .with_d5(runtime);
        let harness = Harness::start_reattached(true, false, Some(pipeline)).await;
        (reopened, harness)
    }

    fn reply_text(bytes: &[u8]) -> String {
        let mut text = String::new();
        let mut deltas = 0;
        for data in std::str::from_utf8(bytes)
            .unwrap()
            .lines()
            .filter_map(|line| line.strip_prefix("data: "))
        {
            let frame: serde_json::Value =
                serde_json::from_str(data).expect("summary SSE data must be valid JSON");
            if frame["type"] == "content_block_delta" && frame["delta"]["type"] == "text_delta" {
                text.push_str(frame["delta"]["text"].as_str().expect("text delta payload"));
                deltas += 1;
            }
        }
        assert!(deltas > 0, "summary response must contain text deltas");
        text
    }

    fn expected_successor(body: &serde_json::Value) -> Vec<u8> {
        let mut expected = body.clone();
        let mut messages = vec![
            serde_json::json!({"role":"user","content":"kept"}),
            serde_json::json!({"role":"assistant","content":"reply"}),
        ];
        messages.extend(expected["messages"].as_array().unwrap().iter().cloned());
        expected["messages"] = serde_json::Value::Array(messages);
        serde_json::to_vec(&expected).unwrap()
    }

    #[tokio::test]
    async fn d5_summary_before_first_successor_turn_waits_for_durable_redemption() {
        for lose in [false, true] {
            if isolate_scenario(if lose { "lost" } else { "direct" }) {
                continue;
            }
            let (_directory, db, peer, harness) = setup_native(lose).await;
            assert_eq!(harness.send(&normal(), &[]).await.0, StatusCode::CREATED);
            let response = harness.send(&summary(), &[]).await;
            assert_eq!(response.0, StatusCode::OK);
            let text = format!("Native wrapper containing {}", reply_text(&response.2));
            *peer.expected_marker_text.lock().unwrap() = Some(text.clone());
            let mut source = serde_json::json!({"model":"claude-sonnet-4","system":"Primary working directory: /tmp/project","tools":[],"messages":[{"role":"user","content":[{"type":"text","text":"native preface"},{"type":"text","text":text}]},{"role":"user","content":"continue"}]});
            source["messages"].as_array_mut().unwrap().push(
                serde_json::from_slice::<serde_json::Value>(&summary()).unwrap()["messages"][2]
                    .clone(),
            );
            let bytes = serde_json::to_vec(&source).unwrap();
            let first = harness.send(&bytes, &[]).await;
            assert_unavailable(first.0, &first.1, &first.2);
            let successor =
                p::SessionKey::new(db.current_conversation_key(P, None).unwrap()).unwrap();
            if lose {
                assert!(store::load_successor_carry_attempts(
                    &db,
                    &successor,
                    &p::AgentId::new("parent").unwrap()
                )
                .unwrap()
                .is_empty());
                assert!(
                    !peer
                        .calls
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|call| call.starts_with("open:")),
                    "no successor scope before durable E1"
                );
                let retry = harness.send(&bytes, &[]).await;
                assert_unavailable(retry.0, &retry.1, &retry.2);
            }
            let retained = store::load_successor_carry_attempts(
                &db,
                &successor,
                &p::AgentId::new("parent").unwrap(),
            )
            .unwrap();
            assert_eq!(retained.len(), 1);
            assert!(retained[0].redeemed_edge.is_some());
            assert!(retained[0].may_have_replied);
            assert!(store::load_accepted_carry(&db, &retained[0].key)
                .unwrap()
                .is_none());
            assert!(
                store::load_owner_recovery_attempts(
                    &db,
                    &successor,
                    &p::AgentId::new("parent").unwrap()
                )
                .unwrap()
                .is_empty(),
                "missing committed successor envelope cannot mint a fresh attempt"
            );
            let calls = peer.calls.lock().unwrap();
            assert_eq!(
                calls
                    .iter()
                    .filter(|call| call.starts_with("prepare:"))
                    .count(),
                1
            );
            assert_eq!(
                calls
                    .iter()
                    .filter(|call| call.starts_with("ticket:"))
                    .count(),
                1
            );
            let redeems = peer.redeems.lock().unwrap();
            assert_eq!(redeems.len(), if lose { 2 } else { 1 });
            if lose {
                assert_eq!(redeems[0], redeems[1]);
            }
            assert_eq!(
                harness.upstream_bodies.lock().unwrap().as_slice(),
                &[normal()]
            );
        }
    }

    #[tokio::test]
    async fn d5_nested_preservation_transfers_both_obligations_then_reopens_and_appends() {
        if isolate_scenario("default") {
            return;
        }
        let (directory, mut db, peer, mut harness) = setup_native(false).await;
        let r1_text = "<summary>\nConversation history compacted and preserved by Magic Context. Full context continues to be served automatically. mc-d5:0f5c2d7e-1234-4abc-8def-0123456789ab:aaisem2ekvthpcezvk5q\n</summary>";
        let source = vec![
            serde_json::json!({"role":"user","content":r1_text}),
            serde_json::json!({"role":"user","content":"continue"}),
        ];
        let mut archive = serde_json::from_slice::<serde_json::Value>(&normal()).unwrap()
            ["messages"]
            .as_array()
            .unwrap()
            .clone();
        archive.extend(source.clone());
        *peer.nested.lock().unwrap() = Some(NestedFixture {
            source: source.clone(),
            archive: archive.clone(),
            origin_receipt: None,
            origin_edge: None,
            fault: 0,
        });
        assert_eq!(harness.send(&normal(), &[]).await.0, StatusCode::CREATED);
        let first_summary = harness.send(&summary(), &[]).await;
        assert_eq!(first_summary.0, StatusCode::OK);
        assert_eq!(reply_text(&first_summary.2), r1_text);
        let first = store::load_owner_recovery_attempts(
            &db,
            &p::SessionKey::new(P).unwrap(),
            &p::AgentId::new("parent").unwrap(),
        )
        .unwrap()
        .remove(0);
        let mut s_body = serde_json::json!({"model":"claude-sonnet-4","system":"Primary working directory: /tmp/project","tools":[],"messages":source});
        *peer.expected_marker_text.lock().unwrap() = Some(r1_text.to_owned());
        *peer.expected_successor_body.lock().unwrap() = Some(expected_successor(&s_body));
        assert_eq!(
            harness
                .send(&serde_json::to_vec(&s_body).unwrap(), &[])
                .await
                .0,
            StatusCode::CREATED
        );
        let s = db.current_conversation_key(P, None).unwrap();
        assert_eq!(s, format!("{P}␟1"));
        assert!(matches!(
            thalamus_core::d5_local_transfer::load_custody_requirements(
                &db,
                &p::SessionKey::new(s.clone()).unwrap(),
                &p::AgentId::new("parent").unwrap()
            )
            .unwrap(),
            thalamus_core::d5_local_transfer::CustodyRequirements::CurrentProof { .. }
        ));
        let instruction =
            serde_json::from_slice::<serde_json::Value>(&summary()).unwrap()["messages"][2].clone();
        s_body["messages"].as_array_mut().unwrap().push(instruction);
        let second_summary = harness
            .send(&serde_json::to_vec(&s_body).unwrap(), &[])
            .await;
        assert_eq!(
            second_summary.0,
            StatusCode::OK,
            "nested summary refused: {:?}",
            std::fs::read_to_string(harness._directory.path().join("failure.json"))
        );
        let r2_text = "<summary>\nConversation history compacted and preserved by Magic Context. Full context continues to be served automatically. mc-d5:0f5c2d7e-1234-4abc-8def-0123456789ac:baisem2ekvthpcezvk5q\n</summary>";
        assert_eq!(reply_text(&second_summary.2), r2_text);
        let second = store::load_owner_recovery_attempts(
            &db,
            &p::SessionKey::new(s.clone()).unwrap(),
            &p::AgentId::new("parent").unwrap(),
        )
        .unwrap()
        .remove(0);
        assert!(second.redeemed_edge.is_none());
        assert!(
            !store::load_attempt_by_key(&db, &first.key)
                .unwrap()
                .unwrap()
                .outstanding_carry
                .unwrap()
                .discharged,
            "R2seal must not transfer or discharge R1"
        );
        let mut t_body = serde_json::json!({"model":"claude-sonnet-4","system":"Primary working directory: /tmp/project","tools":[],"messages":[{"role":"user","content":r2_text},{"role":"user","content":"nested continuation"}]});
        *peer.expected_marker_text.lock().unwrap() = Some(r2_text.to_owned());
        let expected = |body: &serde_json::Value| {
            let mut full = body.clone();
            full["messages"]
                .as_array_mut()
                .unwrap()
                .splice(0..0, archive.clone());
            serde_json::to_vec(&full).unwrap()
        };
        *peer.expected_successor_body.lock().unwrap() = Some(expected(&t_body));
        peer.nested.lock().unwrap().as_mut().unwrap().fault = 1;
        let omitted = harness
            .send(&serde_json::to_vec(&t_body).unwrap(), &[])
            .await;
        assert_eq!(omitted.0, StatusCode::SERVICE_UNAVAILABLE);
        assert!(std::str::from_utf8(&omitted.2)
            .unwrap()
            .contains("d5_carry_proof_mismatch"));
        assert_eq!(harness.upstream_bodies.lock().unwrap().len(), 2);
        assert!(
            store::load_attempt_by_key(&db, &second.key)
                .unwrap()
                .unwrap()
                .redeemed_edge
                .is_some(),
            "authenticated E2 survives a failed local completion"
        );
        assert!(store::load_accepted_carry(&db, &second.key)
            .unwrap()
            .is_none());
        assert!(
            !store::load_attempt_by_key(&db, &first.key)
                .unwrap()
                .unwrap()
                .outstanding_carry
                .unwrap()
                .discharged
        );
        peer.nested.lock().unwrap().as_mut().unwrap().fault = 0;
        let response = harness
            .send(&serde_json::to_vec(&t_body).unwrap(), &[])
            .await;
        assert_eq!(
            response.0,
            StatusCode::CREATED,
            "nested T refused: {:?}",
            std::fs::read_to_string(harness._directory.path().join("failure.json"))
        );
        let t = db.current_conversation_key(P, None).unwrap();
        assert_eq!(t, format!("{P}␟2"));
        assert_eq!(
            harness.upstream_bodies.lock().unwrap().last().unwrap(),
            &expected(&t_body)
        );
        let thalamus_core::d5_local_transfer::CustodyRequirements::CurrentProof { target, pending } =
            thalamus_core::d5_local_transfer::load_custody_requirements(
                &db,
                &p::SessionKey::new(t.clone()).unwrap(),
                &p::AgentId::new("parent").unwrap(),
            )
            .unwrap()
        else {
            panic!("R2 current proof remains mandatory after local completion")
        };
        assert_eq!(target, second.key);
        assert!(!pending);
        for key in [&first.key, &second.key] {
            let record = store::load_attempt_by_key(&db, key).unwrap().unwrap();
            assert!(
                !record.outstanding_carry.unwrap().discharged,
                "local completion must not fabricate MC discharge"
            );
            assert!(store::load_accepted_carry(&db, key).unwrap().is_some());
        }
        assert_eq!(
            peer.nested
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .origin_receipt
                .as_ref(),
            first.sealed_receipt.as_ref()
        );
        assert_eq!(peer.redeems.lock().unwrap().len(), 2);
        let accepted_before = store::load_accepted_carry(&db, &second.key).unwrap();
        let head_before = thalamus_core::d5_authorization::authorization_attribution(
            &db,
            &p::SessionKey::new(t.clone()).unwrap(),
            &p::AgentId::new("parent").unwrap(),
        )
        .unwrap();
        let sent_before = harness.upstream_bodies.lock().unwrap().len();
        for (fault, code) in [
            (1, "d5_carry_proof_mismatch"),
            (2, "d5_carry_proof_mismatch"),
            (3, "d5_carry_proof_missing"),
        ] {
            peer.nested.lock().unwrap().as_mut().unwrap().fault = fault;
            let refused = harness
                .send(&serde_json::to_vec(&t_body).unwrap(), &[])
                .await;
            assert_eq!(refused.0, StatusCode::SERVICE_UNAVAILABLE);
            assert!(std::str::from_utf8(&refused.2).unwrap().contains(code));
            assert_eq!(harness.upstream_bodies.lock().unwrap().len(), sent_before);
            assert_eq!(
                store::load_accepted_carry(&db, &second.key).unwrap(),
                accepted_before
            );
            assert_eq!(
                thalamus_core::d5_authorization::authorization_attribution(
                    &db,
                    &p::SessionKey::new(t.clone()).unwrap(),
                    &p::AgentId::new("parent").unwrap()
                )
                .unwrap(),
                head_before
            );
            assert!(
                !store::load_attempt_by_key(&db, &first.key)
                    .unwrap()
                    .unwrap()
                    .outstanding_carry
                    .unwrap()
                    .discharged
            );
        }
        peer.nested.lock().unwrap().as_mut().unwrap().fault = 0;
        (db, harness) = reopen_gateway(harness, db, &peer, &directory).await;
        t_body["messages"].as_array_mut().unwrap().extend([
            serde_json::json!({"role":"assistant","content":"nested response"}),
            serde_json::json!({"role":"user","content":"append after reopening"}),
        ]);
        *peer.expected_successor_body.lock().unwrap() = Some(expected(&t_body));
        assert_eq!(
            harness
                .send(&serde_json::to_vec(&t_body).unwrap(), &[])
                .await
                .0,
            StatusCode::CREATED
        );
        assert_eq!(
            harness.upstream_bodies.lock().unwrap().as_slice(),
            &[expected(&t_body)]
        );
        assert_eq!(peer.redeems.lock().unwrap().len(), 2);
        assert!(peer.release_ids.lock().unwrap().is_empty());
        assert_eq!(
            store::load_attempt_by_key(&db, &first.key)
                .unwrap()
                .unwrap()
                .sealed_receipt,
            first.sealed_receipt
        );
    }

    fn owner_floor(db: &thalamus_core::MidStore) -> (u64, Option<u64>, Option<u64>) {
        db.shared_store().with_conn_fenced(|conn| conn.query_row("SELECT owner_boot_epoch,last_epoch,last_sequence FROM d5_ordinary_heads WHERE predecessor_key=?1 AND agent='parent'",[P],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?)))).unwrap()
    }

    #[tokio::test]
    async fn d5_summary_survives_real_process_restart_and_preserves_tail_on_append() {
        let phase = std::env::var("D5_RESTART_PHASE").ok();
        if phase.is_none() {
            let directory = tempfile::tempdir().unwrap();
            let name = std::thread::current().name().unwrap().to_owned();
            let root = directory.path().to_str().unwrap();
            run_isolated_child(
                &name,
                "restart",
                &[("D5_RESTART_PHASE", "writer"), ("D5_RESTART_ROOT", root)],
            );
            run_isolated_child(
                &name,
                "restart",
                &[("D5_RESTART_PHASE", "stale"), ("D5_RESTART_ROOT", root)],
            );
            run_isolated_child(
                &name,
                "restart",
                &[("D5_RESTART_PHASE", "reader"), ("D5_RESTART_ROOT", root)],
            );
            let writer: serde_json::Value = serde_json::from_slice(
                &std::fs::read(directory.path().join("writer.json")).unwrap(),
            )
            .unwrap();
            let reader: serde_json::Value = serde_json::from_slice(
                &std::fs::read(directory.path().join("reader.json")).unwrap(),
            )
            .unwrap();
            assert_ne!(writer["pid"], reader["pid"]);
            assert_ne!(writer["boot"], reader["boot"]);
            assert_eq!(reader["receipt"], writer["receipt"]);
            assert_eq!(reader["ticket"], writer["ticket"]);
            assert_eq!(reader["source_allocation"], writer["source_allocation"]);
            assert_eq!(reader["provider_sends"], 2);
            assert_eq!(reader["redeems"], 1);
            assert!(
                reader["owner_floor"][0].as_u64().unwrap()
                    > writer["owner_floor"][0].as_u64().unwrap()
            );
            assert_eq!(reader["owner_floor"][1], writer["owner_floor"][1]);
            assert_eq!(reader["owner_floor"][2], writer["owner_floor"][2]);
            let stale: serde_json::Value = serde_json::from_slice(
                &std::fs::read(directory.path().join("stale.json")).unwrap(),
            )
            .unwrap();
            assert_eq!(stale["owner_floor"], writer["owner_floor"]);
            assert_ne!(stale["pid"], writer["pid"]);
            assert_eq!(stale["refused"], true);
            return;
        }
        record_case_entry("restart");
        let root = std::path::PathBuf::from(std::env::var_os("D5_RESTART_ROOT").unwrap());
        if phase.as_deref() == Some("writer") {
            let (directory, db, peer, harness) = setup_native(false).await;
            assert_eq!(harness.send(&normal(), &[]).await.0, StatusCode::CREATED);
            let summary = harness.send(&summary(), &[]).await;
            assert_eq!(summary.0, StatusCode::OK);
            let text = reply_text(&summary.2);
            assert_eq!(text.len(), 198);
            let record = store::load_owner_recovery_attempts(
                &db,
                &p::SessionKey::new(P).unwrap(),
                &p::AgentId::new("parent").unwrap(),
            )
            .unwrap()
            .remove(0);
            assert!(record.may_have_replied);
            std::fs::write(root.join("writer.json"), serde_json::to_vec(&serde_json::json!({"pid":std::process::id(),"boot":process_allocator().boot_id().as_ref(),"summary":text,"receipt":peer.receipt.lock().unwrap().as_ref().unwrap(),"ticket":record.admission_ticket,"source_allocation":record.allocation,"owner_floor":owner_floor(&db)})).unwrap()).unwrap();
            harness.shutdown().await;
            assert_eq!(Arc::strong_count(&db), 1);
            drop(Arc::try_unwrap(db).ok().unwrap());
            std::fs::copy(directory.path().join("carry.db"), root.join("carry.db")).unwrap();
            return;
        }
        assert!(matches!(phase.as_deref(), Some("reader" | "stale")));
        let saved: serde_json::Value =
            serde_json::from_slice(&std::fs::read(root.join("writer.json")).unwrap()).unwrap();
        let (_empty_directory, empty, peer, empty_harness) = setup_native(false).await;
        empty_harness.shutdown().await;
        assert_eq!(Arc::strong_count(&empty), 1);
        drop(Arc::try_unwrap(empty).ok().unwrap());
        let db = Arc::new(
            thalamus_core::MidStore::open(&cortexkit_store::StorageDescriptor {
                module_id: "thalamus".to_owned(),
                storage_namespace: "thalamus".to_owned(),
                isolation: cortexkit_store::Isolation::Module,
                backend: cortexkit_store::StorageBackend::Sqlite {
                    path: root.join("carry.db").to_string_lossy().into_owned(),
                },
            })
            .unwrap(),
        );
        *peer.db.lock().unwrap() = Arc::downgrade(&db);
        *peer.receipt.lock().unwrap() =
            Some(serde_json::from_value(saved["receipt"].clone()).unwrap());
        let marker = format!(
            "Native wrapper containing {}",
            saved["summary"].as_str().unwrap()
        );
        *peer.expected_marker_text.lock().unwrap() = Some(marker.clone());
        let runtime = request_runtime(&db, &peer).await;
        if phase.as_deref() == Some("stale") {
            let result = runtime
                .open_and_reconcile(p::ScopeRequest {
                    predecessor_key: p::SessionKey::new(P).unwrap(),
                    agent: p::AgentId::new("parent").unwrap(),
                })
                .await;
            assert!(
                matches!(
                    result,
                    Err(thalamus_core::d5_admission::RuntimeError::Store(
                        store::D5StoreError::NewerUnusable
                    ))
                ),
                "new process cannot reactivate writer's historical boot label"
            );
            std::fs::write(root.join("stale.json"),serde_json::to_vec(&serde_json::json!({"pid":std::process::id(),"refused":true,"owner_floor":owner_floor(&db)})).unwrap()).unwrap();
            return;
        }
        let pipeline = TransformPipeline::new(Box::new(SourceProjection {
            db: Arc::clone(&db),
            peer: Arc::clone(&peer),
            versions: Default::default(),
        }))
        .with_d5(runtime);
        let harness = Harness::start_inner(true, false, Some(pipeline)).await;
        let mut native = serde_json::json!({"model":"claude-sonnet-4","system":"Primary working directory: /tmp/project","tools":[],"messages":[{"role":"user","content":[{"type":"text","text":"native preface"},{"type":"text","text":marker}]},{"role":"user","content":"continue"}]});
        for append in [false, true] {
            if append {
                native["messages"].as_array_mut().unwrap().extend([
                    serde_json::json!({"role":"assistant","content":"done"}),
                    serde_json::json!({"role":"user","content":"next"}),
                ]);
            }
            let expected = expected_successor(&native);
            *peer.expected_successor_body.lock().unwrap() = Some(expected.clone());
            let response = harness
                .send(&serde_json::to_vec(&native).unwrap(), &[])
                .await;
            assert_eq!(response.0, StatusCode::CREATED);
            assert_eq!(
                harness.upstream_bodies.lock().unwrap().last().unwrap(),
                &expected
            );
            let body: serde_json::Value = serde_json::from_slice(&expected).unwrap();
            assert_eq!(body["messages"][0]["content"], "kept");
            assert_eq!(body["messages"][1]["content"], "reply");
        }
        let record = store::load_owner_recovery_attempts(
            &db,
            &p::SessionKey::new(P).unwrap(),
            &p::AgentId::new("parent").unwrap(),
        )
        .unwrap()
        .remove(0);
        assert!(record.may_have_replied);
        assert!(peer.release_ids.lock().unwrap().is_empty());
        std::fs::write(root.join("reader.json"), serde_json::to_vec(&serde_json::json!({"pid":std::process::id(),"boot":process_allocator().boot_id().as_ref(),"receipt":record.sealed_receipt,"ticket":record.admission_ticket,"source_allocation":record.allocation,"provider_sends":harness.upstream_bodies.lock().unwrap().len(),"redeems":peer.redeems.lock().unwrap().len(),"owner_floor":owner_floor(&db)})).unwrap()).unwrap();
    }

    #[tokio::test]
    async fn d5_native_redemption_replays_lost_reply_and_normal_appends_do_not_redeem_again() {
        for lose_reply in [false, true] {
            if isolate_scenario(if lose_reply { "lost" } else { "direct" }) {
                continue;
            }
            let (directory, mut db, peer, mut harness) = setup_native(lose_reply).await;
            assert_eq!(harness.send(&normal(), &[]).await.0, StatusCode::CREATED);
            let summary_reply = harness.send(&summary(), &[]).await;
            assert_eq!(summary_reply.0, StatusCode::OK);
            let marker_text = format!("Native wrapper containing {}", reply_text(&summary_reply.2));
            *peer.expected_marker_text.lock().unwrap() = Some(marker_text.clone());
            let mut native = serde_json::json!({"model":"claude-sonnet-4","system":"Primary working directory: /tmp/project","tools":[],"messages":[{"role":"user","content":[{"type":"text","text":"native preface"},{"type":"text","text":marker_text}]},{"role":"user","content":"continue"}]});
            *peer.expected_successor_body.lock().unwrap() = Some(expected_successor(&native));
            let mut response = harness
                .send(&serde_json::to_vec(&native).unwrap(), &[])
                .await;
            if lose_reply {
                assert_unavailable(response.0, &response.1, &response.2);
                let current = db.current_conversation_key(P, None).unwrap();
                assert!(db.load_native_transition(&current, None).unwrap().is_some());
                assert!(store::load_successor_carry_attempts(
                    &db,
                    &p::SessionKey::new(current).unwrap(),
                    &p::AgentId::new("parent").unwrap()
                )
                .unwrap()
                .is_empty());
                (db, harness) = reopen_gateway(harness, db, &peer, &directory).await;
                response = harness
                    .send(&serde_json::to_vec(&native).unwrap(), &[])
                    .await;
            }
            assert_eq!(response.0, StatusCode::CREATED);
            assert_eq!(
                harness.upstream_bodies.lock().unwrap().last().unwrap(),
                &expected_successor(&native)
            );
            let current = db.current_conversation_key(P, None).unwrap();
            let records = store::load_successor_carry_attempts(
                &db,
                &p::SessionKey::new(current.clone()).unwrap(),
                &p::AgentId::new("parent").unwrap(),
            )
            .unwrap();
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].outcome, store::LocalAttemptOutcome::Redeemed);
            let envelope = store::load_latest_envelope(
                &db,
                &store::EnvelopeScope {
                    predecessor_key: p::SessionKey::new(current.clone()).unwrap(),
                    agent: p::AgentId::new("parent").unwrap(),
                    lineage_id: p::LineageId::new("fixture-lineage").unwrap(),
                    incarnation: 1,
                },
            )
            .unwrap();
            let envelope = envelope.expect("successor normal envelope must be committed");
            assert_eq!(envelope.session_id.as_str(), P);
            assert_eq!(envelope.predecessor_key.as_str(), current);
            assert_eq!(
                store::load_accepted_carry(&db, &records[0].key)
                    .unwrap()
                    .unwrap()
                    .proof
                    .row_version,
                1
            );
            assert!(db.load_native_transition(&current, None).unwrap().is_some());
            let count = peer.redeems.lock().unwrap().len();
            assert_eq!(count, if lose_reply { 2 } else { 1 });
            native["messages"].as_array_mut().unwrap().extend([
                serde_json::json!({"role":"assistant","content":"done"}),
                serde_json::json!({"role":"user","content":"next"}),
            ]);
            *peer.expected_successor_body.lock().unwrap() = Some(expected_successor(&native));
            assert_eq!(
                harness
                    .send(&serde_json::to_vec(&native).unwrap(), &[])
                    .await
                    .0,
                StatusCode::CREATED
            );
            assert_eq!(peer.redeems.lock().unwrap().len(), count);
            assert_eq!(
                harness.upstream_bodies.lock().unwrap().len(),
                if lose_reply { 2 } else { 3 }
            );
        }
    }

    #[tokio::test]
    async fn d5_native_negative_observations_survive_retry_without_opening_successor_scope() {
        for shape in ["no-marker", "no-block", "no-user"] {
            if isolate_scenario(shape) {
                continue;
            }
            let (_directory, db, peer, harness) = setup_native(false).await;
            assert_eq!(harness.send(&normal(), &[]).await.0, StatusCode::CREATED);
            assert_eq!(harness.send(&summary(), &[]).await.0, StatusCode::OK);
            let messages = match shape {
                "no-marker" => {
                    serde_json::json!([{"role":"user","content":"no marker"},{"role":"user","content":"continue"}])
                }
                "no-block" => {
                    serde_json::json!([{"role":"user","content":[{"type":"tool_result","tool_use_id":"orphan","content":"not a scanned text block"}]},{"role":"user","content":"continue"}])
                }
                _ => {
                    serde_json::json!([{"role":"assistant","content":"no user"},{"role":"assistant","content":"still no user"}])
                }
            };
            let body = serde_json::to_vec(&serde_json::json!({"model":"claude-sonnet-4","system":"Primary working directory: /tmp/project","tools":[],"messages":messages})).unwrap();
            for _ in 0..2 {
                let response = harness.send(&body, &[]).await;
                assert_unavailable(response.0, &response.1, &response.2);
            }
            assert_eq!(harness.upstream_bodies.lock().unwrap().len(), 1);
            assert!(peer.edge.lock().unwrap().is_none());
            let requests = peer.redeems.lock().unwrap();
            assert_eq!(requests.len(), 2);
            for request in requests.iter() {
                assert!(request.candidate.is_none());
                assert!(request.observation.may_have_replied);
                assert_eq!(
                    request.observation.native_user_index,
                    if shape == "no-user" { None } else { Some(0) }
                );
                assert_eq!(
                    request.observation.scanned_role,
                    if shape == "no-user" {
                        None
                    } else {
                        Some(p::Role::User)
                    }
                );
                if shape != "no-marker" {
                    assert_eq!(
                        request.observation.scan_source,
                        p::ScanSource::NoCandidateBlock
                    );
                }
            }
            let current = db.current_conversation_key(P, None).unwrap();
            assert_eq!(
                db.load_native_transition(&current, None)
                    .unwrap()
                    .unwrap()
                    .prior
                    .conversation_key,
                P
            );
            assert!(!peer
                .calls
                .lock()
                .unwrap()
                .iter()
                .any(|call| call.starts_with("open:")));
            assert_eq!(
                store::load_owner_recovery_attempts(
                    &db,
                    &p::SessionKey::new(P).unwrap(),
                    &p::AgentId::new("parent").unwrap()
                )
                .unwrap()[0]
                    .outcome,
                store::LocalAttemptOutcome::Sealed
            );
        }
    }

    #[tokio::test]
    async fn d5_chained_native_cuts_retain_original_owner_without_minting_a_replacement_edge() {
        if isolate_scenario("default") {
            return;
        }
        let (_directory, db, peer, harness) = setup_native(true).await;
        assert_eq!(harness.send(&normal(), &[]).await.0, StatusCode::CREATED);
        let summary_reply = harness.send(&summary(), &[]).await;
        let text = format!("Native wrapper {}", reply_text(&summary_reply.2));
        *peer.expected_marker_text.lock().unwrap() = Some(text.clone());
        let first = serde_json::json!({"model":"claude-sonnet-4","system":"Primary working directory: /tmp/project","tools":[],"messages":[{"role":"user","content":[{"type":"text","text":"preface"},{"type":"text","text":text}]},{"role":"user","content":"continue"}]});
        let response = harness
            .send(&serde_json::to_vec(&first).unwrap(), &[])
            .await;
        assert_unavailable(response.0, &response.1, &response.2);
        let original_edge = peer.edge.lock().unwrap().clone().unwrap();
        let first_key = db.current_conversation_key(P, None).unwrap();
        let second = serde_json::json!({"model":"claude-sonnet-4","system":"Primary working directory: /tmp/project","tools":[],"messages":[{"role":"user","content":"another native replacement with no marker"},{"role":"user","content":"continue"}]});
        let response = harness
            .send(&serde_json::to_vec(&second).unwrap(), &[])
            .await;
        assert_unavailable(response.0, &response.1, &response.2);
        let current = db.current_conversation_key(P, None).unwrap();
        assert_ne!(first_key, current);
        assert_eq!(
            db.load_native_transition(&current, None)
                .unwrap()
                .unwrap()
                .prior
                .conversation_key,
            first_key
        );
        assert_eq!(
            db.load_native_transition(&first_key, None)
                .unwrap()
                .unwrap()
                .prior
                .conversation_key,
            P
        );
        assert_eq!(peer.edge.lock().unwrap().as_ref(), Some(&original_edge));
        let requests = peer.redeems.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].predecessor_key.as_str(), P);
        // A lost positive reply is recovered with its saved scanner input, not
        // replaced by the later cut's negative scan or a newly guessed target.
        assert_eq!(requests[1], requests[0]);
        assert_eq!(
            requests[1]
                .candidate
                .as_ref()
                .unwrap()
                .successor_key
                .as_str(),
            first_key
        );
        assert_ne!(
            requests[1]
                .candidate
                .as_ref()
                .unwrap()
                .successor_key
                .as_str(),
            current
        );
        let retained = store::load_successor_carry_attempts(
            &db,
            &p::SessionKey::new(first_key).unwrap(),
            &p::AgentId::new("parent").unwrap(),
        )
        .unwrap();
        assert_eq!(retained.len(), 1);
        assert_eq!(retained[0].redeemed_edge.as_ref(), Some(&original_edge));
        assert!(!peer
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|call| call.starts_with("open:")));
        assert_eq!(harness.upstream_bodies.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn d5_subagent_summary_refuses_before_store_or_client_effects_but_ordinary_succeeds() {
        if isolate_scenario("default") {
            return;
        }
        let (_directory, db, peer, harness) = setup_native(false).await;
        let mut body: serde_json::Value = serde_json::from_slice(&normal()).unwrap();
        body["system"] =
            serde_json::json!("cc_is_subagent=true\nPrimary working directory: /tmp/project");
        let ordinary = serde_json::to_vec(&body).unwrap();
        *peer.expected_ordinary_body.lock().unwrap() = ordinary.clone();
        assert_eq!(
            harness.send(&ordinary, &["abcdef0123456789"]).await.0,
            StatusCode::CREATED
        );
        let key = db
            .current_conversation_key(P, Some("abcdef0123456789"))
            .unwrap();
        let before = db.pins(&key).unwrap();
        let calls = peer.calls.lock().unwrap().clone();
        body["messages"].as_array_mut().unwrap().push(serde_json::json!({"role":"user","content":"CRITICAL: Respond with TEXT ONLY. Do NOT call any tools. summarize REMINDER: Do NOT call any tools."}));
        let response = harness
            .send(&serde_json::to_vec(&body).unwrap(), &["abcdef0123456789"])
            .await;
        assert_unavailable(response.0, &response.1, &response.2);
        assert_eq!(db.pins(&key).unwrap(), before);
        assert_eq!(*peer.calls.lock().unwrap(), calls);
        assert!(store::load_owner_recovery_attempts(
            &db,
            &p::SessionKey::new(key).unwrap(),
            &p::AgentId::new("abcdef0123456789").unwrap()
        )
        .unwrap()
        .is_empty());
        assert_eq!(
            harness.upstream_bodies.lock().unwrap().as_slice(),
            &[ordinary]
        );
        assert!(!std::str::from_utf8(&response.2).unwrap().contains("mc-d5:"));
    }

    fn large_source_case(peer: &Peer) -> serde_json::Value {
        let payload = "z".repeat(800_000);
        let mut body: serde_json::Value = serde_json::from_slice(&normal()).unwrap();
        body["messages"][0]["content"] = serde_json::json!(payload);
        let segment = p::SourceSegment {
            normalization_version: 1,
            excluded_additions: vec![p::ProvenanceTag::RecognizedCompaction {
                addition_kind: "summary_request".to_owned(),
            }],
            messages: vec![
                p::NativeMessage {
                    mid: p::Mid::new("ccm-0").unwrap(),
                    ordinal: 0,
                    position: 0,
                    role: p::Role::User,
                    blocks: vec![p::NativeBlock {
                        index: 0,
                        kind: p::BlockKind::Text,
                        bytes: format!("{{\"text\":\"{payload}\"}}").into_bytes(),
                        tool_links: vec![],
                        provenance: p::ProvenanceTag::Native,
                    }],
                },
                p::NativeMessage {
                    mid: p::Mid::new("ccm-1").unwrap(),
                    ordinal: 1,
                    position: 1,
                    role: p::Role::Assistant,
                    blocks: vec![p::NativeBlock {
                        index: 0,
                        kind: p::BlockKind::Text,
                        bytes: br#"{"text":"reply"}"#.to_vec(),
                        tool_links: vec![],
                        provenance: p::ProvenanceTag::Native,
                    }],
                },
            ],
        };
        *peer.source_upload.lock().unwrap() = Some(SourceUploadControl {
            expected: serde_json::to_vec(&segment).unwrap(),
            chunks: Vec::new(),
        });
        body
    }

    #[tokio::test]
    async fn d5_large_source_http_upload_binds_original_ticket_and_exact_bytes() {
        if isolate_scenario("default") {
            return;
        }
        let (_directory, db, peer, harness) = setup_native(false).await;
        let mut body = large_source_case(&peer);
        let normal_bytes = serde_json::to_vec(&body).unwrap();
        *peer.expected_ordinary_body.lock().unwrap() = normal_bytes.clone();
        // The default 5 s guard exists to fail a hung request, not to measure speed, and
        // this test moves a source large enough to need a chunked upload. Measured alone on
        // a loaded host it took 1.3-5.0 s, so 5 s left no margin and the guard fired on a
        // request that was still progressing. A generous bound keeps the hang check.
        let guard = std::time::Duration::from_secs(60);
        assert_eq!(
            harness.send_with_timeout(&normal_bytes, &[], guard).await.0,
            StatusCode::CREATED
        );
        let instruction: serde_json::Value = serde_json::from_slice(&summary()).unwrap();
        body["messages"]
            .as_array_mut()
            .unwrap()
            .push(instruction["messages"][2].clone());
        let response = harness
            .send_with_timeout(&serde_json::to_vec(&body).unwrap(), &[], guard)
            .await;
        assert_unavailable(response.0, &response.1, &response.2);
        assert_eq!(
            harness.upstream_bodies.lock().unwrap().as_slice(),
            &[normal_bytes]
        );
        assert_eq!(
            peer.source_upload
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .chunks
                .len(),
            2
        );
        let calls = peer.calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .filter(|call| call.as_str() == "source-begin")
                .count(),
            1
        );
        assert_eq!(
            calls
                .iter()
                .filter(|call| call.as_str() == "source-put")
                .count(),
            2
        );
        assert!(
            calls
                .iter()
                .position(|call| call == "source-finish")
                .unwrap()
                < calls
                    .iter()
                    .position(|call| call == "prepared-source-ref")
                    .unwrap()
        );
        let records = store::load_owner_recovery_attempts(
            &db,
            &p::SessionKey::new(P).unwrap(),
            &p::AgentId::new("parent").unwrap(),
        )
        .unwrap();
        assert_eq!(records[0].outcome, store::LocalAttemptOutcome::Refused);
        assert!(!records[0].may_have_replied);
    }

    async fn direct_summary(
        runtime: &D5Runtime,
        db: &Arc<thalamus_core::MidStore>,
        peer: &Arc<Peer>,
    ) -> (
        thalamus_core::d5_admission::PreparedCompaction,
        thalamus_core::RequestStamp,
    ) {
        let bytes = summary();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let identity =
            thalamus_core::extract_identity([("x-claude-code-session-id", P)], &body).unwrap();
        let projection = SourceProjection {
            db: Arc::clone(db),
            peer: Arc::clone(peer),
            versions: Default::default(),
        };
        let material = projection
            .capture_compaction(&bytes, &identity, runtime.jobs())
            .await
            .unwrap();
        let stamp = process_allocator().allocate().unwrap();
        let envelope = store::load_latest_envelope(
            db,
            &store::EnvelopeScope {
                predecessor_key: p::SessionKey::new(P).unwrap(),
                agent: p::AgentId::new("parent").unwrap(),
                lineage_id: p::LineageId::new("fixture-lineage").unwrap(),
                incarnation: 1,
            },
        )
        .unwrap()
        .unwrap();
        let prepared = runtime
            .prepare_compaction(
                material,
                stamp.clone(),
                envelope.model,
                envelope.geometry,
                thalamus_core::d5_admission::PreparationDeadline::start(),
            )
            .await
            .unwrap();
        (prepared, stamp)
    }

    async fn request_runtime(
        db: &Arc<thalamus_core::MidStore>,
        peer: &Arc<Peer>,
    ) -> Arc<D5Runtime> {
        let runtime = Arc::new(D5Runtime::new(D5Config {
            profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
            store: Arc::clone(db),
            client: Some(peer.clone()),
            durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
        }));
        runtime
            .register_allocator(process_allocator())
            .await
            .unwrap();
        runtime
    }

    #[tokio::test]
    async fn d5_caller_drop_between_remote_seal_and_local_result_recovers_original_ticket() {
        if isolate_scenario("default") {
            return;
        }
        let (_directory, db, peer, harness) = setup_native(false).await;
        assert_eq!(harness.send(&normal(), &[]).await.0, StatusCode::CREATED);
        let runtime = request_runtime(&db, &peer).await;
        let (sealed_tx, sealed_rx) = tokio::sync::oneshot::channel();
        let (resume_tx, resume_rx) = tokio::sync::oneshot::channel();
        *peer.pause_after_seal.lock().unwrap() = Some((sealed_tx, resume_rx));
        let worker = {
            let runtime = Arc::clone(&runtime);
            let db = Arc::clone(&db);
            let peer = Arc::clone(&peer);
            tokio::spawn(async move { direct_summary(&runtime, &db, &peer).await })
        };
        sealed_rx.await.unwrap();
        worker.abort();
        assert!(matches!(worker.await, Err(error) if error.is_cancelled()));
        drop(resume_tx);
        let before = store::load_owner_recovery_attempts(
            &db,
            &p::SessionKey::new(P).unwrap(),
            &p::AgentId::new("parent").unwrap(),
        )
        .unwrap();
        assert_eq!(before.len(), 1);
        assert_eq!(before[0].outcome, store::LocalAttemptOutcome::Unknown);
        assert!(!before[0].may_have_replied);
        assert!(before[0].sealed_receipt.is_none());
        let opened = runtime
            .open_and_reconcile(p::ScopeRequest {
                predecessor_key: p::SessionKey::new(P).unwrap(),
                agent: p::AgentId::new("parent").unwrap(),
            })
            .await
            .unwrap();
        assert_eq!(opened.attempts[0].key, before[0].key);
        assert_eq!(
            opened.attempts[0].admission_ticket,
            before[0].admission_ticket
        );
        assert_eq!(
            opened.attempts[0].outcome,
            store::LocalAttemptOutcome::Sealed
        );
        assert!(!opened.attempts[0].may_have_replied);
        assert_eq!(
            peer.calls
                .lock()
                .unwrap()
                .iter()
                .filter(|call| call.starts_with("prepare:"))
                .count(),
            1
        );
        assert_eq!(harness.upstream_bodies.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn d5_caller_drop_during_may_job_keeps_owner_and_forbids_release() {
        if isolate_scenario("default") {
            return;
        }
        use std::future::Future;
        let (_directory, db, peer, harness) = setup_native(false).await;
        assert_eq!(harness.send(&normal(), &[]).await.0, StatusCode::CREATED);
        let runtime = request_runtime(&db, &peer).await;
        let (prepared, stamp) = direct_summary(&runtime, &db, &peer).await;
        let key = store::load_owner_recovery_attempts(
            &db,
            &p::SessionKey::new(P).unwrap(),
            &p::AgentId::new("parent").unwrap(),
        )
        .unwrap()[0]
            .key
            .clone();
        assert!(
            !store::load_attempt_by_key(&db, &key)
                .unwrap()
                .unwrap()
                .may_have_replied
        );
        let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let lock_job = {
            let db = Arc::clone(&db);
            tokio::task::spawn_blocking(move || {
                db.shared_store()
                    .with_conn_fenced(|_| {
                        locked_tx.send(()).unwrap();
                        release_rx.recv().unwrap();
                        Ok(())
                    })
                    .unwrap()
            })
        };
        locked_rx.await.unwrap();
        let mut caller = Box::pin(runtime.authorize_summary(prepared, &stamp));
        std::future::poll_fn(|cx| {
            assert!(caller.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        drop(caller);
        let before = peer.calls.lock().unwrap().clone();
        let owner = p::ScopeRequest {
            predecessor_key: p::SessionKey::new(P).unwrap(),
            agent: p::AgentId::new("parent").unwrap(),
        };
        let mut competing = Box::pin(runtime.open_and_reconcile(owner.clone()));
        std::future::poll_fn(|cx| {
            assert!(competing.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        assert_eq!(
            *peer.calls.lock().unwrap(),
            before,
            "a submitted MAY job retains scope ownership after caller drop"
        );
        drop(competing);
        release_tx.send(()).unwrap();
        lock_job.await.unwrap();
        let opened = runtime.open_and_reconcile(owner).await.unwrap();
        assert!(opened.attempts[0].may_have_replied);
        assert!(runtime.release_unreplied(opened).await.is_err());
        assert!(peer.release_ids.lock().unwrap().is_empty());
        assert!(
            store::load_attempt_by_key(&db, &key)
                .unwrap()
                .unwrap()
                .may_have_replied
        );
        assert_eq!(harness.upstream_bodies.lock().unwrap().len(), 1);
    }

    async fn whole_preparation_deadline_case(stage: u8) {
        let (_directory, db, peer, harness) = setup_native(false).await;
        let mut body = if stage == 3 {
            large_source_case(&peer)
        } else {
            serde_json::from_slice(&normal()).unwrap()
        };
        *peer.expected_ordinary_body.lock().unwrap() = serde_json::to_vec(&body).unwrap();
        assert_eq!(
            harness
                .send(&serde_json::to_vec(&body).unwrap(), &[])
                .await
                .0,
            StatusCode::CREATED
        );
        let instruction: serde_json::Value = serde_json::from_slice(&summary()).unwrap();
        body["messages"]
            .as_array_mut()
            .unwrap()
            .push(instruction["messages"][2].clone());
        let request = serde_json::to_vec(&body).unwrap();
        let original = if stage == 1 {
            peer.lose_prepare.store(true, Ordering::SeqCst);
            let response = harness.send(&request, &[]).await;
            assert_unavailable(response.0, &response.1, &response.2);
            Some(
                store::load_owner_recovery_attempts(
                    &db,
                    &p::SessionKey::new(P).unwrap(),
                    &p::AgentId::new("parent").unwrap(),
                )
                .unwrap()[0]
                    .clone(),
            )
        } else {
            None
        };
        peer.stalled_stage.store(stage, Ordering::SeqCst);
        let started = std::time::Instant::now();
        let response = harness
            .send_with_timeout(&request, &[], std::time::Duration::from_secs(125))
            .await;
        assert_unavailable(response.0, &response.1, &response.2);
        assert!(started.elapsed() >= std::time::Duration::from_secs(120));
        assert_eq!(harness.upstream_bodies.lock().unwrap().len(), 1);
        let records = store::load_owner_recovery_attempts(
            &db,
            &p::SessionKey::new(P).unwrap(),
            &p::AgentId::new("parent").unwrap(),
        )
        .unwrap();
        let calls = peer.calls.lock().unwrap();
        let marker = match stage {
            1 => "stalled-original-resolve",
            2 => "stalled-ticket",
            3 => "stalled-source-put",
            4 => "slow-ticket",
            5 => "stalled-capture",
            _ => unreachable!(),
        };
        assert!(
            calls.iter().any(|call| call == marker),
            "defining stage must execute: {stage}"
        );
        if stage == 5 {
            assert!(records.is_empty());
        } else {
            assert_eq!(records.len(), 1);
            assert!(!records[0].may_have_replied);
            assert_eq!(records[0].outcome, store::LocalAttemptOutcome::Unknown);
            if matches!(stage, 2 | 4) {
                assert!(records[0].admission_ticket.is_none());
            }
            if stage == 3 {
                assert!(records[0].admission_ticket.is_some());
                assert!(peer
                    .source_upload
                    .lock()
                    .unwrap()
                    .as_ref()
                    .unwrap()
                    .chunks
                    .is_empty());
            }
        }
        if let Some(original) = original {
            assert_eq!(records[0].key, original.key);
            assert_eq!(records[0].admission_ticket, original.admission_ticket);
        }
        if stage == 4 {
            assert!(calls.iter().any(|call| call == "slow-open"));
            assert!(!calls.iter().any(|call| call.starts_with("prepare:")));
        }
    }

    #[tokio::test]
    async fn d5_one_deadline_bounds_capture_recovery_ticket_put_and_cumulative_waits() {
        if std::env::var("D5_HTTP_TEST").is_ok() {
            let stage: u8 = std::env::var("D5_HTTP_SCENARIO").unwrap().parse().unwrap();
            assert!((1..=5).contains(&stage));
            record_case_entry(&stage.to_string());
            whole_preparation_deadline_case(stage).await;
        } else {
            let name = std::thread::current().name().unwrap().to_owned();
            let children = (1..=5)
                .map(|stage| {
                    std::thread::Builder::new()
                        .name(name.clone())
                        .spawn(move || assert!(isolate_scenario(&stage.to_string())))
                        .unwrap()
                })
                .collect::<Vec<_>>();
            for child in children {
                child.join().unwrap();
            }
        }
    }

    #[tokio::test]
    async fn d5_prepare_deadline_keeps_late_seal_recoverable() {
        if isolate_scenario("default") {
            return;
        }
        let (_directory, db, peer, harness) = setup_native(false).await;
        peer.delay_prepare.store(true, Ordering::SeqCst);
        assert_eq!(harness.send(&normal(), &[]).await.0, StatusCode::CREATED);
        let started = std::time::Instant::now();
        let response = harness
            .send_with_timeout(&summary(), &[], std::time::Duration::from_secs(150))
            .await;
        assert_unavailable(response.0, &response.1, &response.2);
        assert!(peer.prepare_started.lock().unwrap().is_some());
        assert!(started.elapsed() >= std::time::Duration::from_secs(120));
        let records = store::load_owner_recovery_attempts(
            &db,
            &p::SessionKey::new(P).unwrap(),
            &p::AgentId::new("parent").unwrap(),
        )
        .unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].outcome, store::LocalAttemptOutcome::Unknown);
        assert!(!records[0].may_have_replied);
        assert!(records[0].admission_ticket.is_some());
        assert_eq!(harness.upstream_bodies.lock().unwrap().len(), 1);
        peer.late_seal.notified().await;
        let recovered = harness.send(&summary(), &[]).await;
        assert_eq!(recovered.0, StatusCode::OK);
        assert_eq!(reply_text(&recovered.2).len(), 198);
        assert_eq!(peer.calls.lock().unwrap().iter().filter(|call| call.as_str() == "prepare:attempt:http-control-boot:0000000000000002").count(), 1);
        assert_eq!(
            store::load_owner_recovery_attempts(
                &db,
                &p::SessionKey::new(P).unwrap(),
                &p::AgentId::new("parent").unwrap()
            )
            .unwrap()
            .len(),
            2
        );
    }

    #[tokio::test]
    async fn d5_partial_summary_disconnect_keeps_may_and_never_releases() {
        if isolate_scenario("default") {
            return;
        }
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
        let (_directory, db, peer, harness) = setup_native(false).await;
        assert_eq!(harness.send(&normal(), &[]).await.0, StatusCode::CREATED);
        let body = summary();
        let mut socket = TcpStream::connect(("127.0.0.1", harness.port))
            .await
            .unwrap();
        let headers = format!("POST /v1/messages HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nx-claude-code-session-id: {P}\r\nx-ck-instance: http-preservation-instance\r\nContent-Length: {}\r\n\r\n", body.len());
        socket.write_all(headers.as_bytes()).await.unwrap();
        socket.write_all(&body).await.unwrap();
        let mut reader = tokio::io::BufReader::new(socket);
        let mut status = String::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            reader.read_line(&mut status),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(status.contains("200"));
        drop(reader);
        let blocked = harness.send(&normal(), &[]).await;
        assert_unavailable(blocked.0, &blocked.1, &blocked.2);
        let records = store::load_owner_recovery_attempts(
            &db,
            &p::SessionKey::new(P).unwrap(),
            &p::AgentId::new("parent").unwrap(),
        )
        .unwrap();
        assert_eq!(records.len(), 1);
        assert!(records[0].may_have_replied);
        assert_eq!(records[0].outcome, store::LocalAttemptOutcome::Sealed);
        assert!(peer.release_ids.lock().unwrap().is_empty());
        assert_eq!(harness.upstream_bodies.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn d5_cancelled_unreplied_seal_releases_with_stable_retry_and_none_fence() {
        for lose_release in [false, true] {
            if isolate_scenario(if lose_release { "lost" } else { "direct" }) {
                continue;
            }
            let (_template_dir, template_db, template_key, _) = super::carry_http::seed();
            let template = store::load_attempt_by_key(&template_db, &template_key)
                .unwrap()
                .unwrap()
                .sealed_receipt
                .unwrap();
            let (directory, mut db) = super::carry_http::database();
            let peer = Arc::new(Peer {
                db: Mutex::new(Arc::downgrade(&db)),
                template,
                receipt: Arc::new(Mutex::new(None)),
                delay_prepare: std::sync::atomic::AtomicBool::new(false),
                stalled_stage: std::sync::atomic::AtomicU8::new(0),
                pause_after_seal: Mutex::new(None),
                prepare_started: Mutex::new(None),
                late_seal: Arc::new(tokio::sync::Notify::new()),
                calls: Mutex::new(Vec::new()),
                lose_prepare: std::sync::atomic::AtomicBool::new(true),
                released: std::sync::atomic::AtomicBool::new(false),
                lose_release: std::sync::atomic::AtomicBool::new(lose_release),
                release_ids: Mutex::new(Vec::new()),
                edge: Mutex::new(None),
                redeems: Mutex::new(Vec::new()),
                lose_redeem: std::sync::atomic::AtomicBool::new(false),
                expected_marker_text: Mutex::new(None),
                expected_successor_body: Mutex::new(None),
                expected_ordinary_body: Mutex::new(normal()),
                source_upload: Mutex::new(None),
                nested: Mutex::new(None),
            });
            let runtime = Arc::new(D5Runtime::new(D5Config {
                profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
                store: Arc::clone(&db),
                client: Some(peer.clone()),
                durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
            }));
            let pipeline = TransformPipeline::new(Box::new(SourceProjection {
                peer: Arc::clone(&peer),
                db: Arc::clone(&db),
                versions: Default::default(),
            }))
            .with_d5(runtime);
            let mut harness = Harness::start_inner(true, false, Some(pipeline)).await;
            assert_eq!(harness.send(&normal(), &[]).await.0, StatusCode::CREATED);
            let unavailable = harness.send(&summary(), &[]).await;
            assert_unavailable(unavailable.0, &unavailable.1, &unavailable.2);
            let mut resumed = harness.send(&normal(), &[]).await;
            let mut sent_before_reopen = 0;
            if lose_release {
                assert_unavailable(resumed.0, &resumed.1, &resumed.2);
                sent_before_reopen = harness.upstream_bodies.lock().unwrap().len();
                (db, harness) = reopen_gateway(harness, db, &peer, &directory).await;
                resumed = harness.send(&normal(), &[]).await;
            }
            assert_eq!(resumed.0, StatusCode::CREATED);
            assert_eq!(
                sent_before_reopen + harness.upstream_bodies.lock().unwrap().len(),
                2
            );
            let records = store::load_owner_recovery_attempts(
                &db,
                &p::SessionKey::new(P).unwrap(),
                &p::AgentId::new("parent").unwrap(),
            )
            .unwrap();
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].outcome, store::LocalAttemptOutcome::Released);
            assert_eq!(records[0].send_state, store::SendState::NeverSend);
            assert!(!records[0].may_have_replied);
            assert_eq!(
                store::load_response_fence(&db, &store::AttemptScope::from_key(&records[0].key))
                    .unwrap()
                    .unwrap()
                    .p_fence,
                Some(p::PFence::None)
            );
            let ids = peer.release_ids.lock().unwrap();
            assert_eq!(ids.len(), if lose_release { 2 } else { 1 });
            assert!(ids.iter().all(|id| id == &ids[0]));
            assert_eq!(
                peer.calls
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|call| call.starts_with("prepare:"))
                    .count(),
                1
            );
        }
    }

    #[tokio::test]
    async fn d5_fresh_and_recovered_summary_http_require_durable_authority() {
        for lose_first in [false, true] {
            if isolate_scenario(if lose_first { "lost" } else { "direct" }) {
                continue;
            }
            let (_template_dir, template_db, template_key, _) = super::carry_http::seed();
            let template = store::load_attempt_by_key(&template_db, &template_key)
                .unwrap()
                .unwrap()
                .sealed_receipt
                .unwrap();
            let (_directory, db) = super::carry_http::database();
            let peer = Arc::new(Peer {
                db: Mutex::new(Arc::downgrade(&db)),
                template,
                receipt: Arc::new(Mutex::new(None)),
                delay_prepare: std::sync::atomic::AtomicBool::new(false),
                stalled_stage: std::sync::atomic::AtomicU8::new(0),
                pause_after_seal: Mutex::new(None),
                prepare_started: Mutex::new(None),
                late_seal: Arc::new(tokio::sync::Notify::new()),
                calls: Mutex::new(Vec::new()),
                lose_prepare: std::sync::atomic::AtomicBool::new(lose_first),
                released: std::sync::atomic::AtomicBool::new(false),
                lose_release: std::sync::atomic::AtomicBool::new(false),
                release_ids: Mutex::new(Vec::new()),
                edge: Mutex::new(None),
                redeems: Mutex::new(Vec::new()),
                lose_redeem: std::sync::atomic::AtomicBool::new(false),
                expected_marker_text: Mutex::new(None),
                expected_successor_body: Mutex::new(None),
                expected_ordinary_body: Mutex::new(normal()),
                source_upload: Mutex::new(None),
                nested: Mutex::new(None),
            });
            let runtime = Arc::new(D5Runtime::new(D5Config {
                profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
                store: Arc::clone(&db),
                client: Some(peer.clone()),
                durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
            }));
            let pipeline = TransformPipeline::new(Box::new(SourceProjection {
                peer: Arc::clone(&peer),
                db: Arc::clone(&db),
                versions: Default::default(),
            }))
            .with_d5(runtime);
            let harness = Harness::start_inner(true, false, Some(pipeline)).await;
            assert_eq!(harness.send(&normal(), &[]).await.0, StatusCode::CREATED);
            let mut response = harness.send(&summary(), &[]).await;
            if lose_first {
                assert_unavailable(response.0, &response.1, &response.2);
                response = harness.send(&summary(), &[]).await;
            }
            assert_eq!(
                response.0,
                StatusCode::OK,
                "lost={lose_first}; calls={:?}; failure={:?}",
                peer.calls.lock().unwrap(),
                std::fs::read_to_string(harness._directory.path().join("failure.json"))
            );
            assert_eq!(
                response.1["content-type"],
                "text/event-stream; charset=utf-8"
            );
            let text = reply_text(&response.2);
            assert_eq!(text, "<summary>\nConversation history compacted and preserved by Magic Context. Full context continues to be served automatically. mc-d5:0f5c2d7e-1234-4abc-8def-0123456789ab:aaisem2ekvthpcezvk5q\n</summary>");
            assert_eq!(text.len(), 198);
            assert_eq!(harness.upstream_bodies.lock().unwrap().len(), 1);
            let records = store::load_owner_recovery_attempts(
                &db,
                &p::SessionKey::new(P).unwrap(),
                &p::AgentId::new("parent").unwrap(),
            )
            .unwrap();
            assert!(records.iter().all(|record| record.may_have_replied));
            assert_eq!(records.len(), if lose_first { 2 } else { 1 });
            let mut retry_body: serde_json::Value = serde_json::from_slice(&summary()).unwrap();
            retry_body["max_tokens"] = serde_json::json!(7);
            retry_body["messages"][2]["content"] = serde_json::json!("CRITICAL: Respond with TEXT ONLY. Do NOT call any tools. retry text changed REMINDER: Do NOT call any tools.");
            let replay = harness
                .send(&serde_json::to_vec(&retry_body).unwrap(), &[])
                .await;
            assert_eq!(
                replay.0,
                StatusCode::OK,
                "same material must reuse verified custody"
            );
            assert!(std::str::from_utf8(&replay.2)
                .unwrap()
                .contains("mc-d5:0f5c2d7e-1234-4abc-8def-0123456789ab:aaisem2ekvthpcezvk5q"));
            retry_body["messages"][1]["content"] = serde_json::json!("different reply");
            let refused = harness
                .send(&serde_json::to_vec(&retry_body).unwrap(), &[])
                .await;
            assert_unavailable(refused.0, &refused.1, &refused.2);
            assert_eq!(harness.upstream_bodies.lock().unwrap().len(), 1);
            let calls = peer.calls.lock().unwrap();
            assert!(calls
                .iter()
                .any(|call| call.starts_with("prepare-refused:")));
            assert_eq!(
                calls
                    .iter()
                    .filter(|call| call.as_str()
                        == "prepare:attempt:http-control-boot:0000000000000002")
                    .count(),
                1
            );
            if lose_first {
                let resolved = calls
                    .iter()
                    .position(|call| call == "resolve:attempt:http-control-boot:0000000000000002")
                    .unwrap();
                let sampled = calls
                    .iter()
                    .position(|call| call == "ticket:attempt:http-control-boot:0000000000000003")
                    .unwrap();
                assert!(resolved < sampled);
            }
        }
    }
}
