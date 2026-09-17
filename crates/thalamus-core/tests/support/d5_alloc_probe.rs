//! Isolated ordinary-HTTP workload measuring the synchronous admitted capture job,
//! inline shared-byte setup, capacity counting and complete final authorization.
//! Backtraces detect direct serde calls within these spans, not only helper calls.
//! Async setup, unmarked threads, transport sending/materialized wire buffers and
//! peak/RSS are excluded. No fixture here certifies MC custody or real token costs.

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use std::sync::{Arc, Mutex};
use thalamus_core::d5_protocol as p;
use thalamus_core::mid::d5_store as store;
use thalamus_core::{Transform, TransformInput, TransformResult};

pub static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub struct Allocator;
static ENABLED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static BYTES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static ALLOCATIONS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static VALUE_PARSE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
thread_local! { static OBSERVING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }

fn observe(size: usize) {
    use std::sync::atomic::Ordering;
    if !ENABLED.load(Ordering::Relaxed) || !thalamus_core::d5_instrument::normal_capture_active() {
        return;
    }
    let _ = OBSERVING.try_with(|busy| {
        if busy.replace(true) {
            return;
        }
        struct Reset<'a>(&'a std::cell::Cell<bool>);
        impl Drop for Reset<'_> {
            fn drop(&mut self) {
                self.0.set(false);
            }
        }
        let _reset = Reset(busy);
        if VALUE_PARSE.load(Ordering::Relaxed) {
            BYTES.fetch_add(size as u64, Ordering::Relaxed);
            ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let trace = std::backtrace::Backtrace::force_capture().to_string();
        // The thread-local span surrounds this synchronous job, including direct
        // calls before the capture helper. Do not filter out compiler-renamed async
        // closure frames; the stack is evidence of parsing, not the ownership gate.
        BYTES.fetch_add(size as u64, Ordering::Relaxed);
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        if trace.contains("serde_json::value") {
            VALUE_PARSE.store(true, Ordering::Relaxed);
        }
    });
}

// Each operation delegates the original pointer/layout contract to System. The
// observer retains only sizes and a boolean, never dereferences client memory.
unsafe impl std::alloc::GlobalAlloc for Allocator {
    unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
        let pointer = unsafe { std::alloc::System.alloc(layout) };
        if !pointer.is_null() {
            observe(layout.size());
        }
        pointer
    }
    unsafe fn alloc_zeroed(&self, layout: std::alloc::Layout) -> *mut u8 {
        let pointer = unsafe { std::alloc::System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            observe(layout.size());
        }
        pointer
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: std::alloc::Layout) {
        unsafe { std::alloc::System.dealloc(pointer, layout) };
    }
    unsafe fn realloc(
        &self,
        pointer: *mut u8,
        layout: std::alloc::Layout,
        new_size: usize,
    ) -> *mut u8 {
        let pointer = unsafe { std::alloc::System.realloc(pointer, layout, new_size) };
        if !pointer.is_null() {
            observe(new_size);
        }
        pointer
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllocationSample {
    pub bytes: u64,
    pub allocations: u64,
    pub value_parse: bool,
}
pub struct Measurement;
impl Measurement {
    pub fn start() -> Self {
        use std::sync::atomic::Ordering;
        BYTES.store(0, Ordering::Relaxed);
        ALLOCATIONS.store(0, Ordering::Relaxed);
        VALUE_PARSE.store(false, Ordering::Relaxed);
        assert!(!ENABLED.swap(true, Ordering::SeqCst));
        Self
    }
    pub fn finish(self) -> AllocationSample {
        drop(self);
        use std::sync::atomic::Ordering;
        AllocationSample {
            bytes: BYTES.load(Ordering::Relaxed),
            allocations: ALLOCATIONS.load(Ordering::Relaxed),
            value_parse: VALUE_PARSE.load(Ordering::Relaxed),
        }
    }
}
impl Drop for Measurement {
    fn drop(&mut self) {
        ENABLED.store(false, std::sync::atomic::Ordering::SeqCst);
    }
}

struct Healthy(thalamus_core::RowVersionTracker);
#[async_trait::async_trait]
impl Transform for Healthy {
    async fn apply(&self, input: &TransformInput) -> TransformResult {
        let mut result = thalamus_core::IdentityTransform.apply(input).await;
        let (_, permit) = self.0.admit("d5-perf", 1).await;
        result.conversation_key = Some("d5-perf".to_owned());
        result.resolved_conversation_key = Some("d5-perf".to_owned());
        result.row_version = Some(1);
        result.send_permit = Some(permit);
        result
    }
}
// Fit-only wire fixtures, not tokenizer measurements: expected bytes are fixed
// before ingress, and token counts are not estimated from request length.
struct Peer {
    expected_body: Bytes,
    expected_digest: p::Digest,
}
#[async_trait::async_trait]
impl p::D5LineageClient for Peer {
    async fn scope_open(
        &self,
        request: p::ScopeRequest,
    ) -> Result<p::ScopeResult, p::D5ClientError> {
        assert_eq!(request.predecessor_key.as_str(), "d5-perf");
        assert_eq!(request.agent.as_str(), "parent");
        Ok(p::ScopeResult::Opened {
            incarnation: 1,
            lineage_id: p::LineageId::new("30000000-0000-4000-8000-000000000001").unwrap(),
            resolve_generation: 0,
            created: true,
        })
    }
    async fn resolve(
        &self,
        request: p::ResolveRequest,
    ) -> Result<p::ResolveResult, p::D5ClientError> {
        assert!(request.attempt_id.is_none());
        assert!(request.admission_ticket.is_none());
        Ok(p::ResolveResult::Resolved {
            attempt_outcome: None,
            p_fence: p::PFence::None,
            fence_generation: 4,
            resolve_generation: 0,
        })
    }
    async fn ticket(&self, _: p::TicketRequest) -> Result<p::TicketResult, p::D5ClientError> {
        panic!("ordinary traffic must not sample")
    }
    async fn prepare(&self, _: p::PrepareRequest) -> Result<p::PrepareResult, p::D5ClientError> {
        panic!("ordinary traffic must not prepare")
    }
    async fn redeem(&self, _: p::RedeemRequest) -> Result<p::RedeemResult, p::D5ClientError> {
        panic!("ordinary traffic must not redeem")
    }
    async fn release(&self, _: p::ReleaseRequest) -> Result<p::ReleaseResult, p::D5ClientError> {
        panic!("ordinary traffic must not release")
    }
    async fn cancel(&self, _: p::CancelRequest) -> Result<p::CancelResult, p::D5ClientError> {
        panic!("ordinary traffic must not cancel")
    }
    async fn begin(&self, _: p::BeginRequest) -> Result<p::BeginResult, p::D5ClientError> {
        panic!("ordinary traffic must not upload")
    }
    async fn put(&self, _: p::PutRequest) -> Result<p::PutResult, p::D5ClientError> {
        panic!("ordinary traffic must not upload")
    }
    async fn finish(&self, _: p::FinishRequest) -> Result<p::FinishResult, p::D5ClientError> {
        panic!("ordinary traffic must not upload")
    }
    async fn capacity_begin(
        &self,
        _: p::CapacityBeginRequest,
    ) -> Result<p::BeginResult, p::D5ClientError> {
        panic!("ordinary traffic has no carried custody")
    }
    async fn capacity_put(&self, _: p::PutRequest) -> Result<p::PutResult, p::D5ClientError> {
        panic!("ordinary traffic has no carried custody")
    }
    async fn capacity_finish(
        &self,
        _: p::FinishRequest,
    ) -> Result<p::FinishResult, p::D5ClientError> {
        panic!("ordinary traffic has no carried custody")
    }
    async fn capacity_check(
        &self,
        request: p::CapacityCheckRequest,
    ) -> Result<p::CapacityResult, p::D5ClientError> {
        let p::CapacityBody::Inline { bytes } = request.body else {
            panic!("all declared performance subjects must be inline")
        };
        assert!(self.expected_body.len() <= 1_048_576);
        assert!(
            bytes.as_ref() == self.expected_body.as_ref(),
            "capacity request differs from the frozen performance subject"
        );
        assert_eq!(request.model.as_str(), "anthropic/claude-sonnet-4");
        let geometry = p::GeometryV1 { usable_soft: 167000, usable_hard: 200000, absolute_wall: None, derivation: "claude-code/200000 window; soft = 167000 (harness compaction buffer held back from the window)".to_owned(), reserve_accounting: p::ReserveAccounting::NoneDeclared };
        assert_eq!(request.geometry, geometry);
        assert_eq!(request.predecessor_key.as_str(), "d5-perf");
        assert_eq!(request.agent.as_str(), "parent");
        assert_eq!(request.incarnation, 1);
        Ok(p::CapacityResult::Checked {
            estimate: p::CapacityEstimateV1 {
                schema_version: 1,
                body_sha256: self.expected_digest.clone(),
                body_bytes: self.expected_body.len() as u64,
                model: p::ModelId::new("anthropic/claude-sonnet-4").unwrap(),
                geometry_wire: geometry,
                reserve_accounting: p::ReserveAccounting::NoneDeclared,
                estimator: p::CapacityEstimatorIdentity {
                    identity: "mc-tokenizer".to_owned(),
                    version: "scripted-fit-only-not-measured".to_owned(),
                },
                x: 2,
                reserve: p::Known::Known {
                    value: p::ReserveRecord {
                        model: p::ModelId::new("anthropic/claude-sonnet-4").unwrap(),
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

pub struct Workload {
    pub runtime: Arc<thalamus_core::d5_admission::D5Runtime>,
    sent: std::sync::atomic::AtomicU64,
    sequence_base: u64,
    body: Bytes,
    port: u16,
    db: Arc<thalamus_core::MidStore>,
    received: Arc<std::sync::atomic::AtomicUsize>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    _directory: tempfile::TempDir,
}
impl Drop for Workload {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}
impl Workload {
    pub async fn new(messages: usize) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let body = Bytes::from(serde_json::to_vec(&serde_json::json!({"model":"claude-sonnet-4","system":"Primary working directory: /tmp/d5-perf","tools":[],"messages":(0..messages).map(|index| serde_json::json!({"role":if index % 2 == 0 {"user"} else {"assistant"},"content":format!("history-{index:08}: {}", "x".repeat(256))})).collect::<Vec<_>>()})).unwrap());
        let upstream = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let upstream_port = upstream.local_addr().unwrap().port();
        let received = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let actual = Arc::clone(&received);
        let expected = body.clone();
        let upstream_task = tokio::spawn(async move {
            let (stream, _) = upstream.accept().await.unwrap();
            let service =
                hyper::service::service_fn(move |request: Request<hyper::body::Incoming>| {
                    let expected = expected.clone();
                    let actual = Arc::clone(&actual);
                    async move {
                        let bytes = request.into_body().collect().await.unwrap().to_bytes();
                        assert_eq!(bytes, expected);
                        actual.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        Ok::<_, std::convert::Infallible>(
                            Response::builder()
                                .status(201)
                                .body(Full::new(Bytes::from_static(b"byte-honest\0response")))
                                .unwrap(),
                        )
                    }
                });
            hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service)
                .await
                .unwrap();
        });
        let db = Arc::new(
            thalamus_core::MidStore::open(&cortexkit_store::StorageDescriptor {
                module_id: "thalamus".to_owned(),
                storage_namespace: "thalamus".to_owned(),
                isolation: cortexkit_store::Isolation::Module,
                backend: cortexkit_store::StorageBackend::Sqlite {
                    path: directory
                        .path()
                        .join("normal.db")
                        .to_string_lossy()
                        .into_owned(),
                },
            })
            .unwrap(),
        );
        static ALLOCATOR: std::sync::OnceLock<Arc<thalamus_core::IngressAllocator>> =
            std::sync::OnceLock::new();
        let allocator =
            Arc::clone(ALLOCATOR.get_or_init(|| {
                Arc::new(thalamus_core::IngressAllocator::with_boot_id("perf-boot"))
            }));
        let sequence_base = allocator.next_sequence().unwrap() - 1;
        let runtime = Arc::new(thalamus_core::d5_admission::D5Runtime::new(
            thalamus_core::d5_admission::D5Config {
                profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
                store: Arc::clone(&db),
                client: Some(Arc::new(Peer {
                    expected_body: body.clone(),
                    expected_digest: p::Digest::new(format!(
                        "{:x}",
                        <sha2::Sha256 as sha2::Digest>::digest(&body)
                    ))
                    .unwrap(),
                })),
                durable_jobs: thalamus_core::d5_admission::DurableJobGate::new(
                    std::num::NonZeroUsize::new(2).unwrap(),
                ),
            },
        ));
        runtime
            .register_allocator(Arc::clone(&allocator))
            .await
            .unwrap();
        let slot = thalamus_core::empty_pipeline_slot();
        *slot.write().unwrap() = Some(Arc::new(
            thalamus_core::TransformPipeline::new(Box::new(Healthy(Default::default())))
                .with_d5(Arc::clone(&runtime)),
        ));
        let upstream = thalamus_core::Upstream::http_loopback(upstream_port);
        let state = thalamus_core::ProxyState {
            transform_required: true,
            channel2_ledger: Default::default(),
            client: thalamus_core::build_upstream_client(&upstream),
            upstream,
            capture: thalamus_core::CaptureSink::disabled(),
            failure: Arc::new(Mutex::new(thalamus_core::FailureSink::open(
                directory.path().join("failure.json"),
            ))),
            pipeline: slot,
            usage_store: None,
            usage_facts: thalamus_core::usage_facts::empty_usage_fact_slot(),
            usage_fact_stats: Default::default(),
            instance_map: None,
            context_limit_tokens: 167000,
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
            ingress_allocator: allocator,
        };
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        let proxy_task = tokio::spawn(async move {
            thalamus_core::run_listener(listener, state).await.unwrap();
        });
        Self {
            runtime,
            sent: std::sync::atomic::AtomicU64::new(0),
            sequence_base,
            body,
            port,
            db,
            received,
            tasks: vec![upstream_task, proxy_task],
            _directory: directory,
        }
    }
    pub fn body_len(&self) -> usize {
        self.body.len()
    }
    async fn request(&self) -> (hyper::StatusCode, Bytes) {
        self.sent.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let stream = tokio::net::TcpStream::connect(("127.0.0.1", self.port))
            .await
            .unwrap();
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap();
        let task = tokio::spawn(connection);
        let request = Request::builder()
            .method("POST")
            .uri("/v1/messages")
            .header("host", "localhost")
            .header("connection", "close")
            .header("content-type", "application/json")
            .header("x-claude-code-session-id", "d5-perf")
            .header("x-ck-instance", "perf-instance")
            .body(Full::new(self.body.clone()))
            .unwrap();
        let response = sender.send_request(request).await.unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        drop(sender);
        task.abort();
        (status, bytes)
    }

    pub async fn refused_without_publication(&self) {
        let before = thalamus_core::d5_instrument::normal_capture_attempts();
        let (status, bytes) = self.request().await;
        assert_eq!(status, hyper::StatusCode::SERVICE_UNAVAILABLE);
        assert!(std::str::from_utf8(&bytes)
            .unwrap()
            .contains("d5_preservation_unavailable"));
        assert_eq!(self.received.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(
            thalamus_core::d5_instrument::normal_capture_attempts(),
            before
        );
    }

    pub async fn assert_scripted_capacity_rejects_changed_body(&self) {
        let client = Arc::clone(self.runtime.client().unwrap());
        let mut changed = self.body.to_vec();
        changed.push(b' ');
        let request = p::CapacityCheckRequest { predecessor_key: p::SessionKey::new("d5-perf").unwrap(), agent: p::AgentId::new("parent").unwrap(), incarnation: 1, body: p::CapacityBody::Inline { bytes: Bytes::from(changed) }, model: p::ModelId::new("anthropic/claude-sonnet-4").unwrap(), geometry: p::GeometryV1 { usable_soft: 167000, usable_hard: 200000, absolute_wall: None, derivation: "claude-code/200000 window; soft = 167000 (harness compaction buffer held back from the window)".to_owned(), reserve_accounting: p::ReserveAccounting::NoneDeclared } };
        let result = tokio::spawn(async move { client.capacity_check(request).await }).await;
        assert!(
            matches!(result, Err(error) if error.is_panic()),
            "fixture peer must reject bytes other than its preconstructed subject"
        );
        assert_eq!(self.received.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    pub fn no_envelope_published(&self) -> bool {
        let scope = store::EnvelopeScope {
            predecessor_key: p::SessionKey::new("d5-perf").unwrap(),
            agent: p::AgentId::new("parent").unwrap(),
            lineage_id: p::LineageId::new("30000000-0000-4000-8000-000000000001").unwrap(),
            incarnation: 1,
        };
        store::load_latest_envelope(&self.db, &scope)
            .unwrap()
            .is_none()
    }

    pub async fn run(&self) -> p::EnvelopeRecordV1 {
        let (status, bytes) = self.request().await;
        assert_eq!(status, 201);
        assert_eq!(bytes.as_ref(), b"byte-honest\0response");
        assert_eq!(self.received.load(std::sync::atomic::Ordering::SeqCst), 1);
        let scope = store::EnvelopeScope {
            predecessor_key: p::SessionKey::new("d5-perf").unwrap(),
            agent: p::AgentId::new("parent").unwrap(),
            lineage_id: p::LineageId::new("30000000-0000-4000-8000-000000000001").unwrap(),
            incarnation: 1,
        };
        let envelope = store::load_latest_envelope(&self.db, &scope)
            .unwrap()
            .expect("actual production feature must publish before sending");
        assert_eq!(
            envelope.ingress_sequence,
            self.sequence_base + self.sent.load(std::sync::atomic::Ordering::SeqCst)
        );
        use sha2::{Digest as _, Sha256};
        let mut hash = Sha256::new();
        hash.update(25_u32.to_be_bytes());
        hash.update(b"mc.d5.envelope-request.v1");
        hash.update(1_u32.to_be_bytes());
        hash.update((self.body.len() as u64).to_be_bytes());
        hash.update(&self.body);
        assert_eq!(
            envelope.request_sha256.as_str(),
            format!("{:x}", hash.finalize())
        );
        envelope
    }
}
