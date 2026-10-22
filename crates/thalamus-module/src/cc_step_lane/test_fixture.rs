use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{body::Incoming, Request, Response};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};
use thalamus_core::{
    build_upstream_client, default_connection_semaphore, empty_guidance_slot, empty_pipeline_slot,
    empty_reduce_sink_slot, proxy::ProxyState, run_listener, CaptureSink, DecisionLog,
    DeferredCommandStore, FailureSink, IngressAllocator, MidStore, ReduceStats,
    ResponseObservationStore, TransformPipeline, Upstream, UsageStore,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::{Budgets, CommandIntegration, StepLane, StepLaneConfig};
pub(crate) struct Wake;
impl thalamus_core::CommandWakeSink for Wake {
    fn wake(&self, _command_id: &str) {}
}

/// A recording provider. Each request takes the next scripted status (200 when the
/// script is empty) and is recorded whatever it gets.
struct Provider {
    responses: Arc<Mutex<VecDeque<Vec<u8>>>>,
    port: u16,
    bodies: Arc<Mutex<Vec<Vec<u8>>>>,
    headers: Arc<Mutex<Vec<hyper::HeaderMap>>>,
    statuses: Arc<Mutex<VecDeque<u16>>>,
    eof_gate: Arc<Mutex<Option<tokio::sync::oneshot::Receiver<()>>>>,
    reject_connections: Arc<std::sync::atomic::AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

struct GatedProviderBody {
    data: Option<Bytes>,
    eof: tokio::sync::oneshot::Receiver<()>,
}

impl hyper::body::Body for GatedProviderBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Bytes>, Infallible>>> {
        if let Some(data) = self.data.take() {
            return std::task::Poll::Ready(Some(Ok(hyper::body::Frame::data(data))));
        }
        std::future::Future::poll(std::pin::Pin::new(&mut self.eof), cx).map(|_| None)
    }
}

async fn provider() -> Provider {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let headers = Arc::new(Mutex::new(Vec::new()));
    let observed_headers = headers.clone();
    let statuses = Arc::new(Mutex::new(VecDeque::new()));
    let eof_gate = Arc::new(Mutex::new(None));
    let response_gate = Arc::clone(&eof_gate);
    let reject_connections = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reject = Arc::clone(&reject_connections);
    let responses = Arc::new(Mutex::new(VecDeque::new()));
    let response_script = Arc::clone(&responses);
    let (seen, script) = (Arc::clone(&bodies), Arc::clone(&statuses));
    let task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            if reject.load(Ordering::SeqCst) {
                drop(stream);
                continue;
            }
            let (seen, script) = (Arc::clone(&seen), Arc::clone(&script));
            let observed_headers = observed_headers.clone();
            let response_gate = Arc::clone(&response_gate);
            let response_script = Arc::clone(&response_script);
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                    let (seen, script) = (Arc::clone(&seen), Arc::clone(&script));
                    let observed_headers = observed_headers.clone();
                    let response_gate = Arc::clone(&response_gate);
                    let response_script = Arc::clone(&response_script);
                    async move {
                        observed_headers.lock().unwrap().push(req.headers().clone());
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        seen.lock().unwrap().push(body.to_vec());
                        let status = script.lock().unwrap().pop_front().unwrap_or(200);
                        // A plain-text 200 without a content type is not a complete
                        // Anthropic message, even though its HTTP body ends cleanly.
                        const LEGACY_PLAIN_OK: u16 = 0;
                        let legacy_plain_ok = status == LEGACY_PLAIN_OK;
                        let response = if legacy_plain_ok {
                            b"ok".as_slice()
                        } else {
                            concat!(
                                "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_test\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-sonnet-5\",\"content\":[],\"stop_reason\":null,\"stop_sequence\":null,\"usage\":{\"input_tokens\":1,\"output_tokens\":0}}}\n\n",
                                "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
                                "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n",
                                "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
                                "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\",\"stop_sequence\":null},\"usage\":{\"output_tokens\":1}}\n\n",
                                "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
                            ).as_bytes()
                        };
                        let response = response_script
                            .lock()
                            .unwrap()
                            .pop_front()
                            .unwrap_or_else(|| response.to_vec());
                        let eof = response_gate.lock().unwrap().take();
                        let response_body = match eof {
                            Some(eof) => GatedProviderBody {
                                data: Some(Bytes::from(response)),
                                eof,
                            }
                            .boxed(),
                            None => Full::new(Bytes::from(response)).boxed(),
                        };
                        let response =
                            Response::builder().status(if legacy_plain_ok { 200 } else { status });
                        let response = if legacy_plain_ok {
                            response
                        } else {
                            response.header("content-type", "text/event-stream")
                        };
                        Ok::<_, Infallible>(response.body(response_body).unwrap())
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    Provider {
        responses,
        port,
        bodies,
        headers,
        statuses,
        eof_gate,
        reject_connections,
        task,
    }
}

struct Rig {
    plugin_secret: String,
    credentials:
        Arc<std::sync::RwLock<Option<Arc<thalamus_core::upstream_credential::GatewayCredentials>>>>,
    inner: Arc<super::LaneInner>,
    mc: Arc<FakeMc>,
    bus: Arc<FakeBus>,
    mids: Arc<MidStore>,
    usage: UsageStore,
    provider: Provider,
    proxy: tokio::task::JoinHandle<()>,
    port: u16,
    decision_log: DecisionLog,
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.proxy.abort();
        self.provider.task.abort();
    }
}

async fn rig() -> Rig {
    let dir = thalamus_core::test_scratch_dir("async-lane");
    let mc = Arc::new(FakeMc::default());
    let bus = Arc::new(FakeBus::default());
    std::fs::create_dir_all(&dir).unwrap();
    let descriptor = cortexkit_store_types::StorageDescriptor {
        module_id: "thalamus".into(),
        storage_namespace: "thalamus".into(),
        isolation: cortexkit_store_types::Isolation::Module,
        backend: cortexkit_store_types::StorageBackend::Sqlite {
            path: dir.join("store.db").to_string_lossy().into_owned(),
        },
    };
    let mids = Arc::new(MidStore::open(&descriptor).unwrap());
    let commands = Arc::new(DeferredCommandStore::from_shared(mids.shared_store()).unwrap());
    let usage = UsageStore::new();
    let reduce_stats = Arc::new(ReduceStats::default());
    let lane = StepLane::new(StepLaneConfig {
        high_water: crate::high_water::test_handle(&mids.shared_store()),
        transport: Arc::clone(&mc) as Arc<dyn Transport>,
        module_id: "magic-context".into(),
        mids: Arc::clone(&mids),
        usage_store: usage.clone(),
        commands: CommandIntegration {
            commands,
            wake: Arc::new(Wake),
            response_observations: ResponseObservationStore::new(),
        },
        bus: bus.clone(),
        budgets: Budgets { attach: Duration::from_secs(2), cut: Duration::from_millis(250) },
    })
    .unwrap();
    let inner = Arc::clone(&lane.inner);
    let provider = provider().await;
    let upstream = Upstream::http_loopback(provider.port);
    let decision_log = DecisionLog::to_dir(dir.join("decisions"), "test");
    let credentials = Arc::new(std::sync::RwLock::new(None));
    let plugin_auth = thalamus_core::plugin_auth::PluginAuth::create(&dir).unwrap();
    let plugin_secret =
        std::fs::read_to_string(dir.join(thalamus_core::plugin_auth::PLUGIN_SECRET_FILE)).unwrap();
    let guidance = empty_guidance_slot();
    let state = ProxyState {
        plugin_auth,
        credentials: credentials.clone(),
        transform_required: true,
        channel2_ledger: Default::default(),
        upstream: upstream.clone(),
        client: build_upstream_client(&upstream),
        capture: CaptureSink::disabled(),
        failure: Arc::new(Mutex::new(FailureSink::open(dir.join("failure.json")))),
        pipeline: empty_pipeline_slot(),
        usage_store: Some(usage.clone()),
        instance_map: None,
        context_limit_tokens: thalamus_core::proxy::DEFAULT_CONTEXT_LIMIT_TOKENS,
        subagent_parse_miss: Default::default(),
        compaction_seen: Default::default(),
        compaction_observations: Default::default(),
        transcript_reads_before_compaction: Default::default(),
        transcript_reads_after_compaction: Default::default(),
        decision_log: decision_log.clone(),
        context_1m_seen: Default::default(),
        connection_semaphore: default_connection_semaphore(),
        guidance: Arc::clone(&guidance),
        reduce_sink: empty_reduce_sink_slot(),
        reduce_stats: Arc::clone(&reduce_stats),
        ingress_allocator: Arc::new(IngressAllocator::new()),
        codex: thalamus_core::proxy::empty_codex_route_slot(),
    };
    *state.pipeline.write().unwrap() = Some(Arc::new(TransformPipeline::new(Box::new(lane))));
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let proxy = tokio::spawn(async move {
        let _ = run_listener(listener, state).await;
    });
    Rig {
        plugin_secret,
        credentials,
        inner,
        mc,
        bus,
        mids,
        usage,
        provider,
        proxy,
        port,
        decision_log,
    }
}
fn project() -> &'static str {
    static ROOT: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    ROOT.get_or_init(|| std::env::temp_dir().canonicalize().unwrap().to_str().unwrap().to_owned())
}

fn body(messages: &str) -> Vec<u8> {
    let project = project();
    format!(
        r#"{{"model":"claude-sonnet-5","max_tokens":{MAX_TOKENS},"system":[{{"type":"text","text":"Primary working directory: {project}"}}],"messages":{messages}}}"#
    )
    .into_bytes()
}

impl Rig {
    async fn decision_rows(&self, count: usize) -> Vec<Value> {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let rows: Vec<Value> = std::fs::read_to_string(self.decision_log.path().unwrap())
                    .unwrap_or_default()
                    .lines()
                    .filter_map(|line| serde_json::from_str(line).ok())
                    .collect();
                if rows.len() >= count {
                    return rows;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("decision writer drained")
    }
    async fn post_in(&self, session: &str, path: &str, body: &[u8]) -> String {
        let headers = if path.starts_with("/thalamus/v1/") {
            format!("x-thalamus-plugin-secret: {}\r\n", self.plugin_secret)
        } else {
            String::new()
        };
        self.post_as(session, path, body, &headers).await
    }

    async fn post_headers(&self, path: &str, body: &[u8], headers: &str) -> String {
        self.post_as("step-session", path, body, headers).await
    }

    async fn post_as(&self, session: &str, path: &str, body: &[u8], headers: &str) -> String {
        let mut client = TcpStream::connect(("127.0.0.1", self.port)).await.unwrap();
        let head = format!(
            "POST {path} HTTP/1.1\r\nHost: api.anthropic.com\r\n\
             X-Claude-Code-Session-Id: {session}\r\nContent-Type: application/json\r\n\
             {headers}Content-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        client.write_all(head.as_bytes()).await.unwrap();
        client.write_all(body).await.unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(20), client.read_to_end(&mut response))
            .await
            .expect("the proxy answered")
            .unwrap();
        String::from_utf8_lossy(&response).into_owned()
    }

    async fn turn(&self, messages: &str) -> String {
        self.turn_in("step-session", messages).await
    }

    /// A turn of the Claude Code session `session`.
    async fn turn_in(&self, session: &str, messages: &str) -> String {
        let response = self.post_in(session, "/v1/messages", &body(messages)).await;
        // HTTP EOF precedes the detached completion transaction. Ordinary turns need
        // its durable evidence before appending an assistant or reopening the store.
        // Wait only for this turn's newest row, not an earlier deliberately live send.
        let key = self.mids.current_conversation_key(session, None).unwrap();
        if self.inner.ledger.head(&key).unwrap().is_some() {
            let scope = self.inner.ledger.current_scope(project(), &key).unwrap();
            let rows = {
                let held = self.inner.ledger.hold(scope).await.unwrap();
                held.actor().completions().unwrap()
            };
            if let Some(row) = rows.last() {
                // Synthetic and reconciled rows have no live completion writer.
                if super::turn::completion::live_request_ids().contains(&row.request_id) {
                    super::turn::completion::wait_for_terminal(&row.request_id).await;
                }
            }
        }
        response
    }

    async fn sources(&self) -> Vec<thalamus_core::mid::cc_step_state::SourceMessage> {
        let key = self
            .mids
            .current_conversation_key("step-session", None)
            .unwrap();
        let scope = self.inner.ledger.current_scope(project(), &key).unwrap();
        self.inner
            .ledger
            .hold(scope)
            .await
            .unwrap()
            .actor()
            .sources()
            .unwrap()
    }

    async fn cut_record(&self) -> Value {
        let key = self
            .mids
            .current_conversation_key("step-session", None)
            .unwrap();
        let scope = self.inner.ledger.current_scope(project(), &key).unwrap();
        let held = self.inner.ledger.hold(scope).await.unwrap();
        let journal =
            thalamus_core::hook_cut::CutJournal::from_shared(self.mids.shared_store()).unwrap();
        serde_json::to_value(journal.load(&held.actor()).unwrap()).unwrap()
    }


    fn forwarded(&self) -> Vec<Value> {
        self.provider
            .bodies
            .lock()
            .unwrap()
            .iter()
            .map(|body| serde_json::from_slice(body).unwrap())
            .collect()
    }

    fn forwarded_raw(&self) -> Vec<String> {
        self.provider
            .bodies
            .lock()
            .unwrap()
            .iter()
            .map(|body| String::from_utf8(body.clone()).unwrap())
            .collect()
    }
}
