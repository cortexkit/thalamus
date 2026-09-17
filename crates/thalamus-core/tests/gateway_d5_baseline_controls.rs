//! Hermetic observations for the gateway inputs used by the D5 design review.
//!
//! The checked recipe is descriptive evidence from the current gateway. It is not an
//! authorization to preserve behavior that a later design identifies as unsafe.

use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{body::Incoming, Request, Response};
use hyper_util::rt::TokioIo;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    convert::Infallible,
    fmt,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tempfile::TempDir;
use thalamus_core::compaction_observation::CompactionObservations;
use thalamus_core::{
    build_upstream_client, empty_guidance_slot, empty_pipeline_slot, empty_reduce_sink_slot,
    run_listener, validate_anthropic_outbound, CaptureSink, DecisionLog, FailureSink,
    IdentityTransform, IngressAllocator, ProxyState, ReduceStats, Transform, TransformInput,
    TransformPipeline, TransformResult, Upstream, UsageFactStats, UsageStore,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
};

const BASELINE_REFERENCE_SHA: &str = "dfec90b55069f56af040b5c2f27e1f05cc6735a6";
const RECIPE_RELATIVE_PATH: &str =
    "docs/contracts/d5-preservation/fixtures/gateway-baseline-controls.json";
const PROVIDER_REQUEST_ID: &str = "req-synthetic-d5-baseline";
const PROVIDER_BODY: &[u8] = br#"{"type":"message","id":"msg_synthetic_d5_baseline","content":[{"type":"text","text":"synthetic provider response"}]}"#;
const SESSION_ID: &str = "d5-baseline-session";
const INSTANCE_ID: &str = "d5-baseline-instance";
const PROJECT_ROOT: &str = "/workspace/d5-baseline";
const PATH: &str = "/v1/messages";
const RELEVANT_ENV: &[&str] = &[
    "AIPROXY_ANSWER_COMPACTION",
    "AIPROXY_MAX_REQUEST_BODY_BYTES",
    "AIPROXY_UPSTREAM_RESPONSE_HEADER_TIMEOUT_SECS",
    "AIPROXY_MAX_CONCURRENT_CONNECTIONS",
];

#[derive(Debug)]
struct BaselineHarnessError(String);

impl BaselineHarnessError {
    fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for BaselineHarnessError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[derive(Debug)]
struct BaselineAssertionError {
    difference: String,
}

impl fmt::Display for BaselineAssertionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.difference)
    }
}

#[derive(Clone)]
struct CaseSpec {
    id: &'static str,
    body: Value,
    agent_id: Option<&'static str>,
    content_form: &'static str,
    policy_interpretation: &'static str,
    ordinary_provider_shape_control: bool,
}

#[derive(Clone, Debug)]
struct ProviderRequest {
    body: Vec<u8>,
}

#[derive(Debug)]
struct HttpResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

struct RecordingTransform {
    bodies: Arc<Mutex<Vec<Vec<u8>>>>,
}

#[async_trait]
impl Transform for RecordingTransform {
    async fn apply(&self, input: &TransformInput) -> TransformResult {
        self.bodies.lock().unwrap().push(input.body.clone());
        IdentityTransform.apply(input).await
    }
}

fn repository_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn recipe_path() -> PathBuf {
    repository_root().join(RECIPE_RELATIVE_PATH)
}

fn generated_recipe_path() -> PathBuf {
    repository_root()
        .join("target")
        .join("gateway-d5-baseline-controls.json")
}

fn ensure_controlled_environment() -> Result<(), BaselineHarnessError> {
    let present = RELEVANT_ENV
        .iter()
        .filter_map(|name| std::env::var_os(name).map(|value| (*name, value)))
        .map(|(name, value)| format!("{name}={}", value.to_string_lossy()))
        .collect::<Vec<_>>();
    if present.is_empty() {
        Ok(())
    } else {
        Err(BaselineHarnessError::new(format!(
            "gateway-affecting environment must be unset for this recipe: {}",
            present.join(", ")
        )))
    }
}

fn known_compaction_instruction() -> Result<String, BaselineHarnessError> {
    let fixture: Value = serde_json::from_slice(include_bytes!("fixtures/compaction_request.json"))
        .map_err(|error| BaselineHarnessError::new(format!("parse compaction fixture: {error}")))?;
    fixture
        .get("messages")
        .and_then(Value::as_array)
        .and_then(|messages| messages.last())
        .and_then(|message| message.get("content"))
        .and_then(Value::as_array)
        .and_then(|parts| {
            parts.iter().find_map(|part| {
                (part.get("type").and_then(Value::as_str) == Some("text"))
                    .then(|| part.get("text").and_then(Value::as_str))
                    .flatten()
            })
        })
        .map(str::to_string)
        .ok_or_else(|| BaselineHarnessError::new("compaction fixture has no text instruction"))
}

fn required_trailer(instruction: &str) -> Result<&str, BaselineHarnessError> {
    let trailer_line = instruction
        .lines()
        .next_back()
        .ok_or_else(|| BaselineHarnessError::new("fixture instruction has no trailer line"))?;
    let trailer_end = trailer_line
        .find(". ")
        .map(|offset| offset + 1)
        .unwrap_or(trailer_line.len());
    Ok(&trailer_line[..trailer_end])
}

fn top_level_system(subagent: bool) -> Value {
    let billing = if subagent {
        "x-anthropic-billing-header: cc_is_subagent=true; synthetic=true"
    } else {
        "x-anthropic-billing-header: synthetic=true"
    };
    json!([
        {"type": "text", "text": billing},
        {"type": "text", "text": "synthetic assistant instructions"}
    ])
}

fn scoped_messages(last_content: Value, tool_result_turn: bool) -> Value {
    let mut messages = vec![json!({
        "role": "user",
        "content": if tool_result_turn {
            "read a synthetic file"
        } else {
            "earlier synthetic request"
        }
    })];
    messages.push(json!({
        "role": "system",
        "content": [{
            "type": "text",
            "text": format!("synthetic runtime context\nPrimary working directory: {PROJECT_ROOT}")
        }]
    }));
    if tool_result_turn {
        messages.push(json!({
            "role": "assistant",
            "content": [{"type": "tool_use", "id": "toolu_synthetic", "name": "Read", "input": {}}]
        }));
    } else {
        messages.push(json!({"role": "assistant", "content": "earlier synthetic response"}));
    }
    messages.push(json!({"role": "user", "content": last_content}));
    Value::Array(messages)
}

fn request_body(system: Value, messages: Value) -> Value {
    json!({
        "model": "claude-sonnet-synthetic",
        "max_tokens": 32,
        "stream": false,
        "system": system,
        "messages": messages
    })
}

fn case_specs(instruction: &str, trailer: &str) -> Result<Vec<CaseSpec>, BaselineHarnessError> {
    let trailer_offset = instruction.rfind(trailer).ok_or_else(|| {
        BaselineHarnessError::new("fixture instruction does not contain its derived trailer")
    })?;
    let partial = format!(
        "{}{}",
        &instruction[..trailer_offset],
        &instruction[trailer_offset + trailer.len()..]
    );
    let quoted = format!("Quoted compaction instruction follows verbatim:\n\n{instruction}");

    Ok(vec![
        CaseSpec {
            id: "full_instruction_quoted_inside_tool_result",
            body: request_body(
                top_level_system(false),
                scoped_messages(
                    json!([{
                        "type": "tool_result",
                        "tool_use_id": "toolu_synthetic",
                        "content": quoted
                    }]),
                    true,
                ),
            ),
            agent_id: None,
            content_form: "tool_result content string containing a quotation",
            policy_interpretation:
                "classifier miss; an otherwise scoped managed turn reaches the installed transform",
            ordinary_provider_shape_control: true,
        },
        CaseSpec {
            id: "partial_instruction_missing_required_trailer_in_scalar_content",
            body: request_body(
                top_level_system(false),
                scoped_messages(Value::String(partial), false),
            ),
            agent_id: None,
            content_form: "scalar string",
            policy_interpretation:
                "classifier miss; the prefix without the required trailer is an ordinary managed turn",
            ordinary_provider_shape_control: true,
        },
        CaseSpec {
            id: "ordinary_wrapped_subagent_with_invalid_agent_id",
            body: request_body(
                top_level_system(true),
                scoped_messages(Value::String("ordinary synthetic turn".to_string()), false),
            ),
            agent_id: Some("not-hex!"),
            content_form: "scalar string",
            policy_interpretation:
                "configured invalid-agent traffic refuses before transform and provider effects",
            ordinary_provider_shape_control: true,
        },
        CaseSpec {
            id: "ordinary_wrapped_multi_message_request_missing_native_root",
            body: request_body(
                top_level_system(false),
                json!([
                    {"role": "user", "content": "earlier synthetic request"},
                    {"role": "assistant", "content": "earlier synthetic response"},
                    {"role": "user", "content": "ordinary synthetic turn without native root"}
                ]),
            ),
            agent_id: None,
            content_form: "scalar string",
            policy_interpretation:
                "managed-turn fail-closed refusal; no transform or provider invocation",
            ordinary_provider_shape_control: true,
        },
        CaseSpec {
            id: "full_valid_instruction_in_scalar_content",
            body: request_body(
                top_level_system(false),
                scoped_messages(Value::String(instruction.to_string()), false),
            ),
            agent_id: None,
            content_form: "scalar string",
            policy_interpretation:
                "configured summary recognition without preservation capability refuses before provider effects",
            ordinary_provider_shape_control: false,
        },
        CaseSpec {
            id: "full_valid_instruction_in_sole_text_block",
            body: request_body(
                top_level_system(false),
                scoped_messages(
                    json!([{"type": "text", "text": instruction}]),
                    false,
                ),
            ),
            agent_id: None,
            content_form: "array containing exactly one text block",
            policy_interpretation:
                "configured summary recognition without preservation capability refuses before provider effects",
            ordinary_provider_shape_control: false,
        },
    ])
}

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn bytes_record(bytes: &[u8]) -> Value {
    json!({
        "utf8": String::from_utf8_lossy(bytes),
        "byte_length": bytes.len(),
        "sha256": sha256_hex(bytes)
    })
}

fn request_wire(body: &[u8], agent_id: Option<&str>) -> (Vec<(String, String)>, Vec<u8>) {
    let mut headers = vec![
        ("Host".to_string(), "gateway.synthetic.invalid".to_string()),
        ("Content-Type".to_string(), "application/json".to_string()),
        (
            "X-Claude-Code-Session-Id".to_string(),
            SESSION_ID.to_string(),
        ),
        ("X-Ck-Instance".to_string(), INSTANCE_ID.to_string()),
    ];
    if let Some(agent_id) = agent_id {
        headers.push(("X-Claude-Code-Agent-Id".to_string(), agent_id.to_string()));
    }
    headers.extend([
        ("Content-Length".to_string(), body.len().to_string()),
        ("Connection".to_string(), "close".to_string()),
    ]);

    let mut wire = format!("POST {PATH} HTTP/1.1\r\n").into_bytes();
    for (name, value) in &headers {
        wire.extend_from_slice(name.as_bytes());
        wire.extend_from_slice(b": ");
        wire.extend_from_slice(value.as_bytes());
        wire.extend_from_slice(b"\r\n");
    }
    wire.extend_from_slice(b"\r\n");
    wire.extend_from_slice(body);
    (headers, wire)
}

async fn spawn_provider(
    calls: Arc<AtomicUsize>,
    requests: Arc<Mutex<Vec<ProviderRequest>>>,
) -> Result<(u16, tokio::task::JoinHandle<()>), BaselineHarnessError> {
    let listener = TcpListener::bind(("127.0.0.1", 0))
        .await
        .map_err(|error| BaselineHarnessError::new(format!("bind fake provider: {error}")))?;
    let port = listener
        .local_addr()
        .map_err(|error| BaselineHarnessError::new(format!("read fake provider address: {error}")))?
        .port();
    let task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let calls = Arc::clone(&calls);
            let requests = Arc::clone(&requests);
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                    let calls = Arc::clone(&calls);
                    let requests = Arc::clone(&requests);
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        let body = req.into_body().collect().await.unwrap().to_bytes().to_vec();
                        requests.lock().unwrap().push(ProviderRequest { body });
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(200)
                                .header("content-type", "application/json")
                                .header("request-id", PROVIDER_REQUEST_ID)
                                .header("x-baseline-provider", "synthetic-loopback-v1")
                                .body(Full::new(Bytes::from_static(PROVIDER_BODY)))
                                .unwrap(),
                        )
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    Ok((port, task))
}

async fn spawn_proxy(
    upstream_port: u16,
    transform_bodies: Arc<Mutex<Vec<Vec<u8>>>>,
) -> Result<
    (
        u16,
        tokio::task::JoinHandle<()>,
        Arc<Mutex<FailureSink>>,
        UsageStore,
        CompactionObservations,
        Arc<AtomicU64>,
        TempDir,
    ),
    BaselineHarnessError,
> {
    let listener = TcpListener::bind(("127.0.0.1", 0))
        .await
        .map_err(|error| BaselineHarnessError::new(format!("bind proxy: {error}")))?;
    let port = listener
        .local_addr()
        .map_err(|error| BaselineHarnessError::new(format!("read proxy address: {error}")))?
        .port();
    let state_dir = TempDir::new().map_err(|error| {
        BaselineHarnessError::new(format!(
            "create pristine temporary state directory: {error}"
        ))
    })?;

    let upstream = Upstream::http_loopback(upstream_port);
    let pipeline = empty_pipeline_slot();
    *pipeline.write().unwrap() = Some(Arc::new(TransformPipeline::new(Box::new(
        RecordingTransform {
            bodies: transform_bodies,
        },
    ))));
    let failure = Arc::new(Mutex::new(FailureSink::open(
        state_dir.path().join("failure.json"),
    )));
    let usage_store = UsageStore::new();
    let observations = CompactionObservations::new();
    let compaction_seen = Arc::new(AtomicU64::new(0));
    let state = ProxyState {
        upstream: upstream.clone(),
        client: build_upstream_client(&upstream),
        capture: CaptureSink::disabled(),
        failure: Arc::clone(&failure),
        pipeline,
        transform_required: true,
        usage_store: Some(usage_store.clone()),
        usage_facts: thalamus_core::empty_usage_fact_slot(),
        usage_fact_stats: Arc::new(UsageFactStats::default()),
        instance_map: None,
        channel2_ledger: Default::default(),
        context_limit_tokens: thalamus_core::proxy::DEFAULT_CONTEXT_LIMIT_TOKENS,
        subagent_parse_miss: Arc::new(AtomicU64::new(0)),
        compaction_seen: Arc::clone(&compaction_seen),
        compaction_answered: Arc::new(AtomicU64::new(0)),
        compaction_observations: observations.clone(),
        transcript_reads_before_compaction: Arc::new(AtomicU64::new(0)),
        transcript_reads_after_compaction: Arc::new(AtomicU64::new(0)),
        decision_log: DecisionLog::disabled(),
        context_1m_seen: Arc::new(AtomicU64::new(0)),
        connection_semaphore: Arc::new(Semaphore::new(8)),
        guidance: empty_guidance_slot(),
        reduce_sink: empty_reduce_sink_slot(),
        reduce_stats: Arc::new(ReduceStats::default()),
        ingress_allocator: Arc::new(IngressAllocator::with_boot_id("d5-baseline-test")),
    };
    let task = tokio::spawn(async move {
        let _ = run_listener(listener, state).await;
    });
    Ok((
        port,
        task,
        failure,
        usage_store,
        observations,
        compaction_seen,
        state_dir,
    ))
}

async fn send_request(proxy_port: u16, wire: &[u8]) -> Result<HttpResponse, BaselineHarnessError> {
    let mut stream = TcpStream::connect(("127.0.0.1", proxy_port))
        .await
        .map_err(|error| BaselineHarnessError::new(format!("connect to proxy: {error}")))?;
    stream
        .write_all(wire)
        .await
        .map_err(|error| BaselineHarnessError::new(format!("write request: {error}")))?;
    stream
        .flush()
        .await
        .map_err(|error| BaselineHarnessError::new(format!("flush request: {error}")))?;
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut response))
        .await
        .map_err(|_| BaselineHarnessError::new("gateway response timed out"))?
        .map_err(|error| BaselineHarnessError::new(format!("read gateway response: {error}")))?;
    parse_http_response(&response)
}

fn parse_http_response(response: &[u8]) -> Result<HttpResponse, BaselineHarnessError> {
    let split = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or_else(|| BaselineHarnessError::new("gateway response has no header terminator"))?;
    let head = std::str::from_utf8(&response[..split]).map_err(|error| {
        BaselineHarnessError::new(format!("response headers are not utf8: {error}"))
    })?;
    let mut lines = head.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| BaselineHarnessError::new("gateway response has no status line"))?;
    let status = status_line
        .split_ascii_whitespace()
        .nth(1)
        .ok_or_else(|| BaselineHarnessError::new("gateway response status line has no code"))?
        .parse::<u16>()
        .map_err(|error| BaselineHarnessError::new(format!("parse response status: {error}")))?;
    let headers = lines
        .map(|line| {
            let (name, value) = line.split_once(':').ok_or_else(|| {
                BaselineHarnessError::new(format!("malformed response header: {line}"))
            })?;
            Ok((name.to_ascii_lowercase(), value.trim().to_string()))
        })
        .collect::<Result<Vec<_>, BaselineHarnessError>>()?;
    let raw_body = &response[split + 4..];
    let chunked = headers
        .iter()
        .any(|(name, value)| name == "transfer-encoding" && value.eq_ignore_ascii_case("chunked"));
    let body = if chunked {
        dechunk(raw_body)?
    } else {
        raw_body.to_vec()
    };
    Ok(HttpResponse {
        status,
        headers,
        body,
    })
}

fn dechunk(mut bytes: &[u8]) -> Result<Vec<u8>, BaselineHarnessError> {
    let mut decoded = Vec::new();
    loop {
        let line_end = bytes
            .windows(2)
            .position(|window| window == b"\r\n")
            .ok_or_else(|| BaselineHarnessError::new("chunked response has no size terminator"))?;
        let size_text = std::str::from_utf8(&bytes[..line_end]).map_err(|error| {
            BaselineHarnessError::new(format!("chunk size is not utf8: {error}"))
        })?;
        let size = usize::from_str_radix(size_text.split(';').next().unwrap_or(""), 16)
            .map_err(|error| BaselineHarnessError::new(format!("parse chunk size: {error}")))?;
        bytes = &bytes[line_end + 2..];
        if size == 0 {
            return Ok(decoded);
        }
        if bytes.len() < size + 2 || &bytes[size..size + 2] != b"\r\n" {
            return Err(BaselineHarnessError::new("chunked response is truncated"));
        }
        decoded.extend_from_slice(&bytes[..size]);
        bytes = &bytes[size + 2..];
    }
}

fn selected_response_headers(headers: &[(String, String)]) -> Value {
    let mut selected = Map::new();
    for wanted in ["content-type", "request-id", "x-baseline-provider"] {
        if let Some((_, value)) = headers.iter().find(|(name, _)| name == wanted) {
            selected.insert(wanted.to_string(), Value::String(value.clone()));
        }
    }
    Value::Object(selected)
}

async fn observe_case(spec: CaseSpec) -> Result<Value, BaselineHarnessError> {
    let body = serde_json::to_vec(&spec.body)
        .map_err(|error| BaselineHarnessError::new(format!("serialize {}: {error}", spec.id)))?;
    let parsed_body: Value = serde_json::from_slice(&body)
        .map_err(|error| BaselineHarnessError::new(format!("parse {} body: {error}", spec.id)))?;
    let classifier_accepted = thalamus_core::compaction::is_compaction_request(&parsed_body);
    validate_anthropic_outbound(&body).map_err(|error| {
        BaselineHarnessError::new(format!("{} is not provider-valid: {error}", spec.id))
    })?;
    let (headers, wire) = request_wire(&body, spec.agent_id);

    let provider_calls = Arc::new(AtomicUsize::new(0));
    let provider_requests = Arc::new(Mutex::new(Vec::new()));
    let (provider_port, provider_task) =
        spawn_provider(Arc::clone(&provider_calls), Arc::clone(&provider_requests)).await?;
    let transform_bodies = Arc::new(Mutex::new(Vec::new()));
    let (proxy_port, proxy_task, failure, usage_store, observations, compaction_seen, _state_dir) =
        spawn_proxy(provider_port, Arc::clone(&transform_bodies)).await?;

    let response = send_request(proxy_port, &wire).await;
    proxy_task.abort();
    provider_task.abort();
    let _ = proxy_task.await;
    let _ = provider_task.await;
    let response = response?;

    let provider_records = provider_requests.lock().unwrap().clone();
    let transform_records = transform_bodies.lock().unwrap().clone();
    let provider_count = provider_calls.load(Ordering::SeqCst);
    if provider_count != provider_records.len() {
        return Err(BaselineHarnessError::new(format!(
            "{} provider counter ({provider_count}) disagrees with body recorder ({})",
            spec.id,
            provider_records.len()
        )));
    }
    if provider_records
        .iter()
        .any(|record| record.body.as_slice() != body.as_slice())
    {
        return Err(BaselineHarnessError::new(format!(
            "{} provider recorder observed non-request bytes",
            spec.id
        )));
    }
    if transform_records
        .iter()
        .any(|record| record.as_slice() != body.as_slice())
    {
        return Err(BaselineHarnessError::new(format!(
            "{} transform recorder observed non-request bytes",
            spec.id
        )));
    }
    if !usage_store.is_empty() {
        return Err(BaselineHarnessError::new(format!(
            "{} populated the explicitly empty usage store",
            spec.id
        )));
    }

    let failure_state = failure.lock().unwrap().state().clone();
    let pending_observation = observations.would_claim(SESSION_ID, None, u64::MAX);

    Ok(json!({
        "id": spec.id,
        "content_form": spec.content_form,
        "request": {
            "method": "POST",
            "path": PATH,
            "headers_in_wire_order": headers.into_iter().map(|(name, value)| json!({"name": name, "value": value})).collect::<Vec<_>>(),
            "body": bytes_record(&body),
            "http1_wire": bytes_record(&wire)
        },
        "classifier_accepted": classifier_accepted,
        "gateway_response": {
            "status": response.status,
            "selected_headers": selected_response_headers(&response.headers),
            "body": bytes_record(&response.body)
        },
        "invocations": {
            "transform": transform_records.len(),
            "provider": provider_count
        },
        "instrumented_input_hashes": {
            "transform": transform_records.iter().map(|bytes| sha256_hex(bytes)).collect::<Vec<_>>(),
            "provider": provider_records.iter().map(|record| sha256_hex(&record.body)).collect::<Vec<_>>()
        },
        "state_after": {
            "usage_store_entries": usage_store.len(),
            "compaction_seen": compaction_seen.load(Ordering::SeqCst),
            "compaction_observation_pending_for_parent": pending_observation,
            "failure_count": failure_state.failure_count,
            "last_error": failure_state.last_error
        },
        "provider_shape_validation": if spec.ordinary_provider_shape_control {
            "accepted by validate_anthropic_outbound; independently asserted"
        } else {
            "accepted by validate_anthropic_outbound; classifier-positive control"
        },
        "policy_interpretation": spec.policy_interpretation
    }))
}

async fn observe_all() -> Result<Value, BaselineHarnessError> {
    ensure_controlled_environment()?;
    let instruction = known_compaction_instruction()?;
    let prefix = instruction
        .lines()
        .next()
        .ok_or_else(|| BaselineHarnessError::new("fixture instruction has no prefix line"))?;
    let trailer = required_trailer(&instruction)?;
    let mut cases = Vec::new();
    for spec in case_specs(&instruction, trailer)? {
        cases.push(observe_case(spec).await?);
    }

    let transform_counts = cases
        .iter()
        .filter_map(|case| {
            case.pointer("/invocations/transform")
                .and_then(Value::as_u64)
        })
        .collect::<BTreeSet<_>>();
    let provider_counts = cases
        .iter()
        .filter_map(|case| {
            case.pointer("/invocations/provider")
                .and_then(Value::as_u64)
        })
        .collect::<BTreeSet<_>>();
    if transform_counts != BTreeSet::from([0, 1]) || provider_counts != BTreeSet::from([0, 1]) {
        return Err(BaselineHarnessError::new(format!(
            "instrumentation controls did not exercise both zero and one calls: transform={transform_counts:?}, provider={provider_counts:?}"
        )));
    }

    let unset_environment = RELEVANT_ENV
        .iter()
        .map(|name| ((*name).to_string(), Value::String("unset".to_string())))
        .collect::<Map<String, Value>>();
    Ok(json!({
        "schema_version": 1,
        "baseline_reference_sha": BASELINE_REFERENCE_SHA,
        "baseline_reference_meaning": "historical comparison reference supplied for this review; regenerated observations execute the current checkout and do not claim this SHA as their provenance",
        "scope": "sanitized synthetic observations from the current core gateway; not desired-policy invariants",
        "marker_source": {
            "classifier": "crates/thalamus-core/src/compaction.rs::is_compaction_request",
            "fixture": "crates/thalamus-core/tests/fixtures/compaction_request.json",
            "derived_prefix": prefix,
            "derived_required_trailer": trailer,
            "full_instruction": bytes_record(instruction.as_bytes())
        },
        "harness": {
            "transport": "real HTTP/1.1 over OS-assigned 127.0.0.1 TCP ports for both client-to-gateway and gateway-to-provider legs",
            "environment": unset_environment,
            "proxy_configuration": {
                "endpoint": "POST /v1/messages",
                "transform_required": true,
                "pipeline": "installed RecordingTransform delegating deterministically to IdentityTransform",
                "context_limit_tokens": thalamus_core::proxy::DEFAULT_CONTEXT_LIMIT_TOKENS,
                "connection_semaphore_permits": 8,
                "capture_sink": "disabled",
                "upstream": "http://127.0.0.1:<OS-assigned-port>",
                "answer_compaction_locally": false
            },
            "initial_state_and_guidance": {
                "usage_store": "present and empty; no seeded entries",
                "compaction_observations": "present and empty; no seeded entries",
                "usage_fact_store": "absent",
                "instance_map": "absent",
                "channel2_ledger": "default empty",
                "decision_log": "disabled",
                "guidance_slot": "empty; no guidance provider and no blocks",
                "reduce_sink": "empty",
                "failure_sink": "new tempfile::TempDir path with pristine state and automatic cleanup"
            },
            "fake_provider_response": {
                "status": 200,
                "headers": [
                    {"name": "content-type", "value": "application/json"},
                    {"name": "request-id", "value": PROVIDER_REQUEST_ID},
                    {"name": "x-baseline-provider", "value": "synthetic-loopback-v1"}
                ],
                "body": bytes_record(PROVIDER_BODY),
                "identity": {
                    "request_id": PROVIDER_REQUEST_ID,
                    "message_id": "msg_synthetic_d5_baseline"
                }
            }
        },
        "cases": cases
    }))
}

fn read_checked_recipe() -> Result<Value, BaselineHarnessError> {
    let path = recipe_path();
    let bytes = std::fs::read(&path).map_err(|error| {
        BaselineHarnessError::new(format!("read checked recipe {}: {error}", path.display()))
    })?;
    serde_json::from_slice(&bytes).map_err(|error| {
        BaselineHarnessError::new(format!("parse checked recipe {}: {error}", path.display()))
    })
}

fn concise(value: Option<&Value>) -> String {
    let mut rendered = value
        .map(|value| serde_json::to_string(value).unwrap_or_else(|_| "<json error>".to_string()))
        .unwrap_or_else(|| "<missing>".to_string());
    if rendered.len() > 180 {
        rendered.truncate(177);
        rendered.push_str("...");
    }
    rendered
}

fn first_difference(expected: &Value, actual: &Value, path: &str) -> Option<String> {
    match (expected, actual) {
        (Value::Object(expected), Value::Object(actual)) => {
            let keys = expected
                .keys()
                .chain(actual.keys())
                .cloned()
                .collect::<BTreeSet<_>>();
            for key in keys {
                let child_path = format!("{path}/{key}");
                match (expected.get(&key), actual.get(&key)) {
                    (Some(expected), Some(actual)) => {
                        if let Some(difference) = first_difference(expected, actual, &child_path) {
                            return Some(difference);
                        }
                    }
                    (expected, actual) => {
                        return Some(format!(
                            "{child_path}: expected {}, observed {}",
                            concise(expected),
                            concise(actual)
                        ));
                    }
                }
            }
            None
        }
        (Value::Array(expected), Value::Array(actual)) => {
            if expected.len() != actual.len() {
                return Some(format!(
                    "{path}: expected array length {}, observed {}",
                    expected.len(),
                    actual.len()
                ));
            }
            for (index, (expected, actual)) in expected.iter().zip(actual).enumerate() {
                if let Some(difference) =
                    first_difference(expected, actual, &format!("{path}/{index}"))
                {
                    return Some(difference);
                }
            }
            None
        }
        _ if expected == actual => None,
        _ => Some(format!(
            "{path}: expected {}, observed {}",
            concise(Some(expected)),
            concise(Some(actual))
        )),
    }
}

fn assert_recipe(expected: &Value, observed: &Value) -> Result<(), BaselineAssertionError> {
    match first_difference(expected, observed, "$") {
        Some(difference) => Err(BaselineAssertionError { difference }),
        None => Ok(()),
    }
}

#[test]
fn ordinary_fixture_bodies_pass_provider_shape_validation() {
    let instruction = known_compaction_instruction()
        .unwrap_or_else(|error| panic!("BASELINE HARNESS ERROR: {error}"));
    let trailer = required_trailer(&instruction)
        .unwrap_or_else(|error| panic!("BASELINE HARNESS ERROR: {error}"));
    for spec in case_specs(&instruction, trailer)
        .unwrap_or_else(|error| panic!("BASELINE HARNESS ERROR: {error}"))
        .into_iter()
        .filter(|spec| spec.ordinary_provider_shape_control)
    {
        let body = serde_json::to_vec(&spec.body).unwrap_or_else(|error| {
            panic!("BASELINE HARNESS ERROR: serialize {}: {error}", spec.id)
        });
        assert!(
            !thalamus_core::compaction::is_compaction_request(&spec.body),
            "{} was labeled ordinary but the classifier accepted it",
            spec.id
        );
        validate_anthropic_outbound(&body)
            .unwrap_or_else(|error| panic!("{} is not provider-valid: {error}", spec.id));
    }
}

#[tokio::test]
async fn gateway_d5_baseline_controls_match_checked_recipes() {
    let observed = observe_all()
        .await
        .unwrap_or_else(|error| panic!("BASELINE HARNESS ERROR: {error}"));
    let mut expected =
        read_checked_recipe().unwrap_or_else(|error| panic!("BASELINE HARNESS ERROR: {error}"));
    // The checked recipe preserves the historical invalid-agent bypass as evidence.
    // Explicitly superseded invalid-agent and unavailable-summary outcomes use the
    // independent refusal literal instead of provider success, with zero effects.
    let literal_fixture: Value = serde_json::from_str(include_str!(
        "../../../e2e/fixtures/d5-preservation-refusal-envelopes.json"
    ))
    .unwrap();
    let literal = literal_fixture["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["code"] == "d5_preservation_unavailable")
        .unwrap();
    let invalid = expected["cases"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|case| case["id"] == "ordinary_wrapped_subagent_with_invalid_agent_id")
        .unwrap();
    assert_eq!(
        invalid["invocations"]["provider"], 1,
        "historical recipe must still record the original bypass"
    );
    invalid["gateway_response"] = json!({
        "status": 503,
        "selected_headers": { "content-type": "application/json" },
        "body": bytes_record(literal["body_utf8"].as_str().unwrap().as_bytes()),
    });
    invalid["invocations"] = json!({ "transform": 0, "provider": 0 });
    invalid["instrumented_input_hashes"] = json!({ "transform": [], "provider": [] });
    invalid["policy_interpretation"] =
        json!("configured invalid-agent traffic refuses before transform and provider effects");
    for id in [
        "full_valid_instruction_in_scalar_content",
        "full_valid_instruction_in_sole_text_block",
    ] {
        let summary = expected["cases"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|case| case["id"] == id)
            .unwrap();
        assert_eq!(
            summary["invocations"]["provider"], 1,
            "historical recipe must retain provider-summary behavior"
        );
        summary["gateway_response"] = json!({ "status": 503, "selected_headers": {"content-type":"application/json"}, "body": bytes_record(literal["body_utf8"].as_str().unwrap().as_bytes()) });
        summary["invocations"] = json!({"transform":0,"provider":0});
        summary["instrumented_input_hashes"] = json!({"transform":[],"provider":[]});
        summary["state_after"]["compaction_observation_pending_for_parent"] = json!(false);
        summary["policy_interpretation"] = json!("configured summary recognition without preservation capability refuses before provider effects");
    }
    // This pre-dispatch refusal remains unsent, but the historical integrity and
    // retry guarantees were not established by that failure. Keep its effect counts.
    let scope_miss = expected["cases"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|case| case["id"] == "ordinary_wrapped_multi_message_request_missing_native_root")
        .unwrap();
    assert!(scope_miss["gateway_response"]["body"]["utf8"]
        .as_str()
        .unwrap()
        .contains("Your conversation is intact"));
    scope_miss["gateway_response"]["body"] = bytes_record(br#"{"error":{"message":"Context management is unavailable, so this turn was not sent. Retry later. (project scope missing or ambiguous)","type":"overloaded_error"},"type":"error"}"#);
    assert_recipe(&expected, &observed)
        .unwrap_or_else(|error| panic!("BASELINE ASSERTION FAILED: {error}"));
}

#[test]
fn recipe_assertion_negative_control_rejects_provider_count_drift() {
    let expected =
        read_checked_recipe().unwrap_or_else(|error| panic!("BASELINE HARNESS ERROR: {error}"));
    let mut changed = expected.clone();
    changed["cases"][0]["invocations"]["provider"] = json!(999);
    let error = assert_recipe(&expected, &changed)
        .expect_err("the negative control changed a pinned invocation count");
    assert!(
        error.difference.contains("/invocations/provider"),
        "negative control failed for an unrelated field: {error}"
    );
}

#[tokio::test]
#[ignore = "writes a regenerated synthetic recipe under target/ for intentional review"]
async fn regenerate_gateway_d5_baseline_controls_under_target() {
    let observed = observe_all()
        .await
        .unwrap_or_else(|error| panic!("BASELINE HARNESS ERROR: {error}"));
    let path = generated_recipe_path();
    std::fs::create_dir_all(path.parent().unwrap())
        .unwrap_or_else(|error| panic!("BASELINE HARNESS ERROR: create target directory: {error}"));
    let mut bytes = serde_json::to_vec_pretty(&observed)
        .unwrap_or_else(|error| panic!("BASELINE HARNESS ERROR: serialize recipe: {error}"));
    bytes.push(b'\n');
    std::fs::write(&path, bytes).unwrap_or_else(|error| {
        panic!("BASELINE HARNESS ERROR: write {}: {error}", path.display())
    });
    println!("wrote {}", path.display());
}
