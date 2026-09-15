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
        Self::start_inner(configured, pipeline, None).await
    }

    async fn start_inner(
        configured: bool,
        pipeline: bool,
        override_pipeline: Option<TransformPipeline>,
    ) -> Self {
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
        if let Some(custom) = override_pipeline {
            *pipeline_slot.write().unwrap() = Some(Arc::new(custom));
        } else if pipeline {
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
        let (directory, db) = database();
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
        let receipt: p::ReceiptV1 = serde_json::from_value(serde_json::json!({
            "schema_version":1,"receipt_id":RECEIPT,"attempt_id":"http-attempt","predecessor_key":"http-predecessor","successor_key":null,"lineage_id":"fixture-lineage","owner_key":"http-predecessor","agent":"parent","incarnation":1,
            "aliases":[{"attempt_id":"http-attempt","ticket":ticket}],"F":key.material_fingerprint,"recognition_token":TOKEN,"admission_ticket":ticket,
            "sealed_state":{"P_state_version":1,"projection_key":"fixture-projection","applied_state_hash":"33".repeat(32),"epoch_before":0,"epoch_after":1,"fence_generation":5,"resolve_generation":2},
            "ingress":{"boot_id":"fixture-boot","watermark":0,"sequence_seen":1,"ownership_id":"fixture-owner"},
            "frontiers":{"folded_frontier":null,"first_inherited_ordinal":0,"source_frontier":0,"lineage_anchor":1,"rebase_base":0,"coverage_identity":null,"native_continuation_identity":{"mid":"ccm-1","index":0,"ordinal":1}},"representation":"carry","budget":budget,
            "manifest":{"schema_version":1,"normalization_version":1,"encoding_version":1,"messages":[{"ordinal":0,"native_mid":"ccm-0","native_position":0,"role":"user","blocks":[{"index":0,"kind":"text","predecessor_identity":{"mid":"ccm-0","index":0,"ordinal":0},"provenance":{"kind":"native","attempt_id":"http-attempt","predecessor_key":"http-predecessor","message_position":0},"source":{"len":15,"sha256":SOURCE},"served":{"len":15,"sha256":SERVED},"applied_unit":null,"tool_links":[]}]}]},
            "refs":{"archive_id":"88".repeat(32),"manifest_digest":MANIFEST,"applied_state_hash":"33".repeat(32)},"pending_drops":[],"post_seal_drops":[],"post_redeem":null,"state":"SEALED","refusal":null,"negative":null,"edge":null,"sealed_at":"2026-09-14T00:00:00.000Z","released_at":null,"cancelled_before_delivery":null
        })).unwrap();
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
        store::record_redeem_result(
            &db,
            &key,
            &p::RedeemResult::Redeemed {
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

    #[derive(Clone, Copy)]
    enum Mode {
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
            let (bytes, encoded) = output(&input.body);
            let identities = encoded
                .iter()
                .enumerate()
                .map(|(index, _)| ReturnedIdentity {
                    harness_id: Some(format!("ccm-{index}")),
                    ordinal: Some(index as u64),
                    synthetic: false,
                })
                .collect::<Vec<_>>();
            let returned = capture_returned(&identities, &encoded).unwrap();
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

    struct Peer {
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
        let (_directory, db) = database();
        let body = br#"{ "model":"claude-sonnet-4", "system" : [{"type":"text","text":"Primary working directory: /tmp/project"}], "tools": [ ], "messages":[{"role":"user","content":"earlier"},{"role":"assistant","content":"reply"},{"role":"user","content":"ordinary"}] }"#.to_vec();
        let peer = Arc::new(Peer {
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
            ids.push(record.request_id);
        }
        assert_ne!(ids[0], ids[1]);
        assert_eq!(
            *harness.upstream_bodies.lock().unwrap(),
            vec![body.clone(), body]
        );
        assert_eq!(peer.checks.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn d5_normal_envelope_persistence_cuts_send_zero_provider_bytes() {
        for cut in ["pending", "record", "clear"] {
            let (_directory, db) = database();
            let body = br#"{"model":"claude-sonnet-4","system":"Primary working directory: /tmp/project","tools":[],"messages":[{"role":"user","content":"earlier"},{"role":"user","content":"ordinary"}]}"#.to_vec();
            let peer = Arc::new(Peer {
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
        let (_directory, db, _, proof) = seed();
        let body = request(false, true);
        let peer = Arc::new(Peer {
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
    async fn d5_successor_http_accepts_verified_actual_carry_and_publishes_pass() {
        let (_directory, db, key, proof) = seed();
        let body = input();
        let expected = output(&body).0;
        let peer = Arc::new(Peer {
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
    use thalamus_core::d5_admission::{D5Config, D5Runtime};
    use thalamus_core::d5_protocol as p;
    use thalamus_core::mid::d5_store as store;

    const F: &str = "66fe7e736c94b3b353a2768cb57e811e391395bf2260cdf57878cf09dd8be116";
    const MANIFEST: &str = "c9988784f949c91433d449838e065fc4854bd82c2ae9bc27957cb46112fd8f49";
    const P: &str = "http-preservation-session";

    struct SourceProjection {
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
            let (_, permit) = self.versions.admit(&resolved.conversation_key, 1).await;
            result.conversation_key = Some(resolved.conversation_key.clone());
            result.resolved_conversation_key = Some(resolved.conversation_key);
            result.row_version = Some(1);
            result.send_permit = Some(permit);
            result
        }
        async fn capture_compaction(
            &self,
            body: &[u8],
            identity: &thalamus_core::RequestIdentity,
            jobs: &thalamus_core::d5_admission::DurableJobGate,
        ) -> Result<thalamus_core::transform::D5SourceMaterial, String> {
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

    struct Peer {
        db: Arc<thalamus_core::MidStore>,
        template: p::ReceiptV1,
        receipt: Mutex<Option<p::ReceiptV1>>,
        calls: Mutex<Vec<String>>,
        lose_prepare: std::sync::atomic::AtomicBool,
        released: std::sync::atomic::AtomicBool,
        lose_release: std::sync::atomic::AtomicBool,
        release_ids: Mutex<Vec<p::ReleaseAttemptId>>,
    }
    #[async_trait::async_trait]
    impl p::D5LineageClient for Peer {
        async fn scope_open(
            &self,
            request: p::ScopeRequest,
        ) -> Result<p::ScopeResult, p::D5ClientError> {
            assert_eq!(request.predecessor_key.as_str(), P);
            assert_eq!(request.agent.as_str(), "parent");
            self.calls.lock().unwrap().push("open".to_owned());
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
            assert_eq!(request.predecessor_key.as_str(), P);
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
                p_fence: if released {
                    p::PFence::None
                } else {
                    receipt
                        .as_ref()
                        .map_or(p::PFence::None, |receipt| p::PFence::Sealed {
                            receipt_id: receipt.receipt_id.clone(),
                        })
                },
                fence_generation: if released {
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
                &self.db,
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
            Ok(p::TicketResult::Issued {
                ticket: p::AdmissionTicket {
                    predecessor_key: request.predecessor_key,
                    agent: request.agent,
                    incarnation: request.incarnation,
                    resolve_generation: if self.receipt.lock().unwrap().is_some() {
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
                store::load_attempt_by_key(&self.db, &key)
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
                receipt.refs.as_mut().unwrap().manifest_digest = p::Digest::new(MANIFEST).unwrap();
                receipt
            };
            receipt.aliases.push(p::ReceiptAlias {
                attempt_id: request.attempt_id,
                ticket: request.admission_ticket,
            });
            *slot = Some(receipt.clone());
            drop(slot);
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
        async fn redeem(&self, _: p::RedeemRequest) -> Result<p::RedeemResult, p::D5ClientError> {
            panic!("summary must not speculate a successor")
        }
        async fn release(
            &self,
            request: p::ReleaseRequest,
        ) -> Result<p::ReleaseResult, p::D5ClientError> {
            let records = store::load_owner_recovery_attempts(
                &self.db,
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
                &self.db,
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
        async fn begin(&self, _: p::BeginRequest) -> Result<p::BeginResult, p::D5ClientError> {
            panic!("tiny source stays inline")
        }
        async fn put(&self, _: p::PutRequest) -> Result<p::PutResult, p::D5ClientError> {
            panic!("tiny source stays inline")
        }
        async fn finish(&self, _: p::FinishRequest) -> Result<p::FinishResult, p::D5ClientError> {
            panic!("tiny source stays inline")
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
            _: p::CapacityCheckRequest,
        ) -> Result<p::CapacityResult, p::D5ClientError> {
            panic!("pre-seal summary is not a successor body")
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

    #[tokio::test]
    async fn d5_cancelled_unreplied_seal_releases_with_stable_retry_and_none_fence() {
        for lose_release in [false, true] {
            let (_template_dir, template_db, template_key, _) = super::carry_http::seed();
            let template = store::load_attempt_by_key(&template_db, &template_key)
                .unwrap()
                .unwrap()
                .sealed_receipt
                .unwrap();
            let (_directory, db) = super::carry_http::database();
            let peer = Arc::new(Peer {
                db: Arc::clone(&db),
                template,
                receipt: Mutex::new(None),
                calls: Mutex::new(Vec::new()),
                lose_prepare: std::sync::atomic::AtomicBool::new(true),
                released: std::sync::atomic::AtomicBool::new(false),
                lose_release: std::sync::atomic::AtomicBool::new(lose_release),
                release_ids: Mutex::new(Vec::new()),
            });
            let runtime = Arc::new(D5Runtime::new(D5Config {
                profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
                store: Arc::clone(&db),
                client: Some(peer.clone()),
                durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
            }));
            let pipeline = TransformPipeline::new(Box::new(SourceProjection {
                db: Arc::clone(&db),
                versions: Default::default(),
            }))
            .with_d5(runtime);
            let harness = Harness::start_inner(true, false, Some(pipeline)).await;
            assert_eq!(harness.send(&normal(), &[]).await.0, StatusCode::CREATED);
            let unavailable = harness.send(&summary(), &[]).await;
            assert_unavailable(unavailable.0, &unavailable.1, &unavailable.2);
            let mut resumed = harness.send(&normal(), &[]).await;
            if lose_release {
                assert_unavailable(resumed.0, &resumed.1, &resumed.2);
                resumed = harness.send(&normal(), &[]).await;
            }
            assert_eq!(resumed.0, StatusCode::CREATED);
            assert_eq!(harness.upstream_bodies.lock().unwrap().len(), 2);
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
            let (_template_dir, template_db, template_key, _) = super::carry_http::seed();
            let template = store::load_attempt_by_key(&template_db, &template_key)
                .unwrap()
                .unwrap()
                .sealed_receipt
                .unwrap();
            let (_directory, db) = super::carry_http::database();
            let peer = Arc::new(Peer {
                db: Arc::clone(&db),
                template,
                receipt: Mutex::new(None),
                calls: Mutex::new(Vec::new()),
                lose_prepare: std::sync::atomic::AtomicBool::new(lose_first),
                released: std::sync::atomic::AtomicBool::new(false),
                lose_release: std::sync::atomic::AtomicBool::new(false),
                release_ids: Mutex::new(Vec::new()),
            });
            let runtime = Arc::new(D5Runtime::new(D5Config {
                profile: p::ProfileId::new("claude-code-anthropic").unwrap(),
                store: Arc::clone(&db),
                client: Some(peer.clone()),
                durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
            }));
            let pipeline = TransformPipeline::new(Box::new(SourceProjection {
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
            let text = std::str::from_utf8(&response.2)
                .unwrap()
                .lines()
                .filter_map(|line| line.strip_prefix("data: "))
                .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .find_map(|frame| {
                    frame
                        .get("delta")
                        .and_then(|delta| delta.get("text"))
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_owned)
                })
                .unwrap();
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
