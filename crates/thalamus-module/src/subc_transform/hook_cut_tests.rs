//! A compaction cut end to end through the transform, on real Claude Code bytes.
//!
//! The fixtures are the `messages` arrays of three consecutive requests captured live on
//! Claude Code 2.1.282 (`tests/fixtures/hook_cut/`): 13659 is the last request before a
//! hook cut, 13660 the first after it and 13661 the one after that. The probe that made
//! the cut used its own boundary text; the tests put the gateway's boundary in its place,
//! which is the only byte they change. Everything kept is exactly as Claude Code sent it,
//! including the message that was newest before the cut and came back in string form
//! instead of block form.

use super::*;
use std::sync::atomic::AtomicU64;
use std::sync::Mutex;

use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use thalamus_core::hook_cut::{
    CompactionCutService, CutRequest, CutResponse, FoldBoundary, FoldBoundarySource, HookMessage,
};

const PRE_CUT: &str = include_str!("../../tests/fixtures/hook_cut/13659.json");
const FIRST_AFTER: &str = include_str!("../../tests/fixtures/hook_cut/13660.json");
const SECOND_AFTER: &str = include_str!("../../tests/fixtures/hook_cut/13661.json");
/// The probe's boundary message as it appears in the post-cut captures.
const PROBE_BOUNDARY: &str =
    "\"[thalamus probe] 9 earlier messages were folded and are not shown here.\"";
const SESSION: &str = "hook-cut-session";

/// Stands in for Magic Context: returns every submitted message unchanged and records
/// each request exactly as it crossed the wire.
struct EchoConsumer {
    seen: Mutex<Vec<serde_json::Value>>,
    row_version: AtomicU64,
}

#[async_trait]
impl TransformConsumer for EchoConsumer {
    async fn call(
        &self,
        _target: RouteTarget,
        _bind: BindIdentity,
        body: Vec<u8>,
        _options: CallOptions,
    ) -> Result<Vec<u8>, CallError> {
        let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
        self.seen.lock().unwrap().push(request.clone());
        let ck: Vec<serde_json::Value> = request["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["ck"].clone())
            .collect();
        let row_version = self.row_version.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(serde_json::to_vec(&serde_json::json!({
            "status": "ok",
            "row_version": row_version,
            "surface_state": "inactive",
            "full_array_fingerprint": request["full_array_fingerprint"],
            "ck_messages": ck,
        }))
        .unwrap())
    }
}

struct NoWake;

impl CommandWakeSink for NoWake {
    fn wake(&self, _command_id: &str) {}
}

/// Answers the fold boundary with whatever the test set last.
struct SetBoundary(Mutex<Option<FoldBoundary>>);

#[async_trait]
impl FoldBoundarySource for SetBoundary {
    async fn fold_boundary(
        &self,
        _conversation_key: &str,
        _project_root: Option<&str>,
    ) -> Result<FoldBoundary, String> {
        self.0
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| "no boundary set".to_string())
    }
}

struct Harness {
    transform: SubcTransform,
    consumer: Arc<EchoConsumer>,
    mids: Arc<MidStore>,
    cuts: CompactionCutService,
    boundary: Arc<SetBoundary>,
}

fn harness(label: &str) -> Harness {
    let path = thalamus_core::test_scratch_dir(&format!("hook-cut-{label}"));
    let shared = Arc::new(
        cortexkit_store::open_sqlite(&StorageDescriptor {
            module_id: "thalamus".into(),
            storage_namespace: format!("hook-cut-{label}"),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: path.to_string_lossy().into_owned(),
            },
        })
        .unwrap(),
    );
    let mids = Arc::new(MidStore::from_shared(Arc::clone(&shared)).unwrap());
    let commands = Arc::new(DeferredCommandStore::from_shared(shared).unwrap());
    let consumer = Arc::new(EchoConsumer {
        seen: Mutex::new(Vec::new()),
        row_version: AtomicU64::new(0),
    });
    let alignments = WireAlignments::new();
    let boundary = Arc::new(SetBoundary(Mutex::new(None)));
    let cuts = CompactionCutService::new(
        Arc::clone(&mids),
        Arc::clone(&boundary) as Arc<dyn FoldBoundarySource>,
        alignments.clone(),
    );
    let transform = SubcTransform {
        consumer: Arc::clone(&consumer) as Arc<dyn TransformConsumer>,
        module_id: "mock-transform".into(),
        call_opts: CallOptions::default(),
        mids: Arc::clone(&mids),
        usage_store: UsageStore::new(),
        row_versions: RowVersionTracker::default(),
        deadline_stats: Arc::new(DeadlineStats::default()),
        ttl_stats: Arc::new(TtlStats::default()),
        commands,
        command_wake: Arc::new(NoWake),
        response_observations: ResponseObservationStore::new(),
        response_dump_dir: None,
        compaction_observations: None,
        descent_edges: None,
        alignments: Some(alignments),
        test_budget: Some(Duration::from_secs(10)),
    };
    Harness {
        transform,
        consumer,
        mids,
        cuts,
        boundary,
    }
}

fn input(body: &str, agent: Option<&str>) -> TransformInput {
    let parsed: serde_json::Value = serde_json::from_str(body).unwrap();
    TransformInput {
        mid_turn: false,
        body: body.as_bytes().to_vec(),
        wire_message_count: parsed["messages"].as_array().unwrap().len(),
        session_id: SESSION.into(),
        agent_id: agent.map(str::to_string),
        project_root: Some("/tmp/hook-cut-fixture".into()),
        guidance_hash16: "0".into(),
        tool_present: false,
        extended_cache_ttl_offered: true,
        request_stamp: None,
        instance_token: None,
        instance_map: None,
        channel2_ledger: None,
        geometry: thalamus_core::proxy::geometry_for_request(
            thalamus_core::proxy::DEFAULT_CONTEXT_LIMIT_TOKENS,
            &[],
        ),
    }
}

/// Claude Code's transcript entries for wire messages, as its hook hands them over:
/// one entry per text, thinking or tool block, tool results grouped per message, and no
/// entries for the system reminders it injects.
fn transcript(messages: &[serde_json::Value]) -> Vec<HookMessage> {
    let entry = |role: &str, text: &str, calls: Vec<String>, results: Vec<String>| HookMessage {
        role: role.to_string(),
        text: text.to_string(),
        tool_use_ids: calls,
        tool_result_ids: results,
    };
    let mut out = Vec::new();
    for message in messages {
        let role = message["role"].as_str().unwrap();
        if role == "system" {
            continue;
        }
        match &message["content"] {
            serde_json::Value::String(text) => out.push(entry(role, text, vec![], vec![])),
            serde_json::Value::Array(blocks) => {
                let results: Vec<String> = blocks
                    .iter()
                    .filter(|b| b["type"] == "tool_result")
                    .map(|b| b["tool_use_id"].as_str().unwrap().to_string())
                    .collect();
                if !results.is_empty() {
                    out.push(entry(role, "", vec![], results));
                }
                for block in blocks {
                    match block["type"].as_str().unwrap() {
                        "text" => {
                            let text = block["text"].as_str().unwrap();
                            if !text.starts_with("<system-reminder>") {
                                out.push(entry(role, text, vec![], vec![]));
                            }
                        }
                        "thinking" => out.push(entry(role, "", vec![], vec![])),
                        "tool_use" => out.push(entry(
                            role,
                            "",
                            vec![block["id"].as_str().unwrap().to_string()],
                            vec![],
                        )),
                        _ => {}
                    }
                }
            }
            other => panic!("unexpected content {other}"),
        }
    }
    out
}

fn wire_messages(body: &str) -> Vec<serde_json::Value> {
    serde_json::from_str::<serde_json::Value>(body).unwrap()["messages"]
        .as_array()
        .unwrap()
        .clone()
}

fn mids_of(request: &serde_json::Value) -> Vec<String> {
    request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["mid"].as_str().unwrap().to_string())
        .collect()
}

fn ordinals_of(request: &serde_json::Value) -> Vec<u64> {
    request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["ordinal"].as_u64().unwrap())
        .collect()
}

fn with_boundary(body: &str, boundary_text: &str) -> String {
    assert_eq!(body.matches(PROBE_BOUNDARY).count(), 1);
    body.replace(
        PROBE_BOUNDARY,
        &serde_json::to_string(boundary_text).unwrap(),
    )
}

fn rewritten(result: TransformResult) -> Vec<u8> {
    match result.outcome {
        TransformOutcome::Rewritten(bytes) => bytes,
        other => panic!("the pass must be served, got {other:?}"),
    }
}

async fn cut_then_continue(agent: Option<&str>) {
    let h = harness(&format!("real-{}", agent.unwrap_or("parent")));

    // The real captures carry the change the re-pin must tolerate: the message that was
    // newest before the cut is a block list there and a plain string afterwards.
    let pre_messages = wire_messages(PRE_CUT);
    let post_messages = wire_messages(FIRST_AFTER);
    assert!(pre_messages[12]["content"].is_array());
    assert!(post_messages[4]["content"].is_string());

    // Each result is dropped as soon as it is read: it holds the row-version send
    // permit, which the next pass waits for, as the provider response would release it.
    rewritten(h.transform.apply(&input(PRE_CUT, agent)).await);
    let pre_request = h.consumer.seen.lock().unwrap()[0].clone();
    assert!(
        pre_request.get("folded_through").is_none(),
        "no cut yet, so no folded_through"
    );
    let key = pre_request["session_id"].as_str().unwrap().to_string();
    let pre_mids = mids_of(&pre_request);
    assert_eq!(pre_mids.len(), 13);

    // Magic Context has served compartments through the assistant's answer at wire 11.
    *h.boundary.0.lock().unwrap() = Some(FoldBoundary::Served {
        served_mid: pre_mids[11].clone(),
        row_version: 1,
    });
    // The hook's transcript: everything on the wire plus the assistant turn that answered
    // the last request (the thinking and text entries 13660 carries at index 5).
    let mut hook_messages = transcript(&pre_messages);
    hook_messages.extend(transcript(&post_messages[5..6]));
    let answer = h
        .cuts
        .cut(
            &CutRequest {
                session_id: SESSION.into(),
                agent_id: agent.map(str::to_string),
                trigger: "manual".into(),
                messages: hook_messages.clone(),
            },
            1,
        )
        .await;
    let CutResponse::Cut {
        index,
        boundary_text,
    } = answer
    else {
        panic!("the cut must be issued: {answer:?}");
    };
    assert_eq!(
        hook_messages[index].tool_use_ids,
        vec![pre_messages[9]["content"][0]["id"]
            .as_str()
            .unwrap()
            .to_string()],
        "the kept tail starts at the tool call the probe's cut kept first"
    );

    let first_bytes = rewritten(
        h.transform
            .apply(&input(&with_boundary(FIRST_AFTER, &boundary_text), agent))
            .await,
    );
    let first_request = h.consumer.seen.lock().unwrap()[1].clone();
    assert_eq!(
        first_request["session_id"], key,
        "same conversation key: no epoch bump"
    );
    assert!(first_request.get("lineage_switched").is_none());
    let first_mids = mids_of(&first_request);
    assert_eq!(
        first_mids.len(),
        post_messages.len() - 1,
        "Magic Context receives the pass without the boundary"
    );
    assert_eq!(
        first_mids[..4],
        pre_mids[9..13],
        "every kept message keeps its MID, the string-form one included"
    );
    assert_eq!(first_request["folded_through"], pre_mids[8]);
    assert!(!serde_json::to_string(&first_request)
        .unwrap()
        .contains(&boundary_text));
    assert!(
        !String::from_utf8_lossy(&first_bytes).contains(&boundary_text),
        "the boundary never reaches the provider"
    );

    rewritten(
        h.transform
            .apply(&input(&with_boundary(SECOND_AFTER, &boundary_text), agent))
            .await,
    );
    let second_request = h.consumer.seen.lock().unwrap()[2].clone();
    assert_eq!(second_request["session_id"], key);
    assert_eq!(second_request["folded_through"], pre_mids[8]);
    assert_eq!(mids_of(&second_request)[..first_mids.len()], first_mids[..]);

    let folded: u64 = pre_mids[8].trim_start_matches("ccm-").parse().unwrap();
    for request in [&first_request, &second_request] {
        let ordinals = ordinals_of(request);
        assert!(
            ordinals.iter().all(|&o| o > folded),
            "a MID at or before folded_through was sent: {ordinals:?}"
        );
        assert!(ordinals.windows(2).all(|w| w[0] < w[1]));
    }
    assert_eq!(
        h.mids.current_conversation_key(SESSION, agent).unwrap(),
        key,
        "the cut left the lineage where it was"
    );
}

#[tokio::test]
async fn a_parent_cut_keeps_every_kept_mid_on_real_claude_code_bytes() {
    cut_then_continue(None).await;
}

#[tokio::test]
async fn a_subagent_cut_keeps_every_kept_mid_on_real_claude_code_bytes() {
    cut_then_continue(Some("agent-hook-cut")).await;
}
