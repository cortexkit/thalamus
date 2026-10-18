//! The fake peer uses the published commons fixtures, never a production daemon.

use super::*;
use compaction::{
    answer::{CompactionMessage, Range, StepAnswer},
    fence::FenceState,
    setup::SetupRequest,
    status::StepStatus,
    view::{FrozenView, RawPayload, ViewRef},
};
use std::{collections::VecDeque, sync::Mutex};
use thalamus_core::mid::cc_step_state::{SourceMessage, ViewGeneration};
use transform::{
    claude_code::{ClaudeCodeCapabilities, ClaudeCodeLane, PRINCIPAL},
    subscription::DeclareRequest,
};

fn vector(name: &str) -> Value {
    serde_json::from_str(match name {
        "transform" => include_str!("vectors/transform.json"),
        "compaction" => include_str!("vectors/compaction.json"),
        "hooks" => include_str!("vectors/hooks.json"),
        "messages" => include_str!("vectors/messages.json"),
        "bootstrap" => include_str!("vectors/bootstrap.json"),
        _ => panic!("unknown fixture"),
    })
    .unwrap()
}
fn bundle() -> ClaudeCodeCapabilities {
    serde_json::from_value(vector("transform")["bundle"].clone()).unwrap()
}

#[test]
fn step_answer_tags_match_serialized_wire_tags() {
    let cases = [
        ("noop", vector("compaction")["noop"].clone()),
        (
            "compaction_message",
            vector("compaction")["replacement"].clone(),
        ),
        (
            "wait",
            serde_json::json!({"answer":"wait", "request_id":"r1",
            "reason":"More originals", "bound_ms":1}),
        ),
        (
            "refuse",
            serde_json::json!({"answer":"refuse", "request_id":"r1",
            "code":"window_too_small", "reason":"Cannot fit protected results"}),
        ),
    ];
    for (expected, fixture) in cases {
        let answer: StepAnswer = serde_json::from_value(fixture).unwrap();
        let serialized = serde_json::to_value(&answer).unwrap();
        assert_eq!(serialized["answer"], expected);
        assert_eq!(
            step_answer_tag(&answer),
            serialized["answer"].as_str().unwrap()
        );
    }
}

fn sources(status: &StepStatus) -> Vec<SourceMessage> {
    status
        .messages
        .iter()
        .map(|m| SourceMessage {
            mid: m.mid.clone(),
            ordinal: m.ordinal,
            ingest: m.raw_message.as_ref().unwrap().as_bytes().to_vec(),
            provenance: m.raw_message.as_ref().unwrap().as_bytes().to_vec(),
        })
        .collect()
}
fn status() -> StepStatus {
    serde_json::from_value(vector("bootstrap")["final_status"].clone()).unwrap()
}
fn discovery(bundle: &ClaudeCodeCapabilities) -> Value {
    let mut describe = vector("transform")["describe_base"].clone();
    describe["majors"].as_array_mut().unwrap().push(serde_json::json!({"version":"compaction-provider/v1", "ops":["role.describe","compaction.setup","compaction.step"], "stability":"alpha"}));
    describe["claude_code"] = serde_json::to_value(bundle).unwrap();
    describe
}
fn declaration(bundle: &ClaudeCodeCapabilities) -> Value {
    serde_json::json!({"claude_code":bundle,"subscriptions":[{"hook":"pre_user","ops":["prepend","append","replace"],"budget_ms":1500,"on_unavailable":"pass"},
        {"hook":"post_assistant","ops":["prepend","append","replace"],"budget_ms":1500,"on_unavailable":"pass"}]})
}

type ScriptedReply = (&'static str, Result<Value, (&'static str, String)>);
struct FakeMc {
    replies: Mutex<VecDeque<ScriptedReply>>,
    calls: Mutex<Vec<Value>>,
    // The view and bytes this fake serves for page reads. Each new reference reply
    // replaces the fixture; the slot records no provider availability decision.
    last_frozen_view: Mutex<Option<(FrozenView, String)>>,
    wrong_digest: bool,
    page_fault: Option<&'static str>,
    transport_failure: bool,
}
impl FakeMc {
    fn new() -> Self {
        Self {
            replies: Mutex::new(VecDeque::new()),
            calls: Mutex::new(Vec::new()),
            last_frozen_view: Mutex::new(None),
            wrong_digest: false,
            page_fault: None,
            transport_failure: false,
        }
    }
    fn push(&self, method: &'static str, reply: Value) {
        self.replies.lock().unwrap().push_back((method, Ok(reply)));
    }
}
#[async_trait]
impl StepTransport for FakeMc {
    async fn call(
        &self,
        _target: RouteTarget,
        _bind: BindIdentity,
        body: Vec<u8>,
        _options: CallOptions,
    ) -> Result<Vec<u8>, CallError> {
        assert!(body.len() < transform::claude_code::MAX_ENVELOPE_BYTES);
        let op: Value = serde_json::from_slice(&body).unwrap();
        self.calls.lock().unwrap().push(op.clone());
        if self.transport_failure && op["method"] == "compaction.step" {
            return Err(CallError::NotSent(Box::new(std::io::Error::other(
                "step transport unavailable",
            ))));
        }
        if op["method"] == "compaction.view.read"
            && self
                .replies
                .lock()
                .unwrap()
                .front()
                .map_or(true, |(method, _)| *method != "compaction.view.read")
        {
            let request = serde_json::from_value(op["params"].clone()).unwrap();
            let held = self.last_frozen_view.lock().unwrap();
            let (view, bytes) = held.as_ref().unwrap();
            let mut selected = bundle();
            selected.caps.view_page_bytes = 17;
            let lane = ClaudeCodeLane::admit(PRINCIPAL, "fake-consumer", Some(selected)).unwrap();
            let mut page = compaction::view::read_frozen_view(
                &lane,
                PRINCIPAL,
                "fake-consumer",
                view,
                bytes,
                &request,
            )
            .unwrap();
            if self.wrong_digest {
                if let compaction::view::ViewReadAnswer::Page { view, .. } = &mut page {
                    view.sha256 = "0".repeat(64);
                }
            }
            if let compaction::view::ViewReadAnswer::Page {
                bytes,
                next_byte_cursor,
                ..
            } = &mut page
            {
                match self.page_fault {
                    Some("corrupt") if request.byte_cursor == 0 => {
                        bytes.replace_range(0..1, "x");
                    }
                    Some("short") if next_byte_cursor.is_none() => {
                        bytes.pop();
                    }
                    _ => {}
                }
            }
            return Ok(serde_json::to_vec(&page).unwrap());
        }
        let (method, reply) = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected peer call");
        assert_eq!(op["method"], method);
        match reply {
            Ok(reply) => Ok(serde_json::to_vec(&reply).unwrap()),
            Err((code, message)) => Err(CallError::Module(subc_protocol::ErrorBody {
                code: code.into(),
                message,
                detail: None,
            })),
        }
    }
}
fn setup_answer() -> Value {
    let initial = CompactionMessage::new("initial", 0, Range::new(0, 0), vec![]);
    serde_json::json!({"answer":"ready","request_id":"setup","initial":initial})
}
async fn ready(fake: Arc<FakeMc>) -> StepClient {
    ready_with_bundle(fake, bundle()).await
}
async fn ready_with_bundle(fake: Arc<FakeMc>, bundle: ClaudeCodeCapabilities) -> StepClient {
    fake.push("role.describe", discovery(&bundle));
    fake.push("transform.declare", declaration(&bundle));
    fake.push("compaction.setup", setup_answer());
    let mut client = StepClient::new(
        fake,
        "reserved:magic-context".into(),
        "/project".into(),
        "s".into(),
    );
    let params =
        serde_json::json!({"serializer_profile":"claude-code-anthropic","observation":"answer"})
            .as_object()
            .unwrap()
            .clone();
    client
        .declare(
            DeclareRequest::new(params).with_claude_code(bundle),
            "s".into(),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    let plan = client.plan().unwrap();
    let mut request = SetupRequest::new(
        "s",
        "claude-code",
        "setup",
        plan.composition.clone(),
        "model",
        42,
    );
    request.params = plan.params.clone();
    request.claude_code = Some(plan.bundle.clone());
    request.lineage_id = Some("l1".into());
    request.newest = status().newest;
    client
        .setup(request, &sources(&status()), Duration::from_secs(2))
        .await
        .unwrap();
    client
}
fn fence(status: &StepStatus) -> FenceState {
    FenceState {
        newest_request_id: status.request_id.clone(),
        last_applied_version: status.last_applied.as_ref().map(|v| v.version),
        newest_ordinal: status.newest.as_ref().map(|m| m.ordinal),
        newest_deadline_ms: Some(status.now + 10000),
    }
}

#[tokio::test]
async fn declare_setup_and_raw_status_match_vectors() {
    let fake = Arc::new(FakeMc::new());
    let mut client = ready(fake.clone()).await;
    let status = status();
    fake.push(
        "compaction.step",
        serde_json::json!({"answer":"noop","request_id":status.request_id}),
    );
    let result = client
        .step(
            &status,
            &fence(&status),
            &sources(&status),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert!(matches!(result.answer, StepAnswer::Noop { .. }));
    assert!(result.view.is_none());
    assert_eq!(result.cursor, Some(1));
    let calls = fake.calls.lock().unwrap();
    assert_eq!(
        calls[1]["params"]["claude_code"],
        vector("transform")["bundle"]
    );
    assert_eq!(
        calls[2]["params"]["claude_code"],
        calls[1]["params"]["claude_code"]
    );
    assert_eq!(calls[3]["params"], serde_json::to_value(status).unwrap());
}

fn request_body() -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({"model":"synthetic-model","max_tokens":12000,
    "messages":[{"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"demo","input":{}}]},
                {"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"result"}]}]})).unwrap()
}
fn make_status(client: &StepClient) -> StepStatus {
    let geometry = thalamus_core::transform::TransformGeometry {
        usable_soft: 150000,
        usable_hard: 200000,
        derivation: "provider-observed".into(),
    };
    adapters::status_from_sources(
        &sources(&status()),
        "l1",
        client.plan().unwrap(),
        adapters::StatusInput {
            request_id: "r1",
            step_id: "step1",
            request_body: &request_body(),
            geometry: &geometry,
            context_window: Some(200000),
            estimate: compaction::status::Estimate::new(100000),
            after_ordinal: None,
            now: 42,
        },
    )
    .unwrap()
}
#[tokio::test]
async fn unmeasured_fill_is_omitted() {
    let fake = Arc::new(FakeMc::new());
    let mut client = ready(fake.clone()).await;
    let built = make_status(&client);
    assert!(built.fill.is_none());
    assert!(serde_json::to_value(&built).unwrap().get("fill").is_none());
    fake.push(
        "compaction.step",
        serde_json::json!({"answer":"noop","request_id":"r1"}),
    );
    client
        .step(
            &built,
            &fence(&built),
            &sources(&status()),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    let sent = fake.calls.lock().unwrap().last().unwrap()["params"].clone();
    assert!(
        sent.get("fill").is_none(),
        "unmeasured fill must stay off wire"
    );
}
#[tokio::test]
async fn measured_fill_is_refused_before_wire_and_request_reserve_is_attributed() {
    let fake = Arc::new(FakeMc::new());
    let mut client = ready(fake.clone()).await;
    let measured = compaction::geometry::Fill {
        input_tokens: 123456,
        basis: "measured".into(),
        observed_request_id: Some("provider-r0".into()),
    };
    let mut built = make_status(&client);
    built.fill = Some(measured.clone());
    let geometry = built.geometry.as_ref().unwrap();
    assert_eq!(
        (
            geometry.usable_soft,
            geometry.usable_hard,
            geometry.absolute_wall
        ),
        (150000, 188000, 200000)
    );
    assert_eq!(built.output_reserve, Some(12000));
    assert_eq!(built.mid_turn, Some(true));
    assert_eq!(built.step_kind, "tool_step");
    assert_eq!(built.fill, Some(measured));
    let failure = match client
        .step(
            &built,
            &fence(&built),
            &sources(&status()),
            Duration::from_secs(2),
        )
        .await
    {
        Err(failure) => failure,
        Ok(_) => panic!("filled status must be refused before transport"),
    };
    assert!(matches!(
        failure,
        Failure::Refused { ref code, .. } if code == "fill_not_permitted"
    ));
    assert!(
        fake.calls
            .lock()
            .unwrap()
            .iter()
            .all(|call| call["method"] != "compaction.step"),
        "refused fill must not reach Magic Context"
    );
}
#[tokio::test]
async fn raw_hooks_are_fenced_and_preserved() {
    #[cfg(feature = "replay-harness")]
    hook_tee::init();
    let fake = Arc::new(FakeMc::new());
    let client = ready(fake.clone()).await;
    for (ordinal, case) in vector("hooks")["hooks"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
    {
        let mut hook: transform::hook::HookCall =
            serde_json::from_value(case["request"].clone()).unwrap();
        hook.params = client.plan().unwrap().params.clone();
        hook.lineage_id = Some("l1".into());
        hook.subject_mid = Some(format!("mid-{ordinal}"));
        hook.subject_ordinal = Some(ordinal as u64);
        let fence = StepFence {
            request_id: format!("hook-{ordinal}"),
            source_mid: hook.subject_mid.clone().unwrap(),
            input_digest: compaction::view::sha256(hook.raw_message.as_ref().unwrap().as_bytes()),
            declaration_generation: bundle().provider_generation,
            view: ViewGeneration {
                compaction_id: "c1".into(),
                version: 1,
            },
            parts: vec!["text-0".into()],
        };
        fake.push("transform.hook", serde_json::json!({"answer":"pass"}));
        let result = client
            .hook(&hook, &fence, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(result.fence, fence);
        assert!(matches!(result.answer, transform::answer::HookAnswer::Pass));
        assert_eq!(result.wire, br#"{"answer":"pass"}"#);
        assert_eq!(
            fake.calls.lock().unwrap().last().unwrap()["params"]["raw_message"],
            case["request"]["raw_message"]
        );
        let mut wrong = fence.clone();
        wrong.source_mid = "wrong-mid".into();
        assert!(client
            .hook(&hook, &wrong, Duration::from_secs(2))
            .await
            .is_err());
    }
}

#[cfg(feature = "replay-harness")]
#[test]
fn hook_tee_records_the_rpc_boundary_without_changing_hooks() {
    let path = std::env::temp_dir().join(format!(
        "thalamus-hook-tee-enabled-{}-{}.jsonl",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "step_contract::tests::raw_hooks_are_fenced_and_preserved",
        ])
        .env("THALAMUS_HOOK_TEE", &path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let rows: Vec<Value> = std::fs::read_to_string(&path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    std::fs::remove_file(path).unwrap();
    let cases = vector("hooks");
    assert_eq!(rows.len(), cases["hooks"].as_array().unwrap().len() + 3);
    assert_eq!(rows[0]["method"], "role.describe");
    assert_eq!(rows[1]["method"], "transform.declare");
    assert_eq!(rows[2]["method"], "compaction.setup");
    for (ordinal, row) in rows[3..].iter().enumerate() {
        assert_eq!(row["method"], "transform.hook");
        assert_eq!(
            row["params"]["raw_message"],
            cases["hooks"][ordinal]["request"]["raw_message"]
        );
        assert_eq!(
            row["answer_bytes"],
            serde_json::json!(br#"{"answer":"pass"}"#)
        );
        assert_eq!(row["sequence"], ordinal + 4);
        assert_eq!(row["lineage_id"], "l1");
        assert_eq!(row["provider_session"], "s");
        assert_eq!(row["request_id"], format!("hook-{ordinal}"));
    }
}

#[cfg(feature = "replay-harness")]
#[tokio::test]
async fn tee_all_rpc_exchanges_are_unchanged() {
    hook_tee::init();
    let fake = Arc::new(FakeMc::new());
    let client = ready(fake.clone()).await;
    for method in ["compaction.step", "compaction.step", "compaction.view.read"] {
        let params = serde_json::json!({"session":"s", "lineage_id":"l1", "page":0});
        let answer = serde_json::json!({"answer":"recorded", "method":method});
        fake.push(method, answer.clone());
        let (actual, wire): (Value, _) = client
            .rpc(
                method,
                &params,
                usize::MAX,
                Instant::now() + Duration::from_secs(2),
            )
            .await
            .unwrap();
        assert_eq!(actual, answer);
        assert_eq!(wire, serde_json::to_vec(&answer).unwrap());
        assert_eq!(fake.calls.lock().unwrap().last().unwrap()["params"], params);
    }
    fake.push("session.status", serde_json::json!({"status":"ready"}));
    let (session, wire) = client.replay_session_status().await.unwrap();
    assert_eq!(session, "s");
    assert_eq!(wire, br#"{"status":"ready"}"#);
    let status_call = fake.calls.lock().unwrap().last().unwrap().clone();
    assert_eq!(
        status_call,
        serde_json::json!({"method":"session.status", "v":1, "session_id":"s"})
    );
    fake.replies
        .lock()
        .unwrap()
        .push_back(("session.status", Err(("unavailable", "not ready".into()))));
    assert!(client
        .rpc::<_, Value>(
            "session.status",
            &serde_json::json!({}),
            usize::MAX,
            Instant::now() + Duration::from_secs(2)
        )
        .await
        .is_err());
}

#[cfg(feature = "replay-harness")]
#[test]
fn tee_records_compaction_steps_and_every_rpc_in_one_sequence() {
    let path = std::env::temp_dir().join(format!(
        "thalamus-all-rpc-tee-{}-{}.jsonl",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "step_contract::tests::tee_all_rpc_exchanges_are_unchanged",
        ])
        .env("THALAMUS_HOOK_TEE", &path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
    let rows: Vec<Value> = std::fs::read_to_string(&path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    std::fs::remove_file(path).unwrap();
    assert!(rows.iter().any(|row| row["method"] == "compaction.step"));
    let methods: Vec<_> = rows
        .iter()
        .map(|row| row["method"].as_str().unwrap())
        .collect();
    assert_eq!(
        methods,
        [
            "role.describe",
            "transform.declare",
            "compaction.setup",
            "compaction.step",
            "compaction.step",
            "compaction.view.read",
            "session.status",
            "session.status"
        ]
    );
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(row["sequence"], index + 1);
    }
    assert_eq!(rows[3]["params"], rows[4]["params"]);
    assert_eq!(rows[3]["answer_bytes"], rows[4]["answer_bytes"]);
    assert_eq!(
        rows[6]["params"],
        serde_json::json!({"v":1, "session_id":"s"})
    );
    assert_eq!(rows[6]["provider_session"], "s");
    assert_eq!(rows[7]["error_code"], "unavailable");
    assert!(rows[7]["answer_bytes"].is_null());
}

#[cfg(not(feature = "replay-harness"))]
#[test]
fn hook_tee_env_has_no_effect_without_replay_feature() {
    let path = std::env::temp_dir().join(format!(
        "thalamus-hook-tee-disabled-{}-{}.jsonl",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "step_contract::tests::raw_hooks_are_fenced_and_preserved",
        ])
        .env("THALAMUS_HOOK_TEE", &path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
    let created = path.exists();
    if created {
        std::fs::remove_file(&path).unwrap();
    }
    assert!(!created, "a production build honored THALAMUS_HOOK_TEE");
}

fn replacement_status() -> StepStatus {
    let mut s = status();
    s.request_id = "r1".into();
    s.messages[0].mid = "m0".into();
    s
}
fn identity_answer(request_id: &str, range: Range, replacement: Vec<Value>) -> StepAnswer {
    StepAnswer::CompactionMessage {
        request_id: request_id.into(),
        compaction: CompactionMessage::new("identity", 1, range, replacement),
        coverage: None,
        channel2_directive: None,
        bootstrap_complete: None,
    }
}

#[tokio::test]
async fn empty_identity_is_verified_and_a_later_frozen_fold_verifies() {
    let fake = Arc::new(FakeMc::new());
    let mut client = ready(fake.clone()).await;
    let setup = client.setup.as_ref().unwrap();
    assert_eq!(setup.view.view.version, 0);
    assert_eq!(setup.view.bytes, "[]");
    setup
        .view
        .view
        .check_bytes(setup.view.bytes.as_bytes())
        .unwrap();
    let mut s = replacement_status();
    let lane = ClaudeCodeLane::admit(PRINCIPAL, "consumer", Some(bundle())).unwrap();
    for ordinal in [0, 1] {
        let answer = identity_answer(&s.request_id, Range::new(ordinal, ordinal), vec![]);
        answer
            .validate_claude_code(&lane, PRINCIPAL, "consumer")
            .unwrap();
        fake.push("compaction.step", serde_json::to_value(answer).unwrap());
        let result = client
            .step(&s, &fence(&s), &sources(&s), Duration::from_secs(2))
            .await
            .unwrap();
        let view = result
            .view
            .expect("identity must be tracked as a served view");
        assert_eq!(view.view.version, 1);
        assert_eq!(view.range, Range::new(0, 0));
        assert_eq!(view.bytes, "[]");
        view.view.check_bytes(view.bytes.as_bytes()).unwrap();
    }
    s.last_applied = Some(compaction::status::AppliedRef {
        compaction_id: "identity".into(),
        version: 1,
    });
    let mut fold: StepAnswer =
        serde_json::from_value(vector("compaction")["replacement"].clone()).unwrap();
    let StepAnswer::CompactionMessage { compaction, .. } = &mut fold else {
        panic!("fold fixture")
    };
    compaction.version = 2;
    compaction.raw_view.as_mut().unwrap().view.version = 2;
    fold.validate_claude_code(&lane, PRINCIPAL, "consumer")
        .unwrap();
    fake.push("compaction.step", serde_json::to_value(fold).unwrap());
    let result = client
        .step(&s, &fence(&s), &sources(&s), Duration::from_secs(2))
        .await
        .unwrap();
    let view = result.view.unwrap();
    assert_eq!(view.view.version, 2);
    assert_eq!(view.range, Range::new(0, 1));
    assert_eq!(view.bytes, "[{\"role\":\"user\",\"content\":\"head\"}]");
}

#[tokio::test]
async fn nonempty_unfrozen_insertion_is_structural() {
    let fake = Arc::new(FakeMc::new());
    let mut client = ready(fake.clone()).await;
    let s = replacement_status();
    let answer = identity_answer(
        &s.request_id,
        Range::new(0, 0),
        vec![serde_json::json!({"role":"user","content":"unfrozen"})],
    );
    let lane = ClaudeCodeLane::admit(PRINCIPAL, "consumer", Some(bundle())).unwrap();
    answer
        .validate_claude_code(&lane, PRINCIPAL, "consumer")
        .unwrap();
    fake.push("compaction.step", serde_json::to_value(answer).unwrap());
    let result = client
        .step(&s, &fence(&s), &sources(&s), Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(
        result.structural,
        Some(Failure::local("unfrozen_insertion"))
    );
    assert!(result.view.is_none());
    let initial = CompactionMessage::new(
        "setup-insertion",
        1,
        Range::new(0, 0),
        vec![serde_json::json!({"role":"user","content":"unfrozen"})],
    );
    assert!(matches!(
        client
            .verify_view(
                &initial,
                None,
                "setup",
                "l1",
                &sources(&s),
                Instant::now() + Duration::from_secs(2)
            )
            .await,
        Err(views::ViewFailure::Structural(Failure::Refused { code, .. })) if code == "unfrozen_insertion"
    ));
}

#[tokio::test]
async fn raw_view_shape_failures_separate_protocol_from_structure() {
    let fake = Arc::new(FakeMc::new());
    let mut client = ready(fake.clone()).await;
    let s = replacement_status();
    for case in 0..5 {
        let mut answer: StepAnswer =
            serde_json::from_value(vector("compaction")["replacement"].clone()).unwrap();
        let StepAnswer::CompactionMessage {
            compaction,
            coverage,
            ..
        } = &mut answer
        else {
            panic!("fold fixture")
        };
        match case {
            0 => {
                compaction.range = Range::new(0, 0);
                *coverage = None;
            }
            1 => {
                compaction.range = Range::new(0, 0);
            }
            2 => {
                compaction.raw_view = None;
            }
            3 => {
                compaction.raw_view = None;
                compaction.range = Range::new(0, 0);
                compaction.replacement.clear();
            }
            _ => {
                compaction.raw_view = None;
                coverage.as_mut().unwrap().endpoint = None;
                compaction.range = Range::new(0, 0);
                compaction.replacement.clear();
            }
        }
        fake.push("compaction.step", serde_json::to_value(answer).unwrap());
        let result = client
            .step(&s, &fence(&s), &sources(&s), Duration::from_secs(2))
            .await;
        if case != 0 {
            let result = result.unwrap();
            assert_eq!(
                result.structural,
                Some(Failure::local("raw_view")),
                "case {case}"
            );
            assert!(result.view.is_none());
        } else {
            assert!(
                matches!(result, Err(Failure::Refused { code, .. }) if code == "raw_view"),
                "case {case}"
            );
        }
    }
    let mut initial: CompactionMessage =
        serde_json::from_value(vector("compaction")["replacement"]["compaction"].clone()).unwrap();
    initial.range = Range::new(0, 0);
    assert!(matches!(
        client
            .verify_view(
                &initial,
                None,
                "setup",
                "l1",
                &sources(&s),
                Instant::now() + Duration::from_secs(2)
            )
            .await,
        Err(views::ViewFailure::Structural(Failure::Refused { code, .. })) if code == "raw_view"
    ));
}

#[tokio::test]
async fn inline_replacement_is_exact_and_noop_does_not_create_a_view() {
    let fake = Arc::new(FakeMc::new());
    let mut client = ready(fake.clone()).await;
    let s = replacement_status();
    fake.push(
        "compaction.step",
        vector("compaction")["replacement"].clone(),
    );
    let result = client
        .step(&s, &fence(&s), &sources(&s), Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(
        result.view.unwrap().bytes,
        "[{\"role\":\"user\",\"content\":\"head\"}]"
    );
    fake.push("compaction.step", vector("compaction")["noop"].clone());
    let mut s = s;
    s.request_id = "r2".into();
    let result = client
        .step(&s, &fence(&s), &sources(&s), Duration::from_secs(2))
        .await
        .unwrap();
    assert!(result.view.is_none());
}

async fn assert_endpoint_reason(expected: &str) {
    let fake = Arc::new(FakeMc::new());
    let mut client = ready(fake).await;
    client.plan.as_mut().unwrap().bundle.partial_message_cut = false;
    let status = replacement_status();
    let mut sources = sources(&status);
    let mut reply = vector("compaction")["replacement"].clone();
    match expected {
        "endpoint_no_coverage" => reply["coverage"] = Value::Null,
        "endpoint_unknown_mid" => sources.clear(),
        "endpoint_unreadable_source" => sources[0].ingest = b"not JSON".to_vec(),
        "endpoint_mismatch" => reply["coverage"]["endpoint"]["part_index"] = 1.into(),
        "endpoint_end_mid" => reply["coverage"]["end_mid"] = "different-mid".into(),
        "endpoint_ordinal" => reply["coverage"]["ordinal"] = 99.into(),
        "endpoint_range_to" => reply["compaction"]["range"]["to"] = 2.into(),
        "endpoint_part_out_of_range" => {
            reply["compaction"]["raw_view"]["endpoint"]["part_index"] = 99.into();
            reply["coverage"]["endpoint"]["part_index"] = 99.into();
        }
        "endpoint_not_last_part" => sources[0].ingest =
            br#"{"role":"assistant","content":[{"type":"thinking","thinking":"private reasoning","signature":"private signature"},{"type":"text","text":"private answer"}]}"#.to_vec(),
        _ => panic!("unknown endpoint case"),
    }
    let replacement: CompactionMessage =
        serde_json::from_value(reply["compaction"].clone()).unwrap();
    let coverage: Option<compaction::answer::Coverage> =
        serde_json::from_value(reply["coverage"].clone()).unwrap();
    let result = client
        .verify_view(
            &replacement,
            coverage.as_ref(),
            "r1",
            "l1",
            &sources,
            Instant::now() + Duration::from_secs(2),
        )
        .await;
    let Err(views::ViewFailure::Structural(Failure::Refused { code, message, .. })) = result else {
        panic!("expected structural endpoint failure {expected}");
    };
    assert_eq!(code, expected);
    assert!(!message.contains("private"));
    let details: Value = serde_json::from_str(&message).unwrap();
    assert_eq!(
        details["part_index"],
        reply["compaction"]["raw_view"]["endpoint"]["part_index"]
    );
    assert_eq!(details["partial_message_cut"], false);
    if expected == "endpoint_not_last_part" {
        assert_eq!(
            details,
            serde_json::json!({"part_index":0,"part_count":2,
            "role":"assistant","coverage_ordinal":0,"source_ordinal":0,
            "range_from":0,"range_to":1,"partial_message_cut":false})
        );
    }
}

#[tokio::test]
async fn endpoint_no_coverage() {
    assert_endpoint_reason("endpoint_no_coverage").await;
}
#[tokio::test]
async fn endpoint_unknown_mid() {
    assert_endpoint_reason("endpoint_unknown_mid").await;
}
#[tokio::test]
async fn endpoint_unreadable_source() {
    assert_endpoint_reason("endpoint_unreadable_source").await;
}
#[tokio::test]
async fn endpoint_mismatch() {
    assert_endpoint_reason("endpoint_mismatch").await;
}
#[tokio::test]
async fn endpoint_end_mid() {
    assert_endpoint_reason("endpoint_end_mid").await;
}
#[tokio::test]
async fn endpoint_ordinal() {
    assert_endpoint_reason("endpoint_ordinal").await;
}
#[tokio::test]
async fn endpoint_range_to() {
    assert_endpoint_reason("endpoint_range_to").await;
}
#[tokio::test]
async fn endpoint_part_out_of_range() {
    assert_endpoint_reason("endpoint_part_out_of_range").await;
}
#[tokio::test]
async fn endpoint_not_last_part() {
    assert_endpoint_reason("endpoint_not_last_part").await;
}

fn reference_reply(fake: &FakeMc) -> Value {
    let mut reply = vector("compaction")["replacement"].clone();
    let frozen: FrozenView =
        serde_json::from_value(reply["compaction"]["raw_view"].clone()).unwrap();
    let RawPayload::Inline { bytes } = &frozen.payload else {
        panic!("inline fixture")
    };
    *fake.last_frozen_view.lock().unwrap() = Some((frozen.clone(), bytes.clone()));
    reply["compaction"]["raw_view"]["payload"] =
        serde_json::to_value(RawPayload::Reference { view: frozen.view }).unwrap();
    reply
}
#[tokio::test]
async fn paged_replacement_echoes_digest_and_joins_raw_bytes() {
    let fake = Arc::new(FakeMc::new());
    let mut client = ready(fake.clone()).await;
    let s = replacement_status();
    fake.push("compaction.step", reference_reply(&fake));
    let result = client
        .step(&s, &fence(&s), &sources(&s), Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(
        result.view.unwrap().bytes,
        "[{\"role\":\"user\",\"content\":\"head\"}]"
    );
    assert_eq!(
        fake.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "compaction.view.read")
            .count(),
        2
    );
}
#[tokio::test]
async fn wrong_page_digest_is_refused() {
    let mut fake = FakeMc::new();
    fake.wrong_digest = true;
    let fake = Arc::new(fake);
    let mut client = ready(fake.clone()).await;
    let s = replacement_status();
    fake.push("compaction.step", reference_reply(&fake));
    let result = client
        .step(&s, &fence(&s), &sources(&s), Duration::from_secs(2))
        .await;
    assert!(matches!(result, Err(Failure::Refused { code, .. }) if code == "digest_mismatch"));
}

async fn assert_page_bytes_refused(fault: &'static str) {
    let mut fake = FakeMc::new();
    fake.page_fault = Some(fault);
    let fake = Arc::new(fake);
    let client = ready(fake.clone()).await;
    reference_reply(&fake);
    let view = fake
        .last_frozen_view
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .0
        .view
        .clone();
    let result = client
        .read_view(&view, Instant::now() + Duration::from_secs(2))
        .await;
    assert!(
        matches!(result, Err(Failure::Refused { code, .. }) if code == "digest_mismatch"),
        "unchecked page bytes were admitted"
    );
}

#[tokio::test]
async fn corrupted_page_bytes_are_refused() {
    assert_page_bytes_refused("corrupt").await;
}

#[tokio::test]
async fn pages_shorter_than_the_announced_length_are_refused() {
    assert_page_bytes_refused("short").await;
}

#[test]
fn protected_tool_results_over_limit_near_miss_is_retryable_refusal() {
    for code in [
        "protected_tool_results_over_limit_extra",
        "protected_tool_results_over_limit ",
    ] {
        for provider_code in [None, Some(code)] {
            assert!(
                matches!(
                    peer_failure(code, provider_code, "reason"),
                    Failure::Refused {
                        retryable: true,
                        ..
                    }
                ),
                "near-miss code became a terminal refusal"
            );
        }
    }
}
#[tokio::test]
async fn stale_request_version_and_generation_are_refused() {
    let fake = Arc::new(FakeMc::new());
    let mut client = ready(fake.clone()).await;
    for (field, value, expected) in [
        ("request", "old", "superseded_request"),
        ("generation", "wrong", "raw_view"),
    ] {
        let s = replacement_status();
        let mut reply = vector("compaction")["replacement"].clone();
        match field {
            "request" => reply["request_id"] = value.into(),
            "generation" => reply["compaction"]["raw_view"]["provider_generation"] = value.into(),
            _ => {
                reply["compaction"]["raw_view"]["endpoint"]["message_id"] = value.into();
                reply["coverage"]["end_mid"] = value.into();
                reply["coverage"]["endpoint"]["message_id"] = value.into();
            }
        }
        fake.push("compaction.step", reply);
        assert!(
            matches!(client.step(&s, &fence(&s), &sources(&s), Duration::from_secs(2)).await, Err(Failure::Refused { code, .. }) if code == expected)
        );
    }
    let mut s = replacement_status();
    s.last_applied = Some(compaction::status::AppliedRef {
        compaction_id: "c1".into(),
        version: 1,
    });
    fake.push(
        "compaction.step",
        vector("compaction")["replacement"].clone(),
    );
    assert!(
        matches!(client.step(&s, &fence(&s), &sources(&s), Duration::from_secs(2)).await, Err(Failure::Refused { code, .. }) if code == "stale_version")
    );
}

#[tokio::test]
async fn endpoint_range_mismatch_is_an_answered_structural_view() {
    let fake = Arc::new(FakeMc::new());
    let mut client = ready(fake.clone()).await;
    let mut s = replacement_status();
    let template = s.messages[0].clone();
    s.messages = (0..11)
        .map(|ordinal| {
            let mut message = template.clone();
            message.ordinal = ordinal;
            message.mid = format!("m{ordinal}");
            if ordinal == 8 {
                message.message["content"] = serde_json::json!([
                    {"type": "text", "text": "first"},
                    {"type": "text", "text": "last"},
                ]);
                message.raw_message = Some(serde_json::to_string(&message.message).unwrap());
            }
            message
        })
        .collect();
    s.newest = Some(compaction::status::MessageRef {
        ordinal: 10,
        mid: "m10".into(),
    });
    let mut reply = vector("compaction")["replacement"].clone();
    reply["compaction"]["range"]["to"] = 11.into();
    reply["compaction"]["raw_view"]["endpoint"] =
        serde_json::json!({"message_id": "m8", "part_index": 1});
    reply["coverage"] = serde_json::json!({
        "end_mid": "m8", "ordinal": 8,
        "endpoint": {"message_id": "m8", "part_index": 1},
    });
    fake.push("compaction.step", reply);
    let (result, timing) = thalamus_core::decision_log::timing::capture(async {
        thalamus_core::decision_log::timing::activate();
        client
            .step(&s, &fence(&s), &sources(&s), Duration::from_secs(2))
            .await
    })
    .await;
    let result = result.unwrap();
    assert_eq!(
        timing.unwrap().mc_step_answer.as_deref(),
        Some("compaction_message")
    );
    let Some(Failure::Refused { code, message, .. }) = result.structural else {
        panic!("expected structural range mismatch");
    };
    assert_eq!(code, "endpoint_range_to");
    let detail: Value = serde_json::from_str(&message).unwrap();
    assert_eq!(detail["source_ordinal"], 8);
    assert_eq!(detail["range_to"], 11);
    assert_eq!(detail["part_index"], 1);
    assert_eq!(detail["part_count"], 2);
    assert!(result.view.is_none());
    assert_eq!(
        result.cursor,
        s.messages.last().map(|message| message.ordinal)
    );
}

#[tokio::test]
async fn transport_failure_still_refuses_the_step() {
    let fake = Arc::new(FakeMc {
        transport_failure: true,
        ..FakeMc::new()
    });
    let mut client = ready(fake).await;
    let s = status();
    assert!(matches!(
        client.step(&s, &fence(&s), &sources(&s), Duration::from_secs(2)).await,
        Err(Failure::Unavailable { code, .. }) if code == "transport"
    ));
}

fn publication() -> thalamus_core::mid::cc_step_state::Publication {
    use thalamus_core::mid::cc_step_state::{DispatchState, Publication, PublicationIntent};
    Publication {
        intent: PublicationIntent {
            request_id: "provider-r0".into(),
            input_digest: "input".into(),
            view: ViewGeneration {
                compaction_id: "c1".into(),
                version: 1,
            },
            source_mids: vec![],
            final_messages_digest: "messages".into(),
            envelope: b"[{\"role\":\"user\",\"content\":\"head\"}]".to_vec(),
        },
        envelope_digest: "ledger-framed-digest".into(),
        answer_digests: vec![],
        dispatch: DispatchState::Dispatched,
    }
}
fn ack(status: u16) -> Option<adapters::Channel2Ack> {
    adapters::Channel2Ack::after_headers(
        "notice-1",
        &bundle().provider_generation,
        "l1",
        "dispatch-1",
        compaction::notice::PublishedView {
            view_id: "view1".into(),
            version: 1,
        },
        &publication(),
        status,
    )
}
#[test]
fn channel2_5xx_never_acknowledges() {
    assert!(ack(500).is_none());
    assert!(ack(529).is_none());
}
#[test]
fn channel2_2xx_receipt_hashes_final_wire_and_replays() {
    let delivered = ack(200).unwrap();
    let expected = vector("compaction")["status"]["channel2_receipt"].clone();
    assert_eq!(serde_json::to_value(&delivered.receipt).unwrap(), expected);
    assert_eq!(ack(204).unwrap(), delivered);
    let mut s = status();
    delivered.apply(&mut s);
    assert_eq!(s.channel2_delivered_id.as_deref(), Some("notice-1"));
    assert_eq!(s.channel2_receipt, Some(delivered.receipt));
}
#[test]
fn channel2_4xx_and_missing_headers_leave_notice_pending() {
    assert!(ack(400).is_none());
    assert!(ack(0).is_none());
}
fn bootstrap_answer() -> Value {
    let mut answer = vector("bootstrap")["answer"].clone();
    answer["bootstrap_complete"]["initial_view"]["view_id"] = identity_view_id("initial", 0).into();
    answer["bootstrap_complete"]["initial_view"]["version"] = 0.into();
    answer
}
#[tokio::test]
async fn bootstrap_receipt_matches_framed_original_digest_and_replay() {
    let fake = Arc::new(FakeMc::new());
    let mut client = ready(fake.clone()).await;
    let s = status();
    fake.push("compaction.step", bootstrap_answer());
    client
        .step(&s, &fence(&s), &sources(&s), Duration::from_secs(2))
        .await
        .unwrap();
    let receipt = client.bootstrap.as_ref().unwrap().clone();
    assert_eq!(
        receipt.source_sha256,
        "eebbdc4cce4dd27c27653a2e95b5f461ab0decdd956aeacf99b8f09a94466cf5"
    );
    let mut retry = s;
    retry.request_id = "retry".into();
    let mut answer = bootstrap_answer();
    answer["request_id"] = "retry".into();
    fake.push("compaction.step", answer);
    client
        .step(
            &retry,
            &fence(&retry),
            &sources(&retry),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(client.bootstrap, Some(receipt));
}
#[tokio::test]
async fn bootstrap_conflicting_digest_bundle_or_incomplete_source_is_refused() {
    let fake = Arc::new(FakeMc::new());
    let mut client = ready(fake.clone()).await;
    for field in ["source_sha256", "frozen_bundle", "source_frontier"] {
        let s = status();
        let mut answer = bootstrap_answer();
        match field {
            "source_sha256" => answer["bootstrap_complete"][field] = "0".repeat(64).into(),
            "frozen_bundle" => {
                answer["bootstrap_complete"][field]["cache_policy_revision"] = "other".into()
            }
            _ => answer["bootstrap_complete"][field]["mid"] = "not-original".into(),
        }
        fake.push("compaction.step", answer);
        assert!(client
            .step(&s, &fence(&s), &sources(&s), Duration::from_secs(2))
            .await
            .is_err());
        assert!(client.bootstrap.is_none());
    }
    let mut s = status();
    s.more = true;
    fake.push("compaction.step", bootstrap_answer());
    assert!(client
        .step(&s, &fence(&s), &sources(&s), Duration::from_secs(2))
        .await
        .is_err());
}
#[tokio::test]
async fn ingress_paging_has_fresh_fences_and_final_wait_is_unavailable() {
    let fake = Arc::new(FakeMc::new());
    let mut selected = bundle();
    selected.caps.ingress_envelope_bytes = 2000;
    selected.caps.single_message_bytes = 1800;
    let mut client = ready_with_bundle(fake.clone(), selected).await;
    let mut s = status();
    for message in &mut s.messages {
        message.message["content"] = "x".repeat(600).into();
        message.raw_message = Some(serde_json::to_string(&message.message).unwrap());
    }
    let page = client.status_page(s.clone()).unwrap();
    assert_eq!(page.messages.len(), 1);
    assert!(page.more);
    fake.push("compaction.step", serde_json::json!({"answer":"wait","request_id":page.request_id,"reason":"More originals","bound_ms":1}));
    let first = client
        .step(&page, &fence(&page), &sources(&s), Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(first.cursor, Some(0));
    let mut rest = s.clone();
    rest.request_id = "page-2".into();
    rest.messages.remove(0);
    rest.after_ordinal = first.cursor;
    let rest = client.status_page(rest).unwrap();
    assert!(!rest.more);
    assert_ne!(page.request_id, rest.request_id);
    fake.push("compaction.step", serde_json::json!({"answer":"wait","request_id":rest.request_id,"reason":"Invalid final wait","bound_ms":1}));
    assert!(
        matches!(client.step(&rest, &fence(&rest), &sources(&s), Duration::from_secs(2)).await, Err(Failure::Refused {code,..}) if code == "final_page_wait")
    );
}
#[tokio::test]
async fn oversized_single_message_is_never_sent_or_truncated() {
    let fake = Arc::new(FakeMc::new());
    let mut client = ready(fake.clone()).await;
    client
        .plan
        .as_mut()
        .unwrap()
        .bundle
        .caps
        .single_message_bytes = 20;
    let before = fake.calls.lock().unwrap().len();
    assert!(
        matches!(client.status_page(status()), Err(Failure::Terminal {code,..}) if code == "provider_message_too_large")
    );
    assert_eq!(fake.calls.lock().unwrap().len(), before);
}

#[tokio::test]
async fn status_page_size_is_exact_at_the_byte_boundary() {
    let fake = Arc::new(FakeMc::new());
    let mut client = ready(fake).await;
    let mut original = status();
    original.request_id = "boundary-\"\\\n雪".into();
    for message in &mut original.messages {
        message.message["content"] = "quoted \" slash \\ newline\n雪".repeat(16).into();
        message.raw_message = Some(serde_json::to_string(&message.message).unwrap());
    }
    let wire_bytes = |page: &StepStatus| {
        serde_json::to_vec(&compaction::OpRequest::new("compaction.step", page))
            .unwrap()
            .len()
    };
    let mut empty = original.clone();
    empty.messages.clear();
    empty.more = false;
    let overhead = status_envelope_overhead(&empty).unwrap();
    for count in 0..=original.messages.len() {
        for more in [false, true] {
            let mut page = original.clone();
            page.messages.truncate(count);
            page.more = more;
            let payload = page
                .messages
                .iter()
                .map(compaction::status::message_bytes)
                .sum::<usize>()
                + count.saturating_sub(1);
            assert_eq!(
                status_page_bytes(overhead, payload, more),
                wire_bytes(&page),
                "exact accounting for {count} messages, more={more}"
            );
        }
    }
    // Sweep both sides of every encoded boundary. Equal-to-cap is refused by the
    // negotiated contract; every accepted page must contain whole original messages.
    let boundaries: Vec<usize> = (1..=original.messages.len())
        .map(|count| {
            let mut page = original.clone();
            page.messages.truncate(count);
            page.more = count < original.messages.len();
            wire_bytes(&page)
        })
        .collect();
    for boundary in boundaries {
        for cap in boundary - 1..=boundary + 1 {
            client
                .plan
                .as_mut()
                .unwrap()
                .bundle
                .caps
                .ingress_envelope_bytes = cap;
            match client.status_page(original.clone()) {
                Ok(page) => {
                    assert!(wire_bytes(&page) < cap, "page crosses exact cap {cap}");
                    assert_eq!(page.messages, original.messages[..page.messages.len()]);
                    assert_eq!(page.more, page.messages.len() < original.messages.len());
                    if page.messages.len() < original.messages.len() {
                        let mut next = original.clone();
                        next.messages.truncate(page.messages.len() + 1);
                        next.more = next.messages.len() < original.messages.len();
                        assert!(wire_bytes(&next) >= cap, "page unnecessarily split");
                    }
                }
                Err(Failure::Terminal { code, .. }) => {
                    assert_eq!(code, "provider_message_too_large");
                    assert!(wire_bytes(&original) >= cap);
                }
                Err(error) => panic!("unexpected boundary failure: {error:?}"),
            }
        }
    }
}
#[tokio::test]
async fn protected_and_store_lifecycle_refusals_keep_exact_classification() {
    let fake = Arc::new(FakeMc::new());
    let mut client = ready(fake.clone()).await;
    let s = status();
    fake.push("compaction.step", serde_json::json!({"answer":"refuse","request_id":s.request_id,"code":"window_too_small","provider_code":"protected_tool_results_over_limit","reason":"Protected results cannot fit."}));
    let error = client
        .step(&s, &fence(&s), &sources(&s), Duration::from_secs(2))
        .await
        .err()
        .unwrap();
    assert_eq!(error.http_status(), 400);
    assert_eq!(
        error,
        Failure::Terminal {
            code: "protected_tool_results_over_limit".into(),
            message: "Protected results cannot fit.".into()
        }
    );
    for code in [
        "store_unavailable",
        "store_opening",
        "store_lease_wait",
        "store_open_failed",
    ] {
        fake.replies
            .lock()
            .unwrap()
            .push_back(("compaction.step", Err((code, "Store unavailable".into()))));
        assert!(
            matches!(client.step(&s, &fence(&s), &sources(&s), Duration::from_secs(2)).await, Err(Failure::Unavailable {code:actual,..}) if actual == code)
        );
    }
}
#[tokio::test]
async fn unknown_error_is_retryable_but_never_forwarded() {
    let fake = Arc::new(FakeMc::new());
    let mut client = ready(fake.clone()).await;
    let s = status();
    fake.replies.lock().unwrap().push_back((
        "compaction.step",
        Err((
            "future_refusal",
            format!(
                "{{\"answer\":\"noop\",\"request_id\":\"{}\"}}",
                s.request_id
            ),
        )),
    ));
    let result = client
        .step(&s, &fence(&s), &sources(&s), Duration::from_secs(2))
        .await;
    assert!(
        matches!(result, Err(Failure::Refused {code, retryable:true,..}) if code == "future_refusal")
    );
    assert!(matches!(
        peer_failure("store_future", None, "reason"),
        Failure::Refused {
            retryable: true,
            ..
        }
    ));
}

#[tokio::test]
async fn lineage_not_head_module_error_is_exact_and_non_retryable() {
    let fake = Arc::new(FakeMc::new());
    let mut client = ready(fake.clone()).await;
    let s = status();

    for (code, expected_retryable) in [
        ("lineage_not_head", false),
        ("lineage_not_head_x", true),
        ("invalid_params", false),
    ] {
        fake.replies
            .lock()
            .unwrap()
            .push_back(("compaction.step", Err((code, "module refusal".into()))));
        let result = client
            .step(&s, &fence(&s), &sources(&s), Duration::from_secs(2))
            .await;
        assert!(
            matches!(result, Err(Failure::Refused {code: actual, message, retryable}) if actual == code && message == "module refusal" && retryable == expected_retryable),
            "unexpected classification for {code}"
        );
    }
}

#[tokio::test]
async fn each_role_and_view_read_refusal_is_preserved() {
    let fake = Arc::new(FakeMc::new());
    let mut client = ready(fake.clone()).await;
    let s = status();
    for (code, retryable) in [
        ("window_too_small", false),
        ("misconfigured", false),
        ("history_unreadable", true),
        ("provider_busy", true),
        ("unknown", true),
    ] {
        fake.push("compaction.step",serde_json::json!({"answer":"refuse","request_id":s.request_id,"code":code,"reason":"No safe view"}));
        assert!(
            matches!(client.step(&s, &fence(&s), &sources(&s), Duration::from_secs(2)).await, Err(Failure::Refused {code:actual,retryable:actual_retry,..}) if actual == code && actual_retry == retryable)
        );
    }
    let view: ViewRef = serde_json::from_value(
        vector("compaction")["replacement"]["compaction"]["raw_view"].clone(),
    )
    .unwrap();
    for refusal in vector("compaction")["view_refusals"].as_array().unwrap() {
        let mut reply = refusal.clone();
        reply["request_id"] =
            format!("view-{}-1-0", *client.request_sequence.lock().unwrap()).into();
        fake.push("compaction.view.read", reply);
        let failure = client
            .read_view(&view, Instant::now() + Duration::from_secs(2))
            .await
            .err()
            .unwrap();
        assert_eq!(failure, Failure::local(refusal["code"].as_str().unwrap()));
    }
    assert_eq!(view.byte_length, 34);
}
#[test]
fn capability_missing_pin_or_drift_fails_attach_by_name() {
    let b = bundle();
    let d = discovery(&b);
    let transform = serde_json::from_value(d.clone()).unwrap();
    let comp = serde_json::from_value(d).unwrap();
    assert_eq!(
        crate::attach_check::freeze_step_bundle(&transform, &comp, &b).unwrap(),
        b
    );
    let mut missing = b.clone();
    missing.epochs.remove("tagger");
    assert!(crate::attach_check::freeze_step_bundle(&transform, &comp, &missing).is_err());
    let mut drift = b;
    drift.cache_policy_revision = "another-policy".into();
    assert!(crate::attach_check::freeze_step_bundle(&transform, &comp, &drift).is_err());
}

#[tokio::test]
async fn ledger_sources_feed_codec_sidecars_without_reserializing() {
    use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
    use thalamus_core::mid::cc_step_state::{Scope, StepLedger};
    let path = std::env::temp_dir().join(format!(
        "thalamus-step-client-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&path).unwrap();
    let descriptor = StorageDescriptor {
        module_id: "thalamus".into(),
        storage_namespace: "thalamus".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: path.join("store.db").to_string_lossy().into_owned(),
        },
    };
    let ledger = StepLedger::open(&descriptor).unwrap();
    let scope = Scope {
        project: "/project".into(),
        conversation_key: "s".into(),
        epoch: 0,
    };
    let actor = ledger.actor(&scope).await.unwrap();
    for case in vector("messages")["messages"].as_array().unwrap() {
        let message: compaction::status::StatusMessage =
            serde_json::from_value(case["message"].clone()).unwrap();
        let source = SourceMessage {
            ordinal: message.ordinal,
            mid: message.mid,
            ingest: message.raw_message.clone().unwrap().into_bytes(),
            provenance: message.raw_message.unwrap().into_bytes(),
        };
        actor.admit(source).unwrap();
    }
    let client = ready(Arc::new(FakeMc::new())).await;
    let geometry = thalamus_core::transform::TransformGeometry {
        usable_soft: 150000,
        usable_hard: 200000,
        derivation: "provider-observed".into(),
    };
    let built = adapters::status_from_sources(
        &actor.sources().unwrap(),
        &actor.lineage_id(),
        client.plan().unwrap(),
        adapters::StatusInput {
            request_id: "r1",
            step_id: "step1",
            request_body: &request_body(),
            geometry: &geometry,
            context_window: Some(200000),
            estimate: compaction::status::Estimate::new(1),
            after_ordinal: None,
            now: 42,
        },
    )
    .unwrap();
    for (message, case) in built
        .messages
        .iter()
        .zip(vector("messages")["messages"].as_array().unwrap())
    {
        assert_eq!(
            message.raw_message.as_ref().unwrap(),
            case["message"]["raw_message"].as_str().unwrap()
        );
    }
    assert_eq!(built.messages.len(), 3);
    drop(actor);
    drop(ledger);
    std::fs::remove_dir_all(path).unwrap();
}
#[tokio::test]
async fn geometry_vectors_and_expired_fence_refuse_before_publication() {
    let fake = Arc::new(FakeMc::new());
    let mut client = ready(fake.clone()).await;
    for case in vector("compaction")["geometry_refusals"]
        .as_array()
        .unwrap()
    {
        let mut s = status();
        s.context_window = Some(200000);
        s.geometry = serde_json::from_value(case["geometry"].clone()).unwrap();
        assert!(
            matches!(client.step(&s,&fence(&s),&sources(&s),Duration::from_secs(2)).await,Err(Failure::Refused {code,..}) if code == "geometry")
        );
    }
    let s = status();
    let mut expired = fence(&s);
    expired.newest_deadline_ms = Some(42);
    fake.push(
        "compaction.step",
        serde_json::json!({"answer":"noop","request_id":s.request_id}),
    );
    assert!(
        matches!(client.step(&s,&expired,&sources(&s),Duration::from_secs(2)).await,Err(Failure::Refused {code,..}) if code == "late")
    );
}

#[tokio::test]
async fn changed_ingress_sidecar_or_frontier_is_refused_without_a_send() {
    let fake = Arc::new(FakeMc::new());
    let mut client = ready(fake.clone()).await;
    let original = status();
    let held = sources(&original);
    let mut s = original.clone();
    s.messages[0].raw_message = Some("{\"role\":\"user\",\"content\":\"edited\"}".into());
    assert!(
        matches!(client.step(&s,&fence(&s),&held,Duration::from_secs(2)).await,Err(Failure::Refused {code,..}) if code == "source_fence")
    );
    let mut s = original;
    s.newest.as_mut().unwrap().mid = "wrong".into();
    assert!(
        matches!(client.step(&s,&fence(&s),&held,Duration::from_secs(2)).await,Err(Failure::Refused {code,..}) if code == "source_fence")
    );
    assert_eq!(fake.calls.lock().unwrap().len(), 3);
}
#[test]
fn channel2_prepared_publication_is_not_delivery() {
    let mut p = publication();
    p.dispatch = thalamus_core::mid::cc_step_state::DispatchState::Prepared;
    assert!(adapters::Channel2Ack::after_headers(
        "notice-1",
        &bundle().provider_generation,
        "l1",
        "dispatch-1",
        compaction::notice::PublishedView {
            view_id: "view1".into(),
            version: 1
        },
        &p,
        200
    )
    .is_none());
}
