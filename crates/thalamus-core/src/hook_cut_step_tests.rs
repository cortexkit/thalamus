use super::*;
use crate::mid::cc_step_state::{Scope, StepLedger};
use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Fake {
    answer: Value,
    reads: std::collections::HashMap<String, String>,
    calls: AtomicUsize,
}

#[async_trait]
impl CompactionSource for Fake {
    async fn compaction_step(&self, _: &CompactionCall) -> Result<Vec<u8>, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(serde_json::to_vec(&self.answer).unwrap())
    }
    async fn read_view(&self, _: &CompactionCall, view: &ViewRef) -> Result<String, String> {
        self.reads
            .get(&view.view_id)
            .cloned()
            .ok_or("unknown immutable view".into())
    }
}

fn store(dir: &tempfile::TempDir) -> Arc<SqliteStore> {
    Arc::new(
        cortexkit_store::open_sqlite(&StorageDescriptor {
            module_id: "thalamus".into(),
            storage_namespace: "thalamus".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: dir.path().join("cut.db").to_string_lossy().into_owned(),
            },
        })
        .unwrap(),
    )
}

fn scope() -> Scope {
    Scope {
        project: "/project".into(),
        conversation_key: "sess".into(),
        epoch: 0,
    }
}

fn messages() -> Vec<SourceMessage> {
    [
        r#"{"role":"user","content":"u0"}"#,
        r#"{"role":"assistant","content":[{"type":"thinking","thinking":"secret","signature":"sig"},{"type":"tool_use","id":"t1","name":"Read","input":{}}]}"#,
        r#"{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"file"}]}"#,
        r#"{"role":"assistant","content":"done"}"#,
        r#"{"role":"user","content":"u1"}"#,
        r#"{"role":"assistant","content":"a1"}"#,
    ].iter().enumerate().map(|(i, m)| SourceMessage::native(i as u64, m.as_bytes().to_vec(), m.as_bytes().to_vec())).collect()
}

fn snapshot(scope: &Scope, messages: Vec<SourceMessage>) -> Snapshot {
    Snapshot {
        session_id: "sess".into(),
        agent_id: None,
        lineage_id: scope.lineage_id(),
        messages,
        prefix: vec![],
        profile: "claude-code-anthropic".into(),
        profile_generation: "pg".into(),
        provider_generation: "mg".into(),
    }
}

fn request(snapshot: &Snapshot) -> CutRequest {
    CutRequest {
        protocol_version: PROTOCOL_VERSION,
        session_id: "sess".into(),
        agent_id: None,
        trigger: "auto".into(),
        messages: snapshot
            .messages
            .iter()
            .enumerate()
            .map(|(i, m)| {
                let n = native(&m.ingest).unwrap();
                HookMessage {
                    role: n.role,
                    text: n.text,
                    tool_use_ids: n.calls,
                    tool_result_ids: n.results,
                    handle: format!("h{i}"),
                }
            })
            .collect(),
    }
}

fn call(snapshot: &Snapshot) -> CompactionCall {
    CompactionCall {
        request_id: "r1".into(),
        lineage_id: snapshot.lineage_id.clone(),
        frontier: snapshot.messages.last().unwrap().ordinal,
        last_applied_view: None,
        status: json!({"geometry": "provided-by-role-client"}),
    }
}

fn view_ref(id: &str, bytes: &str) -> ViewRef {
    ViewRef {
        view_id: id.into(),
        version: 1,
        byte_length: bytes.len() as u64,
        sha256: digest(bytes.as_bytes()),
    }
}

const HEAD: &str = "[ {\"role\" : \"user\", \"content\" : \"HEAD\\nunchanged\"} ]";
const WIRE: &str = "[ {\"role\" : \"user\", \"content\" : \"FULL RANGE VIEW\"} ]";

fn replacement(snapshot: &Snapshot, request: &CutRequest, end: usize, part: u64) -> Value {
    let endpoint = Endpoint {
        message_id: snapshot.messages[end].mid.clone(),
        part_index: part,
    };
    let retained: Vec<_> = snapshot.messages[end + 1..]
        .iter()
        .zip(&request.messages[end + 1..])
        .flat_map(|(m, h)| {
            (0..native(&m.ingest).unwrap().parts)
                .map(|part_index| contract::RetainedPart {
                    endpoint: Endpoint {
                        message_id: m.mid.clone(),
                        part_index: part_index as u64,
                    },
                    engine_handle: h.handle.clone(),
                })
                .collect::<Vec<_>>()
        })
        .collect();
    json!({
        "answer":"compaction_message", "request_id":"r1",
        "compaction": {"compaction_id":"c1", "version":1, "range":{"from":0,"to":6}, "replacement":[], "raw_view": FrozenView {
            view: view_ref("v1", WIRE), profile: snapshot.profile.clone(), profile_generation: snapshot.profile_generation.clone(),
            provider_generation: snapshot.provider_generation.clone(), lineage_id: snapshot.lineage_id.clone(), endpoint: endpoint.clone(),
            payload: contract::RawPayload::Inline { bytes: WIRE.into() }, cut_replacement_ref: Some(view_ref("head1", HEAD)), retained_tail: Some(retained),
        }},
        "coverage":{"end_mid":endpoint.message_id,"ordinal":snapshot.messages[end].ordinal,"endpoint":endpoint}
    })
}

fn service(store: Arc<SqliteStore>, answer: Value) -> (CompactionCutService, Arc<Fake>) {
    let fake = Arc::new(Fake {
        answer,
        reads: [("head1".into(), HEAD.into()), ("v1".into(), WIRE.into())].into(),
        calls: AtomicUsize::new(0),
    });
    (
        CompactionCutService {
            journal: CutJournal::from_shared(store).unwrap(),
            source: fake.clone(),
            timeout: Duration::from_secs(1),
        },
        fake,
    )
}

async fn admit(actor: &LineageActor<'_>, snapshot: &Snapshot) {
    for source in &snapshot.messages {
        actor.admit(source.clone()).unwrap();
    }
}

#[tokio::test]
async fn no_change_leaves_transcript_and_ids() {
    let dir = tempfile::tempdir().unwrap();
    let db = store(&dir);
    let ledger = StepLedger::from_shared(db.clone()).unwrap();
    let scope = scope();
    let actor = ledger.actor(&scope).await.unwrap();
    let snapshot = snapshot(&scope, messages());
    let request = request(&snapshot);
    admit(&actor, &snapshot).await;
    let (service, fake) = service(db, json!({"answer":"noop","request_id":"r1"}));
    assert!(matches!(
        service
            .cut(&actor, &snapshot, &request, &call(&snapshot))
            .await,
        CutResponse::Decline { .. }
    ));
    assert_eq!(actor.sources().unwrap(), snapshot.messages);
    assert!(service.journal.load(&actor).unwrap().is_none());
    assert_eq!(fake.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn exact_replacement_keeps_ids_and_serves_frozen_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let db = store(&dir);
    let ledger = StepLedger::from_shared(db.clone()).unwrap();
    let scope = scope();
    let actor = ledger.actor(&scope).await.unwrap();
    let snapshot = snapshot(&scope, messages());
    let request = request(&snapshot);
    admit(&actor, &snapshot).await;
    let (service, _) = service(db, replacement(&snapshot, &request, 3, 0));
    let CutResponse::Replacement { replacement: reply } = service
        .cut(&actor, &snapshot, &request, &call(&snapshot))
        .await
    else {
        panic!("exact replacement declined")
    };
    assert_eq!(reply.index, 4);
    assert_eq!(reply.endpoint.message_id, snapshot.messages[3].mid);
    assert_eq!(reply.kept_handles, vec!["h4", "h5"]);
    assert_eq!(
        reply.messages,
        vec![HostText {
            role: "user".into(),
            text: "HEAD\nunchanged".into()
        }]
    );
    assert!(reply.receipt.starts_with("cc-cut-"));
    assert_eq!(actor.sources().unwrap(), snapshot.messages);
    let record = service.journal.load(&actor).unwrap().unwrap();
    assert!(!record.applied);
    assert_eq!(record.wire, WIRE);
    assert_eq!(record.head, HEAD);
    let observed = vec![
        br#"{"role":"user","content":[{"type":"text","text":"HEAD\nunchanged"}]}"#.to_vec(),
        snapshot.messages[4].ingest.clone(),
        snapshot.messages[5].ingest.clone(),
    ];
    let installed: InstalledView = service
        .journal
        .recover(&actor, &observed)
        .unwrap()
        .0
        .unwrap();
    assert_eq!(installed.view_bytes, WIRE);
    assert_eq!(installed.kept, snapshot.messages[4..]);
    assert_eq!(installed.range.to, 6);
    assert_eq!(installed.compaction_id, "c1");
    assert_eq!(installed.view, reply.view);
    assert_eq!(actor.next_ordinal().unwrap(), 6);
}

#[tokio::test]
async fn partial_endpoint_declines_without_snapping() {
    let dir = tempfile::tempdir().unwrap();
    let db = store(&dir);
    let ledger = StepLedger::from_shared(db.clone()).unwrap();
    let scope = scope();
    let actor = ledger.actor(&scope).await.unwrap();
    let mut originals = messages();
    let bytes = br#"{"role":"assistant","content":[{"type":"text","text":"done"},{"type":"text","text":" more"}]}"#.to_vec();
    originals[3] = SourceMessage::native(3, bytes.clone(), bytes);
    let snapshot = snapshot(&scope, originals);
    let request = request(&snapshot);
    admit(&actor, &snapshot).await;
    let (service, _) = service(db, replacement(&snapshot, &request, 3, 0));
    assert_eq!(
        service
            .cut(&actor, &snapshot, &request, &call(&snapshot))
            .await,
        CutResponse::decline("partial message endpoint")
    );
    assert!(service.journal.load(&actor).unwrap().is_none());
}

#[tokio::test]
async fn mid_arc_and_unknown_endpoints_decline() {
    let dir = tempfile::tempdir().unwrap();
    let db = store(&dir);
    let ledger = StepLedger::from_shared(db.clone()).unwrap();
    let scope = scope();
    let actor = ledger.actor(&scope).await.unwrap();
    let snapshot = snapshot(&scope, messages());
    let request = request(&snapshot);
    admit(&actor, &snapshot).await;
    for (end, part) in [(1, 1), (2, 0), (3, 9)] {
        let (service, _) = service(db.clone(), replacement(&snapshot, &request, end, part));
        assert!(matches!(
            service
                .cut(&actor, &snapshot, &request, &call(&snapshot))
                .await,
            CutResponse::Decline { .. }
        ));
        assert!(service.journal.load(&actor).unwrap().is_none());
    }
    let mut answer = replacement(&snapshot, &request, 3, 0);
    answer["coverage"]["end_mid"] = json!("unknown");
    let (service, _) = service(db, answer);
    assert!(matches!(
        service
            .cut(&actor, &snapshot, &request, &call(&snapshot))
            .await,
        CutResponse::Decline { .. }
    ));
}

#[tokio::test]
async fn digest_is_checked_before_issue() {
    let dir = tempfile::tempdir().unwrap();
    let db = store(&dir);
    let ledger = StepLedger::from_shared(db.clone()).unwrap();
    let scope = scope();
    let actor = ledger.actor(&scope).await.unwrap();
    let snapshot = snapshot(&scope, messages());
    let request = request(&snapshot);
    admit(&actor, &snapshot).await;
    for field in ["sha256", "byte_length"] {
        let mut answer = replacement(&snapshot, &request, 3, 0);
        answer["compaction"]["raw_view"][field] = if field == "sha256" {
            json!("0".repeat(64))
        } else {
            json!(1)
        };
        let (service, _) = service(db.clone(), answer);
        assert_eq!(
            service
                .cut(&actor, &snapshot, &request, &call(&snapshot))
                .await,
            CutResponse::decline("replacement digest mismatch")
        );
        assert!(service.journal.load(&actor).unwrap().is_none());
    }
}

#[tokio::test]
async fn issued_then_applied_crash_recovers_without_double_cut() {
    let dir = tempfile::tempdir().unwrap();
    let db = store(&dir);
    let ledger = StepLedger::from_shared(db.clone()).unwrap();
    let scope = scope();
    let actor = ledger.actor(&scope).await.unwrap();
    let snapshot = snapshot(&scope, messages());
    let request = request(&snapshot);
    admit(&actor, &snapshot).await;
    let (initial, fake) = service(db.clone(), replacement(&snapshot, &request, 3, 0));
    let issued = initial
        .cut(&actor, &snapshot, &request, &call(&snapshot))
        .await;
    assert_eq!(fake.calls.load(Ordering::SeqCst), 1);
    drop(initial);
    drop(actor);
    drop(ledger);
    drop(db);
    let db = store(&dir);
    let ledger = StepLedger::from_shared(db.clone()).unwrap();
    let actor = ledger.actor(&scope).await.unwrap();
    let (restarted, fake) = service(db, json!({"answer":"noop","request_id":"r1"}));
    assert_eq!(
        restarted
            .cut(&actor, &snapshot, &request, &call(&snapshot))
            .await,
        issued
    );
    assert_eq!(fake.calls.load(Ordering::SeqCst), 0);
    let full: Vec<_> = snapshot.messages.iter().map(|m| m.ingest.clone()).collect();
    let (uninstalled, recovered_sources) = restarted.journal.recover(&actor, &full).unwrap();
    assert!(uninstalled.is_none());
    assert_eq!(recovered_sources, snapshot.messages);
    let observed = vec![
        br#"{"role":"user","content":"HEAD\nunchanged"}"#.to_vec(),
        snapshot.messages[4].ingest.clone(),
        snapshot.messages[5].ingest.clone(),
    ];
    let (installed, recovered_sources) = restarted.journal.recover(&actor, &observed).unwrap();
    assert_eq!(recovered_sources, snapshot.messages);
    let installed = installed.unwrap();
    assert_eq!(
        restarted
            .journal
            .recover(&actor, &observed)
            .unwrap()
            .0
            .unwrap()
            .view_bytes,
        installed.view_bytes
    );
    assert!(restarted.journal.load(&actor).unwrap().unwrap().applied);
    assert_eq!(actor.sources().unwrap(), snapshot.messages);
    assert!(matches!(
        restarted
            .cut(&actor, &snapshot, &request, &call(&snapshot))
            .await,
        CutResponse::Decline { .. }
    ));
    assert_eq!(fake.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn precompute_bad_binding_and_ambiguous_alignment_decline() {
    let dir = tempfile::tempdir().unwrap();
    let db = store(&dir);
    let ledger = StepLedger::from_shared(db.clone()).unwrap();
    let scope = scope();
    let actor = ledger.actor(&scope).await.unwrap();
    let snapshot = snapshot(&scope, messages());
    let mut request = request(&snapshot);
    admit(&actor, &snapshot).await;
    let (service, fake) = service(db, replacement(&snapshot, &request, 3, 0));
    request.trigger = "precompute".into();
    assert!(matches!(
        service
            .cut(&actor, &snapshot, &request, &call(&snapshot))
            .await,
        CutResponse::Decline { .. }
    ));
    request.trigger = "auto".into();
    request.agent_id = Some("other".into());
    assert!(matches!(
        service
            .cut(&actor, &snapshot, &request, &call(&snapshot))
            .await,
        CutResponse::Decline { .. }
    ));
    assert_eq!(fake.calls.load(Ordering::SeqCst), 0);
    request.agent_id = None;
    request.messages[4].handle = request.messages[5].handle.clone();
    assert!(matches!(
        service
            .cut(&actor, &snapshot, &request, &call(&snapshot))
            .await,
        CutResponse::Decline { .. }
    ));
    assert!(service.journal.load(&actor).unwrap().is_none());
}

#[test]
fn published_contract_vector_decodes_exact_fields_and_digest() {
    let vector: Value =
        serde_json::from_str(include_str!("hook_cut/fixtures/claude-code.json")).unwrap();
    let StepAnswer::CompactionMessage {
        compaction,
        coverage,
        ..
    } = contract::parse_answer(&serde_json::to_vec(&vector["replacement"]).unwrap(), "r1").unwrap()
    else {
        panic!("published replacement did not decode")
    };
    let view = compaction.raw_view.unwrap();
    assert_eq!(view.endpoint, coverage.unwrap().endpoint.unwrap());
    assert_eq!(view.endpoint.part_index, 0);
    assert_eq!(view.cut_replacement_ref.as_ref().unwrap().view_id, "head1");
    assert_eq!(view.retained_tail, Some(vec![]));
    let contract::RawPayload::Inline { bytes } = &view.payload else {
        panic!("inline vector")
    };
    contract::check_bytes(&view.view, bytes.as_bytes()).unwrap();
    assert_eq!(bytes, "[{\"role\":\"user\",\"content\":\"head\"}]");
    assert!(contract::parse_answer(
        &serde_json::to_vec(&vector["replacement"]).unwrap(),
        "wrong-request"
    )
    .is_err());
}

#[test]
fn summary_refusal_is_managed_only_and_retryable() {
    let refusal = managed_summary_refusal(true, true).unwrap();
    assert_eq!(refusal.status, 503);
    assert!(refusal.retryable);
    assert_eq!(refusal.code, "managed_summary_requires_compaction_hook");
    assert!(managed_summary_refusal(false, true).is_none());
    assert!(managed_summary_refusal(true, false).is_none());
}

#[tokio::test]
async fn reference_payload_is_verified_and_kept_mapping_is_required() {
    let dir = tempfile::tempdir().unwrap();
    let db = store(&dir);
    let ledger = StepLedger::from_shared(db.clone()).unwrap();
    let scope = scope();
    let actor = ledger.actor(&scope).await.unwrap();
    let snapshot = snapshot(&scope, messages());
    let request = request(&snapshot);
    admit(&actor, &snapshot).await;
    let mut answer = replacement(&snapshot, &request, 3, 0);
    answer["compaction"]["raw_view"]["payload"] =
        json!({"kind":"reference","view":view_ref("v1", WIRE)});
    let (service, _) = service(db.clone(), answer);
    assert!(matches!(
        service
            .cut(&actor, &snapshot, &request, &call(&snapshot))
            .await,
        CutResponse::Replacement { .. }
    ));
    let record = service.journal.load(&actor).unwrap().unwrap();
    assert_eq!(record.wire, WIRE);
    let mut wrong = request.clone();
    wrong.messages[4].text = "changed tail".into();
    assert!(matches!(
        service
            .cut(&actor, &snapshot, &wrong, &call(&snapshot))
            .await,
        CutResponse::Decline { .. }
    ));
    let changed = vec![
        br#"{"role":"user","content":"HEAD\nunchanged"}"#.to_vec(),
        snapshot.messages[4].ingest.clone(),
        br#"{"role":"assistant","content":"changed"}"#.to_vec(),
    ];
    assert!(service
        .journal
        .recover(&actor, &changed)
        .unwrap()
        .0
        .is_none());
    assert!(!service.journal.load(&actor).unwrap().unwrap().applied);
}

#[tokio::test]
async fn malformed_wait_refuse_and_mismatched_views_never_issue() {
    let dir = tempfile::tempdir().unwrap();
    let db = store(&dir);
    let ledger = StepLedger::from_shared(db.clone()).unwrap();
    let scope = scope();
    let actor = ledger.actor(&scope).await.unwrap();
    let snapshot = snapshot(&scope, messages());
    let request = request(&snapshot);
    admit(&actor, &snapshot).await;
    let mut answers = vec![
        json!({"answer":"wait","request_id":"r1","reason":"busy","bound_ms":999999}),
        json!({"answer":"refuse","request_id":"r1","code":"unavailable","reason":"offline"}),
        json!({"answer":"noop","request_id":"old"}),
        json!({"answer":"unknown","request_id":"r1"}),
    ];
    for field in [
        "lineage_id",
        "profile_generation",
        "provider_generation",
        "retained_tail",
        "cut_replacement_ref",
        "version",
    ] {
        let mut answer = replacement(&snapshot, &request, 3, 0);
        answer["compaction"]["raw_view"][field] = match field {
            "retained_tail" => json!([]),
            "cut_replacement_ref" => Value::Null,
            "version" => json!(2),
            _ => json!("different"),
        };
        answers.push(answer);
    }
    for answer in answers {
        let (service, _) = service(db.clone(), answer);
        assert!(matches!(
            service
                .cut(&actor, &snapshot, &request, &call(&snapshot))
                .await,
            CutResponse::Decline { .. }
        ));
        assert!(service.journal.load(&actor).unwrap().is_none());
    }
}

#[test]
fn repeated_alignment_signed_partial_groups_and_opaque_head_decline() {
    let scope = scope();
    let mut snapshot = snapshot(&scope, messages());
    let mut request = request(&snapshot);
    snapshot.messages[5] = snapshot.messages[3].clone();
    assert!(exact_index(
        &snapshot,
        &request.messages,
        &Endpoint {
            message_id: snapshot.messages[3].mid.clone(),
            part_index: 0
        }
    )
    .is_err());
    request.messages.pop();
    assert!(exact_index(
        &snapshot,
        &request.messages,
        &Endpoint {
            message_id: snapshot.messages[0].mid.clone(),
            part_index: 0
        }
    )
    .is_err());
    assert!(host_text(r#"[{"role":"assistant","content":[{"type":"thinking","thinking":"new","signature":"new"}]}]"#).is_err());
    assert!(host_text(r#"[{"role":"user","content":"head","unknown":true}]"#).is_err());
}

fn hook_entry(
    role: &str,
    text: &str,
    calls: &[&str],
    results: &[&str],
    handle: &str,
) -> HookMessage {
    HookMessage {
        role: role.into(),
        text: text.into(),
        tool_use_ids: calls.iter().map(|id| id.to_string()).collect(),
        tool_result_ids: results.iter().map(|id| id.to_string()).collect(),
        handle: handle.into(),
    }
}

/// At compaction Claude Code's transcript normally ends with the latest assistant reply,
/// sometimes followed by that reply's tool results, none of which a provider request has
/// carried yet. Those entries are not admitted, so they cannot align with the snapshot;
/// they must stay verbatim in the kept tail with their engine handles, and the cut must
/// still happen at MC's exact endpoint.
#[tokio::test]
async fn unadmitted_trailing_reply_and_tool_result_stay_as_tail() {
    let trailers = [
        vec![hook_entry("assistant", "latest reply", &[], &[], "h6")],
        vec![
            hook_entry("assistant", "", &["t9"], &[], "h6"),
            hook_entry("user", "", &[], &["t9"], "h7"),
        ],
    ];
    for trailing in trailers {
        let dir = tempfile::tempdir().unwrap();
        let db = store(&dir);
        let ledger = StepLedger::from_shared(db.clone()).unwrap();
        let scope = scope();
        let actor = ledger.actor(&scope).await.unwrap();
        let snapshot = snapshot(&scope, messages());
        let mut request = request(&snapshot);
        admit(&actor, &snapshot).await;
        let (service, _) = service(db, replacement(&snapshot, &request, 3, 0));
        let expected_kept: Vec<String> = ["h4", "h5"]
            .into_iter()
            .map(String::from)
            .chain(trailing.iter().map(|entry| entry.handle.clone()))
            .collect();
        request.messages.extend(trailing);
        let CutResponse::Replacement { replacement: reply } = service
            .cut(&actor, &snapshot, &request, &call(&snapshot))
            .await
        else {
            panic!("a transcript ending past the admitted snapshot must still cut")
        };
        assert_eq!(reply.index, 4, "the cut stays at MC's exact endpoint");
        assert_eq!(reply.kept_handles, expected_kept);
        assert_eq!(reply.endpoint.message_id, snapshot.messages[3].mid);
    }
}

/// The trailing entries never relax the admitted part: a changed admitted message, an
/// endpoint the snapshot does not hold, or a trailing tool result answering a removed
/// call still declines.
#[tokio::test]
async fn trailing_entries_do_not_relax_the_admitted_alignment() {
    let dir = tempfile::tempdir().unwrap();
    let db = store(&dir);
    let ledger = StepLedger::from_shared(db.clone()).unwrap();
    let scope = scope();
    let actor = ledger.actor(&scope).await.unwrap();
    let snapshot = snapshot(&scope, messages());
    let base = request(&snapshot);
    admit(&actor, &snapshot).await;

    let mut changed = base.clone();
    changed.messages[2].tool_result_ids = vec!["other".into()];
    changed
        .messages
        .push(hook_entry("assistant", "latest", &[], &[], "h6"));
    let mut crossing = base.clone();
    crossing
        .messages
        .push(hook_entry("user", "", &[], &["t1"], "h6"));
    for request in [changed, crossing] {
        let (service, _) = service(db.clone(), replacement(&snapshot, &base, 3, 0));
        assert!(matches!(
            service
                .cut(&actor, &snapshot, &request, &call(&snapshot))
                .await,
            CutResponse::Decline { .. }
        ));
        assert!(service.journal.load(&actor).unwrap().is_none());
    }

    let mut unknown = base.clone();
    unknown
        .messages
        .push(hook_entry("assistant", "latest", &[], &[], "h6"));
    assert!(exact_index(
        &snapshot,
        &unknown.messages,
        &Endpoint {
            message_id: "not-admitted".into(),
            part_index: 0,
        }
    )
    .is_err());
}
