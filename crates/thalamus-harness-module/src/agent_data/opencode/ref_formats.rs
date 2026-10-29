use super::*;
use crate::app_reader::resolve::Entorhinal;
use cortexkit_agent_identity::{AgentSessionForRefParams, AgentSessionForRefReply};
use cortexkit_project_identity::{Refusal, RefusalCode as IdentityRefusal, Success};

struct Registry {
    replies: BTreeMap<(String, String), Value>,
    calls: Mutex<Vec<Value>>,
}
impl Registry {
    fn for_head(old: &Ref, new: &Ref, harness: &str, native: &str, root: &str) -> Self {
        Self {
            replies: [old, new]
                .into_iter()
                .map(|r| {
                    let binding: AgentSessionForRefReply = serde_json::from_value(json!({
                        "agent_id":"agent-1", "ref_kind":r.ref_kind, "ref":r.r#ref,
                        "harness":harness, "session_id":native, "project_root":root,
                        "incarnation":"test", "heldOn":"source"
                    }))
                    .unwrap();
                    (
                        (r.ref_kind.clone(), r.r#ref.clone()),
                        serde_json::to_value(Success::new(binding)).unwrap(),
                    )
                })
                .collect(),
            calls: Mutex::new(Vec::new()),
        }
    }
}
#[async_trait::async_trait]
impl Entorhinal for Registry {
    async fn request(
        &self,
        method: &str,
        params: Value,
    ) -> std::result::Result<Value, thalamus_app_reader::source::ReadError> {
        assert_eq!(method, "agent.session_for_ref");
        let query: AgentSessionForRefParams = serde_json::from_value(params.clone()).unwrap();
        self.calls.lock().unwrap().push(params);
        Ok(self
            .replies
            .get(&(query.ref_kind, query.session_ref))
            .cloned()
            .unwrap_or_else(|| {
                serde_json::to_value(Refusal::new(
                    IdentityRefusal::NotFound,
                    "unknown ref".to_string(),
                    None,
                ))
                .unwrap()
            }))
    }
}

fn new_reference() -> Ref {
    Ref::new(
        "opencode-session",
        cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
            runner: crate::MODULE_ID,
            harness: "opencode",
            session: "ses_root",
        }),
    )
}

fn request_bytes(op: Op, cut: &str, reference: &Ref) -> Vec<u8> {
    let mut params = json!({"refs":[reference], "cutId":cut});
    match op {
        Op::Describe => params = json!({}),
        Op::Busy => {
            params.as_object_mut().unwrap().remove("cutId");
        }
        Op::Release => params["holder"] = json!("receiver"),
        _ => {}
    }
    serde_json::to_vec(&json!({"method":op.method(), "params":params})).unwrap()
}

async fn call(
    fixture: &Fixture,
    op: Op,
    cut: &str,
    reference: &Ref,
    door: Arc<dyn Door + Send + Sync>,
    registry: Arc<Registry>,
) -> std::result::Result<Value, ErrorBody> {
    // Keep the transport boundary as bytes so captured participant requests can
    // replace the typed requests without changing the dispatcher under test.
    let bytes = request_bytes(op, cut, reference);
    call_bytes(fixture, bytes, door, registry).await
}

async fn call_bytes(
    fixture: &Fixture,
    bytes: Vec<u8>,
    door: Arc<dyn Door + Send + Sync>,
    registry: Arc<Registry>,
) -> std::result::Result<Value, ErrorBody> {
    let ledger = fixture.ledger.clone();
    let participant = fixture.participant.clone();
    tokio::task::spawn_blocking(move || {
        crate::agent_data::dispatch_with_lookup(
            Some(&ledger),
            Some(&Principal::Reserved {
                module_id: "entorhinal".into(),
            }),
            &bytes,
            door.as_ref(),
            Some(&crate::agent_data::Participant {
                opencode: Some(participant),
                backup: None,
            }),
            &NativeFiles::from_home(),
            Some(registry.as_ref()),
        )
    })
    .await
    .unwrap()
}

fn assert_echo(value: &Value, reference: &Ref, frozen: &str) -> usize {
    match value {
        Value::Array(values) => values
            .iter()
            .map(|v| assert_echo(v, reference, frozen))
            .sum(),
        Value::Object(object) => {
            let mut count = 0;
            for key in ["ref", "sessionRef"] {
                if let Some(actual) = object.get(key) {
                    let expected = if key == "ref" {
                        reference.r#ref.as_str()
                    } else {
                        frozen
                    };
                    assert_eq!(
                        actual.as_str().unwrap().as_bytes(),
                        expected.as_bytes(),
                        "{value}"
                    );
                    count += 1;
                }
            }
            if let Some(kind) = object.get("ref_kind") {
                assert_eq!(
                    kind.as_str().unwrap().as_bytes(),
                    reference.ref_kind.as_bytes()
                );
            }
            count
                + object
                    .values()
                    .map(|v| assert_echo(v, reference, frozen))
                    .sum::<usize>()
        }
        _ => 0,
    }
}

#[tokio::test]
async fn both_reference_formats_move_one_head_and_echo_each_request() {
    for new_first in [false, true] {
        let mut source = Fixture::new(true);
        let mut target = Fixture::new(false);
        let old = source.reference.clone();
        let new = new_reference();
        assert_ne!(old, new);
        let registry = Arc::new(Registry::for_head(
            &old,
            &new,
            "opencode",
            "ses_root",
            "/same/./repo",
        ));
        let refs = if new_first {
            [&new, &old]
        } else {
            [&old, &new]
        };
        let server = Server::new(source.config.database.clone()).await;
        source.use_server(&server.url);
        let fake = Arc::new(FakeDoor::default());
        let door: Arc<dyn Door + Send + Sync> = Arc::new(EngramDoor::new(fake.client()));
        call(
            &source,
            Op::Describe,
            CUT,
            refs[0],
            door.clone(),
            registry.clone(),
        )
        .await
        .unwrap();
        for reference in refs {
            let result = call(
                &source,
                Op::Busy,
                CUT,
                reference,
                door.clone(),
                registry.clone(),
            )
            .await
            .unwrap();
            assert_eq!(result["refs"][0]["state"], "idle");
        }
        for op in [Op::Prepare, Op::Status, Op::Export] {
            for reference in refs {
                let result = call(&source, op, CUT, reference, door.clone(), registry.clone())
                    .await
                    .unwrap();
                let echoes = assert_echo(&result, reference, &old.r#ref);
                if matches!(op, Op::Prepare | Op::Export) {
                    assert!(echoes > 0);
                }
            }
            source.reopen();
        }
        fake.publish(CUT);
        for op in [Op::Diverged, Op::Import, Op::Status, Op::Activate] {
            for reference in refs.into_iter().rev() {
                let result = call(&target, op, CUT, reference, door.clone(), registry.clone())
                    .await
                    .unwrap();
                let echoes = assert_echo(&result, reference, &old.r#ref);
                if op == Op::Import {
                    assert!(echoes > 0);
                }
                if op == Op::Diverged {
                    assert_eq!(result["refs"][0]["state"], "at_cut");
                }
            }
            target.reopen();
        }
        assert_eq!(source.rows(), target.rows());
        for reference in refs {
            call(
                &source,
                Op::Release,
                CUT,
                reference,
                door.clone(),
                registry.clone(),
            )
            .await
            .unwrap();
        }
        for fixture in [&source, &target] {
            fixture
                .store
                .with_conn(|c| {
                    let keys = c
                        .prepare(
                            "SELECT ref FROM oc_agent_bundle UNION SELECT ref FROM oc_agent_stream",
                        )?
                        .query_map([], |r| r.get::<_, String>(0))?
                        .collect::<std::result::Result<Vec<_>, _>>()?;
                    assert_eq!(keys, vec![old.r#ref.clone()]);
                    Ok(())
                })
                .unwrap();
        }
        let calls = fake.calls();
        assert!(calls
            .iter()
            .any(|(_, params)| params["sessionRef"] == old.r#ref));
        assert!(calls
            .iter()
            .all(|(_, params)| params.get("sessionRef").is_none_or(|r| r == &old.r#ref)));
        assert!(registry
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|p| p["ref"] == new.r#ref));
        drop(calls);
        server.stop().await;
    }
}

#[tokio::test]
async fn abort_and_refusals_echo_both_reference_formats() {
    let source = Fixture::new(true);
    let old = source.reference.clone();
    let new = new_reference();
    let registry = Arc::new(Registry::for_head(
        &old,
        &new,
        "opencode",
        "ses_root",
        "/same/./repo",
    ));
    let fake = Arc::new(FakeDoor::default());
    let door: Arc<dyn Door + Send + Sync> = Arc::new(EngramDoor::new(fake.client()));
    for reference in [&old, &new] {
        let error = call(
            &source,
            Op::Prepare,
            CUT,
            reference,
            door.clone(),
            registry.clone(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, RefusalCode::Busy);
        assert!(assert_echo(error.detail.as_ref().unwrap(), reference, &old.r#ref) > 0);
    }
    for (index, reference) in [&old, &new].into_iter().enumerate() {
        let unknown = Ref::new(&reference.ref_kind, format!("missing-{index}-雪"));
        let error = call(
            &source,
            Op::Busy,
            CUT,
            &unknown,
            door.clone(),
            registry.clone(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, RefusalCode::UnknownRef);
        assert!(assert_echo(error.detail.as_ref().unwrap(), &unknown, &old.r#ref) > 0);
    }
    let server = Server::new(source.config.database.clone()).await;
    let mut source = source;
    source.use_server(&server.url);
    call(
        &source,
        Op::Prepare,
        CUT,
        &old,
        door.clone(),
        registry.clone(),
    )
    .await
    .unwrap();
    source.reopen();
    for reference in [&new, &old] {
        call(
            &source,
            Op::Abort,
            CUT,
            reference,
            door.clone(),
            registry.clone(),
        )
        .await
        .unwrap();
    }
    assert!(
        source
            .participant
            .bundle(&CutId::new(CUT).unwrap(), &old)
            .unwrap()
            .unwrap()
            .aborted
    );
    let offline = Arc::new(Registry {
        replies: BTreeMap::new(),
        calls: Mutex::new(Vec::new()),
    });
    call(&source, Op::Busy, NEXT, &old, door, offline.clone())
        .await
        .unwrap();
    assert!(
        offline.calls.lock().unwrap().is_empty(),
        "legacy local match must not need Entorhinal"
    );
    server.stop().await;
}

#[tokio::test]
async fn new_format_prepare_replay_preserves_plan_and_export_names_admitted_source() {
    let mut source = Fixture::new(true);
    let old = source.reference.clone();
    let new = new_reference();
    let registry = Arc::new(Registry::for_head(
        &old,
        &new,
        "opencode",
        "ses_root",
        "/same/./repo",
    ));
    let server = Server::new(source.config.database.clone()).await;
    source.use_server(&server.url);
    let fake = Arc::new(FakeDoor::default());
    let door: Arc<dyn Door + Send + Sync> = Arc::new(EngramDoor::new(fake.client()));
    let prepared = call(
        &source,
        Op::Prepare,
        CUT,
        &new,
        door.clone(),
        registry.clone(),
    )
    .await
    .unwrap();
    assert_eq!(prepared["items"][0]["ref"], new.r#ref);
    assert_eq!(prepared["items"][0]["ref_kind"], new.ref_kind);
    assert_eq!(prepared["items"][0]["sessionRef"], old.r#ref);
    let repeated = call(
        &source,
        Op::Prepare,
        CUT,
        &new,
        door.clone(),
        registry.clone(),
    )
    .await
    .unwrap();
    assert_eq!(repeated["items"], prepared["items"]);
    source.reopen();
    let restarted = call(
        &source,
        Op::Prepare,
        CUT,
        &new,
        door.clone(),
        registry.clone(),
    )
    .await
    .unwrap();
    assert_eq!(restarted["items"], prepared["items"]);
    let exported = call(&source, Op::Export, CUT, &new, door, registry)
        .await
        .unwrap();
    let reply: role::export::ExportReply = serde_json::from_value(exported).unwrap();
    assert_eq!(reply.items[0].session_ref, old.r#ref);
    let admitted = fake.stream(&reply.items[0].session_ref, ledger_data::STREAM);
    assert!(!admitted.is_empty());
    assert_eq!(reply.items[0].end_offset, admitted.len() as u64);
    assert_eq!(prepared["items"][0]["endOffset"], admitted.len());
    assert_eq!(
        prepared["items"][0]["digest"],
        ledger_data::digest(&admitted)
    );
    assert!(fake.stream(&new.r#ref, ledger_data::STREAM).is_empty());
    server.stop().await;
}

struct PiHistory;
impl HostReader for PiHistory {
    fn read(&self, _: &SessionRecord, _: Option<&std::path::Path>) -> HostView {
        HostView {
            busy: role::busy::BusyState::Idle,
            messages: Some(vec![ledger_data::HostMessage {
                id: "pi-message".into(),
                bytes: b"native Pi history".to_vec(),
            }]),
        }
    }
}

async fn pi_call(
    ledger: &crate::management::SharedLedger,
    op: Op,
    cut: &str,
    reference: &Ref,
    door: Arc<dyn Door + Send + Sync>,
    registry: Arc<Registry>,
) -> std::result::Result<Value, ErrorBody> {
    let ledger = ledger.clone();
    let bytes = request_bytes(op, cut, reference);
    tokio::task::spawn_blocking(move || {
        crate::agent_data::dispatch_with_lookup(
            Some(&ledger),
            Some(&Principal::Reserved {
                module_id: "entorhinal".into(),
            }),
            &bytes,
            door.as_ref(),
            None,
            &PiHistory,
            Some(registry.as_ref()),
        )
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn pi_participant_uses_frozen_keys_and_echoes_both_formats() {
    let source_dir = tempfile::tempdir().unwrap();
    let target_dir = tempfile::tempdir().unwrap();
    let (_, source) = crate::tests::open(&source_dir.path().join("module.db"));
    let (_, target) = crate::tests::open(&target_dir.path().join("module.db"));
    let record = SessionRecord {
        harness: HarnessIdentity::Pi,
        native_id: NativeSessionId("pi-head".into()),
        project_root: "/project".into(),
        lane: "pi".into(),
    };
    source
        .lock()
        .unwrap()
        .register_agent_session(&SessionId("local-pi".into()), &record, None)
        .unwrap();
    let old = record.reference().unwrap();
    let new = Ref::new(
        "pi-session",
        cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
            runner: crate::MODULE_ID,
            harness: "pi",
            session: "pi-head",
        }),
    );
    let registry = Arc::new(Registry::for_head(&old, &new, "pi", "pi-head", "/project"));
    let fake = Arc::new(FakeDoor::default());
    let door: Arc<dyn Door + Send + Sync> = Arc::new(EngramDoor::new(fake.client()));
    for op in [Op::Describe, Op::Busy, Op::Prepare, Op::Status, Op::Export] {
        for reference in [&old, &new] {
            let reply = pi_call(&source, op, CUT, reference, door.clone(), registry.clone())
                .await
                .unwrap();
            let count = assert_echo(&reply, reference, &old.r#ref);
            if matches!(op, Op::Prepare | Op::Export) {
                assert!(count > 0);
            }
        }
    }
    fake.publish(CUT);
    for op in [Op::Diverged, Op::Import, Op::Status, Op::Activate] {
        for reference in [&new, &old] {
            let reply = pi_call(&target, op, CUT, reference, door.clone(), registry.clone())
                .await
                .unwrap();
            let count = assert_echo(&reply, reference, &old.r#ref);
            if op == Op::Import {
                assert!(count > 0);
            }
        }
    }
    for reference in [&old, &new] {
        pi_call(
            &source,
            Op::Release,
            CUT,
            reference,
            door.clone(),
            registry.clone(),
        )
        .await
        .unwrap();
        pi_call(
            &source,
            Op::Abort,
            NEXT,
            reference,
            door.clone(),
            registry.clone(),
        )
        .await
        .unwrap();
    }
    assert_eq!(
        target.lock().unwrap().agent_session_records().unwrap(),
        vec![record]
    );
    assert!(fake
        .calls()
        .iter()
        .all(|(_, p)| p.get("sessionRef").is_none_or(|r| r == &old.r#ref)));
}

#[tokio::test]
async fn lock_requests_for_either_format_take_the_same_frozen_lock() {
    let source = Fixture::new(true);
    let old = source.reference.clone();
    let new = new_reference();
    let registry = Arc::new(Registry::for_head(
        &old,
        &new,
        "opencode",
        "ses_root",
        "/same/./repo",
    ));
    let locks = crate::agent_data::locks::for_store(&source.store);
    let held = locks.reference(&old.r#ref);
    let (events, observed) = std::sync::mpsc::channel();
    *locks.acquisitions.lock().unwrap() = Some(events);
    let fake = Arc::new(FakeDoor::default());
    let door: Arc<dyn Door + Send + Sync> = Arc::new(EngramDoor::new(fake.client()));
    let bytes = request_bytes(Op::Busy, CUT, &new);
    let ledger = source.ledger.clone();
    let participant = source.participant.clone();
    let guard = held.lock().unwrap();
    let pending = tokio::task::spawn_blocking(move || {
        crate::agent_data::dispatch_with_lookup(
            Some(&ledger),
            Some(&Principal::Reserved {
                module_id: "entorhinal".into(),
            }),
            &bytes,
            door.as_ref(),
            Some(&crate::agent_data::Participant {
                opencode: Some(participant),
                backup: None,
            }),
            &NativeFiles::from_home(),
            Some(registry.as_ref()),
        )
    });
    assert_eq!(
        observed
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap(),
        (old.r#ref, true)
    );
    drop(guard);
    pending.await.unwrap().unwrap();
}

const CAPTURE_OLD: &[u8] =
    include_bytes!("../../../tests/fixtures/entorhinal/agent-data-requests-v1/old-format.json");
const CAPTURE_NEW: &[u8] =
    include_bytes!("../../../tests/fixtures/entorhinal/agent-data-requests-v1/new-format.json");
const CAPTURE_SUMS: &[u8] =
    include_bytes!("../../../tests/fixtures/entorhinal/agent-data-requests-v1/SHA256SUMS");

#[test]
fn entorhinal_participant_captures_have_published_checksums() {
    for (bytes, expected) in [
        (
            CAPTURE_OLD,
            "aa083c07b863365334738b81bb3e269aee958e9a4da3862c97ee14c320362fa6",
        ),
        (
            CAPTURE_NEW,
            "70e10c5300246aad275739b272e1aed7f7d80e27ad3648a38a9d43130cebe28e",
        ),
        (
            CAPTURE_SUMS,
            "e9708bb5bac7b7cec145b8ce7ecd1adf67431fd8979585ba8c46e284d615a1cc",
        ),
    ] {
        assert_eq!(ledger_data::digest(bytes), expected);
    }
}

fn captured_fixture(source: bool) -> Fixture {
    let mut fixture = Fixture::new(source);
    if source {
        let db = Connection::open(&fixture.config.database).unwrap();
        db.execute_batch(
            "PRAGMA foreign_keys=OFF;
            UPDATE session SET id='session-example-001' WHERE id='ses_root';
            UPDATE session SET parent_id='session-example-001' WHERE parent_id='ses_root';
            UPDATE session SET directory='/workspace/agent-data-example';
            UPDATE message SET session_id='session-example-001' WHERE session_id='ses_root';
            UPDATE part SET session_id='session-example-001' WHERE session_id='ses_root';
            UPDATE todo SET session_id='session-example-001' WHERE session_id='ses_root';",
        )
        .unwrap();
    }
    fixture.reference = Ref::new("opencode-session", "f0899fdab1ada701e021b02c77dc7be4");
    fixture
}

#[tokio::test]
async fn captured_entorhinal_requests_echo_both_formats_and_share_frozen_stream() {
    let frozen = "f0899fdab1ada701e021b02c77dc7be4";
    for bytes in [CAPTURE_OLD, CAPTURE_NEW] {
        let records: Vec<Value> = serde_json::from_slice(bytes).unwrap();
        assert_eq!(records.len(), 16);
        let binding: AgentSessionForRefReply =
            serde_json::from_value(records[1]["reply"]["result"].clone()).unwrap();
        let reference = Ref::new(&binding.ref_kind, &binding.session_ref);
        let registry = Arc::new(Registry {
            replies: BTreeMap::from([(
                (binding.ref_kind, binding.session_ref),
                records[1]["reply"].clone(),
            )]),
            calls: Mutex::new(Vec::new()),
        });
        let mut source = captured_fixture(true);
        let target = captured_fixture(false);
        let mut aborted = captured_fixture(true);
        let server =
            Server::for_session(source.config.database.clone(), "session-example-001").await;
        let abort_server =
            Server::for_session(aborted.config.database.clone(), "session-example-001").await;
        source.use_server(&server.url);
        aborted.use_server(&abort_server.url);
        let fake = Arc::new(FakeDoor::default());
        let abort_fake = Arc::new(FakeDoor::default());
        let door: Arc<dyn Door + Send + Sync> = Arc::new(EngramDoor::new(fake.client()));
        let abort_door: Arc<dyn Door + Send + Sync> =
            Arc::new(EngramDoor::new(abort_fake.client()));
        let mut operations = 0;
        for record in &records[2..] {
            let (fixture, used_door) = match record["side"].as_str().unwrap() {
                "source" => (&source, door.clone()),
                "receiver" => (&target, door.clone()),
                "source-abort" => (&aborted, abort_door.clone()),
                other => panic!("unexpected captured side: {other}"),
            };
            let request = &record["request"];
            let op = Op::from_method(request["method"].as_str().unwrap()).unwrap();
            let reply = call_bytes(
                fixture,
                serde_json::to_vec(request).unwrap(),
                used_door,
                registry.clone(),
            )
            .await
            .unwrap();
            let echoes = assert_echo(&reply, &reference, frozen);
            if matches!(op, Op::Prepare | Op::Export | Op::Import) {
                assert!(echoes > 0);
            }
            if op == Op::Export && record["side"] == "source" {
                fake.publish(request["params"]["cutId"].as_str().unwrap());
            }
            operations += 1;
        }
        assert_eq!(operations, 14);
        assert_eq!(target.rows()["session"].len(), 2);
        for fixture in [&source, &target, &aborted] {
            fixture
                .store
                .with_conn(|c| {
                    let keys = c
                        .prepare(
                            "SELECT ref FROM oc_agent_bundle UNION SELECT ref FROM oc_agent_stream",
                        )?
                        .query_map([], |r| r.get::<_, String>(0))?
                        .collect::<std::result::Result<Vec<_>, _>>()?;
                    assert_eq!(keys, vec![frozen.to_string()]);
                    Ok(())
                })
                .unwrap();
        }
        for calls in [fake.calls(), abort_fake.calls()] {
            assert!(calls.iter().any(|(_, p)| p["sessionRef"] == frozen));
            assert!(calls
                .iter()
                .all(|(_, p)| p.get("sessionRef").is_none_or(|r| r == frozen)));
        }
        {
            let lookups = registry.calls.lock().unwrap();
            assert!(!lookups.is_empty());
            assert!(lookups
                .iter()
                .all(|p| p == &records[1]["request"]["params"]));
        }
        server.stop().await;
        abort_server.stop().await;
    }
}
