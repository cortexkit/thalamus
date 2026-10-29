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
                serde_json::to_value(Refusal::new(IdentityRefusal::NotFound, "unknown ref", None))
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

fn assert_echo(value: &Value, reference: &Ref) -> usize {
    match value {
        Value::Array(values) => values.iter().map(|v| assert_echo(v, reference)).sum(),
        Value::Object(object) => {
            let mut count = 0;
            for key in ["ref", "sessionRef"] {
                if let Some(actual) = object.get(key) {
                    assert_eq!(
                        actual.as_str().unwrap().as_bytes(),
                        reference.r#ref.as_bytes(),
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
                    .map(|v| assert_echo(v, reference))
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
                let echoes = assert_echo(&result, reference);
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
                let echoes = assert_echo(&result, reference);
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
        assert!(assert_echo(error.detail.as_ref().unwrap(), reference) > 0);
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
        assert!(assert_echo(error.detail.as_ref().unwrap(), &unknown) > 0);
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
    let dir = tempfile::tempdir().unwrap();
    let (_, source) = crate::tests::open(&dir.path().join("source.db"));
    let (_, target) = crate::tests::open(&dir.path().join("target.db"));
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
            let count = assert_echo(&reply, reference);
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
            let count = assert_echo(&reply, reference);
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
