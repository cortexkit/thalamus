use super::*;
use crate::cc_step_codec::IngestMessage;
use cortexkit_role_llm_runner::content_digest::content_digest;
use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use serde_json::value::RawValue;
use thalamus_core::mid::cc_step_state::{Scope, SourceMessage, StepLedger};

struct Fixture {
    runner: RunnerRead,
    ledger: StepLedger,
    scope: Scope,
    _dir: tempfile::TempDir,
}

fn binding(session: &str, principal: Option<Principal>) -> Binding {
    Binding {
        identity: BindIdentity::new("/project", RUNNER_BIND_HARNESS, session),
        principal,
    }
}

fn provider() -> Binding {
    binding(
        "session",
        Some(Principal::Reserved {
            module_id: PROVIDER.into(),
        }),
    )
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let descriptor = StorageDescriptor {
            module_id: "thalamus".into(),
            storage_namespace: "thalamus".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: dir.path().join("store.db").to_str().unwrap().into(),
            },
        };
        let mids = MidStore::open(&descriptor).unwrap();
        let runner =
            RunnerRead::from_mids(&mids, crate::high_water::test_handle(&mids.shared_store()))
                .unwrap();
        let ledger = StepLedger::from_shared(mids.shared_store()).unwrap();
        let scope = ledger.current_scope("/project", "session").unwrap();
        Self {
            runner,
            ledger,
            scope,
            _dir: dir,
        }
    }

    fn admit_raw(&self, raw: &str) -> SourceMessage {
        self.ledger
            .with_actor(&self.scope, |actor| {
                let ingest =
                    IngestMessage::from_raw(RawValue::from_string(raw.into()).unwrap().as_ref())
                        .unwrap();
                let source = SourceMessage::native(
                    actor.next_ordinal()?,
                    ingest.raw().get().as_bytes().to_vec(),
                    raw.as_bytes().to_vec(),
                );
                let admitted = actor.admit(source)?.source;
                // The gateway freezes each admitted message with its computed
                // numbers before any read can expose it.
                crate::async_compaction::admission::freeze(
                    actor,
                    &self.runner.tags,
                    &session_ref("session", None),
                    &admitted,
                )
                .unwrap();
                Ok(admitted)
            })
            .unwrap()
    }

    fn admit(&self, text: &str) -> SourceMessage {
        self.admit_raw(&json!({"role":"user", "content":text}).to_string())
    }

    fn call(&self, method: &str, params: Value) -> Result<Value, Refusal> {
        let bytes = self.runner.dispatch(
            &provider(),
            &serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
        )?;
        Ok(serde_json::from_slice(&bytes).unwrap())
    }

    fn page(&self, params: Value) -> Value {
        self.call(ops::SESSION_READ, params).unwrap()
    }
}

#[cfg(feature = "replay-harness")]
#[test]
fn replay_read_observations_track_only_successful_returned_pages() {
    let fixture = Fixture::new();
    fixture.admit("first");
    fixture.admit("second");
    let reference = session_ref("session", None);
    assert_eq!(
        fixture.runner.replay_read_status(&reference),
        json!({"count":0,"through_ordinal":null})
    );
    fixture.page(json!({"from_ordinal":0,"limit":1}));
    assert_eq!(
        fixture.runner.replay_read_status(&reference),
        json!({"count":1,"through_ordinal":0})
    );
    assert!(fixture.call(ops::SESSION_READ, json!({"limit":0})).is_err());
    assert_eq!(fixture.runner.replay_read_status(&reference)["count"], 1);
    fixture.page(json!({"from_ordinal":1}));
    fixture.page(json!({"from_ordinal":99}));
    assert_eq!(
        fixture.runner.replay_read_status(&reference),
        json!({"count":3,"through_ordinal":1})
    );
}

#[test]
fn only_attested_provider_is_admitted_without_existence_or_body_oracles() {
    let fixture = Fixture::new();
    fixture.admit("private");
    let callers = [
        None,
        Some(Principal::Direct),
        Some(Principal::Unverified),
        Some(Principal::Reserved {
            module_id: "other-module".into(),
        }),
    ];
    for caller in callers {
        let mut refusals = vec![];
        for session in ["session", "absent"] {
            for body in [
                b"not JSON".as_slice(),
                br#"{"method":"session.read","params":{}}"#.as_slice(),
            ] {
                let refusal = fixture
                    .runner
                    .dispatch(&binding(session, caller.clone()), body)
                    .unwrap_err();
                assert_eq!(refusal.code, errors::SCOPE_OWNER_MISMATCH);
                refusals.push(serde_json::to_vec(&refusal).unwrap());
            }
        }
        assert!(refusals.windows(2).all(|pair| pair[0] == pair[1]));
    }
    assert_eq!(
        fixture.page(json!({}))["messages"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn describe_and_answers_are_wrapped_once_and_declare_only_served_runner_groups() {
    let fixture = Fixture::new();
    fixture.admit("hello");
    let describe = fixture.call(ops::ROLE_DESCRIBE, json!({})).unwrap();
    let checked = describe::check_describe(&describe).unwrap();
    assert_eq!(
        checked.capabilities,
        [
            "transcript_reads",
            "tags",
            "delivery_order",
            "send_status",
            "steer",
            "compaction",
            "tag_checkpoint"
        ]
    );
    assert_eq!(checked.delivery_order_modes, Some(vec!["steer".into()]));
    assert!(!checked.declares("run_ops"));
    assert_eq!(
        checked.session_capabilities_from.as_deref(),
        Some("baseline")
    );
    assert_eq!(checked.majors[0].ops, OPS);
    assert_eq!(checked.max_bytes.unwrap().maximum, MAX_BYTES);
    assert_eq!(describe["majors"][0]["version"], "llm-runner/v1");
    for (method, member) in [
        (ops::ROLE_DESCRIBE, "majors"),
        (ops::SESSION_READ, "messages"),
        (ops::SESSION_HEAD, "lineage_id"),
        (ops::SESSION_BASELINE, "state"),
    ] {
        // Through the role route's framing, as Magic Context receives it: the
        // RESPONSE body is exactly one `result` member holding the answer.
        let request = serde_json::to_vec(&json!({"method":method,"params":{}})).unwrap();
        let frame = subc_protocol::Frame::build(
            subc_protocol::FrameType::Request,
            crate::control_flags(),
            5,
            17,
            1,
            request,
        )
        .unwrap();
        let reply = wire::handle(&provider(), Some(&fixture.runner), &frame).unwrap();
        assert_eq!(
            reply.header.ty,
            subc_protocol::FrameType::Response,
            "{method}"
        );
        // The contract's reader refuses a bare answer or extra top-level members.
        let answer: Value = cortexkit_role_llm_runner::wire::read_reply(&reply.body)
            .unwrap_or_else(|e| panic!("{method} is not wrapped once: {e}"));
        assert!(answer.get(member).is_some(), "{method}: {answer}");
    }
    for method in [
        ops::RUN_RESULT,
        ops::RUN_CANCEL,
        "tags.resolve",
        "proxy.status",
    ] {
        assert_eq!(
            fixture.call(method, json!({})).unwrap_err().detail.unwrap()["field"],
            "method"
        );
    }
    let baseline = fixture.call(ops::SESSION_BASELINE, json!({})).unwrap();
    assert_eq!(
        baseline["baseline"]["composition_digest"],
        format!(
            "{:x}",
            Sha256::digest(br#"{"compaction":{"provider":"magic-context"}}"#)
        )
    );
}

#[test]
fn tail_range_after_and_byte_caps_page_whole_messages() {
    let fixture = Fixture::new();
    let sources: Vec<_> = (0..7)
        .map(|i| fixture.admit(&format!("message {i}")))
        .collect();
    let tail = fixture.page(json!({"limit":2}));
    assert_eq!(tail["messages"][0]["ordinal"], 5);
    assert_eq!(tail["messages"][1]["ordinal"], 6);
    assert!(tail.get("next_from_ordinal").is_none());
    let range = fixture.page(json!({"from_ordinal":2,"limit":2}));
    assert_eq!(range["messages"][0]["mid"], sources[2].mid);
    assert_eq!(range["next_from_ordinal"], 4);
    let after = fixture.page(
        json!({"after_mid":sources[1].mid,"lineage_id":fixture.scope.lineage_id(),"limit":2}),
    );
    assert_eq!(after, range);
    for cap in [0, 1] {
        let page = fixture.page(json!({"from_ordinal":0,"max_bytes":cap}));
        assert_eq!(page["messages"].as_array().unwrap().len(), 1);
        assert_eq!(page["messages"][0]["message"]["content"], "message 0");
        assert_eq!(page["next_from_ordinal"], 1);
    }
    let size = serde_json::to_vec(&range["messages"][0]).unwrap().len();
    let capped = fixture.page(json!({"from_ordinal":2,"max_bytes":size*2-1}));
    assert_eq!(capped["messages"].as_array().unwrap().len(), 1);
    assert_eq!(
        fixture.page(json!({"from_ordinal":7}))["messages"],
        json!([])
    );
    assert_eq!(
        fixture.page(json!({"from_ordinal":u64::MAX}))["messages"],
        json!([])
    );
}

#[test]
fn pages_load_only_an_indexed_bounded_range_not_the_conversation() {
    let fixture = Fixture::new();
    // Insert the history in one transaction. It exceeds the 1,000-message page cap,
    // but a read must decode only the indexed page and its lookahead row.
    fixture.runner.store.with_conn_fenced(|conn| {
        let mut statement = conn.prepare("INSERT INTO cc_step_source (lineage_id, ordinal, mid, ingest, provenance) VALUES (?1, ?2, ?3, ?4, ?4)")?;
        for ordinal in 0..10_000 {
            statement.execute(rusqlite::params![fixture.scope.lineage_id(), ordinal, format!("mid-{ordinal}"), br#"{"role":"user","content":"large history"}"#.as_slice()])?;
        }
        Ok(())
    }).unwrap();
    // Each message's admission record, as the gateway freezes it: the first one
    // frozen for real, the rest copied from it under their own ids and numbers.
    fixture
        .ledger
        .with_actor(&fixture.scope, |actor| {
            let first = actor.sources()?.remove(0);
            crate::async_compaction::admission::freeze(
                actor,
                &fixture.runner.tags,
                &session_ref("session", None),
                &first,
            )
            .unwrap();
            Ok(())
        })
        .unwrap();
    fixture
        .runner
        .store
        .with_conn_fenced(|conn| {
            conn.execute(
                "INSERT INTO cc_step_record (lineage_id, source_mid, request_id, record_json) \
             SELECT s.lineage_id, s.mid, 'tags-' || s.ordinal, json_set(r.record_json, \
               '$.fence.source_mid', s.mid, '$.fence.request_id', 'tags-' || s.ordinal, \
               '$.answer.outcome.Applied[0].tags[0]', '§' || (s.ordinal + 1) || '§') \
             FROM cc_step_source s JOIN cc_step_record r ON r.lineage_id = s.lineage_id \
             AND r.source_mid = 'mid-0' WHERE s.lineage_id = ?1 AND s.ordinal > 0",
                [fixture.scope.lineage_id()],
            )?;
            Ok(())
        })
        .unwrap();
    for (params, first_ordinal) in [
        (json!({"from_ordinal":0,"limit":3}), 0),
        (json!({"from_ordinal":5_000,"limit":3}), 5_000),
    ] {
        fixture
            .runner
            .loaded
            .store(0, std::sync::atomic::Ordering::Relaxed);
        let page = fixture.page(params);
        let messages = page["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 3);
        for (offset, message) in messages.iter().enumerate() {
            let ordinal = first_ordinal + offset;
            assert_eq!(message["ordinal"], ordinal);
            assert_eq!(message["mid"], format!("mid-{ordinal}"));
        }
        assert_eq!(
            fixture
                .runner
                .loaded
                .load(std::sync::atomic::Ordering::Relaxed),
            4,
            "actual SQLite rows decoded, including one lookahead"
        );
    }
    let plan: Vec<String> = fixture.runner.store.with_read(|conn| {
        conn.prepare("EXPLAIN QUERY PLAN SELECT ordinal, mid, provenance FROM cc_step_source WHERE lineage_id = ?1 AND ordinal >= ?2 ORDER BY ordinal LIMIT ?3")?
            .query_map(rusqlite::params![fixture.scope.lineage_id(), 5_000, 4], |r| r.get(3))?.collect()
    }).unwrap();
    assert!(
        plan.iter()
            .any(|line| line.contains("SEARCH") && line.contains("ordinal>")),
        "{plan:?}"
    );
    let default_tail = fixture.page(json!({}));
    assert_eq!(default_tail["messages"].as_array().unwrap().len(), 100);
    assert_eq!(default_tail["messages"][0]["ordinal"], 9_900);
    assert_eq!(default_tail["messages"][99]["ordinal"], 9_999);
    let capped_limit = fixture.page(json!({"from_ordinal":0,"limit":u64::MAX}));
    assert_eq!(capped_limit["messages"].as_array().unwrap().len(), 1000);
    assert_eq!(capped_limit["next_from_ordinal"], 1000);
}

#[test]
fn strict_cursors_and_lineage_changes_are_refused_by_name() {
    let fixture = Fixture::new();
    fixture.admit("hello");
    for (params, field) in [
        (json!({"from_ordnal":1}), "from_ordnal"),
        (json!({"from_ordinal":"0"}), "from_ordinal"),
        (json!({"after_mid":"mid"}), "lineage_id"),
        (json!({"after_mid":"mid","from_ordinal":0}), "from_ordinal"),
        (json!({"view":"model"}), "view"),
        (json!({"view":"future"}), "view"),
        (json!({"limit":0}), "limit"),
    ] {
        let error = fixture.call(ops::SESSION_READ, params).unwrap_err();
        assert_eq!(error.code, errors::INVALID_PARAMS);
        assert_eq!(error.detail.unwrap()["field"], field);
    }
    for params in [
        json!({"lineage_id":"old"}),
        json!({"lineage_id":"old","from_ordinal":0}),
        json!({"lineage_id":"old","after_mid":"missing"}),
    ] {
        assert_eq!(
            fixture.call(ops::SESSION_READ, params).unwrap_err().code,
            errors::LINEAGE_CHANGED
        );
    }
    assert_eq!(
        fixture
            .call(
                ops::SESSION_READ,
                json!({"lineage_id":fixture.scope.lineage_id(),"after_mid":"missing"})
            )
            .unwrap_err()
            .code,
        errors::UNKNOWN_MID
    );
}

#[test]
fn published_anthropic_profile_vectors_strip_exactly_the_pinned_locations() {
    // Copied byte-for-byte from commons 737490bbe9ee15f3c69c5781e461e6ef4e795dde,
    // test-vectors/llm-runner-v1/serializer-anthropic-messages.json. The registry
    // package omits the vectors, so the checksum keeps this copy independently pinned.
    let bytes = include_bytes!("vectors/serializer-anthropic-messages.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "8c7306fcff103ee03e2841c94549b64672eae76d82e0b0efe27be0263e562ff6"
    );
    let vectors: Value = serde_json::from_slice(bytes).unwrap();
    assert_eq!(vectors["profile"], "anthropic-messages");
    assert_eq!(vectors["strip"].as_array().unwrap().len(), 4);
    for vector in vectors["strip"].as_array().unwrap() {
        let fixture = Fixture::new();
        fixture.admit_raw(&vector["sent"].to_string());
        assert_eq!(
            fixture.page(json!({}))["messages"][0]["message"],
            vector["entry"],
            "{}",
            vector["name"]
        );
    }
}

#[test]
fn first_admitted_bytes_survive_later_readmission_and_restart() {
    let vectors: Value =
        serde_json::from_slice(include_bytes!("vectors/serializer-anthropic-messages.json"))
            .unwrap();
    assert_eq!(vectors["resends"].as_array().unwrap().len(), 2);
    for vector in vectors["resends"].as_array().unwrap() {
        let fixture = Fixture::new();
        let first = fixture.admit_raw(&vector["first"].to_string());
        let before = fixture
            .runner
            .dispatch(&provider(), br#"{"method":"session.read"}"#)
            .unwrap();
        let mut resent = first.clone();
        // The gateway recognizes an equivalent resend by its admitted ingest id;
        // the incoming wire spelling is evidence, never replacement transcript bytes.
        resent.provenance = serde_json::to_vec(&vector["resent"]).unwrap();
        fixture
            .ledger
            .with_actor(&fixture.scope, |actor| actor.admit(resent).map(|_| ()))
            .unwrap();
        let after = fixture
            .runner
            .dispatch(&provider(), br#"{"method":"session.read"}"#)
            .unwrap();
        assert_eq!(before, after, "{}", vector["name"]);
        assert_eq!(
            fixture.page(json!({}))["messages"][0]["message"],
            vector["entry"]
        );
        let path = fixture._dir.path().join("store.db");
        drop(fixture.runner);
        drop(fixture.ledger);
        let descriptor = StorageDescriptor {
            module_id: "thalamus".into(),
            storage_namespace: "thalamus".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: path.to_str().unwrap().into(),
            },
        };
        let mids = MidStore::open(&descriptor).unwrap();
        let runner =
            RunnerRead::from_mids(&mids, crate::high_water::test_handle(&mids.shared_store()))
                .unwrap();
        assert_eq!(
            runner
                .dispatch(&provider(), br#"{"method":"session.read"}"#)
                .unwrap(),
            before
        );
    }
}

#[test]
fn raw_message_spelling_and_envelope_metadata_are_preserved() {
    let fixture = Fixture::new();
    let raw = r#"{ "role" : "assistant", "content" : [{"type":"thinking","thinking":"plan","signature":"sig\\u00a7"}, {"type":"text", "text":"\\u00e9 §999§"}, {"type":"tool_use","id":"call-1","name":"read","input":{"number":1.00}}] }"#;
    let source = fixture.admit_raw(raw);
    let page = fixture.page(json!({}));
    let entry = &page["messages"][0];
    assert_eq!(entry["role"], "assistant");
    assert!(entry["written_at"].as_u64().unwrap() > 0);
    assert_eq!(
        entry["tags"],
        json!([{"part":"0"},{"part":"1","tag":"§1§"},{"part":"2"}])
    );
    assert_eq!(
        entry["tool_calls"],
        json!([{"tool_call_id":"call-1","indeterminate":false}])
    );
    #[derive(Deserialize)]
    struct RawPage {
        messages: Vec<RawEntry>,
    }
    #[derive(Deserialize)]
    struct RawEntry {
        message: Box<RawValue>,
    }
    let wire = fixture
        .runner
        .dispatch(&provider(), br#"{"method":"session.read"}"#)
        .unwrap();
    let parsed: RawPage = serde_json::from_slice(&wire).unwrap();
    // Only the model's text changes, cleaned of the tag it wrote itself; every other
    // byte keeps its stored spelling.
    assert_eq!(
        parsed.messages[0].message.get(),
        raw.replace(r#""\\u00e9 §999§""#, r#""\\u00e9""#)
    );
    let head: read::HeadMeta =
        serde_json::from_value(fixture.call(ops::SESSION_HEAD, json!({})).unwrap()).unwrap();
    assert!(head.lineage_consistent());
    assert_eq!(head.last_ordinal, Some(0));
    assert_eq!(head.updated_at, entry["written_at"].as_u64());
    fixture
        .runner
        .store
        .with_conn_fenced(|conn| {
            conn.execute(
                "UPDATE cc_step_source SET admitted_at_ms = NULL WHERE mid = ?1",
                [&source.mid],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(fixture.page(json!({}))["messages"][0]
        .get("written_at")
        .is_none());
}

#[test]
fn tags_resolve_stored_content_unicode_ranges_and_only_current_admissions() {
    let fixture = Fixture::new();
    let source = fixture.admit("a😀éz §987§");
    let page = fixture.page(json!({}));
    assert_eq!(
        page["messages"][0]["tags"],
        json!([{"part":"0","tag":"§1§"}])
    );
    let resolved = fixture
        .call(ops::SESSION_RESOLVE, json!({"tag":"§1§"}))
        .unwrap();
    assert_eq!(
        resolved,
        json!({"tag":"§1§","mid":source.mid,"ordinal":0,"part":"0","content":"a😀éz §987§"})
    );
    let ranged = fixture
        .call(
            ops::SESSION_RESOLVE,
            json!({"tag":"§1§","range":{"start":1,"end":3}}),
        )
        .unwrap();
    assert_eq!(ranged["content"], "😀é");
    assert_eq!(ranged["range"], json!({"start":1,"end":3}));
    assert_eq!(
        fixture
            .call(
                ops::SESSION_RESOLVE,
                json!({"tag":"§1§","range":{"start":2,"end":2}})
            )
            .unwrap()["content"],
        ""
    );
    for (params, field) in [
        (json!({"tag":"§01§"}), "tag"),
        (json!({}), "tag"),
        (json!({"tag":"§1§","instance_token":"x"}), "instance_token"),
        (json!({"tag":"§1§","range":{"start":4,"end":2}}), "range"),
        (json!({"tag":"§1§","range":{"start":0,"end":100}}), "range"),
    ] {
        let error = fixture.call(ops::SESSION_RESOLVE, params).unwrap_err();
        assert_eq!(error.code, errors::INVALID_PARAMS);
        assert_eq!(error.detail.unwrap()["field"], field);
    }
    assert_eq!(
        fixture
            .call(ops::SESSION_RESOLVE, json!({"tag":"§999§"}))
            .unwrap_err()
            .code,
        errors::UNKNOWN_TAG
    );
    assert_eq!(
        fixture
            .call(ops::SESSION_RESOLVE, json!({"tag":"§2§"}))
            .unwrap_err()
            .code,
        errors::UNKNOWN_TAG
    );
}

fn admitted_by_async_gateway(fixture: &Fixture) -> SourceMessage {
    let raw = br#"{ "role":"user", "content":[{"type":"text","text":"stored \ud83d\ude00 text","cache_control":{"type":"ephemeral"}}], "extra":1e-7 }"#;
    let ingest = IngestMessage::from_raw(serde_json::from_slice(raw).unwrap()).unwrap();
    let source = SourceMessage::native(0, ingest.raw().get().as_bytes().to_vec(), raw.to_vec());
    fixture
        .ledger
        .with_actor(&fixture.scope, |actor| {
            let admission =
                crate::async_compaction::admission::admit(actor, source.clone(), 17).unwrap();
            assert!(
                actor.steps()?.is_empty(),
                "admission stores no number before the frozen SubjectOutcome"
            );
            crate::async_compaction::admission::freeze(
                actor,
                &fixture.runner.tags,
                &session_ref("session", None),
                &admission.source,
            )
            .unwrap();
            Ok(admission.source)
        })
        .unwrap()
}

#[test]
fn admission_tags_are_read_and_resolved_from_the_same_numbering() {
    let fixture = Fixture::new();
    let source = admitted_by_async_gateway(&fixture);
    let page = fixture.page(json!({}));
    assert_eq!(page["messages"][0]["mid"], source.mid);
    assert_eq!(
        page["messages"][0]["tags"],
        json!([{"part":"0","tag":"§1§"}])
    );
    let resolved = fixture
        .call(ops::SESSION_RESOLVE, json!({"tag":"§1§"}))
        .unwrap();
    assert_eq!(resolved["mid"], source.mid);
    assert_eq!(resolved["part"], "0");
    assert_eq!(resolved["content"], "stored 😀 text");
}

#[test]
fn an_unassigned_admission_tag_is_unknown_tag() {
    let fixture = Fixture::new();
    admitted_by_async_gateway(&fixture);
    let refusal = fixture
        .call(ops::SESSION_RESOLVE, json!({"tag":"§999§"}))
        .unwrap_err();
    assert_eq!(refusal.code, errors::UNKNOWN_TAG);
}

#[test]
fn admission_notice_digest_matches_the_read_entry_message_only() {
    use thalamus_runner_core::compaction::notice::message_digest;
    let fixture = Fixture::new();
    let source = admitted_by_async_gateway(&fixture);
    let message = crate::cc_step_lane::notice_message(&source).unwrap();
    let session = crate::async_compaction::Session::open(
        fixture.runner.store.clone(),
        crate::high_water::test_handle(&fixture.runner.store),
        &session_ref("session", None),
    )
    .unwrap();
    let lineage = fixture.scope.lineage_id();
    let notice = session
        .advanced(thalamus_runner_core::compaction::NoticeInput {
            lineage: &lineage,
            descent: None,
            through_ordinal: 0,
            message: &message,
            est_tokens: 1,
            model: "claude-sonnet-5",
            window: Some(200000),
            last_usage: None,
        })
        .unwrap();
    let page = fixture.page(json!({}));
    assert_eq!(
        notice.through_digest,
        message_digest(&page["messages"][0]["message"])
    );
    assert_ne!(notice.through_digest, message_digest(&page["messages"][0]));
}

#[test]
fn history_version_rises_at_a_fork_but_not_an_append_or_readmission() {
    let mut fixture = Fixture::new();
    fixture.admit("retained");
    let first = fixture.call(ops::SESSION_HEAD, json!({})).unwrap();
    fixture.admit("appended");
    let appended = fixture.call(ops::SESSION_HEAD, json!({})).unwrap();
    assert_eq!(appended["history_version"], first["history_version"]);
    assert_eq!(appended["first_ordinal"], 0);
    fixture.scope = fixture
        .ledger
        .fork(&fixture.scope, "session", None)
        .unwrap();
    let source = fixture.admit("retained");
    let forked = fixture.call(ops::SESSION_HEAD, json!({})).unwrap();
    assert!(
        forked["history_version"].as_u64().unwrap() > first["history_version"].as_u64().unwrap()
    );
    fixture
        .ledger
        .with_actor(&fixture.scope, |actor| {
            actor.admit(source)?;
            Ok(())
        })
        .unwrap();
    assert_eq!(fixture.call(ops::SESSION_HEAD, json!({})).unwrap(), forked);
    let head: read::HeadMeta = serde_json::from_value(forked).unwrap();
    assert!(head.lineage_consistent());
}

#[test]
fn forks_refuse_old_lineage_and_never_read_unadmitted_parent_messages() {
    let mut fixture = Fixture::new();
    let retained = fixture.admit("retained");
    fixture.admit("removed");
    let old = fixture.scope.lineage_id();
    fixture.scope = fixture
        .ledger
        .fork(&fixture.scope, "session", None)
        .unwrap();
    assert_eq!(
        fixture
            .call(ops::SESSION_READ, json!({"lineage_id":old}))
            .unwrap_err()
            .code,
        errors::LINEAGE_CHANGED
    );
    assert_eq!(fixture.page(json!({})), json!({"messages":[]}));
    assert_eq!(
        fixture
            .call(ops::SESSION_RESOLVE, json!({"tag":"§1§"}))
            .unwrap_err()
            .code,
        errors::UNKNOWN_TAG
    );
    fixture
        .ledger
        .with_actor(&fixture.scope, |actor| {
            actor.admit(retained.clone())?;
            crate::async_compaction::admission::freeze(
                actor,
                &fixture.runner.tags,
                &session_ref("session", None),
                &retained,
            )
            .unwrap();
            Ok(())
        })
        .unwrap();
    let child = fixture.page(json!({"from_ordinal":0}));
    assert_eq!(child["lineage_id"], fixture.scope.lineage_id());
    assert_eq!(child["messages"].as_array().unwrap().len(), 1);
    assert_eq!(child["messages"][0]["mid"], retained.mid);
    assert_eq!(
        fixture
            .call(ops::SESSION_RESOLVE, json!({"tag":"§1§"}))
            .unwrap()["content"],
        "retained"
    );
}

#[test]
fn empty_sessions_identity_roots_and_subagents_are_separate() {
    let fixture = Fixture::new();
    assert_eq!(fixture.page(json!({})), json!({"messages":[]}));
    assert_eq!(
        fixture.call(ops::SESSION_HEAD, json!({})).unwrap(),
        json!({})
    );
    assert_eq!(
        fixture.call(ops::SESSION_BASELINE, json!({})).unwrap(),
        json!({"state":"not_yet"})
    );
    fixture.admit("parent");
    let mut other = provider();
    other.identity.project_root = "/other-project".into();
    assert_eq!(
        serde_json::from_slice::<Value>(
            &fixture
                .runner
                .dispatch(&other, br#"{"method":"session.read"}"#)
                .unwrap()
        )
        .unwrap(),
        json!({"messages":[]})
    );
    let sub = fixture
        .ledger
        .current_scope(
            "/project",
            &thalamus_core::conversation_key::conversation_key("session", Some("agent"), 0),
        )
        .unwrap();
    fixture
        .ledger
        .with_actor(&sub, |actor| {
            let raw = br#"{"role":"user","content":"subagent"}"#.to_vec();
            let source = actor
                .admit(SourceMessage::native(0, raw.clone(), raw))?
                .source;
            crate::async_compaction::admission::freeze(
                actor,
                &fixture.runner.tags,
                &session_ref("session", Some("agent")),
                &source,
            )
            .unwrap();
            Ok(())
        })
        .unwrap();
    let sub_binding = binding("session/agent", provider().principal);
    let read: Value = serde_json::from_slice(
        &fixture
            .runner
            .dispatch(&sub_binding, br#"{"method":"session.read"}"#)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(read["messages"][0]["message"]["content"], "subagent");
    assert_ne!(
        session_ref("session", None),
        session_ref("session", Some("agent"))
    );
    // The gateway names itself by its module id, given as the literal `thalamus` so a
    // change to `DEFAULT_MODULE_ID` fails the test; no folder.
    assert_eq!(
        session_ref("session", Some("agent")),
        cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
            runner: "thalamus",
            harness: "claude-code",
            session: "session/agent",
        })
    );
}

#[test]
fn oversized_message_is_complete_or_refused_with_safe_frame_details() {
    let fixture = Fixture::new();
    let content = "x".repeat(FRAME_LIMIT);
    fixture.admit(&content);
    let refusal = fixture
        .call(ops::SESSION_READ, json!({"from_ordinal":0,"max_bytes":1}))
        .unwrap_err();
    assert_eq!(refusal.code, errors::REPLY_TOO_LARGE);
    let detail = refusal.detail.unwrap();
    assert!(detail["bytes"].as_u64().unwrap() > FRAME_LIMIT as u64);
    assert_eq!(detail["limit"], FRAME_LIMIT);
    assert_eq!(
        detail["subject"],
        json!({"kind":"message","session":"session","ordinal":0})
    );
    assert!(!detail.to_string().contains(&"x".repeat(100)));
}

#[tokio::test]
async fn role_route_and_legacy_management_resolve_are_distinct() {
    let fixture = tokio::task::spawn_blocking(|| {
        let fixture = Fixture::new();
        fixture.admit("tag content");
        fixture
    })
    .await
    .unwrap();
    let mut status = crate::tests::status_with_storage(None);
    let map = thalamus_core::instance_map::InstanceMap::new();
    map.upsert_parent("token", "session-key", 1, 4242);
    status.instance_map = Some(map);
    *status.runner_read.lock().unwrap() = Some(Arc::new(fixture.runner));
    let status = Arc::new(status);
    let legacy = crate::tests::management_frame(
        &status,
        4,
        json!({"method":"session.resolve","params":{"instance_token":"token"}}),
    )
    .await;
    assert_eq!(legacy.header.ty, subc_protocol::FrameType::Response);
    assert_eq!(
        serde_json::from_slice::<Value>(&legacy.body).unwrap(),
        json!({"result":{"session_id":"session-key","last_traffic_ms":4242}})
    );
    let wrong_surface =
        crate::tests::management_frame(&status, 4, json!({"method":"session.read","params":{}}))
            .await;
    assert_eq!(wrong_surface.header.ty, subc_protocol::FrameType::Error);
    let wrong_resolve = crate::tests::management_frame(
        &status,
        4,
        json!({"method":"session.resolve","params":{"tag":"§1§"}}),
    )
    .await;
    assert_eq!(wrong_resolve.header.ty, subc_protocol::FrameType::Error);
    let (writer, mut replies) = tokio::sync::mpsc::channel(4);
    let bind = json!({"op":"route.bind","route_channel":5,"epoch":17,"target":{"kind":"management_surface","module_id":"thalamus"},"identity":{"project_root":"/project","harness":"claude-code","session":"session"},"principal":{"kind":"reserved","module_id":"magic-context"},"role_versions":{"llm-runner":"v1"}});
    let frame = subc_protocol::Frame::build(
        subc_protocol::FrameType::Request,
        crate::control_flags(),
        0,
        0,
        1,
        serde_json::to_vec(&bind).unwrap(),
    )
    .unwrap();
    crate::handle_frame(frame, &writer, &status).await.unwrap();
    assert_eq!(
        replies.recv().await.unwrap().header.ty,
        subc_protocol::FrameType::Response
    );
    let role = crate::tests::management_frame(
        &status,
        5,
        json!({"method":"session.resolve","params":{"tag":"§1§"}}),
    )
    .await;
    assert_eq!(role.header.ty, subc_protocol::FrameType::Response);
    assert_eq!(
        cortexkit_role_llm_runner::wire::read_reply::<Value>(&role.body).unwrap()["content"],
        "tag content"
    );
    let wrong_surface = crate::tests::management_frame(
        &status,
        5,
        json!({"method":"session.resolve","params":{"instance_token":"token"}}),
    )
    .await;
    assert_eq!(wrong_surface.header.ty, subc_protocol::FrameType::Error);
    assert_eq!(
        serde_json::from_slice::<Value>(&wrong_surface.body).unwrap()["detail"]["field"],
        "instance_token"
    );
    let mut bindings = status.management_callers();
    assert!(bindings.role_bindings.get(5, 17).is_some());
    assert!(bindings.role_bindings.get(5, 18).is_none());
    wire::unbind(&mut bindings.role_bindings, 5);
    assert!(bindings.role_bindings.get(5, 17).is_none());
    let manifest = serde_json::to_value(crate::manifest("thalamus", None)).unwrap();
    assert!(manifest["capabilities"]["provides"]
        .as_array()
        .unwrap()
        .contains(&json!("llm-runner/v1")));
}

#[test]
fn unknown_top_level_marker_is_removed_but_nested_payload_is_preserved() {
    let fixture = Fixture::new();
    fixture.admit_raw(r#"{"role":"user","content":[{"type":"future_block", "cache_control":{"type":"ephemeral"},"payload":{"cache_control":{"user":"data"}}}]}"#);
    let entry = &fixture.page(json!({}))["messages"][0]["message"];
    assert!(entry["content"][0].get("cache_control").is_none());
    assert_eq!(
        entry["content"][0]["payload"]["cache_control"],
        json!({"user":"data"})
    );
}

#[test]
fn outbound_unknown_block_has_only_gateway_planned_markers() {
    let raw = RawValue::from_string(r#"{"role":"user","content":[{"type":"future_block","cache_control":{"type":"ephemeral","ttl":"5m"},"payload":{"keep":1}},{"type":"text","text":"hello"}]}"#.into()).unwrap();
    let ingest = IngestMessage::from_raw(&raw).unwrap();
    let rendered = crate::cc_step_codec::render(
        &[],
        &[ingest],
        crate::cc_step_codec::CacheRequest {
            envelope_markers: 0,
            authored_policy: None,
            requested_ttl: None,
            extended_ttl_offered: false,
        },
    )
    .unwrap();
    assert_eq!(rendered.anchors, vec![(0, 1)]);
    let body = serde_json::to_vec(&json!({"messages":rendered.messages})).unwrap();
    let value: Value = serde_json::from_slice(&body).unwrap();
    assert!(value["messages"][0]["content"][0]
        .get("cache_control")
        .is_none());
    assert_eq!(
        value["messages"][0]["content"][1]["cache_control"],
        json!({"type":"ephemeral"})
    );
    assert_eq!(
        thalamus_core::encoded_messages_cache_control_count(&rendered.messages).unwrap(),
        rendered.anchors.len()
    );
    thalamus_core::validate_anthropic_outbound(&body).unwrap();
}

#[test]
fn runner_bind_harness_selects_a_route_not_the_session_reference() {
    let fixture = Fixture::new();
    fixture.admit("message");
    let body = br#"{"method":"session.read"}"#;
    let expected = fixture.runner.dispatch(&provider(), body).unwrap();
    let mut native = provider();
    native.identity.harness = "claude-code".into();
    assert_eq!(fixture.runner.dispatch(&native, body).unwrap(), expected);
    native.identity.harness = "unrelated-harness".into();
    let error = fixture.runner.dispatch(&native, body).unwrap_err();
    assert_eq!(error.code, errors::INVALID_PARAMS);
    assert_eq!(error.detail.unwrap()["field"], "harness");
    let mut request = json!({"op":"route.bind","route_channel":9,"epoch":17,"target":{"kind":"management_surface","module_id":"thalamus"},"identity":{"project_root":"/project","harness":"runner","session":"session"},"principal":{"kind":"reserved","module_id":"magic-context"}});
    let mut bindings = wire::Bindings::default();
    wire::bind(
        &mut bindings,
        &serde_json::from_value(request.clone()).unwrap(),
    );
    assert!(bindings.get(9, 17).is_none());
    request["role_versions"] = json!({"llm-runner":"v1"});
    wire::bind(&mut bindings, &serde_json::from_value(request).unwrap());
    assert_eq!(
        fixture
            .runner
            .dispatch(&bindings.get(9, 17).unwrap(), body)
            .unwrap(),
        expected
    );
}

#[test]
fn default_and_maximum_byte_caps_are_enforced() {
    let fixture = Fixture::new();
    let text = "x".repeat(1_100_000);
    for _ in 0..4 {
        fixture.admit(&text);
    }
    let default = fixture.page(json!({"from_ordinal":0}));
    assert_eq!(default["messages"].as_array().unwrap().len(), 1);
    assert_eq!(default["next_from_ordinal"], 1);
    let maximum = fixture.page(json!({"from_ordinal":0,"max_bytes":u64::MAX}));
    assert_eq!(maximum["messages"].as_array().unwrap().len(), 2);
    assert_eq!(maximum["next_from_ordinal"], 2);
    assert_eq!(
        maximum["messages"][1]["message"]["content"]
            .as_str()
            .unwrap()
            .len(),
        text.len()
    );
}

#[test]
fn legacy_unknown_head_time_is_transient_until_a_new_admission() {
    let fixture = Fixture::new();
    fixture.admit("legacy");
    fixture
        .runner
        .store
        .with_conn_fenced(|conn| {
            conn.execute(
                "UPDATE cc_step_lineage SET updated_at_ms=NULL WHERE lineage_id=?1",
                [fixture.scope.lineage_id()],
            )?;
            conn.execute(
                "UPDATE cc_step_source SET admitted_at_ms=NULL WHERE lineage_id=?1",
                [fixture.scope.lineage_id()],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        fixture.call(ops::SESSION_HEAD, json!({})).unwrap_err().code,
        errors::TRANSIENT
    );
    assert!(fixture.page(json!({}))["messages"][0]
        .get("written_at")
        .is_none());
    fixture.admit("new admission");
    let head = fixture.call(ops::SESSION_HEAD, json!({})).unwrap();
    assert!(head["updated_at"].as_u64().unwrap() > 0);
    assert_eq!(head["last_ordinal"], 1);
}

#[test]
fn malformed_top_level_blocks_strip_only_their_own_marker_bytes() {
    let fixture = Fixture::new();
    let raw = r#"{"role":"user","content":[ {"type":42,"cache_control":"opaque"}, {"future":true,"cache_control":"data"}, null ]}"#;
    fixture.admit_raw(raw);
    let page = fixture.page(json!({}));
    assert_eq!(
        page["messages"][0]["message"],
        json!({"role":"user","content":[{"type":42},{"future":true},null]})
    );
}

#[test]
fn unknown_top_level_marker_never_uses_a_gateway_planning_slot() {
    let native =
        |text: &str| IngestMessage::from_raw(&RawValue::from_string(text.into()).unwrap()).unwrap();
    let head = [
        native(r#"{"role":"user","content":[{"type":"text","text":"head0"}]}"#),
        native(r#"{"role":"user","content":[{"type":"text","text":"head1"}]}"#),
    ];
    let tail = [
        native(r#"{"role":"user","content":[{"type":"text","text":"eligible"}]}"#),
        native(r#"{"role":"user","content":"scalar"}"#),
        native(
            r#"{"role":"user","content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"fake"}},{"type":"future","cache_control":{}}]}"#,
        ),
    ];
    let output = crate::cc_step_codec::render(
        &head,
        &tail,
        crate::cc_step_codec::CacheRequest {
            envelope_markers: 1,
            authored_policy: None,
            requested_ttl: None,
            extended_ttl_offered: false,
        },
    )
    .unwrap();
    assert_eq!(output.anchors.len(), 3);
    let last: Value = serde_json::from_str(output.messages[4].get()).unwrap();
    assert!(last["content"][1].get("cache_control").is_none());
    assert_eq!(
        thalamus_core::encoded_messages_cache_control_count(&output.messages).unwrap(),
        3
    );
}

#[test]
fn notice_digest_uses_the_exact_read_message_value_without_reencoding_its_bytes() {
    use cortexkit_role_compaction_provider::digest::content_digest;
    let fixture = Fixture::new();
    let raw = r#"{ "role" : "assistant", "content" : [ { "type":"text", "text":"\u0061" }, { "type":"tool_use", "id":"call-1", "name":"number", "input": { "a":1.0, "b":1e2 } } ] }"#;
    let source = fixture.admit_raw(raw);
    let notice_value = message_value(
        fixture.runner.store.as_ref(),
        &fixture.scope.lineage_id(),
        source.ordinal,
    )
    .unwrap();
    let served = fixture
        .runner
        .dispatch(&provider(), br#"{"method":"session.read"}"#)
        .unwrap();
    #[derive(Deserialize)]
    struct RawPage {
        messages: Vec<RawEntry>,
    }
    #[derive(Deserialize)]
    struct RawEntry {
        message: Box<RawValue>,
    }
    let page: RawPage = serde_json::from_slice(&served).unwrap();
    assert_eq!(page.messages[0].message.get(), raw);
    let fresh: Value = serde_json::from_str(page.messages[0].message.get()).unwrap();
    assert_eq!(content_digest(&notice_value), content_digest(&fresh));
    let canonical = br#"{"content":[{"text":"a","type":"text"},{"id":"call-1","input":{"a":1,"b":100},"name":"number","type":"tool_use"}],"role":"assistant"}"#;
    assert_eq!(
        content_digest(&notice_value),
        format!("{:x}", Sha256::digest(canonical))
    );
    let served_value: Value = serde_json::from_slice(&served).unwrap();
    assert_eq!(served_value["messages"][0]["role"], notice_value["role"]);
    assert_eq!(
        served_value["messages"][0]["tool_calls"][0]["tool_call_id"],
        notice_value["content"][1]["id"]
    );
    assert_eq!(
        message_value(
            fixture.runner.store.as_ref(),
            &fixture.scope.lineage_id(),
            1
        )
        .unwrap_err()
        .code,
        errors::UNKNOWN_MID
    );
}

/// Claude Code names its working directory through a symlinked path, while Magic
/// Context's bind reaches the gateway in the daemon's canonical spelling. Admission keys
/// the session under the root the request path extracts; the provider's read must find
/// that same session and compute the same `session_ref`.
#[cfg(unix)]
#[test]
fn symlinked_project_root_names_one_session_for_admission_and_provider_reads() {
    let dir = tempfile::tempdir().unwrap();
    let real = dir.path().join("real");
    std::fs::create_dir_all(real.join("project")).unwrap();
    std::os::unix::fs::symlink(&real, dir.path().join("link")).unwrap();
    let spelled = dir.path().join("link/project");

    // Admission: the root comes from Claude Code's directive through the same
    // extraction and canonicalization the gateway's request path runs. The store blocks
    // on its own runtime, so only the canonicalization runs on this one.
    let body = json!({"system": format!("- Primary working directory: {}", spelled.display())});
    let identity = tokio::runtime::Runtime::new().unwrap().block_on(
        thalamus_core::identity::extract_identity(
            [("x-claude-code-session-id", "linked-session")],
            &body,
        )
        .unwrap()
        .canonicalize_project_root(thalamus_core::identity::ProjectRootCanonicalizer::shared()),
    );
    let admitted_root = identity.project_root.root().unwrap().to_owned();

    let descriptor = StorageDescriptor {
        module_id: "thalamus".into(),
        storage_namespace: "thalamus".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: dir.path().join("store.db").to_str().unwrap().into(),
        },
    };
    let mids = MidStore::open(&descriptor).unwrap();
    let runner =
        RunnerRead::from_mids(&mids, crate::high_water::test_handle(&mids.shared_store())).unwrap();
    let ledger = StepLedger::from_shared(mids.shared_store()).unwrap();
    let key = thalamus_core::conversation_key::conversation_key("linked-session", None, 0);
    let scope = ledger.current_scope(&admitted_root, &key).unwrap();
    ledger
        .with_actor(&scope, |actor| {
            let raw = br#"{"role":"user","content":"through the link"}"#.to_vec();
            let source = actor
                .admit(SourceMessage::native(0, raw.clone(), raw))?
                .source;
            crate::async_compaction::admission::freeze(
                actor,
                &runner.tags,
                &session_ref("linked-session", None),
                &source,
            )
            .unwrap();
            Ok(())
        })
        .unwrap();

    // Read: the bind's root is what the daemon stamps, computed here with the daemon's
    // own function rather than the gateway's.
    let bind_root = cortexkit_paths::ProjectRootId::from_path_allowing_missing(&spelled)
        .unwrap()
        .into_path_buf();
    let reader = Binding {
        identity: BindIdentity::new(&bind_root, RUNNER_BIND_HARNESS, "linked-session"),
        principal: provider().principal,
    };
    let page: Value = serde_json::from_slice(
        &runner
            .dispatch(&reader, br#"{"method":"session.read"}"#)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        page["messages"][0]["message"]["content"], "through the link",
        "the provider's bind did not reach the admitted session: {page}"
    );
}

#[test]
fn gateway_interrupts_are_unsupported_even_with_a_sender_grant_and_write_nothing() {
    use cortexkit_role_llm_runner::delivery_order::PlanSender;
    assert!(!describe().declares("interrupt"));
    for granted in [false, true] {
        let fixture = Fixture::new();
        fixture.admit("unchanged history");
        let sender = PlanSender::new(PROVIDER);
        let sender = if granted {
            sender.with_interrupt()
        } else {
            sender
        };
        let described =
            json!({"reminder_templates":{"sender":sender,"ttl_ms":60000,"templates":[]}});
        let frozen = crate::reminders::templates_from_describe(&described)
            .unwrap()
            .unwrap();
        fixture
            .runner
            .reminders
            .freeze(&session_ref("session", None), &frozen)
            .unwrap();
        let before = fixture.page(json!({}));
        let params = json!({"send_id":"interrupt","prompt":"stop","delivery":"interrupt"});
        let refused = fixture.call(ops::SESSION_SEND, params.clone()).unwrap_err();
        assert_eq!(refused.code, errors::DELIVERY_UNSUPPORTED);
        assert_eq!(refused.detail.unwrap()["delivery"], "interrupt");
        let stranger = binding(
            "session",
            Some(Principal::Reserved {
                module_id: "unnamed".into(),
            }),
        );
        let refused = fixture
            .runner
            .dispatch(
                &stranger,
                &serde_json::to_vec(&json!({"method":ops::SESSION_SEND,"params":params})).unwrap(),
            )
            .unwrap_err();
        assert_eq!(refused.code, errors::SCOPE_OWNER_MISMATCH);
        assert_eq!(fixture.page(json!({})), before);
        let count: u64 = fixture
            .runner
            .store
            .with_read(|conn| {
                conn.query_row("SELECT COUNT(*) FROM cc_reminder_send", [], |r| r.get(0))
            })
            .unwrap();
        assert_eq!(count, 0);
        assert!(fixture
            .runner
            .reminders
            .ledger()
            .take("session", None, Some(thalamus_core::SendDelivery::Steer))
            .unwrap()
            .is_empty());
    }
}

#[test]
fn reminder_sends_refuse_non_mc_callers_before_decoding_or_writing() {
    let fixture = Fixture::new();
    for principal in [
        None,
        Some(Principal::Direct),
        Some(Principal::Reserved {
            module_id: "other".into(),
        }),
    ] {
        for body in [b"not JSON".as_slice(), br#"{"method":"session.send","params":{"send_id":"x","prompt":"private","delivery":["steer"]}}"#] {
            let refusal = fixture.runner.dispatch(&binding("session",principal.clone()),body).unwrap_err();
            assert_eq!(refusal.code,errors::SCOPE_OWNER_MISMATCH);
        }
    }
    let count: u64 = fixture
        .runner
        .store
        .with_read(|conn| conn.query_row("SELECT COUNT(*) FROM cc_reminder_send", [], |r| r.get(0)))
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn plugin_native_reminder_is_read_byte_exact_after_restart_and_fork() {
    let fixture = Fixture::new();
    let reference = session_ref("session", None);
    // Magic Context's served describe at ck-mc 203fea8b; see testdata/README.md.
    let describe: Value = serde_json::from_str(include_str!(
        "../../testdata/role-describe-compaction-provider.ck-mc-203fea8b.json"
    ))
    .unwrap();
    let set = crate::reminders::templates_from_describe(&describe)
        .unwrap()
        .unwrap();
    fixture.runner.reminders.freeze(&reference, &set).unwrap();
    let template = &describe["reminder_templates"]["sender"]["templates"][0];
    let template: cortexkit_role_llm_runner::delivery_order::Template =
        serde_json::from_value(template.clone()).unwrap();
    let sent=fixture.call(ops::SESSION_SEND,json!({"send_id":"native","delivery":["turn_system","tool_result","steer"],"template":{"id":template.id,"digest":cortexkit_role_llm_runner::delivery_order::template_digest(&template),"slots":{"tokens_k":24}}})).unwrap();
    assert_eq!(sent["state"], "pending");
    let rows = fixture
        .runner
        .reminders
        .ledger()
        .take("session", None, Some(thalamus_core::SendDelivery::Steer))
        .unwrap();
    assert_eq!(rows.len(), 1);
    // Model the plugin's append as a native user message admitted on the next request.
    let native = json!({"role":"user","content":[{"type":"text","text":rows[0].text}]}).to_string();
    let source = fixture.admit_raw(&native);
    let page = fixture.page(json!({}));
    assert_eq!(
        page["messages"][0]["message"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .as_bytes(),
        rows[0].text.as_bytes()
    );
    let restarted = RunnerRead::from_mids(
        &MidStore::from_shared(fixture.runner.store.clone()).unwrap(),
        crate::high_water::test_handle(&fixture.runner.store),
    )
    .unwrap();
    let restarted_page: Value = serde_json::from_slice(
        &restarted
            .dispatch(&provider(), br#"{"method":"session.read","params":{}}"#)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(restarted_page, page);
    fixture
        .ledger
        .with_actor(&fixture.scope, |actor| {
            crate::async_compaction::admission::freeze(
                actor,
                &fixture.runner.tags,
                &reference,
                &source,
            )
            .unwrap();
            Ok(())
        })
        .unwrap();
    let before = fixture
        .ledger
        .with_actor(&fixture.scope, |actor| {
            Ok(actor
                .step_record(&source.mid)?
                .unwrap()
                .served
                .unwrap()
                .bytes)
        })
        .unwrap();
    let fork = fixture
        .ledger
        .fork(&fixture.scope, "session-fork", None)
        .unwrap();
    fixture
        .ledger
        .with_actor(&fork, |actor| {
            crate::async_compaction::admission::admit(actor, source.clone(), 0).unwrap();
            crate::async_compaction::admission::freeze(
                actor,
                &fixture.runner.tags,
                &reference,
                &source,
            )
            .unwrap();
            assert_eq!(
                actor
                    .step_record(&source.mid)?
                    .unwrap()
                    .served
                    .unwrap()
                    .bytes,
                before
            );
            Ok(())
        })
        .unwrap();
}

const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a8ioAAAAASUVORK5CYII=";

/// Admit `raw` the way the gateway admits a turn's message: the descriptor record is
/// written in the admission's own transaction, and the message is frozen with its
/// computed numbers before any read can expose it.
fn admit_through_gateway(fixture: &Fixture, raw: &str) -> SourceMessage {
    let ingest = IngestMessage::from_raw(serde_json::from_slice(raw.as_bytes()).unwrap()).unwrap();
    fixture
        .ledger
        .with_actor(&fixture.scope, |actor| {
            let source = SourceMessage::native(
                actor.next_ordinal()?,
                ingest.raw().get().as_bytes().to_vec(),
                raw.as_bytes().to_vec(),
            );
            let admitted = crate::async_compaction::admission::admit(actor, source, 17)
                .unwrap()
                .source;
            crate::async_compaction::admission::freeze(
                actor,
                &fixture.runner.tags,
                &session_ref("session", None),
                &admitted,
            )
            .unwrap();
            Ok(admitted)
        })
        .unwrap()
}

fn records(fixture: &Fixture) -> i64 {
    fixture
        .runner
        .store
        .with_read(|conn| conn.query_row("SELECT count(*) FROM cc_runner_media", [], |r| r.get(0)))
        .unwrap()
}

fn backfills(fixture: &Fixture) -> usize {
    fixture
        .runner
        .backfills
        .swap(0, std::sync::atomic::Ordering::Relaxed)
}

fn provenance_read(fixture: &Fixture) -> usize {
    fixture
        .runner
        .provenance_bytes
        .swap(0, std::sync::atomic::Ordering::Relaxed)
}

/// Every page from ordinal 0, followed as a provider follows them: in `media`, or with
/// no `media` member (the default, inline) for `None`.
fn all_pages(fixture: &Fixture, media: Option<&str>) -> Vec<read::ReadMessage> {
    let mut all = Vec::new();
    let mut from = 0;
    loop {
        let mut params = json!({"from_ordinal": from});
        if let Some(media) = media {
            params["media"] = json!(media);
        }
        let page: read::ReadPage = serde_json::from_value(fixture.page(params)).unwrap();
        all.extend(page.messages);
        match page.next_from_ordinal {
            Some(next) => from = next,
            None => return all,
        }
    }
}

fn top_level_keys(message: &Value) -> Vec<String> {
    match &message["content"] {
        Value::Array(blocks) => (0..blocks.len()).map(|i| i.to_string()).collect(),
        _ => vec!["0".into()],
    }
}

fn refs(value: &Value, out: &mut Vec<Value>) {
    if value["type"].as_str().is_some_and(|t| t.ends_with("_ref")) {
        out.push(value.clone());
    } else if let Some(map) = value.as_object() {
        map.values().for_each(|v| refs(v, out));
    } else if let Some(items) = value.as_array() {
        items.iter().for_each(|v| refs(v, out));
    }
}

#[test]
fn media_values_are_accepted_or_refused_by_name_on_read_and_resolve() {
    let fixture = Fixture::new();
    fixture.admit("tag content");
    let default = fixture
        .runner
        .dispatch(
            &provider(),
            br#"{"method":"session.read","params":{"from_ordinal":0}}"#,
        )
        .unwrap();
    let inline = fixture
        .runner
        .dispatch(
            &provider(),
            br#"{"method":"session.read","params":{"from_ordinal":0,"media":"inline"}}"#,
        )
        .unwrap();
    assert_eq!(
        inline, default,
        "explicit inline must be today's default bytes"
    );
    for media in [json!("bogus"), json!("blocks"), json!(null), json!(3)] {
        for (method, params) in [
            (ops::SESSION_READ, json!({"media": media})),
            (ops::SESSION_RESOLVE, json!({"tag":"§1§","media": media})),
        ] {
            let refusal = fixture.call(method, params).unwrap_err();
            assert_eq!(refusal.code, errors::INVALID_PARAMS, "{method} {media}");
            assert_eq!(
                refusal.detail.unwrap()["field"],
                "media",
                "{method} {media}"
            );
        }
    }
    let refusal = fixture
        .call(
            ops::SESSION_READ,
            json!({"view":"model","media":"descriptors"}),
        )
        .unwrap_err();
    assert_eq!(refusal.detail.unwrap()["field"], "media");
    let refusal = fixture
        .call(ops::SESSION_READ, json!({"view":"model","media":"inline"}))
        .unwrap_err();
    assert_eq!(refusal.detail.unwrap()["field"], "view");
    for media in ["inline", "descriptors"] {
        assert_eq!(
            fixture
                .call(ops::SESSION_RESOLVE, json!({"tag":"§1§","media":media}))
                .unwrap()["content"],
            "tag content"
        );
    }
}

#[test]
fn descriptors_pages_serve_stored_records_with_inline_digests() {
    let fixture = Fixture::new();
    let bytes = thalamus_runner_core::media::base64_bytes(PNG).unwrap();
    let image =
        json!({"type":"image","source":{"type":"base64","media_type":"image/png","data":PNG}});
    admit_through_gateway(
        &fixture,
        &json!({"role":"user","content":[image, {"type":"text","text":"look","cache_control":{"type":"ephemeral"}}]}).to_string(),
    );
    admit_through_gateway(
        &fixture,
        &json!({"role":"assistant","content":[{"type":"thinking","thinking":"r".repeat(300_000),"signature":"signed"},
            {"type":"tool_use","id":"toolu_1","name":"read","input":{"path":"/x"}}]}).to_string(),
    );
    admit_through_gateway(
        &fixture,
        &json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","is_error":false,
            "content":[{"type":"text","text":"t".repeat(300_000)}, image]}]}).to_string(),
    );
    admit_through_gateway(
        &fixture,
        &json!({"role":"user","content":"plain"}).to_string(),
    );
    admit_through_gateway(
        &fixture,
        &json!({"role":"assistant","content":[{"type":"text","text":"§9§ done"}]}).to_string(),
    );
    let inline = all_pages(&fixture, None);
    let described = all_pages(&fixture, Some("descriptors"));
    assert_eq!(described.len(), inline.len());
    // Both modes carry the same computed numbers: the user's text, the tool's result
    // text, the plain prompt and the model's text count; the image, the thinking and
    // the call do not.
    let shown: Vec<String> = inline
        .iter()
        .flat_map(|m| m.tags.iter().filter_map(|t| t.tag.clone()))
        .collect();
    assert_eq!(shown, ["§1§", "§2§", "§3§", "§4§"]);
    // The model's text is served cleaned of the notation it wrote in both modes.
    assert_eq!(inline[4].message["content"][0]["text"], "done");
    assert_eq!(described[4].message["content"][0]["text"], "done");
    for (old, new) in inline.iter().zip(&described) {
        assert_eq!((new.ordinal, &new.mid), (old.ordinal, &old.mid));
        assert_eq!(new.tags, old.tags);
        assert_eq!(new.tool_calls, old.tool_calls);
        assert_eq!((&new.role, new.written_at), (&old.role, old.written_at));
        assert!(old.digest.is_none() && old.part_digests.is_none());
        assert_eq!(
            new.digest.as_deref(),
            Some(content_digest(&old.message).as_str())
        );
        let keys = top_level_keys(&old.message);
        let expected: Vec<_> = media::parts(&old.message)
            .into_iter()
            .map(|(key, part)| read::descriptors::PartDigest::new(key, part))
            .collect();
        assert_eq!(new.part_digests.as_ref(), Some(&expected));
        new.check_descriptors(&keys).unwrap();
    }
    let top = &described[0].message["content"][0];
    assert_eq!(top["type"], "media_ref");
    assert_eq!(top["part"], "0");
    assert_eq!(
        top["sha256"],
        cortexkit_role_llm_runner::content_digest::sha256_hex(&bytes)
    );
    assert_eq!((&top["width"], &top["height"]), (&json!(1), &json!(1)));
    let assistant = &described[1].message["content"];
    assert_eq!(assistant[0]["thinking"]["type"], "reasoning_ref");
    assert_eq!(assistant[0]["signature"], "signed");
    assert_eq!(
        assistant[1],
        json!({"type":"tool_use","id":"toolu_1","name":"read","input":{"path":"/x"}})
    );
    let result = &described[2].message["content"][0];
    assert_eq!(
        (&result["tool_use_id"], &result["is_error"]),
        (&json!("toolu_1"), &json!(false))
    );
    assert_eq!(result["content"][0]["type"], "text_ref");
    assert_eq!(result["content"][1]["type"], "media_ref");
    assert!(
        result["content"][1].get("part").is_none(),
        "nested media has no part key"
    );
    assert_eq!(described[3].message, inline[3].message);
}

#[test]
fn a_source_admitted_without_a_record_gets_one_computed_once() {
    let fixture = Fixture::new();
    // The plain actor admission (an import, or an admission before records existed)
    // writes no descriptor record.
    fixture.admit("before records");
    assert_eq!(records(&fixture), 0);
    let first = all_pages(&fixture, Some("descriptors"));
    assert_eq!(records(&fixture), 1, "the computed record is stored");
    assert_eq!(backfills(&fixture), 1);
    let again = all_pages(&fixture, Some("descriptors"));
    assert_eq!(again, first);
    assert_eq!(
        backfills(&fixture),
        0,
        "a stored record is never recomputed"
    );
}

#[test]
fn a_descriptors_page_of_a_long_image_session_loads_no_message_bytes() {
    const IMAGES: usize = 4;
    let fixture = Fixture::new();
    let mut digests = Vec::new();
    for n in 0..IMAGES {
        // Each image is a distinct 512 KiB payload, so nothing could be shared or cached.
        let mut bytes = thalamus_runner_core::media::base64_bytes(PNG).unwrap();
        bytes.resize(512 * 1024, n as u8);
        digests.push(cortexkit_role_llm_runner::content_digest::sha256_hex(
            &bytes,
        ));
        let data = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &bytes);
        admit_through_gateway(
            &fixture,
            &json!({"role":"user","content":[{"type":"tool_result","tool_use_id":format!("toolu_{n}"),
                "content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":data}}]}]})
            .to_string(),
        );
    }
    provenance_read(&fixture);
    media::LOADED_BYTES.with(|n| n.set(0));
    let page = fixture.page(json!({"from_ordinal":0,"limit":IMAGES,"media":"descriptors"}));
    let messages = page["messages"].as_array().unwrap();
    assert_eq!(messages.len(), IMAGES);
    for (n, message) in messages.iter().enumerate() {
        let image = &message["message"]["content"][0]["content"][0];
        assert_eq!(image["type"], "media_ref");
        assert_eq!(image["sha256"], digests[n], "image {n}");
        assert_eq!(image["byte_size"], 512 * 1024);
    }
    // Admission stored every record, so the page computed none from message bytes.
    assert_eq!(
        provenance_read(&fixture),
        0,
        "a descriptors page loaded message bytes"
    );
    let loaded = media::LOADED_BYTES.with(|n| n.get());
    // A few hundred bytes of described message per image, never the payload itself.
    assert!(
        loaded > 0 && loaded < IMAGES * 4096,
        "descriptor records loaded {loaded} bytes"
    );
}

#[test]
fn descriptor_selection_is_independent_of_page_position_and_byte_cap() {
    let fixture = Fixture::new();
    admit_through_gateway(&fixture, r#"{"role":"user","content":"first"}"#);
    let blocks: Vec<Value> = (0..20)
        .map(|i| json!({"type":"text","text":format!("{i:02}{}", "x".repeat(250 * 1024 - 2))}))
        .collect();
    admit_through_gateway(
        &fixture,
        &json!({"role":"user","content":blocks}).to_string(),
    );
    admit_through_gateway(&fixture, r#"{"role":"user","content":"last"}"#);
    let all = all_pages(&fixture, Some("descriptors"));
    assert_eq!(all.len(), 3);
    let mut found = Vec::new();
    all.iter().for_each(|m| refs(&m.message, &mut found));
    assert_eq!(found.iter().filter(|r| r["type"] == "text_ref").count(), 8);
    let mut again = Vec::new();
    for message in &all {
        let page: read::ReadPage = serde_json::from_value(fixture.page(
            json!({"media":"descriptors","from_ordinal":message.ordinal,"limit":1,"max_bytes":1024}),
        ))
        .unwrap();
        again.extend(page.messages);
    }
    assert_eq!(again, all);
}

#[test]
fn an_over_frame_message_is_refused_inline_and_served_described() {
    let fixture = Fixture::new();
    admit_through_gateway(
        &fixture,
        &json!({"role":"assistant","content":[{"type":"tool_use","id":"toolu_big","name":"write",
            "input":{"oversize":"x".repeat(FRAME_LIMIT)}}]})
        .to_string(),
    );
    let refusal = fixture
        .call(ops::SESSION_READ, json!({"from_ordinal":0}))
        .unwrap_err();
    assert_eq!(refusal.code, errors::REPLY_TOO_LARGE);
    let page = fixture.page(json!({"from_ordinal":0,"media":"descriptors"}));
    let block = &page["messages"][0]["message"]["content"][0];
    assert_eq!(block["id"], "toolu_big");
    assert_eq!(block["input"]["type"], "args_ref");
    assert_eq!(block["input"]["name"], "write");
}

/// The published descriptors resolve vector: `§1§` names the image-only tool result of
/// the vector's nested-image case, the first counted part, and the descriptors answer
/// is that tool-result part described in place: `tool_use_id` and `is_error` inline and
/// the image a nested `media_ref` with no part key of its own. The same request
/// without `media` keeps its inline string content.
#[test]
fn descriptors_resolve_answers_the_published_vector() {
    let file: Value = serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("read-descriptors.json").unwrap(),
    )
    .unwrap();
    let case = &file["cases"][1];
    assert_eq!(case["name"], "image nested in a tool_result");
    let request = &file["resolve"]["request"];
    let fixture = Fixture::new();
    let source = admit_through_gateway(&fixture, &case["inline"].to_string());
    let reply = fixture.call(ops::SESSION_RESOLVE, request.clone()).unwrap();
    let mut expected = file["resolve"]["reply"].clone();
    // The vector calls its message `m0`; the gateway names messages itself.
    expected["mid"] = json!(source.mid);
    assert_eq!(reply, expected);
    let inline = fixture
        .call(ops::SESSION_RESOLVE, json!({"tag": request["tag"]}))
        .unwrap();
    assert!(
        inline["content"].is_string(),
        "inline resolve keeps its string content"
    );
}

/// Beyond the published vector: an image in a user message is never numbered (the tag
/// contract counts only parts rendered with a number), so a descriptors resolve of the
/// number it would have had answers `unknown_tag` instead of describing the image.
#[test]
fn descriptors_resolve_never_answers_a_user_message_image() {
    let file: Value = serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("read-descriptors.json").unwrap(),
    )
    .unwrap();
    let case = &file["cases"][0];
    assert_eq!(case["name"], "top-level image");
    let fixture = Fixture::new();
    admit_through_gateway(&fixture, &case["inline"].to_string());
    let refusal = fixture
        .call(ops::SESSION_RESOLVE, file["resolve"]["request"].clone())
        .unwrap_err();
    assert_eq!(refusal.code, errors::UNKNOWN_TAG, "a user image counted");
}

/// A tool call's arguments written as `1e15`, `count` times. The runner serves the
/// message's bytes as stored, while the reply envelope encodes the answer again and
/// spells each number out in full (`1000000000000000.0`), so the wrapped reply is
/// almost four times the size of the answer it wraps.
fn spelled_out_numbers(id: &str, count: usize) -> String {
    format!(
        r#"{{"role":"assistant","content":[{{"type":"tool_use","id":"{id}","name":"read","input":{{"n":[{}]}}}}]}}"#,
        vec!["1e15"; count].join(",")
    )
}

/// A page is sized by the reply the frame carries, not by the answer before it is
/// wrapped: two messages whose answers fit one frame together, but whose wrapped reply
/// does not, are served one page each instead of as one over-frame reply.
#[test]
fn a_page_that_fits_only_unwrapped_drops_its_last_message() {
    let fixture = Fixture::new();
    admit_through_gateway(&fixture, &spelled_out_numbers("toolu_a", 40_000));
    admit_through_gateway(&fixture, &spelled_out_numbers("toolu_b", 200_000));
    let read = |params: Value| {
        fixture
            .runner
            .dispatch(
                &provider(),
                &serde_json::to_vec(&json!({"method": ops::SESSION_READ, "params": params}))
                    .unwrap(),
            )
            .unwrap()
    };
    let framed =
        |answer: &[u8]| wire::reply_bytes(answer).unwrap().len() + subc_protocol::HEADER_LEN;
    let (a, b) = (
        read(json!({"from_ordinal": 0, "limit": 1, "max_bytes": MAX_BYTES})),
        read(json!({"from_ordinal": 1, "limit": 1, "max_bytes": MAX_BYTES})),
    );
    // Both answers together fit the frame as the runner encodes them, so a budget
    // measured before wrapping would serve them on one page; wrapped, they do not fit.
    assert!(a.len() + b.len() + subc_protocol::HEADER_LEN < FRAME_LIMIT);
    assert!(framed(&a) + framed(&b) > FRAME_LIMIT + 1024);
    let both = read(json!({"from_ordinal": 0, "limit": 2, "max_bytes": MAX_BYTES}));
    assert!(framed(&both) <= FRAME_LIMIT);
    let page: Value = serde_json::from_slice(&both).unwrap();
    assert_eq!(
        page["messages"].as_array().unwrap().len(),
        1,
        "the page did not shrink"
    );
    assert_eq!(page["messages"][0]["ordinal"], 0);
    assert_eq!(page["next_from_ordinal"], 1);
    // The dropped message is served on the next page, alone, within the frame.
    assert!(framed(&b) <= FRAME_LIMIT);
}

/// A single message whose answer fits the frame but whose wrapped reply does not is
/// refused `reply_too_large`, naming it, rather than sent in an over-frame reply.
#[test]
fn a_single_message_that_fits_only_unwrapped_is_refused_by_name() {
    let fixture = Fixture::new();
    let message = spelled_out_numbers("toolu_big", 300_000);
    assert!(message.len() + subc_protocol::HEADER_LEN < FRAME_LIMIT / 2);
    admit_through_gateway(&fixture, &message);
    let refusal = fixture
        .call(
            ops::SESSION_READ,
            json!({"from_ordinal": 0, "max_bytes": MAX_BYTES}),
        )
        .unwrap_err();
    assert_eq!(refusal.code, errors::REPLY_TOO_LARGE);
    let detail = refusal.detail.unwrap();
    assert!(detail["bytes"].as_u64().unwrap() > FRAME_LIMIT as u64);
    assert_eq!(detail["subject"]["ordinal"], 0);
}

/// The gateway serves no run ops, run status or stream: Claude Code's turns are not
/// runs it reports. So `session.head` never carries a `last_run_state`, the one place
/// a ceiling wait or a ceiling stop would otherwise show; its ceiling refusal goes to
/// Claude Code instead, naming window, size and cause.
#[test]
fn session_head_never_reports_a_run_state() {
    let fixture = Fixture::new();
    fixture.admit("hello");
    fixture.admit("next");
    let head = fixture.call(ops::SESSION_HEAD, json!({})).unwrap();
    assert!(head.get("last_run_state").is_none(), "{head}");
    assert!(head.get("lineage_id").is_some(), "{head}");
}
