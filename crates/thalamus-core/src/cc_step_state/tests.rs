use super::*;
use crate::mid::{content_fingerprint, MessageFps, MidStore};
use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};

fn descriptor(dir: &tempfile::TempDir) -> StorageDescriptor {
    StorageDescriptor {
        module_id: "thalamus".into(),
        storage_namespace: "thalamus".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: dir.path().join("store.db").to_string_lossy().into_owned(),
        },
    }
}

fn scope() -> Scope {
    Scope {
        project: "/project".into(),
        conversation_key: "session".into(),
        epoch: 0,
    }
}

fn source(ordinal: u64, text: &str) -> SourceMessage {
    let bytes = serde_json::to_vec(&serde_json::json!({"role":"user", "content":text})).unwrap();
    SourceMessage::native(ordinal, bytes.clone(), bytes)
}

fn fence(source: &SourceMessage) -> StepFence {
    StepFence {
        request_id: format!("hook-{}", source.ordinal),
        source_mid: source.mid.clone(),
        input_digest: digest_fields(&[&source.ingest]),
        declaration_generation: "cc-profile-generation".into(),
        view: ViewGeneration {
            compaction_id: "head".into(),
            version: 1,
        },
        parts: vec!["text-0".into(), "tool-use-1".into()],
    }
}

fn answer(bytes: &[u8]) -> FrozenAnswer {
    FrozenAnswer {
        wire: bytes.to_vec(),
        outcome: MessageOutcome::Applied(vec![
            SubjectOutcome {
                part: "text-0".into(),
                operations: b"append tag".to_vec(),
                tags: vec!["tag-1".into()],
            },
            SubjectOutcome {
                part: "tool-use-1".into(),
                operations: b"strip".to_vec(),
                tags: vec!["tag-2".into()],
            },
        ]),
    }
}

fn intent(source: &SourceMessage) -> PublicationIntent {
    PublicationIntent {
        request_id: "send-1".into(),
        input_digest: "native-request-sha256".into(),
        view: fence(source).view,
        source_mids: vec![source.mid.clone()],
        final_messages_digest: "final-messages-sha256".into(),
        envelope: b"{ \"messages\" : [\"tagged message\"] }\n".to_vec(),
    }
}

fn refused<T>(result: Result<T, Error>, expected: Refusal) {
    assert!(matches!(result, Err(Error::Refused(reason)) if reason == expected));
}

#[test]
fn source_metadata_commits_atomically_and_snapshot_reads_do_not_take_the_actor() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(cortexkit_store::open_sqlite(&descriptor(&dir)).unwrap());
    let ledger = StepLedger::from_shared(db.clone()).unwrap();
    db.with_conn_fenced(|conn| {
        conn.execute_batch("CREATE TABLE atomic_metadata(mid TEXT PRIMARY KEY)")
    })
    .unwrap();
    let first = source(0, "first");
    ledger
        .with_actor(&scope(), |actor| {
            actor.admit_atomic(first.clone(), 1000, |conn, source, new| {
                assert!(new);
                conn.execute("INSERT INTO atomic_metadata VALUES (?1)", [&source.mid])?;
                Ok(())
            })?;
            assert_eq!(ledger.snapshot_sources(&scope())?, vec![first.clone()]);
            Ok(())
        })
        .unwrap();
    db.with_conn_fenced(|conn|conn.execute_batch("CREATE TRIGGER fail_atomic_metadata BEFORE UPDATE ON cc_step_lineage BEGIN SELECT RAISE(ABORT,'reject progress'); END;")).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            let second = source(1, "second");
            assert!(actor
                .admit_atomic(second.clone(), 2000, |conn, source, _| {
                    conn.execute("INSERT INTO atomic_metadata VALUES (?1)", [&source.mid])?;
                    Ok(())
                })
                .is_err());
            assert_eq!(ledger.snapshot_sources(&scope())?, vec![first]);
            let count: u64 = db
                .with_read(|conn| {
                    conn.query_row("SELECT COUNT(*) FROM atomic_metadata", [], |r| r.get(0))
                })
                .unwrap();
            assert_eq!(count, 1);
            assert_eq!(actor.next_ordinal()?, 1);
            Ok(())
        })
        .unwrap();
}

#[test]
fn recovery_generation_floor_never_recreates_an_announced_lineage() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(cortexkit_store::open_sqlite(&descriptor(&dir)).unwrap());
    let ledger = StepLedger::from_shared(db.clone()).unwrap();
    let mut current = ledger.current_scope("/project", "session").unwrap();
    let mut announced = vec![current.lineage_id()];
    for _ in 0..20 {
        current = ledger.fork(&current, "session", None).unwrap();
        announced.push(current.lineage_id());
    }
    db.with_conn_fenced(|conn|conn.execute("UPDATE cc_step_head SET state_json=json_set(state_json,'$.fork',5) WHERE conversation_key='session'",[]).map(|_|())).unwrap();
    let restored = ledger.current_scope("/project", "session").unwrap();
    assert_eq!(restored.epoch, 5);
    let recovered = ledger
        .fork_after_state_loss(&restored, "native-session", 1000)
        .unwrap();
    assert_eq!(recovered.epoch, 1000);
    assert!(!announced.contains(&recovered.lineage_id()));
    let next = ledger.fork(&recovered, "session", None).unwrap();
    assert_eq!(next.epoch, 1001);
    assert!(!announced.contains(&next.lineage_id()));
}

#[test]
fn admission_times_are_durable_write_once_and_update_only_for_new_sources() {
    let dir = tempfile::tempdir().unwrap();
    let descriptor = descriptor(&dir);
    let first = source(0, "first");
    let second = source(1, "second");
    {
        let ledger = StepLedger::open(&descriptor).unwrap();
        ledger
            .with_actor(&scope(), |actor| {
                assert_eq!(actor.updated_at_ms()?, None);
                actor.admit_at(first.clone(), 1000)?;
                assert_eq!(actor.source_admitted_at_ms(&first.mid)?, Some(1000));
                assert_eq!(actor.updated_at_ms()?, Some(1000));
                actor.admit_at(first.clone(), 2000)?;
                assert_eq!(actor.source_admitted_at_ms(&first.mid)?, Some(1000));
                assert_eq!(actor.updated_at_ms()?, Some(1000));
                actor.admit_at(second.clone(), 3000)?;
                assert_eq!(actor.updated_at_ms()?, Some(3000));
                Ok(())
            })
            .unwrap();
    }
    let ledger = StepLedger::open(&descriptor).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            assert_eq!(actor.source_admitted_at_ms(&first.mid)?, Some(1000));
            assert_eq!(actor.source_admitted_at_ms(&second.mid)?, Some(3000));
            assert_eq!(actor.updated_at_ms()?, Some(3000));
            assert_eq!(actor.source_admitted_at_ms("unknown")?, None);
            Ok(())
        })
        .unwrap();
}

#[test]
fn admission_time_migration_leaves_older_rows_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(cortexkit_store::open_sqlite(&descriptor(&dir)).unwrap());
    db.migrate(NAMESPACE, &MIGRATIONS[..6]).unwrap();
    db.with_conn_fenced(|conn| {
        conn.execute("INSERT INTO cc_step_lineage (lineage_id,state_json) VALUES (?1,?2)", rusqlite::params![scope().lineage_id(), serde_json::to_string(&LineageState::new(scope())).unwrap()])?;
        conn.execute("INSERT INTO cc_step_source (lineage_id,ordinal,mid,ingest,provenance) VALUES (?1,0,'old',x'7b7d',x'7b7d')", [scope().lineage_id()])?;
        Ok(())
    }).unwrap();
    let ledger = StepLedger::from_shared(db).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            assert_eq!(actor.source_admitted_at_ms("old")?, None);
            assert_eq!(actor.updated_at_ms()?, None);
            Ok(())
        })
        .unwrap();
}

#[test]
fn admission_time_and_lineage_progress_roll_back_with_a_failed_admission() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(cortexkit_store::open_sqlite(&descriptor(&dir)).unwrap());
    let ledger = StepLedger::from_shared(db.clone()).unwrap();
    let first = source(0, "first");
    ledger
        .with_actor(&scope(), |actor| actor.admit_at(first.clone(), 1000))
        .unwrap();
    db.with_conn_fenced(|conn| {
        conn.execute_batch("CREATE TRIGGER fail_admission_time BEFORE UPDATE ON cc_step_lineage BEGIN SELECT RAISE(ABORT,'reject progress'); END;")
    }).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            let second = source(1, "second");
            assert!(actor.admit_at(second.clone(), 2000).is_err());
            assert_eq!(actor.source_admitted_at_ms(&second.mid)?, None);
            assert_eq!(actor.updated_at_ms()?, Some(1000));
            assert_eq!(actor.sources()?, vec![first]);
            assert_eq!(actor.next_ordinal()?, 1);
            Ok(())
        })
        .unwrap();
}

#[test]
fn ids_are_message_local_across_prefix_rewrite() {
    let old_prefix = source(0, "original prefix");
    let tail = source(1, "unchanged tail");
    let rewritten_prefix = source(0, "rewritten prefix");
    let rebuilt_tail = source(1, "unchanged tail");
    assert_ne!(
        old_prefix.mid, rewritten_prefix.mid,
        "different ingest bytes must not reuse an ID"
    );
    assert_eq!(
        tail.mid, rebuilt_tail.mid,
        "an earlier rewrite cannot participate in a tail ID"
    );
    assert_ne!(source(0, "duplicate").mid, source(1, "duplicate").mid);

    let dir = tempfile::tempdir().unwrap();
    let ledger = StepLedger::open(&descriptor(&dir)).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            actor.admit(old_prefix)?;
            actor.admit(tail.clone())?;
            // An edit at an already allocated ordinal needs a new conversation
            // generation. Refusing the edit must preserve the unchanged tail's ID.
            refused(actor.admit(rewritten_prefix), Refusal::OrdinalReuse);
            assert_eq!(actor.admit(rebuilt_tail)?.source, tail);
            Ok(())
        })
        .unwrap();
}

#[test]
fn known_id_content_mismatch_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = StepLedger::open(&descriptor(&dir)).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            let original = source(0, "immutable original");
            actor.admit(original.clone())?;
            let mut mismatch = source(0, "different content");
            mismatch.mid.clone_from(&original.mid);
            refused(actor.admit(mismatch), Refusal::IdentityMismatch);
            assert_eq!(actor.sources()?, vec![original]);
            assert_eq!(actor.next_ordinal()?, 1);
            Ok(())
        })
        .unwrap();
}

#[test]
fn admission_is_ingest_once_and_keeps_first_provenance() {
    let dir = tempfile::tempdir().unwrap();
    let descriptor = descriptor(&dir);
    let original = source(0, "native");
    {
        let ledger = StepLedger::open(&descriptor).unwrap();
        ledger
            .with_actor(&scope(), |actor| {
                assert!(actor.admit(original.clone())?.newly_admitted);
                let mut equivalent = original.clone();
                equivalent.provenance = b"different whitespace and render-only markers".to_vec();
                let admission = actor.admit(equivalent)?;
                assert!(!admission.newly_admitted);
                assert_eq!(admission.source, original);
                Ok(())
            })
            .unwrap();
    }
    let ledger = StepLedger::open(&descriptor).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            assert!(!actor.admit(original.clone())?.newly_admitted);
            assert_eq!(actor.sources()?, vec![original]);
            assert_eq!(actor.next_ordinal()?, 1);
            Ok(())
        })
        .unwrap();
}

#[test]
fn frozen_answer_is_replayed_byte_identically_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let descriptor = descriptor(&dir);
    let original = source(0, "subject");
    let fence = fence(&original);
    let frozen = answer(b"{ \"tag\":\"one\", \"escape\":\"\\u0061\" }\n");
    {
        let ledger = StepLedger::open(&descriptor).unwrap();
        ledger
            .with_actor(&scope(), |actor| {
                actor.admit(original.clone())?;
                actor.begin_step(fence.clone())?;
                assert_eq!(
                    actor.freeze_step_with_served(
                        &fence,
                        frozen.clone(),
                        Some(original.ingest.clone())
                    )?,
                    frozen
                );
                Ok(())
            })
            .unwrap();
    }
    let ledger = StepLedger::open(&descriptor).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            let recomputed = answer(b"{\"tag\":\"new-allocation\",\"escape\":\"a\"}");
            assert_eq!(
                actor.freeze_step_with_served(&fence, recomputed, Some(original.ingest.clone()))?,
                frozen,
                "recovery must replay the old answer, not newly allocated tags"
            );
            assert_eq!(actor.steps()?[0].answer.as_ref(), Some(&frozen));
            Ok(())
        })
        .unwrap();
}

#[test]
fn served_digest_binds_source_mid_and_exact_bytes() {
    let bytes = "{\"role\":\"user\",\"content\":\"§1§ \\u0061\"}".as_bytes();
    let served = ServedMessage::new("ccs-source", String::from_utf8(bytes.to_vec()).unwrap());
    // Independent SHA-256 vector: each field has an eight-byte big-endian length.
    assert_eq!(
        served.digest,
        "8c95aa7835563e883a1c6053207e009d4bcec6c56b94dece57f5889424805e95"
    );
    assert_ne!(served.digest, ServedMessage::digest_for("ccs-other", bytes));
    assert_ne!(
        served.digest,
        ServedMessage::digest_for(
            "ccs-source",
            r#"{"role":"user","content":"§1§ a"}"#.as_bytes()
        )
    );
    assert_ne!(
        ServedMessage::digest_for("a", b"bc"),
        ServedMessage::digest_for("ab", b"c")
    );
}

#[test]
fn format2_freeze_persists_served_bytes_and_digest_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let descriptor = descriptor(&dir);
    let original = source(0, "subject");
    let fence = fence(&original);
    let frozen = answer(b"exact provider answer");
    let prefix = "{ \"role\": \"user\", \"content\": \"§7§ \\u0061";
    let suffix = "\" }\n";
    let bytes = format!(
        "{prefix}{}{suffix}",
        "x".repeat(64 * 1024 - prefix.len() - suffix.len())
    );
    assert_eq!(bytes.len(), 64 * 1024);
    {
        let ledger = StepLedger::open(&descriptor).unwrap();
        ledger
            .with_actor(&scope(), |actor| {
                actor.admit(original.clone())?;
                actor.begin_step(fence.clone())?;
                assert_eq!(
                    actor.freeze_step_with_served(
                        &fence,
                        frozen.clone(),
                        Some(bytes.as_bytes().to_vec())
                    )?,
                    frozen
                );
                // Check the serialized row, not just the in-memory candidate.
                let encoded: String = ledger
                    .store
                    .with_conn(|conn| {
                        conn.query_row(
                            "SELECT record_json FROM cc_step_record WHERE source_mid = ?1",
                            [&original.mid],
                            |row| row.get(0),
                        )
                    })
                    .unwrap();
                let json: serde_json::Value = serde_json::from_str(&encoded).unwrap();
                assert_eq!(json["format"], 2);
                assert!(
                    encoded.len() * 10 < bytes.len() * 13,
                    "served record expanded {} message bytes to {} stored bytes",
                    bytes.len(),
                    encoded.len()
                );
                assert_eq!(json["served"]["bytes"].as_str(), Some(bytes.as_str()));
                assert_eq!(
                    json["served"]["digest"],
                    ServedMessage::digest_for(&original.mid, bytes.as_bytes())
                );
                Ok(())
            })
            .unwrap();
    }
    let ledger = StepLedger::open(&descriptor).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            assert_eq!(
                actor.steps()?,
                vec![StepRecord {
                    format: 2,
                    reported: false,
                    fence: fence.clone(),
                    answer: Some(frozen.clone()),
                    served: Some(ServedMessage::new(&original.mid, bytes)),
                }]
            );
            let before = actor.steps()?;
            assert_eq!(
                actor.freeze_step_with_served(
                    &fence,
                    answer(b"new answer"),
                    Some(b"new bytes".to_vec())
                )?,
                frozen
            );
            assert_eq!(
                actor.steps()?,
                before,
                "a retry may not rewrite a committed served record"
            );
            assert_eq!(
                actor.sources()?,
                vec![original],
                "served bytes never replace ingest"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn format2_applied_ops_require_served_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = StepLedger::open(&descriptor(&dir)).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            let original = source(0, "needs served bytes");
            let fence = fence(&original);
            actor.admit(original)?;
            actor.begin_step(fence.clone())?;
            for operations in [
                br#"[{"op":"prepend","text":"tag"}]"#.as_slice(),
                b"malformed ops",
            ] {
                let mut candidate = answer(b"provider answer");
                if let MessageOutcome::Applied(subjects) = &mut candidate.outcome {
                    subjects[0].operations = b" [ ] \n".to_vec();
                    subjects[1].operations = operations.to_vec();
                }
                refused(
                    actor.freeze_step_with_served(&fence, candidate, None),
                    Refusal::MissingServedMessage,
                );
                let pending = actor.steps()?.remove(0);
                assert!(pending.answer.is_none());
                assert!(pending.served.is_none());
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn format2_freeze_rejects_non_utf8_served_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = StepLedger::open(&descriptor(&dir)).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            let original = source(0, "invalid served text");
            let fence = fence(&original);
            actor.admit(original)?;
            let pending = actor.begin_step(fence.clone())?;
            refused(
                actor.freeze_step_with_served(&fence, answer(b"provider answer"), Some(vec![0xff])),
                Refusal::InvalidServedUtf8,
            );
            assert_eq!(actor.steps()?, vec![pending]);
            Ok(())
        })
        .unwrap();
}

#[test]
fn format2_empty_and_unavailable_answers_need_no_served_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = StepLedger::open(&descriptor(&dir)).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            let mut empty = answer(b"empty ops");
            if let MessageOutcome::Applied(subjects) = &mut empty.outcome {
                for subject in subjects {
                    subject.operations = b" [ ] \n".to_vec();
                }
            }
            let unavailable = FrozenAnswer {
                wire: Vec::new(),
                outcome: MessageOutcome::Unavailable {
                    reason: "hook unavailable".into(),
                },
            };
            for (ordinal, candidate) in [empty, unavailable].into_iter().enumerate() {
                let original = source(ordinal as u64, "no served record");
                let fence = fence(&original);
                actor.admit(original)?;
                actor.begin_step(fence.clone())?;
                actor.freeze_step_with_served(&fence, candidate, None)?;
            }
            for record in actor.steps()? {
                assert_eq!(record.format, 2);
                assert!(record.answer.is_some());
                assert!(record.served.is_none());
            }
            Ok(())
        })
        .unwrap();
}

// Literal pre-format rows keep this fixture independent of the current serializers.
// E has empty operations; N has a prepend. Neither row ever stored served bytes.
const LEGACY_STEP_RECORDS: [&str; 2] = [
    r#"{
        "fence": {
            "request_id": "hook-E",
            "source_mid": "ccs-7b8b82f3c912cb7ae58a394366891ded19cdb4d46f75bb1b571501d94e750165",
            "input_digest": "e5c0030f0a8616984ebbfc2c0a7a5b9885d5b375b07c6c83d4f5e6fbd17ee383",
            "declaration_generation": "legacy-generation",
            "view": {"compaction_id": "head", "version": 1},
            "parts": ["user"]
        },
        "answer": {"wire": [123,125], "outcome": {"Applied": [
            {"part": "user", "operations": [91,93], "tags": []}
        ]}}
    }"#,
    r#"{
        "fence": {
            "request_id": "hook-N",
            "source_mid": "ccs-fa1ea4be0dc846641aa39c10bdb2af32b68962d0abcbfa50022b2ac084088aa2",
            "input_digest": "893062a249c9e625c4c8ca9d6fe896736816e29f617d448e14a42290801cebc2",
            "declaration_generation": "legacy-generation",
            "view": {"compaction_id": "head", "version": 1},
            "parts": ["user"]
        },
        "answer": {"wire": [123,125], "outcome": {"Applied": [
            {"part": "user", "operations": [91,123,34,111,112,34,58,34,112,114,101,112,101,110,100,34,44,34,98,108,111,99,107,34,58,48,44,34,116,101,120,116,34,58,34,108,101,103,97,99,121,32,34,125,93], "tags": []}
        ]}}
    }"#,
];

#[test]
fn pre_format_store_loads_legacy_empty_and_nonempty_applied_records() {
    let dir = tempfile::tempdir().unwrap();
    let descriptor = descriptor(&dir);
    {
        let db = cortexkit_store::open_sqlite(&descriptor).unwrap();
        db.migrate(NAMESPACE, MIGRATIONS).unwrap();
        db.with_conn(|conn| {
            conn.execute(
                "INSERT INTO cc_step_lineage (lineage_id, state_json) VALUES (?1, ?2)",
                rusqlite::params![
                    scope().lineage_id(),
                    r#"{
                    "scope": {"project":"/project", "conversation_key":"session", "epoch":0},
                    "next_ordinal":2,
                    "lane": {"cursor":1, "applied":null, "not_applied":null,
                        "notice":null, "notice_ack":null, "snapshot":null, "status_template":null}
                }"#
                ],
            )?;
            for (ordinal, encoded) in LEGACY_STEP_RECORDS.iter().enumerate() {
                let json: serde_json::Value = serde_json::from_str(encoded).unwrap();
                assert!(json.get("format").is_none());
                assert!(json.get("served").is_none());
                let mid = json["fence"]["source_mid"].as_str().unwrap();
                let request = json["fence"]["request_id"].as_str().unwrap();
                let ingest = if ordinal == 0 {
                    br#"{"role":"user","content":"legacy E"}"#.as_slice()
                } else {
                    br#"{"role":"user","content":"legacy N"}"#.as_slice()
                };
                conn.execute(
                    "INSERT INTO cc_step_source (lineage_id, ordinal, mid, ingest, provenance) VALUES (?1, ?2, ?3, ?4, ?4)",
                    rusqlite::params![scope().lineage_id(), ordinal, mid, ingest],
                )?;
                conn.execute(
                    "INSERT INTO cc_step_record VALUES (?1, ?2, ?3, ?4)",
                    rusqlite::params![scope().lineage_id(), mid, request, encoded],
                )?;
            }
            Ok(())
        })
        .unwrap();
    }
    let ledger = StepLedger::open(&descriptor).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            assert_eq!(actor.next_ordinal()?, 2);
            assert_eq!(actor.lane()?.cursor, Some(1));
            let records = actor.steps()?;
            assert_eq!(records.len(), 2);
            for (index, record) in records.iter().enumerate() {
                assert_eq!(record.format, 1);
                assert!(record.served.is_none());
                let MessageOutcome::Applied(subjects) = &record.answer.as_ref().unwrap().outcome
                else {
                    panic!("fixture must contain Applied records");
                };
                assert_eq!(subjects.len(), 1);
                let ops: Vec<serde_json::Value> =
                    serde_json::from_slice(&subjects[0].operations).unwrap();
                assert_eq!(ops.is_empty(), index == 0);
                // Recovered legacy answers must not acquire a new served baseline.
                actor.freeze_step_with_served(
                    &record.fence,
                    answer(b"new answer"),
                    Some(b"new bytes".to_vec()),
                )?;
            }
            assert_eq!(actor.steps()?, records);
            for original in actor.sources()? {
                assert_eq!(
                    SourceMessage::native(
                        original.ordinal,
                        original.ingest.clone(),
                        original.provenance.clone()
                    ),
                    original
                );
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn failed_freeze_surfaces_store_error_and_commits_no_answer_or_served_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(cortexkit_store::open_sqlite(&descriptor(&dir)).unwrap());
    let ledger = StepLedger::from_shared(db.clone()).unwrap();
    ledger.with_actor(&scope(), |actor| {
        let original = source(0, "atomic served record");
        let fence = fence(&original);
        actor.admit(original.clone())?;
        let pending = actor.begin_step(fence.clone())?;
        // Abort after SQLite has performed the UPDATE, forcing transaction rollback.
        db.with_conn(|conn| conn.execute_batch(
            "CREATE TRIGGER fail_freeze AFTER UPDATE ON cc_step_record
             BEGIN SELECT RAISE(ABORT, 'simulated freeze storage failure'); END;"
        )).unwrap();
        let frozen = answer(b"frozen answer");
        let bytes = br#"{"role":"user","content":"served"}"#.to_vec();
        {
            let result = actor.freeze_step_with_served(&fence, frozen.clone(), Some(bytes.clone()));
            assert!(matches!(result, Err(Error::Store(_))), "storage failures must reach the lane's retryable unavailable mapping: {result:?}");
            assert_eq!(actor.steps()?, vec![pending.clone()]);
        }
        db.with_conn(|conn| conn.execute_batch("DROP TRIGGER fail_freeze;")).unwrap();
        actor.freeze_step_with_served(&fence, frozen.clone(), Some(bytes.clone()))?;
        assert_eq!(actor.steps()?, vec![StepRecord {
            format: 2,
            reported: false,
            fence,
            answer: Some(frozen),
            served: Some(ServedMessage::new(&original.mid, String::from_utf8(bytes).unwrap())),
        }]);
        Ok(())
    }).unwrap();
}

#[test]
fn crash_after_mc_commit_retains_pending_request_fence() {
    let dir = tempfile::tempdir().unwrap();
    let descriptor = descriptor(&dir);
    let original = source(0, "pending subject");
    let fence = fence(&original);
    {
        let ledger = StepLedger::open(&descriptor).unwrap();
        ledger
            .with_actor(&scope(), |actor| {
                actor.admit(original.clone())?;
                actor.begin_step(fence.clone())?;
                // Magic Context may have committed its hook answer here, before the
                // gateway has durably frozen the returned bytes and tag references.
                Ok(())
            })
            .unwrap();
    }
    let ledger = StepLedger::open(&descriptor).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            assert_eq!(
                actor.steps()?,
                vec![StepRecord {
                    format: 1,
                    reported: false,
                    fence: fence.clone(),
                    answer: None,
                    served: None,
                }]
            );
            let mut retry = fence.clone();
            retry.request_id = "fresh-hook-request".into();
            refused(actor.begin_step(retry), Refusal::FenceMismatch);
            refused(
                actor.prepare_publication(intent(&original)),
                Refusal::UnfrozenSource,
            );
            let recovered_mc_answer = answer(b"committed MC response bytes");
            actor.freeze_step_with_served(
                &fence,
                recovered_mc_answer.clone(),
                Some(original.ingest.clone()),
            )?;
            assert_eq!(
                actor.steps()?[0].answer.as_ref(),
                Some(&recovered_mc_answer)
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn partial_subject_outcomes_cannot_publish() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = StepLedger::open(&descriptor(&dir)).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            let original = source(0, "two subjects");
            let fence = fence(&original);
            actor.admit(original.clone())?;
            actor.begin_step(fence.clone())?;
            let mut partial = answer(b"only one subject");
            if let MessageOutcome::Applied(subjects) = &mut partial.outcome {
                subjects.pop();
            }
            refused(
                actor.freeze_step_with_served(&fence, partial, Some(original.ingest.clone())),
                Refusal::PartialOutcome,
            );
            assert!(actor.steps()?[0].answer.is_none());
            refused(
                actor.prepare_publication(intent(&original)),
                Refusal::UnfrozenSource,
            );
            let unavailable = FrozenAnswer {
                wire: b"unavailable".to_vec(),
                outcome: MessageOutcome::Unavailable {
                    reason: "hook timeout".into(),
                },
            };
            actor.freeze_step_with_served(&fence, unavailable.clone(), None)?;
            assert_eq!(actor.steps()?[0].answer.as_ref(), Some(&unavailable));
            actor.prepare_publication(intent(&original))?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn publication_restart_does_not_promote_unsent_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let descriptor = descriptor(&dir);
    let original = source(0, "source");
    let expected = intent(&original);
    let publication;
    {
        let ledger = StepLedger::open(&descriptor).unwrap();
        publication = ledger
            .with_actor(&scope(), |actor| {
                actor.admit(original.clone())?;
                actor.begin_step(fence(&original))?;
                actor.freeze_step_with_served(
                    &fence(&original),
                    answer(b"frozen hook bytes"),
                    Some(original.ingest.clone()),
                )?;
                actor.prepare_publication(expected.clone())
            })
            .unwrap();
    }
    let ledger = StepLedger::open(&descriptor).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            let replay = actor.publication("send-1")?.unwrap();
            assert_eq!(replay, publication);
            assert_eq!(replay.intent.envelope, expected.envelope);
            assert_eq!(replay.dispatch, DispatchState::Prepared);
            refused(
                actor.record_terminal("send-1", b"response".to_vec()),
                Refusal::NotDispatched,
            );
            refused(
                actor.record_dispatched("send-1", "wrong-envelope"),
                Refusal::PublicationMismatch,
            );
            let mut changed = expected;
            changed.envelope.push(b' ');
            refused(
                actor.prepare_publication(changed),
                Refusal::PublicationMismatch,
            );
            actor.record_dispatched("send-1", &replay.envelope_digest)?;
            actor.record_terminal("send-1", b"response/usage bytes".to_vec())?;
            actor.record_dispatched("send-1", &replay.envelope_digest)?;
            assert_eq!(
                actor.publication("send-1")?.unwrap().dispatch,
                DispatchState::Terminal(b"response/usage bytes".to_vec())
            );
            Ok(())
        })
        .unwrap();
    drop(ledger);
    let ledger = StepLedger::open(&descriptor).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            assert_eq!(
                actor.publication("send-1")?.unwrap().dispatch,
                DispatchState::Terminal(b"response/usage bytes".to_vec())
            );
            refused(
                actor.record_terminal("send-1", b"different response".to_vec()),
                Refusal::PublicationMismatch,
            );
            Ok(())
        })
        .unwrap();
}

fn legacy_fps(message: &SourceMessage) -> MessageFps {
    MessageFps {
        content_fp: content_fingerprint(&serde_json::from_slice(&message.ingest).unwrap()),
        identity_fp: Some(digest_fields(&[&message.ingest])),
    }
}

#[test]
fn import_mid_preserves_active_and_displaced_ids_and_allocation_floor() {
    let dir = tempfile::tempdir().unwrap();
    let descriptor = descriptor(&dir);
    let db = Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap());
    let mid = MidStore::from_shared(db.clone()).unwrap();
    let original = [source(0, "head"), source(1, "tail")];
    let first = mid
        .resolve_and_assign_fps(
            "session",
            None,
            &original.iter().map(legacy_fps).collect::<Vec<_>>(),
            1,
        )
        .unwrap();
    let displaced = source(2, "spinner");
    let second = mid
        .resolve_and_assign_fps(
            "session",
            None,
            &[legacy_fps(&original[0]), legacy_fps(&displaced)],
            2,
        )
        .unwrap();
    assert!(!second.switched);
    let imports: Vec<_> = original
        .iter()
        .zip(&first.assigned)
        .map(|(source, pin)| {
            let mut source = source.clone();
            source.mid.clone_from(&pin.mid);
            source.ordinal = pin.ordinal;
            ImportMessage {
                legacy_identity_fp: legacy_fps(&source).identity_fp.unwrap(),
                source,
            }
        })
        .chain(std::iter::once({
            let mut source = displaced;
            source.mid.clone_from(&second.assigned[1].mid);
            source.ordinal = second.assigned[1].ordinal;
            ImportMessage {
                legacy_identity_fp: legacy_fps(&source).identity_fp.unwrap(),
                source,
            }
        }))
        .collect();
    let pins_before = mid.pins("session").unwrap();
    let ledger = StepLedger::from_shared(db).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            actor.import_mid(&imports)?;
            actor.import_mid(&imports)?;
            assert_eq!(actor.next_ordinal()?, 3);
            assert_eq!(actor.sources()?.len(), 3);
            let recovered = actor.admit(imports[1].source.clone())?;
            assert!(!recovered.newly_admitted);
            assert_eq!(recovered.source.mid, first.assigned[1].mid);
            refused(
                actor.admit(source(1, "cannot reuse retired ordinal")),
                Refusal::OrdinalReuse,
            );
            assert!(actor.admit(source(3, "new native tail"))?.newly_admitted);
            Ok(())
        })
        .unwrap();
    assert_eq!(mid.pins("session").unwrap(), pins_before);
}

#[test]
fn import_rejects_structural_only_matches_and_rolls_back_all_sources() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(cortexkit_store::open_sqlite(&descriptor(&dir)).unwrap());
    let mid = MidStore::from_shared(db.clone()).unwrap();
    let originals = [source(0, "first"), source(1, "second")];
    let assigned = mid
        .resolve_and_assign_fps(
            "session",
            None,
            &originals.iter().map(legacy_fps).collect::<Vec<_>>(),
            1,
        )
        .unwrap();
    let mut imports: Vec<_> = originals
        .iter()
        .zip(&assigned.assigned)
        .map(|(source, pin)| {
            let mut source = source.clone();
            source.mid.clone_from(&pin.mid);
            ImportMessage {
                legacy_identity_fp: legacy_fps(&source).identity_fp.unwrap(),
                source,
            }
        })
        .collect();
    imports[1].legacy_identity_fp = "different normalized identity".into();
    let ledger = StepLedger::from_shared(db).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            refused(actor.import_mid(&imports), Refusal::InvalidImport);
            assert!(
                actor.sources()?.is_empty(),
                "the valid first source must not commit before the invalid second"
            );
            assert_eq!(actor.next_ordinal()?, 0);
            Ok(())
        })
        .unwrap();
}

#[test]
fn new_namespace_keeps_rollback_migration_chains_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(cortexkit_store::open_sqlite(&descriptor(&dir)).unwrap());
    MidStore::from_shared(db.clone()).unwrap();
    // The chains the rollback binary also owns must stay exactly where it left them;
    // registering the step lane adds only namespaces that binary has never seen.
    let before = crate::migration_chains();
    let legacy = |chains: &[(&'static str, u32)]| {
        chains
            .iter()
            .copied()
            .filter(|(namespace, _)| {
                matches!(
                    *namespace,
                    "deferred_commands" | "descent_edges" | "hook_cut" | "mid" | "steer_ledger"
                )
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        legacy(&before),
        vec![
            ("deferred_commands", 2),
            ("descent_edges", 1),
            ("hook_cut", 1),
            ("mid", 4),
            ("steer_ledger", 1)
        ]
    );
    assert_eq!(
        before,
        vec![
            ("cc_hook_cut_step", 1),
            ("cc_step_provider_context", 1),
            ("cc_step_state", 8),
            ("cc_usage_token_ratio", 1),
            ("deferred_commands", 2),
            ("descent_edges", 1),
            ("hook_cut", 1),
            ("mid", 4),
            ("steer_ledger", 1)
        ]
    );
    StepLedger::from_shared(db.clone()).unwrap();
    assert_eq!(crate::migration_chains(), before);
    let old_outcome = db
        .migrate(
            crate::mid::store::MID_NAMESPACE,
            crate::mid::store::MIGRATIONS,
        )
        .unwrap();
    assert_eq!(old_outcome.recorded, 4);
    assert!(!old_outcome.store_ahead());
    for (namespace, migrations, expected) in [
        (
            crate::deferred_command::COMMAND_NAMESPACE,
            crate::deferred_command::MIGRATIONS,
            2,
        ),
        (
            crate::descent_edge::DESCENT_NAMESPACE,
            crate::descent_edge::MIGRATIONS,
            1,
        ),
    ] {
        let outcome = db.migrate(namespace, migrations).unwrap();
        assert_eq!(outcome.recorded, expected);
        assert!(!outcome.store_ahead());
    }
    let new_outcome = db.migrate(NAMESPACE, MIGRATIONS).unwrap();
    assert_eq!(new_outcome.recorded, 8);
    assert_ne!(NAMESPACE, "mid");
    let ratio_outcome = db
        .migrate(
            crate::usage_store::RATIO_NAMESPACE,
            crate::usage_store::RATIO_MIGRATIONS,
        )
        .unwrap();
    assert_eq!(ratio_outcome.recorded, 1);
    assert!(!ratio_outcome.store_ahead());
}

#[test]
fn lineage_scope_separates_projects_epochs_and_subagents() {
    let scope = scope();
    let mut other_project = scope.clone();
    other_project.project = "/other-project".into();
    let mut subagent = scope.clone();
    subagent.conversation_key = "session/agent".into();
    let mut next_epoch = scope.clone();
    next_epoch.epoch = 1;
    for other in [other_project, subagent, next_epoch] {
        assert_ne!(scope.lineage_id(), other.lineage_id());
    }
}

#[tokio::test]
async fn actor_permit_orders_one_lineage_but_not_subagents() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = StepLedger::open(&descriptor(&dir)).unwrap();
    let parent = scope();
    let first = ledger.actor(&parent).await.unwrap();
    let mut subagent = parent.clone();
    subagent.conversation_key = "session/agent".into();
    let independent =
        tokio::time::timeout(std::time::Duration::from_secs(1), ledger.actor(&subagent))
            .await
            .unwrap()
            .unwrap();
    assert_ne!(first.lineage_id(), independent.lineage_id());
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), ledger.actor(&parent))
            .await
            .is_err(),
        "another send cannot acquire this lineage while its first actor is alive"
    );
    drop(first);
    let next = tokio::time::timeout(std::time::Duration::from_secs(1), ledger.actor(&parent))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.lineage_id(), parent.lineage_id());
}

#[test]
fn import_resolved_epoch_preserves_unexplained_descent_evidence() {
    use crate::descent_edge::{DescentEdgeStore, Hop};
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(cortexkit_store::open_sqlite(&descriptor(&dir)).unwrap());
    let mid = MidStore::from_shared(db.clone()).unwrap();
    let original = [source(0, "old head"), source(1, "tail")];
    mid.resolve_and_assign_fps(
        "session",
        None,
        &original.iter().map(legacy_fps).collect::<Vec<_>>(),
        1,
    )
    .unwrap();
    let replacement = source(0, "native rewrite");
    let resolved = mid
        .resolve_and_assign_fps("session", None, &[legacy_fps(&replacement)], 2)
        .unwrap();
    assert!(resolved.switched);
    let prior = resolved.prior.as_ref().unwrap();
    let edges = DescentEdgeStore::from_shared(db.clone()).unwrap();
    edges
        .record_hop(
            "session",
            &Hop {
                prior_key: prior.conversation_key.clone(),
                prior_epoch: prior.epoch,
                new_key: resolved.conversation_key.clone(),
                new_epoch: resolved.epoch,
                compaction_observed: false,
            },
            3,
        )
        .unwrap();
    let before = edges.compose_for_delivery("session", 4).unwrap().unwrap();
    let base_scope = scope();
    let scope = Scope {
        project: "/project".into(),
        conversation_key: resolved.conversation_key.clone(),
        epoch: resolved.epoch,
    };
    let mut imported = replacement;
    imported.mid.clone_from(&resolved.assigned[0].mid);
    imported.ordinal = resolved.assigned[0].ordinal;
    let import = ImportMessage {
        legacy_identity_fp: legacy_fps(&imported).identity_fp.unwrap(),
        source: imported.clone(),
    };
    let ledger = StepLedger::from_shared(db).unwrap();
    ledger
        .with_actor(&scope, |actor| {
            actor.import_mid(&[import])?;
            assert_eq!(actor.sources()?, vec![imported]);
            assert_eq!(actor.next_ordinal()?, 3);
            assert_ne!(actor.lineage_id(), base_scope.lineage_id());
            Ok(())
        })
        .unwrap();
    assert_eq!(edges.outstanding("session").unwrap(), 1);
    assert_eq!(
        edges.compose_for_delivery("session", 5).unwrap().unwrap(),
        before
    );
    assert!(!before.compaction_observed);
}

#[test]
fn failed_publication_commit_leaves_no_replayable_intent() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(cortexkit_store::open_sqlite(&descriptor(&dir)).unwrap());
    let ledger = StepLedger::from_shared(db.clone()).unwrap();
    let original = source(0, "source");
    ledger.with_actor(&scope(), |actor| {
        actor.admit(original.clone())?;
        actor.begin_step(fence(&original))?;
        actor.freeze_step_with_served(&fence(&original), answer(b"frozen"), Some(original.ingest.clone()))?;
        db.with_conn(|conn| conn.execute_batch("CREATE TRIGGER fail_step_write BEFORE INSERT ON cc_step_publication BEGIN SELECT RAISE(ABORT, 'simulated storage failure'); END;")).unwrap();
        assert!(matches!(actor.prepare_publication(intent(&original)), Err(Error::Store(_))));
        db.with_conn(|conn| conn.execute_batch("DROP TRIGGER fail_step_write;")).unwrap();
        assert!(actor.publication("send-1")?.is_none());
        assert!(actor.steps()?[0].answer.is_some());
        Ok(())
    }).unwrap();
}

/// Per-turn store cost at realistic conversation sizes, run on demand:
/// `cargo test --release -p thalamus-core --lib -- --ignored --nocapture store_cost`.
/// Message sizes cycle through a short user turn, an assistant answer, a large tool
/// result and a mid-sized tool call, about 1.6 KB on average. Each measured edit is one
/// admission (the edit every new message costs), plus a freeze for a typical hook.
#[test]
#[ignore = "measurement, not a regression gate"]
fn store_cost_per_edit_at_conversation_sizes() {
    const SIZES: [usize; 4] = [300, 1_200, 4_000, 800];
    for target in [100usize, 1_000, 3_000] {
        let dir = tempfile::tempdir().unwrap();
        let ledger = StepLedger::open(&descriptor(&dir)).unwrap();
        let scope = scope();
        let message = |ordinal: usize| {
            let text = "x".repeat(SIZES[ordinal % SIZES.len()]);
            let role = if ordinal.is_multiple_of(2) {
                "user"
            } else {
                "assistant"
            };
            let bytes =
                serde_json::to_vec(&serde_json::json!({"role": role, "content": text})).unwrap();
            SourceMessage::native(ordinal as u64, bytes.clone(), bytes)
        };
        let mut timings = Vec::new();
        let mut freeze = std::time::Duration::ZERO;
        let mut read = std::time::Duration::ZERO;
        ledger
            .with_actor(&scope, |actor| {
                for ordinal in 0..target {
                    let started = std::time::Instant::now();
                    actor.admit(message(ordinal))?;
                    if ordinal + 20 >= target {
                        timings.push(started.elapsed());
                    }
                }
                // One hook freeze on the newest message: begin, then freeze.
                let newest = message(target - 1);
                let mut fence = fence(&newest);
                fence.parts = vec!["user".into()];
                let started = std::time::Instant::now();
                actor.begin_step(fence.clone())?;
                actor.freeze_step_with_served(
                    &fence,
                    FrozenAnswer {
                        wire: b"{\"answer\":\"pass\"}".to_vec(),
                        outcome: MessageOutcome::Applied(vec![SubjectOutcome {
                            part: "user".into(),
                            operations: b"[]".to_vec(),
                            tags: Vec::new(),
                        }]),
                    },
                    None,
                )?;
                freeze = started.elapsed();
                // The whole-history read a turn makes when it renders.
                let started = std::time::Instant::now();
                assert_eq!(actor.sources()?.len(), target);
                read = started.elapsed();
                Ok(())
            })
            .unwrap();
        let row_bytes: i64 = ledger
            .store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT (SELECT COALESCE(SUM(LENGTH(state_json)), 0) FROM cc_step_lineage)",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        timings.sort();
        let median = timings[timings.len() / 2];
        let max = timings[timings.len() - 1];
        println!(
            "store cost: {target} messages, lineage row {row_bytes} bytes (sources in their own rows), admit edit median {:.3} ms, max {:.3} ms, hook begin+freeze {:.3} ms, full source read {:.3} ms",
            median.as_secs_f64() * 1e3,
            max.as_secs_f64() * 1e3,
            freeze.as_secs_f64() * 1e3,
            read.as_secs_f64() * 1e3
        );
    }
}

#[test]
fn publication_envelope_survives_metadata_updates_and_v3_migration() {
    let dir = tempfile::tempdir().unwrap();
    let shared = Arc::new(cortexkit_store::open_sqlite(&descriptor(&dir)).unwrap());
    shared.migrate(NAMESPACE, &MIGRATIONS[..3]).unwrap();
    let scope = scope();
    let mut intent = intent(&source(0, "hello"));
    intent.envelope = vec![b'x'; 1024 * 1024];
    let expected = Publication {
        envelope_digest: digest_fields(&[&intent.envelope]),
        intent,
        answer_digests: vec!["frozen-answer".into()],
        dispatch: DispatchState::Prepared,
    };
    let mut metadata = expected.clone();
    metadata.intent.envelope.clear();
    shared
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO cc_step_publication VALUES (?1, ?2, ?3, ?4)",
                rusqlite::params![
                    scope.lineage_id(),
                    expected.intent.request_id,
                    serde_json::to_string(&metadata).unwrap(),
                    expected.intent.envelope
                ],
            )?;
            Ok(())
        })
        .unwrap();
    let ledger = StepLedger::from_shared(Arc::clone(&shared)).unwrap();
    let actor = ledger.with_actor(&scope, |actor| {
        assert_eq!(actor.publication("send-1")?, Some(expected.clone()));
        actor.record_dispatched("send-1", &expected.envelope_digest)?;
        let dispatched = actor.publication("send-1")?.unwrap();
        assert_eq!(dispatched.intent, expected.intent);
        assert_eq!(dispatched.dispatch, DispatchState::Dispatched);
        actor.record_terminal("send-1", b"done".to_vec())?;
        assert_eq!(
            actor.publication("send-1")?.unwrap().intent,
            expected.intent
        );
        actor.retire_publications_except("a-new-request")?;
        Ok(())
    });
    actor.unwrap();
    let envelopes: u64 = shared
        .with_conn(|conn| {
            conn.query_row("SELECT count(*) FROM cc_step_envelope", [], |row| {
                row.get(0)
            })
        })
        .unwrap();
    assert_eq!(envelopes, 0, "retired envelopes must not accumulate");
}

#[test]
fn unchanged_lane_state_does_not_write() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = StepLedger::open(&descriptor(&dir)).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            let changes = || {
                ledger
                    .store
                    .with_conn(|conn| Ok(conn.total_changes()))
                    .unwrap()
            };
            let before = changes();
            actor.update_lane(|_| Ok(()))?;
            assert_eq!(changes(), before);
            actor.update_lane(|lane| {
                lane.cursor = Some(0);
                Ok(())
            })?;
            assert_eq!(changes(), before + 1);
            actor.update_lane(|lane| {
                lane.cursor = Some(0);
                Ok(())
            })?;
            assert_eq!(changes(), before + 1);
            Ok(())
        })
        .unwrap();
}

#[test]
fn publication_recipe_write_volume_is_bounded_and_assets_follow_last_reference() {
    let dir = tempfile::tempdir().unwrap();
    let descriptor = descriptor(&dir);
    let ledger = StepLedger::open(&descriptor).unwrap();
    let tools = serde_json::to_string(&(0..48).map(|i| serde_json::json!({
        "name":format!("workspace_tool_{i}"),
        "description":format!("Tool {i} operates on workspace files. {}", "Arguments are validated before execution. ".repeat(20)),
        "input_schema":{"type":"object","properties":{"path":{"type":"string"},"limit":{"type":"integer"}},"required":["path"]}
    })).collect::<Vec<_>>()).unwrap();
    assert!(tools.len() > 40_000);
    let mut before = Vec::new();
    let mut after = Vec::new();
    let mut expected = None;
    // Count payload bytes on actual inserts and updates, not net database growth:
    // rewriting an existing tools asset must be visible even if its size stays equal.
    ledger
        .store
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TEMP TABLE publication_write_probe (bytes INTEGER NOT NULL);
         CREATE TEMP TRIGGER asset_insert AFTER INSERT ON main.cc_step_asset BEGIN
             INSERT INTO publication_write_probe VALUES(length(new.bytes)); END;
         CREATE TEMP TRIGGER asset_update AFTER UPDATE OF bytes ON main.cc_step_asset BEGIN
             INSERT INTO publication_write_probe VALUES(length(new.bytes)); END;
         CREATE TEMP TRIGGER recipe_insert AFTER INSERT ON main.cc_step_recipe BEGIN
             INSERT INTO publication_write_probe VALUES(length(new.recipe_json)); END;
         CREATE TEMP TRIGGER recipe_update AFTER UPDATE OF recipe_json ON main.cc_step_recipe BEGIN
             INSERT INTO publication_write_probe VALUES(length(new.recipe_json)); END;
         CREATE TEMP TRIGGER envelope_insert AFTER INSERT ON main.cc_step_envelope BEGIN
             INSERT INTO publication_write_probe VALUES(length(new.envelope)); END;",
            )
        })
        .unwrap();
    ledger.with_actor(&scope(), |actor| {
        let mut messages = Vec::new();
        let mut mids = Vec::new();
        for turn in 0..12 {
            let source = source(turn, &format!("turn {turn}: {}", "immutable session payload ".repeat(800)));
            actor.admit(source.clone())?;
            let fence = fence(&source);
            actor.begin_step(fence.clone())?;
            actor.freeze_step_with_served(&fence, answer(b"frozen operations"), Some(source.ingest.clone()))?;
            mids.push(source.mid.clone());
            // Insert a hook's tag into the source text. The unchanged suffix must
            // reference stored source bytes rather than write another copy.
            let raw = String::from_utf8(source.ingest.clone()).unwrap().replacen("turn ", "tagged turn ", 1);
            messages.push(raw);
            let mut candidate = intent(&source);
            candidate.request_id = format!("send-{turn}");
            candidate.source_mids = mids.clone();
            let guidance = if turn == 0 { "first-turn guidance ".repeat(100) } else { "stable guidance".into() };
            candidate.envelope = format!(r#"{{"model":"claude-sonnet-5","system":[{{"type":"text","text":"{guidance}"}}],"messages":[{}],"tools":{tools}}}"#, messages.join(",")).into_bytes();
            before.push(candidate.envelope.len());
            ledger.store.with_conn(|conn| conn.execute_batch("DELETE FROM publication_write_probe")).unwrap();
            let publication = actor.prepare_publication(candidate)?;
            let written: usize = ledger.store.with_conn(|conn| conn.query_row(
                "SELECT coalesce(sum(bytes),0) FROM publication_write_probe", [], |r| r.get(0))).unwrap();
            after.push(written);
            expected = Some(publication);
        }
        let latest = expected.as_ref().unwrap();
        let assets_before_retirement: usize = ledger.store.with_conn(|conn| conn.query_row("SELECT count(*) FROM cc_step_asset", [], |r| r.get(0))).unwrap();
        actor.retire_publications_except(&latest.intent.request_id)?;
        ledger.store.with_conn(|conn| {
            let orphaned: u64 = conn.query_row("SELECT count(*) FROM cc_step_asset WHERE NOT EXISTS
                (SELECT 1 FROM cc_step_asset_ref r WHERE r.digest = cc_step_asset.digest)", [], |r| r.get(0))?;
            assert_eq!(orphaned, 0, "retiring recipes must collect their orphaned assets atomically");
            let referenced: u64 = conn.query_row("SELECT count(*) FROM cc_step_asset_ref", [], |r| r.get(0))?;
            assert!(referenced > 0, "the last recipe must retain its shared tools assets");
            let remaining: usize = conn.query_row("SELECT count(*) FROM cc_step_asset", [], |r| r.get(0))?;
            assert!(remaining < assets_before_retirement, "first-turn-only guidance must be collected");
            Ok(())
        }).unwrap();
        Ok(())
    }).unwrap();
    drop(ledger);
    let ledger = StepLedger::open(&descriptor).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            let latest = expected.as_ref().unwrap();
            assert_eq!(
                actor.publication(&latest.intent.request_id)?,
                expected,
                "a crash before dispatch must retain the exact prepared envelope"
            );
            actor.retire_publications_except("none")?;
            let count: usize = ledger
                .store
                .with_conn(|conn| {
                    conn.query_row("SELECT count(*) FROM cc_step_asset", [], |r| r.get(0))
                })
                .unwrap();
            assert_eq!(count, 0, "the last recipe owns the last asset references");
            Ok(())
        })
        .unwrap();
    println!("publication bytes per turn: before={before:?}; after_recipe_plus_new_assets={after:?}; tools_bytes={}", tools.len());
    assert!(before[11] > before[1] * 3);
    assert!(
        after[1..].iter().all(|bytes| *bytes < 5000),
        "warm publication writes must not grow with source payload size: {after:?}"
    );
    assert!(
        after[11] < after[1] + 3000,
        "only small range metadata may grow with message count"
    );
}

#[test]
fn publication_recipe_digest_mismatch_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = StepLedger::open(&descriptor(&dir)).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            let source = source(0, "digest subject");
            actor.admit(source.clone())?;
            let fence = fence(&source);
            actor.begin_step(fence.clone())?;
            actor.freeze_step_with_served(
                &fence,
                answer(b"frozen"),
                Some(source.ingest.clone()),
            )?;
            let publication = actor.prepare_publication(intent(&source))?;
            ledger
                .store
                .with_conn(|conn| {
                    conn.execute(
                        "UPDATE cc_step_recipe SET recipe_json = '[{\"Literal\":[123,125]}]'",
                        [],
                    )?;
                    Ok(())
                })
                .unwrap();
            refused(
                actor.publication(&publication.intent.request_id),
                Refusal::PublicationMismatch,
            );
            refused(
                actor.prepare_publication(publication.intent),
                Refusal::PublicationMismatch,
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn completion_insert_reserves_sequence_atomically_and_refuses_duplicates() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = StepLedger::open(&descriptor(&dir)).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            assert_eq!(actor.service()?, ServiceState::default());
            ledger
                .store
                .with_conn(|conn| {
                    conn.execute_batch(
                        "CREATE TRIGGER fail_completion BEFORE INSERT ON cc_step_completion
             BEGIN SELECT RAISE(ABORT, 'insert failed'); END;",
                    )
                })
                .unwrap();
            assert!(matches!(
                actor.open_completion("failed", "boot-a", 4),
                Err(Error::Store(_))
            ));
            ledger
                .store
                .with_conn(|conn| {
                    let rows: u64 =
                        conn.query_row("SELECT count(*) FROM cc_step_service", [], |r| r.get(0))?;
                    assert_eq!(
                        rows, 0,
                        "a failed insert must roll back the counter's creation"
                    );
                    conn.execute_batch("DROP TRIGGER fail_completion")
                })
                .unwrap();
            let opened = actor.open_completion("main", "boot-a", 4)?;
            assert_eq!(
                opened,
                Completion {
                    request_id: "main".into(),
                    dispatch_seq: 1,
                    boot_id: "boot-a".into(),
                    carried_through: 4,
                    state: CompletionState::Opened,
                    failed_before_headers: false,
                    reconciled: false,
                }
            );
            assert_eq!(actor.completions()?, vec![opened.clone()]);
            refused(
                actor.open_completion("main", "boot-b", 8),
                Refusal::CompletionExists,
            );
            assert_eq!(actor.completions()?, vec![opened]);
            assert_eq!(actor.open_completion("side", "boot-a", 3)?.dispatch_seq, 2);
            assert_eq!(actor.service()?.next_dispatch_seq, 3);
            Ok(())
        })
        .unwrap();
    let mut other = scope();
    other.epoch += 1;
    ledger
        .with_actor(&other, |actor| {
            assert_eq!(actor.open_completion("main", "boot-a", 0)?.dispatch_seq, 1);
            Ok(())
        })
        .unwrap();
}

#[test]
fn completion_schema_rejects_nonterminal_dispatch_state() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = StepLedger::open(&descriptor(&dir)).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            actor.open_completion("main", "boot", 0)?;
            assert!(ledger
                .store
                .with_conn(
                    |conn| conn.execute("UPDATE cc_step_completion SET state = 'dispatched'", [],)
                )
                .is_err());
            assert_eq!(actor.completions()?[0].state, CompletionState::Opened);
            Ok(())
        })
        .unwrap();
}

#[test]
fn completion_sequence_exhaustion_does_not_insert_or_wrap() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = StepLedger::open(&descriptor(&dir)).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            ledger
                .store
                .with_conn(|conn| {
                    conn.execute(
                        "INSERT INTO cc_step_service VALUES (?1, NULL, ?2)",
                        rusqlite::params![actor.lineage_id(), i64::MAX],
                    )
                })
                .unwrap();
            refused(
                actor.open_completion("main", "boot", 0),
                Refusal::ExhaustedDispatchSequence,
            );
            assert!(actor.completions()?.is_empty());
            assert_eq!(actor.service()?.next_dispatch_seq, i64::MAX as u64);
            Ok(())
        })
        .unwrap();
}

#[test]
fn completion_opened_reads_do_not_write_header_or_lane_state() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = StepLedger::open(&descriptor(&dir)).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            let lane = actor.lane()?;
            let opened = actor.open_completion("main", "boot", 3)?;
            let changes = ledger
                .store
                .with_conn(|conn| Ok(conn.total_changes()))
                .unwrap();
            assert_eq!(actor.completions()?, vec![opened]);
            assert_eq!(actor.service()?.served_through_ordinal, None);
            assert_eq!(actor.lane()?, lane);
            assert_eq!(
                ledger
                    .store
                    .with_conn(|conn| Ok(conn.total_changes()))
                    .unwrap(),
                changes
            );
            assert!(ledger.finish_completion(
                &scope(),
                "main",
                CompletionOutcome::Unclean {
                    failed_before_headers: true
                }
            )?);
            let row = &actor.completions()?[0];
            assert_eq!(row.state, CompletionState::Unclean);
            assert!(row.failed_before_headers);
            assert_eq!(actor.service()?.served_through_ordinal, None);
            assert_eq!(actor.lane()?, lane);
            Ok(())
        })
        .unwrap();
}

#[test]
fn completion_terminal_compare_and_set_loser_moves_no_watermark() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = StepLedger::open(&descriptor(&dir)).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            actor.open_completion("unclean", "boot", 7)?;
            assert!(ledger.finish_completion(
                &scope(),
                "unclean",
                CompletionOutcome::Unclean {
                    failed_before_headers: true
                }
            )?);
            assert!(!ledger.finish_completion(&scope(), "unclean", CompletionOutcome::Clean)?);
            assert!(!ledger.finish_completion(&scope(), "missing", CompletionOutcome::Clean)?);
            assert_eq!(actor.service()?.served_through_ordinal, None);
            assert!(actor.completions()?[0].failed_before_headers);
            actor.open_completion("abandoned", "boot", 9)?;
            let reconciled = actor.reconcile_completions("new-boot", &HashSet::new())?;
            assert_eq!(reconciled.len(), 2);
            assert!(!ledger.finish_completion(&scope(), "abandoned", CompletionOutcome::Clean)?);
            // Exercise the reconciled guard independently of the state guard:
            // even an inconsistent opened-and-reconciled row must not finish.
            ledger
                .store
                .with_conn(|conn| {
                    conn.execute(
            "UPDATE cc_step_completion SET state = 'opened' WHERE request_id = 'abandoned'", [],
        )
                })
                .unwrap();
            assert!(!ledger.finish_completion(&scope(), "abandoned", CompletionOutcome::Clean)?);
            assert_eq!(actor.service()?.served_through_ordinal, None);
            Ok(())
        })
        .unwrap();
}

#[test]
fn completion_late_clean_finish_keeps_maximum_watermark() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = StepLedger::open(&descriptor(&dir)).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            actor.open_completion("earlier", "boot", 3)?;
            actor.open_completion("later", "boot", 7)?;
            assert_eq!(actor.service()?.served_through_ordinal, None);
            assert!(ledger.finish_completion(&scope(), "later", CompletionOutcome::Clean)?);
            assert_eq!(actor.service()?.served_through_ordinal, Some(7));
            assert!(ledger.finish_completion(&scope(), "earlier", CompletionOutcome::Clean)?);
            assert_eq!(actor.service()?.served_through_ordinal, Some(7));
            actor.open_completion("failed", "boot", 10)?;
            assert!(ledger.finish_completion(
                &scope(),
                "failed",
                CompletionOutcome::Unclean {
                    failed_before_headers: false
                }
            )?);
            assert_eq!(actor.service()?.served_through_ordinal, Some(7));
            assert_eq!(actor.completions()?[0].state, CompletionState::Clean);
            assert!(!actor.completions()?[2].failed_before_headers);
            Ok(())
        })
        .unwrap();
}

#[test]
fn completion_terminal_storage_failure_rolls_back_outcome_and_watermark() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = StepLedger::open(&descriptor(&dir)).unwrap();
    ledger.with_actor(&scope(), |actor| {
        actor.open_completion("main", "boot", 5)?;
        ledger.store.with_conn(|conn| conn.execute_batch(
            "CREATE TRIGGER fail_watermark BEFORE UPDATE OF served_through_ordinal ON cc_step_service
             BEGIN SELECT RAISE(ABORT, 'watermark failed'); END;",
        )).unwrap();
        assert!(matches!(ledger.finish_completion(&scope(), "main", CompletionOutcome::Clean), Err(Error::Store(_))));
        assert_eq!(actor.completions()?[0].state, CompletionState::Opened);
        assert_eq!(actor.service()?.served_through_ordinal, None);
        ledger.store.with_conn(|conn| conn.execute_batch("DROP TRIGGER fail_watermark")).unwrap();
        let reconciled = actor.reconcile_completions("boot", &HashSet::new())?;
        assert_eq!(reconciled.len(), 1, "failed terminal writes reconcile without a restart");
        assert_eq!(reconciled[0].state, CompletionState::Unclean);
        assert!(!reconciled[0].failed_before_headers, "an unknown header outcome cannot authorize freshness");
        assert!(!ledger.finish_completion(&scope(), "main", CompletionOutcome::Clean)?);
        assert_eq!(actor.service()?.served_through_ordinal, None);
        Ok(())
    }).unwrap();
}

#[test]
fn completion_reconcile_skips_live_sinks_but_not_prior_boots() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = StepLedger::open(&descriptor(&dir)).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            actor.open_completion("live", "boot", 3)?;
            actor.open_completion("old", "prior-boot", 3)?;
            actor.open_completion("failed", "boot", 3)?;
            ledger.finish_completion(
                &scope(),
                "failed",
                CompletionOutcome::Unclean {
                    failed_before_headers: true,
                },
            )?;
            let live = HashSet::from(["live".into(), "old".into(), "failed".into()]);
            let rows = actor.reconcile_completions("boot", &live)?;
            assert_eq!(
                rows.iter()
                    .map(|r| r.request_id.as_str())
                    .collect::<Vec<_>>(),
                ["old"]
            );
            assert_eq!(actor.completions()?[0].state, CompletionState::Opened);
            assert!(!actor.completions()?[2].reconciled);
            let rows = actor.reconcile_completions("boot", &HashSet::new())?;
            assert_eq!(
                rows.iter()
                    .map(|r| r.request_id.as_str())
                    .collect::<Vec<_>>(),
                ["live", "failed"]
            );
            assert!(rows[1].failed_before_headers);
            assert!(actor
                .reconcile_completions("boot", &HashSet::new())?
                .is_empty());
            Ok(())
        })
        .unwrap();
}

#[test]
fn completion_retention_keeps_boundary_and_live_rows() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = StepLedger::open(&descriptor(&dir)).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            for (id, bound) in [
                ("clean-old", 0),
                ("clean-boundary", 2),
                ("dead-old", 0),
                ("dead-boundary", 2),
                ("live-old", 0),
            ] {
                actor.open_completion(id, "boot", bound)?;
            }
            ledger.finish_completion(&scope(), "clean-old", CompletionOutcome::Clean)?;
            ledger.finish_completion(&scope(), "clean-boundary", CompletionOutcome::Clean)?;
            let live = HashSet::from(["live-old".into()]);
            actor.reconcile_completions("boot", &live)?;
            assert_eq!(
                actor.completions()?.len(),
                5,
                "no admission means no retention boundary yet"
            );
            for ordinal in 0..3 {
                actor.admit(source(ordinal, "source"))?;
            }
            assert!(actor.reconcile_completions("boot", &live)?.is_empty());
            let ids: Vec<_> = actor
                .completions()?
                .into_iter()
                .map(|r| r.request_id)
                .collect();
            assert_eq!(ids, ["clean-boundary", "dead-boundary", "live-old"]);
            assert_eq!(
                actor.service()?,
                ServiceState {
                    served_through_ordinal: Some(2),
                    next_dispatch_seq: 6
                }
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn completion_pruned_higher_sequence_side_request_survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    let descriptor = descriptor(&dir);
    let ledger = StepLedger::open(&descriptor).unwrap();
    let pruned_seq = ledger
        .with_actor(&scope(), |actor| {
            for ordinal in 0..3 {
                actor.admit(source(ordinal, "source"))?;
            }
            actor.open_completion("main", "boot-a", 2)?;
            let side = actor.open_completion("side", "boot-a", 1)?;
            ledger.finish_completion(&scope(), "side", CompletionOutcome::Clean)?;
            actor.reconcile_completions("boot-a", &HashSet::from(["main".into()]))?;
            let rows = actor.completions()?;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].request_id, "main");
            Ok(side.dispatch_seq)
        })
        .unwrap();
    drop(ledger);
    let ledger = StepLedger::open(&descriptor).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            let next = actor.open_completion("next", "boot-b", 2)?;
            assert!(
                next.dispatch_seq > pruned_seq,
                "retention must not reset the durable counter"
            );
            assert_eq!(actor.service()?.served_through_ordinal, Some(1));
            Ok(())
        })
        .unwrap();
}

#[test]
fn completion_clean_terminal_transaction_wins_reconciliation_race() {
    use std::sync::mpsc;
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let ledger = Arc::new(StepLedger::open(&descriptor(&dir)).unwrap());
    ledger
        .with_actor(&scope(), |actor| {
            actor.open_completion("main", "boot", 2)?;
            Ok(())
        })
        .unwrap();
    let (ready_tx, ready_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let writer_ledger = Arc::clone(&ledger);
    let writer = std::thread::spawn(move || {
        writer_ledger
            .store
            .with_conn_fenced(|conn| {
                let changed = store::terminal_completion(
                    &store::Tx {
                        conn,
                        lineage: scope().lineage_id(),
                    },
                    "main",
                    CompletionOutcome::Clean,
                )?;
                assert!(changed);
                ready_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(30)).unwrap();
                Ok(())
            })
            .unwrap();
    });
    ready_rx.recv_timeout(Duration::from_secs(30)).unwrap();
    let (reconciling_tx, reconciling_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let reconcile_ledger = Arc::clone(&ledger);
    let reconciler = std::thread::spawn(move || {
        reconciling_tx.send(()).unwrap();
        let rows = reconcile_ledger
            .with_actor(&scope(), |actor| {
                actor.reconcile_completions("new-boot", &HashSet::new())
            })
            .unwrap();
        done_tx.send(rows).unwrap();
    });
    reconciling_rx
        .recv_timeout(Duration::from_secs(30))
        .unwrap();
    release_tx.send(()).unwrap();
    assert!(done_rx
        .recv_timeout(Duration::from_secs(30))
        .unwrap()
        .is_empty());
    writer.join().unwrap();
    reconciler.join().unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            assert_eq!(actor.completions()?[0].state, CompletionState::Clean);
            assert!(!actor.completions()?[0].reconciled);
            assert_eq!(actor.service()?.served_through_ordinal, Some(2));
            Ok(())
        })
        .unwrap();
}

#[test]
fn reused_tail_admission_inherits_answer_and_reports_atomically() {
    use crate::mid::provider_context::{Descent, ProviderContext};
    let dir = tempfile::tempdir().unwrap();
    let descriptor = descriptor(&dir);
    let ledger = StepLedger::open(&descriptor).unwrap();
    let parent = ledger.current_scope("/project", "session").unwrap();
    let sources = [
        source(0, "keep"),
        source(1, "rewrite"),
        source(2, "tagged tail"),
        source(3, "pending tail"),
    ];
    let report = UnservedSubject {
        subject_mid: sources[2].mid.clone(),
        hook: UnservedHook::PreUser,
        subject_part: None,
    };
    let record = ledger
        .with_actor(&parent, |actor| {
            for source in &sources {
                actor.admit(source.clone())?;
            }
            actor.begin_step(fence(&sources[2]))?;
            actor.freeze_step_with_served(
                &fence(&sources[2]),
                answer(b"exact frozen answer"),
                Some(
                    "{\"role\":\"user\",\"content\":\"§7§ tagged tail\"}"
                        .as_bytes()
                        .to_vec(),
                ),
            )?;
            actor.begin_step(fence(&sources[3]))?;
            actor.update_lane(|lane| {
                lane.unserved_subjects = vec![report.clone()];
                Ok(())
            })?;
            Ok(actor
                .steps()?
                .into_iter()
                .find(|record| record.fence.source_mid == sources[2].mid)
                .unwrap())
        })
        .unwrap();
    let child = ledger
        .fork(
            &parent,
            "session",
            Some(ProviderContext {
                session: "inherited-session".into(),
                descends_from: Some(Descent {
                    lineage_id: parent.lineage_id(),
                    through_ordinal: 0,
                }),
            }),
        )
        .unwrap();
    ledger
        .with_actor(&child, |actor| {
            actor.admit(sources[0].clone())?;
            actor.admit(source(1, "changed"))?;
            ledger
                .store
                .with_conn(|conn| {
                    conn.execute_batch(
                        "CREATE TRIGGER fail_reused_report BEFORE UPDATE ON cc_step_lineage
             BEGIN SELECT RAISE(ABORT, 'admission state failure'); END;",
                    )
                })
                .unwrap();
            assert!(actor.admit(sources[2].clone()).is_err());
            assert_eq!(actor.sources()?.len(), 2, "source insert must roll back");
            assert!(actor.steps()?.is_empty(), "record copy must roll back");
            assert!(actor.lane()?.unserved_subjects.is_empty());
            assert_eq!(actor.next_ordinal()?, 2);
            ledger
                .store
                .with_conn(|conn| conn.execute_batch("DROP TRIGGER fail_reused_report"))
                .unwrap();
            actor.admit(sources[2].clone())?;
            assert_eq!(actor.steps()?, std::slice::from_ref(&record));
            assert_eq!(
                actor.lane()?.unserved_subjects,
                std::slice::from_ref(&report)
            );
            actor.admit(sources[2].clone())?;
            assert_eq!(
                actor.lane()?.unserved_subjects,
                std::slice::from_ref(&report),
                "re-admission must not duplicate reports"
            );
            actor.admit(sources[3].clone())?;
            assert_eq!(
                actor.steps()?,
                std::slice::from_ref(&record),
                "unanswered parent hook must not be copied"
            );
            Ok(())
        })
        .unwrap();
    drop(ledger);
    let ledger = StepLedger::open(&descriptor).unwrap();
    ledger
        .with_actor(&child, |actor| {
            assert_eq!(actor.steps()?, [record]);
            assert_eq!(actor.lane()?.unserved_subjects, [report]);
            Ok(())
        })
        .unwrap();
}
