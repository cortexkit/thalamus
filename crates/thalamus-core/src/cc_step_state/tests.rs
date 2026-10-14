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
                assert_eq!(actor.freeze_step(&fence, frozen.clone())?, frozen);
                Ok(())
            })
            .unwrap();
    }
    let ledger = StepLedger::open(&descriptor).unwrap();
    ledger
        .with_actor(&scope(), |actor| {
            let recomputed = answer(b"{\"tag\":\"new-allocation\",\"escape\":\"a\"}");
            assert_eq!(
                actor.freeze_step(&fence, recomputed)?,
                frozen,
                "recovery must replay the old answer, not newly allocated tags"
            );
            assert_eq!(actor.steps()?[0].answer.as_ref(), Some(&frozen));
            Ok(())
        })
        .unwrap();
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
                    fence: fence.clone(),
                    answer: None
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
            actor.freeze_step(&fence, recovered_mc_answer.clone())?;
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
            refused(actor.freeze_step(&fence, partial), Refusal::PartialOutcome);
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
            actor.freeze_step(&fence, unavailable.clone())?;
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
                actor.freeze_step(&fence(&original), answer(b"frozen hook bytes"))?;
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
            ("cc_step_state", 5),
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
    assert_eq!(new_outcome.recorded, 5);
    assert_ne!(NAMESPACE, "mid");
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
        actor.freeze_step(&fence(&original), answer(b"frozen"))?;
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
                actor.freeze_step(
                    &fence,
                    FrozenAnswer {
                        wire: b"{\"answer\":\"pass\"}".to_vec(),
                        outcome: MessageOutcome::Applied(vec![SubjectOutcome {
                            part: "user".into(),
                            operations: b"[]".to_vec(),
                            tags: Vec::new(),
                        }]),
                    },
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
            actor.freeze_step(&fence, answer(b"frozen operations"))?;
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
            actor.freeze_step(&fence, answer(b"frozen"))?;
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
