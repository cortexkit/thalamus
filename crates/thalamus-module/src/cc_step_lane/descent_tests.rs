use super::*;
use thalamus_core::mid::cc_step_state::{
    MessageOutcome, Scope, StepFence, StepRecord, UnservedHook, UnservedSubject, ViewGeneration,
};
use thalamus_core::mid::provider_context::{Descent, ProviderContext};

const FIRST: &str = r#"[{"role":"user","content":[{"type":"text","text":"literal \u00e9 and \ud83d\ude80","cache_control":{"type":"ephemeral"}}]},{"role":"assistant","content":"old reply"},{"role":"user","content":"old next"}]"#;
const EDITED: &str = r#"[{"role":"user","content":[{"type":"text","text":"literal \u00e9 and \ud83d\ude80"}]},{"role":"assistant","content":"edited reply"},{"role":"user","content":"new next"},{"role":"assistant","content":"continued"}]"#;
const FLIPPED: &str = r#"[{"role":"user","content":"literal \u00e9 and \ud83d\ude80"},{"role":"assistant","content":"edited reply"},{"role":"user","content":"new next"},{"role":"assistant","content":"continued"}]"#;

fn scope(rig: &Rig) -> Scope {
    let key = rig
        .mids
        .current_conversation_key("step-session", None)
        .unwrap();
    rig.inner.ledger.current_scope("/w/p", &key).unwrap()
}

fn context(parent: &Scope, session: String, through_ordinal: u64) -> ProviderContext {
    ProviderContext {
        session,
        descends_from: Some(Descent {
            lineage_id: parent.lineage_id(),
            through_ordinal,
        }),
    }
}

pub(super) async fn shutdown(mut rig: Rig) -> (std::path::PathBuf, Arc<FakeMc>) {
    let dir = rig.dir.clone();
    let mc = Arc::clone(&rig.mc);
    rig.proxy.abort();
    rig.provider.task.abort();
    let _ = (&mut rig.proxy).await;
    let _ = (&mut rig.provider.task).await;
    drop(rig);
    (dir, mc)
}

async fn settle(rig: &Rig) {
    let scope = scope(rig);
    let row = rig
        .inner
        .ledger
        .actor(&scope)
        .await
        .unwrap()
        .completions()
        .unwrap()
        .pop()
        .unwrap();
    super::super::turn::completion::wait_for_terminal(&row.request_id).await;
}

fn assert_forwarded(rig: &Rig, served: &str) {
    let bodies = rig.forwarded_raw();
    assert!(!bodies.is_empty());
    for body in bodies {
        let envelope: HashMap<String, Box<serde_json::value::RawValue>> =
            serde_json::from_str(&body).unwrap();
        let messages: Vec<Box<serde_json::value::RawValue>> =
            serde_json::from_str(envelope["messages"].get()).unwrap();
        let ingest = crate::cc_step_codec::IngestMessage::from_raw(&messages[0]).unwrap();
        assert_eq!(ingest.raw().get(), served, "{body}");
    }
}

fn poison_operations(rig: &Rig, record: &mut StepRecord) {
    let MessageOutcome::Applied(subjects) = &mut record.answer.as_mut().unwrap().outcome else {
        panic!("expected a tagged message")
    };
    assert!(!subjects[0].operations.is_empty());
    // Invalid operation JSON makes even an attempted replay through the applicator fail.
    subjects[0].operations = b"operations must not be read during replay".to_vec();
    replace_step_record(rig, record);
}

#[tokio::test]
async fn multi_block_tags_replay_byte_identically_after_restart() {
    let rig = rig().await;
    let message = r#"{ "role":"user", "content":[{"type":"text","text":"first"},{"type":"text","text":"quote\" \\ \u0041"}] }"#;
    let messages = format!("[{message}]");
    rig.mc.hook_ops.lock().unwrap().insert(
        "pre_user".into(),
        json!([
            {"op":"prepend","block":0,"text":"§101§ "},
            {"op":"prepend","block":1,"text":"§102§ "}
        ]),
    );
    assert!(rig.turn(&messages).await.starts_with("HTTP/1.1 200"));
    settle(&rig).await;
    let records = rig.hook_records().await;
    let served = records[0].served.as_ref().unwrap().bytes.clone();
    assert_eq!(
        served,
        message
            .replace("first", "§101§ first")
            .replace("quote", "§102§ quote")
    );
    assert_forwarded(&rig, &served);
    let hooks = rig.mc.hooks.lock().unwrap().len();
    let (dir, mc) = shutdown(rig).await;
    let rig = rig_in_dir(dir, bundle(), mc).await;
    assert!(rig.turn(&messages).await.starts_with("HTTP/1.1 200"));
    assert_forwarded(&rig, &served);
    assert_eq!(rig.hook_records().await, records);
    assert_eq!(rig.mc.hooks.lock().unwrap().len(), hooks);
}

#[tokio::test]
async fn tagged_replay_survives_retry_restart_descent_and_wrapper_flip() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let rig = rig().await;
        assert!(rig.turn(FIRST).await.starts_with("HTTP/1.1 200"));
        settle(&rig).await;
        let mid = rig.sources().await[0].mid.clone();
        let mut record = rig
            .hook_records()
            .await
            .into_iter()
            .find(|record| record.fence.source_mid == mid)
            .unwrap();
        let served = record.served.as_ref().unwrap().bytes.clone();
        assert!(served.contains('§'));
        assert_forwarded(&rig, &served);
        poison_operations(&rig, &mut record);
        let hooks = rig.mc.hooks.lock().unwrap().len();
        assert!(rig.turn(FIRST).await.starts_with("HTTP/1.1 200"));
        settle(&rig).await;
        assert_forwarded(&rig, &served);
        assert_eq!(rig.mc.hooks.lock().unwrap().len(), hooks);
        assert_eq!(rig.sources().await[0].mid, mid);
        let (dir, mc) = shutdown(rig).await;
        let rig = rig_in_dir(dir, bundle(), mc).await;
        assert!(rig.turn(FIRST).await.starts_with("HTTP/1.1 200"));
        settle(&rig).await;
        assert_forwarded(&rig, &served);
        assert_eq!(rig.sources().await[0].mid, mid);
        assert_eq!(rig.mc.hooks.lock().unwrap().len(), hooks);
        let parent = scope(&rig);
        let response = rig.turn(EDITED).await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert_ne!(scope(&rig).lineage_id(), parent.lineage_id());
        assert_eq!(rig.sources().await[0].mid, mid);
        assert_eq!(
            rig.hook_records()
                .await
                .into_iter()
                .find(|record| record.fence.source_mid == mid)
                .unwrap(),
            record
        );
        assert_forwarded(&rig, &served);
        assert!(rig.mc.hooks.lock().unwrap()[hooks..]
            .iter()
            .all(|hook| hook["subject_mid"] != mid));
        let child_hooks = rig.mc.hooks.lock().unwrap().len();
        assert_eq!(
            child_hooks,
            hooks + 3,
            "the changed assistant, new user, and continued assistant are hooked"
        );
        assert!(rig.turn(FLIPPED).await.starts_with("HTTP/1.1 200"));
        assert_forwarded(&rig, &served);
        assert_eq!(rig.sources().await[0].mid, mid);
        assert_eq!(
            rig.hook_records()
                .await
                .into_iter()
                .find(|record| record.fence.source_mid == mid)
                .unwrap(),
            record
        );
        assert_eq!(rig.mc.hooks.lock().unwrap().len(), child_hooks);
        let status = rig.mc.statuses.lock().unwrap().last().unwrap().clone();
        assert_eq!(
            status["descends_from"],
            json!({"lineage_id": parent.lineage_id(), "through_ordinal": 0})
        );
    })
    .await
    .expect("durable replay turns completed");
}

#[tokio::test]
async fn fork_commit_before_admission_survives_restart_with_provider_context() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let rig = rig().await;
        assert!(rig.turn(FIRST).await.starts_with("HTTP/1.1 200"));
        settle(&rig).await;
        let mid = rig.sources().await[0].mid.clone();
        let mut record = rig
            .hook_records()
            .await
            .into_iter()
            .find(|record| record.fence.source_mid == mid)
            .unwrap();
        poison_operations(&rig, &mut record);
        let served = record.served.as_ref().unwrap().bytes.clone();
        let parent = scope(&rig);
        let session = rig
            .inner
            .provider_contexts
            .load(&parent.lineage_id())
            .unwrap()
            .unwrap()
            .session;
        let expected_context = context(&parent, session, 0);
        let child = rig
            .inner
            .ledger
            .fork(
                &parent,
                &parent.conversation_key,
                Some(expected_context.clone()),
            )
            .unwrap();
        let actor = rig.inner.ledger.actor(&child).await.unwrap();
        assert!(
            actor.sources().unwrap().is_empty(),
            "crash boundary precedes child admission"
        );
        assert_eq!(actor.steps().unwrap(), [record.clone()]);
        assert!(actor.completions().unwrap().is_empty());
        assert_eq!(actor.service().unwrap().served_through_ordinal, Some(0));
        drop(actor);
        let hooks = rig.mc.hooks.lock().unwrap().len();
        let (dir, mc) = shutdown(rig).await;
        let rig = rig_in_dir(dir, bundle(), mc).await;
        assert_eq!(
            rig.inner
                .provider_contexts
                .load(&child.lineage_id())
                .unwrap(),
            Some(expected_context.clone())
        );
        let response = rig
            .turn(r#"[{"role":"user","content":"literal \u00e9 and \ud83d\ude80"}]"#)
            .await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert_forwarded(&rig, &served);
        assert_eq!(rig.sources().await[0].mid, record.fence.source_mid);
        assert_eq!(rig.hook_records().await, [record]);
        assert_eq!(rig.mc.hooks.lock().unwrap().len(), hooks);
        assert_eq!(scope(&rig), child);
        let status = rig.mc.statuses.lock().unwrap().last().unwrap().clone();
        assert_eq!(status["session"], expected_context.session);
        assert_eq!(
            status["descends_from"],
            json!({"lineage_id": parent.lineage_id(), "through_ordinal": 0})
        );
    })
    .await
    .expect("fork crash recovery completed");
}

fn record_json(rig: &Rig, scope: &Scope) -> BTreeMap<String, String> {
    rig.mids.shared_store().with_conn(|conn| {
        conn.prepare("SELECT source_mid, record_json FROM cc_step_record WHERE lineage_id = ?1 ORDER BY source_mid")?
            .query_map([scope.lineage_id()], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
    }).unwrap()
}

#[tokio::test]
async fn fork_copies_only_answered_retained_state_and_bounded_watermark() {
    tokio::time::timeout(Duration::from_secs(30), async {
        for watermark in [None, Some(1), Some(4)] {
            let rig = rig().await;
            let messages = r#"[{"role":"user","content":"keep"},{"role":"assistant","content":"pending"},{"role":"user","content":"unavailable"},{"role":"assistant","content":"legacy"},{"role":"user","content":"discard"}]"#;
            assert!(rig.turn(messages).await.starts_with("HTTP/1.1 200"));
            settle(&rig).await;
            let sources = rig.sources().await;
            let parent = scope(&rig);
            let mut records = rig.hook_records().await;
            let tagged = records.iter_mut().find(|record| record.fence.source_mid == sources[0].mid).unwrap();
            tagged.reported = true;
            replace_step_record(&rig, tagged);
            let unavailable = records.iter_mut().find(|record| record.fence.source_mid == sources[2].mid).unwrap();
            unavailable.served = None;
            unavailable.answer.as_mut().unwrap().outcome = MessageOutcome::Unavailable { reason: "no text carrier".into() };
            replace_step_record(&rig, unavailable);
            // The initial turn records both assistant messages. Remove those answers
            // to model an unanswered hook (not inherited) and an old-format answered
            // hook (inherited) in their place.
            rig.mids.shared_store().with_conn(|conn| {
                for index in [1, 3] {
                    conn.execute("DELETE FROM cc_step_record WHERE lineage_id = ?1 AND source_mid = ?2", (parent.lineage_id(), &sources[index].mid))?;
                }
                Ok(())
            }).unwrap();
            let actor = rig.inner.ledger.actor(&parent).await.unwrap();
            let pending = StepFence {
                request_id: "pending-answer".into(),
                source_mid: sources[1].mid.clone(),
                input_digest: sha256(&sources[1].ingest),
                declaration_generation: "generation".into(),
                view: ViewGeneration { compaction_id: "initial".into(), version: 1 },
                parts: vec!["text".into()],
            };
            actor.begin_step(pending.clone()).unwrap();
            let mut legacy_fence = pending;
            legacy_fence.request_id = "legacy-answer".into();
            legacy_fence.source_mid = sources[3].mid.clone();
            legacy_fence.input_digest = sha256(&sources[3].ingest);
            actor.begin_step(legacy_fence.clone()).unwrap();
            actor.freeze_step_with_served(&legacy_fence, thalamus_core::mid::cc_step_state::FrozenAnswer {
                wire: b"legacy wire".to_vec(), outcome: MessageOutcome::Applied(vec![thalamus_core::mid::cc_step_state::SubjectOutcome { part: "text".into(), operations: b"[]".to_vec(), tags: Vec::new() }]),
            }, None).unwrap();
            let pending_subjects: Vec<_> = [0, 2, 4].map(|index| UnservedSubject {
                subject_mid: sources[index].mid.clone(), hook: UnservedHook::PreUser, subject_part: None,
            }).into();
            actor.update_lane(|lane| {
                lane.unserved_subjects = pending_subjects.clone();
                Ok(())
            }).unwrap();
            assert!(!actor.completions().unwrap().is_empty());
            drop(actor);
            rig.mids.shared_store().with_conn(|conn| {
                conn.execute("UPDATE cc_step_service SET served_through_ordinal = ?2 WHERE lineage_id = ?1", (parent.lineage_id(), watermark))?;
                // Preserve an old record's missing format and any unknown future fields verbatim.
                conn.execute("UPDATE cc_step_record SET record_json = json_set(json_remove(record_json, '$.format'), '$.future_field', 'opaque') WHERE lineage_id = ?1 AND source_mid = ?2", (parent.lineage_id(), &sources[3].mid))?;
                Ok(())
            }).unwrap();
            let before = record_json(&rig, &parent);
            let proposed = context(&parent, "parent-provider-session".into(), 3);
            let child = rig.inner.ledger.fork(&parent, &parent.conversation_key, Some(proposed.clone())).unwrap();
            let actor = rig.inner.ledger.actor(&child).await.unwrap();
            assert!(actor.sources().unwrap().is_empty());
            assert_eq!(actor.next_ordinal().unwrap(), 0);
            assert!(actor.completions().unwrap().is_empty(), "completion evidence is never inherited");
            let service = actor.service().unwrap();
            assert_eq!(service.served_through_ordinal, watermark.map(|ordinal| ordinal.min(3)));
            assert_eq!(service.next_dispatch_seq, 1);
            assert_eq!(actor.lane().unwrap().unserved_subjects, pending_subjects[..2]);
            let expected: BTreeMap<_, _> = [0, 2, 3].into_iter().map(|index| {
                let mid = &sources[index].mid;
                (mid.clone(), before[mid].clone())
            }).collect();
            assert_eq!(record_json(&rig, &child), expected, "copy only answered records through the inclusive boundary, unchanged");
            assert_eq!(record_json(&rig, &parent), before, "parent records are immutable");
            assert_eq!(rig.inner.provider_contexts.load(&child.lineage_id()).unwrap(), Some(proposed));
        }
    }).await.expect("retained-state fork checks completed");
}

#[tokio::test]
async fn fork_provider_context_first_assignment_wins() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let rig = rig().await;
        assert!(rig.turn(FIRST).await.starts_with("HTTP/1.1 200"));
        settle(&rig).await;
        let parent = scope(&rig);
        let child = Scope {
            epoch: parent.epoch + 1,
            ..parent.clone()
        };
        let original = context(&parent, "first-provider-session".into(), 0);
        rig.inner
            .provider_contexts
            .get_or_insert(&child.lineage_id(), original.clone())
            .unwrap();
        let proposed = context(&parent, "later-provider-session".into(), 0);
        assert_eq!(
            rig.inner
                .ledger
                .fork(&parent, &parent.conversation_key, Some(proposed))
                .unwrap(),
            child
        );
        assert_eq!(
            rig.inner
                .provider_contexts
                .load(&child.lineage_id())
                .unwrap(),
            Some(original.clone())
        );
        assert_eq!(
            rig.inner
                .provider_contexts
                .get_or_insert(
                    &child.lineage_id(),
                    ProviderContext::fresh(&child.lineage_id())
                )
                .unwrap(),
            original
        );
    })
    .await
    .expect("first-assignment fork check completed");
}

#[tokio::test]
async fn fork_storage_failure_rolls_back_head_records_and_context() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let rig = rig().await;
        assert!(rig.turn(FIRST).await.starts_with("HTTP/1.1 200"));
        settle(&rig).await;
        let parent = scope(&rig);
        let child = Scope { epoch: parent.epoch + 1, ..parent.clone() };
        let original = record_json(&rig, &parent);
        rig.mids.shared_store().with_conn(|conn| conn.execute_batch(
            "CREATE TRIGGER fail_child_context BEFORE INSERT ON cc_step_provider_context BEGIN SELECT RAISE(ABORT, 'child context unavailable'); END;"
        )).unwrap();
        let result = rig.inner.ledger.fork(&parent, &parent.conversation_key, Some(context(&parent, "parent-session".into(), 0)));
        assert!(result.is_err(), "inherited replay must fail closed if context cannot commit");
        assert_eq!(scope(&rig), parent);
        assert!(record_json(&rig, &child).is_empty());
        assert_eq!(record_json(&rig, &parent), original);
        assert!(rig.inner.provider_contexts.load(&child.lineage_id()).unwrap().is_none());
        rig.mids.shared_store().with_conn(|conn| {
            for table in ["cc_step_lineage", "cc_step_service"] {
                let count: u64 = conn.query_row(&format!("SELECT count(*) FROM {table} WHERE lineage_id = ?1"), [child.lineage_id()], |row| row.get(0))?;
                assert_eq!(count, 0, "{table} must roll back");
            }
            Ok(())
        }).unwrap();
        assert_eq!(rig.forwarded_raw().len(), 1, "a failed fork sends nothing new");
    }).await.expect("fork rollback check completed");
}

#[tokio::test]
async fn fork_reused_tail_keeps_tagged_bytes_without_hooks_after_restart() {
    tokio::time::timeout(Duration::from_secs(30), async {
        for restart_before_admission in [false, true] {
            let rig = rig().await;
            let first = r#"[{"role":"user","content":"keep"},{"role":"assistant","content":"old"},{"role":"user","content":[{"type":"text","text":"tail \u0041"}]},{"role":"assistant","content":"pending"},{"role":"user","content":"second tail"}]"#;
            let changed = first.replace("\"old\"", "\"changed\"");
            let changed = format!("{},{{\"role\":\"user\",\"content\":\"new message\"}}]", changed.strip_suffix(']').unwrap());
            let flipped = changed.replace(r#"[{"type":"text","text":"tail \u0041"}]"#, r#""tail \u0041""#);
            assert!(rig.turn(first).await.starts_with("HTTP/1.1 200"));
            settle(&rig).await;
            let parent = scope(&rig);
            let sources = rig.sources().await;
            let mut records = rig.hook_records().await;
            for index in [2, 4] {
                let record = records.iter_mut().find(|record| record.fence.source_mid == sources[index].mid).unwrap();
                assert!(record.served.as_ref().unwrap().bytes.contains('§'));
                poison_operations(&rig, record);
            }
            // Model a provider call that never completed in the original conversation.
            // The fork must ask again rather than replaying an unfinished answer.
            let pending = records.iter_mut().find(|record| record.fence.source_mid == sources[3].mid).unwrap();
            pending.answer = None;
            pending.served = None;
            replace_step_record(&rig, pending);
            let hooks = rig.mc.hooks.lock().unwrap().len();
            let rig = if restart_before_admission {
                // Reject the first child message insert after the fork and its
                // provider-parent link commit. Reopening the store must still let
                // admission find the original conversation's completed answers.
                rig.mids.shared_store().with_conn(|conn| conn.execute_batch(&format!(
                    "CREATE TRIGGER fail_child_admission BEFORE INSERT ON cc_step_source
                     WHEN NEW.lineage_id != '{}' BEGIN SELECT RAISE(ABORT, 'interrupted admission'); END;",
                    parent.lineage_id()
                ))).unwrap();
                let response = rig.turn(&changed).await;
                assert!(response.starts_with("HTTP/1.1 503"), "{response}");
                assert!(rig.sources().await.is_empty());
                rig.mids.shared_store().with_conn(|conn| conn.execute_batch("DROP TRIGGER fail_child_admission")).unwrap();
                let (dir, mc) = shutdown(rig).await;
                rig_in_dir(dir, bundle(), mc).await
            } else { rig };
            let response = rig.turn(if restart_before_admission { &changed } else { &flipped }).await;
            assert!(response.starts_with("HTTP/1.1 200"), "{response}");
            settle(&rig).await;
            assert_ne!(scope(&rig), parent);
            assert_eq!(rig.inner.provider_contexts.load(&scope(&rig).lineage_id()).unwrap().unwrap().descends_from,
                Some(Descent { lineage_id: parent.lineage_id(), through_ordinal: 0 }),
                "restart_before_admission={restart_before_admission}");
            let child_sources = rig.sources().await;
            let child_records = rig.hook_records().await;
            for index in [2, 4] {
                assert_eq!(child_sources[index].mid, sources[index].mid);
                let parent_record = records.iter().find(|record| record.fence.source_mid == sources[index].mid).unwrap();
                let child_record = child_records.iter().find(|record| record.fence.source_mid == sources[index].mid).unwrap();
                assert_eq!(child_record, parent_record);
                for body in rig.forwarded_raw() {
                    let forwarded = crate::cc_step_codec::ingest_request(body.as_bytes()).unwrap();
                    assert_eq!(forwarded[index].raw().get(), parent_record.served.as_ref().unwrap().bytes);
                }
            }
            let child_hooks = rig.mc.hooks.lock().unwrap()[hooks..].to_vec();
            assert_eq!(child_hooks.len(), 3, "only changed, unanswered and new messages are hooked");
            for index in [1, 3, 5] {
                assert_eq!(child_hooks.iter().filter(|hook| hook["subject_mid"] == child_sources[index].mid).count(), 1);
            }
            let calls = rig.mc.hooks.lock().unwrap().len();
            let (dir, mc) = shutdown(rig).await;
            let rig = rig_in_dir(dir, bundle(), mc).await;
            assert!(rig.turn(&flipped).await.starts_with("HTTP/1.1 200"));
            assert_eq!(rig.mc.hooks.lock().unwrap().len(), calls);
            assert_eq!(rig.hook_records().await, child_records);
            let forwarded = crate::cc_step_codec::ingest_request(rig.forwarded_raw()[0].as_bytes()).unwrap();
            for index in [2, 4] {
                let record = records.iter().find(|record| record.fence.source_mid == sources[index].mid).unwrap();
                assert_eq!(forwarded[index].raw().get(), record.served.as_ref().unwrap().bytes);
            }
        }
    }).await.expect("reused tail fork and restart completed");
}

const A1: &str = r#"{"role":"user","content":"a1"}"#;
const A2: &str = r#"{"role":"assistant","content":"a2"}"#;
const A3: &str = r#"{"role":"user","content":"a3"}"#;
const A4: &str = r#"{"role":"assistant","content":"a4"}"#;
const A5: &str = r#"{"role":"user","content":"a5"}"#;
const B3: &str = r#"{"role":"user","content":"b3"}"#;
const B4: &str = r#"{"role":"assistant","content":"b4"}"#;
const SIDE: &str = r#"{"role":"user","content":"side question"}"#;

fn history(messages: &[&str]) -> String {
    format!("[{}]", messages.join(","))
}

/// One role call as Magic Context received it, next to the head lineage the ledger
/// recorded for the conversation key at the instant the call was made.
#[derive(Debug, Clone)]
struct SentCall {
    method: String,
    lineage_id: Value,
    head: Option<String>,
}

fn head_lineage(
    ledger: &thalamus_core::mid::cc_step_state::StepLedger,
    mids: &MidStore,
) -> Option<String> {
    let key = mids.current_conversation_key("step-session", None).ok()?;
    let head = ledger.head(&key).unwrap()?;
    Some(
        Scope {
            project: head.project,
            conversation_key: key,
            epoch: head.fork,
        }
        .lineage_id(),
    )
}

fn record_sent_heads(rig: &Rig) -> Arc<Mutex<Vec<SentCall>>> {
    let sent = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&sent);
    let ledger = Arc::clone(&rig.inner.ledger);
    let mids = Arc::clone(&rig.mids);
    *rig.mc.call_probe.lock().unwrap() = Some(Box::new(move |op: &Value| {
        log.lock().unwrap().push(SentCall {
            method: op["method"].as_str().unwrap_or_default().to_string(),
            lineage_id: op["params"]["lineage_id"].clone(),
            head: head_lineage(&ledger, &mids),
        });
    }));
    sent
}

/// What one request did: the head before and after it, and the role calls it made.
struct Turn {
    /// Index of this request's first call in the sent-call log.
    start: usize,
    before: Option<String>,
    after: String,
    calls: Vec<SentCall>,
}

impl Turn {
    fn steps(&self) -> Vec<&SentCall> {
        self.calls
            .iter()
            .filter(|call| call.method == "compaction.step")
            .collect()
    }
}

/// Send one request and check, before anything else about it, that each of its steps
/// and hooks named the head lineage the ledger held at the instant the call was sent.
async fn drive(rig: &Rig, sent: &Mutex<Vec<SentCall>>, messages: &str) -> Turn {
    let before = head_lineage(&rig.inner.ledger, &rig.mids);
    let start = sent.lock().unwrap().len();
    // `turn` already waits for the head lineage's newest live completion.
    let response = rig.turn(messages).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let calls = sent.lock().unwrap()[start..].to_vec();
    for call in calls
        .iter()
        .filter(|call| matches!(call.method.as_str(), "compaction.step" | "transform.hook"))
    {
        let head = call
            .head
            .as_ref()
            .expect("a conversation head exists when MC is called");
        assert_eq!(
            call.lineage_id,
            json!(head),
            "a call names the head lineage as it was sent: {call:?}"
        );
    }
    Turn {
        start,
        before,
        after: head_lineage(&rig.inner.ledger, &rig.mids).unwrap(),
        calls,
    }
}

fn descends_from(rig: &Rig, lineage: &str) -> Option<String> {
    rig.inner
        .provider_contexts
        .load(lineage)
        .unwrap()
        .unwrap()
        .descends_from
        .map(|descent| descent.lineage_id)
}

/// Magic Context refuses to step a parent lineage once one of its forks has stepped
/// in the same conversation. Every step and hook must therefore name the head lineage
/// as it stands when the call is sent; a later divergence forks again from that head
/// and never returns to an older lineage, even when the history matches it again.
async fn assert_steps_follow_the_head(with_side_requests: bool) {
    tokio::time::timeout(Duration::from_secs(60), async {
        let rig = rig().await;
        let sent = record_sent_heads(&rig);
        let mut requests = vec![(false, history(&[A1, A2, A3]))];
        if with_side_requests {
            requests.push((true, history(&[A1, A2, SIDE])));
        }
        requests.push((false, history(&[A1, A2, B3, B4])));
        requests.push((false, history(&[A1, A2, A3, A4])));
        if with_side_requests {
            requests.push((true, history(&[A1, A2, A3, SIDE])));
        }
        requests.push((false, history(&[A1, A2, A3, A4, A5])));
        let mut admitted = Vec::new();
        for (side, messages) in &requests {
            let turn = drive(&rig, &sent, messages).await;
            if *side {
                assert_eq!(
                    turn.before.as_ref(),
                    Some(&turn.after),
                    "a side request does not move the head"
                );
                assert!(
                    turn.calls.iter().all(|call| !matches!(
                        call.method.as_str(),
                        "compaction.step" | "transform.hook"
                    )),
                    "a side request neither steps nor hooks: {:?}",
                    turn.calls
                );
            } else {
                let steps = turn.steps();
                assert_eq!(
                    steps.len(),
                    1,
                    "one step per admitted request: {:?}",
                    turn.calls
                );
                assert_eq!(steps[0].lineage_id, json!(turn.after), "{messages}");
                admitted.push(turn);
            }
        }
        let [original, branch, continued, next] = &admitted[..] else {
            panic!("four admitted requests")
        };
        let (lineage_a, lineage_f, lineage_g) = (&original.after, &branch.after, &continued.after);
        assert_ne!(lineage_f, lineage_a, "a diverged branch forks");
        assert_ne!(
            lineage_g, lineage_f,
            "returning to the original history forks again"
        );
        assert_ne!(
            lineage_g, lineage_a,
            "the original lineage is never resumed"
        );
        assert_eq!(&next.after, lineage_g, "an append continues the head");
        assert_eq!(descends_from(&rig, lineage_f).as_ref(), Some(lineage_a));
        assert_eq!(
            descends_from(&rig, lineage_g).as_ref(),
            Some(lineage_f),
            "the new fork descends from the head it forked from, not the original lineage"
        );

        let sent = sent.lock().unwrap();
        assert!(
            sent.iter().any(|call| call.method == "transform.hook"),
            "the head check covered hooks as well as steps"
        );
        let after_fork = &sent[branch.start..];
        assert!(!after_fork.is_empty());
        assert!(
            after_fork
                .iter()
                .all(|call| call.lineage_id != json!(lineage_a)),
            "no call after the first fork names the original lineage: {after_fork:?}"
        );
    })
    .await
    .expect("branch and return turns completed");
}

#[tokio::test]
async fn steps_and_hooks_name_the_head_lineage_through_a_branch_and_return() {
    assert_steps_follow_the_head(false).await;
}

#[tokio::test]
async fn side_requests_between_forked_turns_neither_step_nor_move_the_head() {
    assert_steps_follow_the_head(true).await;
}
