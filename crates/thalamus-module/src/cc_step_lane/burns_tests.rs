use super::super::turn::completion;
use super::*;
use thalamus_core::mid::cc_step_state::{
    CompletionState, FrozenAnswer, HeldActor, MessageOutcome, SourceMessage, StepFence,
    SubjectOutcome,
};

const TOOL_TURN: &str = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":[{"type":"text","text":"reading"},{"type":"tool_use","id":"t1","name":"Read","input":{}},{"type":"tool_use","id":"t2","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"one"},{"type":"tool_result","tool_use_id":"t2","content":"two"}]}]"#;

async fn hold_lane(rig: &Rig) -> HeldActor {
    let key = rig
        .mids
        .current_conversation_key("step-session", None)
        .unwrap();
    let scope = rig.inner.ledger.current_scope("/w/p", &key).unwrap();
    rig.inner.ledger.hold(scope).await.unwrap()
}

async fn settled(rig: &Rig) {
    let rows = hold_lane(rig).await.actor().completions().unwrap();
    for row in rows {
        if row.boot_id == completion::boot_id() {
            completion::wait_for_terminal(&row.request_id).await;
        }
    }
}

fn execute(rig: &Rig, sql: &str) {
    rig.mids
        .shared_store()
        .with_conn(|conn| conn.execute_batch(sql))
        .unwrap();
}

async fn restart(mut rig: Rig) -> Rig {
    let dir = rig.dir.clone();
    let mc = Arc::clone(&rig.mc);
    rig.proxy.abort();
    rig.provider.task.abort();
    let _ = (&mut rig.proxy).await;
    let _ = (&mut rig.provider.task).await;
    drop(rig);
    rig_in_dir(dir, bundle(), mc).await
}

fn expected(mid: &str, hook: &str, parts: &[&str]) -> Value {
    if parts.is_empty() {
        json!([{"subject_mid":mid,"hook":hook}])
    } else {
        Value::Array(
            parts
                .iter()
                .map(|part| json!({"subject_mid":mid,"hook":hook,"subject_part":part}))
                .collect(),
        )
    }
}

fn forwarded_messages(rig: &Rig) -> Vec<String> {
    crate::cc_step_codec::ingest_request(rig.forwarded_raw().last().unwrap().as_bytes())
        .unwrap()
        .iter()
        .map(|message| message.raw().get().to_string())
        .collect()
}

async fn pending(rig: &Rig) -> Value {
    serde_json::to_value(
        super::super::turn::wire_unserved(
            &hold_lane(rig)
                .await
                .actor()
                .lane()
                .unwrap()
                .unserved_subjects,
        )
        .unwrap_or_default(),
    )
    .unwrap()
}

fn assert_no_reports(rig: &Rig) {
    for call in rig
        .mc
        .hooks
        .lock()
        .unwrap()
        .iter()
        .chain(rig.mc.statuses.lock().unwrap().iter())
    {
        assert!(
            call.get("unserved_subjects").is_none(),
            "replayable output must not burn: {call}"
        );
    }
}

async fn hook_failure_burns(failure: HookFailure, tool: bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        let rig = rig().await;
        rig.mc.post_tool_hooks.store(true, Ordering::SeqCst);
        let (messages, part, index) = if tool {
            (TOOL_TURN, "t2", 2)
        } else {
            (HELLO, "pre_user", 0)
        };
        rig.mc
            .hook_failures
            .lock()
            .unwrap()
            .insert(part.into(), failure);
        assert!(rig.turn(messages).await.starts_with("HTTP/1.1 200"));
        settled(&rig).await;
        let records = rig.hook_records().await;
        let sources = rig.sources().await;
        let record = records
            .iter()
            .find(|record| record.fence.source_mid == sources[index].mid)
            .unwrap();
        assert!(matches!(
            record.answer.as_ref().unwrap().outcome,
            MessageOutcome::Unavailable { .. }
        ));
        assert!(record.served.is_none());
        assert!(record.reported);
        let expected = expected(
            &sources[index].mid,
            if tool { "post_tool" } else { "pre_user" },
            if tool { &["t1", "t2"] } else { &[] },
        );
        assert_eq!(
            rig.mc.statuses.lock().unwrap().last().unwrap()["unserved_subjects"],
            expected
        );
        assert_eq!(
            forwarded_messages(&rig)[index].as_bytes(),
            sources[index].ingest
        );
        assert_eq!(
            pending(&rig).await,
            json!([]),
            "the later status answer acknowledges the freeze's burn"
        );
        let hooks = rig.mc.hooks.lock().unwrap().len();
        let rig = restart(rig).await;
        assert!(rig.turn(messages).await.starts_with("HTTP/1.1 200"));
        settled(&rig).await;
        assert_eq!(
            rig.mc.hooks.lock().unwrap().len(),
            hooks,
            "unavailable is frozen, never re-hooked"
        );
        assert!(rig
            .mc
            .statuses
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .get("unserved_subjects")
            .is_none());
        assert_eq!(
            forwarded_messages(&rig)[index].as_bytes(),
            sources[index].ingest
        );
        assert_eq!(
            pending(&rig).await,
            json!([]),
            "cleared burns must not return after restart"
        );
    })
    .await
    .expect("hook failure and recovery finished");
}

#[tokio::test]
async fn burns_hook_timeout_pass_freezes_untagged_once() {
    hook_failure_burns(HookFailure::Timeout, false).await;
}

#[tokio::test]
async fn burns_partial_answer_pass_freezes_all_tool_subjects_untagged() {
    hook_failure_burns(HookFailure::Partial, true).await;
}

#[tokio::test]
async fn burns_lost_hook_reply_pass_freezes_untagged_once() {
    hook_failure_burns(HookFailure::LostReply, false).await;
}

#[tokio::test]
async fn burns_failed_report_persists_until_answer_and_clear_survives_restart() {
    let rig = rig().await;
    rig.mc
        .hook_failures
        .lock()
        .unwrap()
        .insert("pre_user".into(), HookFailure::LostReply);
    rig.mc.push(StepScript::ModuleError("store_unavailable"));
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    let subject = expected(&rig.sources().await[0].mid, "pre_user", &[]);
    assert_eq!(pending(&rig).await, subject);
    let rig = restart(rig).await;
    rig.mc.push(StepScript::ModuleError("store_unavailable"));
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    assert_eq!(
        pending(&rig).await,
        subject,
        "a failed call cannot acknowledge its report"
    );
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    assert_eq!(
        rig.mc.statuses.lock().unwrap().last().unwrap()["unserved_subjects"],
        subject
    );
    assert_eq!(pending(&rig).await, json!([]));
    let rig = restart(rig).await;
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    assert!(rig
        .mc
        .statuses
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .get("unserved_subjects")
        .is_none());
    assert_eq!(
        forwarded_messages(&rig),
        vec![r#"{"role":"user","content":"hello"}"#]
    );
}

async fn served_subjects(rig: &Rig) -> Value {
    let sources = rig.sources().await;
    json!([
        {"subject_mid":sources[1].mid,"hook":"post_assistant"},
        {"subject_mid":sources[2].mid,"hook":"post_tool","subject_part":"t1"},
        {"subject_mid":sources[2].mid,"hook":"post_tool","subject_part":"t2"}
    ])
}

async fn failed_provider_replay(status: u16) {
    let rig = rig().await;
    rig.mc.post_tool_hooks.store(true, Ordering::SeqCst);
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    rig.provider.statuses.lock().unwrap().push_back(status);
    let response = rig.turn(TOOL_TURN).await;
    assert!(
        response.starts_with(if status == 0 {
            "HTTP/1.1 200"
        } else {
            "HTTP/1.1 403"
        }),
        "{response}"
    );
    settled(&rig).await;
    assert_eq!(
        hold_lane(&rig)
            .await
            .actor()
            .service()
            .unwrap()
            .served_through_ordinal,
        Some(0)
    );
    let original = forwarded_messages(&rig);
    let records = rig.hook_records().await;
    for source in &rig.sources().await[1..] {
        let record = records
            .iter()
            .find(|record| record.fence.source_mid == source.mid)
            .unwrap();
        assert!(!record.reported);
        assert!(record.served.is_some());
        assert_eq!(
            original[source.ordinal as usize],
            record.served.as_ref().unwrap().bytes
        );
    }
    // An incomplete provider response does not discard the saved message bytes or
    // the admission tags they contain.
    rig.provider.statuses.lock().unwrap().push_back(0);
    assert!(rig.turn(TOOL_TURN).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    assert_no_reports(&rig);
    assert_eq!(pending(&rig).await, json!([]));
    assert_eq!(forwarded_messages(&rig), original);
    assert_eq!(rig.hook_records().await, records);
    assert_eq!(
        hold_lane(&rig)
            .await
            .actor()
            .service()
            .unwrap()
            .served_through_ordinal,
        Some(0)
    );
    let rig = restart(rig).await;
    assert!(rig.turn(TOOL_TURN).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    assert_no_reports(&rig);
    assert_eq!(pending(&rig).await, json!([]));
    assert_eq!(forwarded_messages(&rig), original);
    assert_eq!(rig.hook_records().await, records);
    assert_eq!(
        hold_lane(&rig)
            .await
            .actor()
            .service()
            .unwrap()
            .served_through_ordinal,
        Some(2)
    );
}

#[tokio::test]
async fn replay_provider_refusal_preserves_tags_without_burning() {
    failed_provider_replay(403).await;
}

#[tokio::test]
async fn replay_unclean_tool_step_preserves_tags_without_burning() {
    failed_provider_replay(0).await;
}

/// Build exactly the durable state left after freezing but before sending. The
/// opened row belongs to an earlier process; no terminal writer can finish it.
async fn frozen_before_send() -> Rig {
    let rig = rig().await;
    rig.mc.post_tool_hooks.store(true, Ordering::SeqCst);
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    let held = hold_lane(&rig).await;
    let actor = held.actor();
    let messages = crate::cc_step_codec::ingest_request(&body(TOOL_TURN)).unwrap();
    let view = actor.lane().unwrap().applied.unwrap().generation();
    let mut new = Vec::new();
    for (index, message) in messages.iter().enumerate().skip(1) {
        let source = SourceMessage::native(
            index as u64,
            message.raw().get().as_bytes().to_vec(),
            Vec::new(),
        );
        actor.admit(source.clone()).unwrap();
        new.push(source);
    }
    actor
        .open_completion("crashed-before-send", "prior-boot", 2)
        .unwrap();
    for source in new {
        let parts = if source.ordinal == 1 {
            vec!["assistant"]
        } else {
            vec!["t1", "t2"]
        };
        let fence = StepFence {
            request_id: format!("{}-hook-{}", actor.lineage_id(), source.ordinal),
            source_mid: source.mid.clone(),
            input_digest: sha256(&source.ingest),
            declaration_generation: bundle()["provider_generation"].as_str().unwrap().into(),
            view: view.clone(),
            parts: parts.iter().map(|part| (*part).into()).collect(),
        };
        actor.begin_step(fence.clone()).unwrap();
        let mut served = serde_json::value::RawValue::from_string(
            String::from_utf8(source.ingest.clone()).unwrap(),
        )
        .unwrap();
        let outcomes = parts
            .iter()
            .enumerate()
            .map(|(index, part)| {
                let number = source.ordinal * 10 + index as u64;
                served =
                    crate::cc_step_codec::splice_admission_tag(&served, index, number).unwrap();
                SubjectOutcome {
                    part: (*part).into(),
                    operations: serde_json::to_vec(
                        &json!([{"op":"prepend","block":0,"text":format!("§{number}§ ")}]),
                    )
                    .unwrap(),
                    tags: vec![],
                }
            })
            .collect();
        actor
            .freeze_step_with_served(
                &fence,
                FrozenAnswer {
                    wire: b"[]".to_vec(),
                    outcome: MessageOutcome::Applied(outcomes),
                },
                Some(served.get().as_bytes().to_vec()),
            )
            .unwrap();
    }
    drop(held);
    rig
}

#[tokio::test]
async fn replay_crash_after_freeze_before_send_preserves_tags_without_burning() {
    let rig = frozen_before_send().await;
    assert_eq!(
        rig.forwarded_raw().len(),
        1,
        "neither newly frozen message was sent"
    );
    let records = rig.hook_records().await;
    let hooks = rig.mc.hooks.lock().unwrap().len();
    let rig = restart(rig).await;
    assert!(rig.turn(TOOL_TURN).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    assert_eq!(
        rig.mc.hooks.lock().unwrap().len(),
        hooks,
        "a restart must not re-apply operations"
    );
    let forwarded = forwarded_messages(&rig);
    for source in rig.sources().await {
        let record = records
            .iter()
            .find(|record| record.fence.source_mid == source.mid)
            .unwrap();
        assert_eq!(
            forwarded[source.ordinal as usize],
            record.served.as_ref().unwrap().bytes
        );
    }
    assert_no_reports(&rig);
    assert_eq!(rig.hook_records().await, records);
    let held = hold_lane(&rig).await;
    let row = held
        .actor()
        .completions()
        .unwrap()
        .into_iter()
        .find(|row| row.request_id == "crashed-before-send")
        .unwrap();
    assert!(row.reconciled);
    assert_eq!(row.state, CompletionState::Unclean);
    assert_eq!(
        held.actor().service().unwrap().served_through_ordinal,
        Some(2)
    );
    drop(held);
    assert_eq!(pending(&rig).await, json!([]));
    let rig = restart(rig).await;
    assert!(rig.turn(TOOL_TURN).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    assert_eq!(forwarded_messages(&rig), forwarded);
    assert_eq!(rig.hook_records().await, records);
    assert_eq!(
        hold_lane(&rig)
            .await
            .actor()
            .service()
            .unwrap()
            .served_through_ordinal,
        Some(2)
    );
    assert!(rig
        .mc
        .statuses
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .get("unserved_subjects")
        .is_none());
}

pub(super) async fn assert_reconcile_atomic() {
    let rig = frozen_before_send().await;
    let records = rig.hook_records().await;
    let before = hold_lane(&rig).await.actor().completions().unwrap();
    assert_eq!(
        before.len(),
        2,
        "retain an older clean row to prove pruning rolls back too"
    );
    execute(
        &rig,
        "CREATE TRIGGER reject_reconcile AFTER UPDATE ON cc_step_completion
        WHEN NEW.request_id = 'crashed-before-send' AND NEW.reconciled = 1
        BEGIN SELECT RAISE(ABORT, 'failure after reconcile UPDATE'); END;",
    );
    let response = rig.turn(TOOL_TURN).await;
    assert!(response.starts_with("HTTP/1.1 503"), "{response}");
    assert_eq!(rig.forwarded_raw().len(), 1);
    let held = hold_lane(&rig).await;
    assert_eq!(
        held.actor().completions().unwrap(),
        before,
        "failure after the row UPDATE must roll back reconciliation without pruning any row"
    );
    assert!(held.actor().lane().unwrap().unserved_subjects.is_empty());
    drop(held);
    assert_eq!(rig.hook_records().await, records);
    execute(&rig, "DROP TRIGGER reject_reconcile;");
    assert!(rig.turn(TOOL_TURN).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    assert_no_reports(&rig);
    let forwarded = forwarded_messages(&rig);
    for source in rig.sources().await {
        let record = records
            .iter()
            .find(|record| record.fence.source_mid == source.mid)
            .unwrap();
        assert_eq!(
            forwarded[source.ordinal as usize],
            record.served.as_ref().unwrap().bytes
        );
    }
    let held = hold_lane(&rig).await;
    let rows = held.actor().completions().unwrap();
    let row = rows
        .iter()
        .find(|row| row.request_id == "crashed-before-send")
        .unwrap();
    assert!(row.reconciled);
    assert_eq!(row.state, CompletionState::Unclean);
    assert!(
        rows.iter()
            .all(|row| row.request_id != before[0].request_id),
        "successful reconciliation can prune the older clean row"
    );
    assert_eq!(held.actor().steps().unwrap(), records);
    assert!(held.actor().lane().unwrap().unserved_subjects.is_empty());
    assert_eq!(
        held.actor().service().unwrap().served_through_ordinal,
        Some(2)
    );
}

#[tokio::test]
async fn burns_answered_hook_clears_only_its_report_and_does_not_requeue() {
    let rig = raw_before_report().await;
    let expected = expected(&rig.sources().await[0].mid, "pre_user", &[]);
    let hooks = rig.mc.hooks.lock().unwrap().len();
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    {
        let calls = rig.mc.hooks.lock().unwrap();
        assert_eq!(calls[hooks]["unserved_subjects"], expected);
        assert!(calls[hooks + 1].get("unserved_subjects").is_none());
    }
    assert_eq!(pending(&rig).await, json!([]));
    assert!(rig
        .mc
        .statuses
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .get("unserved_subjects")
        .is_none());
    assert_eq!(
        forwarded_messages(&rig),
        vec![
            r#"{"role":"user","content":"hello"}"#,
            r#"{"role":"assistant","content":"§2§ hi"}"#,
            r#"{"role":"user","content":"§3§ next"}"#
        ]
    );
}

/// Freeze the first message without a tag after losing the hook reply, then fail
/// the compaction call so its unserved report cannot be acknowledged. That hook
/// output can never reach the provider, unlike a failed send of saved tagged bytes.
async fn raw_before_report() -> Rig {
    let rig = rig().await;
    rig.mc
        .hook_failures
        .lock()
        .unwrap()
        .insert("pre_user".into(), HookFailure::LostReply);
    rig.mc.push(StepScript::ModuleError("store_unavailable"));
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    rig.mc.hook_failures.lock().unwrap().clear();
    assert_eq!(
        pending(&rig).await,
        expected(&rig.sources().await[0].mid, "pre_user", &[])
    );
    rig
}

#[tokio::test]
async fn burns_compaction_view_reports_covered_unserved_messages_without_bytes() {
    let rig = rig().await;
    rig.mc.post_tool_hooks.store(true, Ordering::SeqCst);
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    let messages = format!("{},{{\"role\":\"assistant\",\"content\":\"done\"}},{{\"role\":\"user\",\"content\":\"next\"}}]", TOOL_TURN.trim_end_matches(']'));
    let (client, release) = super::watermark_tests::gated_turn(&rig, TOOL_TURN).await;
    let opened = hold_lane(&rig)
        .await
        .actor()
        .completions()
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(opened.state, CompletionState::Opened);
    let expected = served_subjects(&rig).await;
    rig.mc.push(StepScript::FoldThrough { end: 2, part: 1 });
    assert!(rig.turn(&messages).await.starts_with("HTTP/1.1 200"));
    let lane = hold_lane(&rig).await.actor().lane().unwrap();
    assert_eq!(lane.applied.as_ref().unwrap().range_to, 3, "{lane:?}");
    assert_eq!(
        pending(&rig).await,
        expected,
        "the view transaction queues the two messages it removed"
    );
    assert!(
        rig.mc
            .statuses
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .get("unserved_subjects")
            .is_none(),
        "the call predates the new view's burns"
    );
    let next_bytes = forwarded_messages(&rig);
    assert_eq!(next_bytes.len(), 3);
    assert_eq!(next_bytes[0], r#"{"role":"user","content":"folded"}"#);
    assert!(
        !next_bytes
            .iter()
            .any(|bytes| bytes.contains("tool_result") || bytes.contains("reading")),
        "dropped source bytes never accompany the replacement"
    );
    assert!(rig.turn(&messages).await.starts_with("HTTP/1.1 200"));
    assert_eq!(
        rig.mc.statuses.lock().unwrap().last().unwrap()["unserved_subjects"],
        expected
    );
    assert_eq!(pending(&rig).await, json!([]));
    assert_eq!(forwarded_messages(&rig), next_bytes);
    super::watermark_tests::release_turn(client, release, &opened.request_id).await;
    settled(&rig).await;
    let rig = restart(rig).await;
    assert!(rig.turn(&messages).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    assert_eq!(forwarded_messages(&rig), next_bytes);
    assert!(rig
        .mc
        .statuses
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .get("unserved_subjects")
        .is_none());
}

const FIRST_MESSAGE: &str = r#"{"role":"user","content":[{"type":"text","text":"read notes.txt"},{"type":"text","text":"reminder"}]}"#;
const TAGGED_FIRST_MESSAGE: &str = r#"{"role":"user","content":[{"type":"text","text":"§1§ read notes.txt"},{"type":"text","text":"§2§ reminder"}]}"#;
const HISTORY_HEAD: &str = r#"{"role":"user","content":"<session-history>head</session-history>"}"#;

fn script_first_message(rig: &Rig, head: String) {
    rig.mc.hook_ops.lock().unwrap().insert(
        "pre_user".into(),
        json!([
            {"op":"prepend","block":0,"text":"§1§ "},
            {"op":"prepend","block":1,"text":"§2§ "}
        ]),
    );
    rig.mc.push(StepScript::HeadThrough {
        end: 0,
        part: 1,
        head,
    });
}

async fn served_watermark(rig: &Rig) -> Option<u64> {
    hold_lane(rig)
        .await
        .actor()
        .service()
        .unwrap()
        .served_through_ordinal
}

#[tokio::test]
async fn burns_head_insertion_reemits_tagged_message_without_burning() {
    let rig = rig().await;
    let messages = format!("[{FIRST_MESSAGE}]");
    script_first_message(&rig, format!("[{HISTORY_HEAD},{TAGGED_FIRST_MESSAGE}]"));
    let (client, release) = super::watermark_tests::gated_turn(&rig, &messages).await;
    let opened = hold_lane(&rig)
        .await
        .actor()
        .completions()
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(opened.state, CompletionState::Opened);
    assert_eq!(served_watermark(&rig).await, None);
    assert_eq!(
        forwarded_messages(&rig),
        [HISTORY_HEAD, TAGGED_FIRST_MESSAGE]
    );
    let records = rig.hook_records().await;
    assert_eq!(
        records[0].served.as_ref().unwrap().bytes,
        TAGGED_FIRST_MESSAGE
    );
    assert!(
        !records[0].reported,
        "the head still carries both admission tags"
    );
    assert_eq!(pending(&rig).await, json!([]));
    super::watermark_tests::release_turn(client, release, &opened.request_id).await;
    assert_eq!(served_watermark(&rig).await, Some(0));

    let next = format!("[{FIRST_MESSAGE},{{\"role\":\"assistant\",\"content\":\"done\"}},{{\"role\":\"user\",\"content\":\"next\"}}]");
    rig.mc.hook_ops.lock().unwrap().clear();
    assert!(rig.turn(&next).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    assert_eq!(
        &forwarded_messages(&rig)[..2],
        [HISTORY_HEAD, TAGGED_FIRST_MESSAGE]
    );
    assert_no_reports(&rig);
    assert!(rig.mc.hooks.lock().unwrap().last().unwrap()["served_through_ordinal"] == json!(0));
}

#[tokio::test]
async fn burns_reemitted_tagged_head_survives_restart_before_clean_completion() {
    let rig = rig().await;
    let messages = format!("[{FIRST_MESSAGE}]");
    script_first_message(&rig, format!("[{HISTORY_HEAD},{TAGGED_FIRST_MESSAGE}]"));
    // An incomplete response leaves the view installed without confirming its tags.
    rig.provider.statuses.lock().unwrap().push_back(0);
    assert!(rig.turn(&messages).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    assert_eq!(served_watermark(&rig).await, None);
    assert_eq!(pending(&rig).await, json!([]));
    assert!(!rig.hook_records().await[0].reported);
    let rig = restart(rig).await;
    assert_eq!(served_watermark(&rig).await, None);
    assert_eq!(pending(&rig).await, json!([]));
    assert!(rig.turn(&messages).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    assert_eq!(
        forwarded_messages(&rig),
        [HISTORY_HEAD, TAGGED_FIRST_MESSAGE]
    );
    assert_eq!(served_watermark(&rig).await, Some(0));
    assert!(!rig.hook_records().await[0].reported);
    assert_no_reports(&rig);
}

#[tokio::test]
async fn burns_later_same_range_view_drops_previously_reemitted_tags() {
    let rig = rig().await;
    let messages = format!("[{FIRST_MESSAGE}]");
    script_first_message(&rig, format!("[{HISTORY_HEAD},{TAGGED_FIRST_MESSAGE}]"));
    rig.provider.statuses.lock().unwrap().push_back(0);
    assert!(rig.turn(&messages).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    assert_eq!(pending(&rig).await, json!([]));
    assert_eq!(served_watermark(&rig).await, None);
    let before = hold_lane(&rig)
        .await
        .actor()
        .lane()
        .unwrap()
        .applied
        .unwrap();
    rig.mc.push(StepScript::HeadThrough {
        end: 0,
        part: 1,
        head: r#"[{"role":"user","content":"summary"}]"#.into(),
    });
    let (client, release) = super::watermark_tests::gated_turn(&rig, &messages).await;
    let held = hold_lane(&rig).await;
    let after = held.actor().lane().unwrap().applied.unwrap();
    assert_eq!(after.range_to, before.range_to);
    assert!(after.version > before.version);
    let opened = held.actor().completions().unwrap().pop().unwrap();
    drop(held);
    assert_eq!(
        forwarded_messages(&rig),
        [r#"{"role":"user","content":"summary"}"#]
    );
    assert_eq!(
        pending(&rig).await,
        expected(&rig.sources().await[0].mid, "pre_user", &[])
    );
    assert!(rig.hook_records().await[0].reported);
    super::watermark_tests::release_turn(client, release, &opened.request_id).await;
}

async fn assert_first_message_burns(head: String) {
    let rig = rig().await;
    let messages = format!("[{FIRST_MESSAGE}]");
    script_first_message(&rig, head);
    let (client, release) = super::watermark_tests::gated_turn(&rig, &messages).await;
    let opened = hold_lane(&rig)
        .await
        .actor()
        .completions()
        .unwrap()
        .pop()
        .unwrap();
    let expected = expected(&rig.sources().await[0].mid, "pre_user", &[]);
    assert_eq!(served_watermark(&rig).await, None);
    assert_eq!(
        rig.hook_records().await[0].served.as_ref().unwrap().bytes,
        TAGGED_FIRST_MESSAGE
    );
    assert!(rig.hook_records().await[0].reported);
    assert_eq!(pending(&rig).await, expected);
    assert!(!forwarded_messages(&rig)
        .iter()
        .any(|message| message == TAGGED_FIRST_MESSAGE));
    super::watermark_tests::release_turn(client, release, &opened.request_id).await;
    assert!(rig.turn(&messages).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    assert_eq!(
        rig.mc.statuses.lock().unwrap().last().unwrap()["unserved_subjects"],
        expected
    );
    assert_eq!(pending(&rig).await, json!([]));
}

#[tokio::test]
async fn burns_summary_replacement_still_burns_tagged_message() {
    assert_first_message_burns(r#"[{"role":"user","content":"summary"}]"#.into()).await;
}

#[tokio::test]
async fn burns_untagged_reemission_still_burns_tagged_message() {
    assert_first_message_burns(format!("[{HISTORY_HEAD},{FIRST_MESSAGE}]")).await;
}

#[tokio::test]
async fn burns_reformatted_reemission_requires_exact_served_bytes() {
    let reformatted = TAGGED_FIRST_MESSAGE.replacen("\"role\":", "\"role\": ", 1);
    assert_first_message_burns(format!("[{HISTORY_HEAD},{reformatted}]")).await;
}

#[tokio::test]
async fn burns_mixed_view_reports_only_dropped_covered_messages() {
    let rig = rig().await;
    let messages = r#"[{"role":"user","content":"hello"},{"role":"user","content":"middle"},{"role":"user","content":"next"}]"#;
    let tagged_first = r#"{"role":"user","content":"§1§ hello"}"#;
    let tagged_last = r#"{"role":"user","content":"§3§ next"}"#;
    rig.mc.push(StepScript::HeadThrough {
        end: 2,
        part: 0,
        head: format!("[{HISTORY_HEAD},{tagged_first},{tagged_last}]"),
    });
    let (client, release) = super::watermark_tests::gated_turn(&rig, messages).await;
    let opened = hold_lane(&rig)
        .await
        .actor()
        .completions()
        .unwrap()
        .pop()
        .unwrap();
    let sources = rig.sources().await;
    let expected = expected(&sources[1].mid, "pre_user", &[]);
    assert_eq!(served_watermark(&rig).await, None);
    assert_eq!(
        forwarded_messages(&rig),
        [HISTORY_HEAD, tagged_first, tagged_last]
    );
    let records = rig.hook_records().await;
    for source in &sources {
        let record = records
            .iter()
            .find(|record| record.fence.source_mid == source.mid)
            .unwrap();
        assert!(record
            .served
            .as_ref()
            .unwrap()
            .bytes
            .contains(&format!("§{}§ ", source.ordinal + 1)));
        assert_eq!(record.reported, source.ordinal == 1);
    }
    assert_eq!(pending(&rig).await, expected);
    super::watermark_tests::release_turn(client, release, &opened.request_id).await;
    let rig = restart(rig).await;
    assert_eq!(pending(&rig).await, expected);
    assert!(rig.turn(messages).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    assert_eq!(
        rig.mc.statuses.lock().unwrap().last().unwrap()["unserved_subjects"],
        expected
    );
    assert_eq!(pending(&rig).await, json!([]));
    assert_eq!(
        forwarded_messages(&rig),
        [HISTORY_HEAD, tagged_first, tagged_last]
    );
}

#[tokio::test]
async fn burns_freeze_and_report_clear_roll_back_with_the_answer() {
    let rig = raw_before_report().await;
    let held = hold_lane(&rig).await;
    let actor = held.actor();
    let acknowledged = actor.lane().unwrap().unserved_subjects;
    assert_eq!(acknowledged.len(), 1);
    let source = SourceMessage::native(1, br#"{"role":"user","content":"next"}"#.to_vec(), vec![]);
    actor.admit(source.clone()).unwrap();
    let fence = StepFence {
        request_id: "new-hook".into(),
        source_mid: source.mid.clone(),
        input_digest: sha256(&source.ingest),
        declaration_generation: "generation".into(),
        view: actor.lane().unwrap().applied.unwrap().generation(),
        parts: vec!["user".into()],
    };
    actor.begin_step(fence.clone()).unwrap();
    let answer = FrozenAnswer {
        wire: b"[]".to_vec(),
        outcome: MessageOutcome::Unavailable {
            reason: super::super::render::ApplicatorRefusal::Append
                .reason()
                .into(),
        },
    };
    execute(
        &rig,
        "CREATE TRIGGER reject_freeze_queue BEFORE UPDATE ON cc_step_lineage
        BEGIN SELECT RAISE(ABORT, 'queue unavailable'); END;",
    );
    assert!(actor
        .freeze_step_with_report(
            &fence,
            answer.clone(),
            Some(source.ingest.clone()),
            &acknowledged
        )
        .is_err());
    assert_eq!(actor.lane().unwrap().unserved_subjects, acknowledged);
    assert!(actor
        .steps()
        .unwrap()
        .iter()
        .find(|record| record.fence == fence)
        .unwrap()
        .answer
        .is_none());
    execute(&rig, "DROP TRIGGER reject_freeze_queue;");
    actor
        .freeze_step_with_report(
            &fence,
            answer.clone(),
            Some(source.ingest.clone()),
            &acknowledged,
        )
        .unwrap();
    let queued = actor.lane().unwrap().unserved_subjects;
    assert_eq!(
        queued.len(),
        1,
        "clear only the carried list, keeping the new refusal's subject"
    );
    assert_eq!(queued[0].subject_mid, source.mid);
    // Retrying the committed freeze cannot acknowledge subjects that its original
    // hook never carried or put the already reported message back in the queue.
    actor
        .freeze_step_with_report(&fence, answer, Some(source.ingest), &queued)
        .unwrap();
    assert_eq!(actor.lane().unwrap().unserved_subjects, queued);
}

#[tokio::test]
async fn burns_view_update_and_report_marks_roll_back_together() {
    let rig = frozen_before_send().await;
    let held = hold_lane(&rig).await;
    let actor = held.actor();
    let before = actor.lane().unwrap();
    let records = actor.steps().unwrap();
    execute(
        &rig,
        "CREATE TRIGGER reject_view_queue BEFORE UPDATE ON cc_step_lineage
        BEGIN SELECT RAISE(ABORT, 'view queue unavailable'); END;",
    );
    let result = actor.update_lane(|lane| {
        lane.applied.as_mut().unwrap().range_to = 3;
        Ok(())
    });
    assert!(result.is_err());
    assert_eq!(actor.lane().unwrap(), before);
    assert_eq!(actor.steps().unwrap(), records);
    execute(&rig, "DROP TRIGGER reject_view_queue;");
    actor
        .update_lane(|lane| {
            lane.applied.as_mut().unwrap().range_to = 2;
            Ok(())
        })
        .unwrap();
    let first_report = actor.lane().unwrap().unserved_subjects;
    assert_eq!(first_report.len(), 1);
    actor
        .update_lane(|lane| {
            lane.acknowledge_unserved(&first_report);
            lane.applied.as_mut().unwrap().range_to = 3;
            Ok(())
        })
        .unwrap();
    let next_report = actor.lane().unwrap().unserved_subjects;
    assert_eq!(
        next_report.len(),
        2,
        "advancing the view must not requeue an already reported message"
    );
    assert!(next_report
        .iter()
        .all(|subject| subject.subject_mid != first_report[0].subject_mid));
    assert!(actor
        .steps()
        .unwrap()
        .iter()
        .filter(|record| record.fence.source_mid != rig.mc.mid(0))
        .all(|record| record.reported));
}

#[tokio::test]
async fn replay_reconcile_does_not_burn_failed_requests_carried_prefix() {
    let rig = frozen_before_send().await;
    execute(&rig, "UPDATE cc_step_completion SET carried_through = 1 WHERE request_id = 'crashed-before-send';");
    let records = rig.hook_records().await;
    assert!(rig.turn(TOOL_TURN).await.starts_with("HTTP/1.1 200"));
    settled(&rig).await;
    assert_no_reports(&rig);
    assert_eq!(pending(&rig).await, json!([]));
    assert_eq!(rig.hook_records().await, records);
    let forwarded = forwarded_messages(&rig);
    for source in rig.sources().await {
        let record = records
            .iter()
            .find(|record| record.fence.source_mid == source.mid)
            .unwrap();
        assert_eq!(
            forwarded[source.ordinal as usize],
            record.served.as_ref().unwrap().bytes
        );
        assert!(!record.reported);
    }
    assert_eq!(
        hold_lane(&rig)
            .await
            .actor()
            .service()
            .unwrap()
            .served_through_ordinal,
        Some(2)
    );
}
