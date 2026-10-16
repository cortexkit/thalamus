use super::super::turn::{self, completion, freshness};
use super::*;
use thalamus_core::{
    mid::cc_step_state::{
        Completion, CompletionOutcome, CompletionState, HeldActor, SourceMessage,
    },
    TransformInput, TransformOutcome,
};

const LATER: &str = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":"next"},{"role":"assistant","content":"reply"},{"role":"user","content":"later"}]"#;

async fn held(rig: &Rig) -> HeldActor {
    let key = rig
        .mids
        .current_conversation_key("step-session", None)
        .unwrap();
    let scope = rig.inner.ledger.current_scope("/w/p", &key).unwrap();
    rig.inner.ledger.hold(scope).await.unwrap()
}

async fn rows(rig: &Rig) -> Vec<Completion> {
    held(rig).await.actor().completions().unwrap()
}

pub(super) async fn terminal(rig: &Rig) -> Completion {
    let row = rows(rig).await.pop().unwrap();
    completion::wait_for_terminal(&row.request_id).await;
    rows(rig).await.pop().unwrap()
}

async fn clean_turn(rig: &Rig, messages: &str) {
    assert!(rig.turn(messages).await.starts_with("HTTP/1.1 200"));
    assert_eq!(terminal(rig).await.state, CompletionState::Clean);
}

fn assistants(rig: &Rig) -> Vec<Value> {
    rig.mc
        .hooks
        .lock()
        .unwrap()
        .iter()
        .filter(|call| call["hook"] == "post_assistant")
        .cloned()
        .collect()
}

// Even tests named "not_offered" must observe an assistant hook: freshness controls
// whether returned tags can be applied, not whether Magic Context receives the reply.
async fn no_assistant_tags(rig: &Rig) {
    let sources = rig.sources().await;
    let assistant_sources: Vec<_> = sources
        .iter()
        .filter(|source| {
            serde_json::from_slice::<Value>(&source.ingest).unwrap()["role"] == "assistant"
        })
        .collect();
    let offered = assistants(rig);
    assert_eq!(
        offered
            .iter()
            .filter(|hook| assistant_sources
                .iter()
                .any(|source| hook["subject_mid"] == source.mid))
            .count(),
        assistant_sources.len()
    );
    let records = rig.hook_records().await;
    for source in assistant_sources {
        let record = records
            .iter()
            .find(|record| record.fence.source_mid == source.mid)
            .unwrap();
        assert_eq!(
            record.answer.as_ref().unwrap().outcome,
            thalamus_core::mid::cc_step_state::MessageOutcome::Unavailable {
                reason: "applicator_refused:not_fresh".into()
            }
        );
        assert_eq!(
            record.served.as_ref().unwrap().bytes.as_bytes(),
            source.ingest
        );
    }
}

async fn add_attempt(
    rig: &Rig,
    name: &str,
    boot: &str,
    bound: u64,
    outcome: Option<CompletionOutcome>,
) {
    let held = held(rig).await;
    let scope = held.scope().clone();
    held.actor().open_completion(name, boot, bound).unwrap();
    drop(held);
    if let Some(outcome) = outcome {
        assert!(rig
            .inner
            .ledger
            .finish_completion(&scope, name, outcome)
            .unwrap());
    }
}

fn input(messages: &str) -> TransformInput {
    TransformInput {
        mid_turn: false,
        body: body(messages),
        wire_message_count: serde_json::from_str::<Vec<Value>>(messages).unwrap().len(),
        session_id: "step-session".into(),
        agent_id: None,
        project_root: Some("/w/p".into()),
        guidance_hash16: "0".into(),
        tool_present: false,
        extended_cache_ttl_offered: false,
        request_stamp: None,
        instance_token: None,
        instance_map: None,
        channel2_ledger: None,
        geometry: thalamus_core::proxy::geometry_for_request(200_000, &[]),
    }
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

#[tokio::test]
async fn freshness_mid_must_be_newly_admitted() {
    let rig = rig().await;
    let source = SourceMessage::native(
        1,
        br#"{"role":"assistant","content":"hi"}"#.to_vec(),
        vec![],
    );
    let sources = vec![source];
    assert_eq!(
        freshness::candidate(&rig.inner, &sources, &Default::default())
            .ok()
            .expect("valid source"),
        None
    );
    assert_eq!(
        freshness::candidate(&rig.inner, &sources, &[sources[0].mid.clone()].into())
            .ok()
            .expect("valid source"),
        Some(sources[0].mid.as_str())
    );
    clean_turn(&rig, HELLO_NEXT).await;
    clean_turn(&rig, HELLO_NEXT).await;
    no_assistant_tags(&rig).await;
}

#[tokio::test]
async fn freshness_mid_must_be_newest_assistant() {
    let rig = rig().await;
    let sources: Vec<_> = ["old", "new"]
        .iter()
        .enumerate()
        .map(|(ordinal, text)| {
            SourceMessage::native(
                ordinal as u64,
                serde_json::to_vec(&json!({"role":"assistant", "content":text})).unwrap(),
                vec![],
            )
        })
        .collect();
    let newly = [sources[0].mid.clone()].into();
    assert_eq!(
        freshness::candidate(&rig.inner, &sources, &newly)
            .ok()
            .expect("valid source"),
        None
    );
}

#[tokio::test]
async fn freshness_unclean_producer_is_not_offered() {
    let rig = rig().await;
    rig.provider.statuses.lock().unwrap().push_back(500);
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 500"));
    assert_eq!(terminal(&rig).await.state, CompletionState::Unclean);
    clean_turn(&rig, HELLO_NEXT).await;
    no_assistant_tags(&rig).await;
    assert_eq!(rig.forwarded()[1]["messages"][1]["content"], "hi");
}

#[tokio::test]
async fn freshness_inflight_producer_is_not_offered() {
    let rig = rig().await;
    let (client, release) = watermark_tests::gated_turn(&rig, HELLO).await;
    let pending = rows(&rig).await.pop().unwrap();
    assert_eq!(pending.state, CompletionState::Opened);
    assert!(completion::live_request_ids().contains(&pending.request_id));
    clean_turn(&rig, HELLO_NEXT).await;
    no_assistant_tags(&rig).await;
    watermark_tests::release_turn(client, release, &pending.request_id).await;
}

#[tokio::test]
async fn freshness_inflight_newer_attempt_blocks_older_clean() {
    let rig = rig().await;
    clean_turn(&rig, HELLO).await;
    let (client, release) = watermark_tests::gated_turn(&rig, HELLO).await;
    let pending = rows(&rig).await.pop().unwrap();
    assert_eq!(pending.carried_through, 0);
    assert_eq!(rows(&rig).await[0].state, CompletionState::Clean);
    clean_turn(&rig, HELLO_NEXT).await;
    no_assistant_tags(&rig).await;
    watermark_tests::release_turn(client, release, &pending.request_id).await;
}

#[tokio::test]
async fn freshness_live_terminal_row_is_not_evidence() {
    let rig = rig().await;
    let mut result = turn::apply(&rig.inner, &input(HELLO)).await;
    let observer = result.dispatch_observer.take().unwrap();
    let mut sink = observer.0.into_completion().unwrap();
    sink.0.after_headers(200, &[]);
    let pending = rows(&rig).await.pop().unwrap();
    let scope = held(&rig).await.scope().clone();
    // Model the interval after commit but before the completion writer removes its
    // live entry. Durable clean state alone must not bypass the live-sink check.
    assert!(rig
        .inner
        .ledger
        .finish_completion(&scope, &pending.request_id, CompletionOutcome::Clean)
        .unwrap());
    assert!(completion::live_request_ids().contains(&pending.request_id));
    clean_turn(&rig, HELLO_NEXT).await;
    no_assistant_tags(&rig).await;
    drop(sink);
    completion::wait_for_terminal(&pending.request_id).await;
}

#[tokio::test]
async fn freshness_live_preheader_row_blocks_fallback() {
    let rig = rig().await;
    clean_turn(&rig, HELLO).await;
    let mut result = turn::apply(&rig.inner, &input(HELLO)).await;
    let observer = result.dispatch_observer.take().unwrap();
    let sink = observer.0.into_completion().unwrap();
    let pending = rows(&rig).await.pop().unwrap();
    let scope = held(&rig).await.scope().clone();
    assert!(rig
        .inner
        .ledger
        .finish_completion(
            &scope,
            &pending.request_id,
            CompletionOutcome::Unclean {
                failed_before_headers: true
            }
        )
        .unwrap());
    assert!(completion::live_request_ids().contains(&pending.request_id));
    clean_turn(&rig, HELLO_NEXT).await;
    no_assistant_tags(&rig).await;
    drop(sink);
    completion::wait_for_terminal(&pending.request_id).await;
}

#[tokio::test]
async fn freshness_earlier_boot_unfinished_is_not_offered() {
    let rig = rig().await;
    clean_turn(&rig, HELLO).await;
    add_attempt(&rig, "unfinished", "earlier-boot", 0, None).await;
    clean_turn(&rig, HELLO_NEXT).await;
    no_assistant_tags(&rig).await;
    let abandoned = rows(&rig)
        .await
        .into_iter()
        .find(|row| row.request_id == "unfinished")
        .unwrap();
    assert_eq!(abandoned.state, CompletionState::Unclean);
    assert!(!abandoned.failed_before_headers);
    assert!(abandoned.reconciled);
}

#[tokio::test]
async fn freshness_bootstrap_without_matching_row_is_not_offered() {
    let rig = rig().await;
    clean_turn(&rig, HELLO_NEXT).await;
    no_assistant_tags(&rig).await;
    assert_eq!(rig.forwarded()[0]["messages"][1]["content"], "hi");
}

#[tokio::test]
async fn freshness_child_bootstrap_does_not_inherit_evidence() {
    let rig = rig().await;
    clean_turn(&rig, HELLO_NEXT).await;
    let parent = held(&rig).await.actor().lineage_id();
    // Changing the middle assistant keeps a source prefix but creates a child
    // lineage. Replacing only the last message would instead reuse the parent.
    let child = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"child reply"},{"role":"user","content":"changed"}]"#;
    clean_turn(&rig, child).await;
    assert_ne!(held(&rig).await.actor().lineage_id(), parent);
    no_assistant_tags(&rig).await;
}

#[tokio::test]
async fn freshness_batch_assistants_are_not_offered() {
    let rig = rig().await;
    let sources: Vec<_> = serde_json::from_str::<Vec<Value>>(LATER)
        .unwrap()
        .into_iter()
        .enumerate()
        .map(|(ordinal, message)| {
            SourceMessage::native(
                ordinal as u64,
                serde_json::to_vec(&message).unwrap(),
                vec![],
            )
        })
        .collect();
    let newly = [sources[1].mid.clone(), sources[3].mid.clone()].into();
    assert_eq!(
        freshness::candidate(&rig.inner, &sources, &newly)
            .ok()
            .expect("valid sources"),
        None
    );
    clean_turn(&rig, HELLO).await;
    clean_turn(&rig, LATER).await;
    no_assistant_tags(&rig).await;
}

#[tokio::test]
async fn freshness_clean_side_request_cannot_stand_in_for_unclean_producer() {
    let rig = rig().await;
    rig.provider.statuses.lock().unwrap().push_back(500);
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 500"));
    assert_eq!(terminal(&rig).await.carried_through, 2);
    let side = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":"side"}]"#;
    clean_turn(&rig, side).await;
    assert_eq!(
        rows(&rig).await.last().unwrap().carried_through,
        rig.sources().await[1].ordinal
    );
    assert!(!freshness::produced_clean(&held(&rig).await.actor(), 3)
        .ok()
        .expect("completion rows are readable"));
    clean_turn(&rig, LATER).await;
    no_assistant_tags(&rig).await;
}

#[tokio::test]
async fn freshness_preheader_failure_does_not_hide_unclean_attempt() {
    let rig = rig().await;
    clean_turn(&rig, HELLO).await;
    for (name, failed_before_headers) in [("after-headers", false), ("before-headers", true)] {
        add_attempt(
            &rig,
            name,
            completion::boot_id(),
            0,
            Some(CompletionOutcome::Unclean {
                failed_before_headers,
            }),
        )
        .await;
    }
    clean_turn(&rig, HELLO_NEXT).await;
    no_assistant_tags(&rig).await;
}

#[tokio::test]
async fn freshness_clean_before_preheader_failure_is_offered() {
    let rig = rig().await;
    clean_turn(&rig, HELLO).await;
    add_attempt(
        &rig,
        "before-headers",
        completion::boot_id(),
        0,
        Some(CompletionOutcome::Unclean {
            failed_before_headers: true,
        }),
    )
    .await;
    clean_turn(&rig, HELLO_NEXT).await;
    assert_eq!(assistants(&rig).len(), 1);
    assert_eq!(assistants(&rig)[0]["subject_ordinal"], 1);
    assert!(rig.forwarded().last().unwrap()["messages"][1]["content"]
        .as_str()
        .unwrap()
        .starts_with('§'));
}

#[tokio::test]
async fn freshness_without_request_stamp_is_offered() {
    let rig = rig().await;
    let mut first = turn::apply(&rig.inner, &input(HELLO)).await;
    assert!(matches!(first.outcome, TransformOutcome::Rewritten(_)));
    assert!(first.lineage_request.is_none());
    let observer = first.dispatch_observer.take().unwrap();
    let mut sink = observer.0.into_completion().unwrap();
    sink.0.after_headers(200, &[]);
    sink.0.finish(true);
    terminal(&rig).await;
    let second = turn::apply(&rig.inner, &input(HELLO_NEXT)).await;
    assert!(matches!(second.outcome, TransformOutcome::Rewritten(_)));
    let TransformOutcome::Rewritten(ref bytes) = second.outcome else {
        unreachable!()
    };
    let forwarded: Value = serde_json::from_slice(bytes).unwrap();
    assert!(forwarded["messages"][1]["content"]
        .as_str()
        .unwrap()
        .starts_with('§'));
    assert_eq!(assistants(&rig).len(), 1);
    assert_eq!(assistants(&rig)[0]["subject_ordinal"], 1);
    drop(second);
    terminal(&rig).await;
}

#[tokio::test]
async fn freshness_restart_resumes_exact_fence_parts_and_freezes() {
    let rig = rig().await;
    clean_turn(&rig, HELLO).await;
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (_release, gate) = tokio::sync::oneshot::channel();
    *rig.mc.hook_gate.lock().unwrap() = Some(HookGate {
        entered: entered_tx,
        release: gate,
    });
    let next = input(HELLO_NEXT);
    let mut interrupted = Box::pin(turn::apply(&rig.inner, &next));
    tokio::select! {
        result = &mut interrupted => panic!("request finished before begin-step barrier: {:?}", result.outcome),
        entered = tokio::time::timeout(Duration::from_secs(30), entered_rx) => { entered.expect("hook entered").unwrap(); }
    }
    drop(interrupted);
    terminal(&rig).await;
    let begun = rig
        .hook_records()
        .await
        .into_iter()
        .find(|record| record.answer.is_none())
        .unwrap();
    assert_eq!(begun.fence.parts, ["assistant"]);
    assert!(assistants(&rig).is_empty());
    let rig = restart(rig).await;
    clean_turn(&rig, HELLO_NEXT).await;
    let frozen = rig
        .hook_records()
        .await
        .into_iter()
        .find(|record| record.fence == begun.fence)
        .unwrap();
    assert_eq!(frozen.fence.parts, begun.fence.parts);
    assert_eq!(
        frozen.answer.as_ref().unwrap().outcome,
        thalamus_core::mid::cc_step_state::MessageOutcome::Unavailable {
            reason: "applicator_refused:not_fresh".into()
        }
    );
    let sources = rig.sources().await;
    assert_eq!(
        frozen.served.as_ref().unwrap().bytes.as_bytes(),
        sources[1].ingest
    );
    assert_eq!(rig.forwarded()[0]["messages"][1]["content"], "hi");
    let hooks = rig.mc.hooks.lock().unwrap().clone();
    assert_eq!(
        hooks.last().unwrap()["unserved_subjects"],
        json!([
            {"subject_mid": sources[1].mid, "hook": "post_assistant"}
        ])
    );
    assert!(frozen.reported);
    assert_eq!(assistants(&rig).len(), 1);
    let calls = rig.mc.hooks.lock().unwrap().len();
    clean_turn(&rig, HELLO_NEXT).await;
    assert_eq!(rig.mc.hooks.lock().unwrap().len(), calls);
}
