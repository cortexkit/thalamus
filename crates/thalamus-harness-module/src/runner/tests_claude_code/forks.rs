//! Forks on a Claude Code head (`runner::fork::claude_code`), with the gateway's kept
//! requests put in place by the test and the fork's request sent to a stand-in provider.
use super::*;
use crate::claude_code::gateway::{self, tests::Provider};
use crate::runner::Refusal;
use cortexkit_role_llm_runner::{errors, ops};
use serde_json::json;

const CALLER: &str = "prefrontal-core";

/// The body of a head's kept request.
const HEAD_REQUEST: &str = r#"{"model":"claude-haiku-5-5","max_tokens":32000,"system":[{"type":"text","text":"You are a head.","cache_control":{"type":"ephemeral"}}],"messages":[{"role":"user","content":[{"type":"text","text":"Read the notes.","cache_control":{"type":"ephemeral"}}]}],"stream":true}"#;

/// A Claude Code head whose session file holds the fixture's history, with `CALLER` among
/// its fork callers, and the gateway's fork lane sending to a stand-in provider.
struct Forked {
    rig: Rig,
    provider: Provider,
    _gateway: gateway::Gateway,
    lane: Arc<gateway::ForkLane>,
    caller: Binding,
}

async fn forked() -> Forked {
    let rig = Rig::new(SESSION).await;
    rig.catch_up().await;
    let provider = gateway::tests::provider().await;
    let started = gateway::Gateway::start(gateway::GatewayConfig {
        upstream: gateway::Upstream::plain_http(&provider.authority).unwrap(),
        sessions: rig.host.clone(),
        vault: gateway::Vault::new(Arc::new(gateway::tests::FakeVault::new())),
    })
    .await
    .unwrap();
    let lane = started.forks();
    rig.host.set_fork_lane(lane.clone());
    rig.runner
        .store
        .write(&rig.reference(), |tx| {
            tx.put_fork_callers(&[CALLER.to_owned()])
        })
        .unwrap();
    let mut caller = rig.binding.clone();
    caller.principal = Some(subc_protocol::Principal::Reserved {
        module_id: CALLER.into(),
    });
    Forked {
        rig,
        provider,
        _gateway: started,
        lane,
        caller,
    }
}

fn now_ms() -> u64 {
    crate::now().0
}

/// A plain answer that finishes its turn, with its usage: cache writes split by lifetime.
fn plain_reply(text: &str) -> gateway::tests::Reply {
    let body = [
        json!({"type": "message_start", "message": {"id": "msg_fork_plain", "type": "message",
            "role": "assistant", "content": [], "usage": {"input_tokens": 12,
            "cache_read_input_tokens": 900, "cache_creation_input_tokens": 30,
            "cache_creation": {"ephemeral_5m_input_tokens": 10, "ephemeral_1h_input_tokens": 20},
            "output_tokens": 1}}}),
        json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": text}}),
        json!({"type": "content_block_stop", "index": 0}),
        json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 7}}),
        json!({"type": "message_stop"}),
    ]
    .iter()
    .map(|event| format!("event: {}\ndata: {event}\n\n", event["type"].as_str().unwrap()))
    .collect::<String>();
    gateway::tests::Reply {
        status: 200,
        headers: vec![
            ("content-type", "text/event-stream".to_owned()),
            ("request-id", "req_fork_plain".to_owned()),
        ],
        body: body.into_bytes(),
    }
}

impl Forked {
    /// Keep a request of the head sent at `sent_at_ms`, answered with plain text by
    /// `ended_at_ms`.
    fn keep(&self, sent_at_ms: u64, ended_at_ms: u64) {
        self.lane.keep_for_test(
            &self.rig.reference(),
            HEAD_REQUEST.as_bytes(),
            "claude-haiku-5-5",
            sent_at_ms,
            (gateway::tests::ONE, "acct-1"),
            Some((
                vec![json!({"type": "text", "text": "Notes read."})],
                "end_turn",
                true,
                ended_at_ms,
            )),
        );
    }

    async fn prepare(&self) -> Result<String, Refusal> {
        let prepared = self
            .rig
            .runner
            .fork_call_for_test(&self.caller, ops::SESSION_FORK_PREPARE, json!({}))
            .await?;
        Ok(prepared["fork_id"].as_str().unwrap().to_owned())
    }

    async fn ask(&self, fork_id: &str, ask_id: &str, question: &str) -> Result<Value, Refusal> {
        self.rig
            .runner
            .fork_call_for_test(
                &self.caller,
                ops::SESSION_FORK_ASK,
                json!({"fork_id": fork_id, "ask_id": ask_id, "question": question}),
            )
            .await
    }

    fn fork(&self, fork_id: &str) -> crate::runner::fork::ForkRecord {
        self.rig
            .runner
            .store
            .read(&self.rig.reference(), |tx| tx.fork(fork_id))
            .unwrap()
            .unwrap()
    }

    fn base_file(&self, fork_id: &str) -> std::path::PathBuf {
        crate::claude_code::process::session_folder(&self.rig.file)
            .unwrap()
            .join(format!("{fork_id}.base-v1"))
    }

    /// The messages of the requests the stand-in provider received, in order.
    fn received(&self) -> Vec<Value> {
        self.provider
            .received
            .lock()
            .unwrap()
            .iter()
            .map(|received| {
                serde_json::from_slice::<Value>(&received.body).unwrap()["messages"].clone()
            })
            .collect()
    }
}

fn user(text: &str) -> Value {
    json!({"role": "user", "content": [{"type": "text", "text": text}]})
}

fn assistant(text: &str) -> Value {
    json!({"role": "assistant", "content": [{"type": "text", "text": text}]})
}

#[tokio::test]
async fn stopped_fork_claude_code_uses_message_start_input_and_estimates_partial_output() {
    use std::time::Duration;
    let f = forked().await;
    let now = now_ms();
    f.keep(now - 2_000, now - 1_500);
    let runner = &f.rig.runner;
    let harness = crate::runner::host::CLAUDE_CODE;
    runner.set_fork_tools_on(harness, true);
    runner
        .fork_host(harness)
        .unwrap()
        .forks()
        .set_test_ask_limit(Duration::from_secs(1));
    let payer = crate::payer::Payer::open(f.rig._dir.path(), None).unwrap();
    runner.enable_payer(payer.clone()).unwrap();
    let id = f.prepare().await.unwrap();
    let text = "The assistant started writing an answer before the question was stopped.";
    f.provider
        .replies
        .lock()
        .unwrap()
        .push_back(plain_reply(text));
    let [_release] = f.provider.hold_next_stream([3]);
    let answer = runner
        .fork_call_for_test(
            &f.caller,
            ops::SESSION_FORK_ASK,
            json!({"fork_id":id,"ask_id":"cut","question":"Q","framing":"Be brief."}),
        )
        .await
        .unwrap();
    assert_eq!(answer["finish"], "model_error");
    assert_eq!(answer["usage"]["input_tokens"], 12);
    runner.store.payer_drain(&payer).unwrap();
    let rows = payer
        .store()
        .with_read(|db| {
            db.prepare("SELECT outcome, usage_json FROM payer_record WHERE session=?1")?
                .query_map([f.fork(&id).child], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "cut");
    let usage: Value = serde_json::from_str(&rows[0].1).unwrap();
    assert_eq!(usage["usage"]["input_tokens"], 12);
    assert!(
        usage["usage"]["output_tokens"].as_u64().unwrap() > 1,
        "not the provisional output in message_start"
    );
    assert_eq!(
        answer["usage"]["output_tokens"],
        usage["usage"]["output_tokens"]
    );
    assert_eq!(usage["estimated"], json!(["output_tokens"]));
}

#[tokio::test]
async fn move_prepare_is_busy_while_a_fork_ask_waits_for_its_answer() {
    use cortexkit_role_agent_data::{refs::Ref, request::Request};
    use std::time::Duration;

    let f = forked().await;
    let reference = f.rig.reference();
    let mut head = f.rig.runner.session(&reference).unwrap().unwrap();
    head.launch.agent = Some("fork-move-fixture".into());
    head.owner.principal = f.caller.principal.clone().unwrap();
    f.rig
        .runner
        .store
        .write(&reference, |tx| tx.put_session(&head, now_ms()))
        .unwrap();
    let now = now_ms();
    f.keep(now - 2_000, now - 1_500);
    let id = f.prepare().await.unwrap();
    f.provider
        .replies
        .lock()
        .unwrap()
        .push_back(plain_reply("fork answer"));
    let [release] = f.provider.hold_next_stream([1]);
    let ask = f.ask(&id, "ask_move", "a question while moving");
    tokio::pin!(ask);
    tokio::select! {
        reply = &mut ask => panic!("the ask settled before the move attempt: {reply:?}"),
        received = tokio::time::timeout(Duration::from_secs(5), async {
            while f.received().is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }) => { received.unwrap(); }
    }
    let prepare = Request::decode(
        "agent_data.prepare",
        &json!({
            "refs":[Ref::new("claude-code-session", reference)],
            "cutId":"c001c001c001c001c001c001c001c001"
        }),
    )
    .unwrap();
    let refused = f.rig.runner.agent_data(prepare).await.unwrap_err();
    release.notify_one();
    assert_eq!(refused.code.as_str(), "busy");
    assert_eq!(
        refused.detail.unwrap()["refs"][0]["reason_code"],
        "run_active"
    );
    let answer = ask.await.unwrap();
    assert_eq!(answer["answer"], "fork answer");
    assert_eq!(
        f.ask(&id, "ask_move", "a question while moving")
            .await
            .unwrap(),
        answer
    );
    assert_eq!(f.received().len(), 1);
}

#[tokio::test]
async fn revoked_claude_prepare_keeps_cleanup_pending_until_publication_finishes() {
    let f = forked().await;
    let now = now_ms();
    f.keep(now - 2_000, now - 1_500);
    let (paused, release) = f.lane.hold_next_base_publication();
    let prepare = f.prepare();
    tokio::pin!(prepare);
    tokio::select! {
        reply = &mut prepare => panic!("the prepare settled before publication: {reply:?}"),
        paused = tokio::time::timeout(std::time::Duration::from_secs(5), paused) => { paused.unwrap().unwrap(); }
    }
    let records = f
        .rig
        .runner
        .store
        .read(&f.rig.reference(), |tx| {
            tx.session_forks::<crate::runner::fork::ForkRecord>()
        })
        .unwrap();
    assert_eq!(records.len(), 1);
    let id = &records[0].fork_id;
    let file = f.base_file(id);
    f.rig
        .runner
        .fork_refreshed(&f.caller, &json!({"fork_callers": []}));
    f.rig.runner.fork_retention().await;
    assert!(
        f.fork(id).revoked && !f.fork(id).child_deleted,
        "retirement must not mark the unpublished file gone"
    );
    assert!(!file.exists());
    release.send(()).unwrap();
    assert!(
        prepare.await.is_err(),
        "prepare must not return an already revoked id"
    );
    f.rig.runner.fork_retention().await;
    assert!(
        f.fork(id).child_deleted && !file.exists(),
        "the cleanup mark and the base file must agree"
    );
}

#[tokio::test]
async fn startup_reconciles_fork_sidecars_without_live_records() {
    use crate::runner::store::harness_content::ContentLocator;
    let f = forked().await;
    let now = now_ms();
    f.keep(now - 2_000, now - 1_500);
    let live = f.prepare().await.unwrap();
    let no_row = "fork_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let retired_id = "fork_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let mut retired = f.fork(&live);
    retired.fork_id = retired_id.into();
    retired.child = "cc-fork-already-deleted".into();
    retired.child_deleted = true;
    retired.finished_at_ms = Some(now);
    f.rig
        .runner
        .store
        .write(&f.rig.reference(), |tx| {
            tx.put_fork(retired_id, &retired.child, &retired)
        })
        .unwrap();
    let pi_dir = tempfile::tempdir().unwrap();
    f.rig
        .runner
        .store
        .write("pi-fixture", |tx| {
            tx.put_content_locator(&ContentLocator::Pi {
                file: pi_dir.path().join("session.jsonl"),
                session: "pi-fixture".into(),
            })
        })
        .unwrap();

    let orphaned = [
        f.base_file(no_row),
        f.base_file(retired_id),
        pi_dir.path().join(format!(".thalamus-{no_row}.json")),
        pi_dir.path().join(format!(".thalamus-{no_row}.json.tmp")),
    ];
    let unrelated = [
        f.base_file("fork_not-a-validated-id"),
        pi_dir.path().join(".thalamus-fork_not-a-validated-id.json"),
    ];
    for path in orphaned.iter().chain(&unrelated) {
        std::fs::write(path, b"disposable fixture").unwrap();
    }
    f.rig.runner.sweep().await;
    assert!(
        f.base_file(&live).exists(),
        "the live fork's base must survive startup"
    );
    assert!(unrelated.iter().all(|path| path.exists()));
    for path in orphaned {
        assert!(
            !path.exists(),
            "orphan sidecar survived startup: {}",
            path.display()
        );
    }
}

/// A fork's question goes out on the head's request as of the fork's preparation (never a
/// newer one), with the head's finished answer to it, then the question; its answer is the
/// ask's. The next question carries the first and its answer as the branch.
#[tokio::test]
async fn a_forks_questions_go_out_on_the_heads_request_as_of_its_preparation() {
    let f = forked().await;
    let now = now_ms();
    f.keep(now - 2_000, now - 1_500);
    let fork_id = f.prepare().await.unwrap();
    // The head runs on after the preparation: its newer request is never the base.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    f.keep(now_ms(), now_ms());
    f.provider
        .replies
        .lock()
        .unwrap()
        .extend([plain_reply("One."), plain_reply("Two.")]);
    let first = f.ask(&fork_id, "ask-1", "First?").await.unwrap();
    assert_eq!(first["answer"], "One.");
    assert_eq!(first["finish"], "end_turn");
    let second = f.ask(&fork_id, "ask-2", "Second?").await.unwrap();
    assert_eq!(second["answer"], "Two.");
    let head: Value = serde_json::from_str(HEAD_REQUEST).unwrap();
    let base = head["messages"].as_array().unwrap().clone();
    let received = f.received();
    assert_eq!(received.len(), 2, "one request per question");
    let with = |more: &[Value]| {
        let mut messages = base.clone();
        messages.push(assistant("Notes read."));
        messages.extend(more.iter().cloned());
        Value::Array(messages)
    };
    assert_eq!(received[0], with(&[user("First?")]));
    assert_eq!(
        received[1],
        with(&[user("First?"), assistant("One."), user("Second?")])
    );
    // A stored answer replays without another request.
    assert_eq!(f.ask(&fork_id, "ask-1", "First?").await.unwrap(), first);
    assert_eq!(f.received().len(), 2);
}

/// A tool call in the fork's answer ends the fork with the text before the call.
#[tokio::test]
async fn a_tool_call_ends_the_fork_with_the_text_before_it() {
    let f = forked().await;
    let now = now_ms();
    f.keep(now - 2_000, now - 1_500);
    let fork_id = f.prepare().await.unwrap();
    // The stand-in's default answer: text, then tool calls.
    let answered = f.ask(&fork_id, "ask-1", "Tool?").await.unwrap();
    assert_eq!(answered["finish"], "tool_call_refused");
    assert_eq!(answered["answer"], "Calling echo and read_file.");
    let refused = f.ask(&fork_id, "ask-2", "More?").await.unwrap_err();
    assert_eq!(refused.code, errors::FORK_ENDED);
    assert_eq!(f.received().len(), 1);
}

/// A head the gateway keeps no request of the fork's preparation for (nothing since the
/// module started) has no base: the ask is refused `fork_base_unavailable`, and nothing is
/// sent. A request the head sends after the preparation never stands in for it.
#[tokio::test]
async fn a_head_with_nothing_kept_as_of_the_preparation_has_no_base() {
    let f = forked().await;
    let fork_id = f.prepare().await.unwrap();
    let refused = f.ask(&fork_id, "ask-1", "Q?").await.unwrap_err();
    assert_eq!(refused.code, errors::FORK_BASE_UNAVAILABLE);
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    f.keep(now_ms(), now_ms());
    let refused = f.ask(&fork_id, "ask-1", "Q?").await.unwrap_err();
    assert_eq!(refused.code, errors::FORK_BASE_UNAVAILABLE);
    assert!(f.received().is_empty());
}

#[tokio::test]
async fn the_loopback_fork_header_is_only_sent_with_test_support() {
    let f = forked().await;
    let now = now_ms();
    f.keep(now - 2_000, now - 1_500);
    let fork = f.prepare().await.unwrap();
    f.provider
        .replies
        .lock()
        .unwrap()
        .push_back(plain_reply("Answer."));
    assert_eq!(
        f.ask(&fork, "ask-1", "Q?").await.unwrap()["answer"],
        "Answer."
    );
    let requests = f.provider.received.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let header = requests[0].headers.get("x-thalamus-test-fork");
    if cfg!(feature = "test-support") {
        assert_eq!(header.unwrap().to_str().unwrap(), fork);
    } else {
        assert!(
            header.is_none(),
            "a default build sends no test fork header"
        );
    }
}

#[tokio::test]
async fn a_fork_that_loses_its_base_after_asking_does_not_take_another() {
    let f = forked().await;
    let now = now_ms();
    f.keep(now - 2_000, now - 1_500);
    let fork = f.prepare().await.unwrap();
    let file = f.base_file(&fork);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    f.provider
        .replies
        .lock()
        .unwrap()
        .extend([plain_reply("One."), plain_reply("Two.")]);
    assert_eq!(
        f.ask(&fork, "ask-1", "First?").await.unwrap()["answer"],
        "One."
    );
    // The disk copy is usable even after the gateway drops its kept requests.
    f.lane.forget(&f.rig.reference());
    assert_eq!(
        f.ask(&fork, "ask-2", "Second?").await.unwrap()["answer"],
        "Two."
    );
    std::fs::remove_file(file).unwrap();
    // A replacement request is not the base, even when its wall clock looks older.
    f.keep(now - 1_000, now - 500);
    let refused = f.ask(&fork, "ask-3", "Third?").await.unwrap_err();
    assert_eq!(refused.code, errors::FORK_BASE_UNAVAILABLE);
    assert_eq!(f.received().len(), 2);
}

#[tokio::test]
async fn a_saved_fork_base_is_refused_after_its_head_undoes_the_message() {
    let f = forked().await;
    let now = now_ms();
    f.keep(now - 2_000, now - 1_500);
    let fork = f.prepare().await.unwrap();
    let reference = f.rig.reference();
    let session = f.rig.runner.session(&reference).unwrap().unwrap();
    f.rig
        .runner
        .store
        .write(&reference, |tx| {
            // Cut the head's last entry, as undo does, but leave the saved base intact.
            use crate::runner::store::truncate::{CutOutcome, LineCut};
            let end = tx.entry_catalog(&session.lineage)?.end;
            let cut = LineCut {
                lineage: session.lineage.clone(),
                end,
                keep_end: end - 1,
            };
            assert!(matches!(tx.truncate_line(&cut, now)?, CutOutcome::Cut(_)));
            Ok(())
        })
        .unwrap();
    f.lane.forget(&reference);
    assert!(f.base_file(&fork).is_file());
    let refused = f.ask(&fork, "ask-1", "Q?").await.unwrap_err();
    assert_eq!(refused.code, errors::FORK_BASE_UNAVAILABLE);
    assert_eq!(refused.message, "the head no longer holds the fork's base");
    assert!(f.received().is_empty());
}

#[tokio::test]
async fn saved_fork_bases_are_erased_on_end_and_expiry() {
    let f = forked().await;
    let now = now_ms();
    f.keep(now - 2_000, now - 1_500);
    let ended = f.prepare().await.unwrap();
    let expired = f.prepare().await.unwrap();
    let ended_file = f.base_file(&ended);
    let expired_file = f.base_file(&expired);
    assert!(ended_file.is_file() && expired_file.is_file());
    f.rig
        .runner
        .fork_call_for_test(&f.caller, ops::SESSION_FORK_END, json!({"fork_id": ended}))
        .await
        .unwrap();
    f.rig.runner.fork_retention().await;
    assert!(!ended_file.exists());
    assert!(expired_file.is_file());
    f.rig
        .host
        .fork_flights()
        .set_test_now_ms(f.fork(&expired).active_at_ms + crate::runner::fork::FORK_IDLE_S * 1_000);
    f.rig.runner.fork_retention().await;
    assert!(!expired_file.exists());
    assert!(
        f.rig.file.is_file(),
        "fork retention leaves the head's journal intact"
    );
}

/// Routing holding the head's account refuses the ask before any request: the provider
/// sees nothing.
#[tokio::test]
async fn a_routing_hold_on_the_heads_account_refuses_the_ask_and_sends_nothing() {
    let f = forked().await;
    let fake = crate::routing::tests::Fake::new();
    f.rig
        .runner
        .set_routing(crate::routing::Relay::new(fake.clone()));
    let now = now_ms();
    f.keep(now - 2_000, now - 1_500);
    let fork_id = f.prepare().await.unwrap();
    // The head's account as routing admitted it for the head's model.
    let mut fork = f.fork(&fork_id);
    fork.account = Some(crate::runner::fork::FrozenAccount {
        account_id: "acct-1".into(),
        credential_id: gateway::tests::ONE.into(),
        provider: "anthropic".into(),
        model: "claude-haiku-5-5".into(),
        head_key: f.rig.reference(),
    });
    f.rig
        .runner
        .store
        .write(&f.rig.reference(), |tx| {
            tx.put_fork(&fork.fork_id, &fork.child, &fork)
        })
        .unwrap();
    *fake.answer.lock().unwrap() = Err(json!({"code": "account_hold"}));
    let refused = f.ask(&fork_id, "ask-1", "Q?").await.unwrap_err();
    assert_eq!(refused.code, errors::FORK_ACCOUNT_HELD);
    assert!(f.received().is_empty());
    let asked: Vec<Value> = fake
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, method, _)| method == "route.account_for")
        .map(|(_, _, params)| params["requested_account"].clone())
        .collect();
    assert_eq!(
        asked,
        [json!({"account_id": "acct-1", "credential_id": gateway::tests::ONE})]
    );
}

/// `session.fork_end` while the ask waits on routing closes the fork to new asks, but the
/// ask already in flight finishes and its answer is stored (the contract's
/// `fork_answer.end`).
#[tokio::test]
async fn ending_a_fork_while_routing_is_pending_lets_the_ask_in_flight_finish() {
    let f = forked().await;
    let now = now_ms();
    f.keep(now - 2_000, now - 1_500);
    let fork_id = f.prepare().await.unwrap();
    let mut fork = f.fork(&fork_id);
    fork.account = Some(crate::runner::fork::FrozenAccount {
        account_id: "acct-1".into(),
        credential_id: gateway::tests::ONE.into(),
        provider: "anthropic".into(),
        model: "claude-haiku-5-5".into(),
        head_key: f.rig.reference(),
    });
    f.rig
        .runner
        .store
        .write(&f.rig.reference(), |tx| {
            tx.put_fork(&fork.fork_id, &fork.child, &fork)
        })
        .unwrap();
    let fake = crate::routing::tests::Fake::new();
    *fake.answer.lock().unwrap() = Ok(json!({"account": {
        "account_id": "acct-1", "credential_id": gateway::tests::ONE,
    }}));
    let release = Arc::new(tokio::sync::Notify::new());
    *fake.account_release.lock().unwrap() = Some(release.clone());
    f.rig
        .runner
        .set_routing(crate::routing::Relay::new(fake.clone()));
    let ask = f.ask(&fork_id, "ask-1", "Q?");
    tokio::pin!(ask);
    tokio::select! {
        _ = &mut ask => panic!("the ask finished before routing released it"),
        _ = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !fake.calls.lock().unwrap().iter().any(|(_, method, _)| method == "route.account_for") {
                tokio::task::yield_now().await;
            }
        }) => {}
    }
    assert!(fake
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(_, method, _)| method == "route.account_for"));
    f.rig
        .runner
        .fork_call_for_test(
            &f.caller,
            ops::SESSION_FORK_END,
            json!({"fork_id": fork_id}),
        )
        .await
        .unwrap();
    // Routing still holds the account, so the ask can't have finished; the end must not
    // have stopped it either.
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(200), &mut ask)
            .await
            .is_err(),
        "the ask in flight neither finishes nor stops before routing replies"
    );
    release.notify_one();
    let answer = tokio::time::timeout(std::time::Duration::from_secs(5), ask)
        .await
        .expect("the ask in flight finishes once routing replies")
        .unwrap();
    // The rig's model answers with tool calls a fork refuses, so the finished ask reports
    // that, not a model error.
    assert_eq!(answer["answer"], "Calling echo and read_file.");
    assert_eq!(answer["finish"], "tool_call_refused");
    assert_eq!(f.received().len(), 1, "the ask in flight sends its request");
    assert_eq!(fake.observations(1).await[0]["kind"], "run_finished");
    let refused = f.ask(&fork_id, "ask-2", "Again?").await.unwrap_err();
    assert_eq!(
        refused.code,
        errors::FORK_ENDED,
        "an ended fork takes no new ask"
    );
}

/// The payer store's rows, as Astrocyte reads them, without the store's own sequence.
fn payer_rows(payer: &crate::payer::Payer) -> Vec<Value> {
    payer
        .store()
        .with_read(|conn| {
            let mut query = conn.prepare(
                "SELECT attempt_id, harness, session, request_kind, step_ref, recorded_at_ms,
                    provider, model, charge_basis, auth_selection, account_ref, outcome,
                    provider_request_id, provider_response_id, usage_json
                 FROM payer_record ORDER BY seq",
            )?;
            let rows = query
                .query_map([], |r| {
                    Ok(json!({
                        "attempt_id": r.get::<_, String>(0)?,
                        "harness": r.get::<_, String>(1)?,
                        "session": r.get::<_, String>(2)?,
                        "request_kind": r.get::<_, String>(3)?,
                        "step_ref": r.get::<_, Option<String>>(4)?,
                        "recorded_at_ms": r.get::<_, i64>(5)?,
                        "provider": r.get::<_, String>(6)?,
                        "model": r.get::<_, String>(7)?,
                        "charge_basis": r.get::<_, Option<String>>(8)?,
                        "auth_selection": r.get::<_, String>(9)?,
                        "account_ref": r.get::<_, Option<String>>(10)?,
                        "outcome": r.get::<_, Option<String>>(11)?,
                        "provider_request_id": r.get::<_, Option<String>>(12)?,
                        "provider_response_id": r.get::<_, Option<String>>(13)?,
                        "usage_json": r.get::<_, Option<String>>(14)?,
                    }))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .unwrap()
}

/// Waits until the payer store holds `count` rows, and answers them.
async fn until_rows(payer: &crate::payer::Payer, count: usize) -> Vec<Value> {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let rows = payer_rows(payer);
        if rows.len() >= count {
            return rows;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "payer rows: {rows:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// Each answered fork request is billed by exactly one `fork_answer` row under the fork's
/// own session, declared before it (harness `claude-code`, the head's owner), with the
/// login the request went out on and the reply's usage, cache writes split by lifetime.
/// The row stores no charge basis, though the head's login names a plan.
#[tokio::test]
async fn each_answered_fork_request_is_billed_once_under_the_forks_declared_session() {
    let f = forked().await;
    let dir = tempfile::tempdir().unwrap();
    let (db, high_water) =
        crate::payer::store::open(&crate::payer::store::path(dir.path())).unwrap();
    let payer = Arc::new(crate::payer::Payer::with(
        db,
        high_water,
        None,
        Box::new(|| 1_700_000_000_000),
        Default::default(),
    ));
    f.rig.runner.enable_payer(payer.clone()).unwrap();
    let now = now_ms();
    f.keep(now - 2_000, now - 1_500);
    let fork_id = f.prepare().await.unwrap();
    let fork = f.fork(&fork_id);
    assert!(fork.child.starts_with("cc-fork-"), "{}", fork.child);
    assert!(
        payer.declared("claude-code", &fork.child),
        "the fork's session is declared before its first row"
    );
    let owner: Option<String> = payer
        .store()
        .with_read(|conn| {
            conn.query_row(
                "SELECT owner_principal FROM payer_session WHERE harness='claude-code' AND session=?1",
                [&fork.child],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert!(owner.is_some());
    assert_eq!(
        owner,
        payer.known(&f.rig.reference()).unwrap().owner,
        "the head's owner"
    );

    f.provider
        .replies
        .lock()
        .unwrap()
        .push_back(plain_reply("Plainly."));
    f.ask(&fork_id, "ask-1", "Plain?").await.unwrap();
    let tool = f.ask(&fork_id, "ask-2", "Tool?").await.unwrap();
    assert_eq!(tool["finish"], "tool_call_refused");

    let rows = until_rows(&payer, 2).await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert_eq!(payer_rows(&payer), rows, "no other row follows");
    assert_eq!(rows.len(), 2, "{rows:?}");
    for row in &rows {
        assert_eq!(row["session"], fork.child.as_str());
        assert_eq!(row["request_kind"], "fork_answer");
        assert_eq!(row["harness"], "claude-code");
        assert_eq!(row["provider"], "anthropic");
        assert_eq!(row["model"], "claude-haiku-5-5");
        assert_eq!(row["auth_selection"], gateway::tests::ONE);
        assert_eq!(row["account_ref"], "acct-1");
        assert_eq!(row["outcome"], "completed");
        assert_eq!(row["step_ref"], Value::Null);
        assert_eq!(row["charge_basis"], Value::Null);
    }
    assert_eq!(
        serde_json::from_str::<Value>(rows[0]["usage_json"].as_str().unwrap()).unwrap(),
        json!({"usage_by_model": [{"model_used": "claude-haiku-5-5", "usage": {
            "input_tokens": 12, "cached_input_tokens": 900, "cache_write_tokens": 30,
            "output_tokens": 7}, "cache_write_5m_tokens": 10, "cache_write_1h_tokens": 20}]})
    );
    assert_eq!(rows[0]["provider_request_id"], "req_fork_plain");
    assert_eq!(rows[0]["provider_response_id"], "msg_fork_plain");
    assert_eq!(
        serde_json::from_str::<Value>(rows[1]["usage_json"].as_str().unwrap()).unwrap(),
        json!({"usage_by_model": [{"model_used": "claude-haiku-5-5", "usage": {
            "input_tokens": 1000, "cached_input_tokens": 800, "cache_write_tokens": 0,
            "output_tokens": 50}}]})
    );
    assert_ne!(rows[0]["attempt_id"], rows[1]["attempt_id"]);
    // With THALAMUS_CC_FORK_PAYER_SAMPLES set, the two rows are written there as sample
    // rows for Astrocyte's reader of `fork_answer` rows to test against.
    if let Some(dir) = std::env::var_os("THALAMUS_CC_FORK_PAYER_SAMPLES") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        for (name, row) in [
            ("fork-answer-plain.json", &rows[0]),
            ("fork-answer-tool-call-refused.json", &rows[1]),
        ] {
            let text = serde_json::to_string_pretty(row).unwrap();
            std::fs::write(dir.join(name), format!("{text}\n")).unwrap();
        }
    }
    // With THALAMUS_PAYER_NO_CHARGE_BASIS_SAMPLES set, the first row is written there whole,
    // as the payer store holds it, as the sample of a Claude Code fork row.
    if let Some(dir) = std::env::var_os("THALAMUS_PAYER_NO_CHARGE_BASIS_SAMPLES") {
        let attempt = rows[0]["attempt_id"].as_str().unwrap();
        let row =
            crate::runner::stopped_usage_samples::payer_row(&payer, attempt, "fork_answer").await;
        crate::runner::stopped_usage_samples::write_sample(dir, "claude-code-fork.json", &row);
    }
}
