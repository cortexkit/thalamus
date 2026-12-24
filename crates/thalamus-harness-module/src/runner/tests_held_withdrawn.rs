//! A prompt the ended OpenCode 2 server was handed and never ran waits in its session's
//! inbox, which the next server opens too. Ending the old server's runs through the next
//! server ([`crate::runner::Runner::end_held_runs_through`]) withdraws each such prompt
//! first: its send is handed over again, once, in order, a steer whose run ended starts a
//! run of its own, and only what the next server can't account for gets an unknown
//! outcome. The OpenCode 2 stand-in plays both servers: its rows are the shared history,
//! its inbox the shared inbox.
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::tests::send;
use crate::runner::{
    held_ends::{HeldHost, NextHost, PromptDisposition},
    stand_in::StandInHost,
    RunRecord, SendRecord,
};
use cortexkit_role_llm_runner::run::interrupt_reasons::RUNNER_SHUTDOWN;
use serde_json::{json, Value};
use std::sync::{atomic::Ordering, Arc};
use thalamus_harness::{
    contract::{DeliveryId, LandedVia},
    ledger::{not_forwarded_causes, LandedEvidence, NotSentReason, Receipt, ReceiptState},
};

fn key() -> String {
    owner().session_ref().unwrap()
}

fn stored_send(f: &Fixture, wire_send_id: &str) -> SendRecord {
    let id = json!(["prefrontal-core", wire_send_id]).to_string();
    f.runner
        .store
        .read(&key(), |tx| tx.send(&id))
        .unwrap()
        .expect("the send's record")
}

fn run(f: &Fixture, run_id: &str) -> RunRecord {
    f.runner
        .store
        .read(&key(), |tx| tx.run(run_id))
        .unwrap()
        .expect("the run's record")
}

fn receipt_of(f: &Fixture, delivery_id: &str) -> Receipt {
    f.ledger
        .lock()
        .unwrap()
        .record(&DeliveryId(delivery_id.to_owned()))
        .unwrap()
        .expect("the delivery's receipt")
}

async fn status(f: &Fixture, wire_send_id: &str) -> Value {
    f.call(
        &owner(),
        "session.send_status",
        json!({"send_id": wire_send_id}),
    )
    .await
    .unwrap()
}

/// The stand-in as the server that follows the ended one: its rows and inbox are what the
/// ended server left in the shared data folder.
struct NextServer {
    host: Arc<StandInHost>,
    fails: bool,
}

#[async_trait::async_trait]
impl NextHost for NextServer {
    async fn withdraw_unstored(
        &self,
        session: &str,
        message: &str,
    ) -> Result<PromptDisposition, String> {
        if self.fails {
            return Err("the next server didn't answer".into());
        }
        let mut sessions = self.host.sessions.lock().unwrap();
        let Some(session) = sessions.get_mut(session) else {
            return Ok(PromptDisposition::Unknown);
        };
        if session.rows.iter().any(|row| row["id"] == message) {
            return Ok(PromptDisposition::Stored);
        }
        session.inbox.retain(|(_, id, _)| id != message);
        Ok(PromptDisposition::Withdrawn)
    }
}

/// How many times the host stored a user message saying `text`, and how many such prompts
/// still wait in its inbox.
fn held_by_host(f: &Fixture, text: &str) -> (usize, usize) {
    f.host.session(|session| {
        (
            session
                .rows
                .iter()
                .filter(|row| row["type"] == "user" && row["text"] == text)
                .count(),
            session
                .inbox
                .iter()
                .filter(|(_, _, given)| given == text)
                .count(),
        )
    })
}

/// The user messages the host stored, oldest first.
fn prompts(f: &Fixture) -> Vec<String> {
    f.host.session(|session| {
        session
            .rows
            .iter()
            .filter(|row| row["type"] == "user")
            .map(|row| row["text"].as_str().unwrap_or_default().to_owned())
            .collect()
    })
}

/// The server took send `wire_send_id`'s prompt without storing it: it waits in the
/// session's inbox as the server stops, its receipt handed, its run pending.
async fn park_prompt(f: &Fixture, text: &str, wire_send_id: &str) -> SendRecord {
    *f.host.hold_next_handoff.lock().unwrap() = true;
    f.call(&owner(), "session.send", send(text, wire_send_id))
        .await
        .unwrap();
    f.handover_finished(&key()).await;
    let parked = stored_send(f, wire_send_id);
    let message = receipt_of(f, &parked.delivery_id)
        .host_metadata
        .unwrap()
        .message_id
        .0;
    let session = f.host.only();
    let mut sessions = f.host.sessions.lock().unwrap();
    let s = sessions.get_mut(&session).unwrap();
    s.rows.retain(|row| row["id"] != message);
    s.inbox.push_back((
        DeliveryId(parked.delivery_id.clone()),
        message,
        text.to_owned(),
    ));
    s.busy = false;
    drop(sessions);
    assert_eq!(
        receipt_of(f, &parked.delivery_id).state,
        ReceiptState::HandedToHost
    );
    parked
}

async fn end_through(f: &Fixture, fails: bool) -> Vec<String> {
    f.runner
        .end_held_runs_through(
            &HeldHost::Opencode2,
            RUNNER_SHUTDOWN,
            Some(&NextServer {
                host: f.host.clone(),
                fails,
            }),
        )
        .await
        .unwrap()
}

fn held_fixture() -> Fixture {
    let f = fixture();
    f.host.held.store(true, Ordering::SeqCst);
    f
}

/// A prompt parked in the inbox as the server stopped, never stored, is withdrawn before
/// anything settles it: its receipt goes `not_sent` with the `not_forwarded` proof, its
/// run stays pending and its send is handed over again under a new delivery id. A later
/// send doesn't overtake it: the prompt runs once, first, and its send reads delivered
/// with its own run.
#[tokio::test]
async fn held_ends_a_parked_prompt_is_withdrawn_and_runs_once_before_a_later_send() {
    let f = held_fixture();
    let parked = park_prompt(&f, "parked prompt", "parked").await;
    let ended = end_through(&f, false).await;
    assert!(ended.is_empty(), "the parked prompt's run ended: {ended:?}");
    let receipt = receipt_of(&f, &parked.delivery_id);
    assert!(
        matches!(
            receipt.state,
            ReceiptState::NotSent {
                reason: NotSentReason::AdapterRefused { .. }
            }
        ),
        "{:?}",
        receipt.state
    );
    assert_eq!(
        receipt.not_forwarded.unwrap().cause,
        not_forwarded_causes::NOT_FORWARDED
    );
    assert_eq!(held_by_host(&f, "parked prompt"), (0, 0), "still parked");
    let again = stored_send(&f, "parked");
    assert!(again.redelivered);
    assert_ne!(again.delivery_id, parked.delivery_id);
    assert_eq!(again.prompt.as_deref(), Some("parked prompt"));
    assert!(again.delivered.is_none());
    assert_eq!(again.run_id, parked.run_id);
    assert_eq!(run(&f, &parked.run_id).state, "pending");
    assert_eq!(status(&f, "parked").await["state"], "pending");

    f.call(&owner(), "session.send", send("later prompt", "later"))
        .await
        .unwrap();
    f.handover_finished(&key()).await;
    f.observe(&key()).await;
    f.host.answer(&f.host.only(), "first done");
    f.observe(&key()).await;
    f.host.answer(&f.host.only(), "second done");
    f.observe(&key()).await;
    assert_eq!(prompts(&f), ["parked prompt", "later prompt"]);
    let answer = status(&f, "parked").await;
    assert_eq!(answer["delivered"]["as"], "turn", "{answer}");
    assert_eq!(answer["run_id"], json!(parked.run_id), "{answer}");
    assert_eq!(answer["state"], "finished", "{answer}");
    assert_eq!(run(&f, &parked.run_id).state, "completed");
    assert_eq!(held_by_host(&f, "parked prompt"), (1, 0));
}

#[tokio::test]
async fn held_ends_a_drain_head_keeps_its_place_after_withdrawal() {
    let f = held_fixture();
    let reference = key();
    f.call(&owner(), "session.send", send("initial turn", "initial"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    let native = f.host.only();
    f.host.answer(&native, "Initial answer");
    f.observe(&reference).await;

    f.runner.begin_host_drain(
        "opencode2",
        HeldHost::Opencode2,
        "new launch".into(),
        std::time::Duration::from_secs(60),
    );
    for (id, text) in [("head", "head of drain"), ("tail", "tail of drain")] {
        let held = f
            .call(
                &owner(),
                "session.send",
                json!({
                    "prompt":text, "send_id":id, "delivery":["tool_result", "idle_start"]
                }),
            )
            .await
            .unwrap();
        assert_eq!(held["state"], "pending");
        f.handover_finished(&reference).await;
    }
    *f.host.inbox_next_start.lock().unwrap() = true;
    f.runner.finish_host_drain("opencode2");
    f.observe(&reference).await;
    let first = stored_send(&f, "head");
    assert_eq!(held_by_host(&f, "head of drain"), (0, 1));
    assert_eq!(held_by_host(&f, "tail of drain"), (0, 0));

    assert!(end_through(&f, false).await.is_empty());
    let retry = stored_send(&f, "head");
    assert_ne!(retry.delivery_id, first.delivery_id);
    assert_eq!(retry.run_id, first.run_id);
    assert!(retry.redelivered);
    assert_eq!(
        receipt_of(&f, &first.delivery_id)
            .not_forwarded
            .unwrap()
            .cause,
        not_forwarded_causes::NOT_FORWARDED
    );
    *f.host.inbox_next_start.lock().unwrap() = true;
    f.observe(&reference).await;
    assert_eq!(
        receipt_of(&f, &retry.delivery_id).state,
        ReceiptState::HandedToHost
    );
    assert_eq!(held_by_host(&f, "head of drain"), (0, 1));
    assert_eq!(held_by_host(&f, "tail of drain"), (0, 0));

    f.host.answer(&native, "Native inbox wake");
    f.observe(&reference).await;
    f.host.answer(&native, "Head done");
    f.observe(&reference).await;
    assert_eq!(
        prompts(&f),
        ["initial turn", "head of drain", "tail of drain"]
    );
    assert_eq!(status(&f, "head").await["run_id"], json!(first.run_id));
}

/// A prompt parked at a stop that ended the server, whose sweep already gave its delivery
/// an unknown outcome, is withdrawn all the same: its receipt goes `not_sent`
/// `host_exited_before_landing`, the one way an unknown outcome settles as not sent, and its
/// send is handed over again with its run still pending.
#[tokio::test]
async fn held_ends_a_parked_prompt_the_stops_sweep_made_unknown_is_withdrawn() {
    let f = held_fixture();
    let parked = park_prompt(&f, "swept prompt", "swept").await;
    crate::wire::sweep_in_flight(&f.ledger, &Default::default()).unwrap();
    assert_eq!(
        receipt_of(&f, &parked.delivery_id).state,
        ReceiptState::OutcomeUnknown
    );
    let ended = end_through(&f, false).await;
    assert!(ended.is_empty(), "the parked prompt's run ended: {ended:?}");
    assert_eq!(
        receipt_of(&f, &parked.delivery_id).state,
        ReceiptState::NotSent {
            reason: NotSentReason::HostExitedBeforeLanding
        }
    );
    let again = stored_send(&f, "swept");
    assert!(again.redelivered && again.delivered.is_none());
    assert_ne!(again.delivery_id, parked.delivery_id);
    assert_eq!(run(&f, &parked.run_id).state, "pending");
    f.observe(&key()).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&key()).await;
    assert_eq!(held_by_host(&f, "swept prompt"), (1, 0));
    assert_eq!(status(&f, "swept").await["delivered"]["as"], "turn");
}

/// A prompt the ended server stored before its receipt landed is replayed under the
/// same run, not handed to the replacement a second time.
#[tokio::test]
async fn held_ends_a_stored_prompt_lands_and_resumes_its_original_run() {
    for swept in [false, true] {
        let f = held_fixture();
        *f.host.hold_next_handoff.lock().unwrap() = true;
        f.call(&owner(), "session.send", send("stored prompt", "stored"))
            .await
            .unwrap();
        let reference = key();
        f.handover_finished(&reference).await;
        let stored = stored_send(&f, "stored");
        let handed = receipt_of(&f, &stored.delivery_id);
        assert_eq!(handed.state, ReceiptState::HandedToHost);
        assert_eq!(held_by_host(&f, "stored prompt"), (1, 0));
        assert_eq!(run(&f, &stored.run_id).state, "pending");
        if swept {
            crate::wire::sweep_in_flight(&f.ledger, &Default::default()).unwrap();
            assert_eq!(
                receipt_of(&f, &stored.delivery_id).state,
                ReceiptState::OutcomeUnknown
            );
        }

        let ended = end_through(&f, false).await;
        assert!(ended.is_empty(), "the stored prompt's run ended: {ended:?}");
        let landed = receipt_of(&f, &stored.delivery_id);
        assert_eq!(landed.host_metadata, handed.host_metadata);
        let message = handed.host_metadata.unwrap().message_id;
        assert_eq!(
            landed.state,
            ReceiptState::Landed {
                via: LandedVia::Native,
                evidence: LandedEvidence::HostHistory {
                    message_id: message.clone(),
                },
            }
        );
        crate::opencode2::land(&f.ledger, &stored.delivery_id, &message.0).unwrap();
        let after_intake = receipt_of(&f, &stored.delivery_id);
        assert_eq!(after_intake.state, landed.state);
        assert_eq!(after_intake.updated_at, landed.updated_at);
        let cut = run(&f, &stored.run_id);
        assert_eq!(cut.state, "active");
        assert!(
            cut.restart_wait().is_some(),
            "the run does not await replay"
        );

        f.host.stop_turn(&f.host.only());
        let mut guard = Some(f.runner.lock(&reference).await);
        assert!(!f
            .runner
            .try_restart_turn(&reference, &mut guard)
            .await
            .unwrap());
        drop(guard);
        assert_eq!(f.host.restart_offers.load(Ordering::SeqCst), 1);
        assert!(run(&f, &stored.run_id).restart_wait().is_none());
        f.observe(&reference).await;
        f.host.answer(&f.host.only(), "resumed");
        f.observe(&reference).await;
        assert_eq!(run(&f, &stored.run_id).state, "completed");
        let after = stored_send(&f, "stored");
        assert_eq!(after.delivery_id, stored.delivery_id);
        assert_eq!(after.run_id, stored.run_id);
        assert!(!after.redelivered);
        assert_eq!(held_by_host(&f, "stored prompt"), (1, 0));
    }
}

#[tokio::test]
async fn held_ends_an_unknown_session_leaves_the_delivery_outcome_unknown() {
    let f = held_fixture();
    let handed = park_prompt(&f, "unconfirmed prompt", "unconfirmed").await;
    let session = f.host.only();
    assert!(f.host.sessions.lock().unwrap().remove(&session).is_some());

    let ended = end_through(&f, false).await;
    assert_eq!(ended, vec![handed.run_id.clone()]);
    assert_eq!(
        receipt_of(&f, &handed.delivery_id).state,
        ReceiptState::OutcomeUnknown
    );
    let after = stored_send(&f, "unconfirmed");
    assert_eq!(after.delivery_id, handed.delivery_id);
    assert_eq!(after.delivered.unwrap().r#as, "unknown");
    assert!(!after.redelivered);
    let ended = run(&f, &handed.run_id);
    assert_eq!(ended.state, "interrupted");
    assert_eq!(ended.reason.as_deref(), Some(RUNNER_SHUTDOWN));
    assert!(ended.restart.is_none());
}

/// A next server that can't say whether it holds the prompt proves nothing: the delivery
/// settles as before, an unknown outcome, and nothing is handed over again.
#[tokio::test]
async fn held_ends_a_withdrawal_the_next_server_cant_answer_settles_unknown() {
    let f = held_fixture();
    let parked = park_prompt(&f, "unanswered prompt", "unanswered").await;
    end_through(&f, true).await;
    assert_eq!(
        receipt_of(&f, &parked.delivery_id).state,
        ReceiptState::OutcomeUnknown
    );
    let after = stored_send(&f, "unanswered");
    assert_eq!(after.delivered.unwrap().r#as, "unknown");
    assert!(!after.redelivered);
    assert_eq!(run(&f, &parked.run_id).state, "interrupted");
}

#[tokio::test]
async fn held_ends_does_not_withdraw_a_frozen_heads_old_unknown_receipt() {
    use crate::runner::store::harness_content::ContentLocator;

    let f = held_fixture();
    let parked = park_prompt(&f, "unknown prompt", "unknown").await;
    assert_eq!(end_through(&f, true).await, [parked.run_id.as_str()]);
    assert_eq!(
        stored_send(&f, "unknown").delivered.unwrap().r#as,
        "unknown"
    );

    let reference = key();
    let mut head = f.runner.session(&reference).unwrap().unwrap();
    head.launch.agent = Some("frozen-head".into());
    head.content = Some(ContentLocator::Opencode2 {
        session: f.host.only(),
        server: "stand-in-server".into(),
    });
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&head, f.runner.now()))
        .unwrap();
    crate::runner::agent_data::tests::freeze_opencode2_head(&f.runner, &reference);

    assert!(end_through(&f, false).await.is_empty());
    assert_eq!(held_by_host(&f, "unknown prompt"), (0, 1));
    assert_eq!(
        receipt_of(&f, &parked.delivery_id).state,
        ReceiptState::OutcomeUnknown
    );
}

/// A prompt withdrawn after it was already handed over again reads `not_delivered`: a send
/// goes again once.
#[tokio::test]
async fn held_ends_a_prompt_withdrawn_a_second_time_reads_not_delivered() {
    let f = held_fixture();
    park_prompt(&f, "twice parked", "twice").await;
    end_through(&f, false).await;
    // Its next hand-over parks too, and that server ends as well.
    *f.host.hold_next_handoff.lock().unwrap() = true;
    f.observe(&key()).await;
    let again = stored_send(&f, "twice");
    let message = receipt_of(&f, &again.delivery_id)
        .host_metadata
        .unwrap()
        .message_id
        .0;
    {
        let session = f.host.only();
        let mut sessions = f.host.sessions.lock().unwrap();
        let s = sessions.get_mut(&session).unwrap();
        s.rows.retain(|row| row["id"] != message);
        s.inbox.push_back((
            DeliveryId(again.delivery_id.clone()),
            message,
            "twice parked".into(),
        ));
        s.busy = false;
    }
    end_through(&f, false).await;
    let answer = status(&f, "twice").await;
    assert_eq!(answer["state"], "not_delivered", "{answer}");
    assert_eq!(answer["reason"], "handover_failed", "{answer}");
    assert_eq!(run(&f, &again.run_id).state, "error");
    f.observe(&key()).await;
    assert_eq!(held_by_host(&f, "twice parked"), (0, 0));
}

/// A steering prompt still queued on a stopping server gets its own run if an
/// unanswered tool call prevents the earlier run from continuing. The prompt
/// reaches the next host once, as a new turn rather than as part of a tool result.
#[tokio::test]
async fn held_ends_a_parked_steer_whose_turn_ended_starts_its_own_run() {
    use crate::runner::store::tool_call_records::{CallState, ToolCallRecord};
    let f = held_fixture();
    f.host.delivered_steers.store(true, Ordering::SeqCst);
    f.call(&owner(), "session.send", send("long turn", "turn"))
        .await
        .unwrap();
    f.handover_finished(&key()).await;
    f.observe(&key()).await;
    let turn = stored_send(&f, "turn");
    assert_eq!(run(&f, &turn.run_id).state, "active");
    *f.host.inbox_next_steer.lock().unwrap() = true;
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "parked steer", "send_id": "steer", "delivery": "steer"}),
    )
    .await
    .unwrap();
    f.handover_finished(&key()).await;
    let steer = stored_send(&f, "steer");
    assert_eq!(steer.run_id, turn.run_id, "the steer joined the turn's run");
    assert_eq!(held_by_host(&f, "parked steer"), (0, 1));
    assert_eq!(
        receipt_of(&f, &steer.delivery_id).state,
        ReceiptState::HandedToHost
    );

    // The server stops while the provider still owes a result; the next server starts idle.
    let call_key = "msg_held/tool_call";
    assert!(f
        .runner
        .record_tool_call(
            &key(),
            &ToolCallRecord {
                call_key: call_key.into(),
                tool_call_id: "tool_call".into(),
                incarnation: "before-stop".into(),
                provider: "aft".into(),
                tool_route: None,
                tool: "write".into(),
                schema_pin: "test-pin".into(),
                args_digest: "args".into(),
                args: None,
                execution_mode: Some("mutating".into()),
                scope: "{}".into(),
                deadline_at: f.runner.now() + 100_000,
                state: CallState::Dispatched,
                outcome: None,
                provider_key: call_key.into(),
                dispatches: 1,
                withdrawal: None,
                pre_tool: None,
            }
        )
        .unwrap());
    let ended = end_through(&f, false).await;
    assert_eq!(ended, vec![turn.run_id.clone()]);
    let ended = run(&f, &turn.run_id);
    assert_eq!(ended.state, "interrupted");
    assert_eq!(ended.reason.as_deref(), Some(RUNNER_SHUTDOWN));
    f.host.stop_turn(&f.host.only());
    let moved = stored_send(&f, "steer");
    assert_ne!(moved.run_id, turn.run_id);
    assert_eq!(moved.delivery, "queue");
    assert!(moved.delivery_id.ends_with(":withdrawn:start"));
    assert_eq!(moved.prompt.as_deref(), Some("parked steer"));
    let own = run(&f, &moved.run_id);
    assert_eq!(
        (own.state.as_str(), own.send_id.as_str()),
        ("pending", moved.send_id.as_str())
    );
    assert!(!run(&f, &turn.run_id).steers.contains(&moved.send_id));
    assert_eq!(held_by_host(&f, "parked steer"), (0, 0));

    f.observe(&key()).await;
    f.host.answer(&f.host.only(), "steer answered");
    f.observe(&key()).await;
    assert_eq!(held_by_host(&f, "parked steer"), (1, 0));
    let answer = status(&f, "steer").await;
    assert_eq!(answer["delivered"]["as"], "turn", "{answer}");
    assert_eq!(answer["run_id"], json!(moved.run_id), "{answer}");
    assert_eq!(run(&f, &moved.run_id).state, "completed");
    f.observe(&key()).await;
    assert_eq!(held_by_host(&f, "parked steer"), (1, 0), "delivered twice");
}

/// Ending a held host's runs visits every session it held. A session with nothing in
/// flight is passed over without decoding its finished runs or reading its settled
/// receipts: a session that has run for months holds thousands of each, and reading them
/// all held the store writer for up to a second per session when the shared server was
/// replaced. A finished run whose record can't be decoded proves the first (decoding it
/// would fail the pass); the ledger's count of receipt reads proves the second.
#[tokio::test]
async fn held_ends_pass_over_a_session_with_nothing_in_flight_without_decoding_its_history() {
    let f = held_fixture();
    f.call(&owner(), "session.send", send("done prompt", "done"))
        .await
        .unwrap();
    f.handover_finished(&key()).await;
    f.observe(&key()).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&key()).await;
    let finished = stored_send(&f, "done");
    assert_eq!(run(&f, &finished.run_id).state, "completed");
    let conn = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
    conn.execute(
        "UPDATE harness_runner_run SET record='not a run record' WHERE session_ref=?1",
        [key()],
    )
    .unwrap();
    thalamus_harness::test_support::take_ledger_receipt_reads();

    let ended = end_through(&f, false).await;

    assert!(ended.is_empty(), "{ended:?}");
    assert_eq!(
        thalamus_harness::test_support::take_ledger_receipt_reads(),
        0
    );
}
