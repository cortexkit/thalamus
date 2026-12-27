use super::super::stand_in::{fixture, owner, Fixture};
use super::super::tests::send;
use super::*;
use crate::runner::store::tool_call_records::{CallState, ToolCallRecord};
use crate::runner::SendState;
use serde_json::Value;
use std::sync::atomic::Ordering;

const WAITING: &str = "the message that waited in line";

fn key() -> String {
    owner().session_ref().unwrap()
}

/// How often the host was given the message `text`.
fn handed(f: &Fixture, text: &str) -> usize {
    let sessions = f.host.sessions.lock().unwrap();
    sessions
        .values()
        .flat_map(|session| &session.rows)
        .filter(|row| row["type"] == "user" && row.to_string().contains(text))
        .count()
}

/// A chat whose first message is being answered, with a second one waiting for that. The
/// host then finishes the answer, which the runner hasn't seen yet.
async fn one_running_and_one_waiting() -> Fixture {
    let f = fixture();
    f.runner.set_resume_after_restart(true);
    for (text, id) in [("hello", "first"), (WAITING, "second")] {
        f.call(&owner(), "session.send", send(text, id))
            .await
            .unwrap();
        f.handover_finished(&key()).await;
        f.observe(&key()).await;
    }
    assert_eq!(handed(&f, WAITING), 0);
    f
}

/// The start of a module on this store: every host is gone, and the watcher runs for a while.
async fn start(f: &mut Fixture, power_loss: bool) {
    f.host.forget();
    if power_loss {
        let numbers = crate::high_water::test_power_loss(&f.store);
        f.restart();
        crate::high_water::runner_state::settle_lost_sessions(
            &f.store,
            &numbers,
            &mut crate::high_water::Transition(&f.runner),
        )
        .unwrap();
    } else {
        f.restart();
    }
    f.runner.set_resume_after_restart(true);
    f.runner.recover().await.unwrap();
    for _ in 0..5 {
        f.clock.fetch_add(1_000, Ordering::SeqCst);
        f.runner.sweep().await;
        f.observe(&key()).await;
    }
}

async fn status(f: &Fixture, id: &str) -> Value {
    f.call(&owner(), "session.send_status", json!({"send_id": id}))
        .await
        .unwrap()
}

fn runs(f: &Fixture) -> Vec<RunRecord> {
    let store = &f.runner.store;
    store.read(&key(), |tx| tx.run_summaries()).unwrap()
}

fn sql(f: &Fixture, statement: &str) {
    f.store
        .with_conn_fenced(|tx| tx.execute(statement, []))
        .unwrap();
}

/// What waits in line is right after an ordinary start and after a power loss: the store is
/// this computer's own from a moment ago.
#[tokio::test(start_paused = true)]
async fn a_waiting_message_is_sent_after_an_ordinary_start_and_after_a_power_loss() {
    for power_loss in [false, true] {
        let mut f = one_running_and_one_waiting().await;
        f.host.answer(&f.host.only(), "done");
        start(&mut f, power_loss).await;
        assert_eq!(handed(&f, WAITING), 1, "power loss: {power_loss}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_waiting_message_and_an_open_run_end_after_a_restore_from_the_backup() {
    let mut f = one_running_and_one_waiting().await;
    assert_eq!(end_open_work(&f.store, 7).unwrap(), 1);
    let offers = f.host.restart_offers.load(Ordering::SeqCst);
    start(&mut f, true).await;
    assert_eq!(handed(&f, WAITING), 0);
    assert_eq!(f.host.restart_offers.load(Ordering::SeqCst), offers);
    for run in runs(&f) {
        assert_eq!(run.state, "interrupted", "{run:?}");
        assert_eq!(run.reason.as_deref(), Some("runner_crash"));
        assert_eq!(run.ended_at, Some(7));
    }
    let waited = status(&f, "second").await;
    assert_eq!(waited["delivered"], json!({"as": "unknown"}), "{waited}");
    assert_eq!(waited["state"], "finished");
    // The first one was in the chat already when the copy was taken.
    assert_eq!(status(&f, "first").await["delivered"]["as"], "turn");
    // The words are kept, and asking again under the same id doesn't send them.
    let kept: SendRecord = f
        .runner
        .store
        .read(&key(), |tx| {
            tx.send(&json!(["prefrontal-core", "second"]).to_string())
        })
        .unwrap()
        .unwrap();
    assert_eq!(kept.prompt.as_deref(), Some(WAITING));
    f.call(&owner(), "session.send", send(WAITING, "second"))
        .await
        .unwrap();
    f.handover_finished(&key()).await;
    f.observe(&key()).await;
    assert_eq!(handed(&f, WAITING), 0);

    f.call(&owner(), "session.send", send("a new message", "third"))
        .await
        .unwrap();
    f.handover_finished(&key()).await;
    f.observe(&key()).await;
    assert_eq!(handed(&f, "a new message"), 1);
    assert_eq!(status(&f, "third").await["state"], "active");
}

/// A run whose step was cut off by a stop of the module waits to be resumed.
#[tokio::test(start_paused = true)]
async fn a_cut_run_is_not_resumed_after_a_restore_from_the_backup() {
    for restored in [false, true] {
        let mut f = fixture();
        f.runner.set_resume_after_restart(true);
        f.call(&owner(), "session.send", send("hello", "first"))
            .await
            .unwrap();
        f.handover_finished(&key()).await;
        f.observe(&key()).await;
        f.runner
            .seal_session_restart(&key(), "runner_shutdown")
            .await
            .unwrap();
        assert!(f.runner.waits_for_restart(&key()).unwrap());
        if restored {
            assert_eq!(end_open_work(&f.store, 7).unwrap(), 1);
        }
        start(&mut f, true).await;
        let offers = f.host.restart_offers.load(Ordering::SeqCst);
        assert_eq!(offers > 0, !restored, "{offers} offers");
        if restored {
            assert_eq!(runs(&f)[0].state, "interrupted");
        }
    }
}

/// A run that somebody asked to stop ends as asked, and so does one that waited for a yes to
/// spend more.
#[tokio::test]
async fn a_run_that_was_to_stop_or_waited_for_a_spending_limit_ends_cancelled() {
    for change in [
        "'$.cancel_requested',json('true')",
        "'$.restart',json('{\"through\":null,\"cuts\":0,\"kind\":\"spend\",\"since_ms\":1}')",
    ] {
        let f = one_running_and_one_waiting().await;
        sql(
            &f,
            &format!(
                "UPDATE harness_runner_run SET record=json_set(record,{change}),
                 summary=json_set(summary,{change}) WHERE json_extract(summary,'$.state')='active'"
            ),
        );
        end_open_work(&f.store, 7).unwrap();
        let run = &runs(&f)[0];
        assert_eq!((run.state.as_str(), &run.reason), ("cancelled", &None));
        assert!(!run.is_spend_paused());
    }
}

fn call_record(key: &str, call: &str) -> ToolCallRecord {
    ToolCallRecord {
        tool_route: None,
        call_key: key.into(),
        tool_call_id: call.into(),
        incarnation: "before".into(),
        provider: "aft".into(),
        tool: "read".into(),
        schema_pin: "pin".into(),
        args_digest: "digest".into(),
        args: Some(json!({"filePath": "/x"})),
        execution_mode: Some("pure".into()),
        scope: "{}".into(),
        deadline_at: u64::MAX / 2,
        state: CallState::Dispatched,
        outcome: None,
        provider_key: key.into(),
        dispatches: 1,
        withdrawal: None,
        pre_tool: None,
    }
}

fn receipt(f: &Fixture, id: &str) -> ReceiptState {
    let ledger = f.ledger.lock().unwrap();
    let receipt = ledger.record(&DeliveryId(id.into())).unwrap();
    receipt.unwrap().state
}

/// Every state in which a copy can hold the receipt of a message that isn't delivered.
#[tokio::test]
async fn a_receipt_that_says_nothing_final_gets_an_unknown_outcome() {
    for handed_over in [false, true] {
        let f = one_running_and_one_waiting().await;
        let reader = &f.runner.store;
        let (session, waiting) = reader
            .read(&key(), |tx| {
                let sends = tx.unsettled_sends::<SendRecord>()?;
                let waiting = sends.into_iter().find(|send| send.prompt.is_some());
                Ok((tx.session()?.unwrap(), waiting.unwrap()))
            })
            .unwrap();
        let request = f.runner.delivery_request(&session, &waiting, WAITING);
        {
            let mut ledger = f.ledger.lock().unwrap();
            ledger.accept(request.unwrap(), Timestamp(1)).unwrap();
            let id = DeliveryId(waiting.delivery_id.clone());
            if handed_over {
                ledger
                    .transition(&id, ReceiptState::HandedToHost, Timestamp(2))
                    .unwrap();
            }
        }
        end_open_work(&f.store, 7).unwrap();
        assert_eq!(
            receipt(&f, &waiting.delivery_id),
            ReceiptState::OutcomeUnknown
        );
        assert_eq!(
            status(&f, "second").await["delivered"],
            json!({"as": "unknown"})
        );
    }
}

/// Calls to tools, a result that a provider still owes, a person's commands and a side
/// question: all of them end, and nothing of them is sent, waited for or asked again.
#[tokio::test]
async fn calls_commands_and_side_questions_end_too() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    f.handover_finished(&key()).await;
    f.observe(&key()).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&key()).await;
    let command = |id: &str, change: Value| {
        let mut record = json!({"invocation_id": id, "call_key": format!("uc_{id}"),
            "provider": "aft", "first": null, "latest": null, "forwarded": false,
            "progress": [], "seen": [], "started_ms": 1, "next_pull_ms": 1, "terminal_ms": null});
        for (member, value) in change.as_object().unwrap() {
            record[member] = value.clone();
        }
        serde_json::from_value::<user_commands::Invocation>(record).unwrap()
    };
    let accepted = json!({"state": "accepted", "text": "Working on it.", "job": "j"});
    f.runner
        .store
        .write(&key(), |tx| {
            for (key, call) in [("m/read", "read"), ("m/held", "held"), ("m/owed", "owed")] {
                assert!(tx.record_tool_call(&call_record(key, call), 1)?);
            }
            let incarnation = call_record("m/held", "held").incarnation;
            assert!(tx.tool_call_held("m/held", &incarnation, 1, None, 1)?);
            tx.put_user_command(&command("unsent", json!({})))?;
            tx.put_user_command(&command("sent", json!({"forwarded": true})))?;
            tx.put_user_command(&command(
                "accepted",
                json!({"forwarded": true, "first": accepted, "latest": accepted}),
            ))?;
            tx.put_fork(
                "fork_1",
                "child",
                &json!({"fork_id": "fork_1", "session_ref": key()}),
            )?;
            tx.put_fork_ask(
                "fork_1",
                "ask",
                &json!({"question": "?", "attempts": 1, "flight": {"attempt": 1}}),
            )
        })
        .unwrap();
    sql(
        &f,
        "INSERT INTO harness_runner_yielded_call
         SELECT session_ref,call_key,provider,provider_key,'c',tool,scope,1,NULL
         FROM harness_runner_tool_call WHERE call_key='m/owed'",
    );
    let owed = |f: &Fixture| {
        f.store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM harness_runner_yielded_call WHERE noticed_at IS NULL",
                    [],
                    |row| row.get::<_, i64>(0),
                )
            })
            .unwrap()
    };
    assert_eq!(owed(&f), 1);

    assert_eq!(end_open_work(&f.store, 7).unwrap(), 1);
    assert_eq!(owed(&f), 0);
    f.runner
        .store
        .read(&key(), |tx| {
            for key in ["m/read", "m/held", "m/owed"] {
                let call = tx.tool_call_record(key)?.unwrap();
                assert_eq!(call.state, CallState::Unknown, "{key}");
                assert_eq!(call.args, None, "{key}: nothing is left to send again");
            }
            for id in ["unsent", "sent", "accepted"] {
                let command: user_commands::Invocation = tx.user_command(id)?.unwrap();
                assert_eq!(command.terminal_ms, Some(7), "{id}");
            }
            let ask: Value = tx.fork_ask("fork_1", "ask")?.unwrap();
            assert_eq!(ask, json!({"question": "?", "attempts": 1}));
            Ok(())
        })
        .unwrap();
    for id in ["unsent", "sent", "accepted"] {
        let answer = f
            .call(
                &owner(),
                "session.user_command_status",
                json!({"call_key": format!("uc_{id}")}),
            )
            .await
            .unwrap();
        assert_eq!(answer["state"], "outcome_unknown", "{id}: {answer}");
        assert!(answer["text"].as_str().unwrap().contains("may have run"));
    }
}

fn events(f: &Fixture) -> i64 {
    f.store
        .with_read(|conn| {
            conn.query_row("SELECT count(*) FROM harness_runner_event", [], |row| {
                row.get(0)
            })
        })
        .unwrap()
}

/// A stop in between leaves the marker of the restore, so the next start does this again.
#[tokio::test]
async fn a_repeated_call_changes_nothing() {
    let f = one_running_and_one_waiting().await;
    end_open_work(&f.store, 7).unwrap();
    let (before, told) = (serde_json::to_value(runs(&f)).unwrap(), events(&f));
    assert_eq!(end_open_work(&f.store, 8).unwrap(), 0);
    assert_eq!(serde_json::to_value(runs(&f)).unwrap(), before);
    assert_eq!(events(&f), told);
}

/// The rows of a session that is over refuse every write, which would stop each start.
#[tokio::test]
async fn a_session_that_is_over_is_left_alone() {
    let f = one_running_and_one_waiting().await;
    sql(
        &f,
        "INSERT OR REPLACE INTO runner_retention SELECT session_ref,1,1 FROM harness_runner_session",
    );
    assert_eq!(end_open_work(&f.store, 7).unwrap(), 0);
}

/// A move that had frozen the chat when the copy was taken may be given up later.
#[tokio::test]
async fn a_frozen_chat_ends_its_work_and_stays_frozen() {
    const CUT: &str = "0123456789abcdef0123456789abcdef";
    let f = one_running_and_one_waiting().await;
    f.store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO runner_move_cut VALUES (?1, '[]', 'prepared')",
                [CUT],
            )?;
            tx.execute(
                "INSERT INTO runner_move_freeze VALUES (?1, ?2, 's1', 'native')",
                [key().as_str(), CUT],
            )?;
            crate::agent_data::fences::install(tx, CUT)
        })
        .unwrap();
    let write = || {
        f.store
            .with_conn_fenced(|tx| tx.execute("DELETE FROM harness_runner_send", []))
    };
    write().unwrap_err();
    assert_eq!(end_open_work(&f.store, 7).unwrap(), 1);
    assert!(runs(&f).iter().all(RunRecord::terminal));
    write().unwrap_err();
}

/// The store of a person with years of chats: only what is open is read.
#[tokio::test]
async fn only_open_work_is_looked_for() {
    let f = one_running_and_one_waiting().await;
    let plan: Vec<String> = f
        .store
        .with_read(|conn| {
            conn.prepare(&format!("EXPLAIN QUERY PLAN {WITH_OPEN_WORK}"))?
                .query_map(["[]"], |row| row.get(3))?
                .collect()
        })
        .unwrap();
    for table in ["run", "send", "tool_call", "yielded_call", "user_command"] {
        let table = format!("harness_runner_{table} ");
        assert!(
            plan.iter()
                .filter(|step| step.contains(&table))
                .all(|step| step.contains("INDEX")),
            "{plan:#?}"
        );
    }
    assert!(!plan
        .iter()
        .any(|step| step.contains("harness_runner_session")));
    // A message that was withdrawn isn't open.
    f.call(
        &owner(),
        "session.retract",
        json!({"submission_id": json!(["prefrontal-core", "second"]).to_string()}),
    )
    .await
    .unwrap();
    end_open_work(&f.store, 7).unwrap();
    let sends: Vec<SendRecord> = f.runner.store.read(&key(), |tx| tx.sends()).unwrap();
    assert_eq!(sends[1].state, SendState::Retracted);
    assert!(sends[1].delivered.is_none());
}

/// An event that waited for the bus when the copy was made has long been sent by the computer
/// that the copy is from. Told again, it could start somebody's automation.
#[tokio::test]
async fn an_event_that_waited_in_the_copy_is_not_told_again() {
    let f = one_running_and_one_waiting().await;
    sql(
        &f,
        "INSERT INTO harness_event_body(event_key,event_name,body,digest,session_ref,retained_at)
         VALUES ('waiting','idle','{}','digest','ref',1)",
    );
    let untold = "SELECT count(*) FROM harness_event_body WHERE event_key='waiting' AND published_at IS NULL";
    let count = || -> i64 {
        let read = f
            .store
            .with_read(|conn| conn.query_row(untold, [], |row| row.get(0)));
        read.unwrap()
    };
    assert_eq!(count(), 1);
    end_open_work(&f.store, 7).unwrap();
    assert_eq!(count(), 0);
}
