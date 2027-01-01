//! Messages that can't start a turn, waiting in a chat that moves: they don't keep it from
//! moving, stay readable and retractable while it is frozen, and end when it leaves.
use super::*;
use crate::runner::request_rides::RequestCarrier;
use crate::runner::RunRecord;

const STATUS: &str = "session.send_status";
const RETRACT: &str = "session.retract";

/// Send `prompt` as the coordinator relays a worker's notice, with the delivery list `modes`,
/// and answer its submission. The harness of these tests takes no prompt, so the message can
/// only wait.
async fn wait_with(rig: &Rig, id: &str, modes: Value, expires_at_ms: Option<u64>) -> String {
    let mut params = json!({"prompt": format!("{id} finished"), "send_id": id, "notice": true,
        "delivery": modes});
    if let Some(at) = expires_at_ms {
        params["expires_at_ms"] = json!(at);
    }
    let answer = dispatch(&rig.runner, &owner_of(rig), "session.send", params)
        .await
        .unwrap();
    assert_eq!(answer["state"], "pending", "{answer}");
    answer["submission_id"].as_str().unwrap().to_owned()
}

/// A note that rides on a turn and can't start one.
async fn note(rig: &Rig, id: &str) -> String {
    wait_with(rig, id, json!(["tool_result", "steer"]), None).await
}

async fn status(rig: &Rig, id: &str) -> Value {
    dispatch(
        &rig.runner,
        &owner_of(rig),
        STATUS,
        json!({ "send_id": id }),
    )
    .await
    .unwrap()
}

async fn retract(rig: &Rig, submission: &str) -> Result<Value, Refusal> {
    let params = json!({ "submission_id": submission });
    dispatch(&rig.runner, &owner_of(rig), RETRACT, params).await
}

/// Ask for move `one` under `key` until its answer isn't about sealing or numbering any more.
async fn ask(rig: &Rig, key: &str) -> Value {
    let request = freeze_request("one", key, CLAUDE_CODE, None);
    for _ in 0..200 {
        match call(&rig.runner, &owner_of(rig), FREEZE, request.clone()).await {
            Ok(answer) if answer.get("sealing").is_none() => return answer,
            Ok(_) => {}
            Err(refused) => assert_eq!(refused.code, "transient", "{refused:?}"),
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    panic!("the chat is never sealed");
}

async fn abort(rig: &Rig) {
    let request = json!({"move_id": "one", "request_key": "abort"});
    let answer = call(&rig.runner, &owner_of(rig), ABORT, request).await;
    assert_eq!(answer.unwrap(), json!({}));
}

/// Export the frozen chat, import it, start it, and leave it, on a runner of its own each.
/// `between` sees the chat after the import.
async fn go_on(world: &mut World, rig: &mut Rig, frozen: &Value, between: impl AsyncFnOnce(&Rig)) {
    let owner = owner_of(rig);
    let request = export_request("one", frozen);
    let package = call(&rig.runner, &owner, "harness_move.export", request)
        .await
        .unwrap();
    rig.runner = world.runner();
    let route = destination_route(&owner, CLAUDE_CODE, "chat-one");
    let request = import_request("one", CLAUDE_CODE, frozen, &package);
    let imported = call(&rig.runner, &route, "harness_move.import", request)
        .await
        .unwrap();
    between(rig).await;
    start(world, rig, &imported, FirstCut::Translated).await;
    rig.runner = world.runner();
    let leave = json!({"move_id": "one", "request_key": "leave"});
    let left = call(&rig.runner, &owner, "sealed_history.leave", leave).await;
    assert_eq!(left.unwrap(), json!({}));
}

/// The states that the notices about `id` told its sender, oldest first.
fn told(rig: &Rig, id: &str) -> Vec<String> {
    rig.runner
        .move_store_for_test()
        .with_read(|conn| {
            conn.prepare(
                "SELECT json_extract(body,'$.state') FROM harness_fact_outbox
                 WHERE event_name LIKE 'send_state.%' AND json_extract(body,'$.send_id')=?1
                 ORDER BY seq",
            )?
            .query_map([id], |row| row.get(0))?
            .collect()
        })
        .unwrap()
}

/// Start a turn that nobody's message of these tests began, or end it.
fn turn(world: &World, rig: &Rig, runs: bool) {
    let harness = &world.harnesses[rig.shape.harness()];
    harness.busy.store(runs, Ordering::SeqCst);
    let lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    rig.runner
        .store
        .write(&rig.key, |tx| {
            let mut run = tx.runs::<RunRecord>()?.remove(0);
            run.lineage = lineage;
            run.state = if runs { "active" } else { "completed" }.into();
            run.ended_at = (!runs).then_some(1);
            tx.put_run(&run.run_id.clone(), &run)
        })
        .unwrap();
}

/// A model request of the running turn that sends the result of the chat's newest tool call.
async fn model_request(rig: &Rig) {
    let row = {
        let rows = rig.host.rows.lock().unwrap();
        let with_call = rows.iter().rev().find(|row| {
            row["content"]
                .as_array()
                .is_some_and(|items| items.iter().any(|item| item["type"] == "tool"))
        });
        with_call.unwrap().clone()
    };
    let mid = row["id"].as_str().unwrap();
    let items = row["content"].as_array().unwrap();
    let part = items
        .iter()
        .position(|item| item["type"] == "tool")
        .unwrap();
    let carrier = RequestCarrier {
        mid: mid.to_owned(),
        part: part as u32,
        call_key: format!("{mid}/{}", items[part]["id"].as_str().unwrap()),
        result: (mid.to_owned(), part as u32),
    };
    rig.runner
        .land_request_rides_on(&rig.key, None, Some(&carrier))
        .await
        .unwrap();
}

fn stored(rig: &Rig, submission: &str) -> SendRecord {
    rig.runner
        .store
        .read(&rig.key, |tx| tx.send(submission))
        .unwrap()
        .unwrap()
}

fn change(rig: &Rig, submission: &str, change: impl FnOnce(&mut SendRecord)) {
    let mut send = stored(rig, submission);
    change(&mut send);
    rig.runner
        .store
        .write(&rig.key, |tx| tx.put_send(submission, &send))
        .unwrap();
}

/// A chat whose turn has ended.
async fn at_rest() -> (World, Rig) {
    let (world, rig) = usual(Shape::Opencode2).await;
    end_turn(&rig.runner, &rig.key);
    (world, rig)
}

/// Versions that moved a chat by copying it kept such an answer without its sealed part.
#[tokio::test]
async fn a_kept_answer_of_a_move_by_copy_is_not_given_again() {
    let (_world, rig) = at_rest().await;
    ask(&rig, "freeze").await;
    let copied = "UPDATE harness_runner_sealed_reply
        SET reply=json_remove(reply,'$.result.sealed') WHERE request_key='freeze'";
    let changed = rig
        .runner
        .store
        .write(&rig.key, |tx| tx.tx.execute(copied, []));
    assert_eq!(changed.unwrap(), 1);
    let request = freeze_request("one", "freeze", CLAUDE_CODE, None);
    let refused = call(&rig.runner, &owner_of(&rig), FREEZE, request).await;
    assert_eq!(refused.unwrap_err().code, "sealed_history_required");
}

#[tokio::test]
async fn a_waiting_note_stays_behind_and_ends_when_its_chat_leaves() {
    let (mut world, mut rig) = at_rest().await;
    let submission = note(&rig, "note").await;
    let frozen = ask(&rig, "freeze").await;
    assert_eq!(
        (&frozen["idle"], &frozen["queued"]),
        (&json!(true), &json!(1))
    );
    let again = ask(&rig, "freeze").await;
    assert_eq!(again, frozen, "the kept answer");
    assert_eq!(status(&rig, "note").await["state"], "pending");

    let import = async |rig: &Rig| {
        assert_eq!(status(rig, "note").await["state"], "pending");
        let refused = retract(rig, &submission).await.unwrap_err();
        assert_eq!(refused.code, "session_moving");
        assert_eq!(told(rig, "note"), ["pending"]);
    };
    go_on(&mut world, &mut rig, &frozen, import).await;
    for _ in 0..2 {
        assert_eq!(
            status(&rig, "note").await,
            json!({"state": "not_delivered", "reason": "session_moved", "causes":[{
                "code":"message_not_delivered","group":"other","module":"llm-runner","started":"no",
                "values":{"program":{"id":"opencode2"}}
            }]})
        );
        rig.runner = world.runner();
    }
    assert_eq!(told(&rig, "note"), ["pending", "not_delivered"]);
}

#[tokio::test]
async fn a_note_retracted_while_the_chat_is_frozen_is_gone_when_it_leaves() {
    let (mut world, mut rig) = at_rest().await;
    let submission = note(&rig, "note").await;
    let first = ask(&rig, "first").await;
    assert_eq!(
        (&first["idle"], &first["queued"]),
        (&json!(true), &json!(1))
    );
    assert_eq!(retract(&rig, &submission).await.unwrap(), "retracted");
    let frozen = ask(&rig, "second").await;
    assert_eq!(
        (&frozen["idle"], &frozen["queued"]),
        (&json!(true), &json!(0))
    );

    go_on(&mut world, &mut rig, &frozen, async |_: &Rig| {}).await;
    let refused = dispatch(
        &rig.runner,
        &owner_of(&rig),
        STATUS,
        json!({"send_id": "note"}),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, "send_retracted");
    assert_eq!(told(&rig, "note"), ["pending", "retracted"]);
}

/// Also a turn that the harness starts by itself takes no note between the answer that the
/// chat is idle and the abort.
#[tokio::test]
async fn a_note_waits_out_a_frozen_chat_and_rides_after_the_abort() {
    let (world, rig) = at_rest().await;
    let submission = note(&rig, "note").await;
    assert_eq!(ask(&rig, "freeze").await["idle"], true);

    turn(&world, &rig, true);
    rig.runner.observe(&rig.key).await;
    model_request(&rig).await;
    let promoted = dispatch(
        &rig.runner,
        &owner_of(&rig),
        "session.promote",
        json!({"send_id": "note", "request_id": "now"}),
    )
    .await
    .unwrap_err();
    assert_eq!(promoted.code, "session_moving");
    let waiting = stored(&rig, &submission);
    assert!(waiting.delivery.is_empty() && waiting.prompt.is_some());
    assert_eq!(status(&rig, "note").await["state"], "pending");
    turn(&world, &rig, false);

    abort(&rig).await;
    assert_eq!(status(&rig, "note").await["state"], "pending");
    turn(&world, &rig, true);
    model_request(&rig).await;
    assert_eq!(status(&rig, "note").await["delivered"]["as"], "step");
}

/// The chat is held from its first freeze on, but the turn that runs still takes the note.
#[tokio::test]
async fn a_note_lands_on_the_turn_that_the_freeze_waits_for() {
    let (world, rig) = at_rest().await;
    // Not `steer`, which these tests' harness would have to take from the runner.
    wait_with(&rig, "note", json!(["tool_result"]), None).await;
    turn(&world, &rig, true);
    let running = ask(&rig, "freeze").await;
    assert_eq!(
        (&running["idle"], &running["queued"]),
        (&json!(false), &json!(1))
    );
    model_request(&rig).await;
    turn(&world, &rig, false);
    let frozen = ask(&rig, "freeze").await;
    assert_eq!(
        (&frozen["idle"], &frozen["queued"]),
        (&json!(true), &json!(0))
    );
    assert_eq!(status(&rig, "note").await["delivered"]["as"], "step");
}

#[tokio::test]
async fn a_message_that_can_start_a_turn_holds_the_chat() {
    let (world, rig) = at_rest().await;
    turn(&world, &rig, true);
    wait_with(&rig, "note", json!(["idle_start"]), None).await;
    turn(&world, &rig, false);
    let answer = ask(&rig, "freeze").await;
    assert_eq!(answer, json!({"idle": false, "queued": 1}));
    let blocker = rig
        .runner
        .test_hold_move_source(&owner_of(&rig))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(blocker["code"], "send_queued");
}

/// A note that was given to the harness's plugin, or whose outcome is awaited, holds the chat,
/// and so does one that the person asked for now.
#[tokio::test]
async fn a_note_on_its_way_holds_the_chat() {
    type Change = fn(&mut SendRecord);
    let doubtful: Change = |send| send.reconcile_deadline_ms = Some(u64::MAX >> 1);
    let staged: Change = |send| send.ordered.as_mut().unwrap().staged = true;
    let promoted: Change = |send| send.ordered.as_mut().unwrap().promoted = true;
    for (case, alter) in [
        ("doubtful", doubtful),
        ("staged", staged),
        ("promoted", promoted),
    ] {
        let (_world, rig) = at_rest().await;
        let submission = note(&rig, "note").await;
        change(&rig, &submission, alter);
        assert_eq!(ask(&rig, "freeze").await["idle"], false, "{case}");
    }
}

/// A note that the harness was handed for a turn holds the chat until that is known to have
/// failed, also when it went back to the queue since.
#[tokio::test]
async fn a_note_that_the_harness_may_have_holds_the_chat() {
    use thalamus_harness::contract::{DeliveryClass, DeliveryId, DeliveryOrigin};
    use thalamus_harness::ledger::{
        DeliveryCaller, HoldLimit, Ledger, NotSentReason, ReceiptState, Timestamp,
    };
    for requeued in [false, true] {
        let (world, rig) = at_rest().await;
        let submission = note(&rig, "note").await;
        let attempt = DeliveryId(stored(&rig, &submission).delivery_id);
        let mut ledger = Ledger::open(world.store.clone(), HoldLimit(60_000)).unwrap();
        let request = DeliveryRequest {
            delivery_id: attempt.clone(),
            session: SessionId("native-source".into()),
            class: DeliveryClass::Steer,
            origin: DeliveryOrigin::SystemNotice,
            text: "note finished".into(),
            text_sha256: None,
            template: None,
            caller: DeliveryCaller::Core,
            hold_limit: None,
            model: None,
        };
        ledger.accept(request, Timestamp(1)).unwrap();
        let handed = ReceiptState::HandedToHost;
        ledger.transition(&attempt, handed, Timestamp(2)).unwrap();
        change(&rig, &submission, |send| {
            let order = send.ordered.as_mut().unwrap();
            if requeued {
                order.requeued = 1;
                send.delivery_id = send.delivery_id.replace(":start", ":r1:start");
            } else {
                order.staged = true;
                send.delivery = "steer".into();
            }
        });
        assert_eq!(ask(&rig, "freeze").await["idle"], false, "{requeued}");
        let unknown = ReceiptState::OutcomeUnknown;
        ledger.transition(&attempt, unknown, Timestamp(2)).unwrap();
        assert_eq!(ask(&rig, "freeze").await["idle"], false, "{requeued}");
        if requeued {
            let settled = ReceiptState::NotSent {
                reason: NotSentReason::HostExitedBeforeLanding,
            };
            ledger.transition(&attempt, settled, Timestamp(3)).unwrap();
            assert_eq!(ask(&rig, "freeze").await["idle"], true);
        }
    }
}

#[tokio::test]
async fn a_freeze_without_sealed_history_refuses_without_holding_a_note() {
    let (_world, rig) = at_rest().await;
    note(&rig, "note").await;
    let owner = owner_of(&rig);
    for params in [json!({}), json!({"move_id":"old", "request_key":"old"})] {
        let refused = call(&rig.runner, &owner, FREEZE, params).await.unwrap_err();
        assert_eq!(refused.code, "sealed_history_required");
        rig.runner.check_move_intake(&rig.key).unwrap();
    }
    assert_eq!(ask(&rig, "freeze").await["idle"], true);
}

#[tokio::test]
async fn a_note_expires_in_a_frozen_chat() {
    let (world, rig) = at_rest().await;
    let soon = rig.runner.now() + 100_000;
    let modes = json!(["tool_result", "steer"]);
    wait_with(&rig, "note", modes.clone(), Some(soon)).await;
    assert_eq!(ask(&rig, "first").await["queued"], 1);
    world.clock.fetch_add(200_000, Ordering::SeqCst);
    rig.runner.observe(&rig.key).await;
    let expired = json!({"state":"expired","causes":[{
        "code":"message_expired","group":"other","module":"llm-runner","started":"no"
    }]});
    assert_eq!(status(&rig, "note").await, expired);
    assert_eq!(ask(&rig, "second").await["queued"], 0);
    abort(&rig).await;

    // Nothing writes the chat from its import on, so this one expires as the chat leaves. The
    // start reads the computer's clock, which is far past the clock of these tests.
    let (mut world, mut rig) = at_rest().await;
    let later = rig.runner.now() + 100_000;
    wait_with(&rig, "late", modes, Some(later)).await;
    let frozen = ask(&rig, "freeze").await;
    go_on(&mut world, &mut rig, &frozen, async |_: &Rig| {}).await;
    assert_eq!(status(&rig, "late").await, expired);
    assert_eq!(told(&rig, "late"), ["pending", "expired"]);
}

/// A restart wait may go on during the switch. An account or spending pause is
/// reported to the coordinator so it can stop the run and request the freeze again.
#[tokio::test]
async fn freeze_names_spending_and_account_pauses_but_not_restart_waits() {
    let (world, rig) = at_rest().await;
    turn(&world, &rig, true);
    for (kind, paused) in [
        ("restart", None),
        ("spend", Some("spend_limit")),
        ("plan", Some("account_limit")),
    ] {
        rig.runner
            .store
            .write(&rig.key, |tx| {
                let mut run = tx.runs::<RunRecord>()?.remove(0);
                let waits = if kind == "plan" {
                    json!({"through":null,"cuts":0,"since_ms":1,"plan": {
                        "error":{"provider_code":"account_limit_exhausted"},"since_ms":1,
                        "last_try_ms":1,"tries":0,"proved_blocked":false,"going_on":false
                    }})
                } else {
                    json!({"through": null, "cuts": 0, "kind": kind, "since_ms": 1})
                };
                run.restart = Some(serde_json::from_value(waits).unwrap());
                tx.put_run(&run.run_id.clone(), &run)
            })
            .unwrap();
        let answer = ask(&rig, kind).await;
        assert_eq!(answer["idle"], false, "{kind}");
        assert_eq!(
            answer.get("paused").and_then(Value::as_str),
            paused,
            "{kind}"
        );
    }
}
