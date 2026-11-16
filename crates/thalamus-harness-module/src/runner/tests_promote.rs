//! `session.promote` (llm-runner `send_promote`, §9.24) on the OpenCode 2 stand-in host:
//! a queued delivery-list send joins the running turn as a steer, and every other send
//! is answered as the contract says for its state, durably and without sending twice.
use super::{fixture, owner, send, Fixture};
use crate::runner::{stand_in::binding_as, RunRecord, SendRecord, SendState};
use serde_json::{json, Value};
use std::sync::atomic::Ordering;

fn reference() -> String {
    owner().session_ref().unwrap()
}

/// A turn running on the host, as the owner's first send starts it. Answers its run id.
async fn running(f: &Fixture) -> Value {
    let started = f
        .call(&owner(), "session.send", send("The running turn", "running"))
        .await
        .unwrap();
    f.observe(&reference()).await;
    let status = f
        .call(&owner(), "run.status", json!({"run_id": started["run_id"]}))
        .await
        .unwrap();
    assert_eq!(status["state"], "active", "{status}");
    started["run_id"].clone()
}

/// The owner's send `send_id` saying `text`, queued for the next turn as the apps queue a
/// person's message (`delivery: ["idle_start"]`), with `extra` members merged in.
async fn queued(f: &Fixture, send_id: &str, text: &str, extra: Value) -> Value {
    let mut params = send(text, send_id);
    params["delivery"] = json!(["idle_start"]);
    for (key, value) in extra.as_object().unwrap() {
        params[key] = value.clone();
    }
    let reply = f.call(&owner(), "session.send", params).await.unwrap();
    assert_eq!(reply["state"], "pending", "{reply}");
    reply
}

async fn promote(f: &Fixture, send_id: &str, request_id: &str) -> Value {
    f.call(
        &owner(),
        "session.promote",
        json!({"send_id": send_id, "request_id": request_id}),
    )
    .await
    .unwrap()
}

async fn status(f: &Fixture, send_id: &str) -> Value {
    f.call(&owner(), "session.send_status", json!({"send_id": send_id}))
        .await
        .unwrap()
}

/// How many user messages on the host say `text`.
fn user_rows_saying(f: &Fixture, text: &str) -> usize {
    f.host.session(|s| {
        s.rows
            .iter()
            .filter(|row| row["type"] == "user" && row["text"] == text)
            .count()
    })
}

fn stored_send(f: &Fixture, send_id: &str) -> SendRecord {
    let key = json!(["prefrontal-core", send_id]).to_string();
    f.runner
        .store
        .read(&reference(), |tx| tx.send(&key))
        .unwrap()
        .unwrap()
}

/// A queued send promoted during a run goes to the host as a steer of that run at once,
/// without waiting for the turn to end, and settles as an ordinary steer of that run
/// does. A repeat of the same request answers the first answer without acting again,
/// also after a restart; a new request id decides again on the send's receipt; the same
/// request id for another send is refused `request_id_reuse` naming `send_id`.
#[tokio::test]
async fn a_promoted_send_joins_the_running_turn_once() {
    let mut f = fixture();
    f.host.delivered_steers.store(true, Ordering::SeqCst);
    let run_id = running(&f).await;
    queued(&f, "queued", "Send this now", json!({})).await;
    assert_eq!(user_rows_saying(&f, "Send this now"), 0);

    let promoted = promote(&f, "queued", "promote-1").await;
    assert_eq!(promoted, json!({"outcome": "promoted"}));
    // The host had it as a steer before the answer, without the turn ending.
    assert_eq!(user_rows_saying(&f, "Send this now"), 1);
    assert!(f.host.session(|s| s.busy));
    // Until a step carries it, the steer's submission is still pending (§9.7).
    f.observe(&reference()).await;
    assert_eq!(status(&f, "queued").await["state"], "pending");
    // An ordinary steer sent now, beside it, for comparison.
    let mut steer = send("An ordinary steer", "steer");
    steer["delivery"] = json!(["steer"]);
    f.call(&owner(), "session.send", steer).await.unwrap();
    assert_eq!(user_rows_saying(&f, "An ordinary steer"), 1);
    f.host.answer(&f.host.only(), "Done, with your message");
    f.observe(&reference()).await;
    f.observe(&reference()).await;
    // The promoted send settles exactly as the ordinary steer of the same run does. The
    // stand-in reports no model steps, so neither is proven a step here; the real hosts'
    // tests prove that.
    let landed = status(&f, "queued").await;
    let ordinary = status(&f, "steer").await;
    assert_eq!(landed["run_id"], run_id, "{landed}");
    assert_eq!(ordinary["run_id"], run_id, "{ordinary}");
    assert_eq!(landed["state"], ordinary["state"], "{landed} {ordinary}");
    assert_eq!(landed["delivered"]["as"], ordinary["delivered"]["as"], "{landed} {ordinary}");
    let run: RunRecord = f
        .runner
        .store
        .read(&reference(), |tx| tx.run(run_id.as_str().unwrap()))
        .unwrap()
        .unwrap();
    assert!(
        run.steers.contains(&json!(["prefrontal-core", "queued"]).to_string()),
        "{:?}",
        run.steers
    );

    // The same request again: the first answer, and nothing more reaches the host.
    let ticks = *f.host.next.lock().unwrap();
    assert_eq!(promote(&f, "queued", "promote-1").await, promoted);
    assert_eq!(*f.host.next.lock().unwrap(), ticks, "a repeat acted again");
    assert_eq!(user_rows_saying(&f, "Send this now"), 1);
    // A new request decides again, on the send's receipt now: a delivered send is
    // `delivered`; one whose delivery can't be confirmed is `not_queued`, which confirms
    // nothing and tells the caller to follow that receipt.
    let again = if landed["delivered"]["as"] == "unknown" {
        json!({"outcome": "not_queued"})
    } else {
        json!({"outcome": "delivered"})
    };
    assert_eq!(promote(&f, "queued", "promote-2").await, again);
    let reused = f
        .call(
            &owner(),
            "session.promote",
            json!({"send_id": "running", "request_id": "promote-1"}),
        )
        .await
        .unwrap_err();
    assert_eq!(reused.code, "request_id_reuse", "{reused:?}");
    assert_eq!(reused.detail, Some(json!({"field": "send_id"})));
    // The first answer outlives the module.
    f.restart();
    assert_eq!(promote(&f, "queued", "promote-1").await, promoted);
    assert_eq!(user_rows_saying(&f, "Send this now"), 1);
}

/// With no run active the send stays queued, answered `not_promoted` with
/// `no_active_run`, and starts the next turn as it would have anyway.
#[tokio::test]
async fn a_send_promoted_with_no_run_active_stays_queued_for_the_next_turn() {
    let f = fixture();
    let run_id = running(&f).await;
    queued(&f, "queued", "Later words", json!({})).await;
    // The run's end is recorded while the host still works, so the send has nothing
    // to join and nothing has started it yet.
    let mut run: RunRecord = f
        .runner
        .store
        .read(&reference(), |tx| tx.run(run_id.as_str().unwrap()))
        .unwrap()
        .unwrap();
    run.state = "completed".into();
    f.runner
        .store
        .write(&reference(), |tx| tx.put_run_state(&run.run_id, &run))
        .unwrap();

    assert_eq!(
        promote(&f, "queued", "promote-1").await,
        json!({"outcome": "not_promoted", "reason": "no_active_run"})
    );
    assert_eq!(status(&f, "queued").await["state"], "pending");
    assert_eq!(stored_send(&f, "queued").delivery, "");
    assert_eq!(user_rows_saying(&f, "Later words"), 0);

    // The host goes idle: the send starts the next turn, once.
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference()).await;
    f.observe(&reference()).await;
    let started = status(&f, "queued").await;
    assert_eq!(started["delivered"]["as"], "turn", "{started}");
    assert_eq!(user_rows_saying(&f, "Later words"), 1);
}

/// A send handed to the host when it was accepted (the legacy `queue` string, which
/// OpenCode 2 parks in its inbox) is no longer held by the runner: it is answered
/// `delivered`, and the parked prompt stays where it is.
#[tokio::test]
async fn a_legacy_queued_send_the_host_holds_answers_delivered() {
    let f = fixture();
    f.host.delivered_steers.store(true, Ordering::SeqCst);
    running(&f).await;
    f.call(&owner(), "session.send", send("Legacy queued", "legacy"))
        .await
        .unwrap();
    assert_eq!(f.host.session(|s| s.inbox.len()), 1);
    assert_eq!(
        promote(&f, "legacy", "p-legacy").await,
        json!({"outcome": "delivered"})
    );
    assert_eq!(f.host.session(|s| s.inbox.len()), 1, "the parked prompt moved");
    assert_eq!(stored_send(&f, "legacy").delivery, "queue");
    assert_eq!(user_rows_saying(&f, "Legacy queued"), 0);
}

/// A send the runner no longer holds as queued is answered by its fate, and nothing
/// changes: one withdrawn, one a newer send replaced under its dedupe key, and one never
/// sent are `not_queued`; one that started its own turn is `delivered`.
#[tokio::test]
async fn a_send_not_held_as_queued_is_answered_by_its_fate() {
    let f = fixture();
    f.host.delivered_steers.store(true, Ordering::SeqCst);
    running(&f).await;

    queued(&f, "withdrawn", "Withdrawn words", json!({})).await;
    let retracted = f
        .call(
            &owner(),
            "session.retract",
            json!({"submission_id": json!(["prefrontal-core", "withdrawn"]).to_string()}),
        )
        .await
        .unwrap();
    assert_eq!(retracted, json!("retracted"));
    assert_eq!(
        promote(&f, "withdrawn", "p-withdrawn").await,
        json!({"outcome": "not_queued"})
    );

    queued(&f, "older", "Older words", json!({"dedupe_key": "k"})).await;
    queued(&f, "newer", "Newer words", json!({"dedupe_key": "k"})).await;
    assert_eq!(stored_send(&f, "older").state, SendState::Superseded);
    assert_eq!(
        promote(&f, "older", "p-older").await,
        json!({"outcome": "not_queued"})
    );
    assert_eq!(stored_send(&f, "older").state, SendState::Superseded);
    assert_eq!(
        promote(&f, "never-sent", "p-never").await,
        json!({"outcome": "not_queued"})
    );
    assert_eq!(user_rows_saying(&f, "Older words"), 0);
    assert_eq!(user_rows_saying(&f, "Withdrawn words"), 0);

    // The newer one is still queued, and the turn still runs: it is promoted.
    assert_eq!(
        promote(&f, "newer", "p-newer").await,
        json!({"outcome": "promoted"})
    );
    assert_eq!(user_rows_saying(&f, "Newer words"), 1);

    // A send that started a turn of its own is delivered.
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference()).await;
    f.observe(&reference()).await;
    let mut own = send("Own turn", "own-turn");
    own["delivery"] = json!(["idle_start"]);
    f.call(&owner(), "session.send", own).await.unwrap();
    f.observe(&reference()).await;
    assert_eq!(status(&f, "own-turn").await["delivered"]["as"], "turn");
    assert_eq!(
        promote(&f, "own-turn", "p-own").await,
        json!({"outcome": "delivered"})
    );
    assert_eq!(user_rows_saying(&f, "Own turn"), 1);
}

/// The turn ends before the promotion is decided: the send starts the next turn, and the
/// promotion answers `delivered`. The send is sent once.
#[tokio::test]
async fn a_promotion_after_the_turn_ended_answers_delivered() {
    let f = fixture();
    f.host.delivered_steers.store(true, Ordering::SeqCst);
    running(&f).await;
    queued(&f, "queued", "Racing words", json!({})).await;
    // The host finished the turn; the runner hasn't observed it yet.
    f.host.answer(&f.host.only(), "done");
    assert_eq!(
        promote(&f, "queued", "promote-1").await,
        json!({"outcome": "delivered"})
    );
    f.observe(&reference()).await;
    assert_eq!(status(&f, "queued").await["delivered"]["as"], "turn");
    assert_eq!(user_rows_saying(&f, "Racing words"), 1);
}

/// A promoted send whose run ends before the steer reaches the host goes back to the
/// queue and starts the next turn, delivered `as: "turn"`: never dropped, never sent
/// twice. The stand-in stages steers for the model request here, as Pi does.
#[tokio::test]
async fn a_promoted_send_whose_run_ends_first_starts_the_next_turn() {
    let f = fixture();
    running(&f).await;
    queued(&f, "queued", "Late words", json!({})).await;
    assert_eq!(
        promote(&f, "queued", "promote-1").await,
        json!({"outcome": "promoted"})
    );
    assert_eq!(stored_send(&f, "queued").delivery, "steer");
    assert_eq!(user_rows_saying(&f, "Late words"), 0);
    // The turn ends before any model request carried the staged steer.
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference()).await;
    f.observe(&reference()).await;
    let started = status(&f, "queued").await;
    assert_eq!(started["delivered"]["as"], "turn", "{started}");
    assert_eq!(user_rows_saying(&f, "Late words"), 1);
    // The first answer stands.
    assert_eq!(
        promote(&f, "queued", "promote-1").await,
        json!({"outcome": "promoted"})
    );
}

/// The request is checked before anything is read; a caller without a steer grant is
/// refused `scope_owner_mismatch`; a harness without `send_promote` refuses
/// `unsupported`.
#[tokio::test]
async fn promote_refuses_bad_requests_strangers_and_undeclared_harnesses() {
    let f = fixture();
    running(&f).await;
    queued(&f, "queued", "Guarded words", json!({})).await;
    for (params, field) in [
        (json!({"send_id": "queued"}), "request_id"),
        (json!({"request_id": "r"}), "send_id"),
        (
            json!({"send_id": "queued", "request_id": "r", "session": "s2"}),
            "session",
        ),
        (json!({"send_id": "queued", "request_id": ""}), "request_id"),
    ] {
        let refused = f
            .call(&owner(), "session.promote", params.clone())
            .await
            .unwrap_err();
        assert_eq!(refused.code, "invalid_params", "{params}");
        assert_eq!(refused.detail, Some(json!({"field": field})), "{params}");
    }
    let stranger = f
        .call(
            &binding_as("stranger"),
            "session.promote",
            json!({"send_id": "queued", "request_id": "r"}),
        )
        .await
        .unwrap_err();
    assert_eq!(stranger.code, "scope_owner_mismatch", "{stranger:?}");
    let mut elsewhere = owner();
    elsewhere.identity = subc_protocol::BindIdentity::new("opencode", "s1");
    let unsupported = f
        .call(
            &elsewhere,
            "session.promote",
            json!({"send_id": "queued", "request_id": "r"}),
        )
        .await
        .unwrap_err();
    assert_eq!(unsupported.code, "unsupported", "{unsupported:?}");
    assert_eq!(stored_send(&f, "queued").delivery, "");
    assert_eq!(user_rows_saying(&f, "Guarded words"), 0);
}
