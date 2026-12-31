//! Which ends of a run count as a person's stop.
use super::super::super::{
    delivery,
    stand_in::{fixture_for, owner, Fixture},
    tests::send,
    SessionRecord,
};
use super::*;

/// A session whose one sender is a person's app, in the middle of a turn.
async fn running() -> (Fixture, String, String) {
    let f = fixture_for(crate::runner::host::OPENCODE2);
    let reference = owner().session_ref().unwrap();
    let answer = f
        .call(&owner(), "session.send", send("A question", "question"))
        .await
        .unwrap();
    let run = answer["run_id"].as_str().unwrap().to_owned();
    f.runner
        .store
        .write(&reference, |tx| {
            let mut session = tx.session::<SessionRecord>()?.unwrap();
            session.senders = serde_json::from_value::<Vec<_>>(json!([
                {"module": delivery::sender(&owner()).unwrap(), "person": true, "idle_start": true}
            ]))
            .unwrap()
            .into();
            tx.put_session(&session, 0)
        })
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    (f, reference, run)
}

fn stored(f: &Fixture, reference: &str, run: &str) -> RunRecord {
    let read = f.runner.store.snapshot(reference, |tx| tx.run(run));
    read.unwrap().unwrap()
}

#[tokio::test]
async fn only_a_persons_stop_is_recorded_as_one() {
    let interrupt = |marks: Value| {
        let mut message = send("Something else", "interrupt");
        message["delivery"] = json!("interrupt");
        let marks = marks.as_object().unwrap().clone();
        message.as_object_mut().unwrap().extend(marks);
        message
    };
    let agent = json!({"speaks_for": {"agent_id": "agent-a"}});
    for (name, method, params, person) in [
        (
            "a person",
            "run.cancel",
            json!({"reason": "person_stopped"}),
            true,
        ),
        ("a program", "run.cancel", json!({}), false),
        (
            "another word",
            "run.cancel",
            json!({"reason": "campaign_ended"}),
            false,
        ),
        (
            "stop everything",
            "session.stop_all",
            json!({"request_id": "all"}),
            true,
        ),
        (
            "a person's message",
            "session.send",
            interrupt(json!({})),
            true,
        ),
        (
            "a notice",
            "session.send",
            interrupt(json!({"notice": true})),
            false,
        ),
        (
            "an agent's message",
            "session.send",
            interrupt(agent),
            false,
        ),
    ] {
        let (f, reference, run) = running().await;
        let mut params = params;
        if method == "run.cancel" {
            params["run_id"] = json!(run);
        }
        f.call(&owner(), method, params).await.unwrap();
        let ended = stored(&f, &reference, &run);
        assert!(ended.cancel_requested, "{name}");
        assert_eq!(ended.stopped_by_person, person, "{name}");
        // The message that interrupted waits behind it, and has no calls yet.
        assert_eq!(
            f.runner.is_stopped_by_person(&reference, None).unwrap(),
            person,
            "{name}"
        );
    }
}

#[tokio::test]
async fn a_second_cancel_adds_the_reason_and_never_takes_it_back() {
    let stop = |run: &str, person: bool| {
        if person {
            json!({"run_id": run, "reason": "person_stopped"})
        } else {
            json!({"run_id": run})
        }
    };
    for person_first in [false, true] {
        let (f, reference, run) = running().await;
        let (entered, stopping) = tokio::sync::oneshot::channel();
        let (resume, waits) = tokio::sync::oneshot::channel();
        *f.host.pause_next_interrupt.lock().unwrap() = Some((entered, waits));
        let sender = owner();
        let first = f.call(&sender, "run.cancel", stop(&run, person_first));
        let second = async {
            stopping.await.unwrap();
            assert_eq!(stored(&f, &reference, &run).stopped_by_person, person_first);
            f.call(&owner(), "run.cancel", stop(&run, !person_first))
                .await
                .unwrap();
            resume.send(()).unwrap();
        };
        let (first, ()) = tokio::join!(first, second);
        first.unwrap();
        assert!(stored(&f, &reference, &run).stopped_by_person);
    }
}

/// The next turn of the chat is nobody's stop.
#[tokio::test]
async fn the_stop_counts_for_the_stopped_run_alone() {
    let (f, reference, run) = running().await;
    let stop = json!({"run_id": run, "reason": "person_stopped"});
    f.call(&owner(), "run.cancel", stop).await.unwrap();
    assert!(f.runner.is_stopped_by_person(&reference, None).unwrap());
    f.call(&owner(), "session.send", send("Go on", "next"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    assert!(!f.runner.is_stopped_by_person(&reference, None).unwrap());
}

/// A host can say late that it no longer waits for a call. The run that made the call counts,
/// not the one that goes on meanwhile.
#[tokio::test]
async fn a_late_cancel_gets_the_reason_of_the_calls_own_run() {
    let (f, reference, run) = running().await;
    let record = cortexkit_role_llm_runner::tool_calls::RunToolCall::new(
        "call",
        "read",
        json!({}),
        "running",
        0,
    )
    .with_position(0);
    f.runner
        .store
        .write(&reference, |tx| {
            let owner: RunRecord = tx.run_state(&run)?.unwrap();
            tx.upsert_call(&owner.run_id, "msg_old", &record)
                .map(|_| ())
        })
        .unwrap();
    let stop = json!({"run_id": run, "reason": "person_stopped"});
    f.call(&owner(), "run.cancel", stop).await.unwrap();
    f.call(&owner(), "session.send", send("Go on", "next"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let stopped = |key| f.runner.is_stopped_by_person(&reference, key).unwrap();
    assert!(stopped(Some("msg_old/call")));
    assert!(
        !stopped(Some("msg_new/call")),
        "nobody stopped the run that goes on"
    );
}
