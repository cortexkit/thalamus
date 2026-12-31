use super::*;
use crate::routing::{tests::Fake, ForkAccountRequest, ForkAdmission};
use serde_json::Value;

#[tokio::test(start_paused = true)]
async fn account_release_unanswered_fork_does_not_leave_its_own_reservation() {
    let fake = Fake::new();
    *fake.capabilities.lock().unwrap() = Some([KIND.into()].into());
    *fake.answer.lock().unwrap() = Err(Value::Null);
    let relay = Relay::new(fake.clone());
    assert_eq!(
        relay
            .fork_account_for(ForkAccountRequest {
                fork_id: "fork",
                run_id: "attempt",
                head_session: "head",
                provider: "anthropic",
                model: "model",
                conversation_key: "fork-conversation",
                admission_id: "fork-admission",
                requested: None,
            })
            .await,
        ForkAdmission::Unavailable("unreachable")
    );
    let releases = || {
        fake.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, method, _)| method == METHOD)
            .map(|(_, _, body)| body.clone())
            .collect::<Vec<_>>()
    };
    let wait = |n| async move {
        let deadline = std::time::Instant::now() + TIMEOUT;
        while releases().len() < n {
            assert!(
                std::time::Instant::now() < deadline,
                "missing fork account release {n}"
            );
            tokio::task::yield_now().await;
        }
    };
    let expected = json!({"admission_id":"fork-admission"});
    wait(1).await;
    assert_eq!(releases().as_slice(), std::slice::from_ref(&expected));
    tokio::time::advance(TIMEOUT + std::time::Duration::from_millis(10)).await;
    wait(2).await;
    assert_eq!(releases(), [expected.clone(), expected]);
    assert!(!fake
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(_, method, _)| method == "route.account_observe"));
}

/// Routing may have reserved a place for a question whose answer never came back.
#[tokio::test(start_paused = true)]
async fn a_question_counts_as_unanswered_unless_routing_or_the_way_there_said_no() {
    let silence = tokio::time::timeout(TIMEOUT, std::future::pending());
    assert!(unanswered::<()>(&silence.await), "no answer in time");
    let lost = super::super::live::DAEMON_ROUTE_CODES[0];
    for (case, error, expected) in [
        ("lost", AccountForError::Unavailable, true),
        ("unreadable", AccountForError::Refused(Value::Null), true),
        (
            "no",
            AccountForError::Refused(json!({"code": "no_route"})),
            false,
        ),
        (
            lost,
            AccountForError::Away {
                code: lost.to_owned(),
                retry_ms: None,
            },
            true,
        ),
        (
            "absent",
            AccountForError::Away {
                code: "no_provider".to_owned(),
                retry_ms: None,
            },
            false,
        ),
    ] {
        assert_eq!(unanswered::<()>(&Ok(Err(error))), expected, "{case}");
    }
    assert!(!unanswered(&Ok(Ok(()))));
}

/// Two requests of a run can ask under one id at the same time. Once one of them has its
/// account, the other's lost answer gives nothing back.
#[tokio::test(start_paused = true)]
async fn a_question_whose_twin_got_its_account_is_not_given_back() {
    let fake = Fake::new();
    *fake.capabilities.lock().unwrap() = Some([KIND.into()].into());
    let relay = Relay::new(fake.clone());
    let ask = |id: &str| {
        let deadline = Instant::now() + TIMEOUT;
        Question::sent(&relay, ("session", "run"), id, "router", deadline, false).unwrap()
    };
    let (lost, answered) = (ask("twin"), ask("twin"));
    answered.admitted();
    lost.finish(true, true).await;
    ask("alone").finish(true, true).await;
    let given_back = || {
        let calls = fake.calls.lock().unwrap();
        let calls = calls.iter().filter(|(_, method, _)| method == METHOD);
        calls.map(|(_, _, body)| body.clone()).collect::<Vec<_>>()
    };
    let limit = std::time::Instant::now() + TIMEOUT;
    while given_back().is_empty() {
        assert!(std::time::Instant::now() < limit, "nothing was given back");
        tokio::task::yield_now().await;
    }
    assert_eq!(given_back(), [json!({"admission_id": "alone"})]);
}

/// A search for another key is given up while its question is still on the way. The release is
/// stored then, so an answer that is lost afterwards must not leave the question with the run:
/// its end would give it back a second time.
#[tokio::test(start_paused = true)]
async fn account_release_an_abandoned_key_question_stays_given_back_when_its_answer_is_lost() {
    let relay = Relay::new(Fake::new());
    let run = ("session", "run");
    let store = relay.outbox.store();
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO harness_runner_run(session_ref,run_id,seq,record,summary)
                 VALUES (?1,?2,1,'{}','{\"state\":\"active\"}')",
                [run.0, run.1],
            )
        })
        .unwrap();
    let owed = || {
        let key = (run.0.to_owned(), run.1.to_owned());
        let (_, questions) = store
            .with_read(|conn| read_summary(conn, &key, false))
            .unwrap()
            .unwrap();
        questions.into_keys().collect::<Vec<_>>()
    };
    let ask = |id: &str| {
        let question = Question::for_key(&relay, run, id, "router", Instant::now() + TIMEOUT);
        assert!(question.remember_before_send().unwrap());
        question
    };

    let (given_up, waiting) = (ask("given-up"), ask("waiting"));
    assert_eq!(owed(), ["given-up", "waiting"]);
    store
        .with_conn_fenced(|tx| relay.abandon_key_question(tx, run, "given-up", "router"))
        .unwrap();
    assert_eq!(owed(), ["waiting"]);
    given_up.finish(true, true).await;
    waiting.finish(true, true).await;
    assert_eq!(
        owed(),
        ["waiting"],
        "only the search that goes on is still owed"
    );
}
