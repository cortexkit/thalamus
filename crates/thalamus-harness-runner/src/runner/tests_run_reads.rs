//! Who may read the answers about one run (llm-runner `app_readers.run_reads`): with a
//! `readers` list in the plan, the callers of `session.read`, and a plan-named sender for the
//! runs that its own sends opened.
use super::*;
use crate::runner::stand_in::binding_as;
use std::collections::BTreeSet;
use std::sync::atomic::Ordering::SeqCst;

const RUN_READS: [&str; 2] = ["run.result", "run.tool_calls"];

fn operator() -> Binding {
    let mut operator = owner();
    operator.principal = Some(Principal::Direct);
    operator
}

/// The session's compaction provider on a route that reads the session.
fn provider() -> Binding {
    let mut provider = binding_as("magic-context");
    provider.role_versions = Some([("llm-runner".to_owned(), "v1".to_owned())].into());
    provider
}

/// Whether `method` lets `binding` in, whatever it then answers.
async fn admits(f: &Fixture, binding: &Binding, method: &str, run: &Value) -> bool {
    let params = if method.starts_with("run.") {
        json!({ "run_id": run })
    } else {
        json!({})
    };
    match f.call(binding, method, params).await {
        Err(refusal) if refusal.code == errors::SCOPE_OWNER_MISMATCH => {
            assert_eq!(refusal.detail, None, "the refusal names somebody");
            false
        }
        _ => true,
    }
}

/// A session with one run that `sender` opened and one that the owner opened and `sender`
/// only steered, in that order. The owner's is still going.
async fn two_runs(readers: Option<Value>) -> (Fixture, Value, Value) {
    let f = fixture();
    f.host.compaction.store(true, SeqCst);
    let mut first = send("hello", "first");
    first["plan"] = worker_plan();
    first["plan"]["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    first["plan"]["senders"] = json!([{"module": "sender", "idle_start": true}]);
    if let Some(readers) = readers {
        first["plan"]["readers"] = readers;
    }
    let reference = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", first).await.unwrap();
    let turn = |answer: &'static str| {
        let (f, reference) = (&f, &reference);
        async move {
            f.handover_finished(reference).await;
            f.observe(reference).await;
            f.host.answer(&f.host.only(), answer);
            f.observe(reference).await;
        }
    };
    turn("hello yourself").await;

    let sender = binding_as("sender");
    let mut own = send("a question of its own", "own");
    own["delivery"] = json!(["idle_start"]);
    own.as_object_mut().unwrap().remove("model");
    f.call(&sender, "session.send", own).await.unwrap();
    turn("an answer to it").await;
    let status = json!({"send_id": "own"});
    let own = f.call(&sender, "session.send_status", status).await;
    let own = own.unwrap()["run_id"].clone();

    let steered = f
        .call(&owner(), "session.send", send("go on", "second"))
        .await
        .unwrap()["run_id"]
        .clone();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let mut steer = send("and mind this", "steer");
    steer["delivery"] = json!(["steer"]);
    steer.as_object_mut().unwrap().remove("model");
    f.call(&sender, "session.send", steer).await.unwrap();
    f.handover_finished(&reference).await;
    assert!(own.is_string() && steered.is_string() && own != steered);
    (f, own, steered)
}

/// The rule for one session, both while its host answers and while it can't be reached and
/// the answers come from the store alone.
async fn assert_run_reads(f: &Fixture, own: &Value, steered: &Value) {
    let mut without_role = provider();
    without_role.role_versions = None;
    for (name, binding, reads) in [
        ("owner", owner(), true),
        ("listed", binding_as("listed"), true),
        ("provider", provider(), true),
        ("provider without the role", without_role, false),
        ("operator", operator(), true),
        ("stranger", binding_as("stranger"), false),
    ] {
        for run in [own, steered] {
            assert_eq!(admits(f, &binding, "session.read", run).await, reads);
            for method in RUN_READS {
                let admitted = admits(f, &binding, method, run).await;
                assert_eq!(admitted, reads, "{method} for the {name}");
            }
        }
    }
    let sender = binding_as("sender");
    assert!(!admits(f, &sender, "session.read", own).await);
    for method in RUN_READS {
        assert!(admits(f, &sender, method, own).await, "{method}: its run");
        assert!(
            !admits(f, &sender, method, steered).await,
            "{method}: a run it only steered"
        );
        assert!(!admits(f, &sender, method, &json!("run_unknown")).await);
    }
}

fn hold(f: &Fixture) {
    f.host.held.store(true, SeqCst);
    *f.host.held_classification.lock().unwrap() = host::HeldClassification::Unknown;
}

/// A module that the plan names reads everything there is to read of the session, and one that it
/// doesn't name nothing. Only for output references the session's scope is enough. The statuses
/// left out here belong to their senders.
#[tokio::test]
async fn every_read_of_a_session_is_for_the_readers_that_its_plan_names() {
    let of_senders = [ops::SEND_STATUS, ops::SESSION_SEND_STATUS];
    let references = [ops::SESSION_OUTPUT_REFS, ops::SESSION_OUTPUT_REF_READ];
    let (f, own, _) = two_runs(Some(json!(["listed"]))).await;
    let reads = crate::runner::admission::READ_OPS.iter().copied();
    for method in reads.filter(|method| !of_senders.contains(method)) {
        for (name, scoped) in [
            ("listed", true),
            ("listed", false),
            ("else", true),
            ("else", false),
        ] {
            let mut caller = binding_as(name);
            caller.stamp = caller.stamp.filter(|_| scoped);
            // A subscription isn't an answer, so it has a way of its own in.
            let admitted = match method {
                ops::SESSION_SUBSCRIBE => f.runner.admit_session(&caller, method).is_ok(),
                _ => admits(&f, &caller, method, &own).await,
            };
            let expected = name == "listed" || (scoped && references.contains(&method));
            assert_eq!(admitted, expected, "{method} for {name}, scoped {scoped}");
        }
    }
}

#[tokio::test]
async fn with_readers_a_runs_answers_go_to_the_sessions_readers_and_the_sender_that_opened_it() {
    let (f, own, steered) = two_runs(Some(json!(["listed"]))).await;
    let answer = f
        .call(
            &binding_as("sender"),
            "run.result",
            json!({ "run_id": &own }),
        )
        .await
        .unwrap();
    assert_eq!(answer["final_message"]["text"], "an answer to it");
    assert_run_reads(&f, &own, &steered).await;
    hold(&f);
    assert_run_reads(&f, &own, &steered).await;
}

/// An empty list is a list: it admits nobody but those the contract always admits.
#[tokio::test]
async fn an_empty_list_of_readers_closes_a_runs_answers_too() {
    let (f, own, _) = two_runs(Some(json!([]))).await;
    for (binding, admitted) in [
        (owner(), true),
        (provider(), true),
        (operator(), true),
        (binding_as("sender"), true),
        (binding_as("listed"), false),
    ] {
        for method in RUN_READS {
            assert_eq!(admits(&f, &binding, method, &own).await, admitted);
        }
    }
}

/// A sender that the plan no longer names loses the runs it opened.
#[tokio::test]
async fn a_sender_taken_out_of_the_plan_reads_its_runs_no_more() {
    let (f, own, _) = two_runs(Some(json!([]))).await;
    let reference = owner().session_ref().unwrap();
    f.runner
        .store
        .write(&reference, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.senders = serde_json::from_value(json!([])).unwrap();
            tx.put_session(&session, f.runner.now())
        })
        .unwrap();
    for method in RUN_READS {
        assert!(!admits(&f, &binding_as("sender"), method, &own).await);
    }
}

/// Without `readers` the answers stay the owner's alone, as before.
#[tokio::test]
async fn without_readers_a_runs_answers_stay_the_owners() {
    let (f, own, steered) = two_runs(None).await;
    for held in [false, true] {
        if held {
            hold(&f);
        }
        for run in [&own, &steered] {
            for method in RUN_READS {
                assert!(admits(&f, &owner(), method, run).await);
                for binding in [
                    provider(),
                    operator(),
                    binding_as("sender"),
                    binding_as("stranger"),
                ] {
                    assert!(!admits(&f, &binding, method, run).await, "{method}");
                }
            }
        }
    }
}

/// A move to another computer brings the messages with their runs' ids, but not the runs'
/// records. Each run's last message still says there that it is the final one: Chat Views shows
/// an answer without `say` only then.
#[tokio::test]
async fn a_message_whose_run_has_no_record_here_ends_that_run() {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    for turn in ["first", "second"] {
        let mut request = super::tests::send("hello", turn);
        if turn == "first" {
            request["plan"] = super::tests::worker_plan();
        }
        f.call(&owner(), "session.send", request).await.unwrap();
        f.handover_finished(&reference).await;
        f.host.answer(&f.host.only(), turn);
        f.observe(&reference).await;
    }
    let caller = owner();
    let finals = || async {
        let page = f
            .call(&caller, "session.read", json!({"limit": 50}))
            .await
            .unwrap();
        let rows = page["messages"].as_array().unwrap().iter();
        rows.map(|row| row["run"]["final"] == true)
            .collect::<Vec<_>>()
    };
    assert_eq!(finals().await, [false, true, false, true]);
    f.store
        .with_conn_fenced(|tx| tx.execute("DELETE FROM harness_runner_run", []))
        .unwrap();
    assert_eq!(finals().await, [false, true, false, true]);
}

/// Who may ask for what in a chat whose plan names readers, senders and a compaction provider.
#[tokio::test]
async fn every_operation_is_for_those_that_the_plan_names() {
    let f = fixture();
    f.host.compaction.store(true, SeqCst);
    let mut first = send("hello", "first");
    first["plan"] = worker_plan();
    first["plan"]["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    first["plan"]["senders"] = json!([{"module": "sender", "idle_start": true},
        {"module": "stopper", "idle_start": true, "interrupt": true}]);
    first["plan"]["readers"] = json!(["reader"]);
    f.call(&owner(), "session.send", first).await.unwrap();
    let reader = [
        ops::ROLE_DESCRIBE,
        ops::RUN_RESULT,
        ops::RUN_STATUS,
        ops::RUN_TOOL_CALLS,
        ops::SESSION_HEAD,
        ops::SESSION_HISTORY,
        ops::SESSION_MEDIA_READ,
        ops::SESSION_OUTLINE,
        ops::SESSION_OUTPUT_REF_READ,
        ops::SESSION_OUTPUT_REFS,
        ops::SESSION_PLAN_VIEW,
        ops::SESSION_READ,
        ops::SESSION_SUBSCRIBE,
    ];
    let sender = [
        ops::SEND_STATUS,
        ops::SESSION_PROMOTE,
        ops::SESSION_SEND,
        ops::SESSION_SEND_STATUS,
        ops::SESSION_UPLOAD_APPEND,
        ops::SESSION_UPLOAD_BEGIN,
        ops::SESSION_UPLOAD_COMMIT,
        ops::SESSION_UPLOAD_STATUS,
    ];
    let stopper = [&sender[..], &[ops::RUN_CANCEL, ops::SESSION_STOP_ALL]].concat();
    let provider = [
        ops::ROLE_DESCRIBE,
        ops::RUN_RESULT,
        ops::RUN_TOOL_CALLS,
        ops::SESSION_HEAD,
        ops::SESSION_HISTORY,
        ops::SESSION_MEDIA_READ,
        ops::SESSION_OUTLINE,
        ops::SESSION_OUTPUT_REF_READ,
        ops::SESSION_OUTPUT_REFS,
        ops::SESSION_READ,
    ];
    let served = [crate::runner::OPS, crate::runner::OPS_PI].concat();
    let served: BTreeSet<&str> = served.into_iter().collect();
    for (name, operations) in [
        ("reader", &reader[..]),
        ("sender", &sender[..]),
        ("stopper", &stopper[..]),
        ("magic-context", &provider[..]),
        ("else", &[]),
    ] {
        let mut caller = binding_as(name);
        caller.stamp = None;
        caller.role_versions = Some([("llm-runner".to_owned(), "v1".to_owned())].into());
        let admitted = |method: &&str| f.runner.admit_session(&caller, method).is_ok();
        let may: BTreeSet<&str> = served.iter().copied().filter(admitted).collect();
        assert_eq!(may, operations.iter().copied().collect(), "{name}");
    }
    let mut operator = owner();
    operator.principal = Some(subc_protocol::Principal::Direct);
    for caller in [owner(), operator] {
        let described = f.runner.admit_session(&caller, ops::ROLE_DESCRIBE);
        described.unwrap();
    }
}

/// Without a list of readers a runner keeps who may ask: everybody, as what it can do is no secret.
#[tokio::test]
async fn everybody_may_ask_what_the_runner_can_do_when_the_plan_names_no_readers() {
    let f = fixture();
    let stranger = binding_as("else");
    let describe = || f.runner.admit_session(&stranger, ops::ROLE_DESCRIBE);
    describe().unwrap();
    let mut first = send("hello", "first");
    first["plan"] = worker_plan();
    f.call(&owner(), "session.send", first).await.unwrap();
    describe().unwrap();
}
