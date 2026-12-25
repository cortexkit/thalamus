//! Which callers get `awaits.person.on`, in every answer and frame that carries a wait.
use super::super::stand_in::{binding_as, fixture, owner, Fixture};
use super::super::tests::{send, worker_plan};
use super::*;
use cortexkit_role_llm_runner::awaits::{AwaitAction, AwaitParty, AwaitPerson};
use std::sync::atomic::Ordering::SeqCst;

const ACCOUNT: &str = "someone@example.com";

tokio::task_local! {
    /// While set, every wait for a person that leaves the runner is about [`ACCOUNT`]. The
    /// waits of runs name no account today, so a test has to put one in on the way.
    static NAMED: ();
}

/// Put [`ACCOUNT`] into the waits of `value` when the test asks for it.
pub(super) fn name_an_account(value: &mut Value) {
    if NAMED.try_with(|()| ()).is_err() {
        return;
    }
    for place in WAITS {
        if let Some(person) = value
            .pointer_mut(place)
            .and_then(|wait| wait.get_mut("person"))
        {
            person["on"] = json!(ACCOUNT);
        }
    }
}

fn operator() -> Binding {
    let mut operator = owner();
    operator.principal = Some(Principal::Direct);
    operator
}

fn provider() -> Binding {
    let mut provider = binding_as("magic-context");
    provider.role_versions = Some([("llm-runner".to_owned(), "v1".to_owned())].into());
    provider
}

fn waiting() -> RunAwaits {
    let mut wait = RunAwaits::new(AwaitParty::Person, 1_000);
    let mut person = AwaitPerson::new(AwaitAction::SignIn);
    person.on = Some(ACCOUNT.into());
    wait.person = Some(person);
    wait
}

/// Whether the wait in `value` names the account. There has to be one, and without the
/// account it is the same wait.
fn named(value: &Value) -> bool {
    let person = &value["person"];
    assert_eq!(value["party"], "person", "no wait: {value}");
    assert_eq!(person["action"], "sign_in", "{value}");
    match person.get("on") {
        Some(on) => {
            assert_eq!(on, ACCOUNT);
            true
        }
        None => false,
    }
}

/// A session whose only run, opened by `sender`, ended because an account needs signing in.
async fn signed_out(readers: Option<Value>) -> (Fixture, String) {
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
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    f.host.answer(&f.host.only(), "hello yourself");
    f.observe(&reference).await;
    let mut own = send("a question of its own", "own");
    own["delivery"] = json!(["idle_start"]);
    own.as_object_mut().unwrap().remove("model");
    let sender = binding_as("sender");
    f.call(&sender, "session.send", own).await.unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let run_id = f.runner.active_run_id(&reference).unwrap();
    f.runner
        .store
        .write(&reference, |tx| {
            let mut run = tx.run::<RunRecord>(&run_id)?.unwrap();
            run.state = "error".into();
            run.error = Some(
                json!({"class": "transient", "provider_code": "auth_required",
                "message": "the provider refused the request"}),
            );
            run.ended_at = Some(1_000);
            tx.put_run_state(&run_id, &run)?;
            tx.event(json!({"event": "run_ended", "run_id": run_id, "state": "error"}));
            Ok(())
        })
        .unwrap();
    (f, run_id)
}

/// Who may see the account, with `listed` among the plan's readers and without a list.
fn callers(listed: bool) -> Vec<(&'static str, Binding, bool)> {
    let mut flow = owner();
    flow.stamp.as_mut().unwrap().attributes.flow_id = Some("flow-1".into());
    vec![
        ("owner", owner(), true),
        ("operator", operator(), true),
        ("listed", binding_as("listed"), listed),
        ("provider", provider(), false),
        ("sender", binding_as("sender"), false),
        ("stranger", binding_as("stranger"), false),
        ("the owner's flow", flow, false),
    ]
}

#[tokio::test]
async fn a_runs_wait_names_the_account_only_to_those_who_may_see_it() {
    for listed in [true, false] {
        let (f, run) = signed_out(listed.then(|| json!(["listed"]))).await;
        for held in [false, true] {
            if held {
                f.host.held.store(true, SeqCst);
                *f.host.held_classification.lock().unwrap() = host::HeldClassification::Unknown;
            }
            let mut seen = Vec::new();
            for (name, binding, sees) in callers(listed) {
                for (method, place) in [
                    ("session.head", "/last_run_state/awaits"),
                    ("run.status", "/awaits"),
                    ("run.result", "/awaits"),
                ] {
                    let params = if method == "session.head" {
                        json!({})
                    } else {
                        json!({ "run_id": run })
                    };
                    let answer = NAMED.scope((), f.call(&binding, method, params)).await;
                    let Ok(answer) = answer else {
                        continue;
                    };
                    let wait = answer.pointer(place).unwrap_or(&Value::Null);
                    assert_eq!(named(wait), sees, "{method} for the {name}: {answer}");
                    seen.push((name, method));
                }
            }
            // Those who read an answer without the account are among them.
            for expected in [
                ("owner", "session.head"),
                ("owner", "run.status"),
                ("owner", "run.result"),
                ("operator", "run.status"),
                ("provider", "session.head"),
            ] {
                assert!(seen.contains(&expected), "{expected:?} wasn't answered");
            }
            for expected in [
                ("listed", "session.head"),
                ("listed", "run.status"),
                ("listed", "run.result"),
                ("operator", "run.result"),
                ("provider", "run.result"),
                ("sender", "run.result"),
            ] {
                assert_eq!(seen.contains(&expected), listed, "{expected:?}");
            }
            // A list of readers closes the head to a sender that isn't on it.
            assert_eq!(seen.contains(&("sender", "session.head")), !listed);
        }
    }
}

/// The frames of a subscription, both an event stored with its wait and one whose wait is
/// read when it goes out.
#[tokio::test]
async fn a_subscription_names_the_account_only_to_those_who_may_see_it() {
    for listed in [true, false] {
        let (f, run) = signed_out(listed.then(|| json!(["listed"]))).await;
        let reference = owner().session_ref().unwrap();
        f.runner
            .store
            .write(&reference, |tx| {
                tx.event(json!({"event": {"type": "run_status", "awaits": waiting()},
                    "run_id": run, "awaits": waiting()}));
                Ok(())
            })
            .unwrap();
        let mut answered = Vec::new();
        for (name, binding, sees) in callers(listed) {
            let from = json!({"from": "start"});
            let Ok(mut subscription) = f.runner.subscribe(&binding, &from).await else {
                continue;
            };
            let waits = NAMED.sync_scope((), || {
                let mut waits = Vec::new();
                loop {
                    let frames = f.runner.poll(&mut subscription).unwrap();
                    if frames.is_empty() {
                        return waits;
                    }
                    for frame in frames {
                        let places = ["/event/awaits", "/awaits"];
                        waits.extend(places.iter().filter_map(|at| frame.pointer(at)).cloned());
                    }
                }
            });
            // Each of the two frames names its wait beside the run's state and in its event.
            assert_eq!(waits.len(), 4, "{waits:?}");
            for wait in &waits {
                assert_eq!(named(wait), sees, "a frame for the {name}: {wait}");
            }
            answered.push(name);
        }
        assert!(answered.contains(&"owner") && answered.contains(&"operator"));
        assert_eq!(answered.contains(&"listed"), listed);
    }
}

/// A send's wait goes to its sender, which may read it but not see the account.
#[tokio::test]
async fn a_sends_wait_names_the_account_only_to_the_owner() {
    let (f, _) = signed_out(Some(json!(["listed"]))).await;
    let reference = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", send("go on", "second"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    for (binding, id, sees) in [
        (owner(), "owners", true),
        (binding_as("sender"), "senders", false),
    ] {
        let mut later = send("a later turn", id);
        later["delivery"] = json!(["idle_start"]);
        later.as_object_mut().unwrap().remove("model");
        let reply = f.call(&binding, "session.send", later).await.unwrap();
        f.handover_finished(&reference).await;
        let submission = reply["submission_id"].as_str().unwrap();
        f.runner
            .store
            .write(&reference, |tx| {
                tx.set_send_awaits(submission, Some(&waiting()))
            })
            .unwrap();
        let status = json!({ "send_id": id });
        let answer = f.call(&binding, "session.send_status", status).await;
        let answer = answer.unwrap();
        assert_eq!(answer["state"], "pending", "{answer}");
        assert_eq!(named(&answer["send_awaits"]), sees, "{answer}");
    }
}

/// A refused release answers the session's head. A flow of the owner may ask for the
/// release, but not see the account.
#[tokio::test]
async fn a_refused_release_names_the_account_only_to_those_who_may_see_it() {
    let (f, _) = signed_out(None).await;
    let expect = json!({"expect": {"incarnation": "another", "history_version": 0}});
    let mut flow = owner();
    flow.stamp.as_mut().unwrap().attributes.flow_id = Some("flow-1".into());
    for (binding, sees) in [(owner(), true), (flow, false)] {
        let release = f.call(&binding, "session.release", expect.clone());
        let refused = NAMED.scope((), release).await.unwrap_err();
        assert_eq!(refused.code, "revision_changed", "{refused:?}");
        let detail = refused.detail.unwrap();
        assert_eq!(named(&detail["head"]["last_run_state"]["awaits"]), sees);
    }
}

/// Only a wait is touched: the same words in a tool's arguments or a message stay, and so
/// does a wait without an account.
#[tokio::test]
async fn nothing_but_the_account_of_a_wait_is_taken_out() {
    let (f, _) = signed_out(Some(json!([]))).await;
    let stranger = binding_as("stranger");
    let other = json!({"calls": [{"arguments": {"awaits": waiting()}}],
        "person": {"on": ACCOUNT}, "awaits": {"party": "runner", "since_ms": 1, "new": true}});
    let mut value = other.clone();
    f.runner
        .hide_awaited_account(&stranger, [&mut value])
        .unwrap();
    assert_eq!(value, other);
}
