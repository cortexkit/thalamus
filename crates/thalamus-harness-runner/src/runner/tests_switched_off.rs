//! What a chat's requests get while the person has its harness switched off.
use super::*;
use std::sync::atomic::Ordering;

const HARNESS: &str = host::OPENCODE2;

fn first_message() -> Value {
    let mut first = tests::send("first", "first");
    first["plan"] = tests::worker_plan();
    first["plan"]["fork_callers"] = json!(["prefrontal-core"]);
    first
}

/// A chat with one answered message, on a module that then started with its harness off.
async fn switched_off() -> stand_in::Fixture {
    let mut rig = stand_in::fixture();
    answered(&rig).await;
    restart_without_it(&mut rig);
    rig
}

async fn answered(rig: &stand_in::Fixture) {
    ask(rig, "session.send", first_message()).await.unwrap();
    let reference = stand_in::owner().session_ref().unwrap();
    rig.handover_finished(&reference).await;
    rig.observe(&reference).await;
    rig.host.answer(&rig.host.only(), "done");
    rig.observe(&reference).await;
}

fn restart_without_it(rig: &mut stand_in::Fixture) {
    rig.restart_with(Default::default());
    let names = BTreeMap::from([(HARNESS.to_owned(), "The Harness".to_owned())]);
    rig.runner.set_switched_off(names);
}

async fn ask(rig: &stand_in::Fixture, method: &str, params: Value) -> Result<Value, Refusal> {
    rig.call(&stand_in::owner(), method, params).await
}

fn refused(answer: Result<Value, Refusal>, then: &str) {
    let refusal = answer.unwrap_err();
    assert_eq!(
        refusal,
        Refusal::new(
            "harness_broken",
            &format!(
                "The Harness is switched off. Switch it on in Alfonso's settings, under Third-Party Harnesses{then}."
            ),
            Some(json!({"subject": {"harness": HARNESS}, "cause": "switched_off"})),
        )
    );
}

const SEND: &str = ", then send your message again";
const READ: &str = ", to read this chat";
const OTHER: &str = ", then try again";

#[tokio::test]
async fn a_message_to_a_switched_off_harness_names_the_switch_and_leaves_nothing_behind() {
    let mut rig = switched_off().await;
    let reference = stand_in::owner().session_ref().unwrap();
    let sends = |rig: &stand_in::Fixture| {
        let sends = rig
            .runner
            .store
            .read(&reference, |tx| tx.sends::<SendRecord>());
        sends.unwrap().len()
    };
    let second = || tests::send("second", "second");
    refused(ask(&rig, "session.send", second()).await, SEND);
    assert_eq!(sends(&rig), 1);
    // The answer to the first message got lost. It was accepted, so it isn't refused now.
    let first = ask(&rig, "session.send", first_message()).await.unwrap();
    assert!(first["run_id"].is_string(), "{first}");

    // The very same message goes out once the harness is on again.
    rig.restart_with(BTreeMap::from([(
        HARNESS.to_owned(),
        rig.host.clone() as Arc<dyn host::Host>,
    )]));
    let sent = ask(&rig, "session.send", second()).await.unwrap();
    assert!(sent["run_id"].is_string(), "{sent}");
}

async fn second_message(rig: &stand_in::Fixture) -> Value {
    let second = json!({"send_id": "second"});
    ask(rig, "session.send_status", second).await.unwrap()
}

/// The person switched the harness off while a message waited. Nothing can hand it over, so it
/// ends after the time that a message waits for its host, and its run names the switch. It
/// doesn't go out by itself once the harness is on again: the person was told that it didn't.
#[tokio::test]
async fn a_message_that_waits_for_a_switched_off_harness_ends_and_names_the_switch() {
    let mut rig = stand_in::fixture();
    answered(&rig).await;
    let reference = stand_in::owner().session_ref().unwrap();
    // The harness couldn't be started any more when the message came.
    let keys = std::mem::take(&mut *rig.host.keys.lock().unwrap());
    *rig.host.refuse.lock().unwrap() = Some(json!({"error": "resume_unsupported"}));
    let sent = ask(&rig, "session.send", tests::send("second", "second"))
        .await
        .unwrap();
    rig.handover_finished(&reference).await;
    let started = rig.runner.now();

    restart_without_it(&mut rig);
    rig.clock.store(started + 290_000, Ordering::SeqCst);
    for _ in 0..2 {
        assert!(rig.runner.recover_session(&reference).await.is_err());
    }
    assert_eq!(second_message(&rig).await["state"], "pending");
    rig.clock.store(started + 310_000, Ordering::SeqCst);
    assert!(rig.runner.recover_session(&reference).await.is_err());
    let ended = second_message(&rig).await;
    assert_eq!(ended["state"], "not_delivered", "{ended}");
    assert_eq!(ended["reason"], "host_unavailable");
    assert_eq!(ended["run_id"], sent["run_id"]);
    let asked = json!({"run_id": sent["run_id"]});
    let run = ask(&rig, "run.result", asked.clone()).await.unwrap();
    let state = ask(&rig, "run.status", asked).await.unwrap();
    assert_eq!(state["state"], "error", "{state}");
    assert_eq!(state["error"], run["error"]);
    for (file, answer) in [
        ("waited.session.send_status.reply.json", &ended),
        ("waited.run.status.reply.json", &state),
    ] {
        tests::record_runner_entry_sample(file, answer);
    }
    assert_eq!(run["state"], "error", "{run}");
    let error = &run["error"];
    assert_eq!(error["class"], "host_unavailable");
    assert_eq!(error["cause"], "switched_off");
    assert_eq!(
        error["message"],
        "The Harness is switched off. Switch it on in Alfonso's settings, under Third-Party Harnesses, then send your message again."
    );
    assert_eq!(
        error["detail"],
        json!({"subject": {"harness": HARNESS}, "cause": "switched_off"})
    );

    *rig.host.keys.lock().unwrap() = keys;
    *rig.host.refuse.lock().unwrap() = None;
    rig.restart_with(BTreeMap::from([(
        HARNESS.to_owned(),
        rig.host.clone() as Arc<dyn host::Host>,
    )]));
    rig.runner.recover_session(&reference).await.unwrap();
    rig.observe(&reference).await;
    assert_eq!(second_message(&rig).await["state"], "not_delivered");
}

#[tokio::test]
async fn a_new_chat_names_the_switch_too() {
    let mut rig = stand_in::fixture();
    restart_without_it(&mut rig);
    refused(
        ask(&rig, "session.send", tests::send("first", "first")).await,
        SEND,
    );
    let start = json!({"send_id": "start", "plan": tests::worker_plan(),
        "model": {"provider": "anthropic", "model": "claude-haiku-5-5"}});
    refused(ask(&rig, "harness.host_start", start).await, OTHER);
}

#[tokio::test]
async fn a_side_question_names_the_switch_too() {
    let mut rig = stand_in::fixture();
    let forks = Arc::new(fork::stand_in::StandInForks::default());
    assert!(rig.host.forks.set(forks).is_ok());
    answered(&rig).await;
    let fork = ask(&rig, "session.fork_prepare", json!({})).await.unwrap();
    restart_without_it(&mut rig);

    refused(ask(&rig, "session.fork_prepare", json!({})).await, OTHER);
    let question = |fork: &Value| json!({"fork_id": fork, "ask_id": "one", "question": "why?"});
    let asked = question(&fork["fork_id"]);
    refused(ask(&rig, "session.fork_ask", asked).await, OTHER);
    let another = ask(&rig, "session.fork_ask", question(&json!("another"))).await;
    assert_eq!(another.unwrap_err().code, "unknown_fork");
}

/// Reads a chat only through the harness's running program.
struct ProgramReader;

impl store::harness_content::HarnessContent for ProgramReader {
    fn profile(&self) -> &'static str {
        crate::compaction::OPENCODE2_SERIALIZER_PROFILE
    }
    fn requires_live_host(&self) -> bool {
        true
    }
    fn messages(&self, _: &[&str]) -> Result<std::collections::HashMap<String, Value>, String> {
        panic!("a program that doesn't run was asked")
    }
}

/// A read of what the runner has stored is answered. One that needs the harness's program is
/// refused, and says why.
#[tokio::test]
async fn a_read_that_needs_a_switched_off_harness_says_how_to_read_the_chat() {
    let rig = switched_off().await;
    let head = ask(&rig, "session.head", json!({})).await.unwrap();
    assert!(head.is_object(), "{head}");

    // Its text lies in the harness's own store, which only the running program reads.
    let reference = stand_in::owner().session_ref().unwrap();
    rig.store
        .with_conn(|c| {
            c.execute(
                "UPDATE harness_runner_entry SET raw=NULL WHERE session_ref=?1",
                [&reference],
            )
        })
        .unwrap();
    rig.runner
        .store
        .install_test_reader(&reference, Arc::new(ProgramReader));
    refused(ask(&rig, "session.read", json!({})).await, READ);
}

#[tokio::test]
async fn an_import_into_a_switched_off_harness_names_the_switch() {
    let mut rig = stand_in::fixture();
    restart_without_it(&mut rig);
    let import = rig.runner.check_import_program(HARNESS).await;
    refused(import.map(|()| Value::Null), ", then import the chat again");
}

/// A name that no harness has is a mistake of the caller. One that is switched on and has no
/// host here is no switch to turn either.
#[tokio::test]
async fn only_a_harness_that_is_switched_off_is_said_to_be() {
    let mut rig = stand_in::fixture();
    rig.restart_with(Default::default());
    let names = BTreeMap::from([(host::PI.to_owned(), "Pi".to_owned())]);
    rig.runner.set_switched_off(names);
    for harness in [HARNESS, "opencoed"] {
        let refusal = rig.runner.host_for_harness(harness).err().unwrap();
        assert_eq!(refusal.code, "invalid_params");
        assert_eq!(
            refusal.message,
            format!("this module hosts no harness named {harness:?}")
        );
    }
    let sent = ask(&rig, "session.send", tests::send("first", "first")).await;
    assert_eq!(sent.unwrap_err().code, "invalid_params");
}
