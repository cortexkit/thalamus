//! What a chat's requests get while the person has its harness switched off.
use super::*;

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
        json!(refusal),
        json!({
            "code":"harness_broken",
            "message":format!(
                "The Harness is switched off. Switch it on in Alfonso's settings, under Third-Party Harnesses{then}."
            ),
            "detail":off_detail((then == SEND).then_some("no")),
        })
    );
}

fn off_detail(started: Option<&str>) -> Value {
    let mut cause = json!({
        "code":"program_off","group":"settings","module":"llm-runner",
        "values":{"program":{"id":HARNESS}}
    });
    if let Some(started) = started {
        cause["started"] = json!(started);
    }
    json!({"subject":{"harness":HARNESS},"cause":"switched_off","causes":[cause]})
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

const ANSWER: &str = ", then send a message to go on";

fn assert_off(error: &Value, then: &str) {
    assert_eq!(error["class"], "host_unavailable", "{error}");
    assert_eq!(error["cause"], "switched_off", "{error}");
    assert_eq!(
        error["message"],
        format!("The Harness is switched off. Switch it on in Alfonso's settings, under Third-Party Harnesses{then}.")
    );
    assert_eq!(
        error["detail"],
        off_detail(Some(if then == SEND { "no" } else { "unknown" }))
    );
}

/// The person switched the harness off while a message waited. Nothing can hand it over, so it
/// ends as the module starts without the harness, and its run names the switch. It doesn't go
/// out by itself once the harness is on again: the person was told that it didn't.
#[tokio::test]
async fn a_message_that_waits_for_a_switched_off_harness_ends_and_names_the_switch() {
    let mut rig = stand_in::fixture();
    answered(&rig).await;
    let reference = stand_in::owner().session_ref().unwrap();
    // The program stops before the message reaches the harness.
    rig.runner.hold_host_handover_for_test(&reference);
    let sent = ask(&rig, "session.send", tests::send("second", "second"))
        .await
        .unwrap();
    assert_eq!(sent["state"], "pending", "{sent}");

    restart_without_it(&mut rig);
    rig.runner.recover_session(&reference).await.unwrap();
    let ended = second_message(&rig).await;
    assert_eq!(ended["state"], "not_delivered", "{ended}");
    assert_eq!(ended["reason"], "host_unavailable");
    assert_eq!(ended["run_id"], sent["run_id"]);
    let asked = json!({"run_id": sent["run_id"]});
    let run = ask(&rig, "run.result", asked.clone()).await.unwrap();
    let state = ask(&rig, "run.status", asked.clone()).await.unwrap();
    assert_eq!(state["state"], "error", "{state}");
    assert_eq!(state["error"], run["error"]);
    if std::env::var_os("THALAMUS_RUNNER_ENTRY_SAMPLES").is_some() {
        crate::runner::causes::without_causes_for_test(async {
            tests::record_runner_entry_sample(
                "waited.session.send_status.reply.json",
                &second_message(&rig).await,
            );
            tests::record_runner_entry_sample(
                "waited.run.status.reply.json",
                &ask(&rig, "run.status", asked).await.unwrap(),
            );
        })
        .await;
    }
    assert_eq!(run["state"], "error", "{run}");
    assert_off(&run["error"], SEND);

    rig.restart_with(BTreeMap::from([(
        HARNESS.to_owned(),
        rig.host.clone() as Arc<dyn host::Host>,
    )]));
    rig.runner.recover_session(&reference).await.unwrap();
    rig.observe(&reference).await;
    assert_eq!(second_message(&rig).await["state"], "not_delivered");
}

/// A chat whose answer the module's restart cut, with messages of each kind behind it.
async fn cut_with_a_queue() -> (stand_in::Fixture, Value) {
    let rig = stand_in::fixture();
    rig.runner.set_resume_after_restart(true);
    rig.runner.set_session_holds(true);
    answered(&rig).await;
    let reference = stand_in::owner().session_ref().unwrap();
    let running = ask(&rig, "session.send", tests::send("second", "second"))
        .await
        .unwrap();
    rig.handover_finished(&reference).await;
    rig.observe(&reference).await;
    for (id, delivery) in [
        ("queued", json!("queue")),
        ("chosen", json!(["idle_start"])),
    ] {
        let mut send = tests::send(id, id);
        send["delivery"] = delivery;
        ask(&rig, "session.send", send).await.unwrap();
    }
    rig.host.stop_turn(&rig.host.only());
    let cut = rig.runner.seal_session_restart(&reference, "host_exited");
    cut.await.unwrap();
    (rig, running["run_id"].clone())
}

async fn assert_all_ended(rig: &stand_in::Fixture, run: &Value) {
    let status = ask(rig, "run.status", json!({"run_id": run}))
        .await
        .unwrap();
    assert_eq!(status["state"], "error", "{status}");
    assert_off(&status["error"], ANSWER);
    for id in ["queued", "chosen"] {
        let send = ask(rig, "session.send_status", json!({"send_id": id}));
        let send = send.await.unwrap();
        assert_eq!(send["state"], "not_delivered", "{send}");
        let its = ask(rig, "run.status", json!({"run_id": send["run_id"]}));
        assert_off(&its.await.unwrap()["error"], SEND);
    }
}

/// Without this, the chat says that it works for as long as the harness is off, its live
/// connection is refused, and nobody can reach the messages behind the answer.
#[tokio::test]
async fn an_answer_whose_harness_is_switched_off_ends_with_what_waits_behind_it() {
    let (mut rig, run) = cut_with_a_queue().await;
    let reference = stand_in::owner().session_ref().unwrap();
    restart_without_it(&mut rig);
    rig.runner.set_resume_after_restart(true);
    rig.runner.recover_session(&reference).await.unwrap();
    assert_all_ended(&rig, &run).await;

    let prompts = rig.host.session(|session| session.rows.len());
    rig.restart_with(BTreeMap::from([(
        HARNESS.to_owned(),
        rig.host.clone() as Arc<dyn host::Host>,
    )]));
    rig.runner.set_resume_after_restart(true);
    rig.runner.recover_session(&reference).await.unwrap();
    rig.observe(&reference).await;
    assert_eq!(rig.host.session(|session| session.rows.len()), prompts);
}

/// Neither needs the harness: a chat that has its owner says so when it is adopted once more,
/// and a change of the plan waits for the next turn.
#[tokio::test]
async fn a_plan_change_and_a_repeated_adoption_are_answered_without_the_harness() {
    let rig = switched_off().await;
    let reference = stand_in::owner().session_ref().unwrap();
    rig.runner.recover_session(&reference).await.unwrap();
    let adopt = json!({"plan": first_message()["plan"], "send_id": "adopted"});
    let adopted = ask(&rig, "session.adopt", adopt).await.unwrap();
    assert_eq!(adopted["owner_bound"], true, "{adopted}");

    let change = json!({"plan": tests::worker_plan(), "generation": 1, "policy": "immediately"});
    let kept = ask(&rig, "session.refresh", change).await.unwrap();
    assert_eq!(kept["accepted_generation"], 1, "{kept}");
    assert_eq!(kept["applies_from_next_run"], true, "{kept}");
}

/// A harness that a holder kept over the restart is stopped only after the chat was looked at.
#[tokio::test]
async fn an_answer_that_is_cut_after_the_start_ends_at_the_next_look() {
    let (mut rig, run) = cut_with_a_queue().await;
    let reference = stand_in::owner().session_ref().unwrap();
    // As the held program's answer stands until it is stopped.
    let restarts = |rig: &stand_in::Fixture, cut: bool| {
        let id = run.as_str().unwrap();
        rig.runner
            .store
            .write(&reference, |tx| {
                let mut run: RunRecord = tx.run(id)?.unwrap();
                run.restart = cut.then(|| restart::Restart::cut(None, None, 1));
                tx.put_run(id, &run)
            })
            .unwrap();
    };
    restarts(&rig, false);
    restart_without_it(&mut rig);
    rig.runner.set_resume_after_restart(true);
    rig.runner.recover().await.unwrap();
    let status = ask(&rig, "run.status", json!({"run_id": run}))
        .await
        .unwrap();
    assert_eq!(status["state"], "active", "{status}");
    restarts(&rig, true);
    rig.runner.sweep().await;
    assert_all_ended(&rig, &run).await;
}

/// A chat on hold says nothing before it is woken, also not that its harness is off.
#[tokio::test]
async fn a_chat_on_hold_keeps_its_answer_and_messages_until_it_is_woken() {
    let (mut rig, run) = cut_with_a_queue().await;
    let reference = stand_in::owner().session_ref().unwrap();
    let hold = |on: bool, rev: u64| json!({"on": on, "rev": rev, "reason": "agent_asleep"});
    ask(&rig, "session.hold", hold(true, 1)).await.unwrap();
    restart_without_it(&mut rig);
    rig.runner.set_resume_after_restart(true);
    rig.runner.set_session_holds(true);
    rig.runner.recover().await.unwrap();
    rig.runner.sweep().await;
    let status = ask(&rig, "run.status", json!({"run_id": run}))
        .await
        .unwrap();
    assert!(status["error"].is_null(), "{status}");
    let queued = ask(&rig, "session.send_status", json!({"send_id": "queued"}));
    assert_eq!(queued.await.unwrap()["state"], "pending");

    ask(&rig, "session.hold", hold(false, 2)).await.unwrap();
    rig.runner.sweep().await;
    assert_all_ended(&rig, &run).await;
    assert!(rig.runner.recovery_ready(&reference).is_ok());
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
