//! The unfinished reply of a stopped run isn't part of the chat (runner contract
//! `stopped_reply`): Pi keeps it in its journal, no read shows it, and the model never gets
//! it.
use super::*;
use crate::runner::{Binding, Runner, KEEPS_STOPPED_REPLIES};
use std::sync::Arc;

/// What the stand-in model writes before it waits for the stop.
const HALF: &str = "Half of an answer";

async fn call(runner: &Runner, binding: &Binding, method: &str, params: Value) -> Value {
    open_tests::call_as(runner, binding, method, params)
        .await
        .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"))
}

/// Read the feed until it holds what `done` looks for.
async fn read_until(
    runner: &Runner,
    live: &mut crate::runner::Subscription,
    events: &mut Vec<Value>,
    what: &str,
    done: impl Fn(&[Value]) -> bool,
) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        for frame in runner.poll_later(live).await.unwrap() {
            if frame["event"]["type"].is_string() {
                events.push(frame["event"].clone());
            }
        }
        if done(events) {
            return;
        }
        assert!(Instant::now() < deadline, "{what}: {events:#?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn shown(events: &[Value]) -> String {
    events
        .iter()
        .filter(|event| event["type"] == "text_delta")
        .filter_map(|event| event["delta"].as_str())
        .collect()
}

/// Pi's own entry of the stopped reply.
fn aborted_entry(rig: &Rig, runner: &Runner) -> Value {
    use crate::runner::store::harness_content::ContentLocator;
    let session = runner.session(&rig.reference()).unwrap().unwrap();
    let Some(ContentLocator::Pi { file, .. }) = session.content.clone() else {
        panic!("the head has no journal");
    };
    std::fs::read_to_string(file)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .rfind(|entry| entry["message"]["stopReason"] == "aborted")
        .expect("Pi wrote no aborted reply")
}

/// The roles of the request that carries `text` last, after its system text, and its
/// messages as one text.
fn sent(rig: &Rig, text: &str) -> (Vec<String>, String) {
    let requests = open_tests::captures(rig.mock.1);
    let request = requests
        .iter()
        .find(|request| request["body"]["messages"].to_string().contains(text))
        .unwrap_or_else(|| panic!("no request with {text}"));
    let messages = request["body"]["messages"].as_array().unwrap();
    let roles = messages
        .iter()
        .filter_map(|message| message["role"].as_str())
        .filter(|role| !matches!(*role, "system" | "developer"))
        .map(str::to_owned)
        .collect();
    (roles, json!(messages).to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs pinned Pi in PI_BIN, Node, python3"]
async fn real_pi_answer_check_steer_follows_the_reply_that_did_not_see_it() {
    use thalamus_harness::ledger::ReceiptState;

    let rig = rig_with_commit("012345678".into()).await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    let mut plan = crate::tests::say_live::plan(&open_tests::provider(&rig.f));
    let reminder = "Check whether the latest question received a reply.";
    crate::tests::say_live::answer_check(&mut plan, "say", reminder);
    open_tests::set_attach_plan(&rig.f, plan.clone());
    let hosted = rig.start().await;
    rig.adopt_plan(&runner, plan).await;
    let first = "HOLD_TURN SAY_LIVE_TURN earlier answer";
    let next = "the later question";
    let started = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id":"earlier", "prompt":first}),
    )
    .await;
    rig.requested(first).await;
    assert!(!sent(&rig, first).1.contains(next));
    let steer = call(
        &runner,
        &core,
        "session.send",
        json!({"send_id":"later", "prompt": next, "delivery":"steer"}),
    )
    .await;
    assert_eq!(steer["run_id"], started["run_id"], "{steer}");
    let host = open_tests::host(&rig.f);
    until(
        "the steer to reach Pi while the reply is held",
        20,
        &rig.stderr,
        || {
            receipt_holding(&rig, &host, next).is_some_and(|receipt| {
                matches!(
                    receipt.state,
                    ReceiptState::HandedToHost | ReceiptState::Landed { .. }
                )
            })
        },
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(5);
    while pi_state(&rig, &runner).await["pendingMessageCount"]
        .as_u64()
        .unwrap_or(0)
        == 0
    {
        if receipt_holding(&rig, &host, next)
            .is_some_and(|receipt| matches!(receipt.state, ReceiptState::Landed { .. }))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Pi did not take the steer before release"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    open_tests::release_held_reply(rig.mock.1);
    let deadline = Instant::now() + Duration::from_secs(60);
    while !open_tests::captures(rig.mock.1)
        .iter()
        .any(|r| r["body"]["messages"].to_string().contains(next))
    {
        assert!(
            Instant::now() < deadline,
            "the next request did not carry the steer"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let session = runner.session(&rig.reference()).unwrap().unwrap();
    let Some(crate::runner::store::harness_content::ContentLocator::Pi { file, .. }) =
        &session.content
    else {
        panic!("the head has no journal");
    };
    let journal = std::fs::read_to_string(file).unwrap();
    let entries: Vec<Value> = journal
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let start = entries
        .iter()
        .position(|row| row["message"]["content"].to_string().contains(first))
        .unwrap();
    let steer = entries
        .iter()
        .position(|row| row["message"]["content"].to_string().contains(next))
        .unwrap();
    assert!(
        start < steer
            && entries[start + 1..steer]
                .iter()
                .any(|row| row["message"]["role"] == "assistant"
                    && row["message"]["content"].to_string().contains("call_say")),
        "Pi must store the in-flight tool call before the steer"
    );
    let status = open_tests::run_end(&runner, &core, &started["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    rig.requested(reminder).await;
    hosted.shutdown().await;
}

/// `text`, what the model or a reader gets, holds nothing of the stopped reply and no word
/// about the stop.
fn assert_unmentioned(text: &str) {
    let lower = text.to_lowercase();
    for word in [
        "half of",
        "call_half",
        "interrupted",
        "aborted",
        "cancelled",
    ] {
        assert!(!lower.contains(word), "{word}: {text}");
    }
}

/// Stopped in the middle of its words, while a call's arguments were still arriving, and by
/// a message that goes out at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_pi_a_stopped_reply_is_neither_shown_nor_sent() {
    let rig = rig_with_commit("012345678".into()).await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&runner, &open_tests::sqlite(&rig.f), &mc);
    let plan = open_tests::head_plan(true, false, false);
    open_tests::set_attach_plan(&rig.f, plan.clone());
    let hosted = rig.start().await;
    rig.adopt_plan(&runner, plan).await;
    let mut provider = core.clone();
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    // The list counts whether or not cut runs are resumed after a restart.
    runner.set_resume_after_restart(false);
    // The rig's own first turn.
    let mut stored = 2;
    for (at, prompt, interrupts) in [
        (0, "STOP_HALF_WAY first", false),
        (1, "STOP_HALF_WAY_CALL second", false),
        (2, "STOP_HALF_WAY third", true),
    ] {
        let mut live = runner
            .subscribe(&core, &json!({"from": "live", "live_ids": true}))
            .await
            .unwrap();
        let mut events = Vec::new();
        let turn = open_tests::went_out(
            &runner,
            &core,
            &json!({"send_id": format!("stop-{at}"), "prompt": prompt}),
        )
        .await;
        let run = &turn["run_id"];
        let whole = |events: &[Value]| {
            shown(events) == HALF
                && (at != 1
                    || events
                        .iter()
                        .any(|event| event["type"] == "tool_input_delta"))
        };
        read_until(&runner, &mut live, &mut events, "no words", whole).await;
        let answer = json!({"send_id": format!("next-{at}"), "prompt": format!("Another way {at}."),
            "delivery": if interrupts { "interrupt" } else { "queue" }});
        if interrupts {
            call(&runner, &core, "session.send", answer.clone()).await;
        } else {
            assert_eq!(
                call(&runner, &core, "run.cancel", json!({"run_id": run})).await,
                "ack"
            );
        }
        let finished = |events: &[Value]| {
            events
                .iter()
                .any(|event| event["type"] == "run_finished" && &event["run_id"] == run)
        };
        read_until(&runner, &mut live, &mut events, "no end", finished).await;
        // Pi wrote the reply down as stopped, and the runner had looked at it before it
        // announced the run's end.
        let kept = aborted_entry(&rig, &runner);
        let mid = kept["id"].as_str().unwrap().to_owned();
        assert!(kept.to_string().contains(HALF), "{kept}");
        let reference = rig.reference();
        assert!(runner
            .excluded_host_messages(&reference)
            .unwrap()
            .contains(&mid));
        assert!(!runner.message_stored(&reference, &mid).unwrap());
        let status = ended(&runner, &core, run, 20).await;
        assert_eq!(status["state"], "cancelled", "{status}");
        assert_eq!(status["usage"]["stopped_steps"], 1, "{status}");
        assert_eq!(status["final_step_finish_reason"], "aborted", "{status}");

        let next = open_tests::went_out(&runner, &core, &answer).await;
        let status = ended(&runner, &core, &next["run_id"], 30).await;
        assert_eq!(status["state"], "completed", "{status}");
        read_until(&runner, &mut live, &mut events, "no second end", |events| {
            events
                .iter()
                .any(|event| event["type"] == "run_finished" && event["run_id"] == next["run_id"])
        })
        .await;
        crate::runner_tests::assert_withdrawn_before_its_end(&events, run, &mid);
        assert!(
            !events.iter().any(|event| event["mid"] == mid.as_str()),
            "{events:#?}"
        );
        // The rig's own first turn, and then two prompts and one answer of each round.
        let round = ["user", "user", "assistant"];
        let rounds = round.iter().copied().cycle().take(3 * at + 2);
        let wanted: Vec<&str> = ["user", "assistant"].into_iter().chain(rounds).collect();
        let (roles, text) = sent(&rig, &format!("Another way {at}."));
        assert_eq!(roles, wanted, "{text}");
        assert_unmentioned(&text);
        let read = json!({"from_ordinal": 0, "include_display_facts": true});
        let display = json!({"limit": 50, "form": "display"});
        let entries = json!({"select": {"by": "after"}, "detail": "full"});
        let pages = [
            ("read", call(&runner, &core, "session.read", read).await),
            (
                "history",
                call(&runner, &core, "session.history", json!({"limit": 50})).await,
            ),
            (
                "history-display",
                call(&runner, &core, "session.history", display).await,
            ),
            (
                "entries",
                call(&runner, &provider, "session.entries", entries).await,
            ),
        ];
        // Readers get Pi's entries as Pi wrote them, and Pi names in each the entry before it.
        // So the next prompt's `parentId` is the stopped reply's id. Nothing else may hold it.
        let parent = json!({"parentId": mid}).to_string();
        let parent = parent.trim_matches(['{', '}']);
        for (name, page) in &pages {
            let text = page.to_string();
            assert_unmentioned(&text);
            let rest = text.replace(parent, "");
            if let Some(at) = rest.find(&mid) {
                let around: String = rest[..at].chars().rev().take(300).collect();
                let around: String = around.chars().rev().collect();
                panic!("{name} names the stopped reply after: {around}");
            }
        }
        crate::runner::stopped_usage_samples::assert_numbers_agree(&text, &pages[3].1);
        if at == 0 {
            let events = json!(events);
            let requests = open_tests::captures(rig.mock.1);
            let request = &requests.last().unwrap()["body"];
            let mut samples = vec![("live-events", &events), ("next-request", request)];
            samples.extend(pages.iter().map(|(name, page)| (*name, page)));
            crate::runner::stopped_usage_samples::record_stopped_reply("pi", &rig.data, &samples);
        }
        let ordinals: Vec<u64> = pages[0].1["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["ordinal"].as_u64().unwrap())
            .collect();
        stored += 3;
        let spoken = pages[0].1["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|entry| entry["role"] != "system")
            .count();
        assert_eq!(spoken, stored, "{}", pages[0].1);
        let wanted: Vec<u64> = (ordinals[0]..ordinals[0] + ordinals.len() as u64).collect();
        assert_eq!(ordinals, wanted, "{}", pages[0].1);
    }
    let export = call(
        &runner,
        &core,
        "session.export",
        json!({"session_ref": rig.reference()}),
    )
    .await;
    let export = std::fs::read_to_string(export["path"].as_str().unwrap()).unwrap();
    assert!(
        export.contains("Another way 2.") && !export.contains("Half of"),
        "{export}"
    );
    hosted.shutdown().await;
}

/// A chat with a stopped reply that a version before the rule stored: it stays, and later
/// requests repeat what went out before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_pi_a_stopped_reply_stored_before_the_rule_stays_as_it_was() {
    let rig = rig_with_capture("012345678".into(), None, true).await;
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let reference = rig.reference();
    KEEPS_STOPPED_REPLIES
        .lock()
        .unwrap()
        .insert(reference.clone());
    let mut live = runner
        .subscribe(&core, &json!({"from": "live", "live_ids": true}))
        .await
        .unwrap();
    let mut events = Vec::new();
    let turn = json!({"send_id": "stop", "prompt": "STOP_HALF_WAY"});
    let turn = open_tests::went_out(&runner, &core, &turn).await;
    read_until(&runner, &mut live, &mut events, "no words", |events| {
        shown(events) == HALF
    })
    .await;
    call(
        &runner,
        &core,
        "run.cancel",
        json!({"run_id": turn["run_id"]}),
    )
    .await;
    ended(&runner, &core, &turn["run_id"], 20).await;
    let mid = aborted_entry(&rig, &runner)["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(runner.message_stored(&reference, &mid).unwrap());
    let ask = async |n: u32| {
        let send = json!({"send_id": format!("ask-{n}"), "prompt": format!("Question {n}.")});
        let turn = open_tests::went_out(&runner, &core, &send).await;
        ended(&runner, &core, &turn["run_id"], 30).await;
        open_tests::captures(rig.mock.1).pop().unwrap()["body"]["messages"]
            .as_array()
            .unwrap()
            .clone()
    };
    let earlier = ask(1).await;
    KEEPS_STOPPED_REPLIES.lock().unwrap().remove(&reference);
    let later = ask(2).await;
    assert_eq!(later[..earlier.len()], earlier[..]);
    assert!(runner.message_stored(&reference, &mid).unwrap());
    hosted.shutdown().await;
}
