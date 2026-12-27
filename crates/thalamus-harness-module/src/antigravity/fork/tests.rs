use super::*;
use cortexkit_role_llm_runner::{errors, ops};
use rig::*;
use serde::Deserialize;
use serde_json::value::RawValue;
use std::{collections::BTreeMap, time::Duration};

mod rig;

/// The members of an envelope's request as the bytes they went out as.
fn members(request: &str) -> BTreeMap<String, Box<RawValue>> {
    #[derive(Deserialize)]
    struct Envelope {
        request: BTreeMap<String, Box<RawValue>>,
    }
    serde_json::from_str::<Envelope>(request).unwrap().request
}

/// `fork`'s contents after `base`'s, once they are proven to start with the same bytes.
fn appended(base: &str, fork: &str) -> Value {
    let (base, fork) = (members(base), members(fork));
    let kept = base["contents"].get().strip_suffix(']').unwrap();
    let more = fork["contents"]
        .get()
        .strip_prefix(kept)
        .unwrap_or_else(|| panic!("the fork's contents don't start with the base's: {fork:?}"));
    serde_json::from_str(&format!("[{}", more.strip_prefix(',').unwrap())).unwrap()
}

fn user(text: &str) -> Value {
    json!({"role": "user", "parts": [{"text": text}]})
}

fn model(text: &str) -> Value {
    json!({"role": "model", "parts": [{"text": text}]})
}

/// Every place at which two JSON values differ.
fn differences(at: &str, one: &Value, other: &Value, found: &mut Vec<String>) {
    match (one, other) {
        (Value::Object(one), Value::Object(other)) => {
            let names: std::collections::BTreeSet<_> = one.keys().chain(other.keys()).collect();
            for name in names {
                let null = Value::Null;
                let (one, other) = (
                    one.get(name).unwrap_or(&null),
                    other.get(name).unwrap_or(&null),
                );
                differences(&format!("{at}/{name}"), one, other, found);
            }
        }
        _ if one != other => found.push(at.to_owned()),
        _ => {}
    }
}

fn freeze_account(rig: &Rig, fork: &str) {
    rig.edit_fork(fork, |fork| {
        fork.account = Some(crate::runner::fork::FrozenAccount {
            account_id: ACCOUNT.into(),
            credential_id: CREDENTIAL.into(),
            provider: PROVIDER.into(),
            model: MODEL.into(),
            head_key: fork.session_ref.clone(),
        });
    });
}

/// Routing that admits the chat's account and takes reports of a backoff.
fn routing(rig: &Rig) -> Arc<crate::routing::tests::Fake> {
    let fake = crate::routing::tests::Fake::new();
    *fake.answer.lock().unwrap() =
        Ok(json!({"account": {"account_id": ACCOUNT, "credential_id": CREDENTIAL}}));
    *fake.capabilities.lock().unwrap() =
        Some([cortexkit_role_routing::capabilities::OBSERVE_BACKOFF.to_owned()].into());
    rig.module
        .runner
        .set_routing(crate::routing::Relay::new(fake.clone()));
    fake
}

#[tokio::test]
async fn a_forks_request_is_the_bases_bytes_with_its_own_items_after_the_contents() {
    let rig = Rig::new().await;
    rig.turn(says("Notes read.")).await;
    let base = rig
        .turn(answer(
            &[
                json!({"text": "Thinking.", "thought": true}),
                json!({"text": "Went "}),
                json!({"text": "on."}),
                json!({"text": "", "thoughtSignature": "ZW5k"}),
            ],
            "STOP",
        ))
        .await;
    let fork = rig.prepare().await.unwrap();
    rig.google.will([says("§7§ A side answer.")]);
    let reply = rig.ask(&fork, "ask-1", "And now?").await.unwrap();
    assert_eq!(reply["answer"], "A side answer.", "without the number");
    assert_eq!(reply["finish"], "end_turn");
    assert_eq!(reply["usage"]["cached_input_tokens"], 900, "{reply}");

    let sent = rig.google.requests().pop().unwrap();
    let went_on = json!({"role": "model", "parts": [
        {"text": "Thinking.", "thought": true},
        {"text": "Went on.", "thoughtSignature": "ZW5k"}]});
    assert_eq!(appended(&base, &sent), json!([went_on, user("And now?")]));
    // Up to the last item the request is one run of the same bytes.
    let from_request = |text: &str| text[text.find("\"request\":").unwrap()..].to_owned();
    let (old, new) = (from_request(&base), from_request(&sent));
    let shared = old.find("],\"systemInstruction\"").unwrap();
    assert_eq!(old[..shared], new[..shared]);
    for (name, value) in members(&base) {
        if name != "contents" && name != "labels" {
            assert_eq!(value.get(), members(&sent)[&name].get(), "{name}");
        }
    }
    let read = |text: &str| serde_json::from_str::<Value>(text).unwrap();
    let mut found = Vec::new();
    differences("", &read(&base), &read(&sent), &mut found);
    assert_eq!(
        found,
        [
            "/request/contents",
            "/request/labels/last_step_index",
            "/request/labels/request_id",
            "/request/labels/trajectory_id",
            "/requestId",
        ]
    );
}

/// A chat's own requests repeat the model's thinking unless the chat has a compaction
/// provider. A fork does what its base's request did, in every item it adds and for as long
/// as it lives, also when the chat gets or loses its provider meanwhile.
#[tokio::test]
async fn a_fork_repeats_thinking_exactly_when_its_bases_chat_had_no_compaction_provider() {
    let thinks = |text: &str| json!({"text": text, "thought": true});
    for has_provider in [false, true] {
        let rig = Rig::new().await;
        let switch = |on| {
            let provider = &rig.services.has_provider;
            provider.store(on, std::sync::atomic::Ordering::SeqCst);
        };
        switch(has_provider);
        let words = |text: &str| json!({"text": text, "thoughtSignature": "c2ln"});
        let reply = |thought: &str, text: &str| answer(&[thinks(thought), words(text)], "STOP");
        let base = rig.turn(reply("One.", "First.")).await;
        let fork = rig.prepare().await.unwrap();
        switch(!has_provider);
        rig.turn(says("A later turn.")).await;
        let call = json!({"functionCall": {"name": "mcp_thalamus_echo", "args": {"text": "a"}},
            "thoughtSignature": "Y2FsbA=="});
        rig.google.will([
            answer(&[thinks("Two."), words("Look."), call.clone()], "STOP"),
            reply("Three.", "Third."),
            reply("Four.", "Fourth."),
        ]);
        let first = rig.ask_with_tools(&fork, "ask-1").await.unwrap();
        assert_eq!(first["answer"], "Third.");
        let item = |thought: &str, mut parts: Vec<Value>| {
            if !has_provider {
                parts.insert(0, thinks(thought));
            }
            json!({"role": "model", "parts": parts})
        };
        let last = rig.google.requests().pop().unwrap();
        assert_eq!(
            appended(&base, &last),
            json!([
                item("One.", vec![words("First.")]),
                user("Answer briefly.\n\nWhat does it say?"),
                item("Two.", vec![words("Look."), call]),
                results("mcp_thalamus_echo", "ECHO a"),
            ]),
            "has_provider: {has_provider}"
        );
        rig.ask(&fork, "ask-2", "And?").await.unwrap();
        let last = rig.google.requests().pop().unwrap();
        assert_eq!(
            appended(&base, &last),
            json!([
                item("One.", vec![words("First.")]),
                user("What does it say?"),
                item("Three.", vec![words("Third.")]),
                user("And?"),
            ]),
            "has_provider: {has_provider}"
        );
    }
}

#[tokio::test]
async fn a_base_stays_where_it_was_taken_also_after_a_restart() {
    let mut rig = Rig::new().await;
    let base = rig.turn(says("Notes read.")).await;
    let fork = rig.prepare().await.unwrap();
    rig.turn(says("A later turn.")).await;
    let signed = json!({"text": "One.", "thoughtSignature": "b25l"});
    rig.google.will([
        answer(std::slice::from_ref(&signed), "STOP"),
        says("Two."),
        says("Three."),
    ]);
    rig.ask(&fork, "ask-1", "First?").await.unwrap();
    let first = rig.google.requests().pop().unwrap();
    assert_eq!(
        appended(&base, &first),
        json!([model("Notes read."), user("First?")])
    );
    // The fork's own answer goes back as it came, with its signature.
    let again = [
        model("Notes read."),
        user("First?"),
        json!({"role": "model", "parts": [signed]}),
        user("Second?"),
    ];
    rig.ask(&fork, "ask-2", "Second?").await.unwrap();
    let second = rig.google.requests().pop().unwrap();
    assert_eq!(appended(&base, &second), json!(again));

    rig.restart().await;
    rig.ask(&fork, "ask-3", "Third?").await.unwrap();
    let third = rig.google.requests().pop().unwrap();
    let mut all = again.to_vec();
    all.extend([model("Two."), user("Third?")]);
    assert_eq!(appended(&base, &third), json!(all));
    // A restarted module keeps no request, so it prepares no new fork before the next turn.
    let refused = rig.prepare().await.unwrap_err();
    assert_eq!(refused.code, errors::FORK_BASE_UNAVAILABLE);
}

/// Only an answer that ended the turn joins the base. One that Google cut before its first
/// word did not: the agent throws it away and asks again.
#[tokio::test]
async fn an_answer_that_is_unfinished_or_asks_for_a_tool_stays_out_of_the_base() {
    for (case, reply) in [
        ("a call", calls("mcp_thalamus_echo", json!({"text": "a"}))),
        (
            "the output limit while thinking",
            answer(&[json!({"text": "Hm.", "thought": true})], "MAX_TOKENS"),
        ),
        ("a broken stream", cut("Half")),
    ] {
        let rig = Rig::new().await;
        let base = rig.turn(reply).await;
        let fork = rig.prepare().await.unwrap();
        rig.google.will([says("Yes.")]);
        rig.ask(&fork, "ask-1", "Q?").await.unwrap();
        let sent = rig.google.requests().pop().unwrap();
        assert_eq!(appended(&base, &sent), json!([user("Q?")]), "{case}");
    }
}

/// The agent keeps an answer cut at Google's output limit once it has words, and repeats it in
/// its next request. So does a side question.
#[tokio::test]
async fn an_answer_cut_at_the_output_limit_joins_the_base() {
    let rig = Rig::new().await;
    let base = rig
        .turn(answer(&[json!({"text": "Half"})], "MAX_TOKENS"))
        .await;
    let fork = rig.prepare().await.unwrap();
    rig.google.will([says("Yes.")]);
    rig.ask(&fork, "ask-1", "Q?").await.unwrap();
    let sent = rig.google.requests().pop().unwrap();
    assert_eq!(appended(&base, &sent), json!([model("Half"), user("Q?")]));
}

/// A fork prepared while the chat's answer is still coming goes without it, also when the
/// answer is whole by the time of the question. The chat isn't held up by any of it.
#[tokio::test]
async fn a_fork_during_the_chats_answer_goes_without_that_answer() {
    let rig = Rig::new().await;
    let (reply, release) = held("Still ", "writing.");
    let turn = rig.turn(reply);
    tokio::pin!(turn);
    let fork = tokio::select! {
        _ = &mut turn => panic!("the chat's turn ended early"),
        fork = async {
            rig.google.wait_for(1).await;
            rig.prepare().await.unwrap()
        } => fork,
    };
    rig.google.will([says("Meanwhile.")]);
    let asked = tokio::select! {
        _ = &mut turn => panic!("the chat's turn ended early"),
        asked = rig.ask(&fork, "ask-1", "Q?") => asked.unwrap(),
    };
    assert_eq!(asked["answer"], "Meanwhile.");
    release.notify_one();
    let base = turn.await;
    rig.google.will([says("After.")]);
    rig.ask(&fork, "ask-2", "R?").await.unwrap();
    let sent = rig.google.requests().pop().unwrap();
    assert_eq!(
        appended(&base, &sent),
        json!([user("Q?"), model("Meanwhile."), user("R?")])
    );
}

/// Taking the base needs a moment, in which the chat goes on. What it does after the moment the
/// fork was asked for isn't in the base: neither the end of an answer nor a newer request.
#[tokio::test]
async fn a_base_has_nothing_that_the_chat_did_after_the_fork_was_asked_for() {
    // A moment with whole milliseconds between it and everything around it.
    async fn moment() -> u64 {
        tokio::time::sleep(Duration::from_millis(5)).await;
        let now = crate::now().0;
        tokio::time::sleep(Duration::from_millis(5)).await;
        now
    }
    let rig = Rig::new().await;
    let (reply, release) = held("Still ", "writing.");
    let turn = rig.turn(reply);
    tokio::pin!(turn);
    let during_the_answer = tokio::select! {
        _ = &mut turn => panic!("the chat's turn ended early"),
        at = async {
            rig.google.wait_for(1).await;
            moment().await
        } => at,
    };
    release.notify_one();
    turn.await;
    let after_the_answer = moment().await;
    rig.turn(says("A later turn.")).await;

    let lane = rig.module.host.fork_lane().unwrap();
    for (name, at, answered) in [
        ("during", during_the_answer, false),
        ("after", after_the_answer, true),
        ("newest", moment().await, true),
    ] {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let base = lane.wait_base(&rig.reference, at, deadline).await.unwrap();
        let path = rig.folder.join(name);
        lane.save_base(&base, &path, "head", name).unwrap();
        let saved = ForkBase::load(&path, "head", name).unwrap();
        assert_eq!(saved.answer_joins(), answered, "{name}");
        // The chat's second request repeats the prompt that followed the first answer.
        let body = String::from_utf8_lossy(&std::fs::read(&path).unwrap()).into_owned();
        assert_eq!(body.contains("Go on 0."), name == "newest", "{name}");
    }
}

/// The requests kept as bases for side questions hold a chat's whole prompt, so they are dropped
/// when the chat is deleted.
#[tokio::test]
async fn a_deleted_chat_leaves_none_of_its_requests_in_memory() {
    let rig = Rig::new().await;
    rig.turn(says("Notes read.")).await;
    let lane = rig.module.host.fork_lane().unwrap();
    assert!(lane.has_base(&rig.reference));
    let chat = rig.module.runner.session(&rig.reference).unwrap().unwrap();
    let id = thalamus_harness::contract::SessionId(chat.session.clone());
    let host: &dyn crate::runner::host::Host = &*rig.module.host;
    assert!(host.delete_recorded(&chat.key, &id, &chat.launch).await);
    assert!(!lane.has_base(&rig.reference));
}

#[tokio::test]
async fn without_a_planner_request_no_fork_is_prepared_and_nothing_is_sent() {
    let rig = Rig::new().await;
    let refused = rig.prepare().await.unwrap_err();
    assert_eq!(refused.code, errors::FORK_BASE_UNAVAILABLE);
    // A title the agent asks for itself is no request of the chat.
    rig.google.will([says("A title")]);
    let title = "You are a conversation title generator. Return a title.";
    rig.chat(json!({"contents": [user("Read the notes.")],
        "systemInstruction": {"parts": [{"text": title}]}}))
        .await;
    let refused = rig.prepare().await.unwrap_err();
    assert_eq!(refused.code, errors::FORK_BASE_UNAVAILABLE);
    assert_eq!(rig.google.requests().len(), 1, "only the title's request");
}

/// A fork whose saved base is gone takes no other one.
#[tokio::test]
async fn a_lost_base_is_not_replaced_by_the_chats_newer_request() {
    let rig = Rig::new().await;
    rig.turn(says("Notes read.")).await;
    let fork = rig.prepare().await.unwrap();
    let files = rig.files(&fork);
    assert_eq!(files.len(), 1);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&files[0]).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    std::fs::remove_file(&files[0]).unwrap();
    let refused = rig.ask(&fork, "ask-1", "Q?").await.unwrap_err();
    assert_eq!(refused.code, errors::FORK_BASE_UNAVAILABLE);
    assert_eq!(rig.google.requests().len(), 1);
}

#[tokio::test]
async fn a_hold_or_a_refusal_of_routing_sends_nothing() {
    for (answer, code) in [
        ("account_hold", errors::FORK_ACCOUNT_HELD),
        ("account_not_allowed", errors::FORK_ACCOUNT_BLOCKED),
    ] {
        for tools in [false, true] {
            let rig = Rig::new().await;
            rig.turn(says("Notes read.")).await;
            let fork = rig.prepare().await.unwrap();
            freeze_account(&rig, &fork);
            let fake = routing(&rig);
            *fake.answer.lock().unwrap() = Err(json!({"code": answer}));
            let refused = if tools {
                rig.ask_with_tools(&fork, "ask-1").await
            } else {
                rig.ask(&fork, "ask-1", "Q?").await
            };
            assert_eq!(refused.unwrap_err().code, code);
            assert_eq!(rig.google.requests().len(), 1, "only the chat's request");
        }
    }
}

#[tokio::test]
async fn a_tool_call_without_permission_ends_the_fork_with_the_text_before_it() {
    let rig = Rig::new().await;
    rig.turn(says("Notes read.")).await;
    let fork = rig.prepare().await.unwrap();
    rig.google
        .will([calls("mcp_thalamus_echo", json!({"text": "a"}))]);
    let reply = rig.ask(&fork, "ask-1", "Q?").await.unwrap();
    assert_eq!(reply["finish"], "tool_call_refused");
    assert_eq!(reply["answer"], "Let me look.");
    let refused = rig.ask(&fork, "ask-2", "R?").await.unwrap_err();
    assert_eq!(refused.code, errors::FORK_ENDED);
    assert_eq!(rig.google.requests().len(), 2);
    assert!(rig.echo.calls.lock().unwrap().is_empty());
}

fn results(name: &str, output: &str) -> Value {
    json!({"role": "user", "parts": [
        {"functionResponse": {"name": name, "response": {"output": output}}}]})
}

fn called(name: &str, args: Value) -> Value {
    json!({"role": "model", "parts": [
        {"text": "Let me look."},
        {"functionCall": {"name": name, "args": args}, "thoughtSignature": "Y2FsbA=="}]})
}

const UNAVAILABLE: &str = "This tool isn't available on a quick question.";

/// A listed read-only tool runs and the same request goes on with the call and its result.
/// A tool the ask doesn't list, and one that writes, get the fixed refusal and never run.
#[tokio::test]
async fn an_allowed_tool_runs_and_any_other_is_refused_while_the_fork_goes_on() {
    let rig = Rig::new().await;
    let base = rig.turn(says("Notes read.")).await;
    let fork = rig.prepare().await.unwrap();
    let args = json!({"text": "notes", "toolSummary": "Read"});
    rig.google.will([
        calls("mcp_thalamus_echo", args.clone()),
        calls("mcp_thalamus_write", json!({})),
        calls("list_dir", json!({})),
        says("It says notes."),
        says("Done."),
    ]);
    let reply = rig.ask_with_tools(&fork, "ask-1").await.unwrap();
    assert_eq!(reply["answer"], "It says notes.", "{reply}");
    assert_eq!(reply["finish"], "end_turn");
    assert_eq!(reply["usage"]["cached_input_tokens"], 3600);
    let run = rig.echo.calls.lock().unwrap().clone();
    assert_eq!(run.len(), 1, "{run:?}");
    assert_eq!(run[0]["arguments"], json!({"text": "notes"}));
    assert_eq!(run[0]["fork_id"], json!(fork));
    let question = user("Answer briefly.\n\nWhat does it say?");
    let whole = json!([
        model("Notes read."),
        question,
        called("mcp_thalamus_echo", args),
        results("mcp_thalamus_echo", "ECHO notes"),
        called("mcp_thalamus_write", json!({})),
        results("mcp_thalamus_write", UNAVAILABLE),
        called("list_dir", json!({})),
        results("list_dir", UNAVAILABLE),
    ]);
    let last = rig.google.requests().pop().unwrap();
    assert_eq!(appended(&base, &last), whole);
    // The next question carries the first one and its last answer, not the calls between.
    rig.ask(&fork, "ask-2", "Sure?").await.unwrap();
    let next = rig.google.requests().pop().unwrap();
    assert_eq!(
        appended(&base, &next),
        json!([
            model("Notes read."),
            user("What does it say?"),
            model("It says notes."),
            user("Sure?")
        ])
    );
}

#[tokio::test]
async fn a_fork_with_tools_stops_at_its_eighth_request() {
    let rig = Rig::new().await;
    let base = rig.turn(says("Notes read.")).await;
    let fork = rig.prepare().await.unwrap();
    let echo = || calls("mcp_thalamus_echo", json!({"text": "a"}));
    rig.google.will((0..8).map(|_| echo()));
    let reply = rig.ask_with_tools(&fork, "ask-1").await.unwrap();
    assert_eq!(reply["finish"], "step_limit", "{reply}");
    assert_eq!(reply["answer"], "Let me look.");
    let sent = rig.google.requests();
    assert_eq!(sent.len(), 1 + 8);
    assert_eq!(rig.echo.calls.lock().unwrap().len(), 7);
    let items = appended(&base, sent.last().unwrap());
    let last = items.as_array().unwrap().last().unwrap();
    assert_eq!(
        last["parts"][1],
        json!({"text": "Answer now from what you have; no more tools."})
    );
    // Each request has a row of its own, under the fork's session.
    let child = rig.fork(&fork).child;
    let rows = rig.rows(1 + 8).await;
    let of_fork = rows.iter().filter(|row| row["session"] == json!(child));
    assert_eq!(of_fork.count(), 8, "{rows:?}");
}

/// The chat's next request is the same bytes whether or not a side question was asked. Only
/// the time inside its request id can differ between two runs.
#[tokio::test]
async fn the_chats_next_request_is_the_same_with_and_without_a_fork() {
    let mut seen = Vec::new();
    for fork in [false, true] {
        let rig = Rig::new().await;
        rig.turn(says("Notes read.")).await;
        if fork {
            let id = rig.prepare().await.unwrap();
            rig.google.will([says("One."), says("Two.")]);
            rig.ask(&id, "ask-1", "First?").await.unwrap();
            rig.ask(&id, "ask-2", "Second?").await.unwrap();
        }
        let next = rig.turn(says("Went on.")).await;
        let id = members_id(&next);
        let time = id.split('/').nth(2).unwrap().to_owned();
        assert!(time.parse::<u64>().is_ok(), "{id}");
        seen.push(next.replacen(&time, "TIME", 1));
        let rows = rig.rows(if fork { 4 } else { 2 }).await;
        let main = rows.iter().filter(|row| row["kind"] == "main").count();
        assert_eq!(main, 2, "the chat's own rows: {rows:?}");
    }
    assert_eq!(seen[0], seen[1]);
}

fn members_id(request: &str) -> String {
    let request: Value = serde_json::from_str(request).unwrap();
    request["requestId"].as_str().unwrap().to_owned()
}

/// A fork's files go when it ends, and also when it ended before a start with Antigravity
/// switched off.
#[tokio::test]
async fn a_forks_files_go_with_it_also_when_antigravity_is_switched_off() {
    let rig = Rig::new().await;
    rig.turn(says("Notes read.")).await;
    let mut forks = Vec::new();
    for _ in 0..3 {
        let fork = rig.prepare().await.unwrap();
        rig.google.will([says("Yes.")]);
        rig.ask(&fork, "ask-1", "Q?").await.unwrap();
        assert_eq!(rig.files(&fork).len(), 2, "the base and the answers");
        forks.push(fork);
    }
    let [ended, later, live] = &forks[..] else {
        unreachable!()
    };
    let end = |fork: &str| json!({"fork_id": fork});
    rig.call(ops::SESSION_FORK_END, end(ended)).await.unwrap();
    rig.module.runner.fork_retention().await;
    assert!(rig.files(ended).is_empty());
    assert_eq!(rig.files(later).len(), 2);

    rig.call(ops::SESSION_FORK_END, end(later)).await.unwrap();
    let runner = rig.restart_without_antigravity().await;
    runner.fork_retention().await;
    assert!(rig.files(later).is_empty());
    assert_eq!(
        rig.files(live).len(),
        2,
        "a fork that is still open keeps them"
    );
}

/// The watcher's pass after a start removes what no live fork owns.
#[tokio::test]
async fn files_without_a_live_fork_are_removed_after_a_start() {
    let rig = Rig::new().await;
    rig.turn(says("Notes read.")).await;
    let live = rig.prepare().await.unwrap();
    let orphan = "fork_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    for ending in ["base-v1", "answers-v1"] {
        std::fs::write(rig.folder.join(format!("{orphan}.{ending}")), b"left over").unwrap();
    }
    rig.module.runner.sweep().await;
    assert!(rig.files(orphan).is_empty());
    assert_eq!(rig.files(&live).len(), 1);
}

#[tokio::test]
async fn each_request_of_a_fork_has_one_row_under_the_forks_session_and_none_under_the_chats() {
    let rig = Rig::new().await;
    rig.turn(says("Notes read.")).await;
    let fork = rig.prepare().await.unwrap();
    rig.google
        .will([says("One."), refused(429, "RATE_LIMIT_EXCEEDED")]);
    rig.ask(&fork, "ask-1", "First?").await.unwrap();
    let failed = rig.ask(&fork, "ask-2", "Second?").await.unwrap();
    assert_eq!(failed["finish"], "model_error");
    let child = rig.fork(&fork).child;
    assert!(child.starts_with("ag-fork-"), "{child}");
    let rows = rig.rows(3).await;
    let (of_fork, of_chat): (Vec<_>, Vec<_>) =
        rows.iter().partition(|row| row["session"] == json!(child));
    assert_eq!(of_chat.len(), 1, "{rows:?}");
    assert_eq!(of_chat[0]["kind"], "main");
    assert_eq!(of_fork.len(), 2, "{rows:?}");
    let expected = [
        ("completed", "fork_answer"),
        ("failed", "failed_before_row"),
    ];
    for (row, (outcome, kind)) in of_fork.iter().zip(expected) {
        assert_eq!(row["kind"], kind);
        assert_eq!(row["harness"], "antigravity");
        assert_eq!(row["model"], MODEL);
        assert_eq!(row["credential"], CREDENTIAL);
        assert_eq!(row["outcome"], outcome);
    }
    assert_eq!(
        of_fork[0]["usage"],
        json!({"usage_by_model": [{"model_used": MODEL, "usage": {"input_tokens": 100,
            "output_tokens": 7, "cached_input_tokens": 900, "reasoning_tokens": 5}}],
            "reasoning_included_in_output": false})
    );
}

/// What Google says of the account reaches routing once, under the attempt's own admission,
/// and never as a report of the chat's run.
#[tokio::test]
async fn stopped_fork_antigravity_keeps_reported_input_and_prices_partial_text() {
    let rig = Rig::new().await;
    rig.turn(says("The head is ready.")).await;
    let id = rig.prepare().await.unwrap();
    rig.module
        .runner
        .fork_host(crate::runner::host::ANTIGRAVITY)
        .unwrap()
        .forks()
        .set_test_ask_limit(std::time::Duration::from_secs(1));
    rig.google.will([rig::held_with_input("abcdefgh")]);
    let reply = rig.ask_with_tools(&id, "cut").await.unwrap();
    assert_eq!(reply["finish"], "model_error");
    assert_eq!(reply["usage"]["input_tokens"], 59);
    let child = rig.fork(&id).child;
    let rows: Vec<_> = rig
        .rows(2)
        .await
        .into_iter()
        .filter(|row| row["session"] == child)
        .collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["outcome"], "cut");
    let usage = &rows[0]["usage"];
    assert_eq!(usage["usage"]["input_tokens"], 59);
    assert_eq!(usage["usage"]["output_tokens"], 2);
    assert_eq!(reply["usage"]["output_tokens"], 2);
    assert_eq!(usage["estimated"], json!(["output_tokens"]));
}

#[tokio::test]
async fn routing_hears_once_of_an_account_a_forks_request_found_full_or_suspended() {
    for (status, reason, kind) in [
        (429, "QUOTA_EXHAUSTED", "account_limit_exhausted"),
        (429, "RATE_LIMIT_EXCEEDED", "transient_backoff"),
        (403, "TOS_VIOLATION", "signed_out"),
    ] {
        let rig = Rig::new().await;
        rig.turn(says("Notes read.")).await;
        let fork = rig.prepare().await.unwrap();
        freeze_account(&rig, &fork);
        let chat_reports = rig.services.chat_reports.lock().unwrap().len();
        let fake = routing(&rig);
        rig.google.will([refused(status, reason)]);
        let reply = rig.ask(&fork, "ask-1", "Q?").await.unwrap();
        assert_eq!(reply["finish"], "model_error", "{reason}");
        let told = fake.observations(2).await;
        let kinds: Vec<_> = told.iter().map(|told| told["kind"].clone()).collect();
        assert_eq!(kinds, [json!(kind), json!("run_finished")], "{told:?}");
        let admission = told[0]["admission_id"].as_str().unwrap();
        assert!(admission.starts_with("fork:"), "{told:?}");
        assert_eq!(told[1]["admission_id"], admission);
        if kind == "account_limit_exhausted" {
            assert_eq!(told[0]["resets_at_ms"], 1_893_456_000_000u64);
            assert_eq!(told[0]["pool"], "gemini-weekly");
        }
        let vault = rig.services.vault_reports.lock().unwrap().len();
        assert_eq!(vault, usize::from(kind == "signed_out"), "{reason}");
        assert_eq!(
            rig.services.chat_reports.lock().unwrap().len(),
            chat_reports,
            "nothing is reported for the chat"
        );
        assert_eq!(rig.google.requests().len(), 2, "one request, not repeated");
    }
}

/// A token Google refuses is read again once, like for the chat's own requests.
#[tokio::test]
async fn a_refused_token_is_renewed_once_and_reported_when_refused_again() {
    let rig = Rig::new().await;
    rig.turn(says("Notes read.")).await;
    let fork = rig.prepare().await.unwrap();
    rig.google.will([refused(401, ""), says("Yes.")]);
    let reply = rig.ask(&fork, "ask-1", "Q?").await.unwrap();
    assert_eq!(reply["answer"], "Yes.");
    assert!(rig.services.vault_reports.lock().unwrap().is_empty());
    rig.google.will([refused(401, ""), refused(401, "")]);
    let reply = rig.ask(&fork, "ask-2", "R?").await.unwrap();
    assert_eq!(reply["finish"], "model_error");
    assert_eq!(rig.services.vault_reports.lock().unwrap().len(), 1);
}

struct Withdrawn;

#[async_trait::async_trait]
impl Trust for Withdrawn {
    async fn check(&self, _: &Held) -> Result<(), TrustRefusal> {
        Err(TrustRefusal::Withdrawn)
    }
}

/// A catalog withdrawn after the preparation keeps the fork's request from going out.
#[tokio::test]
async fn a_withdrawn_catalog_sends_no_request_of_a_fork() {
    let rig = Rig::new().await;
    rig.turn(says("Notes read.")).await;
    let id = rig.prepare().await.unwrap();
    let fork = rig.fork(&id);
    let base = ForkBase::load(&rig.files(&id)[0], &fork.head, &id).unwrap();
    let asked = rig
        .module
        .host
        .fork_lane()
        .unwrap()
        .ask(
            &base,
            &ForkAsk {
                session_ref: &rig.reference,
                fork_session: &fork.child,
                run_id: "run",
                branch: &[],
                question: "Q?",
                max_tokens: None,
                account: None,
                limit: std::time::Duration::from_secs(5),
                stop: &tokio::sync::watch::Sender::new(false),
                trust: &Withdrawn,
            },
        )
        .await;
    assert_eq!(
        asked.err(),
        Some(NotSent::Untrusted(TrustRefusal::Withdrawn))
    );
    assert_eq!(rig.google.requests().len(), 1);
}

/// A preparation that was revoked while its base was being written leaves no file.
#[tokio::test]
async fn a_revoked_preparation_leaves_no_base_behind() {
    let rig = Rig::new().await;
    rig.turn(says("Notes read.")).await;
    let (paused, release) = rig
        .module
        .host
        .fork_lane()
        .unwrap()
        .hold_next_base_publication();
    let prepare = rig.prepare();
    tokio::pin!(prepare);
    tokio::select! {
        done = &mut prepare => panic!("prepared before the base was published: {done:?}"),
        paused = paused => paused.unwrap(),
    }
    rig.module
        .runner
        .fork_refreshed(&rig.binding, &json!({"fork_callers": []}));
    rig.module.runner.fork_retention().await;
    release.send(()).unwrap();
    assert!(prepare.await.is_err());
    rig.module.runner.fork_retention().await;
    assert!(rig.files("fork_").is_empty());
}

#[tokio::test]
async fn the_description_offers_forks_and_their_tools_but_no_effort() {
    let rig = Rig::new().await;
    let described = rig.call(ops::ROLE_DESCRIBE, json!({})).await.unwrap();
    let declares = |name: &str| {
        described["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .any(|capability| capability == name)
    };
    assert!(
        declares("fork_answer") && declares("fork_tools"),
        "{described}"
    );
    assert!(!declares("fork_effort"), "{described}");
    assert_eq!(described["fork_tools"], json!({"google": "prefix"}));
    assert_eq!(described["fork_idle_s"], 600);
    rig.module.runner.set_fork_tools_on(ANTIGRAVITY, false);
    let described = rig.call(ops::ROLE_DESCRIBE, json!({})).await.unwrap();
    assert!(described.get("fork_tools").is_none(), "{described}");
}
