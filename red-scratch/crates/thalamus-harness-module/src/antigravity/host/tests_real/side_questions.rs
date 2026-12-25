//! Side questions about a chat of the real agent: answered while it works, from its own
//! last request, without a trace in the chat.
use super::steers::{called, hold_tools, PROMPT};
use super::*;
use crate::antigravity::gateway::fork::{repeated, Reply};

fn forkable() -> Value {
    let mut plan = plan();
    plan["fork_callers"] = json!(["prefrontal-core"]);
    plan
}

async fn prepare(module: &Module, binding: &crate::runner::Binding) -> Value {
    let prepared = module
        .call(binding, "session.fork_prepare", json!({}))
        .await;
    prepared["fork_id"].clone()
}

async fn ask(module: &Module, binding: &crate::runner::Binding, fork: &Value, id: &str) -> Value {
    let params = json!({"fork_id": fork, "ask_id": id, "question": format!("SIDE_QUESTION {id}")});
    module.call(binding, "session.fork_ask", params).await
}

fn is_side(request: &Value) -> bool {
    request["contents"]
        .as_array()
        .and_then(|contents| contents.last()?["parts"][0]["text"].as_str())
        .is_some_and(|text| text.starts_with("SIDE_QUESTION"))
}

/// The planner requests, the forks' apart from the chat's.
fn planners(rig: &Rig) -> (Vec<Value>, Vec<Value>) {
    planners_from(rig, 0).into_iter().partition(is_side)
}

fn contents(request: &Value) -> &[Value] {
    request["contents"].as_array().unwrap()
}

fn question(id: &str) -> Value {
    json!({"role": "user", "parts": [{"text": format!("SIDE_QUESTION {id}")}]})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_answers_a_side_question_during_a_tool_call() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let gate = hold_tools(&rig);
    let run = module
        .start_run_planned(&binding, "working", PROMPT, forkable())
        .await;
    called(&rig, 1).await;

    let fork = prepare(&module, &binding).await;
    let answered = ask(&module, &binding, &fork, "one").await;
    assert_eq!(answered["answer"], "A side answer.", "{answered}");
    assert_eq!(answered["finish"], "end_turn");
    let status = module
        .call(&binding, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(status["state"], "active", "the chat still works: {status}");
    let (side, chat) = planners(&rig);
    assert_eq!((side.len(), chat.len()), (1, 1));
    // The chat's answer to that request asks for a tool, so the question follows the request.
    let mut expected = contents(&chat[0]).to_vec();
    expected.push(question("one"));
    assert_eq!(contents(&side[0]), expected);
    for member in [
        "systemInstruction",
        "tools",
        "generationConfig",
        "sessionId",
    ] {
        assert_eq!(side[0][member], chat[0][member], "{member}");
    }

    gate.add_permits(1);
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");

    // With the turn over, the chat's answer joins, and the base is what the agent sends next.
    let fork = prepare(&module, &binding).await;
    ask(&module, &binding, &fork, "two").await;
    let next = module
        .start_run_planned(&binding, "next", "ANTIGRAVITY_NEXT", forkable())
        .await;
    settle(&module.runner, &binding, &next, 45).await;
    let (side, chat) = planners(&rig);
    let base = contents(&side[1]).split_last().unwrap().1;
    let after = contents(chat.last().unwrap());
    assert_eq!(
        base,
        &after[..base.len()],
        "the base starts the next request"
    );
    assert_eq!(after.len(), base.len() + 1);

    // Nothing of it is in the chat: not in the agent's journal, not in a request, not in
    // what readers get, and the chat's steps are counted as if nobody had asked.
    let reference = binding.session_ref().unwrap();
    let journal = module.host.journal(&reference).unwrap();
    let stored = json!(journal.newest(32).unwrap()).to_string();
    let read = module
        .call(&binding, "session.history", json!({"form": "display"}))
        .await
        .to_string();
    for (place, text) in [
        ("journal", stored),
        ("history", read),
        ("requests", json!(chat).to_string()),
    ] {
        assert!(!text.contains("SIDE_QUESTION"), "{place}: {text}");
        assert!(!text.contains("A side answer"), "{place}: {text}");
    }
    let ours = chat[0]["labels"]["trajectory_id"].clone();
    let steps: Vec<u64> = rig
        .requests()
        .iter()
        .filter(|request| request["labels"]["trajectory_id"] == ours)
        .map(|request| request["labels"]["last_step_index"].as_str().unwrap())
        .map(|index| index.parse().unwrap())
        .collect();
    let first = steps[0];
    let rising: Vec<u64> = (first..first + steps.len() as u64).collect();
    assert_eq!(steps, rising);
    module.stop().await;
}

/// `item` without the message number a request of a chat with a compaction provider shows
/// before its words.
fn unnumbered(item: &Value) -> Value {
    let mut item = item.clone();
    for part in item["parts"].as_array_mut().unwrap() {
        let words = part["text"]
            .as_str()
            .and_then(|text| text.strip_prefix('§')?.split_once("§ "))
            .map(|(_, words)| words.to_owned());
        if let Some(words) = words {
            part["text"] = json!(words);
        }
    }
    item
}

/// The answer a base or a later question carries is written by one function. The agent is
/// asked for the same replies, and its own later requests, as the gateway sends them, say how
/// each is repeated.
async fn answers_are_repeated_alike(has_provider: bool) {
    let signed = |part: Value, signature: &str| {
        let mut part = part;
        part["thoughtSignature"] = json!(signature);
        part
    };
    let thinks = |text: &str| json!({"text": text, "thought": true});
    let echo = json!({"functionCall": {"name": "mcp_thalamus_echo",
        "args": {"text": "pieces", "toolSummary": "Echo text"}}});
    let cases = [
        (
            "ANTIGRAVITY_PIECES_PLAIN",
            vec![json!({"text": "One "}), json!({"text": "two."})],
        ),
        (
            "ANTIGRAVITY_PIECES_SIGNED",
            vec![
                thinks("Two words will do."),
                json!({"text": "Three "}),
                json!({"text": "four."}),
                signed(json!({"text": ""}), "YWd5U2lnUGllY2U="),
            ],
        ),
        (
            "ANTIGRAVITY_PIECES_UNSIGNED",
            vec![
                thinks("Nobody signs this."),
                json!({"text": "Five "}),
                json!({"text": "six."}),
            ],
        ),
        (
            "ANTIGRAVITY_PIECES_BOTH",
            vec![
                thinks("Words and a call."),
                json!({"text": "Both "}),
                signed(json!({"text": "signed."}), "YWd5U2lnV29yZHM="),
                signed(echo.clone(), "YWd5U2lnRWNobw=="),
            ],
        ),
        (
            "ANTIGRAVITY_PIECES_CALL",
            vec![
                thinks("A call will tell."),
                json!({"text": "Before "}),
                json!({"text": "the call. "}),
                signed(echo, "YWd5U2lnRWNobw=="),
                json!({"text": "After "}),
                json!({"text": "the call."}),
            ],
        ),
        (
            "ANTIGRAVITY_ENDS:MAX_TOKENS:thought,text",
            vec![
                thinks("Thinking takes long."),
                json!({"text": "The first words "}),
                json!({"text": "of a long ans"}),
            ],
        ),
    ];
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let mut plan = forkable();
    if has_provider {
        let provider = Arc::new(crate::runner::test_providers::Mc::default());
        crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &provider);
        plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    }
    for (prompt, _) in &cases {
        let run = module
            .start_run_planned(&binding, prompt, prompt, plan.clone())
            .await;
        let status = settle(&module.runner, &binding, &run, 45).await;
        assert_eq!(status["state"], "completed", "{prompt}: {status}");
        let fork = prepare(&module, &binding).await;
        ask(&module, &binding, &fork, prompt).await;
    }
    let last = module
        .start_run_planned(&binding, "last", "ANTIGRAVITY_LAST", plan)
        .await;
    settle(&module.runner, &binding, &last, 45).await;
    let (side, chat) = planners(&rig);
    let last = contents(chat.last().unwrap());
    let after = |prompt: &str| {
        last.iter()
            .position(|item| item["role"] == "user" && item["parts"].to_string().contains(prompt))
            .unwrap_or_else(|| panic!("{prompt} isn't in the last request: {last:?}"))
            + 1
    };
    let ends = [
        "ANTIGRAVITY_PIECES_SIGNED",
        "ANTIGRAVITY_PIECES_UNSIGNED",
        "ANTIGRAVITY_PIECES_BOTH",
        "ANTIGRAVITY_PIECES_CALL",
        "ANTIGRAVITY_ENDS",
        "ANTIGRAVITY_LAST",
    ];
    for (at, (prompt, pieces)) in cases.iter().enumerate() {
        let mut reply = Reply::default();
        for piece in pieces {
            reply.event(&json!({"candidates": [{"content": {"parts": [piece]}}]}));
        }
        assert_eq!(
            repeated(reply.item().unwrap(), has_provider),
            unnumbered(&last[after(prompt)]),
            "{prompt}"
        );
        // What the fork prepared after that turn carried as the chat's answer.
        let [.., answer, _] = contents(&side[at]) else {
            panic!("the fork's request is too short")
        };
        assert_eq!(*answer, unnumbered(&last[after(ends[at]) - 2]), "{prompt}");
    }
    module.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_repeats_an_answer_in_the_form_a_fork_repeats_it() {
    answers_are_repeated_alike(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_repeats_an_answer_alike_with_a_compaction_provider() {
    answers_are_repeated_alike(true).await;
}
