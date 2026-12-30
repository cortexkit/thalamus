//! Antigravity: calls whose step the agent stores without a result, because the turn was stopped
//! while the tool ran or because the tool answered nothing. The agent still answers such a call
//! in every later request.
use super::*;

/// The turns after a stopped one run, before and after a view and a module restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_goes_on_after_a_turn_stopped_during_a_call() {
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let rig = Rig::new();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let mut module = rig.start().await;
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    let binding = rig.binding();
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let first = module
        .start_run_planned(&binding, "first", "ANTIGRAVITY_FIRST", managed.clone())
        .await;
    settle(&module.runner, &binding, &first, 45).await;

    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let stopped = module
        .start_run_planned(
            &binding,
            "stopped",
            "ANTIGRAVITY_TOOL_CASE",
            managed.clone(),
        )
        .await;
    tokio::time::timeout(Duration::from_secs(30), async {
        while !rig
            .provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(_, request)| request["name"] == "echo")
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the agent never called echo");
    let cancel = module
        .call(&binding, "run.cancel", json!({"run_id": stopped}))
        .await;
    assert_eq!(cancel, "ack");
    let status = settle(&module.runner, &binding, &stopped, 45).await;
    assert_eq!(status["state"], "cancelled", "{status}");
    gate.add_permits(1);
    *rig.provider.tool_gate.lock().unwrap() = None;

    let mut before: Option<Vec<Value>> = None;
    for (at, id) in ["second", "third", "fourth"].into_iter().enumerate() {
        match at {
            1 => {
                let view = View::seal(
                    1,
                    vec![Edit::new(
                        1,
                        EditOp::Insert {
                            at: InsertAt::Start,
                            message: InsertedMessage::new(
                                "head-1",
                                Role::User,
                                vec!["HEAD_SUMMARY".into()],
                            ),
                        },
                    )],
                );
                let accepted = module
                    .call(
                        &provider(&binding),
                        "session.apply_view",
                        json!({"view": view}),
                    )
                    .await;
                assert_eq!(accepted["answer"], "accepted", "{accepted}");
            }
            2 => {
                module.stop().await;
                module = rig.start().await;
                crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
            }
            _ => {}
        }
        let from = rig.requests().len();
        let run = module
            .start_run_planned(&binding, id, &format!("ANTIGRAVITY_{id}"), managed.clone())
            .await;
        let status = settle(&module.runner, &binding, &run, 45).await;
        assert_eq!(status["state"], "completed", "{id}: {status}");
        let sent = planners_from(&rig, from);
        let answers = echo_responses(&sent[..1]);
        assert_eq!(answers.len(), 1, "{sent:?}");
        // The number in front is the runner's; the rest is the agent's own answer, which a
        // checkpoint restore has to repeat.
        let answer = answers[0]["response"]["error"].as_str().unwrap();
        assert!(answer.ends_with(" Tool execution was canceled"), "{answer}");
        if let Some(before) = before.replace(answers.clone()) {
            assert_eq!(answers, before, "the stopped call's answer changed");
        }
    }
    module.stop().await;
}

/// A tool that answers nothing has answered: Magic Context and the apps must see a finished call,
/// or no summary could ever pass it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_finishes_a_call_whose_tool_answers_nothing() {
    let rig = Rig::new();
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "echo".into()),
        json!({"content":[{"type":"text","text":""}]}),
    );
    let mut module = rig.start().await;
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    let binding = rig.binding();
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let mut before: Option<Vec<Value>> = None;
    for (id, words) in [
        ("called", "ANTIGRAVITY_TOOL_CASE"),
        ("later", "ANTIGRAVITY_later"),
        ("restarted", "ANTIGRAVITY_restarted"),
    ] {
        if id == "restarted" {
            module.stop().await;
            module = rig.start().await;
            crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
        }
        let from = rig.requests().len();
        let run = module
            .start_run_planned(&binding, id, words, managed.clone())
            .await;
        let status = settle(&module.runner, &binding, &run, 45).await;
        assert_eq!(status["state"], "completed", "{id}: {status}");
        let sent = planners_from(&rig, from);
        let answers = echo_responses(&sent[sent.len() - 1..]);
        assert_eq!(answers.len(), 1, "{id}: {sent:?}");
        let answer = answers[0]["response"]["output"].as_str();
        assert!(answer.is_some(), "{id}: {answers:?}");
        if let Some(before) = before.replace(answers.clone()) {
            assert_eq!(answers, before, "{id}: the call's answer changed");
        }

        let entries = module
            .call(
                &provider(&binding),
                "session.entries",
                json!({"select": {"by": "after"}, "detail": "full"}),
            )
            .await;
        let calls: Vec<&Value> = entries["entries"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|entry| entry["parts"].as_array().into_iter().flatten())
            .filter(|part| part["name"] == "mcp_thalamus_echo")
            .collect();
        assert_eq!(calls.len(), 1, "{id}: {entries}");
        assert_eq!(calls[0]["status"], "completed", "{id}: {}", calls[0]);
        let shown = module
            .call(&binding, "session.history", json!({"form":"display"}))
            .await;
        let call = calls[0]["call_id"].as_str().unwrap();
        let results = shown["messages"]
            .as_array()
            .into_iter()
            .flatten()
            .flat_map(|row| row["row"]["parts"].as_array().into_iter().flatten())
            .filter(|part| part["type"] == "tool_result" && part["tool_call_id"] == call);
        assert_eq!(results.count(), 1, "{id}: {shown}");
    }
    module.stop().await;
}
