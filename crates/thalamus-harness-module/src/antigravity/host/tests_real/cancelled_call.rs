//! Antigravity: a turn stopped while one of its tool calls runs. The agent stores the call's
//! step without a result and still answers the call in every later request.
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

/// The answers to `echo` that `requests` give the model.
fn echo_responses(requests: &[Value]) -> Vec<Value> {
    requests
        .iter()
        .flat_map(|request| request["contents"].as_array().into_iter().flatten())
        .flat_map(|content| content["parts"].as_array().into_iter().flatten())
        .map(|part| &part["functionResponse"])
        .filter(|response| response["name"] == "mcp_thalamus_echo")
        .cloned()
        .collect()
}
