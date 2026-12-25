use super::*;

fn names(tools: &Value, pointer: &str) -> Vec<String> {
    tools
        .as_array()
        .expect("tool array")
        .iter()
        .map(|tool| {
            tool.pointer(pointer)
                .and_then(Value::as_str)
                .expect("tool name")
                .to_owned()
        })
        .collect()
}

async fn read_raw(
    runner: &crate::runner::Runner,
    core: &crate::runner::Binding,
    method: &str,
) -> Result<String, crate::runner::Refusal> {
    let request = json!({"method": method, "params": {}}).to_string();
    runner.dispatch(core, request.as_bytes()).await
}

async fn turn(rig: &Rig, runner: &crate::runner::Runner, prompt: &str) -> Value {
    let core = rig.core();
    let sent =
        open_tests::went_out(runner, &core, &json!({"send_id": prompt, "prompt": prompt})).await;
    rig.requested(prompt).await;
    let body = open_tests::captures(rig.mock.1)
        .into_iter()
        .find(|capture| capture["body"]["messages"].to_string().contains(prompt))
        .expect("request seen by the stand-in model")["body"]
        .clone();
    let status = ended(runner, &core, &sent["run_id"], 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    body
}

/// The view is available before the first hosted request. A refresh that inserts a
/// name at the front of the plan appends it to the request Pi actually sends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_plan_view_follows_request_tool_order() {
    let rig = rig().await;
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;

    let describe = read_raw(&runner, &core, "role.describe").await.unwrap();
    let declared: Value = serde_json::from_str(&describe).unwrap();
    assert!(declared["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("plan_view")));
    assert!(declared["majors"][0]["ops"]
        .as_array()
        .unwrap()
        .contains(&json!("session.plan_view")));
    let first = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match read_raw(&runner, &core, "session.plan_view").await {
                Ok(view) => break view,
                Err(error) => {
                    assert_eq!(error.code, "transient", "{error:?}");
                    assert_eq!(
                        error.detail,
                        Some(json!({"cause": "awaiting_plan_applied"})),
                        "{error:?}"
                    );
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the attach watch should report Pi's tool order without a model request");
    let initial: Value = serde_json::from_str(&first).unwrap();
    assert!(initial.get("newest_step").is_none());
    let initial_names = names(&initial["tools"], "/name");
    assert_eq!(&initial_names[..3], ["read", "bash", "edit"]);
    let request = turn(&rig, &runner, "PLAN_VIEW_FIRST").await;
    assert_eq!(names(&request["tools"], "/function/name"), initial_names);
    assert!(
        request["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| {
                message["role"] == "system" && message["content"] == initial["system"]["text"]
            }),
        "the plan's system text wasn't sent: {request}"
    );

    let mut plan = open_tests::head_plan(false, false, false);
    plan["composition"]["providers"][0]["tools"]
        .as_array_mut()
        .unwrap()
        .insert(0, json!({"name": "a_probe", "capabilities": []}));
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    let generation = initial["generation"].as_u64().unwrap() + 1;
    let accepted = open_tests::call_as(
        &runner,
        &core,
        "session.refresh",
        json!({
            "plan": plan, "policy": "immediately", "generation": generation,
        }),
    )
    .await
    .unwrap();
    assert_eq!(accepted["accepted_generation"], generation);
    let request = turn(&rig, &runner, "PLAN_VIEW_AFTER_INSTALL").await;
    let current = open_tests::call_as(&runner, &core, "session.plan_view", json!({}))
        .await
        .unwrap();
    assert_eq!(current["generation"], generation);
    let current_names = names(&current["tools"], "/name");
    assert_eq!(current_names, names(&request["tools"], "/function/name"));
    assert_eq!(
        current_names.split_last().unwrap(),
        (&"a_probe".to_owned(), initial_names.as_slice())
    );
    hosted.shutdown().await;

    if let Some(directory) = std::env::var_os("THALAMUS_PI_PLAN_VIEW_SAMPLES") {
        let directory = PathBuf::from(directory);
        std::fs::create_dir_all(&directory).unwrap();
        for (file, reply) in [
            ("role-describe.json", describe),
            ("plan-view.reply.json", first),
        ] {
            std::fs::write(
                directory.join(file),
                crate::wire::runner_reply_body(&reply).unwrap(),
            )
            .unwrap();
        }
    }
}
