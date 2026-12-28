//! Another model in the middle of a turn, with the real OpenCode: its next request, the way
//! back when the picked model refuses, and another effort alone.
use super::*;

/// Start a turn on `first`, pick `next` before the first answer arrives, and answer the
/// turn's end with the requests that the model received.
async fn change_in_a_turn(
    rig: &Rig,
    prompt: &str,
    first: Value,
    next: Value,
) -> (Value, Vec<Value>) {
    rig.runner.set_mid_run_model(true);
    let binding = rig.binding("ses_modelchange0001");
    let on = |model: &Value| {
        let mut plan = plan(&["aft"]);
        plan["model"] = model.clone();
        plan
    };
    rig.model_hold(true);
    let run = rig
        .start_run_within(
            &binding,
            json!({"prompt": prompt, "send_id": "turn", "plan": on(&first)}),
            60,
        )
        .await;
    wait_until("the first request", || !rig.captures().is_empty()).await;
    let mut samples =
        crate::runner::model_change_samples::Samples::begin(&rig.runner, &binding).await;
    let costs = rig
        .call(
            &binding,
            "session.model_change_costs",
            json!({"model": next}),
        )
        .await;
    let accepted = rig
        .call(
            &binding,
            "session.refresh",
            json!({"generation": 1, "plan": on(&next), "policy": "on_history_rebuild",
                "model_from": "next_step", "model_basis": costs["basis"]}),
        )
        .await;
    let reference = binding.session_ref().unwrap();
    wait_until("the offer", || {
        rig.runner
            .run_models(&reference)
            .unwrap()
            .is_some_and(|models| models.offered.is_some())
    })
    .await;
    eprintln!("MODEL_CHANGE costs {costs} accepted {accepted}");
    if let Some(samples) = &mut samples {
        samples.waiting(&rig.runner, &costs, &run).await;
    }
    rig.model_hold(false);
    let status = settle(&rig.runner, &binding, &run, 90).await;
    if let Some(samples) = samples {
        samples.ended(&rig.runner, &run).await;
    }
    let asked: Vec<Value> = rig
        .captures()
        .into_iter()
        .map(|capture| capture["body"].clone())
        .filter(|body| {
            body["tools"]
                .as_array()
                .is_some_and(|tools| !tools.is_empty())
        })
        .collect();
    (status, asked)
}

fn events(rig: &Rig) -> Vec<Value> {
    let reference = rig.binding("ses_modelchange0001").session_ref().unwrap();
    rig.runner
        .store
        .events_after(&reference, None, 1_000)
        .unwrap()
        .into_iter()
        .map(|(_, event)| event["event"].clone())
        .filter(|event| {
            event["type"]
                .as_str()
                .is_some_and(|kind| kind.starts_with("model_change"))
        })
        .collect()
}

fn models(asked: &[Value]) -> Vec<&str> {
    asked
        .iter()
        .map(|body| body["model"].as_str().unwrap())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.3.2 (THALAMUS_OPENCODE2_BIN) and python3"]
async fn real_opencode2_takes_a_picked_model_at_its_next_request() {
    let rig = Rig::start("real-opencode2-model-change").await;
    let (status, asked) =
        change_in_a_turn(&rig, "EACH_TOOL, then answer.", model(), wide_model()).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(models(&asked), ["probe", "wide"]);
    let told = events(&rig);
    assert_eq!(told.len(), 1, "{told:?}");
    assert_eq!(told[0]["type"], "model_changed");
    // The next turn stays on it.
    let binding = rig.binding("ses_modelchange0001");
    let status = rig
        .turn(&binding, json!({"prompt": "And now?", "send_id": "next"}))
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(rig.captures().last().unwrap()["body"]["model"], "wide");
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.3.2 (THALAMUS_OPENCODE2_BIN) and python3"]
async fn real_opencode2_goes_on_with_the_earlier_model_when_the_picked_one_refuses() {
    let rig = Rig::start("real-opencode2-model-back").await;
    let prompt = "EACH_TOOL, then answer. OTHER_MODEL_LIMIT";
    let (status, asked) = change_in_a_turn(&rig, prompt, model(), wide_model()).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(models(&asked), ["probe", "wide", "probe"]);
    assert_eq!(asked[2]["messages"], asked[1]["messages"]);
    let told = events(&rig);
    assert_eq!(told.len(), 1, "{told:?}");
    assert_eq!(told[0]["type"], "model_change_failed");
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.3.2 (THALAMUS_OPENCODE2_BIN) and python3"]
async fn real_opencode2_takes_another_effort_at_its_next_request() {
    let rig = Rig::start_claude("real-opencode2-effort-change").await;
    let at =
        |effort: &str| json!({"provider": "claude", "model": "claude-opus-5-5", "variant": effort});
    let (status, asked) =
        change_in_a_turn(&rig, "CALL_TOOL:bash, then answer.", at("high"), at("low")).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(asked.len(), 2, "{asked:?}");
    assert!(
        asked[0].to_string().contains(r#"{"effort":"high"}"#),
        "{}",
        asked[0]
    );
    assert!(
        !asked[0].to_string().contains(r#"{"effort":"low"}"#),
        "{}",
        asked[0]
    );
    assert!(
        asked[1].to_string().contains(r#"{"effort":"low"}"#),
        "{}",
        asked[1]
    );
    rig.running.shutdown().await;
}
