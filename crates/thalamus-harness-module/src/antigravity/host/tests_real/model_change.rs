//! Another model in the middle of a turn, with the real Antigravity: the agent goes on
//! without a restart, its next request goes out on the picked model, and a refusal takes the
//! turn back to the earlier one.
use super::*;

const FIRST: &str = "antigravity-gemini-4-neon";
const PICKED: &str = "antigravity-gemini-4-hydrogen";

fn on(model: &str, level: &str) -> (Value, Value) {
    let selection = json!({"provider": "google", "model": model, "variant": level});
    let mut plan = plan();
    plan["model"] = selection.clone();
    (selection, plan)
}

/// The Google models that the planner requests named, oldest first.
fn asked(rig: &Rig) -> Vec<String> {
    std::fs::read_to_string(rig.out.join("requests.jsonl"))
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|row| {
            row["request"]["systemInstruction"]["parts"][0]["text"]
                .as_str()
                .is_some_and(|text| text.starts_with("<System Prompt>"))
        })
        .map(|row| row["model"].as_str().unwrap().to_owned())
        .collect()
}

/// Start a turn, pick `next` while its first answer is held, and answer the turn's end.
async fn change_in_a_turn(rig: &Rig, module: &Module, prompt: &str, next: (&str, &str)) -> Value {
    module.runner.set_mid_run_model(true);
    let binding = rig.binding();
    let (_, first) = on(FIRST, "low");
    let run = module
        .start_run_with(
            &binding,
            json!({"send_id": "turn", "prompt": prompt, "plan": first}),
        )
        .await;
    rig.held().await;
    let (selection, plan) = on(next.0, next.1);
    let mut samples =
        crate::runner::model_change_samples::Samples::begin(&module.runner, &binding).await;
    let costs = module
        .call(
            &binding,
            "session.model_change_costs",
            json!({"model": selection}),
        )
        .await;
    eprintln!("MODEL_CHANGE costs {costs}");
    module
        .call(
            &binding,
            "session.refresh",
            json!({"generation": 1, "plan": plan, "policy": "on_history_rebuild",
                "model_from": "next_step", "model_basis": costs["basis"]}),
        )
        .await;
    let reference = binding.session_ref().unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        while !module
            .runner
            .run_models(&reference)
            .unwrap()
            .is_some_and(|models| models.offered.is_some())
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the model was never offered");
    if let Some(samples) = &mut samples {
        samples.waiting(&module.runner, &costs, &run).await;
    }
    std::fs::write(rig.out.join("release"), "").unwrap();
    let status = settle(&module.runner, &binding, &run, 60).await;
    if let Some(samples) = samples {
        samples.ended(&module.runner, &run).await;
    }
    status
}

/// The model that each reply's display row names.
async fn wrote(module: &Module, binding: &crate::runner::Binding) -> Vec<String> {
    let params = json!({"form": "display", "limit": 50});
    let page = module.call(binding, "session.history", params).await;
    let rows = page["messages"].as_array().unwrap().iter();
    rows.filter(|message| message["row"]["role"] == "assistant")
        .map(|message| message["row"]["model"].as_str().unwrap().to_owned())
        .collect()
}

fn events(rig: &Rig, module: &Module) -> Vec<Value> {
    module
        .runner
        .store
        .events_after(&rig.binding().session_ref().unwrap(), None, 1_000)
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_takes_a_picked_model_at_its_next_request() {
    let rig = Rig::new();
    let module = rig.start().await;
    let status = change_in_a_turn(&rig, &module, "ANTIGRAVITY_PAUSED_TOOL", (PICKED, "low")).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(asked(&rig), ["gemini-4-neon-low", "gemini-4-hydrogen-low"]);
    let told = events(&rig, &module);
    assert_eq!(told.len(), 1, "{told:?}");
    assert_eq!(told[0]["type"], "model_changed");
    assert_eq!(wrote(&module, &rig.binding()).await, [FIRST, PICKED]);
    // The next turn stays on it, in the same agent.
    let binding = rig.binding();
    let run = module
        .start_run_with(
            &binding,
            json!({"send_id": "next", "prompt": "ANTIGRAVITY_FINAL_TEXT"}),
        )
        .await;
    let status = settle(&module.runner, &binding, &run, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(asked(&rig).last().unwrap(), "gemini-4-hydrogen-low");
    module.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_goes_on_with_the_earlier_model_when_the_picked_one_refuses() {
    let rig = Rig::new();
    let module = rig.start().await;
    let prompt = "ANTIGRAVITY_PAUSED_TOOL ANTIGRAVITY_OTHER_MODEL_LIMIT";
    let status = change_in_a_turn(&rig, &module, prompt, (PICKED, "low")).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        asked(&rig),
        [
            "gemini-4-neon-low",
            "gemini-4-hydrogen-low",
            "gemini-4-neon-low"
        ]
    );
    let told = events(&rig, &module);
    assert_eq!(told.len(), 1, "{told:?}");
    assert_eq!(told[0]["type"], "model_change_failed");
    assert_eq!(wrote(&module, &rig.binding()).await, [FIRST, FIRST]);
    module.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_takes_another_effort_at_its_next_request() {
    let rig = Rig::new();
    let module = rig.start().await;
    let status = change_in_a_turn(&rig, &module, "ANTIGRAVITY_PAUSED_TOOL", (FIRST, "high")).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(asked(&rig), ["gemini-4-neon-low", "gemini-4-neon-high"]);
    module.stop().await;
}
