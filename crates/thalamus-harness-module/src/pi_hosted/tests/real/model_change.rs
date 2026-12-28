//! Another model in the middle of a turn, with the real Pi: its next request, the way back
//! when the picked model refuses, and another thinking level alone.
use super::*;
use crate::runner::Runner;

fn on(model: &Value) -> Value {
    let mut plan = open_tests::head_plan(false, false, false);
    plan["model"] = model.clone();
    plan
}

/// Start a turn on `first`, pick `next` before the first answer arrives, and answer the
/// turn's end and the requests that the model received for it.
async fn change_in_a_turn(
    rig: &Rig,
    runner: &Runner,
    prompt: &str,
    first: Value,
    next: Value,
) -> (Value, Vec<Value>) {
    runner.set_mid_run_model(true);
    let core = rig.core();
    rig.adopt_plan(runner, on(&first)).await;
    let refresh = |generation: u64, model: &Value| json!({"generation": generation, "plan": on(model), "policy": "on_history_rebuild"});
    open_tests::call_as(runner, &core, "session.refresh", refresh(1, &first))
        .await
        .unwrap();
    let turn = open_tests::went_out(
        runner,
        &core,
        &json!({"send_id": "turn", "prompt": format!("{prompt} TOOL_TURN HOLD_FIRST_REPLY")}),
    )
    .await;
    rig.requested("HOLD_FIRST_REPLY").await;
    let call = |method: &'static str, params: Value| {
        let core = core.clone();
        async move {
            open_tests::call_as(runner, &core, method, params)
                .await
                .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"))
        }
    };
    let mut samples = crate::runner::model_change_samples::Samples::begin(runner, &core).await;
    let costs = call("session.model_change_costs", json!({"model": next})).await;
    eprintln!("MODEL_CHANGE costs {costs}");
    let mut pick = refresh(2, &next);
    pick["model_from"] = json!("next_step");
    pick["model_basis"] = costs["basis"].clone();
    call("session.refresh", pick).await;
    let reference = rig.reference();
    until("the offer", 30, &rig.stderr, || {
        runner
            .run_models(&reference)
            .unwrap()
            .is_some_and(|models| models.offered.is_some())
    })
    .await;
    if let Some(samples) = &mut samples {
        samples.waiting(runner, &costs, &turn["run_id"]).await;
    }
    open_tests::release_held_reply(rig.mock.1);
    let status = ended(runner, &core, &turn["run_id"], 60).await;
    if let Some(samples) = samples {
        samples.ended(runner, &turn["run_id"]).await;
    }
    let asked = open_tests::captures(rig.mock.1)
        .iter()
        .map(|capture| capture["body"].clone())
        .filter(|body| body["messages"].to_string().contains("HOLD_FIRST_REPLY"))
        .collect();
    (status, asked)
}

fn events(rig: &Rig, runner: &Runner) -> Vec<Value> {
    runner
        .store
        .events_after(&rig.reference(), None, 1_000)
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

fn asked_of(asked: &[Value]) -> Vec<(&str, &str)> {
    asked
        .iter()
        .map(|body| {
            (
                body["model"].as_str().unwrap(),
                body["reasoning_effort"].as_str().unwrap_or("none"),
            )
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_pi_takes_a_picked_model_at_its_next_request() {
    let rig = rig().await;
    let first = json!({"provider": "probe", "model": "probe"});
    open_tests::set_attach_plan(&rig.f, on(&first));
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let next = json!({"provider": "probe", "model": "probe-alt"});
    let (status, asked) = change_in_a_turn(&rig, &runner, "PICKED", first, next).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(asked_of(&asked), [("probe", "none"), ("probe-alt", "none")]);
    let told = events(&rig, &runner);
    assert_eq!(told.len(), 1, "{told:?}");
    assert_eq!(told[0]["type"], "model_changed");
    // The next turn stays on it.
    let core = rig.core();
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "next", "prompt": "THE_NEXT_TURN"}),
    )
    .await;
    let status = ended(&runner, &core, &turn["run_id"], 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(rig.models_asked_for("THE_NEXT_TURN"), [json!("probe-alt")]);
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_pi_goes_on_with_the_earlier_model_when_the_picked_one_refuses() {
    let rig = rig().await;
    let first = json!({"provider": "probe", "model": "probe"});
    open_tests::set_attach_plan(&rig.f, on(&first));
    // The way back is a retry of Pi's own.
    rig.with_pis_own_retries();
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let next = json!({"provider": "probe", "model": "probe-alt"});
    let (status, asked) = change_in_a_turn(&rig, &runner, "OTHER_MODEL_LIMIT", first, next).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        asked_of(&asked),
        [("probe", "none"), ("probe-alt", "none"), ("probe", "none")]
    );
    assert_eq!(asked[2]["messages"], asked[1]["messages"]);
    let told = events(&rig, &runner);
    assert_eq!(told.len(), 1, "{told:?}");
    assert_eq!(told[0]["type"], "model_change_failed");
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_pi_takes_another_thinking_level_at_its_next_request() {
    let rig = rig().await;
    let at = |level: &str| json!({"provider": "probe", "model": "probe-think", "variant": level});
    open_tests::set_attach_plan(&rig.f, on(&at("low")));
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let (status, asked) =
        change_in_a_turn(&rig, &runner, "THINK_MORE", at("low"), at("high")).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        asked_of(&asked),
        [("probe-think", "low"), ("probe-think", "high")]
    );
    hosted.shutdown().await;
}
