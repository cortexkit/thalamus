use super::*;
use crate::claude_code::gateway::tests as stand_in;
use crate::runner::tests_opencode2_real::live_join::{self, Case};
use crate::tests::say_live;

async fn record(case: Case) {
    let rig = rig_with_commit("012345678".into()).await;
    let model = stand_in::provider().await;
    let port = model.authority.rsplit(':').next().unwrap().parse().unwrap();
    let mut models = probe_models(port);
    models["providers"]["probe"]["api"] = json!("anthropic-messages");
    models["providers"]["probe"]["baseUrl"] = json!(format!("http://{}", model.authority));
    std::fs::write(
        agent_folder(&rig.data, "demo").join("models.json"),
        models.to_string(),
    )
    .unwrap();
    let plan = say_live::plan(&open_tests::provider(&rig.f));
    open_tests::set_attach_plan(&rig.f, plan.clone());
    let runner = open_tests::runner(&rig.f);
    let hosted = rig.start().await;
    let core = rig.core();
    rig.adopt_plan(&runner, plan).await;
    let turn = async {
        let sent = open_tests::went_out(&runner, &core, &live_join::prompt()).await;
        ended(&runner, &core, &sent["run_id"], 60).await
    };
    let sample = case
        .record(&runner, &core, &model, Some(&rig.session_file), turn)
        .await;
    hosted.shutdown().await;
    case.check(&sample);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Pi in PI_BIN, Node and python3; loopback stand-in model"]
async fn real_pi_records_live_join_with_live_ids() {
    record(Case::PiOptIn).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Pi in PI_BIN, Node and python3; loopback stand-in model"]
async fn real_pi_records_live_join_without_live_ids() {
    record(Case::PiDefault).await;
}
