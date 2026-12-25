use super::*;
use crate::claude_code::gateway::tests as stand_in;
use crate::runner::tests_opencode2_real::ordered_pace::feed;
use crate::tests::say_live;

/// An ordered subscriber gets a reply's words as fast as a plain one, whatever blocks the
/// reply has, and so does one that joins in the middle.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Pi in PI_BIN, Node and python3; loopback stand-in model"]
async fn real_pi_the_ordered_feed_keeps_the_plain_feeds_pace() {
    // The commit only names the staged extension folder, so any will do.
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
    // The module tells the extension when it attaches whether to announce blocks.
    runner.set_block_order_for_test(true);
    let hosted = rig.start().await;
    let core = rig.core();
    rig.adopt_plan(&runner, plan).await;
    let chat = feed::Chat {
        host: "pi",
        runner: &runner,
        reader: &core,
        model: &model,
        live_ids: true,
        calls_last: false,
    };
    let mut problems = Vec::new();
    for case in &feed::CASES {
        let send = json!({"prompt": format!("Answer slowly: {}.", case.name),
            "send_id": format!("pace-{}", case.name)});
        let turn = async {
            let sent = open_tests::went_out(&runner, &core, &send).await;
            ended(&runner, &core, &sent["run_id"], 60).await
        };
        problems.extend(chat.follow(case, case.anthropic(), turn).await);
    }
    hosted.shutdown().await;
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}
