//! Antigravity under a compaction view after its host restarts. The resumed agent adds a
//! notice to its next planner request ("The following is a <SYSTEM_MESSAGE> not actually
//! sent by the user …", saying its background tasks stopped with the server) and stores
//! it as a step of its own. The gateway pairs that item with its step and sends it as the
//! agent wrote it, so the turn after the restart completes like any other.
use super::*;

/// How the agent's notice item starts, as the pinned agent writes it.
const NOTICE: &str = "The following is a <SYSTEM_MESSAGE> not actually sent by the user";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, Antigravity 1.5.29 in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_completes_a_compaction_managed_turn_after_a_restart() {
    let rig = Rig::new();
    let module = rig.start().await;
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    let binding = rig.binding();
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let before = module
        .start_run_planned(
            &binding,
            "before",
            "ANTIGRAVITY_BEFORE_RESTART",
            managed.clone(),
        )
        .await;
    let status = settle(&module.runner, &binding, &before, 45).await;
    assert_eq!(status["state"], "completed", "{status}");

    // Restarting the module restarts the agent, which resumes the session.
    module.stop().await;
    let module = rig.start().await;
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    module.runner.background_recovery().await;
    let from = rig.requests().len();
    let after = module
        .start_run_planned(
            &binding,
            "after",
            "ANTIGRAVITY_AFTER_RESTART",
            managed.clone(),
        )
        .await;
    let status = settle(&module.runner, &binding, &after, 60).await;
    assert_eq!(status["state"], "completed", "{status}");

    // The request reached the upstream with the agent's notice in it, as the agent sent it.
    let planners = planners_from(&rig, from);
    let first = planners
        .first()
        .expect("no planner request after the restart");
    let contents = first["contents"].as_array().unwrap();
    assert!(
        first["contents"]
            .to_string()
            .contains("ANTIGRAVITY_AFTER_RESTART"),
        "{first}"
    );
    let notice = contents
        .iter()
        .find(|item| {
            item["parts"][0]["text"]
                .as_str()
                .is_some_and(|text| text.starts_with(NOTICE))
        })
        .unwrap_or_else(|| panic!("the agent's notice did not reach the upstream: {first}"));
    assert_eq!(notice["role"], "user", "{notice}");
    assert!(
        notice["parts"][0]["text"]
            .as_str()
            .unwrap()
            .contains("stopped due to server restart"),
        "{notice}"
    );

    // The agent sends its notice again in every later request: the next turn pairs and
    // renders it the same way, and completes too.
    let from = rig.requests().len();
    let again = module
        .start_run_planned(
            &binding,
            "again",
            "ANTIGRAVITY_AGAIN_AFTER_RESTART",
            managed,
        )
        .await;
    let status = settle(&module.runner, &binding, &again, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let planners = planners_from(&rig, from);
    let next = planners
        .first()
        .expect("no planner request for the next turn");
    let later = next["contents"].as_array().unwrap();
    assert!(
        later.iter().any(|item| item["parts"][0]["text"]
            .as_str()
            .is_some_and(|text| text.starts_with(NOTICE))),
        "the next request lost the agent's notice: {next}"
    );
    module.stop().await;
}
