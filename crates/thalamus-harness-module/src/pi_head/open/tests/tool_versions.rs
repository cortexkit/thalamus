use super::*;
use crate::runner::test_tool_versions_real::{Scenario, Sent, Tools};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Pi 1.6.0 in PI_BIN and python3; loopback stand-in model"]
async fn real_pi_head_tool_versions() {
    let f = fixture();
    let runner = &f.endpoint.runner;
    let harness = crate::pi_head::HARNESS;
    runner.enable_tool_versions_for_test(harness);
    let tools = Tools {
        provider: "aft",
        versioned: "bash",
        legacy: "edit",
    };
    tools.seed(&f.provider);
    let pi = start_real_pi(&f).await;
    let core = head_binding(&pi.session, "prefrontal-core");
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    Scenario {
        runner,
        store: &f.store,
        binding: &core,
        provider: &f.provider,
        harness,
        tools: &tools,
        plan,
        installs_at_reconcile: true,
    }
    .exercise(async |label, call| {
        let script = if call == tools.legacy {
            "EDIT_TURN"
        } else {
            "TOOL_TURN"
        };
        let send = json!({"send_id": label, "prompt": format!("{script} {label}")});
        let started = went_out(runner, &core, &send).await;
        let status = run_end(runner, &core, &started["run_id"]).await;
        assert_eq!(status["state"], "completed", "{label}: {status}");
        let request = captures(pi.port)
            .into_iter()
            .map(|item| item["body"].clone())
            .find(|request| request["messages"].to_string().contains(label))
            .unwrap_or_else(|| panic!("the model received no {label} request"));
        let offered = request["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| &entry["function"])
            .find(|entry| entry["name"] == tools.versioned)
            .unwrap_or_else(|| {
                panic!(
                    "{} was not offered on {label}: {}",
                    tools.versioned, request["tools"]
                )
            });
        Sent {
            run_id: started["run_id"].clone(),
            schema: offered["parameters"].clone(),
        }
    })
    .await;
}
