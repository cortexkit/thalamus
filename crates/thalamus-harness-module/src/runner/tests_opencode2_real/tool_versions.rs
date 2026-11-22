use super::*;
use crate::runner::test_tool_versions_real::{Scenario, Sent, Tools};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.3.2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_tool_versions() {
    let rig = Rig::start_claude("real-opencode2-tool-versions").await;
    let binding = rig.binding("ses_toolversions");
    let harness = crate::opencode2::HARNESS;
    rig.runner.enable_tool_versions_for_test(harness);
    let tools = Tools {
        provider: "aft",
        versioned: "bash",
        legacy: "edit",
    };
    tools.seed(&rig.provider);
    let plan = plan(&["aft", "prefrontal-core"]);
    Scenario {
        runner: &rig.runner,
        store: &rig.store,
        binding: &binding,
        provider: &rig.provider,
        harness,
        tools: &tools,
        plan: plan.clone(),
        installs_at_reconcile: true,
    }
    .exercise(async |label, call| {
        let mut send = json!({"prompt": format!("{label} CALL_TOOL:{call}"), "send_id": label});
        if label == "version-legacy" {
            send["model"] = json!({"provider": "claude", "model": "claude-opus-5-5"});
            send["plan"] = plan.clone();
        }
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{label}: {status}");
        let delivered = rig
            .call(&binding, "session.send_status", json!({"send_id": label}))
            .await;
        let request = claude_requests(&rig)
            .into_iter()
            .find(|request| request["messages"].to_string().contains(label))
            .unwrap_or_else(|| panic!("the model received no {label} request"));
        let offered = request["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["name"] == tools.versioned)
            .unwrap_or_else(|| {
                panic!(
                    "{} was not offered on {label}: {}",
                    tools.versioned, request["tools"]
                )
            });
        Sent {
            run_id: delivered["run_id"].clone(),
            schema: offered["input_schema"].clone(),
        }
    })
    .await;
    rig.running.shutdown().await;
}
