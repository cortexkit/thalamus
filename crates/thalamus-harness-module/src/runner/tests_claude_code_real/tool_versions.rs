use super::*;
use crate::runner::test_tool_versions_real::{Scenario, Sent, Tools};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.330 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_tool_versions() {
    let rig = Rig::start_with("real-claude-code-tool-versions", None, &json!({
        "cc-legacy": [
            {"text": "Calling shout.", "tools": [{"name": "mcp__thalamus__shout", "input": {"text": "hi"}}]},
            {"text": "Shout answered."}
        ]
    })).await;
    let binding = rig.binding("cc-tool-versions");
    let _gateway = rig.through_gateway().await;
    let harness = crate::claude_code::HARNESS;
    rig.runner.enable_claude_code_tool_versions_for_test();
    let tools = Tools {
        provider: "prefrontal-core",
        versioned: "echo",
        legacy: "shout",
    };
    tools.seed(&rig.provider);
    let plan = rendering::changed_plan(&[tools.versioned, tools.legacy]);
    Scenario {
        runner: &rig.runner,
        store: &rig.store,
        binding: &binding,
        provider: &rig.provider,
        harness,
        tools: &tools,
        plan: plan.clone(),
        // The gateway sees a request that Claude Code has already built. An owner
        // refresh can relist MCP tools; automatic discovery cannot put a definition
        // on the request that reached the reconcile point.
        installs_at_reconcile: false,
    }
    .exercise(async |label, call| {
        let script = if call == tools.legacy {
            "cc-legacy"
        } else {
            "cc-echo"
        };
        let mut send = json!({"prompt": format!("[[script:{script}]] {label}"), "send_id": label});
        if label == "version-legacy" {
            send["model"] = model();
            send["plan"] = plan.clone();
        }
        let run_id = rig.start_run(&binding, send).await;
        let status = settle(&rig.runner, &binding, &run_id, 120).await;
        assert_eq!(status["state"], "completed", "{label}: {status}");
        let request = rig
            .requests()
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
            run_id,
            schema: offered["input_schema"].clone(),
        }
    })
    .await;
}
