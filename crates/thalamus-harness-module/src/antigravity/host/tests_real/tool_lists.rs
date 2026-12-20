//! Antigravity: the first prompt after a session opens waits until the agent has listed the
//! plan's tools. The agent connects to the plan-tool server on its own after `session/new`
//! or `session/resume`, and a prompt it gets before both of its connections have the list
//! goes to the model without the plan's tools. Holding the server's `tools/list` answers
//! makes that window as long as a test needs.
use super::*;

/// The running module's plan-tool server.
fn tool_server(module: &Module) -> Arc<mcp::Server> {
    module
        .host
        .services
        .lock()
        .unwrap()
        .clone()
        .expect("the Antigravity services run")
        .tools
        .server
        .clone()
}

/// The tool names a planner request declares.
fn declared(request: &Value) -> Vec<String> {
    request["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|group| {
            group["functionDeclarations"]
                .as_array()
                .into_iter()
                .flatten()
        })
        .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
        .collect()
}

/// Start a run on `binding` with every `tools/list` answer held. While the agent waits for
/// its tool list on both connections, no model request may go out. Once released, the
/// run's first model request declares the plan's tool.
async fn first_prompt_waits_for_the_tool_list(
    rig: &Rig,
    module: &Module,
    binding: &crate::runner::Binding,
    id: &str,
    prompt: &str,
) {
    let server = tool_server(module);
    let from = rig.requests().len();
    server.hold_tool_lists(true);
    let (run, ()) = tokio::join!(module.start_run(binding, id, prompt), async {
        tokio::time::timeout(Duration::from_secs(30), async {
            while server.held_tool_lists() < MCP_CONNECTIONS {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the agent never asked for its tools on both connections");
        // Without the wait, the prompt reaches the agent at once and its model request
        // is forwarded within tens of milliseconds.
        tokio::time::sleep(Duration::from_secs(2)).await;
        let early = planners_from(rig, from);
        server.hold_tool_lists(false);
        assert!(
            early.is_empty(),
            "a model request went out before the agent listed its tools, declaring {:?}",
            early.iter().map(declared).collect::<Vec<_>>()
        );
    });
    let status = settle(&module.runner, binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let first = planners_from(rig, from)
        .into_iter()
        .next()
        .expect("the run sent a model request");
    assert!(
        declared(&first)
            .iter()
            .any(|name| name == "mcp_thalamus_echo"),
        "the first model request after the open lacks the plan's tool: {:?}",
        declared(&first)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_first_prompt_of_a_new_session_waits_for_the_tool_list() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    first_prompt_waits_for_the_tool_list(&rig, &module, &binding, "first", "ANTIGRAVITY_FIRST")
        .await;
    module.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_first_prompt_after_a_resume_waits_for_the_tool_list() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let seed = module.start_run(&binding, "seed", "ANTIGRAVITY_SEED").await;
    assert_eq!(
        settle(&module.runner, &binding, &seed, 45).await["state"],
        "completed"
    );
    module.stop().await;
    // A new module resumes the stored session in a new agent process. Its tool lists are
    // held from the start, in case recovery opens the session before the send does.
    let module = rig.start().await;
    tool_server(&module).hold_tool_lists(true);
    module.runner.background_recovery().await;
    first_prompt_waits_for_the_tool_list(
        &rig,
        &module,
        &binding,
        "after-resume",
        "ANTIGRAVITY_AFTER_RESUME",
    )
    .await;
    module.stop().await;
}

/// What the wait costs the first prompt of a new session whose tool lists nobody holds: the
/// time the delivery waited for the agent's lists, and then for the settle after the last
/// one, which never exceeds [`TOOLS_SETTLE`]. Printed for the record.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_first_prompt_tool_list_wait_cost() {
    for round in 0..4 {
        let rig = Rig::new();
        let module = rig.start().await;
        let binding = rig.binding();
        let run = module
            .start_run(&binding, "first", "ANTIGRAVITY_FIRST")
            .await;
        let status = settle(&module.runner, &binding, &run, 45).await;
        assert_eq!(status["state"], "completed", "{status}");
        let first = planners_from(&rig, 0)
            .into_iter()
            .next()
            .expect("the run sent a model request");
        assert!(
            declared(&first)
                .iter()
                .any(|name| name == "mcp_thalamus_echo"),
            "{:?}",
            declared(&first)
        );
        module.stop().await;
        eprintln!("round {round}: {:?}", FIRST_PROMPT_WAITS.lock().unwrap());
    }
    let waits = FIRST_PROMPT_WAITS.lock().unwrap().clone();
    assert!(!waits.is_empty());
    for (_, settled) in waits {
        assert!(
            settled <= TOOLS_SETTLE + Duration::from_millis(50),
            "{settled:?}"
        );
    }
}

/// An agent that never lists the plan's tools never gets the prompt. Each hand-over waits
/// [`TOOLS_LISTED_WAIT`] for the lists and is refused, the agent's process is retired, and
/// once the runner's second hand-over is refused too the send reads `not_delivered`: no
/// model request went out. With the lists answered again, the next send starts a new
/// process whose first request declares the plan's tool.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_refuses_a_first_prompt_whose_tools_were_never_listed() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let server = tool_server(&module);
    server.hold_tool_lists(true);
    module
        .send(&binding, "never-listed", "ANTIGRAVITY_NEVER_LISTED")
        .await;
    let status = tokio::time::timeout(TOOLS_LISTED_WAIT * 6, async {
        loop {
            let status = module
                .call(
                    &binding,
                    "session.send_status",
                    json!({"send_id": "never-listed"}),
                )
                .await;
            if status["state"] == "not_delivered" {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("the send was never refused");
    assert!(
        planners_from(&rig, 0).is_empty(),
        "a model request went out without the agent's tool lists: {status}"
    );
    assert!(server.held_tool_lists() >= MCP_CONNECTIONS);
    server.hold_tool_lists(false);
    let run = module
        .start_run(&binding, "listed", "ANTIGRAVITY_LISTED")
        .await;
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let first = planners_from(&rig, 0)
        .into_iter()
        .next()
        .expect("the run sent a model request");
    assert!(
        declared(&first)
            .iter()
            .any(|name| name == "mcp_thalamus_echo"),
        "{:?}",
        declared(&first)
    );
    module.stop().await;
}
