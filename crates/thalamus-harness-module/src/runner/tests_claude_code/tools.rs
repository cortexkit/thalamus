//! A plan change to a Claude Code session's tools through the module's host, with the test
//! playing Claude Code: the run's first model request is checked against the change whose
//! tools the host put on the session's process.
use super::live::played;
use super::*;
use crate::runner::session_change::{PendingPlan, HOST_TOOLS};

fn tool(name: &str) -> Value {
    json!({"name": name, "description": format!("The {name} tool."),
        "input_schema": {"type": "object", "properties": {}}})
}

/// An optional change whose tools the run's first request offers neither of, nor those
/// the plan in effect offers: nothing goes out on them. The run is stopped at its start
/// and ends `error` with `host_relaunch_failed`; the host's next process starts on the
/// plan in effect's tools, the send goes to it again as a new run, and the change stays
/// pending.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_optional_change_a_first_request_offers_neither_plan_of_stays_pending() {
    use cortexkit_role_llm_runner::errors::run_error_classes::HOST_RELAUNCH_FAILED;
    let rig = played("cc-tools-neither").await;
    rig.host.set_tools(crate::claude_code::host::Tools {
        server: crate::claude_code::mcp::Server::new(),
        url: "http://127.0.0.1:9".into(),
        lane: crate::claude_code::mcp::ModuleLane::new(rig.runner.clone(), rig._f.ledger.clone()),
    });
    let reference = rig.reference();
    // The plan in effect offers `echo`; an optional change, due at once, offers `echo` and
    // `shout`.
    let previous = json!([tool("echo")]);
    let changed = json!([tool("echo"), tool("shout")]);
    let mut session = rig.runner.session(&reference).unwrap().unwrap();
    session
        .frozen
        .make_mut()
        .insert(HOST_TOOLS.into(), previous.clone());
    let pending: PendingPlan = serde_json::from_value(json!({
        "generation": 1, "policy": "immediately", "plan_identity": "changed",
        "accepted_lineage": session.lineage, "selections": [],
        "tools": [["prefrontal-core", ["echo", "shout"]]],
        "baseline": serde_json::to_value(&session.baseline).unwrap(),
        "tools_changed": true, "tool_definitions": changed,
    }))
    .unwrap();
    session.change.pending = Some(pending);
    rig.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();

    // Between runs the host puts the change's tools on the session's process, as the
    // runner has it do before a send (`Host::install_tools`); this rig's session never
    // comes to rest, so the test hands the host the change itself.
    let offer = rig.runner.run_start_surface(&reference).await.unwrap();
    assert_eq!(offer["install"], true, "{offer}");
    host::Host::install_tools(rig.host.as_ref(), &rig.key, &offer)
        .await
        .unwrap();
    let uuid = rig.send("neither please", "neither-1").await;
    assert_eq!(
        rig.host.tools_to_start_on(&reference),
        (changed.clone(), Some(1))
    );
    let prompt = says("user", "neither please");
    rig.took(&uuid, &prompt, "neither-1");
    let run = rig
        .call("session.send_status", json!({"send_id": "neither-1"}))
        .await["run_id"]
        .clone();
    for _ in 0..100 {
        rig.catch_up().await;
        rig.runner.observe(&reference).await;
        if rig.call("run.status", json!({"run_id": run})).await["state"] == "active" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    // The run's first request offers a tool neither plan has.
    let sent = json!({"model": "claude-haiku-5-5",
        "tools": [{"name": "mcp__thalamus__other", "description": "Another tool.",
            "input_schema": {"type": "object", "properties": {}}}],
        "messages": [prompt]});
    let held = rig
        .host
        .first_request_tools(&reference, &sent)
        .await
        .unwrap();
    assert!(held.is_some(), "the request went ahead");
    // The host takes the change's tools off the process, so its next one starts on the
    // plan in effect's.
    assert_eq!(
        rig.host.tools_to_start_on(&reference),
        (previous.clone(), None)
    );

    // Claude Code drops the held request when its turn is stopped, and the turn ends.
    rig.stdout(json!({"type": "result", "subtype": "success", "is_error": false}));
    let mut status = Value::Null;
    for _ in 0..200 {
        rig.catch_up().await;
        rig.runner.observe(&reference).await;
        status = rig.call("run.status", json!({"run_id": run})).await;
        if status["state"] != "active" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["class"], HOST_RELAUNCH_FAILED, "{status}");

    // The send goes again as a new run, on the plan in effect, and the change waits.
    let mut again = Value::Null;
    for _ in 0..100 {
        rig.runner.observe(&reference).await;
        again = rig
            .call("session.send_status", json!({"send_id": "neither-1"}))
            .await;
        let delivered = rig
            ._f
            .ledger
            .lock()
            .unwrap()
            .session_receipts(&rig.handle)
            .unwrap()
            .iter()
            .filter(|receipt| receipt.request.text == "neither please")
            .count();
        if again["run_id"] != run && delivered == 2 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_ne!(again["run_id"], run, "{again}");
    let receipts = rig
        ._f
        .ledger
        .lock()
        .unwrap()
        .session_receipts(&rig.handle)
        .unwrap();
    assert_eq!(
        receipts
            .iter()
            .filter(|receipt| receipt.request.text == "neither please")
            .count(),
        2,
        "the send was handed over again"
    );
    assert_eq!(rig.host.tools_to_start_on(&reference), (previous, None));
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let pending = session.change.pending.expect("the change stays pending");
    assert_eq!(pending.generation, 1);
    assert_eq!(session.baseline.applied_generation, 0);
}
