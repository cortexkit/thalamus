//! A plan change to a Claude Code session's tools through the module's host, with the test
//! playing Claude Code: the run's first model request is checked against the change whose
//! tools the host put on the session's process.
use super::live::played;
use super::*;
use crate::runner::session_change::{PendingPlan, HOST_TOOLS};
use serde_json::json;
use thalamus_harness::ledger::ReceiptState;

fn tool(name: &str) -> Value {
    json!({"name": name, "description": format!("The {name} tool."),
        "input_schema": {"type": "object", "properties": {}}})
}

fn adding_change(rig: &Rig, policy: &str) {
    rig.host.set_tools(crate::claude_code::host::Tools {
        server: crate::claude_code::mcp::Server::new(),
        url: "http://127.0.0.1:9".into(),
        lane: crate::claude_code::mcp::ModuleLane::new(rig.runner.clone(), rig._f.ledger.clone()),
    });
    let reference = rig.reference();
    let mut session = rig.runner.session(&reference).unwrap().unwrap();
    session
        .frozen
        .make_mut()
        .insert(HOST_TOOLS.into(), json!([tool("echo")]));
    session.change.pending = Some(
        serde_json::from_value(json!({
            "generation": 1, "policy": policy, "plan_identity": "adding-shout",
            "accepted_lineage": session.lineage, "selections": [],
            "tools": [["prefrontal-core", ["echo", "shout"]]],
            "baseline": session.baseline, "tools_changed": true,
            "tool_definitions": [tool("echo"), tool("shout")],
        }))
        .unwrap(),
    );
    rig.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
}

fn first_request(prompt: Value, listed: &Value) -> Value {
    let mut tools = listed.as_array().unwrap().clone();
    for tool in &mut tools {
        tool["name"] = json!(format!("mcp__thalamus__{}", tool["name"].as_str().unwrap()));
    }
    json!({"model": "claude-haiku-5-5", "messages": [prompt], "tools": tools})
}

async fn launch_with_adding_change(label: &str, policy: &str, applied: bool) {
    let rig = played(label).await;
    let reference = rig.reference();
    adding_change(&rig, policy);
    assert_eq!(rig.host.process_starts(&reference), 0);
    let uuid = rig.send("first prompt", "first").await;
    assert_eq!(rig.host.process_starts(&reference), 1);
    let (tools, installing) = rig.host.tools_to_start_on(&reference);
    let prompt = says("user", "first prompt");
    rig.took(&uuid, &prompt, "first");
    let request = first_request(prompt, &tools);
    assert_eq!(
        request["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["name"] == "mcp__thalamus__shout"),
        applied,
        "{request}"
    );
    assert_eq!(installing, applied.then_some(1));
    assert!(rig
        .host
        .played_run_start_plan(&reference, &tools, &request)
        .await
        .unwrap()
        .is_none());
    let baseline = rig.call("session.baseline", json!({})).await;
    assert_eq!(
        baseline["baseline"]["applied_generation"],
        u64::from(applied),
        "{baseline}"
    );
    let session = rig.runner.session(&reference).unwrap().unwrap();
    assert_eq!(
        session.change.pending.map(|plan| plan.generation),
        (!applied).then_some(1)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_due_addition_is_applied_in_the_first_request_after_launch() {
    launch_with_adding_change("cc-tools-due-on-launch", "immediately", true).await;
}

/// The change takes effect with the run's first request, after the gateway began to plan it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_is_watched_for_its_answer_when_its_first_request_brings_the_reminder() {
    use crate::claude_code::gateway::GatewaySessions;
    let rig = played("cc-tools-with-reminder").await;
    let reference = rig.reference();
    adding_change(&rig, "immediately");
    let mut session = rig.runner.session(&reference).unwrap().unwrap();
    let check = json!({"tool": "shout", "text": "Please answer with shout."});
    session.change.pending.as_mut().unwrap().answer_check =
        Some(serde_json::from_value(check).unwrap());
    rig.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    let uuid = rig.send("first prompt", "first").await;
    let (tools, _) = rig.host.tools_to_start_on(&reference);
    let prompt = says("user", "first prompt");
    rig.took(&uuid, &prompt, "first");
    let request = first_request(prompt.clone(), &tools);
    let hold = rig
        .host
        .played_run_start_plan(&reference, &tools, &request)
        .await;
    assert!(hold.unwrap().is_none());

    let send = json!({"send_id": "first"});
    let send = rig.call("session.send_status", send).await;
    let run = send["run_id"].as_str().unwrap();
    let stored = rig
        .runner
        .store
        .snapshot(&reference, |tx| tx.run_state::<Value>(run))
        .unwrap()
        .unwrap();
    assert_eq!(stored["answered"]["tool"], "shout", "{stored}");
    let seen = GatewaySessions::answer_check_seen(
        rig.host.as_ref(),
        &reference,
        run,
        std::slice::from_ref(&prompt),
        None,
    );
    assert!(
        seen.await.is_some(),
        "nothing says what the request carried"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn launching_does_not_make_a_waiting_tool_addition_due() {
    launch_with_adding_change("cc-tools-waiting-on-launch", "notes_until_rebuild", false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_queued_run_starts_with_an_addition_that_became_due_during_the_previous_run() {
    let rig = played("cc-tools-queued-addition").await;
    let reference = rig.reference();
    let uuid = rig.send("first prompt", "first").await;
    rig.took(&uuid, &says("user", "first prompt"), "first");
    rig.catch_up().await;
    assert!(rig.runner.active_run_start(&reference).is_some());
    adding_change(&rig, "immediately");
    let queued = rig
        .call(
            "session.send",
            json!({"prompt": "queued prompt", "send_id": "second", "delivery": "queue"}),
        )
        .await;
    assert!(queued["delivered"].is_null(), "{queued}");

    rig.append(&[facts_row(
        "msg_first",
        json!([{"type": "text", "text": "First answer."}]),
        1,
        "end_turn",
        10,
        2,
    )]);
    rig.stdout(json!({"type": "result", "subtype": "success", "is_error": false}));
    let delivery = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            rig.catch_up().await;
            rig.runner.observe(&reference).await;
            let receipts = {
                rig._f
                    .ledger
                    .lock()
                    .unwrap()
                    .session_receipts(&rig.handle)
                    .unwrap()
            };
            if let Some(receipt) = receipts.iter().find(|r| {
                r.request.text == "queued prompt" && r.state == ReceiptState::HandedToHost
            }) {
                break crate::claude_code::host::delivery_uuid(&receipt.request.delivery_id);
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the queued prompt was handed over after the first run ended");

    let (tools, installing) = rig.host.tools_to_start_on(&reference);
    let prompt = says("user", "queued prompt");
    rig.took(&delivery, &prompt, "second");
    let request = first_request(prompt, &tools);
    assert_eq!(
        request["tools"][1]["name"], "mcp__thalamus__shout",
        "{request}"
    );
    assert_eq!(installing, Some(1));
    assert!(rig
        .host
        .played_run_start_plan(&reference, &tools, &request)
        .await
        .unwrap()
        .is_none());
    let baseline = rig.call("session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 1, "{baseline}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_with_the_due_tools_supersedes_a_stale_install_attempt() {
    let rig = played("cc-tools-late-list").await;
    let reference = rig.reference();
    adding_change(&rig, "immediately");
    let uuid = rig.send("already listed", "first").await;
    // The host remembers a different installation attempt, but the process already
    // has exactly the tools the runner offers for this run.
    let stale = json!([tool("echo"), tool("other")]);
    host::Host::install_tools(
        &*rig.host,
        &rig.key,
        &json!({"generation": 1, "tools": stale}),
    )
    .await
    .unwrap();
    let prompt = says("user", "already listed");
    rig.took(&uuid, &prompt, "first");
    let current = json!([tool("echo"), tool("shout")]);
    let request = first_request(prompt, &current);
    assert!(
        rig.host
            .played_run_start_plan(&reference, &stale, &request)
            .await
            .unwrap()
            .is_none(),
        "the request matched the runner's offer but was held"
    );
    let baseline = rig.call("session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 1, "{baseline}");
    assert_eq!(rig.host.tools_to_start_on(&reference), (current, None));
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
