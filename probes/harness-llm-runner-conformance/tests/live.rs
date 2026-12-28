#![cfg(target_os = "linux")]
#[path = "support/around_message.rs"]
mod around_message;
#[path = "support/claude_code.rs"]
mod claude_code;
#[path = "support/crash.rs"]
mod crash;
#[path = "support/host.rs"]
mod host;
#[path = "support/model.rs"]
mod model;
#[path = "support/native.rs"]
mod native;
#[path = "support/pi.rs"]
mod pi;
#[path = "support/rig.rs"]
mod rig;
#[path = "support/route.rs"]
mod route;
#[path = "support/routing_fixture.rs"]
mod routing_fixture;
#[path = "support/step_hooks.rs"]
mod step_hooks;
#[path = "support/tool_result_cut.rs"]
mod tool_result_cut;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires private pinned CK_SUBC_BIN and THALAMUS_SUBCONSCIOUS_ROOT plus a pinned host; see README"]
async fn real_runner_preflight_spawn() {
    use cortexkit_role_harness::Harness;

    let subject = rig::Subject::new();
    let scratch = std::path::PathBuf::from(
        std::env::var_os("THALAMUS_CONFORMANCE_SCRATCH")
            .expect("set THALAMUS_CONFORMANCE_SCRATCH to private job storage"),
    );
    rig::private_dir(&scratch).unwrap();
    let root = tempfile::Builder::new()
        .prefix("preflight-")
        .tempdir_in(scratch)
        .unwrap();
    match subject.spawn(&root.path().join("smoke")).await {
        Ok(instance) => drop(instance),
        Err(error) => {
            let kept = root.keep();
            panic!(
                "preflight spawn failed: {error:?}; evidence: {}",
                kept.display()
            );
        }
    }
    subject.assert_shutdown_succeeded();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the private pinned daemon and KIT_HOST=claude-code with its pinned host binary"]
async fn real_claude_dispatch_result_formats_do_not_leak_between_sessions() {
    use cortexkit_role_harness::Harness;
    use cortexkit_role_llm_runner_conformance::{
        LlmRunnerSubject, Reply, RunnerRoute, Script, ScriptedPart, ScriptedToolCall,
        ScriptedToolOutcome, ScriptedTurn,
    };
    use serde_json::{json, Value};
    use std::{path::PathBuf, time::Duration};

    assert_eq!(host::Host::selected(), host::Host::ClaudeCode);
    let subject = rig::Subject::new();
    let scratch = PathBuf::from(
        std::env::var_os("THALAMUS_CONFORMANCE_SCRATCH")
            .expect("set THALAMUS_CONFORMANCE_SCRATCH to private job storage"),
    );
    rig::private_dir(&scratch).unwrap();
    let root = tempfile::tempdir_in(scratch).unwrap();
    let runner = subject.spawn(&root.path().join("probe")).await.unwrap();
    let arguments = json!({"marker":"dispatch-format"});
    let legacy_session = "legacy-dispatch";
    subject
        .set_scripted_tool_outcome(
            legacy_session,
            &arguments,
            ScriptedToolOutcome::LegacyErrorResult {
                body: json!({"output":"failed 😀\n","isError":true}),
            },
        )
        .await
        .unwrap();
    // Both calls reuse the same id and arguments. Start the ordinary session while
    // the legacy error is configured, so a change to other sessions' formats is visible.
    for (session, expected) in [
        ("ordinary-dispatch", "tool-result/v1"),
        (legacy_session, "legacy"),
    ] {
        let key = (native::bound_name(session), arguments.to_string());
        let session_ref = native::session_ref_for_host(session, host::Host::ClaudeCode).unwrap();
        subject
            .model
            .shared
            .0
            .lock()
            .unwrap()
            .dispatch_formats
            .insert(
                key.clone(),
                tool_result_cut::DispatchFormatProbe::new(&runner.root, session_ref),
            );
        subject
            .install_script(
                session,
                Script {
                    turns: vec![
                        ScriptedTurn::new(vec![ScriptedPart::ToolCall(ScriptedToolCall {
                            tool_call_id: "dispatch-format-call".into(),
                            tool: "conformance_echo".into(),
                            arguments: arguments.clone(),
                            result: json!("ordinary success"),
                            hold: false,
                        })]),
                        ScriptedTurn::new(vec![ScriptedPart::Text("finished".into())]),
                    ],
                },
            )
            .await
            .unwrap();
        let route = subject
            .session_route(&runner, session, &subject.owner_stamp())
            .await
            .unwrap();
        let mut params = subject.send_fields(session, true);
        params.insert("prompt".into(), json!("Run the scripted tool once."));
        params.insert("send_id".into(), json!(session));
        let admission = route.request("session.send", Value::Object(params)).await;
        assert!(matches!(admission, Ok(Reply::Response(_))), "{admission:?}");
        let observed = tokio::time::timeout(Duration::from_secs(45), async {
            loop {
                let observed = subject.model.shared.0.lock().unwrap().dispatch_formats[&key]
                    .observed
                    .clone();
                if !observed.is_empty() {
                    break observed;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the provider saw no dispatch for {session}"));
        assert_eq!(observed, [Ok(expected.to_owned())], "{session}");
        println!("DISPATCH_RESULT_FORMAT session={session} format={expected}");
    }
    drop(runner);
    subject.assert_shutdown_succeeded();
}

/// A daemon lost while its harness module's process group holds a survivor: the next
/// daemon on the root refuses the module (`module_warming`) until the survivor exits,
/// then starts it. This is the daemon-loss control, not a runner kill; the runner-only
/// crash cuts are the kit's `crash_at_*` cases. Linux only, like the kit runs.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires private pinned CK_SUBC_BIN and THALAMUS_SUBCONSCIOUS_ROOT, OpenCode 2 and KIT_RESTART_SURVIVAL=1; see README"]
async fn daemon_loss_survivor_control() {
    let subject = rig::Subject::new();
    let scratch = std::path::PathBuf::from(
        std::env::var_os("THALAMUS_CONFORMANCE_SCRATCH")
            .expect("set THALAMUS_CONFORMANCE_SCRATCH to private job storage"),
    );
    rig::private_dir(&scratch).unwrap();
    let root = tempfile::Builder::new()
        .prefix("daemon-loss-")
        .tempdir_in(scratch)
        .unwrap();
    let result = rig::daemon_loss::survivor_control(&subject, &root.path().join("control")).await;
    subject.assert_shutdown_succeeded();
    if let Err(error) = result {
        let kept = root.keep();
        panic!(
            "daemon-loss survivor control failed: {error:?}; evidence: {}",
            kept.display()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "records thalamus-around-message-v1; requires the pinned daemon, selected real host and THALAMUS_AROUND_MESSAGE_CAPTURE"]
async fn real_runner_around_message_capture() {
    let output = std::path::PathBuf::from(
        std::env::var_os("THALAMUS_AROUND_MESSAGE_CAPTURE")
            .expect("set THALAMUS_AROUND_MESSAGE_CAPTURE to a new per-host output folder"),
    );
    around_message::capture(&output).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires private pinned CK_SUBC_BIN and THALAMUS_SUBCONSCIOUS_ROOT plus a pinned host; see README"]
async fn real_runner_conformance() {
    let subject = rig::Subject::new();
    // Remote checkout ancestors can belong to a different uid. The daemon only
    // trusts connection-file ancestors owned by itself or root, so allow private
    // job storage instead of weakening that ownership check.
    let scratch = std::env::var_os("THALAMUS_CONFORMANCE_SCRATCH")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".scratch"));
    rig::private_dir(&scratch).unwrap();
    let root = tempfile::Builder::new()
        .prefix("run-")
        .tempdir_in(scratch)
        .unwrap();
    let work = root.path().join("suite");
    use cortexkit_role_harness::Harness;
    use cortexkit_role_llm_runner_conformance::{
        LlmRunnerSubject, RunnerRoute, Script, ScriptedPart, ScriptedToolCall, ScriptedTurn,
    };
    let smoke = match subject.spawn(&root.path().join("smoke")).await {
        Ok(smoke) => smoke,
        Err(error) => {
            let kept = root.keep();
            panic!(
                "preflight spawn failed: {error:?}; private daemon evidence: {}",
                kept.display()
            );
        }
    };
    let arguments = serde_json::json!({"marker":"live-adapter-preflight"});
    subject
        .install_script(
            "preflight",
            Script {
                turns: vec![
                    ScriptedTurn::new(vec![ScriptedPart::ToolCall(ScriptedToolCall {
                        tool_call_id: "preflight-call".into(),
                        tool: "conformance_echo".into(),
                        arguments: arguments.clone(),
                        result: serde_json::json!({"marker":"PREFLIGHT_ECHO_RESULT"}),
                        hold: false,
                    })]),
                    ScriptedTurn::new(vec![ScriptedPart::Text("PREFLIGHT_COMPLETE".into())]),
                ],
            },
        )
        .await
        .unwrap();
    let route = match subject
        .session_route(&smoke, "preflight", &subject.owner_stamp())
        .await
    {
        Ok(route) => route,
        Err(error) => {
            let kept = root.keep();
            panic!(
                "preflight route failed: {error:?}; private daemon evidence: {}",
                kept.display()
            );
        }
    };
    let mut params = subject.send_fields("preflight", true);
    subject.check_selected_turn_opt_in(&route).await.unwrap();
    params.insert(
        "prompt".into(),
        serde_json::json!("Exercise the scripted model and echo provider."),
    );
    params.insert("send_id".into(), serde_json::json!("preflight"));
    let admission = route
        .request("session.send", serde_json::Value::Object(params))
        .await;
    println!("PREFLIGHT_ADMISSION {admission:?}");
    let preflight = tokio::time::timeout(std::time::Duration::from_secs(45), async {
        while {
            let state = subject.model.shared.0.lock().unwrap();
            let completed_exchange = state.requests.iter().any(|request| {
                request["messages"].as_array().is_some_and(|messages| {
                    messages.iter().any(|m| {
                        // An OpenAI-compatible tool message, or an Anthropic Messages user
                        // message holding a `tool_result` block (Claude Code's gateway).
                        let result = m["role"] == "tool"
                            || (m["role"] == "user" && m.to_string().contains("\"tool_result\""));
                        result && m.to_string().contains("PREFLIGHT_ECHO_RESULT")
                    })
                })
            });
            state.counts.get(&arguments.to_string()).copied() != Some(1) || !completed_exchange
        } {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await;
    let model_requests = subject.model.shared.0.lock().unwrap().requests.len();
    println!(
        "PREFLIGHT model_requests={} echo_invocations={} completed_exchange={}",
        model_requests,
        subject.tool_invocations(&arguments).await,
        preflight.is_ok()
    );
    std::fs::write(
        root.path().join("model-requests.json"),
        serde_json::to_vec_pretty(&subject.model.shared.0.lock().unwrap().requests).unwrap(),
    )
    .unwrap();
    drop(route);
    drop(smoke);
    let options = cortexkit_role_llm_runner_conformance::SuiteOptions::new()
        .with_progress(subject.case_progress());
    let report = cortexkit_role_llm_runner_conformance::run_suite_with(&subject, &work, options)
        .await
        .unwrap();
    if std::env::var_os("KIT_KEEP_LOGS").is_some_and(|value| value == "1") {
        // The loopback knows which requests really reached the model, not just
        // which requests the host started to render.
        std::fs::write(
            root.path().join("model-requests.log"),
            serde_json::to_vec(&subject.model.shared.0.lock().unwrap().requests).unwrap(),
        )
        .unwrap();
    }
    subject.assert_shutdown_succeeded();
    let rendered = report.render();
    println!("{rendered}");
    let destination = std::path::PathBuf::from(
        std::env::var_os("CONFORMANCE_REPORT")
            .expect("set CONFORMANCE_REPORT to a durable report path outside target/"),
    );
    std::fs::write(&destination, &rendered).unwrap();
    if preflight.is_err() || !matches!(report.verdict, cortexkit_role_llm_runner_conformance::SuiteVerdict::Passed | cortexkit_role_llm_runner_conformance::SuiteVerdict::ConformingForDeclaredCapabilities { .. }) {
        let kept = root.keep();
        panic!("conformance failed; kit report: {}; private daemon evidence: {}", destination.display(), kept.display());
    }
}
