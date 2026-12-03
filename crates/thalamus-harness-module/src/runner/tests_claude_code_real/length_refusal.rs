//! A real Claude Code turn through the production gateway, with a single length refusal.

use super::*;
use crate::runner::length_refusal_support::{self as evidence, Logs, Model};
use crate::runner::test_providers::{attach_to_runner, Mc};

async fn observe(refusal: &'static str) {
    let logs = Logs::start();
    let label = format!("length-refusal-claude-code-{refusal}");
    let root = crate::tests::scratch::scratch(&label);
    std::fs::create_dir_all(&root).unwrap();
    let stdout = root.join("claude-stdout.jsonl");
    let wrapper = root.join("observe-claude");
    let executable = PathBuf::from(std::env::var_os("THALAMUS_CLAUDE_CODE_BIN").unwrap());
    // exec preserves Claude Code's PID and arguments; tee also keeps its exact result line.
    std::fs::write(
        &wrapper,
        format!("#!/bin/bash\nexec {executable:?} \"$@\" > >(tee -a {stdout:?})\n"),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let rig = Rig::start_running(root, None, &json!({}), wrapper).await;
    let mc = Arc::new(Mc::default());
    attach_to_runner(&rig.runner, &rig.store, &mc);
    let model_standin = Model::start(0, rig.port, refusal);
    use crate::claude_code::gateway::{self, tests as stand_in};
    let gateway = gateway::Gateway::start(gateway::GatewayConfig {
        upstream: gateway::Upstream::plain_http(&format!("127.0.0.1:{}", model_standin.port))
            .unwrap(),
        sessions: rig.host.clone(),
        vault: gateway::Vault::new(Arc::new(stand_in::FakeVault::new())),
    })
    .await
    .unwrap();
    rig.host.set_gateway(gateway.base_url());
    let binding = rig.binding("cc-length-refusal");
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let send = json!({"prompt": "[[script:plain]] Observe one plain answer.",
        "send_id": "length-refusal", "model": model(), "plan": managed});
    let (status, before) = tokio::join!(
        rig.turn(&binding, send),
        model_standin.release_after_snapshot(&mc)
    );
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    let reference = binding.session_ref().unwrap();
    let file = match rig.runner.session(&reference).unwrap().unwrap().content {
        Some(crate::runner::store::harness_content::ContentLocator::ClaudeCode {
            file, ..
        }) => file,
        other => panic!("no Claude Code journal: {other:?}"),
    };
    let raw_stdout = std::fs::read_to_string(stdout).unwrap();
    let results: Vec<&str> = raw_stdout
        .lines()
        .filter(|line| {
            serde_json::from_str::<Value>(line).is_ok_and(|value| value["type"] == "result")
        })
        .collect();
    assert_eq!(
        results.len(),
        1,
        "expected one native result line: {raw_stdout}"
    );
    let result: Value = serde_json::from_str(results[0]).unwrap();
    evidence::emit(
        &label,
        "cc-length-refusal",
        &model_standin,
        &logs,
        &mc,
        before,
        json!({"api": "anthropic", "run": status, "session_read": read,
            "log_aliases": [reference, result["session_id"]],
            "claude_result_lines": results,
            "claude_journal": std::fs::read_to_string(file).unwrap()}),
    )
    .await;
    if refusal == "none" {
        assert_eq!(status["state"], "completed", "{status}");
    }
    rig.host.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_length_refusal_anthropic() {
    observe("anthropic").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_length_refusal_control() {
    observe("none").await;
}

/// End to end on Claude Code: the stand-in model refuses the first request with
/// Anthropic's exact body; the run ends `error` / `context_overflow` with the provider's
/// own message, which the gateway kept (Claude Code's own result says only "Prompt is too
/// long"); the compaction provider is called once (`compaction.ride`), `over_limit` with
/// the count that message states; it answers with a smaller view, and the next send's
/// first request is rendered from that view and is answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_length_refusal_rides_and_the_next_send_renders_its_view() {
    let label = "length-refusal-e2e-claude-code";
    let root = crate::tests::scratch::scratch(label);
    std::fs::create_dir_all(&root).unwrap();
    let executable = PathBuf::from(std::env::var_os("THALAMUS_CLAUDE_CODE_BIN").unwrap());
    let rig = Rig::start_running(root, None, &json!({}), executable).await;
    let mc = Arc::new(Mc::default());
    attach_to_runner(&rig.runner, &rig.store, &mc);
    let model_standin = Model::start(0, rig.port, "anthropic");
    use crate::claude_code::gateway::{self, tests as stand_in};
    let gateway = gateway::Gateway::start(gateway::GatewayConfig {
        upstream: gateway::Upstream::plain_http(&format!("127.0.0.1:{}", model_standin.port))
            .unwrap(),
        sessions: rig.host.clone(),
        vault: gateway::Vault::new(Arc::new(stand_in::FakeVault::new())),
    })
    .await
    .unwrap();
    rig.host.set_gateway(gateway.base_url());
    let binding = rig.binding("cc-length-refusal-e2e");
    let reference = binding.session_ref().unwrap();
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let send = json!({"prompt": format!("[[script:plain]] {}", evidence::FIRST_PROMPT),
        "send_id": "length-refusal", "model": model(), "plan": managed});
    let (status, ()) = tokio::join!(
        rig.turn(&binding, send),
        model_standin.release_with_ride_view(&mc, evidence::SUMMARY)
    );
    evidence::assert_context_overflow(
        &status,
        "prompt is too long: 213456 tokens > 200000 maximum",
        "prompt_too_long",
    );
    assert_eq!(
        model_standin.captures()["captures"]
            .as_array()
            .unwrap()
            .len(),
        1,
        "only the first refused request should reach the provider"
    );
    let ride =
        evidence::ride_after_refusal(&mc, || evidence::ride_view_kept(&rig.runner, &reference))
            .await;
    assert_eq!(ride["causes"], json!(["over_limit"]), "{ride}");
    assert_eq!(ride["request_tokens"], 213_456, "{ride}");

    let second = rig
        .turn(
            &binding,
            json!({"prompt": format!("[[script:plain]] {}", evidence::SECOND_PROMPT),
                "send_id": "after-refusal"}),
        )
        .await;
    assert_eq!(second["state"], "completed", "{second}");
    // Claude Code drops its own "Prompt is too long" turn and merges the refused prompt
    // into the next user message, so the request still carries that prompt's text
    // beside the new one, after the view's summary; the view's cut can't remove it there.
    evidence::assert_rendered_from_the_view(&model_standin, false);
    assert_eq!(mc.calls_to("compaction.ride").len(), 1);
    rig.host.shutdown().await;
}
