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
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_length_refusal_anthropic() {
    observe("anthropic").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_length_refusal_control() {
    observe("none").await;
}
