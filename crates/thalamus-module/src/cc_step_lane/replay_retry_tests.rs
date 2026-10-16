use super::*;

fn isolated(test: &str) {
    let path = std::env::temp_dir().join(format!(
        "thalamus-hook-fault-{}-{}.jsonl",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env("THALAMUS_HOOK_TEE", &path)
        .env("THALAMUS_REPLAY_HOOK_FAULT", "2")
        .env("THALAMUS_REPLAY_FAULT_CHILD", "1")
        .output()
        .unwrap();
    let _ = std::fs::remove_file(path);
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
}

#[cfg(not(feature = "replay-harness"))]
#[test]
fn hook_fault_env_has_no_effect_without_replay_feature() {
    isolated("cc_step_lane::tests::replay_retry_tests::production_fault_probe");
}

#[cfg(not(feature = "replay-harness"))]
#[tokio::test]
async fn production_fault_probe() {
    let rig = rig().await;
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    let more = r#"[{"role":"user","content":"hello"},{"role":"user","content":"retry check"}]"#;
    assert!(rig.turn(more).await.starts_with("HTTP/1.1 200"));
    assert_eq!(
        texts(&rig.forwarded()[1]),
        vec!["§1§ hello", "§2§ retry check"]
    );
}

#[cfg(feature = "replay-harness")]
fn tee_rows() -> Vec<Value> {
    std::fs::read_to_string(std::env::var_os("THALAMUS_HOOK_TEE").unwrap())
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[cfg(feature = "replay-harness")]
async fn retry(after_step: bool) {
    crate::step_contract::hook_tee::init();
    let rig = rig().await;
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    freshness_tests::terminal(&rig).await;
    let more = r#"[{"role":"user","content":"hello"},{"role":"user","content":"retry check"}]"#;
    assert!(rig.turn(more).await.starts_with("HTTP/1.1 503"));
    assert_eq!(rig.forwarded().len(), 1);
    let lost = rig.hook_records().await.pop().unwrap();
    assert!(
        lost.answer.is_none(),
        "the crash stand-in must not freeze Unavailable"
    );
    let setups = rig.mc.setups.load(Ordering::SeqCst);
    let conversation = rig
        .mids
        .current_conversation_key("step-session", None)
        .unwrap();
    if after_step {
        // A prefix that was already served can run a step without offering the
        // interrupted tail or advancing the served watermark past that prefix.
        rig.mc.push(StepScript::Identity);
        assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
        freshness_tests::terminal(&rig).await;
        assert_eq!(rig.mc.setups.load(Ordering::SeqCst), setups);
        assert_eq!(
            rig.mids
                .current_conversation_key("step-session", None)
                .unwrap(),
            conversation
        );
        assert_eq!(rig.hook_records().await.pop().unwrap().fence, lost.fence);
        assert!(rig.hook_records().await.pop().unwrap().answer.is_none());
    }
    assert!(rig.turn(more).await.starts_with("HTTP/1.1 200"));
    let committed = rig.hook_records().await.pop().unwrap();
    assert_eq!(committed.fence, lost.fence);
    assert_eq!(rig.mc.setups.load(Ordering::SeqCst), setups);
    assert_eq!(
        rig.mids
            .current_conversation_key("step-session", None)
            .unwrap(),
        conversation
    );
    let rows = tee_rows();
    let hooks: Vec<_> = rows
        .iter()
        .filter(|row| row["method"] == "transform.hook")
        .collect();
    assert_eq!(hooks.len(), 3);
    assert_eq!(hooks[1]["params_bytes"], hooks[2]["params_bytes"]);
    assert_eq!(hooks[1]["params"], hooks[2]["params"]);
    assert_eq!(hooks[1]["request_id"], hooks[2]["request_id"]);
    assert_eq!(hooks[1]["error_code"], "replay_hook_crash");
    assert!(hooks[2]["error_code"].is_null());
    let answer: Vec<u8> = serde_json::from_value(hooks[2]["answer_bytes"].clone()).unwrap();
    let wire: Value = serde_json::from_slice(&committed.answer.unwrap().wire).unwrap();
    assert_eq!(
        wire,
        json!([serde_json::from_slice::<Value>(&answer).unwrap()])
    );
    assert_eq!(
        texts(rig.forwarded().last().unwrap()),
        vec!["§1§ hello", "§3§ retry check"]
    );
    if after_step {
        assert!(rows.iter().any(|row| row["method"] == "compaction.step"
            && row["sequence"].as_u64() > hooks[1]["sequence"].as_u64()
            && row["sequence"].as_u64() < hooks[2]["sequence"].as_u64()));
        assert_eq!(
            hooks[1]["params"]["lineage_id"],
            committed.fence.request_id.split("-hook-").next().unwrap()
        );
    }
}

#[cfg(feature = "replay-harness")]
#[tokio::test]
async fn lost_hook_resumes_identical_params_and_commits_resend() {
    if std::env::var_os("THALAMUS_REPLAY_FAULT_CHILD").is_none() {
        isolated("cc_step_lane::tests::replay_retry_tests::lost_hook_resumes_identical_params_and_commits_resend");
        return;
    }
    retry(false).await;
}

#[cfg(feature = "replay-harness")]
#[tokio::test]
async fn lost_hook_resumes_identically_after_truncated_step() {
    if std::env::var_os("THALAMUS_REPLAY_FAULT_CHILD").is_none() {
        isolated("cc_step_lane::tests::replay_retry_tests::lost_hook_resumes_identically_after_truncated_step");
        return;
    }
    retry(true).await;
}
