//! Exercise the real managed-step paths in an isolated process: the capture
//! directory is process-wide and must not collect unrelated parallel tests.
use super::*;
use cortexkit_role_llm_runner::read::{EntrySource, ModelEntry};
use std::{
    process::{Command, Stdio},
    time::{Duration, Instant},
};

const CAPTURE_ROOT: &str = "THALAMUS_MODEL_CAPTURE_TEST_ROOT";
const PROBE: &str = "runner::tests::compaction_tests::model_capture_tests::non_compaction_plain_and_tag_only_steps_are_captured";

async fn capture_probe(root: &std::path::Path) {
    let capture = root.join(crate::compaction::model_capture::MODEL_INPUTS_FILE);
    for (index, render_tags) in [false, true].into_iter().enumerate() {
        let h = hosted();
        let plan = render_tags.then(|| {
            let mut plan = worker_plan();
            plan["render_tags"] = json!(true);
            plan
        });
        plain_turn(&h, "a non-compaction prompt", "plain", plan).await;
        let rendered = h.step().await;
        assert!(matches!(rendered, StepOutcome::Send(_)), "{rendered:?}");
        let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
        assert!(session.compaction.is_none());
        let snapshot =
            h.f.runner
                .store
                .snapshot(&h.session_ref(), |tx| {
                    tx.temporary_full_snapshot(&session.lineage)
                })
                .unwrap();
        let raw: Vec<Value> = snapshot
            .history
            .iter()
            .map(|row| serde_json::from_str(row).unwrap())
            .collect();
        let lines: Vec<Value> = std::fs::read_to_string(&capture)
            .expect("non-compaction step did not create a capture")
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            lines.len(),
            index + 1,
            "each managed step must produce exactly one capture"
        );
        let line = lines.last().unwrap();
        assert_eq!(line["session_ref"], h.session_ref());
        let entries: Vec<ModelEntry> = serde_json::from_value(line["entries"].clone()).unwrap();
        assert_eq!(entries.len(), raw.len());
        assert!(!entries.is_empty());
        for (ordinal, (entry, message)) in entries.iter().zip(&raw).enumerate() {
            assert_eq!(
                entry.source,
                EntrySource::Message {
                    ordinal: ordinal as u64,
                    mid: message["info"]["id"].as_str().unwrap().into()
                }
            );
            if !render_tags {
                assert_eq!(&entry.message, message);
            }
        }
        if render_tags {
            let plain = raw[0]["parts"][0]["text"].as_str().unwrap();
            let tagged = entries[0].message["parts"][0]["text"].as_str().unwrap();
            assert_ne!(tagged, plain);
            assert!(tagged.ends_with(plain));
        }
        assert!(
            h.mc.calls.lock().unwrap().is_empty(),
            "capture must not require a compaction provider"
        );
    }
}

#[tokio::test]
async fn non_compaction_plain_and_tag_only_steps_are_captured() {
    if let Some(root) = std::env::var_os(CAPTURE_ROOT) {
        capture_probe(std::path::Path::new(&root)).await;
        return;
    }
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", PROBE, "--nocapture", "--test-threads=1"])
        .env(CAPTURE_ROOT, root.path())
        .env(crate::runner::crash_hook::CRASH_DIR_ENV, root.path())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    while child.try_wait().unwrap().is_none() {
        if Instant::now() > deadline {
            let _ = child.kill();
            child.wait().unwrap();
            panic!("capture probe did not complete");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn window_confirmations_capture_actual_parts_once_after_native_assignment() {
    const NAME: &str = "runner::tests::compaction_tests::model_capture_tests::window_confirmations_capture_actual_parts_once_after_native_assignment";
    if let Some(root) = std::env::var_os(CAPTURE_ROOT) {
        use crate::bridge::shim_v4::Step;
        let path =
            std::path::Path::new(&root).join(crate::compaction::model_capture::MODEL_INPUTS_FILE);
        let h = hosted();
        h.admit().await;
        let session = h.f.runner.session(&h.session_ref()).unwrap().unwrap();
        let raw =
            h.f.runner
                .store
                .snapshot(&h.session_ref(), |tx| {
                    tx.temporary_full_snapshot(&session.lineage)
                })
                .unwrap()
                .history;
        let mut messages: Vec<Value> = raw
            .iter()
            .map(|raw| serde_json::from_str(raw).unwrap())
            .collect();
        messages[0]["parts"][0]["text"] = json!("§1§ exactly what the shim rendered");
        assert!(!path.exists(), "opening a window is not a model step");
        for _ in 0..2 {
            h.f.batch_for(
                &h.session_ref(),
                vec![Step {
                    model_input: Some(json!({"id":"first-window-step","messages":messages})),
                    ..Default::default()
                }],
            )
            .await;
        }
        let lines: Vec<Value> = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            lines.len(),
            1,
            "transport replay must not invent a model call"
        );
        assert_eq!(lines[0]["entries"][0]["message"], messages[0]);
        let captured: Vec<ModelEntry> =
            serde_json::from_value(lines[0]["entries"].clone()).unwrap();
        assert_eq!(
            captured[0].source,
            EntrySource::Message {
                ordinal: 0,
                mid: messages[0]["info"]["id"].as_str().unwrap().into()
            }
        );
        let later = json!({"info":{"id":"later-native","role":"user"},"parts":[{"id":"later-part","type":"text","text":"later"}]});
        h.f.batch_for(
            &h.session_ref(),
            vec![Step {
                model_input: Some(json!({"id":"second-window-step","messages":[later]})),
                ..Default::default()
            }],
        )
        .await;
        assert_eq!(std::fs::read_to_string(&path).unwrap().lines().count(), 1);
        h.f.host.push_raw(&later.to_string());
        h.f.observe(&h.session_ref()).await;
        let lines: Vec<Value> = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            lines.len(),
            2,
            "a deferred tail is captured once its native ordinal exists"
        );
        assert_eq!(lines[1]["entries"][0]["message"], later);
        return;
    }
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", NAME, "--nocapture", "--test-threads=1"])
        .env(CAPTURE_ROOT, root.path())
        .env(crate::runner::crash_hook::CRASH_DIR_ENV, root.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}
