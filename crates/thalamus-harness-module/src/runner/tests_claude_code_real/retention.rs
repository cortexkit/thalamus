//! Real Claude Code 2.1.318 tests of a Claude Code session's retention (llm-runner
//! `retention`): once a session expires, every read answers `expired` and Claude Code's
//! process stops, while the session's folder, with Claude Code's session file in it, is
//! kept for Astrocyte, which bills from it. The folder is deleted only once Astrocyte's
//! acknowledgement lists the session and an hour has passed since the session became
//! done, by whichever module run first finds both. They use the parent module's rig.
use super::media::session_file;
use super::*;
use crate::claude_code::billing::DELETE_AFTER_MS;
use std::time::Duration;

/// The session as the module's billing roots file lists it, if it does.
fn declared(rig: &Rig, session: &str) -> Option<Value> {
    let file: Value =
        serde_json::from_slice(&std::fs::read(rig.root.join("claude-code/roots.json")).ok()?)
            .unwrap();
    file["roots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|root| root["session"] == session)
        .cloned()
}

/// Every read answers `expired`, naming the time the session expired.
async fn reads_expired(rig: &Rig, binding: &super::super::Binding, expired_at_ms: u64) {
    for method in ["session.read", "session.head"] {
        let body = json!({"method": method, "params": {}}).to_string();
        let refusal = rig
            .runner
            .dispatch(binding, body.as_bytes())
            .await
            .expect_err(&format!("{method} was answered after the session expired"));
        assert_eq!(
            (refusal.code.as_str(), refusal.detail.clone()),
            ("expired", Some(json!({"expired_at_ms": expired_at_ms}))),
            "{method}: {refusal:?}"
        );
    }
}

/// A turn on a session kept for a second: a second after the run ended the session
/// expires. Reads answer `expired` at once, naming its last activity plus its retention,
/// and `roots.json` marks it done, but its folder and session file stay as Claude Code
/// left them: without Astrocyte's acknowledgement, also past the hour and across a module
/// restart; and with it, until the hour since the session became done has passed. The
/// acknowledgement arrives while the module is down, and the module run started after it
/// deletes the folder and the session's entry once the hour has passed, finishing the
/// runner's cleanup of the session.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_keeps_an_expired_sessions_file_until_astrocyte_has_read_it() {
    // The module root sits in a data home of the test's own, where the module looks for
    // Astrocyte's acknowledgement file.
    let home = crate::tests::scratch::scratch("real-claude-code-retention");
    let mut rig = Rig::start_at(home.join("thalamus-harness"), None, &json!({})).await;
    let binding = rig.binding("cc-retention");
    let ended = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:plain]] a turn kept for a second", "send_id": "cc-retention-1",
                "model": model(), "plan": plan(), "retention": 1}),
        )
        .await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let reference = binding.session_ref().unwrap();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let id = session.host.as_ref().unwrap().native_id.0.clone();
    let lineage = session.lineage.clone();
    let folder = rig.root.join("claude-code/sessions").join(&id);
    let file = session_file(&rig, &reference);
    let turn_rows = std::fs::read(&file).unwrap();
    assert_eq!(declared(&rig, &id).unwrap()["state"], "active");
    let cleanup_pending = |rig: &Rig| {
        rig.runner
            .store
            .snapshot(&reference, |tx| tx.cleanup_pending(&lineage))
            .unwrap()
    };

    // The retention sweep expires the session a second after its run ended.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let done_at = loop {
        rig.runner.sweep().await;
        if let Some(entry) = declared(&rig, &id).filter(|entry| entry["state"] == "done") {
            break entry["done_at_ms"].as_u64().unwrap();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the session never became done: {:?}",
            declared(&rig, &id)
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let expired = rig.runner.session(&reference).unwrap().unwrap();
    let expired_at = expired.expired_at.unwrap();
    assert_eq!(expired_at, expired.last_activity + 1_000);
    reads_expired(&rig, &binding, expired_at).await;
    // Expiry stopped Claude Code, which may have added rows after the turn's own; from
    // here on nothing changes the file.
    let written = std::fs::read(&file).unwrap();
    assert!(
        written.starts_with(&turn_rows),
        "the turn's rows were not kept"
    );
    let kept = |when: &str| {
        assert!(folder.is_dir(), "{when}: the session's folder is gone");
        assert!(
            std::fs::read(&file).is_ok_and(|now| now == written),
            "{when}: the session file changed or is gone"
        );
    };
    rig.runner.sweep().await;
    kept("once expired");
    assert_eq!(cleanup_pending(&rig), [false, false, true]);

    // A module restart, Claude Code included. Without Astrocyte's acknowledgement the
    // folder stays, also once the hour since the session became done has passed.
    rig.restart().await;
    rig.host.set_clock(Some(done_at + DELETE_AFTER_MS));
    for _ in 0..3 {
        rig.runner.sweep().await;
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    kept("after a restart, without the acknowledgement");
    let entry = declared(&rig, &id).unwrap();
    assert_eq!(
        (entry["state"].clone(), entry["done_at_ms"].clone()),
        (json!("done"), json!(done_at)),
        "{entry}"
    );
    assert_eq!(cleanup_pending(&rig), [false, false, true]);
    reads_expired(&rig, &binding, expired_at).await;

    // Astrocyte acknowledges while the module is down. The next module run keeps the
    // folder until the hour has passed, then deletes it with the session's entry.
    rig.host.shutdown().await;
    rig.watcher.abort();
    let acks = home.join("astrocyte/acks");
    std::fs::create_dir_all(&acks).unwrap();
    std::fs::write(
        acks.join("claude-code.json"),
        json!({"version": 1, "read_through": [{"session": id, "at_ms": done_at}]}).to_string(),
    )
    .unwrap();
    rig.restart().await;
    rig.host.set_clock(Some(done_at + DELETE_AFTER_MS - 1));
    for _ in 0..3 {
        rig.runner.sweep().await;
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    kept("acknowledged, within the hour");
    rig.host.set_clock(Some(done_at + DELETE_AFTER_MS));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while folder.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the acknowledged session's folder was never deleted"
        );
        // A cleanup that waits is tried again a minute after its last try; this test
        // runs on the real clock, so it has the sweep try at once.
        rig.runner.sweep_visits_next(&reference);
        rig.runner.sweep().await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(!file.exists());
    assert_eq!(declared(&rig, &id), None);
    assert_eq!(cleanup_pending(&rig), [false, false, false]);
    reads_expired(&rig, &binding, expired_at).await;
}
