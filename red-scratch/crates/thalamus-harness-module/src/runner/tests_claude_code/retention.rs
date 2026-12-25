//! Retention on a Claude Code session, with the test playing Claude Code's session file
//! and Astrocyte's acknowledgement file. When the session expires the runner erases what
//! it holds of it, so every read answers `expired`, and marks the session done in
//! `roots.json`. The session's folder, with Claude Code's session file in it, is the copy
//! Astrocyte bills from: it is kept until Astrocyte's acknowledgement lists the session
//! and an hour has passed since it became done, and deleted at the first retention sweep
//! after that, by whichever module run makes it.
use super::*;
use crate::claude_code::billing::DELETE_AFTER_MS;
use crate::runner::billing::TrackerInstallation;
use serde_json::json;
use std::sync::atomic::Ordering;

/// The retention the tests' sends ask for, in seconds.
const KEEP_S: u64 = 60;

/// When the tests' sessions were last active.
const T: u64 = 1_790_000_000_000;

impl Rig {
    /// Claude Code's own id for the rig's session.
    fn claude_session(&self) -> uuid::Uuid {
        self.handle.0.parse().unwrap()
    }

    /// The session's private folder, which holds its config folder and session file.
    fn session_folder(&self) -> std::path::PathBuf {
        self.root()
            .join("claude-code/sessions")
            .join(&self.handle.0)
    }

    /// The session as Astrocyte's billing roots file lists it, if it does.
    fn declared(&self) -> Option<Value> {
        let file: Value = serde_json::from_slice(
            &std::fs::read(self.root().join("claude-code/roots.json")).ok()?,
        )
        .unwrap();
        file["roots"]
            .as_array()
            .unwrap()
            .iter()
            .find(|root| root["session"] == self.handle.0)
            .cloned()
    }

    /// Declare the session to Astrocyte as its first Claude Code process start does.
    fn declare(&self) {
        self.host
            .billing()
            .declare(
                self.claude_session(),
                &self.reference(),
                "prefrontal-core",
                &self.binding.identity.session,
            )
            .unwrap();
    }

    /// Astrocyte's acknowledgement file, listing the session as read through.
    fn acknowledge(&self) {
        let acks = self._dir.path().join("astrocyte/acks");
        std::fs::create_dir_all(&acks).unwrap();
        std::fs::write(
            acks.join("claude-code.json"),
            json!({"version": 1, "read_through": [{"session": self.handle.0, "at_ms": T}]})
                .to_string(),
        )
        .unwrap();
    }

    /// The session was last active at `since` and is kept `seconds` after that, as a first
    /// send asking for that retention leaves it.
    fn keep_for(&self, seconds: u64, since: u64) {
        let mut session = self.runner.session(&self.reference()).unwrap().unwrap();
        session.retention = Some(seconds);
        session.last_activity = since;
        self.runner
            .store
            .write(&self.reference(), |tx| tx.put_session(&session, since))
            .unwrap();
    }

    fn at(&self, now: u64) {
        self._f.clock.store(now, Ordering::SeqCst);
    }

    /// Which of the runner's three cleanups of the session's lifetime are still to finish:
    /// the compaction provider's state kept for it, the store's journal of the messages its
    /// host reported, and the host's own copy, here Claude Code's folder.
    fn cleanup_pending(&self) -> [bool; 3] {
        let lineage = self
            .runner
            .session(&self.reference())
            .unwrap()
            .unwrap()
            .lineage;
        self.runner
            .store
            .snapshot(&self.reference(), |tx| tx.cleanup_pending(&lineage))
            .unwrap()
    }

    /// `method`'s refusal, which it must answer.
    async fn refusal(&self, method: &str, params: Value) -> Refusal {
        self.refusal_as(&self.binding, method, params).await
    }

    async fn refusal_as(&self, binding: &Binding, method: &str, params: Value) -> Refusal {
        let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
        match self.runner.dispatch(binding, &body).await {
            Ok(reply) => panic!("{method} answered {reply}"),
            Err(refusal) => refusal,
        }
    }

    /// Every read answers `expired`, naming the time the session expired.
    async fn reads_expired(&self, expired_at_ms: u64) {
        for method in ["session.read", "session.head"] {
            let refusal = self.refusal(method, json!({})).await;
            assert_eq!(
                (refusal.code.as_str(), refusal.detail.clone()),
                ("expired", Some(json!({"expired_at_ms": expired_at_ms}))),
                "{method}: {refusal:?}"
            );
        }
    }

    /// The session's folder and its session file are there, the file as Claude Code
    /// left it.
    fn kept(&self, file: &[u8], when: &str) {
        assert!(self.session_folder().is_dir(), "{when}: the folder is gone");
        assert!(
            std::fs::read(&self.file).is_ok_and(|now| now == file),
            "{when}: the session file changed or is gone"
        );
    }
}

/// An expired session's file is kept while Astrocyte hasn't acknowledged reading it,
/// however long that takes and across a module restart, and is deleted by the module run
/// that first finds the acknowledgement, here one started after it arrived. Reads answer
/// `expired` from the expiry on, and the session is marked done in `roots.json` at the
/// sweep that expires it.
#[tokio::test]
async fn an_expired_sessions_file_waits_for_astrocyte_across_restarts() {
    let mut rig = Rig::new(SESSION).await;
    rig.catch_up().await;
    rig.declare();
    rig.at(T);
    rig.keep_for(KEEP_S, T);
    let file = std::fs::read(&rig.file).unwrap();
    let expiry = T + KEEP_S * 1000;
    // Until its retention has passed the session is served as before.
    rig.at(expiry - 1);
    rig.runner.sweep().await;
    let page = rig.call("session.read", json!({})).await;
    assert!(!mids(&page).is_empty(), "{page}");
    assert_eq!(rig.declared().unwrap()["state"], "active");
    // At expiry the runner's copy goes at once; the folder and the file stay, done.
    rig.at(expiry);
    rig.runner.sweep().await;
    rig.reads_expired(expiry).await;
    let entry = rig.declared().unwrap();
    assert_eq!(
        (entry["state"].clone(), entry["done_at_ms"].clone()),
        (json!("done"), json!(expiry)),
        "{entry}"
    );
    rig.kept(&file, "at expiry");
    assert_eq!(rig.cleanup_pending(), [false, false, true]);
    // No acknowledgement: kept a day on, whatever the hour since it became done.
    rig.at(expiry + 24 * DELETE_AFTER_MS);
    rig.runner.sweep().await;
    rig.kept(&file, "a day on");
    // A module restart keeps it, and the entry keeps the time it first became done.
    rig.restart_without_the_session().await;
    rig.runner.sweep().await;
    rig.kept(&file, "after a restart");
    assert_eq!(rig.declared().unwrap()["done_at_ms"], json!(expiry));
    assert_eq!(rig.cleanup_pending(), [false, false, true]);
    rig.reads_expired(expiry).await;
    // Astrocyte acknowledges while the module is down. The next run's first sweep deletes
    // the folder and the entry, and finishes the runner's cleanup.
    rig.host.shutdown().await;
    rig.acknowledge();
    rig.restart_without_the_session().await;
    rig.runner.sweep().await;
    assert!(!rig.session_folder().exists(), "the folder is kept");
    assert!(!rig.file.exists());
    assert_eq!(rig.declared(), None);
    assert_eq!(rig.cleanup_pending(), [false, false, false]);
    rig.reads_expired(expiry).await;
}

/// Once Astrocyte has acknowledged reading an expired session, its file still waits an
/// hour from the time the session became done, across a module restart, and is deleted
/// by the first retry of its cleanup past that hour.
#[tokio::test]
async fn an_acknowledged_sessions_file_waits_out_the_hour_across_a_restart() {
    let mut rig = Rig::new(SESSION).await;
    rig.catch_up().await;
    rig.declare();
    rig.at(T);
    rig.keep_for(KEEP_S, T);
    let file = std::fs::read(&rig.file).unwrap();
    let done = T + KEEP_S * 1000;
    rig.at(done);
    rig.runner.sweep().await;
    rig.acknowledge();
    rig.runner.sweep().await;
    rig.kept(&file, "acknowledged as it became done");
    rig.restart_without_the_session().await;
    rig.at(done + DELETE_AFTER_MS - 1);
    rig.runner.sweep().await;
    rig.kept(&file, "after a restart, within the hour");
    assert_eq!(rig.cleanup_pending(), [false, false, true]);
    // Past the hour the sweep deletes it: a cleanup waiting on its host is tried again a
    // minute after its last try (at the hour less a millisecond), not on every sweep.
    rig.at(done + DELETE_AFTER_MS - 1 + 60_000);
    rig.runner.sweep().await;
    assert!(!rig.session_folder().exists(), "the folder is kept");
    assert_eq!(rig.declared(), None);
    assert_eq!(rig.cleanup_pending(), [false, false, false]);
    rig.reads_expired(done).await;
}

#[tokio::test]
async fn tracker_retention_claude_folder_expires_and_send_stays_refused() {
    let rig = Rig::new(SESSION).await;
    rig.catch_up().await;
    let catalog = rig.runner.watch_tracker_catalog_for_test();
    catalog.send_replace((0, TrackerInstallation::Absent));
    rig.declare();
    rig.at(T);
    rig.keep_for(KEEP_S, T);
    let done = T + KEEP_S * 1000;
    rig.at(done);
    rig.runner.sweep().await;
    assert!(rig.session_folder().is_dir());
    assert_eq!(rig.declared().unwrap()["done_at_ms"], done);
    let late = || json!({"prompt":"late", "send_id":"late"});
    let pending = rig.refusal("session.send", late()).await;
    assert_eq!(pending.code, "transient", "{pending:?}");
    assert_eq!(pending.message, "session deletion is still pending");

    rig.at(done + DELETE_AFTER_MS);
    rig.runner.sweep().await;
    assert!(
        !rig.session_folder().exists(),
        "an expired folder needs no acknowledgement without a Tracker"
    );
    assert_eq!(rig.declared(), None);
    assert_eq!(rig.cleanup_pending(), [false; 3]);

    rig.reads_expired(done).await;
    // A follow-up cannot reuse the old session's admission after erasure.
    let refusal = rig.refusal("session.send", late()).await;
    assert_eq!(refusal.code, "invalid_params", "{refusal:?}");
}

/// Kit cases `retention_late_opt_in_refused`, `retention_zero_refused`,
/// `retention_lengthen_refused` and `retention_above_max_refused` on a Claude Code
/// session: a later retention on a session first sent without one, a zero retention and
/// a longer one are each refused `invalid_params` naming `retention`, and a first send
/// above the runner's maximum names the maximum too. None writes anything.
#[tokio::test]
async fn a_claude_code_sessions_retention_is_refused_as_the_contract_says() {
    let rig = Rig::new(SESSION).await;
    let send = |retention: u64, send_id: &str| json!({"prompt": "keep this", "send_id": send_id, "retention": retention});
    let state = || {
        let session = rig.runner.session(&rig.reference()).unwrap();
        let sends: Vec<SendRecord> = rig
            .runner
            .store
            .snapshot(&rig.reference(), |tx| tx.sends())
            .unwrap();
        (serde_json::to_value(session).unwrap(), sends.len())
    };
    let named_retention = |refusal: &Refusal| {
        (
            refusal.code.clone(),
            refusal
                .detail
                .as_ref()
                .map(|detail| detail["field"].clone()),
        )
    };
    let invalid = (errors::INVALID_PARAMS.to_owned(), Some(json!("retention")));
    // First sent without retention: a later one is refused.
    let before = state();
    let refusal = rig
        .refusal("session.send", send(KEEP_S, "late-opt-in"))
        .await;
    assert_eq!(named_retention(&refusal), invalid, "{refusal:?}");
    assert_eq!(state(), before);
    // First sent with a retention: zero and a longer one are refused.
    rig.keep_for(KEEP_S, 1_000_000);
    let before = state();
    for (retention, send_id) in [(0, "zero"), (KEEP_S + 1, "longer")] {
        let refusal = rig.refusal("session.send", send(retention, send_id)).await;
        assert_eq!(named_retention(&refusal), invalid, "{send_id}: {refusal:?}");
    }
    assert_eq!(state(), before);
    // A new Claude Code session asking for more than the maximum is never written.
    let mut other = rig.binding.clone();
    other.identity.session = "claude-code-retention-above-max".into();
    let refusal = rig
        .refusal_as(
            &other,
            "session.send",
            send(RETENTION_MAX_SECONDS + 1, "above-max"),
        )
        .await;
    assert_eq!(
        (refusal.code.as_str(), refusal.detail),
        (
            errors::INVALID_PARAMS,
            Some(json!({"field": "retention", "max_seconds": RETENTION_MAX_SECONDS}))
        )
    );
    assert!(rig
        .runner
        .session(&other.session_ref().unwrap())
        .unwrap()
        .is_none());
}
