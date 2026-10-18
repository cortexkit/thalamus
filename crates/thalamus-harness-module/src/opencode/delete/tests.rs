use super::*;
use std::sync::Mutex as StdMutex;

struct Fake {
    calls: StdMutex<Vec<&'static str>>,
    mc: Result<StepResult, &'static str>,
    history: Result<StepResult, &'static str>,
}
impl Default for Fake {
    fn default() -> Self {
        Self {
            calls: Default::default(),
            mc: Ok(StepResult::Deleted),
            history: Ok(StepResult::Deleted),
        }
    }
}
#[async_trait]
impl Effects for Fake {
    async fn mc(&self, _: &StoredSession) -> Result<StepResult, &'static str> {
        self.calls.lock().unwrap().push("mc");
        self.mc
    }
    async fn history(&self, _: &StoredSession) -> Result<StepResult, &'static str> {
        self.calls.lock().unwrap().push("history");
        self.history
    }
}
fn stored(mc_active: bool) -> StoredSession {
    StoredSession {
        session: SessionHandle {
            id: SessionId("s".into()),
            native_id: NativeSessionId("native".into()),
            host: HostHandle {
                id: HostId("launch-s".into()),
                harness: HarnessIdentity::Pi,
            },
        },
        project_root: "/project".into(),
        scope: None,
        lane: "pi".into(),
        mc_active,
        path: "/private/pi-sessions/launch-s".into(),
    }
}
fn setup(mc: bool) -> (tempfile::TempDir, SharedLedger) {
    let root = tempfile::tempdir().unwrap();
    let (_, ledger) = crate::tests::open(&root.path().join("ledger.db"));
    {
        let mut l = ledger.lock().unwrap();
        l.enable_session_deletion().unwrap();
        l.remember_session("owner", &SessionId("s".into()), &Some(stored(mc)))
            .unwrap();
        l.begin_session_deletion("owner", &SessionId("s".into()))
            .unwrap();
    }
    (root, ledger)
}
async fn run(ledger: &SharedLedger, fake: &Fake) -> Value {
    let row = ledger
        .lock()
        .unwrap()
        .managed_sessions("owner")
        .unwrap()
        .remove(0);
    serde_json::to_value(retire(ledger, "owner", row, fake, Ok(())).await).unwrap()
}

#[tokio::test]
async fn ordering_stops_host_history_when_mc_fails() {
    let (_root, ledger) = setup(true);
    let fake = Fake {
        mc: Err("mc_delete_failed"),
        ..Default::default()
    };
    let reply = run(&ledger, &fake).await;
    assert_eq!(reply["ok"], false);
    assert_eq!(
        reply["steps"],
        json!([
            {"step":"mc_state","result":"failed","code":"mc_delete_failed"},
            {"step":"host_history","result":"not_attempted"},
            {"step":"module_record","result":"not_attempted"}
        ])
    );
    assert_eq!(*fake.calls.lock().unwrap(), ["mc"]);
}

#[tokio::test]
async fn idempotent_repeat_survives_reopening_the_ledger() {
    let (root, ledger) = setup(true);
    let fake = Fake::default();
    assert_eq!(run(&ledger, &fake).await["ok"], true);
    assert_eq!(*fake.calls.lock().unwrap(), ["mc", "history"]);
    drop(ledger);
    let (_, reopened) = crate::tests::open(&root.path().join("ledger.db"));
    let repeated = run(&reopened, &fake).await;
    assert_eq!(repeated["ok"], true);
    assert!(repeated["steps"]
        .as_array()
        .unwrap()
        .iter()
        .all(|s| s["result"] == "already_gone"));
    assert_eq!(*fake.calls.lock().unwrap(), ["mc", "history"]);
}

#[tokio::test]
async fn resume_from_first_incomplete_after_history_failure() {
    let (root, ledger) = setup(true);
    let broken = Fake {
        history: Err("host_history_failed"),
        ..Default::default()
    };
    let failed = run(&ledger, &broken).await;
    assert_eq!(failed["steps"][0]["result"], "deleted");
    assert_eq!(failed["steps"][1]["result"], "failed");
    assert_eq!(failed["steps"][2]["result"], "not_attempted");
    drop(ledger);
    let (_, ledger) = crate::tests::open(&root.path().join("ledger.db"));
    let retry = Fake::default();
    let reply = run(&ledger, &retry).await;
    assert_eq!(reply["ok"], true);
    assert_eq!(reply["steps"][0]["result"], "already_gone");
    assert_eq!(*retry.calls.lock().unwrap(), ["history"]);
}

#[tokio::test]
async fn inactive_mc_is_not_applicable_and_missing_history_is_already_gone() {
    let (_root, ledger) = setup(false);
    let fake = Fake {
        history: Ok(StepResult::AlreadyGone),
        ..Default::default()
    };
    let reply = run(&ledger, &fake).await;
    assert_eq!(reply["ok"], true);
    assert_eq!(reply["steps"][0]["result"], "not_applicable");
    assert_eq!(reply["steps"][1]["result"], "already_gone");
    assert_eq!(*fake.calls.lock().unwrap(), ["history"]);
}

#[tokio::test]
async fn module_record_failure_retries_only_module_record() {
    let (_root, ledger) = setup(true);
    {
        let mut l = ledger.lock().unwrap();
        l.finish_deletion_step("owner", &SessionId("s".into()), 1)
            .unwrap();
        l.finish_deletion_step("owner", &SessionId("s".into()), 2)
            .unwrap();
    }
    let row = ledger
        .lock()
        .unwrap()
        .managed_sessions("owner")
        .unwrap()
        .remove(0);
    let reply = retire(&ledger, "wrong-owner", row, &Fake::default(), Ok(())).await;
    assert!(!reply.ok);
    assert_eq!(reply.steps[2].code, Some("module_record_failed"));
    assert_eq!(reply.steps[2].retryable, Some(true));
    let fake = Fake::default();
    assert_eq!(run(&ledger, &fake).await["ok"], true);
    assert!(fake.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn close_failure_prevents_every_external_delete() {
    let (_root, ledger) = setup(true);
    let row = ledger
        .lock()
        .unwrap()
        .managed_sessions("owner")
        .unwrap()
        .remove(0);
    let fake = Fake::default();
    let reply = retire(&ledger, "owner", row, &fake, Err("close_failed")).await;
    assert_eq!(reply.steps[0].code, Some("close_failed"));
    assert_eq!(reply.steps[1].result, StepResult::NotAttempted);
    assert!(fake.calls.lock().unwrap().is_empty());
}

#[test]
fn private_state_removal_is_scoped_repeatable_and_includes_database_sidecars() {
    let root = tempfile::tempdir().unwrap();
    let mut record = stored(false);
    record.session.host.harness = HarnessIdentity::Opencode;
    record.session.host.id = HostId("launch-owned".into());
    record.lane = "v1".into();
    record.path = root.path().join("launch-owned");
    std::fs::create_dir_all(record.path.join("data/opencode/storage")).unwrap();
    for name in ["opencode.db", "opencode.db-wal", "opencode.db-shm"] {
        std::fs::write(
            record.path.join("data/opencode").join(name),
            b"private history",
        )
        .unwrap();
    }
    let other = root.path().join("launch-other");
    std::fs::create_dir(&other).unwrap();
    assert_eq!(
        remove_private_host_state(root.path(), &record),
        Ok(StepResult::Deleted)
    );
    assert!(!record.path.exists());
    assert!(other.exists());
    assert_eq!(
        remove_private_host_state(root.path(), &record),
        Ok(StepResult::AlreadyGone)
    );
    record.path = other.clone();
    assert_eq!(
        remove_private_host_state(root.path(), &record),
        Err("host_history_failed")
    );
    assert!(other.exists());
    record.session.host.id = HostId("..".into());
    record.path = root.path().join("..");
    assert_eq!(
        remove_private_host_state(root.path(), &record),
        Err("host_history_failed")
    );
}

#[cfg(unix)]
#[test]
fn private_state_removal_refuses_a_symlink_instead_of_deleting_its_target() {
    let root = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let mut record = stored(false);
    record.session.host.id = HostId("launch-link".into());
    record.path = root.path().join("launch-link");
    std::os::unix::fs::symlink(outside.path(), &record.path).unwrap();
    assert_eq!(
        remove_private_host_state(root.path(), &record),
        Err("host_history_failed")
    );
    assert!(outside.path().exists());
    assert!(std::fs::symlink_metadata(&record.path)
        .unwrap()
        .file_type()
        .is_symlink());
}
