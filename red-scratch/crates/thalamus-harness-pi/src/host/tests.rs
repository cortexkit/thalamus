#![cfg(target_os = "linux")]
use super::*;
use std::os::unix::fs::PermissionsExt;
use std::process::{Child, Command};

struct Fixture {
    _scratch: tempfile::TempDir,
    root: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let scratch = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(scratch.path()).unwrap();
        for dir in [
            "node",
            "project",
            "sessions",
            "heads/demo/agent",
            "auth-package",
        ] {
            fs::create_dir_all(root.join(dir)).unwrap();
        }
        let pi = root.join("pi");
        fs::write(&pi, "#!/bin/sh\n: > \"$0.ran\"\n").unwrap();
        fs::set_permissions(pi, fs::Permissions::from_mode(0o700)).unwrap();
        fs::write(
            root.join("extension.mjs"),
            "export default function () {}\n",
        )
        .unwrap();
        Self {
            _scratch: scratch,
            root,
        }
    }

    fn project(&self) -> PathBuf {
        self.root.join("project")
    }

    fn inventory(&self) -> PathBuf {
        self.root.join("inventory")
    }

    fn head(&self) -> HeadLaunch {
        let session_file = self.root.join("sessions/session.jsonl");
        let header = serde_json::json!({
            "type": "session", "version": 3, "id": "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b",
            "timestamp": "2026-10-12T14:31:41.467Z", "cwd": self.project()
        });
        fs::write(&session_file, format!("{header}\n")).unwrap();
        HeadLaunch {
            executable: self.root.join("pi"),
            node_dir: self.root.join("node"),
            home: self.root.join("person"),
            head_dir: self.root.join("heads/demo"),
            session_file,
            extensions: vec![
                self.root.join("extension.mjs"),
                self.root.join("auth-package"),
            ],
            env: vec![
                (
                    "THALAMUS_HEAD_DISCOVERY_FILE".into(),
                    self.root.join("run/heads.json").into(),
                ),
                (
                    "CLAUSTRUM_SUBC_CONNECTION".into(),
                    "/vault/connection".into(),
                ),
            ],
            inventory_dir: self.inventory(),
        }
    }
}

struct ChildGuard(Child);

impl ChildGuard {
    fn new() -> Self {
        Self(Command::new("/bin/sleep").arg("30").spawn().unwrap())
    }

    fn identity(&self) -> ProcessIdentity {
        read_identity(self.0.id()).unwrap().unwrap()
    }

    fn stop(&mut self) {
        if matches!(self.0.try_wait(), Ok(None)) {
            let _ = self.0.kill();
            self.0.wait().unwrap();
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.stop();
    }
}

// The holder adds its own and the child's identities before persisting the launch record.
fn held_record(held: &HeldHeadLaunch, child: &ChildGuard) -> HostRecord {
    let mut record = held.inventory_record.clone();
    record["process"] = serde_json::to_value(child.identity()).unwrap();
    record["owner"] =
        serde_json::to_value(read_identity(std::process::id()).unwrap().unwrap()).unwrap();
    serde_json::from_value(record).unwrap()
}

fn write_record(held: &HeldHeadLaunch, record: &HostRecord) {
    fs::write(&held.inventory_path, serde_json::to_vec(record).unwrap()).unwrap();
}
#[tokio::test]
async fn sweep_reports_orphans_removes_gone_and_keeps_live_owner() {
    let fixture = Fixture::new();
    let held = prepare_held_head(fixture.head()).await.unwrap();
    let mut child = ChildGuard::new();
    let mut record = held_record(&held, &child);
    write_record(&held, &record);
    let first = sweep_sync(&fixture.inventory()).unwrap();
    assert_eq!(
        (first.orphans.len(), first.removed, first.refused.len()),
        (0, 0, 0)
    );
    assert!(child.0.try_wait().unwrap().is_none());

    record.owner.start += "-dead-owner";
    write_record(&held, &record);
    let report = sweep_sync(&fixture.inventory()).unwrap();
    assert_eq!(
        (report.orphans.len(), report.removed, report.refused.len()),
        (1, 0, 0)
    );
    assert!(report.orphans[0].alive, "{:?}", report.orphans);
    assert!(
        child.0.try_wait().unwrap().is_none(),
        "recovery signalled the orphan"
    );
    assert!(
        held.inventory_path.exists(),
        "the record is the evidence and must stay"
    );

    child.stop();
    let report = sweep_sync(&fixture.inventory()).unwrap();
    assert_eq!(
        (report.orphans.len(), report.removed, report.refused.len()),
        (0, 1, 0)
    );
    assert!(!held.inventory_path.exists());
}

#[tokio::test]
async fn sweep_never_reaps_foreign_record() {
    let fixture = Fixture::new();
    let held = prepare_held_head(fixture.head()).await.unwrap();
    let mut unrelated = ChildGuard::new();
    let mut record = held_record(&held, &unrelated);
    record.module = "another-module".into();
    record.owner.start += "-dead-owner";
    write_record(&held, &record);
    let report = sweep_sync(&fixture.inventory()).unwrap();
    assert!(
        report.orphans.is_empty(),
        "foreign record must not be treated as ours"
    );
    assert_eq!(report.refused, std::slice::from_ref(&held.inventory_path));
    assert!(
        unrelated.0.try_wait().unwrap().is_none(),
        "foreign process was reaped"
    );
    assert!(held.inventory_path.exists());
}

#[tokio::test]
async fn sweep_still_recognises_records_from_direct_launches() {
    let fixture = Fixture::new();
    let held = prepare_held_head(fixture.head()).await.unwrap();
    let child = ChildGuard::new();
    let mut record = held_record(&held, &child);
    for (flag, value) in [
        ("--session-id", record.session_id.clone()),
        ("--session", held.session_file.display().to_string()),
    ] {
        record.arguments = vec![
            "--mode".into(),
            "rpc".into(),
            "--session-dir".into(),
            record.session_dir.display().to_string(),
            flag.into(),
            value,
        ];
        write_record(&held, &record);
        let report = sweep_sync(&fixture.inventory()).unwrap();
        assert!(report.refused.is_empty(), "{flag}: {report:?}");
        assert!(held.inventory_path.exists());
    }
}

#[tokio::test]
async fn startup_sweep_reports_previous_dead_owner_without_signalling() {
    let fixture = Fixture::new();
    let previous = prepare_held_head(fixture.head()).await.unwrap();
    let mut child = ChildGuard::new();
    let mut record = held_record(&previous, &child);
    record.owner.start += "-previous-owner";
    write_record(&previous, &record);
    let next = prepare_held_head(fixture.head()).await.unwrap();
    assert!(
        child.0.try_wait().unwrap().is_none(),
        "startup recovery signalled a child it did not launch"
    );
    assert!(previous.inventory_path.exists());
    assert!(
        !next.inventory_path.exists(),
        "only the holder writes the new record"
    );
    assert!(identity::recovery_snapshot()
        .iter()
        .any(|orphan| orphan.recorded == record.process && orphan.alive));
}

/// The stderr of the run that just ended is kept, once, when the head starts again.
#[tokio::test]
async fn a_hosted_head_keeps_the_previous_runs_stderr() {
    let fixture = Fixture::new();
    let launch = fixture.head();
    let first = prepare_held_head(launch.clone()).await.unwrap();
    fs::write(&first.stderr_log, "first run\n").unwrap();
    let second = prepare_held_head(launch.clone()).await.unwrap();
    assert_eq!(second.stderr_log, first.stderr_log);
    assert_eq!(
        fs::read_to_string(launch.head_dir.join(PREVIOUS_STDERR_LOG_FILE)).unwrap(),
        "first run\n"
    );
    assert!(!second.stderr_log.exists(), "the holder opens the next log");
}
/// A held head's launch is the hosted head's launch, resolved without starting anything:
/// the same arguments, working folder and environment built from nothing, and an inventory
/// record that, once a holder names Pi and itself in it, every sweep recognises and leaves
/// to its live owner.
#[tokio::test]
async fn a_hosted_head_resumes_its_session_file_with_a_private_environment() {
    let fixture = Fixture::new();
    let launch = fixture.head();
    let session_bytes = fs::read(&launch.session_file).unwrap();
    let held = prepare_held_head(launch.clone()).await.unwrap();
    let file = fs::canonicalize(&launch.session_file).unwrap();
    assert_eq!(held.session_file, file);
    assert_eq!(
        held.arguments,
        [
            "--mode".to_owned(),
            "rpc".into(),
            "--session".into(),
            file.display().to_string(),
            "--no-extensions".into(),
            "--no-context-files".into(),
            "--no-skills".into(),
            "--no-prompt-templates".into(),
            "--no-approve".into(),
            "--offline".into(),
            "-e".into(),
            fixture.root.join("extension.mjs").display().to_string(),
            "-e".into(),
            fixture.root.join("auth-package").display().to_string(),
        ]
    );
    assert_eq!(held.working_dir, fixture.project());
    assert_eq!(
        held.env,
        [
            (
                "PATH".into(),
                format!("{}:/usr/bin:/bin", launch.node_dir.display())
            ),
            ("HOME".into(), launch.home.display().to_string()),
            (
                "PI_CODING_AGENT_DIR".into(),
                launch.head_dir.join("agent").display().to_string()
            ),
            ("NODE_USE_SYSTEM_CA".into(), "1".into()),
            (
                "THALAMUS_HEAD_DISCOVERY_FILE".into(),
                fixture.root.join("run/heads.json").display().to_string()
            ),
            (
                "CLAUSTRUM_SUBC_CONNECTION".into(),
                "/vault/connection".into()
            ),
        ]
    );
    assert_eq!(held.stderr_log, launch.head_dir.join(STDERR_LOG_FILE));
    assert_eq!(
        fs::read_dir(fixture.inventory()).unwrap().count(),
        0,
        "preparing a held head started or recorded something"
    );
    assert!(!fixture.root.join("pi.ran").exists(), "preparation ran Pi");

    let child = ChildGuard::new();
    let parsed = held_record(&held, &child);
    write_record(&held, &parsed);
    assert!(is_our_record(&held.inventory_path, &parsed), "{parsed:?}");
    assert_eq!(parsed.launch_dir, launch.head_dir);
    assert_eq!(parsed.agent_dir, launch.head_dir.join("agent"));
    assert_eq!(parsed.working_dir, fixture.project());
    assert_eq!(parsed.session_id, "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b");
    let report = sweep_sync(&fixture.inventory()).unwrap();
    assert!(
        report.refused.is_empty() && report.orphans.is_empty() && report.removed == 0,
        "{report:?}"
    );
    assert_eq!(fs::read(&launch.session_file).unwrap(), session_bytes);
    assert_eq!(
        fs::read_dir(launch.head_dir.join("agent")).unwrap().count(),
        0
    );
}

/// A missing session file is refused rather than letting Pi create one, a file that isn't
/// a Pi session is refused, and a variable the launch sets itself or one that would turn
/// the extension's launch path on is refused before anything is created.
#[tokio::test]
async fn a_hosted_head_refuses_what_it_must_not_start() {
    let fixture = Fixture::new();
    let mut missing = fixture.head();
    missing.session_file = fixture.root.join("sessions/missing.jsonl");
    assert!(matches!(
        prepare_held_head(missing.clone()).await,
        Err(HostError::SessionGone(_))
    ));
    assert!(
        !missing.session_file.exists(),
        "the session file was created"
    );

    let mut foreign = fixture.head();
    foreign.session_file = fixture.root.join("sessions/notes.jsonl");
    fs::write(&foreign.session_file, "{\"type\":\"message\"}\n").unwrap();
    assert!(matches!(
        prepare_held_head(foreign).await,
        Err(HostError::InvalidLaunch(_))
    ));

    let mut no_agent = fixture.head();
    no_agent.head_dir = fixture.root.join("heads/other");
    fs::create_dir_all(&no_agent.head_dir).unwrap();
    assert!(matches!(
        prepare_held_head(no_agent).await,
        Err(HostError::InvalidLaunch(_))
    ));

    let fresh = Fixture::new();
    for name in ["PATH", "THALAMUS_BRIDGE_URL", "THALAMUS_PI_VERSION", "A=B"] {
        let mut launch = fresh.head();
        launch.env.push((name.into(), "x".into()));
        assert!(
            matches!(
                prepare_held_head(launch).await,
                Err(HostError::InvalidLaunch(_))
            ),
            "{name} was accepted"
        );
    }
    assert!(
        !fresh.inventory().exists(),
        "a refused launch created its inventory"
    );
    assert!(
        !fresh.root.join("pi.ran").exists(),
        "a refused launch ran Pi"
    );
}
