//! A re-executed test is the module stand-in, so SIGKILL never targets the test runner.

use crate::process_identity::OwnedChild;
use crate::process_identity::{read_identity, ProcessIdentity};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

const READY: &str = "THALAMUS_TEST_OWNER_READY";

/// Returns the publication path in the stand-in; the parent kills its own child
/// and proves every member of the launched groups exits, not just each leader.
pub fn run(test: &str, scratch: &Path) -> Option<PathBuf> {
    run_mode(test, scratch, false)
}

pub fn run_group_death(test: &str, scratch: &Path) -> Option<PathBuf> {
    run_mode(test, scratch, true)
}

fn run_mode(test: &str, scratch: &Path, kill_group: bool) -> Option<PathBuf> {
    if let Some(path) = std::env::var_os(READY) {
        return Some(path.into());
    }
    let ready = scratch.join("owner-ready.json");
    let output_path = scratch.join("owner-standin.log");
    let output = std::fs::File::create(&output_path).unwrap();
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", test, "--nocapture"])
        .env(READY, &ready)
        // Nested libtest progress is not this runner's test inventory. Keep its
        // diagnostics without letting count-based test tools parse a second run.
        .stdout(output.try_clone().unwrap())
        .stderr(output);
    let mut owner = OwnedChild::spawn(&mut command).unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while !ready.exists() {
        assert!(
            owner.try_wait().unwrap().is_none(),
            "module stand-in exited before launch: {}",
            std::fs::read_to_string(&output_path).unwrap_or_default()
        );
        if Instant::now() >= deadline {
            owner.kill().unwrap();
            owner.wait().unwrap();
            panic!("module stand-in never published its hosts");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let identities: Vec<ProcessIdentity> =
        serde_json::from_slice(&std::fs::read(&ready).unwrap()).unwrap();
    // A live owner must not trigger the watch, even for a TERM-resistant fake.
    std::thread::sleep(Duration::from_millis(100));
    for identity in &identities {
        assert_eq!(
            read_identity(identity.pid).unwrap().as_ref(),
            Some(identity)
        );
    }
    if kill_group {
        owner.group().signal(libc::SIGKILL).unwrap();
    } else {
        owner.kill().unwrap();
    }
    owner.wait().unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while groups_alive(&identities) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    let survived = groups_alive(&identities);
    // Fakes have their own eight-second lifetime. Even a broken watch must leave
    // no processes behind, without the test signalling a previous owner's hosts.
    let cleanup = Instant::now() + Duration::from_secs(10);
    while groups_alive(&identities) && Instant::now() < cleanup {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(!groups_alive(&identities), "bounded fake failed to exit");
    assert!(!survived, "host group outlived its SIGKILLed module owner");
    None
}

fn groups_alive(groups: &[ProcessIdentity]) -> bool {
    std::fs::read_dir("/proc").unwrap().flatten().any(|entry| {
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse().ok())
        else {
            return false;
        };
        read_identity(pid)
            .ok()
            .flatten()
            .is_some_and(|p| groups.iter().any(|g| p.group == g.group && p.uid == g.uid))
    })
}

pub fn publish_and_park(path: &Path, groups: &[ProcessIdentity]) -> ! {
    let temporary = path.with_extension("pending");
    std::fs::write(&temporary, serde_json::to_vec(groups).unwrap()).unwrap();
    std::fs::rename(temporary, path).unwrap();
    loop {
        std::thread::park();
    }
}

/// Give mutation runs a natural cleanup deadline and ignore TERM across exec.
/// The caller separately configures the fake to stay busy after stdin EOF.
pub fn bound_fake(path: &Path) {
    let inner = path.with_extension("inner");
    std::fs::rename(path, &inner).unwrap();
    let script = format!("#!/usr/bin/python3\nimport os, signal, sys\nsignal.signal(signal.SIGTERM, signal.SIG_IGN)\nsignal.alarm(8)\nos.execv({inner:?}, [{inner:?}] + sys.argv[1:])\n", inner = inner.to_string_lossy());
    super::write_fixture_executable(path, &script, || {});
}
