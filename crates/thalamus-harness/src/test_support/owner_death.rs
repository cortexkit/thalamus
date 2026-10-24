//! A re-executed test is the module stand-in, so SIGKILL never targets the test runner.

use crate::process_identity::OwnedChild;
use crate::process_identity::{read_identity, ProcessIdentity};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};
use thalamus_host_supervisor::test_support::{owner_event, owner_event_at, OWNER_TRACE};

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
    let trace = scratch.join("owner-timeline.log");
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", test, "--nocapture"])
        .env(READY, &ready)
        .env(OWNER_TRACE, &trace)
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
    let mut monitor = GroupMonitor::new(&trace);
    monitor.alive(&identities);
    monitor.event(&format!("SIGKILL owner={}", owner.id()));
    if kill_group {
        owner.group().signal(libc::SIGKILL).unwrap();
    } else {
        owner.kill().unwrap();
    }
    owner.wait().unwrap();
    monitor.event("owner reaped");
    let deadline = Instant::now() + Duration::from_secs(2);
    while monitor.alive(&identities) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    let survived = monitor.alive(&identities);
    monitor.event(&format!("owner-death check survived={survived}"));
    if survived {
        monitor.socket_holders();
    }
    // Fakes have their own eight-second lifetime. Even a broken watch must leave
    // no processes behind, without the test signalling a previous owner's hosts.
    let cleanup = Instant::now() + Duration::from_secs(10);
    while monitor.alive(&identities) && Instant::now() < cleanup {
        std::thread::sleep(Duration::from_millis(20));
    }
    if survived || std::env::var_os("THALAMUS_TEST_OWNER_TRACE_ALL").is_some() {
        eprintln!(
            "owner-death timeline for {test}:\n{}",
            std::fs::read_to_string(&trace).unwrap_or_default()
        );
    }
    assert!(!monitor.alive(&identities), "bounded fake failed to exit");
    assert!(!survived, "host group outlived its SIGKILLed module owner");
    None
}

struct GroupMonitor {
    trace: PathBuf,
    states: std::collections::BTreeMap<u32, String>,
}

impl GroupMonitor {
    fn new(trace: &Path) -> Self {
        Self {
            trace: trace.into(),
            states: Default::default(),
        }
    }

    fn event(&self, event: &str) {
        // The outer runner may have concurrent tests; do not change its environment.
        owner_event_at(&self.trace, event);
    }

    fn socket_holders(&self) {
        let trace = std::fs::read_to_string(&self.trace).unwrap_or_default();
        let sockets: Vec<_> = trace
            .split_whitespace()
            .filter_map(|word| {
                word.strip_prefix("endpoint=")
                    .or_else(|| word.strip_prefix("watcher="))
            })
            .collect();
        for entry in std::fs::read_dir("/proc").unwrap().flatten() {
            let Ok(fds) = std::fs::read_dir(entry.path().join("fd")) else {
                continue;
            };
            for fd in fds.flatten() {
                if let Ok(link) = std::fs::read_link(fd.path()) {
                    if sockets.iter().any(|socket| link == Path::new(socket)) {
                        let stat =
                            std::fs::read_to_string(entry.path().join("stat")).unwrap_or_default();
                        self.event(&format!(
                            "holder={} socket={} stat={stat}",
                            fd.path().display(),
                            link.display()
                        ));
                    }
                }
            }
        }
    }

    fn alive(&mut self, groups: &[ProcessIdentity]) -> bool {
        use std::os::unix::fs::MetadataExt;
        let mut states = std::collections::BTreeMap::new();
        let mut alive = false;
        for entry in std::fs::read_dir("/proc").unwrap().flatten() {
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|name| name.parse().ok())
            else {
                continue;
            };
            alive |= read_identity(pid)
                .ok()
                .flatten()
                .is_some_and(|p| groups.iter().any(|g| p.group == g.group && p.uid == g.uid));
            let path = entry.path();
            let Ok(stat) = std::fs::read_to_string(path.join("stat")) else {
                continue;
            };
            let Some((_, tail)) = stat.rsplit_once(") ") else {
                continue;
            };
            let fields: Vec<_> = tail.split_whitespace().collect();
            let Some(group) = fields.get(2).and_then(|s| s.parse::<u32>().ok()) else {
                continue;
            };
            let Ok(metadata) = std::fs::metadata(&path) else {
                continue;
            };
            if groups
                .iter()
                .any(|g| group == g.group && metadata.uid() == g.uid)
            {
                states.insert(pid, fields[0].to_string());
            }
        }
        for (pid, state) in &states {
            if self.states.get(pid) != Some(state) {
                self.event(&format!("member={pid} state={state}"));
            }
        }
        for pid in self.states.keys() {
            if !states.contains_key(pid) {
                self.event(&format!("member={pid} disappeared"));
            }
        }
        self.states = states;
        alive
    }
}

pub fn publish_and_park(path: &Path, groups: &[ProcessIdentity]) -> ! {
    owner_event("owner publishing groups");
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
