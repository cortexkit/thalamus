#![cfg(target_os = "linux")]
use std::fs;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};
use thalamus_host_supervisor::{Environment, OwnerWatch, PreparedWatch};

const BINARY: &str = env!("CARGO_BIN_EXE_ckdev-host-supervisor");
const ROLE: &str = "THALAMUS_TEST_SUPERVISOR_ROLE";
const READY: &str = "THALAMUS_TEST_SUPERVISOR_READY";

struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "host-supervisor-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Module(Child);
impl Drop for Module {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

fn host_command() -> Command {
    let mut command = Command::new("/bin/sh");
    command
        .args(["-c", "trap '' TERM; exec sleep 8"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    command
}
fn launch(command: &mut Command) -> (OwnerWatch, u32) {
    let prepared = PreparedWatch::install(
        command,
        Path::new(BINARY),
        &thalamus_host_supervisor::fixture_build_identity(),
        &[],
        Environment::Inherit,
    )
    .unwrap();
    let child = command.spawn().unwrap();
    let (mut watch, pid) = prepared.finish(child).unwrap();
    watch.start().unwrap();
    (watch, pid)
}
fn role(name: &str) -> bool {
    std::env::var(ROLE).ok().as_deref() == Some(name)
}
fn publish(supervisor: u32, host: u32, extra: u32) {
    fs::write(
        std::env::var_os(READY).unwrap(),
        format!("{supervisor} {host} {extra}\n"),
    )
    .unwrap();
    loop {
        std::thread::park();
    }
}
fn module(name: &str, ready: &Path, startup: bool) -> Module {
    let log = fs::File::create(ready.with_extension("log")).unwrap();
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", name, "--nocapture"])
        .env(ROLE, name)
        .env(READY, ready)
        .stdout(log.try_clone().unwrap())
        .stderr(log);
    if startup {
        command
            .env("THALAMUS_TEST_STOP_BEFORE_SESSION", "1")
            .env("THALAMUS_TEST_STARTUP_RECORD", ready);
    }
    Module(command.spawn().unwrap())
}
fn read_ready(module: &mut Module, path: &Path) -> Vec<u32> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(text) = fs::read_to_string(path) {
            let numbers = text
                .split_whitespace()
                .map(|value| value.parse().unwrap())
                .collect::<Vec<u32>>();
            if numbers.len() >= 2 {
                return numbers;
            }
        }
        assert!(
            module.0.try_wait().unwrap().is_none(),
            "module fixture exited: {}",
            fs::read_to_string(path.with_extension("log")).unwrap_or_default()
        );
        assert!(
            Instant::now() < deadline,
            "module fixture never became ready"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}
fn alive(pid: u32) -> bool {
    fs::read_to_string(format!("/proc/{pid}/stat"))
        .ok()
        .and_then(|line| {
            line.rsplit_once(") ")
                .map(|(_, tail)| !tail.starts_with('Z'))
        })
        .unwrap_or(false)
}
fn stop_module(module: &mut Module, processes: &[u32]) -> bool {
    module.0.kill().unwrap();
    module.0.wait().unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while processes.iter().any(|pid| alive(*pid)) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    let survived = processes.iter().any(|pid| alive(*pid));
    // The stopped-startup fixture has a test-only cleanup alarm, so a deliberately
    // removed owner watch still exits without signalling someone else's child.
    let cleanup = Instant::now() + Duration::from_secs(10);
    while processes.iter().any(|pid| alive(*pid)) && Instant::now() < cleanup {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        processes.iter().all(|pid| !alive(*pid)),
        "bounded fixture did not clean up"
    );
    survived
}

#[test]
fn high_numbered_cloexec_descriptor_does_not_reach_supervisor_or_host() {
    let name = "high_numbered_cloexec_descriptor_does_not_reach_supervisor_or_host";
    if role(name) {
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let high = unsafe { libc::fcntl(listener.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 512) };
        assert_eq!(high, 512);
        let _high = unsafe { OwnedFd::from_raw_fd(high) };
        let mut limit: libc::rlimit = unsafe { std::mem::zeroed() };
        assert_eq!(
            unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) },
            0
        );
        limit.rlim_cur = 256;
        assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) }, 0);
        let (watch, pid) = launch(&mut host_command());
        publish(watch.supervisor_id(), pid, high as u32);
    }
    let scratch = Scratch::new();
    let ready = scratch.0.join("ready");
    let mut module = module(name, &ready, false);
    let ids = read_ready(&mut module, &ready);
    let leaked = ids[..2]
        .iter()
        .any(|pid| fs::read_link(format!("/proc/{pid}/fd/{}", ids[2])).is_ok());
    let image = fs::read_link(format!("/proc/{}/exe", ids[0])).unwrap();
    let survived = stop_module(&mut module, &ids[..2]);
    assert_eq!(
        image,
        fs::canonicalize(BINARY).unwrap(),
        "supervisor never exec'd its fresh image"
    );
    assert!(
        !leaked,
        "high-numbered CLOEXEC descriptor reached supervisor or host"
    );
    assert!(!survived, "owner death left a host alive");
}

#[test]
fn owner_death_during_pre_session_startup_stops_everything() {
    let name = "owner_death_during_pre_session_startup_stops_everything";
    if role(name) {
        let _ = launch(&mut host_command());
        panic!("stopped child unexpectedly completed startup");
    }
    let scratch = Scratch::new();
    let ready = scratch.0.join("ready");
    let mut module = module(name, &ready, true);
    let ids = read_ready(&mut module, &ready);
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let stat = fs::read_to_string(format!("/proc/{}/stat", ids[1])).unwrap();
        if stat.rsplit_once(") ").unwrap().1.starts_with('T') {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "child never stopped before setsid"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_ne!(unsafe { libc::getpgid(ids[1] as i32) }, ids[1] as i32);
    let survived = stop_module(&mut module, &ids[..2]);
    assert!(
        !survived,
        "owner death during startup was not observed before setsid"
    );
}

fn idle_counters(pid: u32) -> (u64, u64) {
    let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
    let switches = status
        .lines()
        .find_map(|line| line.strip_prefix("voluntary_ctxt_switches:"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let values = stat
        .rsplit_once(") ")
        .unwrap()
        .1
        .split_whitespace()
        .collect::<Vec<_>>();
    let ticks = values[11].parse::<u64>().unwrap() + values[12].parse::<u64>().unwrap();
    (switches, ticks)
}

#[test]
fn supervisor_has_no_idle_wakeups() {
    let (mut watch, pid) = launch(&mut host_command());
    let supervisor = watch.supervisor_id();
    let notice = watch.exit_notice();
    let waiter = std::thread::spawn(move || notice.wait().unwrap());
    std::thread::sleep(Duration::from_millis(100));
    let before = idle_counters(supervisor);
    std::thread::sleep(Duration::from_millis(550));
    let after = idle_counters(supervisor);
    watch.close_owner();
    watch.wait_supervisor().unwrap();
    waiter.join().unwrap();
    assert!(!alive(pid));
    assert_eq!(
        before, after,
        "idle supervisor woke without an owner request or child event"
    );
}

#[test]
fn spontaneous_exit_wakes_a_blocked_waiter_and_preserves_status() -> io::Result<()> {
    let mut command = Command::new("/bin/sh");
    command
        .args(["-c", "sleep 0.05; exit 23"])
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let (mut watch, _) = launch(&mut command);
    assert_eq!(watch.exit_notice().wait()?.code(), Some(23));
    assert_eq!(watch.try_reap()?.unwrap().code(), Some(23));
    Ok(())
}

#[test]
fn supervisor_early_exit_is_startup_failure_with_status() {
    use std::os::unix::process::ExitStatusExt;
    for (body, code, signal, diagnostic) in [
        ("exit 23", Some(23), None, "exit status: 23"),
        ("exit 2", Some(2), None, "exit status: 2"),
        ("exit 0", Some(0), None, "exit status: 0"),
        ("kill -KILL $$", None, Some(libc::SIGKILL), "signal: 9"),
    ] {
        let scratch = Scratch::new();
        let executable = scratch.0.join("ckdev-early-supervisor");
        let script = format!("#!/bin/sh\n{body}\n");
        // A separate writer avoids inheriting a writable script descriptor in
        // one of the other lifecycle tests' concurrently forked children.
        assert!(Command::new("/bin/sh")
            .args([
                "-c",
                "umask 077; printf '%s' \"$2\" > \"$1\"; chmod 700 \"$1\"",
                "fixture"
            ])
            .arg(&executable)
            .arg(script)
            .status()
            .unwrap()
            .success());
        let marker = scratch.0.join("host-started");
        let mut command = Command::new("/bin/sh");
        command
            .args(["-c", "printf started > \"$1\"", "host"])
            .arg(&marker)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let prepared = PreparedWatch::install(
            &mut command,
            &executable,
            &thalamus_host_supervisor::fixture_build_identity(),
            &[],
            Environment::Inherit,
        )
        .unwrap();
        let supervisor = command.spawn().unwrap();
        let error = prepared.finish(supervisor).unwrap_err();
        assert!(
            !thalamus_host_supervisor::is_version_skew(&error),
            "early supervisor exit was mislabeled as deploy skew: {error}"
        );
        let failure = thalamus_host_supervisor::startup_failure(&error)
            .expect("early exit lost its startup-failure type");
        let status = failure.status.expect("early exit lost its exit status");
        assert_eq!(status.code(), code);
        assert_eq!(status.signal(), signal);
        assert!(
            error.to_string().contains("host_supervisor_startup_failed")
                && error.to_string().contains(diagnostic),
            "{error}"
        );
        assert!(
            !marker.exists(),
            "early supervisor unexpectedly started a host"
        );
    }
}

#[test]
fn linux_reexec_uses_the_running_image_after_atomic_replacement() {
    let scratch = Scratch::new();
    let installed = scratch.0.join("owner");
    // A separate writer cannot leave its writable executable fd in another
    // concurrently forked test child, which would make Linux reject exec as busy.
    assert!(Command::new("/bin/cp")
        .arg(BINARY)
        .arg(&installed)
        .status()
        .unwrap()
        .success());
    let ready = scratch.0.join("ready");
    let trigger = scratch.0.join("go");
    let marker = scratch.0.join("host-started");
    let mut owner = Module(
        Command::new(&installed)
            .arg("--test-reexec-after-deploy")
            .args([&ready, &trigger, &marker])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while !ready.exists() {
        assert!(
            owner.0.try_wait().unwrap().is_none(),
            "owner exited before deploy"
        );
        assert!(Instant::now() < deadline, "owner did not become ready");
        std::thread::sleep(Duration::from_millis(5));
    }
    let replacement = scratch.0.join("replacement");
    assert!(Command::new("/bin/cp")
        .arg("/bin/false")
        .arg(&replacement)
        .status()
        .unwrap()
        .success());
    fs::rename(replacement, installed).unwrap();
    let running_image = fs::read_link(format!("/proc/{}/exe", owner.0.id())).unwrap();
    assert!(running_image
        .as_os_str()
        .as_encoded_bytes()
        .ends_with(b" (deleted)"));
    fs::write(trigger, "go").unwrap();
    let status = owner.0.wait().unwrap();
    let mut stderr = String::new();
    use std::io::Read;
    owner
        .0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(
        status.success(),
        "re-exec after replacement failed: {stderr}"
    );
    assert_eq!(fs::read_to_string(marker).unwrap(), "started");
}
