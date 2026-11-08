use crate::process_identity::{OwnedChild, ProcessEvent};
use crate::test_support::owner_death;
use std::io::{BufRead, BufReader};
use std::os::unix::process::ExitStatusExt;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

#[test]
fn owner_eof_stops_a_term_resistant_host() {
    let scratch = tempfile::tempdir().unwrap();
    let Some(ready) = owner_death::run(
        "owner_watch::unix::tests::owner_eof_stops_a_term_resistant_host",
        scratch.path(),
    ) else {
        return;
    };
    park_term_resistant_host(&ready);
}

/// A supervised host stays in the module's process group, so a host signal sent to that group
/// would reach the module too. The module stand-in signals its host through the launch's
/// authority and then publishes; had the signal gone to the group, the stand-in would have died
/// of its own SIGTERM before publishing, and the outer run reports it exiting early.
#[test]
fn a_host_signal_reaches_the_host_and_never_the_module() {
    let scratch = tempfile::tempdir().unwrap();
    let Some(ready) = owner_death::run(
        "owner_watch::unix::tests::a_host_signal_reaches_the_host_and_never_the_module",
        scratch.path(),
    ) else {
        return;
    };
    let marker = ready.with_extension("term");
    let mut command = Command::new("/bin/sh");
    command
        .args([
            "-c",
            "trap 'echo term > \"$1\"' TERM; echo ready; while :; do sleep 0.05; done",
            "host",
        ])
        .arg(&marker)
        .stdout(Stdio::piped());
    let mut host = OwnedChild::spawn_watched(&mut command).unwrap();
    let mut line = String::new();
    BufReader::new(host.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    assert_eq!(line, "ready\n");
    let process = host.process();
    let own_group = crate::process_identity::read_identity(std::process::id())
        .unwrap()
        .unwrap()
        .group;
    assert_eq!(process.identity().group, own_group);
    assert!(process.signal(libc::SIGTERM).unwrap());
    let deadline = Instant::now() + Duration::from_secs(2);
    while !marker.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(marker.exists(), "host did not observe TERM");
    owner_death::publish_and_park(&ready, &[process.identity().clone()]);
}

fn park_term_resistant_host(ready: &std::path::Path) -> ! {
    let mut command = Command::new("/bin/sh");
    command
        .args(["-c", "trap '' TERM; echo ready; exec sleep 8"])
        .stdout(Stdio::piped());
    let mut host = OwnedChild::spawn_watched(&mut command).unwrap();
    let mut line = String::new();
    BufReader::new(host.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    assert_eq!(line, "ready\n");
    owner_death::publish_and_park(ready, &[host.process().identity().clone()]);
}

#[test]
fn normal_stop_keeps_the_planned_ladder_and_host_status() {
    let scratch = tempfile::tempdir().unwrap();
    let marker = scratch.path().join("term");
    let mut command = Command::new("/bin/sh");
    command
        .args([
            "-c",
            "trap 'echo term > \"$1\"' TERM; echo ready; while :; do :; done",
            "host",
        ])
        .arg(&marker)
        .stdout(Stdio::piped());
    let mut host = OwnedChild::spawn_watched(&mut command).unwrap();
    let mut line = String::new();
    BufReader::new(host.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let process = host.process();
    assert!(process.signal(libc::SIGTERM).unwrap());
    let deadline = Instant::now() + Duration::from_secs(2);
    while !marker.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(marker.exists(), "host did not observe TERM");
    assert!(process.peek_exit().unwrap().is_none());
    assert!(!process.is_reaped());
    assert!(process.signal(libc::SIGKILL).unwrap());
    assert_eq!(host.wait().unwrap().signal(), Some(libc::SIGKILL));
    assert!(!process.signal(libc::SIGTERM).unwrap());
    assert_eq!(
        process.journal(),
        [
            ProcessEvent::Signalled(libc::SIGTERM),
            ProcessEvent::Signalled(libc::SIGKILL),
            ProcessEvent::Reaped,
            ProcessEvent::RefusedAfterReap(libc::SIGTERM)
        ]
    );
}

#[test]
fn watched_launch_preserves_exit_code_and_exec_failure() {
    let mut host =
        OwnedChild::spawn_watched(Command::new("/bin/sh").args(["-c", "sleep 0.05; exit 23"]))
            .unwrap();
    assert_eq!(host.wait().unwrap().code(), Some(23));
    assert!(OwnedChild::spawn_watched(&mut Command::new("/no/such/host")).is_err());
}

#[tokio::test]
async fn concurrent_async_exit_waiters_share_one_notification_without_polling() {
    let mut command = tokio::process::Command::new("/bin/sh");
    command.args(["-c", "sleep 0.05; exit 23"]);
    let mut host = crate::process_identity::OwnedAsyncChild::spawn_watched(&mut command).unwrap();
    let (first, second) = tokio::join!(host.wait_for_exit(), host.wait_for_exit());
    assert_eq!(first.unwrap().code(), Some(23));
    assert_eq!(second.unwrap().code(), Some(23));
    assert_eq!(host.wait().await.unwrap().code(), Some(23));
}
