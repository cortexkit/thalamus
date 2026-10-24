use crate::process_identity::{GroupEvent, OwnedChild};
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

#[test]
fn owner_group_sigkill_does_not_kill_the_supervisor() {
    let scratch = tempfile::tempdir().unwrap();
    let Some(ready) = owner_death::run_group_death(
        "owner_watch::unix::tests::owner_group_sigkill_does_not_kill_the_supervisor",
        scratch.path(),
    ) else {
        return;
    };
    park_term_resistant_host(&ready);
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
    owner_death::publish_and_park(ready, &[host.group().identity().clone()]);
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
    let group = host.group();
    assert!(group.signal(libc::SIGTERM).unwrap());
    let deadline = Instant::now() + Duration::from_secs(2);
    while !marker.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(marker.exists(), "host did not observe TERM");
    assert!(group.peek_exit().unwrap().is_none());
    assert!(!group.is_reaped());
    assert!(group.signal(libc::SIGKILL).unwrap());
    assert_eq!(host.wait().unwrap().signal(), Some(libc::SIGKILL));
    assert!(!group.signal(libc::SIGTERM).unwrap());
    assert_eq!(
        group.journal(),
        [
            GroupEvent::Signalled(libc::SIGTERM),
            GroupEvent::Signalled(libc::SIGKILL),
            GroupEvent::Reaped,
            GroupEvent::RefusedAfterReap(libc::SIGTERM)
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
