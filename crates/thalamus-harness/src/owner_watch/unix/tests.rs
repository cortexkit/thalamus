use super::*;
use crate::process_identity::{read_identity, GroupEvent, OwnedChild};
use crate::test_support::owner_death;
use std::io::{BufRead, BufReader};
use std::process::Stdio;
use std::time::{Duration, Instant};

fn ready(child: &mut Child) {
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    assert_eq!(line, "ready\n");
}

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
fn final_group_signal_precedes_reap_even_when_term_exits_the_leader() {
    let mut leader = Command::new("/bin/sh")
        .args(["-c", "trap 'exit 0' TERM; echo ready; while :; do :; done"])
        .process_group(0)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    ready(&mut leader);
    // This direct child joins the same group but ignores TERM. Its std Child
    // remains ours, so panic cleanup may kill it without using an old group ID.
    let mut member = Command::new("/bin/sh")
        .args(["-c", "trap '' TERM; echo ready; exec sleep 8"])
        .process_group(leader.id() as i32)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    ready(&mut member);
    let mut child = unsafe { UnreapedChild::new(leader.id() as i32) };
    unsafe {
        child.stop();
    }
    let deadline = Instant::now() + Duration::from_secs(1);
    while member.try_wait().unwrap().is_none() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    let survived = member.try_wait().unwrap().is_none();
    if survived {
        member.kill().unwrap();
        member.wait().unwrap();
    }
    assert!(!survived, "TERM-resistant member survived final group stop");
    assert!(child.reaped);
    assert!(read_identity(leader.id()).unwrap().is_none());
}

#[test]
fn reaped_child_cannot_signal_a_reused_pid() {
    let mut child = Command::new("/bin/true").process_group(0).spawn().unwrap();
    let mut owned = unsafe { UnreapedChild::new(child.id() as i32) };
    unsafe {
        owned.reap();
    }
    // The fork-local core already collected it with waitpid; acknowledge the
    // standard handle too, without using it for any signalling authority.
    let _ = child.wait();
    let mut unrelated = Command::new("sleep")
        .arg("8")
        .process_group(0)
        .spawn()
        .unwrap();
    // Simulate the kernel assigning the old number to this other group. Production
    // has no setter for the PID and no constructor accepting a recorded identity.
    owned.pid = unrelated.id() as i32;
    let result = unsafe { owned.signal(libc::SIGKILL) };
    let still_alive = unrelated.try_wait().unwrap().is_none();
    if still_alive {
        unrelated.kill().unwrap();
        unrelated.wait().unwrap();
    }
    assert_eq!(result, 0, "reaped ownership reached kill");
    assert!(still_alive, "PID reuse killed an unrelated process");
}

#[test]
fn watched_launch_preserves_exit_code_and_exec_failure() {
    let mut host =
        OwnedChild::spawn_watched(Command::new("/bin/sh").args(["-c", "sleep 0.05; exit 23"]))
            .unwrap();
    assert_eq!(host.wait().unwrap().code(), Some(23));
    assert!(OwnedChild::spawn_watched(&mut Command::new("/no/such/host")).is_err());
}
