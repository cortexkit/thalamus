use super::*;
use std::io::{BufRead, BufReader};
use std::process::{Child, Stdio};

fn ready(child: &mut Child) {
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    assert_eq!(line, "ready\n");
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
    let mut member = Command::new("/bin/sh")
        .args(["-c", "trap '' TERM; echo ready; exec sleep 8"])
        .process_group(leader.id() as i32)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    ready(&mut member);
    let mut child = UnreapedChild::new(leader.id() as i32);
    child.grouped = true;
    child.stop().unwrap();
    let _ = leader.wait();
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
}

#[test]
fn reaped_child_cannot_signal_a_reused_pid() {
    let mut child = Command::new("/bin/true").process_group(0).spawn().unwrap();
    let mut owned = UnreapedChild::new(child.id() as i32);
    owned.grouped = true;
    owned.reap().unwrap();
    let _ = child.wait();
    let mut unrelated = Command::new("sleep")
        .arg("8")
        .process_group(0)
        .spawn()
        .unwrap();
    // Substitute the number the kernel could assign after reap. Only this test
    // can modify the private ownership record; production obtains it from fork.
    owned.pid = unrelated.id() as i32;
    let result = owned.signal(libc::SIGKILL);
    let still_alive = unrelated.try_wait().unwrap().is_none();
    if still_alive {
        unrelated.kill().unwrap();
        unrelated.wait().unwrap();
    }
    assert_eq!(result, 0, "reaped ownership reached kill");
    assert!(still_alive, "PID reuse killed an unrelated process");
}
