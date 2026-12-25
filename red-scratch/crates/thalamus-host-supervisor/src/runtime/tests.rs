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

/// A supervised host stays in the module's process group, so a signal to the host's group is a
/// signal to the module. Here a stand-in module leads a fresh group and the host joins it, as a
/// supervised host does. The stand-in dies on either TERM or KILL, so if the stop ladder signalled
/// the group instead of the host's own PID, the stand-in would not survive the stop.
#[test]
fn stop_ladder_signals_the_host_pid_and_never_the_module_group() {
    let mut module = Command::new("sleep")
        .arg("8")
        .process_group(0)
        .spawn()
        .unwrap();
    let mut host = Command::new("/bin/sh")
        .args(["-c", "trap '' TERM; echo ready; exec sleep 8"])
        .process_group(module.id() as i32)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    ready(&mut host);
    assert_eq!(
        unsafe { libc::getpgid(host.id() as i32) },
        module.id() as i32,
        "the host did not join the stand-in module's group"
    );
    let mut child = UnreapedChild::new(host.id() as i32);
    let status = child.stop(None).unwrap();
    let module_alive = module.try_wait().unwrap().is_none();
    if module_alive {
        module.kill().unwrap();
        module.wait().unwrap();
    }
    assert!(child.reaped);
    assert!(
        libc::WIFSIGNALED(status) && libc::WTERMSIG(status) == libc::SIGKILL,
        "the TERM-resistant host did not end by the ladder's SIGKILL: status {status}"
    );
    assert!(
        module_alive,
        "the host's stop ladder signalled the module's process group"
    );
}

#[test]
fn reaped_child_cannot_signal_a_reused_pid() {
    let mut child = Command::new("/bin/true").spawn().unwrap();
    let mut owned = UnreapedChild::new(child.id() as i32);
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
