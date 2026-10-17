use super::*;
use std::cell::RefCell;

/// A scripted `/proc` for one task. Each read of the stat file takes the next scripted text and
/// repeats the last one, so a test can change the task between the two stat reads.
struct FakeProc {
    pid: u32,
    stats: RefCell<Vec<String>>,
    uid: u32,
    file_owner: u32,
}

impl FakeProc {
    fn new(pid: u32, uid: u32, stats: &[String]) -> Self {
        Self {
            pid,
            stats: RefCell::new(stats.iter().rev().cloned().collect()),
            uid,
            file_owner: uid,
        }
    }
}

impl procfs::ProcSource for FakeProc {
    fn read(&self, path: &str) -> io::Result<String> {
        if path == format!("/proc/{}/stat", self.pid) {
            let mut stats = self.stats.borrow_mut();
            return Ok(if stats.len() > 1 {
                stats.pop().unwrap()
            } else {
                stats[0].clone()
            });
        }
        if path == format!("/proc/{}/status", self.pid) {
            let uid = self.uid;
            return Ok(format!(
                "Name:\tsleep\nState:\tR (running)\nUid:\t{uid}\t{uid}\t{uid}\t{uid}\n"
            ));
        }
        if path == "/proc/sys/kernel/random/boot_id" {
            return Ok("6c0f5e1e-0000-4000-8000-000000000001\n".into());
        }
        Err(io::ErrorKind::NotFound.into())
    }

    fn file_owner(&self, path: &str) -> io::Result<u32> {
        if path.starts_with(&format!("/proc/{}/", self.pid)) {
            Ok(self.file_owner)
        } else {
            Err(io::ErrorKind::NotFound.into())
        }
    }
}

/// A `/proc/<pid>/stat` line: the command name has a space and a parenthesis, as real names can.
fn stat(pid: u32, state: &str, start: u64) -> String {
    let mut fields = vec!["0"; 50];
    fields[0] = state;
    let parent = "1".to_string();
    let group = pid.to_string();
    let start = start.to_string();
    fields[1] = &parent;
    fields[2] = &group;
    fields[19] = &start;
    format!("{pid} (odd) name) {}", fields.join(" "))
}

#[test]
fn exiting_task_keeps_its_recorded_owner() {
    // Linux reports root as the owner of a task's procfs files once the task has begun to
    // exit, while its state still reads as running. The identity must keep the task's own
    // user, or a stop issued during that window refuses a process this user owns.
    let pid = 4242;
    let uid = 1000;
    let mut proc = FakeProc::new(pid, uid, &[stat(pid, "R", 777)]);
    let (recorded, _) = procfs::read_process(pid, &proc).unwrap().unwrap();
    assert_eq!(recorded.uid, uid);

    proc.file_owner = 0;
    let path = format!("/proc/{pid}/stat");
    assert_eq!(
        procfs::ProcSource::file_owner(&proc, &path).unwrap(),
        0,
        "the scripted task must present the root file owner of an exiting task"
    );
    let (exiting, parent) = procfs::read_process(pid, &proc).unwrap().unwrap();
    assert_eq!(
        exiting, recorded,
        "an exiting task's identity must keep its effective user, not the procfs file owner"
    );
    assert_eq!(parent, 1);
    assert!(
        verify_recorded(&recorded, &exiting, uid).is_ok(),
        "an exiting task this user owns must still pass the signalling check"
    );
}

#[test]
fn zombie_task_is_gone() {
    let pid = 4243;
    let proc = FakeProc::new(pid, 1000, &[stat(pid, "Z", 777)]);
    assert!(procfs::read_process(pid, &proc).unwrap().is_none());
    // The task can also turn into a zombie between the first and second stat read.
    let proc = FakeProc::new(pid, 1000, &[stat(pid, "R", 777), stat(pid, "Z", 777)]);
    assert!(procfs::read_process(pid, &proc).unwrap().is_none());
}

#[test]
fn pid_reused_between_reads_is_refused() {
    let pid = 4244;
    let proc = FakeProc::new(pid, 1000, &[stat(pid, "S", 777), stat(pid, "S", 900)]);
    assert!(matches!(
        procfs::read_process(pid, &proc),
        Err(IdentityError::Mismatch(4244))
    ));
}

#[test]
fn out_of_range_pid_is_refused() {
    assert!(matches!(read_identity(0), Err(IdentityError::Mismatch(0))));
    assert!(matches!(
        read_identity(u32::MAX),
        Err(IdentityError::Mismatch(u32::MAX))
    ));
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
struct ChildGuard(std::process::Child);

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn signal_refuses_reused_pid() {
    use std::os::unix::process::CommandExt;
    let mut child = ChildGuard(
        std::process::Command::new("sleep")
            .arg("30")
            .process_group(0)
            .spawn()
            .unwrap(),
    );
    let live = read_identity(child.0.id()).unwrap().unwrap();
    assert_eq!(live.group, live.pid);
    assert_eq!(live.uid, current_uid().unwrap());

    // A record with another start stamp at a live PID models PID reuse without waiting for the
    // kernel to wrap its PID space.
    let mut stale = live.clone();
    stale.start.push_str("-previous-process");
    assert!(
        matches!(
            signal_checked(&stale, TERM),
            Err(IdentityError::Mismatch(_))
        ),
        "a reused PID must refuse signalling"
    );
    std::thread::sleep(std::time::Duration::from_millis(100));
    assert!(
        child.0.try_wait().unwrap().is_none(),
        "the process now at the reused PID was signalled"
    );

    let mut wrong_group = live.clone();
    wrong_group.group += 1;
    assert!(matches!(
        signal_checked(&wrong_group, KILL),
        Err(IdentityError::Mismatch(_))
    ));

    assert!(signal_checked(&live, KILL).unwrap());
    child.0.wait().unwrap();
}

#[test]
fn start_stamps_order_only_within_one_boot() {
    if cfg!(target_os = "macos") {
        assert!(started_after("100:5", "100:4"));
        assert!(started_after("101:0", "100:999999"));
        assert!(!started_after("99:999999", "100:0"));
    } else {
        assert!(started_after("boot-a:200", "boot-a:100"));
        assert!(!started_after("boot-a:50", "boot-a:100"));
        assert!(!started_after("boot-b:200", "boot-a:100"));
    }
    assert!(!started_after("garbage", "100:0"));
}

/// A child that has exited but is not yet reaped keeps its group number reserved. macOS answers
/// a signal to that zombie-only group with EPERM and Linux with success; either way the owner's
/// signal must report the group as handled, never as an error that aborts its stop path.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn zombie_only_group_signal_is_not_an_error() {
    use std::os::unix::process::CommandExt;
    let mut child = std::process::Command::new("/usr/bin/true")
        .process_group(0)
        .spawn()
        .unwrap();
    let group = child.id();
    // Wait for the exit without reaping, so the leader stays a zombie that holds its group.
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let waited = unsafe {
        libc::waitid(
            libc::P_PID,
            group as libc::id_t,
            &mut info,
            libc::WEXITED | libc::WNOWAIT,
        )
    };
    assert_eq!(waited, 0, "waitid: {}", io::Error::last_os_error());
    signal_owned_group(group, libc::SIGKILL).expect("a zombie-only group is not a signal error");
    child.wait().unwrap();
    assert!(
        !signal_owned_group(group, libc::SIGKILL).unwrap(),
        "a reaped group is gone"
    );
}
