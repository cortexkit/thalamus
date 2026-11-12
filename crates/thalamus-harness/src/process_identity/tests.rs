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

#[cfg(target_os = "linux")]
struct ChildGuard(std::process::Child);

#[cfg(target_os = "linux")]
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[cfg(target_os = "linux")]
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
            signal_process(&stale, TERM),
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
        signal_process(&wrong_group, KILL),
        Err(IdentityError::Mismatch(_))
    ));

    assert!(signal_process(&live, KILL).unwrap());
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

fn task(pid: u32, group: u32, start: &str) -> ProcessIdentity {
    ProcessIdentity {
        pid,
        start: start.into(),
        group,
        uid: 501,
    }
}

/// Every `(target, signal)` a decision function passed to its kernel sink.
type Sent = RefCell<Vec<(i32, i32)>>;

fn recorder(sent: &Sent) -> impl FnOnce(i32, i32) -> io::Result<bool> + '_ {
    move |target, signal| {
        sent.borrow_mut().push((target, signal));
        Ok(true)
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn special_and_group_targets_never_reach_the_kernel() {
    // 0 is the caller's own group, 1 is init, -1 is every process the caller may signal, and any
    // other negative number is a whole process group: for a launched child that is the module's
    // own group. None of them may reach kill(2).
    let mut calls = Vec::new();
    let mut accepted = Vec::new();
    for target in [0, 1, -1, -2, -4100, i32::MIN] {
        let sent = dispatch_with(target, KILL, |target, signal| {
            calls.push((target, signal));
            0
        });
        if sent.is_ok() {
            accepted.push(target);
        }
    }
    assert!(
        calls.is_empty(),
        "special targets were dispatched: {calls:?}"
    );
    assert!(
        accepted.is_empty(),
        "special targets were accepted: {accepted:?}"
    );
}

/// The group API once took a plain group number and turned 1 into kill(-1, SIGKILL). Signals now
/// go to the recorded PID alone: whatever group a record names, from 0 and 1 to one past
/// `i32::MAX`, the only target that reaches the sink is that positive PID.
#[test]
fn the_recorded_group_is_never_a_signal_target() {
    for group in [0, 1, 4100, 4200, u32::MAX] {
        let sent = Sent::default();
        let recorded = task(4100, group, "boot:100");
        assert!(signal_process_with(
            &recorded,
            KILL,
            501,
            |_| Ok(Some(recorded.clone())),
            recorder(&sent),
        )
        .unwrap());
        assert_eq!(*sent.borrow(), [(4100, KILL)], "group {group}");
    }
}

/// A recorded identity signals that one process: a group member whose identity nobody checked
/// is never reached through it.
#[test]
fn recorded_identity_signals_only_its_own_process() {
    let leader = task(4100, 4100, "boot:100");
    let sent = Sent::default();
    assert!(signal_process_with(
        &leader,
        KILL,
        501,
        |_| Ok(Some(leader.clone())),
        recorder(&sent)
    )
    .unwrap());
    assert_eq!(*sent.borrow(), [(4100, KILL)]);
}

/// A process listing or a crash file can name a PID the kernel has since given to another
/// process. A different start time at the recorded PID refuses before anything is sent.
#[test]
fn recorded_start_mismatch_refuses_before_signal() {
    let recorded = task(4400, 4400, "boot:100");
    let replacement = task(4400, 4400, "boot:999");
    let sent = Sent::default();
    let refused = signal_process_with(
        &recorded,
        KILL,
        501,
        |_| Ok(Some(replacement.clone())),
        recorder(&sent),
    );
    assert!(
        matches!(refused, Err(IdentityError::Mismatch(4400))),
        "a reused PID must refuse signalling: {refused:?}"
    );
    // A process that left the group it was launched in is no longer the recorded one either.
    let moved = task(4400, 4401, "boot:100");
    let refused = signal_process_with(
        &recorded,
        KILL,
        501,
        |_| Ok(Some(moved.clone())),
        recorder(&sent),
    );
    assert!(
        matches!(refused, Err(IdentityError::Mismatch(4400))),
        "a process in another group must refuse signalling: {refused:?}"
    );
    assert!(sent.borrow().is_empty(), "a reused PID was signalled");
}

/// PID 0 and wrapped PIDs never become a positive-PID signal either.
#[test]
fn recorded_special_pid_is_refused_without_dispatch() {
    for pid in [0, 1, u32::MAX, i32::MAX as u32 + 1] {
        let recorded = task(pid, pid, "boot:100");
        let sent = Sent::default();
        let refused = signal_process_with(
            &recorded,
            KILL,
            501,
            |_| Ok(Some(recorded.clone())),
            recorder(&sent),
        );
        assert!(matches!(refused, Err(IdentityError::Mismatch(_))), "{pid}");
        assert!(sent.borrow().is_empty(), "{pid} was signalled");
    }
}

/// A process that has exited but is not yet reaped reads as gone. Its group is no longer
/// signalled on its behalf, so nothing is sent at all.
#[test]
fn an_exited_unreaped_process_is_not_signalled() {
    let recorded = task(4100, 4100, "boot:100");
    let sent = Sent::default();
    assert!(!signal_process_with(&recorded, TERM, 501, |_| Ok(None), recorder(&sent)).unwrap());
    assert!(sent.borrow().is_empty(), "an exited process was signalled");
}

#[test]
fn recovery_reports_whether_the_recorded_host_is_alive() {
    let recorded = task(4100, 4100, "boot:100");
    let path = std::path::Path::new("/nonexistent/inventory.json");
    let alive = recovery::observe("opencode", path, &recorded, |_| Ok(Some(recorded.clone())));
    assert!(alive.alive);
    let reused = recovery::observe("opencode", path, &recorded, |_| {
        Ok(Some(task(4100, 4100, "boot:999")))
    });
    assert!(!reused.alive);
    assert_eq!(reused.current.unwrap().start, "boot:999");
    let gone = recovery::observe("opencode", path, &recorded, |_| Ok(None));
    assert!(!gone.alive && gone.current.is_none() && gone.age_seconds.is_none());
}

/// A plain launched child stays in this process's group, and its launch still captures it: the
/// handle needs no group leader. The child can be signalled while unreaped and never after, and
/// the journal shows that order.
#[cfg(target_os = "linux")]
#[test]
fn owned_process_refuses_signals_after_reap() {
    let mut child = OwnedChild::spawn(std::process::Command::new("sleep").arg("30")).unwrap();
    let process = child.process();
    let own_group = read_identity(std::process::id()).unwrap().unwrap().group;
    assert_eq!(process.identity().group, own_group);
    assert_ne!(process.identity().group, process.identity().pid);
    assert!(signal_owned_process(&process, TERM).unwrap());
    child.wait().unwrap();
    assert!(!signal_owned_process(&process, KILL).unwrap());
    assert_eq!(
        process.journal(),
        [
            ProcessEvent::Signalled(TERM),
            ProcessEvent::Reaped,
            ProcessEvent::RefusedAfterReap(KILL)
        ]
    );
}

/// macOS can answer EPERM for a process that has exited and is not yet reaped. That means
/// nothing is left to signal, never an error that aborts a host's stop path.
#[cfg(target_os = "macos")]
#[test]
fn exited_process_eperm_is_not_an_error() {
    let sent = dispatch_with(4100, KILL, |_, _| {
        // SAFETY: __error returns this thread's errno slot.
        unsafe { *libc::__error() = libc::EPERM };
        -1
    });
    assert!(!sent.expect("an exited process is not a signal error"));
}

/// Proven gone means a successful read that finds no process at the recorded PID, or one
/// with another start time (a reused PID). A failed read is never proof, and neither is the
/// same PID and start time with another field changed.
#[test]
fn only_a_successful_read_proves_a_process_gone() {
    let recorded = ProcessIdentity {
        pid: 4100,
        start: "boot:77".into(),
        group: 4000,
        uid: 501,
    };
    assert!(proven_gone_with(&recorded, |_| Ok(None)));
    let reused = ProcessIdentity {
        start: "boot:78".into(),
        ..recorded.clone()
    };
    assert!(proven_gone_with(&recorded, |_| Ok(Some(reused))));
    assert!(!proven_gone_with(&recorded, |_| Ok(Some(recorded.clone()))));
    let regrouped = ProcessIdentity {
        group: 4001,
        ..recorded.clone()
    };
    assert!(!proven_gone_with(&recorded, |_| Ok(Some(regrouped))));
    assert!(!proven_gone_with(&recorded, |_| Err(IdentityError::Io(
        io::Error::other("unreadable")
    ))));
}

/// A direct child of ours is listed with its identity; a child that left our group would
/// show it leads one of its own.
#[cfg(target_os = "linux")]
#[test]
fn direct_children_lists_a_child_with_its_identity() {
    let me = read_identity(std::process::id()).unwrap().unwrap();
    let mut child = std::process::Command::new("/bin/sleep")
        .arg("30")
        .spawn()
        .unwrap();
    let children = direct_children(&me).unwrap();
    let _ = child.kill();
    let _ = child.wait();
    let found = children
        .iter()
        .find(|entry| entry.pid == child.id())
        .expect("the child is listed");
    assert_eq!(found.group, me.group);
}

/// A descriptor a pinned process's fake opening answers: any real descriptor will do.
#[cfg(target_os = "linux")]
fn fake_pidfd(_pid: i32) -> io::Result<std::os::fd::OwnedFd> {
    Ok(std::fs::File::open("/dev/null")?.into())
}

/// A pidfd verified against its record signals through itself: the send gets the pinned
/// descriptor, never a pid.
#[cfg(target_os = "linux")]
#[test]
fn a_verified_pin_signals_through_its_descriptor() {
    use std::os::fd::AsRawFd;
    let recorded = task(4100, 4100, "boot:100");
    let opened = std::cell::Cell::new(None);
    let pin = pinned::PinnedProcess::open_with(
        &recorded,
        501,
        |pid| {
            let fd = fake_pidfd(pid)?;
            opened.set(Some((pid, fd.as_raw_fd())));
            Ok(fd)
        },
        |_| Ok(Some(recorded.clone())),
    )
    .unwrap();
    assert_eq!(pin.identity(), &recorded);
    let (pid, fd) = opened.get().unwrap();
    assert_eq!(pid, 4100);
    let sent = Sent::default();
    assert!(pin
        .signal_with(TERM, |through, signal| {
            sent.borrow_mut().push((through, signal));
            0
        })
        .unwrap());
    assert_eq!(*sent.borrow(), [(fd, TERM)]);
}

/// A pid whose identity, read after the descriptor was opened, isn't the record's (it was
/// reused before the open, the process is gone, or it moved group or user) gives no pin,
/// so nothing can be signalled through one.
#[cfg(target_os = "linux")]
#[test]
fn an_unverified_pin_is_refused() {
    let recorded = task(4400, 4400, "boot:100");
    for (found, uid) in [
        (Some(task(4400, 4400, "boot:999")), 501),
        (Some(task(4400, 4401, "boot:100")), 501),
        (Some(recorded.clone()), 502),
        (None, 501),
    ] {
        let refused =
            pinned::PinnedProcess::open_with(&recorded, uid, fake_pidfd, |_| Ok(found.clone()));
        assert!(
            matches!(
                refused,
                Err(pinned::PinError::Refused(IdentityError::Mismatch(4400)))
            ),
            "{found:?} as {uid} was pinned: {refused:?}"
        );
    }
    // Special targets are refused before any descriptor is opened.
    for pid in [0, 1, u32::MAX] {
        let refused = pinned::PinnedProcess::open_with(
            &task(pid, 4400, "boot:100"),
            501,
            |_| panic!("a descriptor was opened for {pid}"),
            |_| unreachable!(),
        );
        assert!(
            matches!(
                refused,
                Err(pinned::PinError::Refused(IdentityError::Mismatch(_)))
            ),
            "{pid}"
        );
    }
}

/// A system that refuses `pidfd_open` itself (no such call before Linux 5.3, or a seccomp
/// profile that refuses it) offers no handle at all, which is told apart from a handle that
/// opened and didn't verify, or one that failed for another reason.
#[cfg(target_os = "linux")]
#[test]
fn a_system_without_pidfds_is_told_apart_from_a_refused_pin() {
    let recorded = task(4500, 4500, "boot:100");
    let failing = |errno| {
        pinned::PinnedProcess::open_with(
            &recorded,
            501,
            move |_| Err(io::Error::from_raw_os_error(errno)),
            |_| panic!("the identity was read without a descriptor"),
        )
    };
    for errno in [libc::ENOSYS, libc::EPERM] {
        assert!(
            matches!(failing(errno), Err(pinned::PinError::Unavailable(_))),
            "{errno}"
        );
    }
    for errno in [libc::ESRCH, libc::EMFILE, libc::EINVAL] {
        assert!(
            matches!(
                failing(errno),
                Err(pinned::PinError::Refused(IdentityError::Io(_)))
            ),
            "{errno}"
        );
    }
}

/// An identity a later build wrote with a field this build doesn't know reads as the same
/// identity: records other builds read embed it.
#[test]
fn an_identity_ignores_a_field_a_later_build_adds() {
    let read: ProcessIdentity = serde_json::from_value(serde_json::json!({
        "pid": 4600, "start": "boot:100", "group": 4600, "uid": 501, "boot": "b-1"
    }))
    .unwrap();
    assert_eq!(read, task(4600, 4600, "boot:100"));
}
