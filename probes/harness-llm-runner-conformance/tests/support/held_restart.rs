//! A runner-only crash cut: the rig kills the runner the crash hook named and keeps its
//! daemon, so the same daemon starts the replacement runner over the same store.
//!
//! The runner contract asks for a real runner kill at each point. Killing the daemon with
//! it is a different event: a new daemon refuses to start a module while it cannot verify
//! the processes the old daemon left in that module's process group (`module_warming`),
//! and the hosts the killed runner started are such processes. So `kill_at` stops the
//! daemon (`SIGSTOP`) only for the moment between the kill and the kit's restart on the
//! same root. Stopped, it cannot respawn the runner while the crash hook's files are still
//! in place or before the kit has finished with the old routes. The restart clears those
//! files, resumes the daemon (`SIGCONT`) and waits until the daemon's replacement runner
//! is running.
//!
//! Every held daemon is resumed before it is stopped, whichever way it is released: the
//! matching restart, a restart that fails or is cancelled, the case-end shutdown, or the
//! rig being dropped. A stopped daemon would otherwise ignore the planned shutdown and be
//! killed outright, leaving its module's process group behind.

use super::{Instance, InstanceState};
use cortexkit_role_harness::HarnessError;
use std::{
    path::Path,
    sync::Mutex,
    time::{Duration, Instant},
};
use thalamus_harness_module::process_identity::{self, ProcessIdentity};

fn error(e: impl std::fmt::Display) -> HarnessError {
    HarnessError::new(e.to_string())
}

/// How long the killed runner may take to disappear, and its replacement to start.
/// The daemon respawns a crashed module after a 100 ms backoff; this leaves room for a
/// loaded build server without hiding a daemon that never respawns it.
const KILL_SETTLE: Duration = Duration::from_secs(10);
const REPLACEMENT_START: Duration = Duration::from_secs(60);

/// Facts recorded at the kill that tell the replacement runner apart from the killed one.
/// Only the held daemon's own direct children are ever looked at, and only read.
pub(super) struct Cut {
    /// The runner the crash hook reported and the rig killed.
    pub(super) runner: ProcessIdentity,
    /// The held daemon: the killed runner's parent, and so its replacement's parent.
    daemon: ProcessIdentity,
    /// The runner's executable file, as (device, inode). The daemon's other children
    /// (the fixture modules) run other executables.
    image: (u64, u64),
    /// The daemon's children that already matched at the kill. None of them is the
    /// replacement.
    before: Vec<ProcessIdentity>,
}

impl Cut {
    /// Record the facts about `runner` while it and its `daemon` are both stopped, before
    /// the kill. The rig starts each daemon in its state root, so the daemon's working
    /// directory shows that it serves `root`.
    pub(super) fn observe(
        root: &Path,
        runner: &ProcessIdentity,
        daemon: &ProcessIdentity,
    ) -> Result<Self, HarnessError> {
        if proc::cwd(daemon).map_err(error)? != root.canonicalize().map_err(error)? {
            return Err(error("the held daemon does not serve this state root"));
        }
        let children = process_identity::direct_children(daemon).map_err(error)?;
        if !children.contains(runner) {
            return Err(error(format!(
                "the crash hook's runner {} is not the held daemon's direct child",
                runner.pid
            )));
        }
        let mut cut = Self {
            runner: runner.clone(),
            daemon: daemon.clone(),
            image: proc::image(runner).map_err(error)?,
            before: Vec::new(),
        };
        cut.before = cut.matching().map_err(error)?;
        Ok(cut)
    }

    /// The daemon's live direct children of this user with the runner's executable.
    fn matching(&self) -> std::io::Result<Vec<ProcessIdentity>> {
        let children =
            process_identity::direct_children(&self.daemon).map_err(std::io::Error::other)?;
        // A child that exits or cannot be read mid-scan is simply not a match.
        Ok(children
            .into_iter()
            .filter(|child| proc::image(child).is_ok_and(|image| image == self.image))
            .collect())
    }

    /// Wait until the killed runner is gone. Its daemon is stopped and cannot reap it,
    /// but an exited process reads as gone.
    pub(super) async fn wait_killed(&self) -> Result<(), HarnessError> {
        let deadline = Instant::now() + KILL_SETTLE;
        while !process_identity::proven_gone(&self.runner) {
            if Instant::now() >= deadline {
                return Err(error(format!(
                    "the killed runner {} was still running {KILL_SETTLE:?} after SIGKILL",
                    self.runner.pid
                )));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok(())
    }

    /// Wait for the daemon's replacement runner: a direct child of the daemon with the
    /// killed runner's executable that the scan at the kill did not see.
    pub(super) async fn replacement(&self) -> Result<ProcessIdentity, HarnessError> {
        let deadline = Instant::now() + REPLACEMENT_START;
        loop {
            let fresh: Vec<_> = self
                .matching()
                .map_err(error)?
                .into_iter()
                .filter(|identity| *identity != self.runner && !self.before.contains(identity))
                .collect();
            match fresh.as_slice() {
                [one] => return Ok(one.clone()),
                [] if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(50)).await
                }
                [] => {
                    return Err(error(format!(
                        "the daemon started no replacement runner within {REPLACEMENT_START:?}"
                    )))
                }
                several => {
                    return Err(error(format!(
                        "several replacement runners on one root: {several:?}"
                    )))
                }
            }
        }
    }
}

/// A daemon `kill_at` holds stopped, with the instance it belongs to.
pub(super) struct Held {
    pub(super) instance: Instance,
    pub(super) cut: Cut,
}

/// The daemons held for their roots' restarts. Dropping it (with the rig) resumes and
/// stops each one when the last handle to its instance state is dropped.
#[derive(Default)]
pub(super) struct HeldRestarts(Mutex<Vec<Held>>);

impl HeldRestarts {
    /// Keep `held` for the restart on its root. A kit kills each root once, so an
    /// earlier entry for the same root is stale; it is released here.
    pub(super) fn hold(&self, held: Held) {
        let stale = {
            let mut all = self.0.lock().unwrap_or_else(|p| p.into_inner());
            let stale = all
                .iter()
                .position(|other| other.instance.root == held.instance.root)
                .map(|index| all.remove(index));
            all.push(held);
            stale
        };
        // Stopping takes time; do it outside the lock.
        drop(stale);
    }

    /// The daemon held for `root`, if any.
    pub(super) fn take(&self, root: &Path) -> Option<Held> {
        let mut all = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let index = all.iter().position(|held| held.instance.root == root)?;
        Some(all.remove(index))
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.0.lock().unwrap().len()
    }
}

impl InstanceState {
    /// Stop the daemon (`SIGSTOP` to the rig's own unreaped child, never its group) and
    /// mark it held, so every later release resumes it first. Returns its identity.
    pub(super) fn hold_daemon(&self) -> Result<ProcessIdentity, HarnessError> {
        let mut daemon = self.daemon.lock().unwrap_or_else(|p| p.into_inner());
        let daemon = daemon
            .as_mut()
            .ok_or_else(|| error("the daemon was already stopped before the kill"))?;
        // Mark first: if the signal is delivered and the reply is lost, a release must
        // still send SIGCONT.
        self.held.store(true, std::sync::atomic::Ordering::SeqCst);
        match process_identity::signal_child(daemon, libc::SIGSTOP) {
            // Still the rig's unreaped child, so the identity read is the daemon's own.
            Ok(true) => process_identity::read_identity(daemon.id())
                .map_err(error)?
                .ok_or_else(|| error("the daemon exited at the kill")),
            Ok(false) => {
                self.held.store(false, std::sync::atomic::Ordering::SeqCst);
                Err(error("the daemon exited before the kill"))
            }
            Err(e) => Err(error(e)),
        }
    }

    /// Resume a held daemon (`SIGCONT` to the rig's own unreaped child). Nothing happens
    /// when it is not held, or when it has already exited.
    pub(super) fn resume_daemon(&self) -> Result<(), HarnessError> {
        if !self.held.swap(false, std::sync::atomic::Ordering::SeqCst) {
            return Ok(());
        }
        let mut daemon = self.daemon.lock().unwrap_or_else(|p| p.into_inner());
        match daemon.as_mut() {
            Some(daemon) => process_identity::signal_child(daemon, libc::SIGCONT)
                .map(|_| ())
                .map_err(|e| {
                    // Keep it marked, so the shutdown that follows still tries again.
                    self.held.store(true, std::sync::atomic::Ordering::SeqCst);
                    error(e)
                }),
            None => Ok(()),
        }
    }
}

/// Facts about one process read from `/proc`, each checked against the identity the caller
/// already holds: a PID that changed hands mid-read yields an error, never another
/// process's facts. Nothing here reads a process's environment. Linux only, like the kit
/// runs this rig is used for.
pub(super) mod proc {
    use super::{process_identity, ProcessIdentity};
    use std::{io, path::PathBuf};

    #[cfg(target_os = "linux")]
    fn checked<T>(
        identity: &ProcessIdentity,
        read: impl FnOnce(u32) -> io::Result<T>,
    ) -> io::Result<T> {
        let fact = read(identity.pid)?;
        if process_identity::read_identity(identity.pid)
            .map_err(io::Error::other)?
            .as_ref()
            != Some(identity)
        {
            return Err(io::Error::other(format!(
                "process {} is no longer the one recorded",
                identity.pid
            )));
        }
        Ok(fact)
    }

    /// The process's executable file, as (device, inode).
    #[cfg(target_os = "linux")]
    pub(crate) fn image(identity: &ProcessIdentity) -> io::Result<(u64, u64)> {
        use std::os::unix::fs::MetadataExt;
        checked(identity, |pid| {
            let image = std::fs::metadata(format!("/proc/{pid}/exe"))?;
            Ok((image.dev(), image.ino()))
        })
    }

    /// The process's working directory.
    #[cfg(target_os = "linux")]
    pub(crate) fn cwd(identity: &ProcessIdentity) -> io::Result<PathBuf> {
        checked(identity, |pid| {
            std::fs::read_link(format!("/proc/{pid}/cwd"))
        })
    }

    /// The session the process belongs to.
    #[cfg(target_os = "linux")]
    pub(crate) fn session(identity: &ProcessIdentity) -> io::Result<u32> {
        checked(identity, |pid| {
            let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))?;
            // The command name may hold spaces and parentheses; the fields after it do
            // not: state, parent, process group, session, ...
            stat.rsplit_once(')')
                .and_then(|(_, rest)| rest.split_whitespace().nth(3))
                .and_then(|field| field.parse().ok())
                .ok_or_else(|| io::Error::other(format!("unreadable /proc/{pid}/stat")))
        })
    }

    #[cfg(not(target_os = "linux"))]
    fn linux_only<T>() -> io::Result<T> {
        Err(io::Error::other(
            "runner-only crash cuts read /proc and run on Linux only",
        ))
    }

    #[cfg(not(target_os = "linux"))]
    pub(crate) fn image(_: &ProcessIdentity) -> io::Result<(u64, u64)> {
        linux_only()
    }

    #[cfg(not(target_os = "linux"))]
    pub(crate) fn cwd(_: &ProcessIdentity) -> io::Result<PathBuf> {
        linux_only()
    }

    #[cfg(not(target_os = "linux"))]
    pub(crate) fn session(_: &ProcessIdentity) -> io::Result<u32> {
        linux_only()
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::super::daemon_shutdown::tests::fake_daemon;
    use super::*;
    use std::{
        io::{BufRead, BufReader, Write},
        path::PathBuf,
        process::{Child, ChildStdin, ChildStdout, Command, Stdio},
        sync::{Arc, Mutex},
    };

    fn state(daemon: Child, failures: &Arc<Mutex<Vec<String>>>) -> Arc<InstanceState> {
        Arc::new(InstanceState {
            daemon: Mutex::new(Some(daemon)),
            held: Default::default(),
            events: Mutex::new(None),
            listed_pi_fixtures: Mutex::default(),
            data: PathBuf::from("/nonexistent-conformance-data"),
            failures: failures.clone(),
        })
    }

    /// The one-letter scheduler state of `pid` (`T` while stopped).
    fn scheduler_state(pid: u32) -> char {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
        stat.rsplit_once(')')
            .unwrap()
            .1
            .trim_start()
            .chars()
            .next()
            .unwrap()
    }

    fn wait_state(pid: u32, wanted: char) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while scheduler_state(pid) != wanted {
            assert!(
                Instant::now() < deadline,
                "process {pid} never reached state {wanted}"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn unused_cut() -> Cut {
        let unused = ProcessIdentity {
            pid: 2,
            group: 2,
            uid: 0,
            start: "unused".into(),
        };
        Cut {
            runner: unused.clone(),
            daemon: unused,
            image: (0, 0),
            before: Vec::new(),
        }
    }

    /// A held daemon ignores SIGTERM until it is resumed, so a planned shutdown that did
    /// not resume it first would wait out its grace and kill it, skipping the daemon's
    /// own shutdown of its modules.
    #[test]
    fn a_held_daemon_is_resumed_before_its_planned_shutdown() {
        let directory = tempfile::tempdir().unwrap();
        let marker = directory.path().join("stopped");
        let failures = Arc::default();
        let state = state(fake_daemon(&marker), &failures);
        let pid = state.hold_daemon().unwrap().pid;
        wait_state(pid, 'T');
        let started = Instant::now();
        state.stop(true);
        assert_eq!(std::fs::read_to_string(&marker).unwrap(), "planned");
        assert!(started.elapsed() < Duration::from_secs(10));
        assert!(failures.lock().unwrap().is_empty(), "{failures:?}");
        // A second release finds nothing left to resume or stop.
        state.stop(true);
        state.resume_daemon().unwrap();
    }

    /// The rig is dropped with a daemon still held (the kit never restarted that root):
    /// the daemon is resumed and shut down as planned, not left stopped.
    #[test]
    fn a_daemon_held_without_its_restart_is_resumed_and_stopped_when_the_rig_drops() {
        let directory = tempfile::tempdir().unwrap();
        let failures = Arc::default();
        let restarts = HeldRestarts::default();
        let mut pids = Vec::new();
        for name in ["first", "second"] {
            let state = state(fake_daemon(&directory.path().join(name)), &failures);
            pids.push(state.hold_daemon().unwrap().pid);
            restarts.hold(Held {
                instance: Instance {
                    root: directory.path().join(format!("{name}-root")),
                    state,
                },
                cut: unused_cut(),
            });
        }
        for pid in &pids {
            wait_state(*pid, 'T');
        }
        // A restart on another root leaves both held.
        assert!(restarts
            .take(&directory.path().join("unknown-root"))
            .is_none());
        assert_eq!(restarts.len(), 2);
        drop(restarts);
        for name in ["first", "second"] {
            assert_eq!(
                std::fs::read_to_string(directory.path().join(name)).unwrap(),
                "planned"
            );
        }
        assert!(failures.lock().unwrap().is_empty(), "{failures:?}");
    }

    /// The matching restart takes its own root's daemon, still held, and nothing else; a
    /// second hold on one root releases the stale one.
    #[test]
    fn a_restart_takes_only_its_own_roots_held_daemon() {
        let directory = tempfile::tempdir().unwrap();
        let failures = Arc::default();
        let restarts = HeldRestarts::default();
        let root = directory.path().join("root");
        let held = |name: &str| {
            let state = state(fake_daemon(&directory.path().join(name)), &failures);
            state.hold_daemon().unwrap();
            Held {
                instance: Instance {
                    root: root.clone(),
                    state,
                },
                cut: unused_cut(),
            }
        };
        restarts.hold(held("stale"));
        restarts.hold(held("current"));
        assert_eq!(
            std::fs::read_to_string(directory.path().join("stale")).unwrap(),
            "planned"
        );
        let taken = restarts.take(&root).unwrap();
        assert_eq!(restarts.len(), 0);
        let pid = taken
            .instance
            .state
            .daemon
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .id();
        assert_eq!(scheduler_state(pid), 'T');
        taken.instance.state.resume_daemon().unwrap();
        wait_state(pid, 'S');
        drop(taken);
        assert_eq!(
            std::fs::read_to_string(directory.path().join("current")).unwrap(),
            "planned"
        );
        assert!(failures.lock().unwrap().is_empty(), "{failures:?}");
    }

    /// A stand-in daemon started in `root`: a process of the test's own that starts and
    /// kills child "runners" on request, and never reaps a killed one by itself. Closing
    /// its input makes it kill and reap every child it started, then exit.
    struct FakeSupervisor {
        child: Child,
        input: Option<ChildStdin>,
        output: BufReader<ChildStdout>,
    }

    impl FakeSupervisor {
        fn start(root: &Path) -> Self {
            std::fs::create_dir_all(root).unwrap();
            let mut child = Command::new("python3")
                .args([
                    "-u",
                    "-c",
                    r#"
import os, subprocess, sys
# Every stand-in runner exits by itself as soon as the parent named in its first
# argument is gone, including when that parent is already gone as it starts.
ORPHAN_EXIT = 'import os, sys, time\nwhile os.getppid() == int(sys.argv[1]): time.sleep(0.05)'
# A shell child (another executable) whose own child is a stand-in runner.
NESTED = '"$2" -c "$1" $$ & echo $!; wait'
me = str(os.getpid())
kids = {}
for line in sys.stdin:
    verb, arg = line.split()
    if verb == 'spawn':
        kid = subprocess.Popen([sys.executable, '-c', ORPHAN_EXIT, me])
        print(kid.pid, flush=True)
    elif verb == 'nest':
        kid = subprocess.Popen(['/bin/sh', '-c', NESTED, 'sh', ORPHAN_EXIT, sys.executable], stdout=subprocess.PIPE)
        print(kid.stdout.readline().decode().strip(), flush=True)
    elif verb == 'kill':
        kids[int(arg)].kill()
        print('killed', flush=True)
        continue
    kids[kid.pid] = kid
for kid in kids.values():
    kid.kill()
    kid.wait()
"#,
                ])
                .current_dir(root)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            let input = child.stdin.take();
            let output = BufReader::new(child.stdout.take().unwrap());
            Self {
                child,
                input,
                output,
            }
        }

        fn identity(&self) -> ProcessIdentity {
            process_identity::read_identity(self.child.id())
                .unwrap()
                .unwrap()
        }

        fn ask(&mut self, line: &str) -> String {
            let input = self.input.as_mut().unwrap();
            writeln!(input, "{line}").unwrap();
            input.flush().unwrap();
            let mut answer = String::new();
            self.output.read_line(&mut answer).unwrap();
            answer.trim().to_owned()
        }

        fn spawn(&mut self, verb: &str) -> ProcessIdentity {
            let pid: u32 = self.ask(&format!("{verb} -")).parse().unwrap();
            process_identity::read_identity(pid).unwrap().unwrap()
        }
    }

    impl Drop for FakeSupervisor {
        fn drop(&mut self) {
            self.input.take();
            let _ = self.child.wait();
        }
    }

    /// The replacement is the one new direct child of the held daemon with the killed
    /// runner's executable. A daemon serving another root, a runner that is not the
    /// daemon's child, a process that already matched at the kill, a child of another
    /// root's daemon, a grandchild, a child with another executable and the killed
    /// runner's own exit are not it.
    #[tokio::test]
    async fn the_replacement_is_the_daemons_new_child_on_the_killed_runners_root() {
        let directory = tempfile::tempdir().unwrap();
        let (root, elsewhere) = (
            directory.path().join("root"),
            directory.path().join("elsewhere"),
        );
        let mut daemon = FakeSupervisor::start(&root);
        let mut other = FakeSupervisor::start(&elsewhere);
        let leftover = daemon.spawn("spawn");
        let runner = daemon.spawn("spawn");
        assert!(
            Cut::observe(&elsewhere, &runner, &daemon.identity()).is_err(),
            "a daemon serving another root was accepted"
        );
        assert!(
            Cut::observe(&elsewhere, &runner, &other.identity()).is_err(),
            "a runner with another parent was accepted"
        );
        let cut = Cut::observe(&root, &runner, &daemon.identity()).unwrap();
        assert!(cut.before.contains(&leftover) && cut.before.contains(&runner));
        assert_eq!(daemon.ask(&format!("kill {}", runner.pid)), "killed");
        cut.wait_killed().await.unwrap();
        other.spawn("spawn");
        daemon.spawn("nest");
        let replacement = daemon.spawn("spawn");
        assert_eq!(cut.replacement().await.unwrap(), replacement);
    }
}
