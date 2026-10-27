use std::{
    io,
    process::Child,
    thread,
    time::{Duration, Instant},
};

// The daemon gives its modules 25 seconds to run their shutdown hooks. Allow
// that whole budget before a stuck test daemon is forcibly stopped.
const PLANNED_SHUTDOWN_GRACE: Duration = Duration::from_secs(30);

pub fn stop(daemon: &mut Child, planned: bool) -> io::Result<()> {
    if daemon.try_wait()?.is_some() {
        return Ok(());
    }
    if planned {
        // Signal only our unreaped direct child. The daemon closes its module
        // connections, letting each runner run its shutdown path for owned hosts.
        thalamus_harness_module::process_identity::signal_child(daemon, libc::SIGTERM)
            .map_err(io::Error::other)?;
        let deadline = Instant::now() + PLANNED_SHUTDOWN_GRACE;
        while daemon.try_wait()?.is_none() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(20));
        }
        if daemon.try_wait()?.is_some() {
            return Ok(());
        }
    }
    daemon.kill()?;
    daemon.wait()?;
    if planned {
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "daemon did not complete planned module shutdown within 30 seconds",
        ))
    } else {
        Ok(())
    }
}

#[cfg(all(test, target_os = "linux"))]
pub(super) mod tests {
    use super::*;
    use std::{
        io::BufRead,
        os::unix::process::CommandExt,
        process::{Command, Stdio},
    };

    pub fn fake_daemon(marker: &std::path::Path) -> Child {
        spawn_fake_daemon(marker, &mut Command::new("python3"))
    }

    fn spawn_fake_daemon(marker: &std::path::Path, command: &mut Command) -> Child {
        // Do not use signal.pause(): Python's low-level handler can record SIGTERM
        // just before the pause syscall, leaving the Python-level handler pending
        // while the syscall sleeps. Blocking before readiness lets sigwait consume
        // SIGTERM even when it arrives before the wait begins.
        let mut child = command
            .args([
                "-u",
                "-c",
                r#"
import pathlib, signal, sys, time
signals = {signal.SIGTERM}
signal.pthread_sigmask(signal.SIG_BLOCK, signals)
print('ready', flush=True)
signal.sigwait(signals)
time.sleep(.1)
pathlib.Path(sys.argv[1]).write_text('planned')
"#,
            ])
            .arg(marker)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut ready = String::new();
        std::io::BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut ready)
            .unwrap();
        assert_eq!(ready, "ready\n");
        child
    }

    #[test]
    fn planned_shutdown_waits_for_daemon_cleanup() {
        let directory = tempfile::tempdir().unwrap();
        let marker = directory.path().join("stopped");
        let mut child = fake_daemon(&marker);
        stop(&mut child, true).unwrap();
        assert_eq!(std::fs::read_to_string(marker).unwrap(), "planned");
        assert!(child.try_wait().unwrap().unwrap().success());
    }

    #[test]
    fn planned_shutdown_accepts_an_inherited_blocked_sigterm() {
        let directory = tempfile::tempdir().unwrap();
        let marker = directory.path().join("stopped");
        let mut command = Command::new("python3");
        // Keep SIGTERM pending instead of invoking a handler, even if shutdown
        // starts before the fake daemon enters its signal wait.
        // SAFETY: the child-only hook calls only async-signal-safe signal APIs.
        unsafe {
            command.pre_exec(|| {
                let mut signals = std::mem::zeroed();
                libc::sigemptyset(&mut signals);
                libc::sigaddset(&mut signals, libc::SIGTERM);
                if libc::sigprocmask(libc::SIG_BLOCK, &signals, std::ptr::null_mut()) != 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut child = spawn_fake_daemon(&marker, &mut command);
        stop(&mut child, true).unwrap();
        assert_eq!(std::fs::read_to_string(marker).unwrap(), "planned");
        assert!(child.try_wait().unwrap().unwrap().success());
    }

    #[test]
    fn crash_shutdown_reaps_the_direct_child_without_planned_cleanup() {
        let directory = tempfile::tempdir().unwrap();
        let marker = directory.path().join("stopped");
        let mut child = fake_daemon(&marker);
        stop(&mut child, false).unwrap();
        assert!(!marker.exists());
        assert!(child.try_wait().unwrap().is_some());
    }
}
