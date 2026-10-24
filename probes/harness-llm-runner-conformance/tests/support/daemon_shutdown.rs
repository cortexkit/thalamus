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
        process::{Command, Stdio},
    };

    pub fn fake_daemon(marker: &std::path::Path) -> Child {
        let mut child = Command::new("python3")
            .args(["-u", "-c", "import pathlib,signal,sys,time\ndef stop(*_):\n time.sleep(.1)\n pathlib.Path(sys.argv[1]).write_text('planned')\n sys.exit(0)\nsignal.signal(signal.SIGTERM,stop)\nprint('ready',flush=True)\nsignal.pause()"])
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
    fn crash_shutdown_reaps_the_direct_child_without_planned_cleanup() {
        let directory = tempfile::tempdir().unwrap();
        let marker = directory.path().join("stopped");
        let mut child = fake_daemon(&marker);
        stop(&mut child, false).unwrap();
        assert!(!marker.exists());
        assert!(child.try_wait().unwrap().is_some());
    }
}
