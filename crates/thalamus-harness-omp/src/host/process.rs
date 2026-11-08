use super::{Error, Result};
use std::fs::File;
use std::io::{self, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};
use thalamus_harness::process_identity::{self as identity, ProcessIdentity};

// The wrapper shell stays alive after Bun exits, so its PID stays reserved until the stop has
// signalled and reaped it, and Bun's exit status still reaches the status pipe. The wrapper
// shares the module's process group, so every stop signal goes to the wrapper's own PID and
// never to a group: Bun, the wrapper's child, ends on stdin EOF, and anything still running in
// the group ends with the module's containment. A descendant that detaches into a different
// group is outside this cleanup: real tools stay disabled until that case is tested (§4.3).
// The wrapper ignores TERM rather than catching it, so TERM cannot interrupt its guard read and
// release its identity. The child restores TERM's default action before exec.
const SUPERVISOR: &str = r#"
trap '' TERM
read -r launch <&3 || exit 1
exec 6<&0
(trap - TERM; exec "$@") <&6 3<&- 5>&- 6<&- &
child=$!
exec 0<&- 1>&- 4<&- 6<&-
wait "$child"
printf '%s\n' "$?" >&5
exec 5>&-
read -r release <&3
"#;

pub(crate) struct Group {
    pub child: identity::OwnedChild,
    pub identity: ProcessIdentity,
    // The supervisor reads the other end after Bun exits. Keeping this writer open
    // prevents EOF from releasing the supervisor before the identity-checked group kill.
    guard: File,
    status: OwnedFd,
}

pub(crate) fn spawn(command: &mut Command, token: &[u8]) -> Result<Group> {
    let (guard_read, guard_write) = pipe()?;
    let (token_read, token_write) = pipe()?;
    let (status_read, status_write) = pipe()?;
    File::from(token_write).write_all(token)?;
    let guard_fd = guard_read.as_raw_fd();
    let token_fd = token_read.as_raw_fd();
    let status_fd = status_write.as_raw_fd();
    if unsafe { libc::fcntl(status_read.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error().into());
    }
    command.stdin(Stdio::piped()).stdout(Stdio::piped());
    // All original descriptors are >=10 and close-on-exec. Only the fork's copies
    // are installed on 3/4/5, so unrelated execs cannot inherit the token.
    unsafe {
        command.pre_exec(move || {
            if libc::dup2(guard_fd, 3) < 0
                || libc::dup2(token_fd, 4) < 0
                || libc::dup2(status_fd, 5) < 0
            {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    // The launch reads the wrapper's identity and refuses one it cannot read, killing only
    // that directly owned child; Bun has not started then.
    let child = identity::OwnedChild::spawn_watched_with(
        command,
        &[3, 4, 5],
        identity::HostEnvironment::Clear,
    )
    .map_err(Error::Identity)?;
    let record = child.process().identity().clone();
    let mut group = Group {
        child,
        identity: record,
        guard: File::from(guard_write),
        status: status_read,
    };
    // Bun cannot start until its wrapper has a recorded identity.
    group.guard.write_all(b"launch\n")?;
    Ok(group)
}

pub(crate) fn command() -> Command {
    let mut command = Command::new("/bin/sh");
    command.args(["-c", SUPERVISOR, "thalamus-omp-supervisor"]);
    command
}

fn pipe() -> io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0; 2];
    #[cfg(target_os = "linux")]
    let created = unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) };
    #[cfg(not(target_os = "linux"))]
    let created = unsafe { libc::pipe(fds.as_mut_ptr()) };
    if created < 0 {
        return Err(io::Error::last_os_error());
    }
    let originals = unsafe { [OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])] };
    #[cfg(not(target_os = "linux"))]
    for fd in &originals {
        if unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    let duplicate = |fd: &OwnedFd| -> io::Result<OwnedFd> {
        let fd = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 10) };
        if fd < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(unsafe { OwnedFd::from_raw_fd(fd) })
        }
    };
    Ok((duplicate(&originals[0])?, duplicate(&originals[1])?))
}

impl Group {
    pub fn exit_success(&self) -> bool {
        let mut bytes = [0u8; 16];
        let count = unsafe {
            libc::read(
                self.status.as_raw_fd(),
                bytes.as_mut_ptr().cast(),
                bytes.len(),
            )
        };
        count == 2 && bytes[..2] == *b"0\n"
    }

    /// TERM and KILL to the wrapper's own PID, then the reap once it has exited. A signal is
    /// only safe while the wrapper is unreaped, so nothing reaps it earlier.
    pub fn stop(&mut self) -> Result<()> {
        let owned = self.child.process();
        if owned.is_reaped() {
            return Ok(());
        }
        if self.child.peek_exit()?.is_some() {
            identity::signal_owned_process(&owned, identity::KILL).map_err(Error::Identity)?;
            self.child.wait()?;
            return Ok(());
        }
        self.child.stdin.take();
        stop_ladder(|signal| {
            identity::signal_owned_process(&owned, signal).map_err(Error::Identity)
        })?;
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if self.child.peek_exit()?.is_some() {
                identity::signal_owned_process(&owned, identity::KILL).map_err(Error::Identity)?;
                self.child.wait()?;
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(Error::Refused("OMP wrapper did not exit"));
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

impl Drop for Group {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

fn stop_ladder(mut signal: impl FnMut(i32) -> Result<bool>) -> Result<()> {
    // Keep the wrapper's identity alive throughout TERM/KILL, even if Bun already exited on
    // stdin EOF. An early return would leave the wrapper unsignalled.
    std::thread::sleep(Duration::from_millis(50));
    let term = signal(identity::TERM);
    std::thread::sleep(Duration::from_millis(50));
    let killed = signal(identity::KILL);
    term?;
    killed?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn supervisor_keeps_identity_when_child_ignores_term() {
        use std::io::BufRead;
        let mut command = command();
        command
            .args([
                "/bin/sh",
                "-c",
                "trap '' TERM; printf '%s\\n' \"$$\"; while :; do /bin/sleep 1; done",
            ])
            .env_clear()
            .stderr(Stdio::null());
        let mut group = spawn(&mut command, b"").unwrap();
        let mut line = String::new();
        io::BufReader::new(group.child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let child_pid: u32 = line.trim().parse().unwrap();
        // Read while the wrapper is still its parent, so this is the test's own process.
        let child = identity::read_identity(child_pid).unwrap().unwrap();
        assert_eq!(child.group, group.identity.group);
        assert!(identity::signal_process(&group.identity, identity::TERM).unwrap());
        std::thread::sleep(Duration::from_millis(30));
        assert_eq!(
            identity::read_identity(group.identity.pid).unwrap(),
            Some(group.identity.clone())
        );
        let authority = group.child.process();
        group.stop().unwrap();
        let journal = authority.journal();
        // The wrapper shares the module's group, so the stop signalled only the wrapper; its
        // TERM-immune child is left for the module's containment, and the test ends it here.
        let left = identity::read_identity(child_pid).unwrap();
        if left.is_some() {
            identity::signal_process(&child, identity::KILL).unwrap();
        }
        assert_eq!(
            journal.last(),
            Some(&identity::ProcessEvent::Reaped),
            "the stop must end with the reap: {journal:?}"
        );
        assert!(
            journal[..journal.len() - 1]
                .iter()
                .all(|event| matches!(event, identity::ProcessEvent::Signalled(_))),
            "every signal must come before the reap: {journal:?}"
        );
        assert_eq!(
            left,
            Some(child),
            "the stop signalled a child in the module's group"
        );
        assert!(identity::read_identity(group.identity.pid)
            .unwrap()
            .is_none());
    }

    #[test]
    fn stop_always_kills_after_term() {
        let mut seen = Vec::new();
        stop_ladder(|signal| {
            seen.push(signal);
            Ok(true)
        })
        .unwrap();
        assert_eq!(seen, [identity::TERM, identity::KILL]);
        seen.clear();
        assert!(stop_ladder(|signal| {
            seen.push(signal);
            Err(Error::Refused("signal error"))
        })
        .is_err());
        assert_eq!(seen, [identity::TERM, identity::KILL]);
    }
}
