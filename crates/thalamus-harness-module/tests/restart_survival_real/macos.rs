//! macOS process observations for the daemon rig. `ps` only observes; every signal
//! still goes through the pid/start-time identity checks shared with production.

use super::*;

#[path = "pi_census.rs"]
mod pi_census;

pub(super) fn processes_running(exe: &Path) -> Vec<(ProcessIdentity, u32)> {
    let output = Command::new("/bin/ps")
        .args(["-ww", "-axo", "pid=,ppid=,comm="])
        .output()
        .expect("ps process inventory");
    assert!(output.status.success(), "ps: {:?}", output.status);
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| {
            // ps aligns numeric columns with multiple spaces. Read the remaining fields
            // independently so that the executable path may itself contain spaces.
            let line = line.trim_start();
            let (pid, rest) = line.split_once(char::is_whitespace)?;
            let pid = pid.parse().ok()?;
            let rest = rest.trim_start();
            let (parent, command) = rest.split_once(char::is_whitespace)?;
            let parent = parent.parse().ok()?;
            if Path::new(command.trim()) != exe {
                return None;
            }
            let identity = read_identity(pid).ok()??;
            Some((identity, parent))
        })
        .collect()
}

/// Kill and reap only a fixture's own child, including when an assertion unwinds.
pub(super) struct FixtureChild(pub(super) thalamus_harness::process_identity::OwnedChild);

impl Drop for FixtureChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub(super) fn keep_group_parented(group: u32) -> FixtureChild {
    let group = i32::try_from(group).unwrap();
    assert!(group > 1);
    let mut command = Command::new("/bin/sleep");
    command
        .arg("120")
        .env_clear()
        .current_dir("/")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    std::os::unix::process::CommandExt::process_group(&mut command, group);
    let member =
        FixtureChild(thalamus_harness::process_identity::OwnedChild::spawn(&mut command).unwrap());
    let identity = member.0.process().identity().clone();
    assert_eq!(identity.group, u32::try_from(group).unwrap());
    let pid = i32::try_from(identity.pid).unwrap();
    // SAFETY: getsid only observes session IDs for this process and its own live child.
    let (parent_session, child_session) = unsafe { (libc::getsid(0), libc::getsid(pid)) };
    assert!(parent_session > 0);
    assert_eq!(
        parent_session, child_session,
        "the sentinel's parent must share its session"
    );
    member
}

pub(super) fn process_state(pid: u32) -> Option<char> {
    let output = Command::new("/bin/ps")
        .args(["-o", "state=", "-p", &pid.to_string()])
        .output()
        .ok()?;
    String::from_utf8_lossy(&output.stdout)
        .trim()
        .chars()
        .next()
}
