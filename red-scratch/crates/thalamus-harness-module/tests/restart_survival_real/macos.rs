//! macOS process observations for the daemon rig. `ps` only observes; every signal
//! still goes through the pid/start-time identity checks shared with production.

use super::*;
use std::os::unix::fs::MetadataExt;

#[path = "pi_census.rs"]
mod pi_census;

pub(super) fn processes_running(exe: &Path) -> Vec<(ProcessIdentity, u32)> {
    let executable = std::fs::metadata(exe).expect("the rig's private module executable");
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
            // The module starts its helper processes (the ones that keep a host running
            // across a module restart) from a pinned hard link to its executable, not
            // from its bin path, so their command path differs from `exe`. Comparing
            // the file's device and inode counts those hard-link aliases as the module's
            // own, without admitting another rig's separate copy of the same build.
            let actual = std::fs::metadata(command.trim()).ok()?;
            if (actual.dev(), actual.ino()) != (executable.dev(), executable.ino()) {
                return None;
            }
            let identity = read_identity(pid).ok()??;
            Some((identity, parent))
        })
        .collect()
}

#[test]
fn executable_census_child() {
    if std::env::var_os("THALAMUS_CENSUS_CHILD").is_none() {
        return;
    }
    let mut stdin = std::io::stdin().lock();
    let mut ready = [0; 6];
    std::io::Read::read_exact(&mut stdin, &mut ready).unwrap();
    assert_eq!(&ready, b"ready\n");
    let mut stdout = std::io::stdout().lock();
    std::io::Write::write_all(&mut stdout, b"CENSUS_READY\n").unwrap();
    std::io::Write::flush(&mut stdout).unwrap();
    let mut end = [0];
    assert_eq!(std::io::Read::read(&mut stdin, &mut end).unwrap(), 0);
}

#[test]
fn an_executable_census_includes_its_pin_but_not_another_rigs_copy() {
    let root = std::fs::canonicalize(scratch::scratch("macos-module-census")).unwrap();
    let executable = root.join("module with spaces");
    let pin = root.join("pinned module");
    let foreign = root.join("another rig");
    // Use our own test binary: macOS can kill copied cat or sleep executables
    // before they run, so they cannot reliably stand in for the module.
    std::fs::copy(std::env::current_exe().unwrap(), &executable).unwrap();
    std::fs::hard_link(&executable, &pin).unwrap();
    std::fs::copy(&executable, &foreign).unwrap();
    let children = [&executable, &pin, &foreign].map(|program| {
        let mut command = Command::new(program);
        command
            .args(["--exact", "macos::executable_census_child", "--nocapture"])
            .env("THALAMUS_CENSUS_CHILD", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        let mut child = FixtureChild(
            thalamus_harness::process_identity::OwnedChild::spawn(&mut command).unwrap(),
        );
        // A child shows its own executable only after replacing the test's image.
        // Wait for its ready reply so the census observes the copied executable,
        // not a child still starting up after spawn returned.
        std::io::Write::write_all(child.0.stdin.as_mut().unwrap(), b"ready\n").unwrap();
        let mut stdout = std::io::BufReader::new(child.0.stdout.take().unwrap());
        loop {
            let mut line = String::new();
            assert_ne!(
                std::io::BufRead::read_line(&mut stdout, &mut line).unwrap(),
                0,
                "census child exited before readiness: {:?}",
                child.0.try_wait()
            );
            if line.ends_with("CENSUS_READY\n") {
                break;
            }
        }
        child
    });
    let mut expected: Vec<_> = children[..2]
        .iter()
        .map(|child| (child.0.process().identity().clone(), std::process::id()))
        .collect();
    expected.sort_by_key(|(identity, _)| identity.pid);
    let mut observed = processes_running(&executable);
    observed.sort_by_key(|(identity, _)| identity.pid);
    assert_eq!(
        observed, expected,
        "the private executable's full process set"
    );
    assert_eq!(
        read_identity(children[2].0.process().identity().pid)
            .unwrap()
            .as_ref(),
        Some(children[2].0.process().identity()),
        "the foreign copy must be alive but absent from the census"
    );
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
