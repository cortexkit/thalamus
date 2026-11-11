//! macOS process observations for the daemon rig. `ps` only observes; every signal
//! still goes through the pid/start-time identity checks shared with production.

use super::*;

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

pub(super) fn pis(
    name: &str,
    module_exe: &Path,
    pin: Option<&Path>,
    expected: Option<&ProcessIdentity>,
) -> Vec<u32> {
    let output = Command::new("/bin/ps")
        .args(["eww", "-axo", "pid=,command="])
        .output()
        .expect("ps head environment");
    assert!(output.status.success(), "ps: {:?}", output.status);
    let marker = format!("THALAMUS_MANAGED_HEAD={name}");
    // Host-parent keeper processes inherit the host's marker but execute the recorded
    // build pin, not Pi. Exclude those images without hiding another genuine Pi.
    let mut helpers = processes_running(module_exe);
    if let Some(pin) = pin {
        helpers.extend(processes_running(pin));
    }
    let marker_pids: Vec<u32> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| {
            if !line.split_whitespace().any(|field| field == marker) {
                return None;
            }
            let pid = line.split_whitespace().next()?.parse().ok()?;
            read_identity(pid).ok()??;
            Some(pid)
        })
        .collect();
    let pis: Vec<u32> = marker_pids
        .iter()
        .copied()
        .filter(|pid| !helpers.iter().any(|(identity, _)| identity.pid == *pid))
        .collect();
    static SNAPSHOT: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    if std::env::var_os("THALAMUS_S23_PI_TRACE").is_some()
        && !SNAPSHOT.swap(true, std::sync::atomic::Ordering::SeqCst)
    {
        let kernel = expected.map(|identity| {
            Command::new("/bin/ps")
                .args([
                    "-ww",
                    "-p",
                    &identity.pid.to_string(),
                    "-o",
                    "pid=,ppid=,state=,comm=",
                ])
                .output()
                .unwrap()
        });
        // Print only the matched marker's presence, never process environments or tokens.
        eprintln!(
            "PI_SNAPSHOT {}",
            json!({"head":name,"module":module_exe,"pin":pin,
            "expected":expected,"identity":expected.map(|p|format!("{:?}",read_identity(p.pid))),
            "kernel":kernel.map(|o|String::from_utf8_lossy(&o.stdout).into_owned()),
            "marker_pids":marker_pids,"excluded_images":helpers,"counted":pis})
        );
    }
    pis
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
