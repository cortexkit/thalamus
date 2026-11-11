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

pub(super) fn pis(name: &str, module_exe: &Path) -> Vec<u32> {
    let output = Command::new("/bin/ps")
        .args(["eww", "-axo", "pid=,command="])
        .output()
        .expect("ps head environment");
    assert!(output.status.success(), "ps: {:?}", output.status);
    let marker = format!("THALAMUS_MANAGED_HEAD={name}");
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| {
            if !line.split_whitespace().any(|field| field == marker) {
                return None;
            }
            let pid = line.split_whitespace().next()?.parse().ok()?;
            if processes_running(module_exe)
                .iter()
                .any(|(identity, _)| identity.pid == pid)
            {
                return None;
            }
            read_identity(pid).ok()??;
            Some(pid)
        })
        .collect()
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
