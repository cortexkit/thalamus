//! The stop report a supervisor writes before each signal of its stop ladder.
//!
//! The host stays in the module's process group, so its stop signals its own PID and nothing
//! else. Whatever the host started itself (a tool, a shell, a group of its own) is not signalled
//! by that stop and keeps running until the daemon ends the module's containment. Those
//! processes are only reported: before SIGTERM, and again before SIGKILL, while the host is
//! still their parent, the supervisor lists every direct child of the host with its identity and
//! whether it leads a process group of its own. Tests read the report to prove a stop signalled
//! none of them; an operator reads it to find what a stopped host left running.
//!
//! The file is rewritten whole each time, under a temporary name renamed into place, so a
//! reader sees either the report before this phase or the one after it. Its shape:
//! `{"version":1,"host":{"pid":N},"phases":[{"phase":"before_sigterm","children":[...]}, ...]}`,
//! each child `{"pid":N,"start":"...","group":N,"uid":N,"leads_group":bool}`. `start` and
//! `group` read as `process_identity::ProcessIdentity` reads them, so a test compares them with
//! an identity it read itself.

use std::io::{self, Write};
use std::path::Path;

/// One direct child of the host, as the kernel describes it at the moment of the scan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Child {
    pub(crate) pid: libc::pid_t,
    pub(crate) start: String,
    pub(crate) group: libc::pid_t,
    pub(crate) uid: u32,
}

/// The report so far: one entry per phase already written.
pub(crate) struct Report {
    host: libc::pid_t,
    phases: Vec<(&'static str, Vec<Child>)>,
}

impl Report {
    pub(crate) fn new(host: libc::pid_t) -> Self {
        Self {
            host,
            phases: Vec::new(),
        }
    }

    /// Scan the host's direct children and rewrite the report at `path` with this phase
    /// added. A scan or write that fails is logged to stderr and otherwise ignored: the
    /// report must never hold up the stop it describes.
    pub(crate) fn record(&mut self, path: &Path, phase: &'static str) {
        let children = direct_children(self.host).unwrap_or_else(|error| {
            log_line!("host_supervisor_stop_report_scan_failed: {error}");
            Vec::new()
        });
        self.phases.push((phase, children));
        if let Err(error) = write_atomically(path, self.render().as_bytes()) {
            log_line!("host_supervisor_stop_report_write_failed: {error}");
        }
    }

    fn render(&self) -> String {
        let mut text = format!(
            "{{\"version\":1,\"host\":{{\"pid\":{}}},\"phases\":[",
            self.host
        );
        for (index, (phase, children)) in self.phases.iter().enumerate() {
            if index > 0 {
                text.push(',');
            }
            text.push_str(&format!("{{\"phase\":\"{phase}\",\"children\":["));
            for (index, child) in children.iter().enumerate() {
                if index > 0 {
                    text.push(',');
                }
                text.push_str(&format!(
                    "{{\"pid\":{},\"start\":\"{}\",\"group\":{},\"uid\":{},\"leads_group\":{}}}",
                    child.pid,
                    escape(&child.start),
                    child.group,
                    child.uid,
                    child.group == child.pid
                ));
            }
            text.push_str("]}");
        }
        text.push_str("]}\n");
        text
    }
}

/// A start stamp is digits, hyphens, hexadecimal and one colon, but the report is JSON all
/// the same, so anything a string can't hold as it is gets escaped.
fn escape(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for c in value.chars() {
        match c {
            '"' => escaped.push_str("\\\""),
            '\\' => escaped.push_str("\\\\"),
            c if (c as u32) < 0x20 => escaped.push_str(&format!("\\u{:04x}", c as u32)),
            c => escaped.push(c),
        }
    }
    escaped
}

/// Write `bytes` under a partial name with mode `0600`, then rename it into place.
fn write_atomically(path: &Path, bytes: &[u8]) -> io::Result<()> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let name = path
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "stop report path"))?;
    let partial = path.with_file_name(format!(
        ".{}.{}.partial",
        name.to_string_lossy(),
        std::process::id()
    ));
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&partial)?;
    file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&partial, path)
}

/// Every live direct child of `parent`, with the identity fields the report names. A child
/// that exits or can't be read during the scan is left out: it is no longer the host's.
pub(crate) fn direct_children(parent: libc::pid_t) -> io::Result<Vec<Child>> {
    let mut children = Vec::new();
    for pid in candidates(parent)? {
        if let Some((child, child_parent)) = read_child(pid) {
            if child_parent == parent {
                children.push(child);
            }
        }
    }
    children.sort_by_key(|child| child.pid);
    Ok(children)
}

#[cfg(target_os = "linux")]
fn candidates(_parent: libc::pid_t) -> io::Result<Vec<libc::pid_t>> {
    let mut pids = Vec::new();
    for entry in std::fs::read_dir("/proc")? {
        if let Some(pid) = entry?
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<libc::pid_t>().ok())
        {
            pids.push(pid);
        }
    }
    Ok(pids)
}

#[cfg(target_os = "macos")]
fn candidates(parent: libc::pid_t) -> io::Result<Vec<libc::pid_t>> {
    // Headroom, so children forked between the count and the read still fit; each candidate
    // is read again and its parent checked.
    let mut buffer: Vec<libc::pid_t> = vec![0; 4096];
    let bytes = (buffer.len() * std::mem::size_of::<libc::pid_t>()) as i32;
    let read = unsafe { libc::proc_listchildpids(parent, buffer.as_mut_ptr().cast(), bytes) };
    if read < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(buffer.into_iter().filter(|pid| *pid > 1).collect())
}

/// A live process's identity and its parent PID; `None` when it is gone, a zombie, or can't
/// be read.
#[cfg(target_os = "linux")]
fn read_child(pid: libc::pid_t) -> Option<(Child, libc::pid_t)> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let fields: Vec<&str> = stat.rsplit_once(") ")?.1.split_whitespace().collect();
    if matches!(fields.first(), Some(&"Z") | Some(&"X")) {
        return None;
    }
    let parent = fields.get(1)?.parse().ok()?;
    let group = fields.get(2)?.parse().ok()?;
    let ticks = fields.get(19)?;
    let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let uid = status
        .lines()
        .find_map(|line| line.strip_prefix("Uid:"))
        .and_then(|ids| ids.split_whitespace().nth(1))
        .and_then(|id| id.parse().ok())?;
    Some((
        Child {
            pid,
            start: format!("{}:{ticks}", boot.trim()),
            group,
            uid,
        },
        parent,
    ))
}

#[cfg(target_os = "macos")]
fn read_child(pid: libc::pid_t) -> Option<(Child, libc::pid_t)> {
    let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<libc::proc_bsdinfo>();
    let read = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTBSDINFO,
            0,
            (&mut info as *mut libc::proc_bsdinfo).cast(),
            size as i32,
        )
    };
    if read as usize != size || info.pbi_pid as libc::pid_t != pid || info.pbi_status == libc::SZOMB
    {
        return None;
    }
    Some((
        Child {
            pid,
            start: format!("{}:{}", info.pbi_start_tvsec, info.pbi_start_tvusec),
            group: info.pbi_pgid as libc::pid_t,
            uid: info.pbi_uid,
        },
        info.pbi_ppid as libc::pid_t,
    ))
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[test]
    fn a_stop_report_is_private_even_if_its_partial_was_not() {
        use std::os::unix::fs::PermissionsExt;

        let dir = crate::pin::tests::scratch("stop-report-mode");
        let path = dir.join("stop-report.json");
        let partial = dir.join(format!(".stop-report.json.{}.partial", std::process::id()));
        std::fs::write(&partial, b"leftover").unwrap();
        std::fs::set_permissions(&partial, std::fs::Permissions::from_mode(0o644)).unwrap();

        write_atomically(&path, Report::new(1).render().as_bytes()).unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        std::fs::remove_dir_all(&dir).unwrap();
        assert_eq!(mode & 0o7777, 0o600);
    }

    /// The report names a child of ours, as `/proc` reads it, and marks whether it leads its
    /// own group; each phase is kept when the next is written.
    #[test]
    fn a_report_lists_each_direct_child_per_phase() {
        let dir = std::env::temp_dir().join(format!(
            "stop-report-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let mut sleeper = std::process::Command::new("/bin/sleep")
            .arg("30")
            .spawn()
            .unwrap();
        let me = std::process::id() as libc::pid_t;
        let path = dir.join("stop-report.json");
        let mut report = Report::new(me);
        report.record(&path, "before_sigterm");
        report.record(&path, "before_sigkill");
        let text = std::fs::read_to_string(&path).unwrap();
        let _ = sleeper.kill();
        let _ = sleeper.wait();
        assert!(text.starts_with(&format!(
            "{{\"version\":1,\"host\":{{\"pid\":{me}}},\"phases\":[{{\"phase\":\"before_sigterm\""
        )));
        assert!(text.contains("\"phase\":\"before_sigkill\""), "{text}");
        let entry = format!("{{\"pid\":{},", sleeper.id());
        assert_eq!(text.matches(&entry).count(), 2, "{text}");
        // The sleeper stayed in this process's group, so it leads none of its own.
        assert!(text.contains(&format!("{{\"pid\":{},\"start\":\"", sleeper.id())));
        let after = text.split(&entry).nth(1).unwrap();
        assert!(
            after
                .split('}')
                .next()
                .unwrap()
                .ends_with("\"leads_group\":false"),
            "{text}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
