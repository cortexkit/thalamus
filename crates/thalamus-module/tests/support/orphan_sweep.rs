//! Startup sweep for daemons and gateways left behind by killed runs of this harness.
//!
//! Each test starts a real `ck-subc` daemon in its own process group, and the daemon
//! supervises a `ck-thalamus` gateway. `RealDaemon`'s `Drop` kills that group, so an
//! ordinary finish leaves nothing. A harness killed outright (a nextest timeout, Ctrl-C,
//! SIGKILL) never runs `Drop`: the daemon survives, reparented, and keeps its gateway
//! alive, respawning it if only the gateway dies. Cleanup that runs at exit cannot cover
//! being killed; the next start is the only point that always arrives. An orphan matters
//! beyond the process: it holds loopback ports, a SQLite lease and open files under a
//! directory an operator may be about to reclaim.

use std::{
    collections::HashSet,
    fs,
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime},
};

#[cfg(target_os = "macos")]
use std::collections::HashMap;

/// One process that the sweep signalled, with the listing line that condemned it.
pub struct Reaped {
    pub pid: u32,
    pub line: String,
}

/// One row of the process listing: `pid command-line environment`.
pub struct Listed {
    pub pid: u32,
    /// The command line followed by the environment, exactly as `ps -E` prints it.
    /// Empty when the kernel denies access; retaining the pid still protects its run.
    pub command: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Daemon,
    Gateway,
}

/// Kill the daemons and gateways that earlier, killed runs of this harness left behind.
///
/// A process qualifies only if it lies under `runs_root` -- a daemon by its
/// `XDG_DATA_HOME` or `XDG_RUNTIME_DIR`, a gateway by its `--subc` path -- AND the test
/// process that created its run directory is no longer running. The first condition
/// is the boundary against everything that is not this harness: the production daemon
/// and gateway, and other repositories' test daemons built from the same `ck-subc`
/// sources, all live elsewhere. The second protects runs that are still in progress:
/// nextest runs each test in its own process, concurrently, so a sweep at one test's
/// start sees other tests' live daemons under the same root.
///
/// Daemons are killed first. The daemon is what keeps a gateway alive and respawns it,
/// so a gateway killed while its daemon lives simply comes back. Once the daemon is gone
/// the gateway sees its control connection close and exits by itself; the sweep then
/// lists again for a bounded time and kills any matching gateway still standing, which
/// covers a gateway orphaned on its own and one that has not yet noticed.
///
/// Returns what was signalled. Any failure to list processes ends the sweep quietly: a
/// missed sweep costs one stale process that the next run will find, while refusing to
/// start costs every test in the file.
pub fn sweep(runs_root: &Path) -> Vec<Reaped> {
    const GATEWAY_WINDOW: Duration = Duration::from_secs(5);
    let mut reaped = Vec::new();
    let Some(marker) = runs_root.to_str().map(|root| root.trim_end_matches('/')) else {
        return reaped;
    };
    let Some(listing) = process_listing(runs_root) else {
        return reaped;
    };
    let found = orphans(&listing, marker);
    if found.is_empty() {
        return reaped;
    }
    for (process, kind) in &found {
        if *kind == Kind::Daemon {
            kill(process, &mut reaped);
        }
    }
    let deadline = Instant::now() + GATEWAY_WINDOW;
    while let Some(listing) = process_listing(runs_root) {
        let left = orphans(&listing, marker);
        if left.is_empty() {
            break;
        }
        for (process, _) in &left {
            kill(process, &mut reaped);
        }
        if Instant::now() >= deadline {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    reaped
}

const MIN_FINISHED_RUN_AGE: Duration = Duration::from_secs(60 * 60);
// Keep twenty recent runs: that is a useful tail of failed-run evidence for diagnosis,
// while still putting a fixed bound on durable test data.
const KEEP_RECENT_FINISHED_RUNS: usize = 20;

/// Remove old evidence directories after confirming that neither their owner nor any
/// process using the directory is still alive. Failure to inspect or remove an entry is
/// reported and leaves that evidence in place; pruning must never fail a test run.
pub fn prune_finished_runs(runs_root: &Path) {
    let Some(listing) = process_listing(runs_root) else {
        eprintln!("real-daemon run pruning skipped: process listing was unavailable");
        return;
    };
    let processes = parse_listing(&listing);
    let current_uid = current_uid();
    #[cfg(target_os = "linux")]
    prune_finished_runs_with_processes(
        runs_root,
        &processes,
        current_uid,
        process_uid,
        process_cwd,
    );
    #[cfg(target_os = "macos")]
    {
        let Some(uid_listing) = thalamus_test_procinfo::process_uids() else {
            return;
        };
        let uid_for_pid = |pid| process_uid(pid, &uid_listing);
        let cwd_for_pid = |pid| process_cwd(pid, &uid_listing);
        prune_finished_runs_with_processes(
            runs_root,
            &processes,
            current_uid,
            uid_for_pid,
            cwd_for_pid,
        );
    }
}

struct ProcessDetails {
    pid: u32,
    uid: Result<Option<u32>, ()>,
    cwd: Result<Option<PathBuf>, ()>,
    command_unavailable: bool,
}

fn prune_finished_runs_with_processes(
    runs_root: &Path,
    processes: &[Listed],
    current_uid: u32,
    uid_for_pid: impl Fn(u32) -> Result<Option<u32>, ()>,
    cwd_for_pid: impl Fn(u32) -> Result<Option<PathBuf>, ()>,
) {
    match fs::symlink_metadata(runs_root) {
        Ok(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => {}
        Ok(_) => {
            eprintln!(
                "real-daemon run pruning skipped: runs root is not a real directory: {}",
                runs_root.display()
            );
            return;
        }
        Err(error) => {
            eprintln!(
                "real-daemon run pruning skipped: cannot inspect {}: {error}",
                runs_root.display()
            );
            return;
        }
    }

    let live_pids: HashSet<u32> = processes.iter().map(|process| process.pid).collect();
    let entries = match fs::read_dir(runs_root) {
        Ok(entries) => entries,
        Err(error) => {
            eprintln!(
                "real-daemon run pruning skipped: cannot read {}: {error}",
                runs_root.display()
            );
            return;
        }
    };
    let now = SystemTime::now();
    let mut finished = Vec::new();
    let mut process_details: Option<Vec<ProcessDetails>> = None;

    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                eprintln!("real-daemon run pruning skipped an unreadable entry: {error}");
                continue;
            }
        };
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        let Some(owner) = run_owner_from_name(&name) else {
            continue;
        };
        let path = entry.path();
        let metadata = match fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) => {
                eprintln!(
                    "real-daemon run pruning skipped {}: cannot inspect it: {error}",
                    path.display()
                );
                continue;
            }
        };
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            continue;
        }
        let modified = match metadata.modified() {
            Ok(modified) => modified,
            Err(error) => {
                eprintln!(
                    "real-daemon run pruning skipped {}: cannot read its modification time: {error}",
                    path.display()
                );
                continue;
            }
        };
        if now
            .duration_since(modified)
            .map_or(true, |age| age < MIN_FINISHED_RUN_AGE)
        {
            continue;
        }
        if live_pids.contains(&owner) {
            continue;
        }
        if processes
            .iter()
            .any(|process| command_mentions_path(&process.command, &path))
        {
            continue;
        }

        let process_details = process_details.get_or_insert_with(|| {
            processes
                .iter()
                .map(|process| {
                    let uid = uid_for_pid(process.pid);
                    let cwd = match uid {
                        Ok(Some(uid)) if uid == current_uid => cwd_for_pid(process.pid),
                        Ok(_) => Ok(None),
                        Err(()) => Err(()),
                    };
                    ProcessDetails {
                        pid: process.pid,
                        uid,
                        cwd,
                        command_unavailable: process.command.is_empty(),
                    }
                })
                .collect::<Vec<_>>()
        });
        let mut process_is_using_run = false;
        let mut process_details_unknown: Option<(u32, &str)> = None;
        for details in process_details.iter() {
            match &details.uid {
                Ok(None) => continue,
                Err(()) => {
                    process_details_unknown = Some((details.pid, "uid"));
                    break;
                }
                // A harness run is always this user's process, so other users' cwd
                // cannot keep its evidence alive.
                Ok(Some(uid)) if *uid != current_uid => continue,
                Ok(Some(_)) => match &details.cwd {
                    Ok(None) => continue,
                    Err(()) => {
                        process_details_unknown = Some((details.pid, "cwd"));
                        break;
                    }
                    Ok(Some(cwd)) if cwd.starts_with(&path) => {
                        process_is_using_run = true;
                        break;
                    }
                    Ok(Some(_)) if details.command_unavailable => {
                        process_details_unknown = Some((details.pid, "command line"));
                        break;
                    }
                    Ok(Some(_)) => {}
                },
            }
        }
        if process_is_using_run {
            continue;
        }
        if let Some((pid, unavailable)) = process_details_unknown {
            eprintln!(
                "real-daemon run pruning kept {}: current-user process {pid} {unavailable} could not be inspected",
                path.display()
            );
            continue;
        }
        finished.push((modified, path));
    }

    finished.sort_by(|(left_time, left_path), (right_time, right_path)| {
        right_time
            .cmp(left_time)
            .then_with(|| right_path.cmp(left_path))
    });
    for (_, path) in finished.into_iter().skip(KEEP_RECENT_FINISHED_RUNS) {
        // Recheck immediately before removal so a swapped symlink is never handed to
        // remove_dir_all. That API is used only for a real directory directly under root.
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => {}
            Ok(_) => continue,
            Err(error) => {
                eprintln!(
                    "real-daemon run pruning skipped {}: cannot inspect it before removal: {error}",
                    path.display()
                );
                continue;
            }
        }
        match fs::remove_dir_all(&path) {
            Ok(()) => eprintln!("pruned old real-daemon run evidence at {}", path.display()),
            Err(error) => eprintln!(
                "failed to prune old real-daemon run evidence at {}: {error}",
                path.display()
            ),
        }
    }
}

fn command_mentions_path(command: &str, path: &Path) -> bool {
    let Some(path) = path.to_str() else {
        return false;
    };
    command.match_indices(path).any(|(start, _)| {
        let end = start + path.len();
        let before = command[..start].chars().next_back();
        let after = command[end..].chars().next();
        let boundary = |ch: Option<char>| {
            ch.is_none_or(|ch| ch.is_whitespace() || matches!(ch, '=' | '\'' | '"'))
        };
        boundary(before)
            && after.is_none_or(|ch| ch.is_whitespace() || matches!(ch, '/' | '\'' | '"'))
    })
}

// Signals the process directly. Spawning `/bin/kill` would put a subprocess launch in
// front of the first test, and on macOS a launch can stall for tens of seconds.
#[allow(unsafe_code)]
fn kill(process: &Listed, reaped: &mut Vec<Reaped>) {
    let Ok(pid) = libc::pid_t::try_from(process.pid) else {
        return;
    };
    // SAFETY: kill(2) takes plain integers and touches no memory of this process. A pid
    // that has already exited fails with ESRCH, which leaves nothing to reap.
    let _ = unsafe { libc::kill(pid, libc::SIGKILL) };
    reaped.push(Reaped {
        pid: process.pid,
        line: process.command.clone(),
    });
}

/// Every orphan of this harness in `listing`, with what kind of process it is.
///
/// Pure over the listing text so the whole decision -- which processes are this
/// harness's and which of those are orphans -- can be tested against realistic lines.
pub fn orphans(listing: &str, runs_root: &str) -> Vec<(Listed, Kind)> {
    let processes = parse_listing(listing);
    let running: HashSet<u32> = processes.iter().map(|p| p.pid).collect();
    processes
        .into_iter()
        .filter_map(|process| {
            let (owner, kind) = daemon_run_owner(&process.command, runs_root)
                .map(|owner| (owner, Kind::Daemon))
                .or_else(|| {
                    gateway_run_owner(&process.command, runs_root)
                        .map(|owner| (owner, Kind::Gateway))
                })?;
            // The harness that created this run is still going, so the run is live.
            // A reused pid can make a dead harness look alive; that only postpones
            // reaping its daemon, never kills a live one.
            if running.contains(&owner) {
                return None;
            }
            Some((process, kind))
        })
        .collect()
}

/// Parse the newline-delimited process listing, skipping any line that does not fit.
pub fn parse_listing(listing: &str) -> Vec<Listed> {
    listing
        .lines()
        .filter_map(|line| {
            let (pid, command) = line.trim_start().split_once(char::is_whitespace)?;
            Some(Listed {
                pid: pid.parse().ok()?,
                command: command.trim_start().to_string(),
            })
        })
        .collect()
}

/// The test process a `ckdev-subc` daemon belongs to, if it is a daemon of this harness.
///
/// A daemon's command line carries no path, so it is recognised by its environment:
/// the harness points `XDG_DATA_HOME` and `XDG_RUNTIME_DIR` into the run directory. The
/// production daemon's data home is `~/.local/share/cortexkit` and its runtime directory
/// `~/.local/share/cortexkit/run`, neither under the runs root. The binary path decides
/// nothing: another repository's tests can run a `ckdev-subc` built from the same sources.
///
/// This predicate and [`gateway_run_owner`] are the safety boundary: everything they
/// accept is killed unless its owner is still alive above it.
pub fn daemon_run_owner(command: &str, runs_root: &str) -> Option<u32> {
    if program_name(command) != Some("ckdev-subc") {
        return None;
    }
    ["XDG_DATA_HOME", "XDG_RUNTIME_DIR"]
        .iter()
        .find_map(|key| run_owner_after(command, &format!(" {key}={runs_root}/")))
}

/// The test process a `ckdev-thalamus` gateway belongs to, if it is a gateway of this
/// harness.
///
/// Matched by both the development binary name and the `--subc` path, which names
/// one connection file inside this harness's run directory.
pub fn gateway_run_owner(command: &str, runs_root: &str) -> Option<u32> {
    if program_name(command) != Some("ckdev-thalamus") {
        return None;
    }
    run_owner_after(command, &format!(" --subc {runs_root}/"))
}

/// The file name of the program a command line runs.
fn program_name(command: &str) -> Option<&str> {
    command.split_whitespace().next()?.rsplit('/').next()
}

/// The owner pid named by the run directory that immediately follows `marker`.
///
/// Run directories are named `<label>-<owner pid>-<nanos>-<counter>`. The fields are
/// read from the right because a label may itself contain dashes, and a name that does
/// not fit yields no owner, so nothing is killed on a guess.
fn run_owner_after(command: &str, marker: &str) -> Option<u32> {
    let start = command.find(marker)? + marker.len();
    let run_dir = command[start..].split(['/', ' ']).next()?;
    run_owner_from_name(run_dir)
}

fn run_owner_from_name(run_dir: &str) -> Option<u32> {
    let mut fields = run_dir.rsplitn(4, '-');
    fields.next()?.parse::<u64>().ok()?;
    fields.next()?.parse::<u128>().ok()?;
    let owner = fields.next()?.parse::<u32>().ok()?;
    fields.next().filter(|label| !label.is_empty())?;
    Some(owner)
}

#[allow(unsafe_code)]
fn current_uid() -> u32 {
    // SAFETY: geteuid reads the calling process's effective uid and takes no pointers.
    unsafe { libc::geteuid() }
}

#[cfg(target_os = "linux")]
fn process_uid(pid: u32) -> Result<Option<u32>, ()> {
    let process = PathBuf::from(format!("/proc/{pid}"));
    let status = match fs::read_to_string(process.join("status")) {
        Ok(status) => status,
        Err(_) if !process.exists() => return Ok(None),
        Err(_) => return Err(()),
    };
    status
        .lines()
        .find_map(|line| line.strip_prefix("Uid:"))
        .and_then(|uids| uids.split_whitespace().nth(1))
        .and_then(|uid| uid.parse::<u32>().ok())
        .map(Some)
        .ok_or(())
}

#[cfg(target_os = "macos")]
fn process_uid(pid: u32, uids: &HashMap<u32, u32>) -> Result<Option<u32>, ()> {
    Ok(uids.get(&pid).copied())
}

/// Read a process's cwd without launching a subprocess for every run directory.
#[cfg(target_os = "linux")]
fn process_cwd(pid: u32) -> Result<Option<PathBuf>, ()> {
    let process = PathBuf::from(format!("/proc/{pid}"));
    let cwd = process.join("cwd");
    match fs::read_link(&cwd) {
        Ok(path) => Ok(Some(path)),
        Err(_) if !process.exists() => Ok(None),
        Err(_) => Err(()),
    }
}

/// Query cwd through libproc, which reports the path for the target process without
/// spawning a tool such as `lsof` in front of the first test.
#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
fn process_cwd(pid: u32, uids: &HashMap<u32, u32>) -> Result<Option<PathBuf>, ()> {
    use std::{ffi::CStr, os::unix::ffi::OsStringExt};

    let Ok(pid) = libc::pid_t::try_from(pid) else {
        return Ok(None);
    };
    let mut info = std::mem::MaybeUninit::<libc::proc_vnodepathinfo>::zeroed();
    let size = std::mem::size_of::<libc::proc_vnodepathinfo>();
    // SAFETY: libproc writes the documented vnode-path structure into this live,
    // correctly sized buffer. A full-sized result is required before reading it.
    let result = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDVNODEPATHINFO,
            0,
            info.as_mut_ptr().cast(),
            size as libc::c_int,
        )
    };
    if result != size as libc::c_int {
        return if uids.contains_key(&(pid as u32)) {
            Err(())
        } else {
            Ok(None)
        };
    }
    // SAFETY: proc_pidinfo returned the exact size of the initialized structure.
    let info = unsafe { info.assume_init() };
    // SAFETY: XNU NUL-terminates `vip_path` in a full proc_vnodepathinfo result.
    let path = unsafe { CStr::from_ptr(info.pvi_cdir.vip_path.as_ptr().cast()) };
    Ok(Some(PathBuf::from(std::ffi::OsString::from_vec(
        path.to_bytes().to_vec(),
    ))))
}

/// The process listing with each process's environment, one `pid command environment`
/// line per process, or `None` if it could not be had.
///
/// On Linux it is read from `/proc`: procps `ps` has no `-E` (it refuses the whole
/// command line as an unsupported SysV option), and `/proc` needs no subprocess at all.
/// The process ID is retained with an empty command when arguments or environment are
/// inaccessible, so the pruning pass can still protect its run by PID or cwd.
#[cfg(target_os = "linux")]
pub fn process_listing(_runs_root: &Path) -> Option<String> {
    let mut listing = String::new();
    for entry in std::fs::read_dir("/proc").ok()?.flatten() {
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|s| s.parse::<u32>().ok())
        else {
            continue;
        };
        // A process can exit, or deny argument access, between the pid scan and these
        // reads. Keep its pid so pruning can still check liveness and cwd.
        let (Ok(cmdline), Ok(environ)) = (
            std::fs::read(entry.path().join("cmdline")),
            std::fs::read(entry.path().join("environ")),
        ) else {
            listing.push_str(&format!("{pid} \n"));
            continue;
        };
        // Both files are NUL-separated. Joined with single spaces, they give the line
        // `ps -E` prints on macOS: the arguments, then the environment.
        let words = |raw: &[u8]| {
            raw.split(|b| *b == 0)
                .filter(|word| !word.is_empty())
                .map(listing_field)
                .collect::<Vec<_>>()
        };
        let mut fields = words(&cmdline);
        if fields.is_empty() {
            listing.push_str(&format!("{pid} \n"));
            continue; // a kernel thread, or a process whose arguments are inaccessible
        }
        fields.extend(words(&environ));
        listing.push_str(&format!("{pid} {}\n", fields.join(" ")));
    }
    Some(listing)
}

/// Keep each process on one listing line even when an argument or environment value
/// contains line breaks. Otherwise parsing can lose late ownership markers or invent PIDs.
fn listing_field(raw: &[u8]) -> String {
    String::from_utf8_lossy(raw)
        .replace('\n', "\\n")
        .replace('\r', "\\r")
}

/// The process listing with each process's environment, or `None` if the kernel
/// cannot supply the pid list or argument-buffer size.
///
/// Querying in-process avoids macOS subprocess-launch stalls before the first test.
/// When process arguments are inaccessible, the pid is still listed with an empty command
/// so the pruning pass can attempt its cwd check and conservatively keep uncertain runs.
#[cfg(target_os = "macos")]
// The test crate denies unsafe code; only the Darwin kernel-query boundary needs FFI.
#[allow(unsafe_code)]
pub fn process_listing(_runs_root: &Path) -> Option<String> {
    let mut arg_max: libc::c_int = 0;
    let mut size = std::mem::size_of_val(&arg_max);
    let mut mib = [libc::CTL_KERN, libc::KERN_ARGMAX];
    // SAFETY: the MIB and output pointers reference live, correctly sized storage;
    // a null new-value pointer makes this a read-only kernel query.
    if unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            mib.len() as _,
            (&mut arg_max as *mut libc::c_int).cast(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    } != 0
        || size != std::mem::size_of_val(&arg_max)
        || arg_max <= 0
    {
        return None;
    }

    // SAFETY: a null buffer with zero size asks libproc for the current pid count.
    let count = unsafe { libc::proc_listallpids(std::ptr::null_mut(), 0) };
    // libproc maps enumeration errors to zero; a successful scan includes our own pid.
    if count <= 0 {
        return None;
    }
    // Leave room for processes born between the size query and the actual scan.
    let mut pids = vec![0 as libc::pid_t; count as usize + 256];
    loop {
        let bytes = pids
            .len()
            .checked_mul(std::mem::size_of::<libc::pid_t>())?
            .try_into()
            .ok()?;
        // SAFETY: the initialized pid buffer is writable for exactly `bytes` bytes.
        let count = unsafe { libc::proc_listallpids(pids.as_mut_ptr().cast(), bytes) };
        if count <= 0 {
            return None;
        }
        if (count as usize) < pids.len() {
            pids.truncate(count as usize);
            break;
        }
        pids.resize(pids.len() * 2, 0);
    }

    let mut listing = String::new();
    let mut buffer = vec![0_u8; arg_max as usize];
    for pid in pids.into_iter().filter(|pid| *pid > 0) {
        let mut mib = [libc::CTL_KERN, libc::KERN_PROCARGS2, pid];
        let mut size = buffer.len();
        // SAFETY: sysctl receives a live MIB and a writable buffer of `size` bytes.
        // It reports the initialized output length through `size`; no pointers escape.
        if unsafe {
            libc::sysctl(
                mib.as_mut_ptr(),
                mib.len() as _,
                buffer.as_mut_ptr().cast(),
                &mut size,
                std::ptr::null_mut(),
                0,
            )
        } != 0
        {
            listing.push_str(&format!("{pid} \n"));
            continue;
        }
        let Some(command) = buffer.get(..size).and_then(parse_procargs) else {
            listing.push_str(&format!("{pid} \n"));
            continue;
        };
        listing.push_str(&format!("{pid} {command}\n"));
    }
    Some(listing)
}

/// Decode KERN_PROCARGS2 without treating the exec path or its padding as argv.
#[cfg(target_os = "macos")]
fn parse_procargs(buffer: &[u8]) -> Option<String> {
    fn word<'a>(rest: &mut &'a [u8]) -> Option<&'a [u8]> {
        let end = rest.iter().position(|byte| *byte == 0)?;
        let value = &rest[..end];
        *rest = &rest[end + 1..];
        Some(value)
    }

    let argc = i32::from_ne_bytes(buffer.get(..4)?.try_into().ok()?);
    if argc <= 0 {
        return None;
    }
    let mut rest = &buffer[4..];
    word(&mut rest)?; // The executable path precedes the NUL-padded argv block.
    let start = rest.iter().position(|byte| *byte != 0)?;
    rest = &rest[start..];
    let mut fields = Vec::new();
    for _ in 0..argc {
        let argument = word(&mut rest)?;
        if !argument.is_empty() {
            fields.push(listing_field(argument));
        }
    }
    // Environment strings follow exactly argc arguments; an empty string ends them.
    while !rest.is_empty() {
        let variable = word(&mut rest)?;
        if variable.is_empty() {
            break;
        }
        fields.push(listing_field(variable));
    }
    Some(fields.join(" "))
}

#[cfg(test)]
mod sweep_tests {
    use super::*;

    #[cfg(target_os = "linux")]
    fn daemon_listing_with_environment(key: &str, value: &str) -> String {
        use std::os::unix::process::CommandExt;
        use std::process::Command;

        struct ChildGuard(std::process::Child);
        impl Drop for ChildGuard {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }

        let owner = std::process::id();
        let data_home = format!("{}/data", run_dir(owner));
        // Sorted keys put the padding or multiline value before XDG_DATA_HOME, so a
        // truncated process row would hide the environment entry that identifies its owner.
        let child = ChildGuard(
            Command::new("/bin/sleep")
                .arg0("ckdev-subc")
                .arg("30")
                .env_clear()
                .env(key, value)
                .env("XDG_DATA_HOME", &data_home)
                .spawn()
                .expect("spawn a daemon-shaped process"),
        );
        let listing = process_listing(Path::new(RUNS_ROOT)).expect("process listing");
        let row = parse_listing(&listing)
            .into_iter()
            .find(|row| row.pid == child.0.id())
            .expect("the listing contains the child pid");
        row.command
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn process_listing_finds_daemon_marker_after_large_environment() {
        let command = daemon_listing_with_environment("AA_PADDING", &"x".repeat(64 * 1024));
        assert_eq!(
            daemon_run_owner(&command, RUNS_ROOT),
            Some(std::process::id()),
            "daemon marker missing after large environment: listing length = {}",
            command.len()
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn process_listing_finds_daemon_marker_after_multiline_environment() {
        let command = daemon_listing_with_environment(
            "NIX_CONFIG",
            "trusted-users = root runner\n999999 ckdev-subc\r\nextra-setting = value",
        );
        assert_eq!(
            daemon_run_owner(&command, RUNS_ROOT),
            Some(std::process::id()),
            "daemon marker missing after multiline environment"
        );
        assert!(
            command.contains("NIX_CONFIG=trusted-users = root runner\\n999999 ckdev-subc\\r\\n")
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn process_listing_includes_child_arguments_then_environment() {
        use std::os::unix::process::CommandExt;
        use std::process::Command;

        const ENV_KEY: &str = "THALAMUS_ORPHAN_SWEEP_LISTING";
        const ENV_VALUE: &str = "distinctive-child-env";
        const TEST_NAME: &str =
            "orphan_sweep::sweep_tests::process_listing_includes_child_arguments_then_environment";
        if std::env::var(ENV_KEY).as_deref() == Ok(ENV_VALUE) {
            std::thread::sleep(Duration::from_secs(30));
            return;
        }

        struct ChildGuard(std::process::Child);
        impl Drop for ChildGuard {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }

        // Platform-protected binaries such as /bin/sleep may hide their environment
        // from KERN_PROCARGS2. Use this test executable as a sleeping child instead.
        let child = ChildGuard(
            Command::new(std::env::current_exe().expect("test executable"))
                .arg0("orphan-sweep-listing-child")
                .args(["--exact", TEST_NAME])
                .env_clear()
                .env(ENV_KEY, ENV_VALUE)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .expect("spawn the listing child"),
        );
        let listing = process_listing(Path::new("/unused")).expect("kernel process listing");
        let row = parse_listing(&listing)
            .into_iter()
            .find(|row| row.pid == child.0.id())
            .expect("the listing contains the child pid");
        let args = format!("orphan-sweep-listing-child --exact {TEST_NAME}");
        let env = format!("{ENV_KEY}={ENV_VALUE}");
        assert!(
            row.command.starts_with(&args),
            "child arguments missing: {}",
            row.command
        );
        let env_at = row.command.find(&env).unwrap_or_else(|| {
            panic!(
                "child environment missing from process listing: expected {env}, got {}",
                row.command
            )
        });
        assert!(
            env_at > args.len(),
            "environment must follow the child's arguments: {}",
            row.command
        );
        assert_eq!(
            row.command,
            format!("{args} {env}"),
            "fields must be separated by single spaces"
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn process_listing_completes_twenty_scans_within_two_seconds_each() {
        let mut slowest = Duration::ZERO;
        for scan in 1..=20 {
            let started = Instant::now();
            assert!(
                process_listing(Path::new("/unused")).is_some(),
                "kernel process listing failed on scan {scan}"
            );
            let elapsed = started.elapsed();
            assert!(
                elapsed < Duration::from_secs(2),
                "process listing scan {scan} took {elapsed:?}, exceeding 2 s"
            );
            slowest = slowest.max(elapsed);
        }
        eprintln!("20 kernel process listings; slowest scan: {slowest:?}");
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn procargs_parser_checks_bounds_and_preserves_argument_environment_order() {
        let mut valid = 3_i32.to_ne_bytes().to_vec();
        valid.extend_from_slice(b"/bin/sleep\0\0\0sleep\0\0 30\0MARKER=value\0SECOND=two\0\0");
        assert_eq!(
            parse_procargs(&valid).as_deref(),
            Some("sleep  30 MARKER=value SECOND=two")
        );
        assert_eq!(parse_procargs(&[]), None);
        assert_eq!(parse_procargs(&valid[..3]), None);
        assert_eq!(parse_procargs(&valid[..10]), None);
        assert_eq!(parse_procargs(&valid[..23]), None);
        assert_eq!(parse_procargs(&valid[..valid.len() - 3]), None);
        valid[..4].copy_from_slice(&(-1_i32).to_ne_bytes());
        assert_eq!(parse_procargs(&valid), None);
        valid[..4].copy_from_slice(&i32::MAX.to_ne_bytes());
        assert_eq!(parse_procargs(&valid), None);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn procargs_listing_finds_daemon_marker_after_multiline_fields() {
        let mut buffer = 2_i32.to_ne_bytes().to_vec();
        buffer.extend_from_slice(b"/tmp/ckdev-subc\0\0ckdev-subc\0argument\nwith\rbreaks\0");
        buffer
            .extend_from_slice(b"NIX_CONFIG=trusted-users = root runner\n999999 ckdev-subc\r\n\0");
        buffer.extend_from_slice(format!("XDG_DATA_HOME={}/data\0\0", run_dir(53534)).as_bytes());
        let command = parse_procargs(&buffer).expect("valid KERN_PROCARGS2 buffer");
        let listing = format!("12345 {command}\n");
        let rows = parse_listing(&listing);
        assert_eq!(
            daemon_run_owner(&rows[0].command, RUNS_ROOT),
            Some(53534),
            "daemon marker missing after multiline fields"
        );
        assert_eq!(rows.len(), 1, "line breaks must not invent process rows");
        assert_eq!(rows[0].pid, 12345);
        assert!(command.contains("argument\\nwith\\rbreaks"));
        assert!(
            command.contains("NIX_CONFIG=trusted-users = root runner\\n999999 ckdev-subc\\r\\n")
        );
    }

    const HOME: &str = "/Users/someone";
    const RUNS_ROOT: &str =
        "/Users/someone/.local/share/cortexkit/thalamus/verification/real-daemon";

    // These fixtures preserve the fields that determine ownership from real
    // `ps -A -E -ww -o pid=,ppid=,command=` rows captured on macOS 27.0. Shared test
    // binaries live under /tmp, outside each run directory, so the sample executable
    // path is representative rather than matched. The process name and the XDG/--subc
    // paths still identify which test owns a daemon. The home directory is redacted,
    // the run directory is a parameter, and the environment is cut down to the
    // variables that matter here plus a neighbour or two, kept in ps order.
    fn our_daemon(run_dir: &str) -> String {
        format!(
            "/tmp/ckdev-subc AFT_GIT_CO_AUTHOR=auto HOME={HOME} SUBC_PORT=0 XDG_CONFIG_HOME={run_dir}/config XDG_DATA_HOME={run_dir}/data XDG_RUNTIME_DIR={run_dir}/runtime"
        )
    }

    fn our_gateway(run_dir: &str) -> String {
        format!(
            "/tmp/ckdev-thalamus --subc {run_dir}/runtime/subc-connection.json AIPROXY_LISTEN=127.0.0.1:0 HOME={HOME} SUBC_MODULE_ID=thalamus SUBC_PORT=0 XDG_DATA_HOME={run_dir}/data XDG_RUNTIME_DIR={run_dir}/runtime"
        )
    }

    // Captured the same way from the production daemon and gateway running on the same
    // machine. The production daemon has no XDG_DATA_HOME at all; its data home is the
    // default, ~/.local/share/cortexkit.
    const PRODUCTION_DAEMON: &str = "/Users/someone/.local/share/cortexkit/bin/ck-subc OSLogRateLimit=64 XDG_RUNTIME_DIR=/Users/someone/.local/share/cortexkit/run XPC_SERVICE_NAME=cortexkit.subc LOGNAME=someone HOME=/Users/someone";
    const PRODUCTION_GATEWAY: &str = "/Users/someone/.local/share/cortexkit/bin/ck-thalamus --subc /Users/someone/.local/share/cortexkit/run/subc-connection.json AIPROXY_LISTEN=127.0.0.1:8378 HOME=/Users/someone SUBC_MODULE_ID=thalamus XDG_RUNTIME_DIR=/Users/someone/.local/share/cortexkit/run";

    fn run_dir(owner: u32) -> String {
        format!("{RUNS_ROOT}/orphan-{owner}-1790457890201214000-0")
    }

    /// The sweep kills by pattern, so the pattern is what has to be right.
    ///
    /// The dangerous direction is not failing to reap an orphan, which costs a stale
    /// process; it is matching a daemon or gateway serving live traffic, which runs a
    /// production binary. Both directions are asserted, because a predicate that has
    /// only ever seen what it should accept cannot show that it rejects anything.
    #[test]
    fn daemon_predicate_accepts_ours_and_rejects_production_and_other_roots() {
        assert_eq!(
            daemon_run_owner(&our_daemon(&run_dir(53534)), RUNS_ROOT),
            Some(53534),
            "a daemon whose data home is in this harness's run directory is ours"
        );
        assert_eq!(
            daemon_run_owner(PRODUCTION_DAEMON, RUNS_ROOT),
            None,
            "the production daemon must never match"
        );

        // Another harness's runs root, including one whose name merely starts with ours:
        // the same binary, the same variables, a different directory.
        for other_root in [
            "/Users/someone/.local/share/cortexkit/thalamus/verification/d5-lineage-client",
            "/Users/someone/.local/share/cortexkit/thalamus/verification/real-daemon-other",
            "/Users/someone/Work/Projects/CortexKit/subconscious/target/test-rigs",
        ] {
            let other = our_daemon(&format!("{other_root}/orphan-53534-1790457890201214000-0"));
            assert_eq!(
                daemon_run_owner(&other, RUNS_ROOT),
                None,
                "a daemon under {other_root} belongs to someone else"
            );
        }

        // The runs root in some other process's arguments or unrelated variables is not
        // the daemon's own environment, and a gateway is not a daemon.
        let mcp_module = format!(
            "/Users/someone/.local/share/cortexkit/bin/ck-subc-mcp module XDG_DATA_HOME={}/data",
            run_dir(53534)
        );
        assert_eq!(daemon_run_owner(&mcp_module, RUNS_ROOT), None);
        let mentions_root = format!(
            "/Users/someone/.local/share/cortexkit/bin/ck-subc HOME={HOME} NOTES={}/data",
            run_dir(53534)
        );
        assert_eq!(daemon_run_owner(&mentions_root, RUNS_ROOT), None);
    }

    #[test]
    fn gateway_predicate_accepts_ours_and_rejects_production_and_other_roots() {
        assert_eq!(
            gateway_run_owner(&our_gateway(&run_dir(53534)), RUNS_ROOT),
            Some(53534),
            "a gateway launched against this harness's own run directory is ours"
        );
        assert_eq!(
            gateway_run_owner(PRODUCTION_GATEWAY, RUNS_ROOT),
            None,
            "the production gateway must never match"
        );
        let other = our_gateway(
            "/Users/someone/.local/share/cortexkit/thalamus/verification/d5-lineage-client/orphan-1-2-0",
        );
        assert_eq!(gateway_run_owner(&other, RUNS_ROOT), None);
        // A run directory whose name does not carry an owner is never guessed at.
        let unnamed = our_gateway(&format!("{RUNS_ROOT}/scratch"));
        assert_eq!(gateway_run_owner(&unnamed, RUNS_ROOT), None);
    }

    /// A run whose harness is still running is spared; one whose harness died is reaped.
    ///
    /// nextest runs each test in its own process, so one test's sweep sees another
    /// test's live daemon under the same runs root. What separates them is whether the
    /// owner named by the run directory is still in the process table. Processes outside
    /// the runs root are left to the predicate tests above, so that this one fails only
    /// for the liveness rule.
    #[test]
    fn orphans_are_runs_whose_owner_is_no_longer_running() {
        let live_owner = 70_001;
        let dead_owner = 53_534;
        let listing = format!(
            "    1 /sbin/launchd\n\
             {live_owner} /repo/target/debug/deps/real_daemon_e2e-0123 --exact some_test\n\
             70002 {live_daemon}\n\
             70003 /bin/sh {live_run}/gateway-wrapper.sh --subc {live_run}/runtime/subc-connection.json\n\
             70004 {live_gateway}\n\
             53537 {dead_daemon}\n\
             53541 {dead_gateway}\n\
             60000 {lone_gateway}\n",
            live_run = run_dir(live_owner),
            live_daemon = our_daemon(&run_dir(live_owner)),
            live_gateway = our_gateway(&run_dir(live_owner)),
            dead_daemon = our_daemon(&run_dir(dead_owner)),
            dead_gateway = our_gateway(&run_dir(dead_owner)),
            lone_gateway = our_gateway(&run_dir(dead_owner + 1)),
        );
        let found: Vec<(u32, Kind)> = orphans(&listing, RUNS_ROOT)
            .into_iter()
            .map(|(process, kind)| (process.pid, kind))
            .collect();
        assert_eq!(
            found,
            vec![
                (53537, Kind::Daemon),
                (53541, Kind::Gateway),
                (60000, Kind::Gateway)
            ],
            "only the dead harness's daemon and the gateways without a live owner are orphans"
        );
    }
}

#[cfg(test)]
mod pruning_tests {
    use super::*;
    use std::fs::File;

    struct TempRuns {
        base: PathBuf,
        root: PathBuf,
    }

    impl TempRuns {
        fn new() -> Self {
            let base = thalamus_core::test_scratch_dir("real-daemon-prune");
            let root = base.join("runs");
            crate::common::create_private_dir_all(&root).expect("create temporary runs root");
            Self { base, root }
        }
    }

    impl Drop for TempRuns {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.base);
        }
    }

    fn run(root: &Path, owner: u32, nanos: u128, counter: u64) -> PathBuf {
        let path = root.join(format!("test-kind-{owner}-{nanos}-{counter}"));
        crate::common::create_private_dir_all(&path).expect("create run directory");
        path
    }

    fn set_modified(path: &Path, modified: SystemTime) {
        File::open(path)
            .expect("open run directory metadata")
            .set_modified(modified)
            .expect("set run directory modification time");
    }

    fn prune_without_processes(root: &Path) {
        prune_finished_runs_with_processes(root, &[], current_uid(), |_| Ok(None), |_| Ok(None));
    }

    fn old_time() -> SystemTime {
        SystemTime::now() - Duration::from_secs(2 * 60 * 60)
    }

    fn old_finished_runs(root: &Path, first_nanos: u128) -> Vec<PathBuf> {
        let base = old_time();
        (0_u64..=KEEP_RECENT_FINISHED_RUNS as u64)
            .map(|index| {
                let run = run(root, u32::MAX, first_nanos + u128::from(index), index);
                set_modified(&run, base + Duration::from_secs(index));
                run
            })
            .collect()
    }

    #[test]
    fn prune_deletes_an_old_run_with_a_dead_owner() {
        let temp = TempRuns::new();
        let base = old_time();
        let runs: Vec<PathBuf> = (0_u64..=KEEP_RECENT_FINISHED_RUNS as u64)
            .map(|index| {
                let run = run(
                    &temp.root,
                    u32::MAX,
                    1_790_000_000_000_000_000 + u128::from(index),
                    index,
                );
                set_modified(&run, base + Duration::from_secs(index));
                run
            })
            .collect();

        prune_without_processes(&temp.root);

        assert!(
            !runs[0].exists(),
            "an old run with a dead owner should be deleted"
        );
    }

    #[test]
    fn prune_keeps_a_live_owner() {
        let temp = TempRuns::new();
        let owner = std::process::id();
        let base = old_time();
        let live_run = run(&temp.root, owner, 1_790_000_000_000_000_001, 0);
        set_modified(&live_run, base);
        for index in 0_u64..KEEP_RECENT_FINISHED_RUNS as u64 {
            let finished_run = run(
                &temp.root,
                u32::MAX,
                1_790_000_000_000_000_100 + u128::from(index),
                index + 1,
            );
            set_modified(&finished_run, base + Duration::from_secs(index + 1));
        }
        let processes = [Listed {
            pid: owner,
            command: "real-daemon-test-process".to_owned(),
        }];

        prune_finished_runs_with_processes(
            &temp.root,
            &processes,
            current_uid(),
            |_| Ok(Some(current_uid())),
            |_| Ok(Some(std::env::current_dir().expect("current directory"))),
        );

        assert!(live_run.exists(), "run for a live owner should be retained");
    }

    #[test]
    fn prune_keeps_a_run_that_is_too_young() {
        let temp = TempRuns::new();
        let run = run(&temp.root, u32::MAX, 1_790_000_000_000_000_002, 0);

        prune_without_processes(&temp.root);

        assert!(
            run.exists(),
            "a run younger than the one-hour minimum should stay"
        );
    }

    #[test]
    fn prune_keeps_the_twenty_newest_finished_runs() {
        let temp = TempRuns::new();
        let base = old_time();
        let mut runs = Vec::new();
        for index in 0_u64..=KEEP_RECENT_FINISHED_RUNS as u64 {
            let run = run(
                &temp.root,
                u32::MAX,
                1_790_000_000_000_000_100 + u128::from(index),
                index,
            );
            set_modified(&run, base + Duration::from_secs(index));
            runs.push(run);
        }

        prune_without_processes(&temp.root);

        assert!(
            !runs[0].exists(),
            "the oldest finished run should be pruned"
        );
        assert!(
            runs[1..].iter().all(|run| run.exists()),
            "the newest twenty finished runs should remain"
        );
    }

    #[test]
    fn prune_keeps_names_that_do_not_match_the_harness_pattern() {
        let temp = TempRuns::new();
        let run = temp.root.join("notes-from-a-run");
        crate::common::create_private_dir_all(&run).expect("create non-run directory");
        set_modified(&run, old_time());

        prune_without_processes(&temp.root);

        assert!(
            run.exists(),
            "a directory outside the run naming pattern should stay"
        );
    }

    #[cfg(unix)]
    #[test]
    fn prune_does_not_follow_a_run_named_symlink_outside_the_root() {
        use std::os::unix::fs::symlink;

        let temp = TempRuns::new();
        let target = temp.base.join("outside");
        crate::common::create_private_dir_all(&target).expect("create outside target");
        let evidence = target.join("daemon.log");
        fs::write(&evidence, "keep me").expect("create outside evidence");
        let link = temp.root.join("test-kind-4294967295-1790000000000000000-0");
        symlink(&target, &link).expect("create run-named symlink");

        prune_without_processes(&temp.root);

        assert!(
            link.symlink_metadata().is_ok(),
            "the symlink should be left alone"
        );
        assert_eq!(
            fs::read_to_string(evidence).expect("outside evidence survives"),
            "keep me"
        );
    }

    #[test]
    fn prune_keeps_a_run_referenced_by_a_live_process_command_line() {
        let temp = TempRuns::new();
        let run = run(&temp.root, u32::MAX, 1_790_000_000_000_000_003, 0);
        set_modified(&run, old_time());
        let processes = [Listed {
            pid: u32::MAX - 1,
            command: format!("/usr/bin/worker --state-dir {}", run.display()),
        }];

        let other_uid = if current_uid() == 0 { 1 } else { 0 };
        prune_finished_runs_with_processes(
            &temp.root,
            &processes,
            current_uid(),
            |_| Ok(Some(other_uid)),
            |_| Err(()),
        );

        assert!(
            run.exists(),
            "a process using a run path should keep its evidence"
        );
    }

    #[test]
    fn prune_keeps_a_run_that_is_a_live_process_working_directory() {
        let temp = TempRuns::new();
        let run = run(&temp.root, u32::MAX, 1_790_000_000_000_000_004, 0);
        set_modified(&run, old_time());
        let processes = [Listed {
            pid: u32::MAX - 2,
            command: "/usr/bin/worker --quiet".to_owned(),
        }];

        prune_finished_runs_with_processes(
            &temp.root,
            &processes,
            current_uid(),
            |_| Ok(Some(current_uid())),
            |_| Ok(Some(run.join("working-directory"))),
        );

        assert!(
            run.exists(),
            "a live process cwd inside a run should keep its evidence"
        );
    }
    #[test]
    fn prune_ignores_an_other_user_cwd_that_cannot_be_read() {
        let temp = TempRuns::new();
        let runs = old_finished_runs(&temp.root, 1_790_000_000_000_000_200);
        let other_uid = if current_uid() == 0 { 1 } else { 0 };
        let processes = [Listed {
            pid: u32::MAX - 3,
            command: "/usr/bin/system-service".to_owned(),
        }];

        prune_finished_runs_with_processes(
            &temp.root,
            &processes,
            current_uid(),
            |_| Ok(Some(other_uid)),
            |_| Err(()),
        );

        assert!(
            !runs[0].exists(),
            "an unreadable cwd owned by another uid should not block pruning"
        );
    }

    #[test]
    fn prune_keeps_runs_when_a_current_user_cwd_cannot_be_read() {
        let temp = TempRuns::new();
        let runs = old_finished_runs(&temp.root, 1_790_000_000_000_000_300);
        let processes = [Listed {
            pid: u32::MAX - 4,
            command: "/usr/bin/current-user-job".to_owned(),
        }];

        prune_finished_runs_with_processes(
            &temp.root,
            &processes,
            current_uid(),
            |_| Ok(Some(current_uid())),
            |_| Err(()),
        );

        assert!(
            runs.iter().all(|run| run.exists()),
            "an unreadable current-user cwd should fail closed"
        );
    }

    #[test]
    fn prune_keeps_runs_when_a_current_user_command_line_cannot_be_read() {
        let temp = TempRuns::new();
        let runs = old_finished_runs(&temp.root, 1_790_000_000_000_000_400);
        let processes = [Listed {
            pid: u32::MAX - 5,
            command: String::new(),
        }];

        prune_finished_runs_with_processes(
            &temp.root,
            &processes,
            current_uid(),
            |_| Ok(Some(current_uid())),
            |_| Ok(Some(std::env::current_dir().expect("current directory"))),
        );

        assert!(
            runs.iter().all(|run| run.exists()),
            "an unreadable current-user command line should fail closed"
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn kinfo_proc_uid_matches_current_effective_uid() {
        let uids =
            thalamus_test_procinfo::process_uids().expect("KERN_PROC_ALL UID snapshot is readable");
        assert_eq!(
            uids.get(&std::process::id()),
            Some(&current_uid()),
            "the sysctl kinfo_proc uid should match the calling process effective uid"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn process_uid_reports_the_current_process_owner() {
        assert_eq!(
            process_uid(std::process::id()).expect("current process uid is readable"),
            Some(current_uid())
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn process_cwd_reads_the_current_test_directory() {
        let expected = std::env::current_dir().expect("current directory");
        let uids =
            thalamus_test_procinfo::process_uids().expect("KERN_PROC_ALL UID snapshot is readable");
        let actual = process_cwd(std::process::id(), &uids)
            .expect("current process cwd should be inspectable")
            .expect("current process should still be listed");
        assert_eq!(actual, expected);
    }

    #[test]
    fn parse_listing_retains_a_pid_when_its_command_is_unavailable() {
        let listed = parse_listing("12345 \n");
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].pid, 12345);
        assert!(listed[0].command.is_empty());
    }
}
