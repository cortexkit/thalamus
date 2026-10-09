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
    path::Path,
    time::{Duration, Instant},
};

/// One process that the sweep signalled, with the listing line that condemned it.
pub struct Reaped {
    pub pid: u32,
    pub line: String,
}

/// One row of the process listing: `pid command-line environment`.
pub struct Listed {
    pub pid: u32,
    /// The command line followed by the environment, exactly as `ps -E` prints it.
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

/// Parse `ps -o pid=,command=` output, skipping any line that does not fit.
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
    let mut fields = run_dir.rsplitn(4, '-');
    fields.next()?.parse::<u64>().ok()?;
    fields.next()?.parse::<u128>().ok()?;
    let owner = fields.next()?.parse::<u32>().ok()?;
    fields.next().filter(|label| !label.is_empty())?;
    Some(owner)
}

/// The process listing with each process's environment, one `pid command environment`
/// line per process, or `None` if it could not be had.
///
/// On Linux it is read from `/proc`: procps `ps` has no `-E` (it refuses the whole
/// command line as an unsupported SysV option), and `/proc` needs no subprocess at all.
/// `environ` is readable only for the user's own processes, which are the only ones
/// this sweep is after, so the rest are left out.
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
        // A process can exit between the directory scan and these reads; skip it.
        let (Ok(cmdline), Ok(environ)) = (
            std::fs::read(entry.path().join("cmdline")),
            std::fs::read(entry.path().join("environ")),
        ) else {
            continue;
        };
        // Both files are NUL-separated. Joined with single spaces, they give the line
        // `ps -E` prints on macOS: the arguments, then the environment.
        let words = |raw: &[u8]| {
            raw.split(|b| *b == 0)
                .filter(|word| !word.is_empty())
                .map(|word| String::from_utf8_lossy(word).into_owned())
                .collect::<Vec<_>>()
        };
        let mut fields = words(&cmdline);
        if fields.is_empty() {
            continue; // a kernel thread, or a process that has already exited
        }
        fields.extend(words(&environ));
        listing.push_str(&format!("{pid} {}\n", fields.join(" ")));
    }
    Some(listing)
}

/// The process listing with each process's environment, or `None` if the kernel
/// cannot supply the pid list or argument-buffer size.
///
/// Querying in-process avoids macOS subprocess-launch stalls before the first test.
/// KERN_PROCARGS2 is readable only for accessible processes; permission failures and
/// processes that exit during the scan are skipped, not failures of the whole listing.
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
            continue;
        }
        let Some(command) = buffer.get(..size).and_then(parse_procargs) else {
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
            fields.push(String::from_utf8_lossy(argument).into_owned());
        }
    }
    // Environment strings follow exactly argc arguments; an empty string ends them.
    while !rest.is_empty() {
        let variable = word(&mut rest)?;
        if variable.is_empty() {
            break;
        }
        fields.push(String::from_utf8_lossy(variable).into_owned());
    }
    Some(fields.join(" "))
}

#[cfg(test)]
mod sweep_tests {
    use super::*;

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

    const HOME: &str = "/Users/someone";
    const RUNS_ROOT: &str =
        "/Users/someone/.local/share/cortexkit/thalamus/verification/real-daemon";

    // The daemon and gateway lines below are the command column of real
    // `ps -A -E -ww -o pid=,ppid=,command=` rows, captured on macOS 27.0 from the daemon
    // and gateway started by
    // `startup_sweep_reaps_an_orphaned_daemon_and_its_gateway_and_nothing_else`. The home
    // directory is redacted to /Users/someone, the run directory is a parameter, the
    // executables are the ckdev- names staged in the run directory, and the
    // environment is cut down to the variables that matter here plus a neighbour or two,
    // kept in the order `ps` printed them: after the arguments, one space apart.
    fn our_daemon(run_dir: &str) -> String {
        format!(
            "{run_dir}/bin/ckdev-subc AFT_GIT_CO_AUTHOR=auto HOME={HOME} SUBC_PORT=0 XDG_CONFIG_HOME={run_dir}/config XDG_DATA_HOME={run_dir}/data XDG_RUNTIME_DIR={run_dir}/runtime"
        )
    }

    fn our_gateway(run_dir: &str) -> String {
        format!(
            "{run_dir}/bin/ckdev-thalamus --subc {run_dir}/runtime/subc-connection.json AIPROXY_LISTEN=127.0.0.1:0 HOME={HOME} SUBC_MODULE_ID=thalamus SUBC_PORT=0 XDG_DATA_HOME={run_dir}/data XDG_RUNTIME_DIR={run_dir}/runtime"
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
