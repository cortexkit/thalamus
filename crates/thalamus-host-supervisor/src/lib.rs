//! A fresh, single-threaded supervisor image. Production re-execs the module's
//! hidden entry; tests build only this libc-only crate's small fixture binary.

pub const SUPERVISOR_ARGUMENT: &str = "--internal-thalamus-host-supervisor";
/// Version 3 adds two launch arguments: the stop report's path and the watch mode
/// ([`WatchOptions`]).
pub const SUPERVISOR_PROTOCOL: &str = "thalamus-host-supervisor/3";
pub const VERSION_SKEW_EXIT_CODE: i32 = 78;

/// Write one line to the supervisor's stderr. A write that fails, on a full disk say, is
/// ignored: `eprintln!` panics when its write fails, and a keeper that panicked would leave
/// its host without the stop ladder it exists to run.
macro_rules! log_line {
    ($($arg:tt)*) => {{
        use std::io::Write as _;
        let _ = writeln!(std::io::stderr(), $($arg)*);
    }};
}

/// The supervisor's stop ladder: SIGTERM to the host's PID, then SIGKILL this long after,
/// then reap. The grace is when SIGKILL is sent, not a bound on the host's disappearance.
/// A keeper stops its host with the same ladder.
pub const KEEPER_GRACE: std::time::Duration = std::time::Duration::from_millis(500);

/// How long a process may take, after the SIGKILL of a stop ladder, until an identity read
/// proves it gone. A killed process still has to be torn down and reaped (a zombie reads as
/// gone). Every ladder (the supervisor's and a keeper's, a holder's after its keeper died, and
/// Claude Code's own stop) counts on this margin when it bounds how long a stop takes.
pub const REAP_MARGIN: std::time::Duration = std::time::Duration::from_secs(2);

/// How long a parent may take, after its child exits, to take its first action on that exit:
/// a holder's SIGTERM to its host once the holder's keeper died on its own.
pub const NOTICE_MARGIN: std::time::Duration = std::time::Duration::from_secs(1);

/// What a supervisor launch does beyond starting the host and stopping it with its ladder.
#[derive(Clone, Debug, Default)]
pub struct WatchOptions {
    /// Where to write the stop report: the host's direct children, listed before SIGTERM
    /// and again before SIGKILL whenever the supervisor stops the host. None writes no
    /// report.
    pub stop_report: Option<std::path::PathBuf>,
    /// Launched as a keeper: the process that launches the supervisor is a holder that
    /// must launch it from its main thread, and on Linux the supervisor also asks the
    /// kernel for a signal when that thread ends (`PR_SET_PDEATHSIG`), beside the watch on
    /// its PID every supervisor keeps.
    pub keeper: bool,
}
static MODULE_BUILD_IDENTITY: std::sync::OnceLock<String> = std::sync::OnceLock::new();

#[derive(Clone, Copy)]
pub struct VersionSkew;
impl std::fmt::Display for VersionSkew {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("host_supervisor_version_skew")
    }
}
impl std::fmt::Debug for VersionSkew {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}
impl std::error::Error for VersionSkew {}

pub fn is_version_skew(error: &std::io::Error) -> bool {
    error
        .get_ref()
        .is_some_and(|source| source.is::<VersionSkew>())
}

pub struct StartupFailed {
    pub status: Option<std::process::ExitStatus>,
    pub detail: String,
}
impl std::fmt::Display for StartupFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "host_supervisor_startup_failed: {}", self.detail)?;
        if let Some(status) = self.status {
            write!(f, "; supervisor {status}")?;
        }
        Ok(())
    }
}
impl std::fmt::Debug for StartupFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}
impl std::error::Error for StartupFailed {}

pub fn startup_failure(error: &std::io::Error) -> Option<&StartupFailed> {
    error
        .get_ref()
        .and_then(|source| source.downcast_ref::<StartupFailed>())
}

pub fn module_build_identity() -> std::io::Result<&'static str> {
    MODULE_BUILD_IDENTITY
        .get()
        .map(String::as_str)
        .ok_or_else(|| std::io::Error::other("host_supervisor_identity_uninitialized"))
}

/// Only the standalone test image uses this synthetic identity. Production uses
/// the module's compiled commit and protocol, supplied by its first main call.
pub fn fixture_build_identity() -> String {
    format!(
        "{SUPERVISOR_PROTOCOL}:test-fixture:{}",
        env!("CARGO_PKG_VERSION")
    )
}

/// The executable `pin_self_executable` pinned, which later launches re-execute. Linux
/// re-executes `/proc/self/exe` and never pins.
#[cfg(not(target_os = "linux"))]
static PINNED_EXECUTABLE: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();

/// The executable a supervisor launch re-executes. Linux's link names the running inode
/// even after an atomic deploy unlinks it. Other platforms use the file
/// `pin_self_executable` pinned, or the installed path before that; the
/// compiled-identity handshake still refuses any mismatch.
pub fn self_executable() -> std::io::Result<std::path::PathBuf> {
    #[cfg(target_os = "linux")]
    {
        Ok(std::path::PathBuf::from("/proc/self/exe"))
    }
    #[cfg(not(target_os = "linux"))]
    {
        match PINNED_EXECUTABLE.get() {
            Some(pinned) => Ok(pinned.clone()),
            None => std::env::current_exe(),
        }
    }
}

/// Pin this image's executable for every later supervisor launch. A deploy replaces the
/// installed file by an atomic rename, sometimes while the module keeps running until a
/// later restart; re-executing the installed path then runs the new build, whose
/// identity check refuses to supervise for this one, and no host can start. Linux needs
/// nothing, because `/proc/self/exe` already names the running inode. Elsewhere the
/// executable is hard-linked into `dir`, or copied when `dir` is on another volume,
/// under a name derived from `identity`, and other builds' pinned files there are
/// removed, except each one `keep` asks to keep: a holder or keeper an earlier build
/// started, which outlives that build's module, runs from its build's pinned file, and that
/// file must stay while any of them may still run. Call it once this process holds its
/// store lease, so no other instance of the module is still launching hosts from those
/// files. A deploy that lands in the moment between this process starting and this call
/// pins the new build, which the identity check then refuses, as before.
pub fn pin_self_executable(
    dir: &std::path::Path,
    identity: &str,
    keep: &dyn Fn(&std::path::Path) -> bool,
) -> std::io::Result<std::path::PathBuf> {
    #[cfg(target_os = "linux")]
    {
        let _ = (dir, identity, keep);
        self_executable()
    }
    #[cfg(not(target_os = "linux"))]
    {
        let pinned = pin_executable(&std::env::current_exe()?, dir, identity, keep)?;
        let _ = PINNED_EXECUTABLE.set(pinned.clone());
        Ok(pinned)
    }
}

#[cfg(any(test, not(target_os = "linux")))]
/// Link `source` into `dir` under a name derived from `identity`, copying it when a link
/// can't be made, then remove every other file in `dir` that `keep` doesn't ask to keep.
/// The new file is completed under a temporary name and renamed into place, so a
/// supervisor already started from an earlier copy keeps its own inode.
fn pin_executable(
    source: &std::path::Path,
    dir: &std::path::Path,
    identity: &str,
    keep: &dyn Fn(&std::path::Path) -> bool,
) -> std::io::Result<std::path::PathBuf> {
    let mut name: String = identity
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    if cfg!(windows) {
        name.push_str(".exe");
    }
    std::fs::create_dir_all(dir)?;
    let target = dir.join(&name);
    let partial = dir.join(format!(".{name}.{}", std::process::id()));
    let _ = std::fs::remove_file(&partial);
    if std::fs::hard_link(source, &partial).is_err() {
        std::fs::copy(source, &partial)?;
    }
    #[cfg(not(windows))]
    std::fs::rename(&partial, &target)?;
    #[cfg(windows)]
    if let Err(error) = std::fs::rename(&partial, &target) {
        // A holder from an earlier module process may still be running this build's pin.
        // Windows won't replace a mapped executable; reuse it only if the bytes match.
        let same = pin_windows::same_contents(&partial, &target);
        let _ = std::fs::remove_file(&partial);
        if !same.unwrap_or(false) {
            return Err(error);
        }
    }
    for entry in std::fs::read_dir(dir)?.flatten() {
        if entry.file_name() != name.as_str() && !keep(&entry.path()) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
    Ok(target)
}

#[cfg(windows)]
mod pin_windows;

/// Command does not expose whether env_clear was used, so callers state the
/// policy explicitly when its configured environment is copied into execve.
#[derive(Clone, Copy, Debug)]
pub enum Environment {
    Inherit,
    Clear,
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod control;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod diagnostic;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub use diagnostic::CallFailure;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod events;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod launch;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod notice;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod runtime;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod stop_report;

#[cfg(all(
    feature = "test-support",
    any(target_os = "linux", target_os = "macos")
))]
pub mod test_support;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub use launch::{OwnerWatch, PreparedWatch};
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub use notice::ExitNotice;

/// Call as main's first statement, before configuration, logging or a runtime.
/// Only the first argument selects this private process mode. `own_identity`
/// must come from this binary's compiled provenance, never argv or environment.
pub fn supervisor_entry(own_identity: &str) -> Option<i32> {
    let recorded = MODULE_BUILD_IDENTITY.get_or_init(|| own_identity.to_owned());
    if recorded != own_identity {
        return Some(VERSION_SKEW_EXIT_CODE);
    }
    let mut args = std::env::args_os();
    args.next();
    if args.next().as_deref() != Some(std::ffi::OsStr::new(SUPERVISOR_ARGUMENT)) {
        return None;
    }
    let expected_identity = args.next();
    if expected_identity.as_deref() != Some(std::ffi::OsStr::new(own_identity)) {
        log_line!("host_supervisor_version_skew");
        return Some(VERSION_SKEW_EXIT_CODE);
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        Some(runtime::entry(args.collect()))
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        Some(2)
    }
}

/// The Windows keeper lives in the module, which owns the job-launch API. This keeps the
/// identity check here without making the supervisor depend back on the harness crate.
#[cfg(windows)]
pub fn windows_supervisor_entry(
    own_identity: &str,
    run_keeper: impl FnOnce(std::env::ArgsOs) -> i32,
) -> Option<i32> {
    // The ordinary entry initializes the identity and rejects a version mismatch before the
    // Windows caller can dispatch into its keeper.
    match supervisor_entry(own_identity)? {
        2 => Some(run_keeper(std::env::args_os())),
        refused => Some(refused),
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) const START: i32 = -4;
/// A keeper's launcher asks it to fork the host with this word, once it has recorded the
/// keeper.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) const FORK: i32 = -5;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) const RUNNING: i32 = i32::MIN;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) const BUILD_MATCH: i32 = i32::MIN + 2;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) const OWNER_WATCH_UNAVAILABLE: i32 = i32::MIN + 3;

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn close_startup(socket: &mut Option<std::os::unix::net::UnixStream>) {
    drop(socket.take());
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) fn errno() -> i32 {
    unsafe {
        #[cfg(target_os = "linux")]
        {
            *libc::__errno_location()
        }
        #[cfg(target_os = "macos")]
        {
            *libc::__error()
        }
    }
}

#[cfg(test)]
mod bound_tests {
    /// The production values of the ladder's bounds: a 500 ms grace before SIGKILL, and a
    /// two-second margin from SIGKILL to the process being proven gone.
    #[test]
    fn the_ladder_bounds_keep_their_production_values() {
        assert_eq!(super::KEEPER_GRACE, std::time::Duration::from_millis(500));
        assert_eq!(super::REAP_MARGIN, std::time::Duration::from_secs(2));
        assert_eq!(super::NOTICE_MARGIN, std::time::Duration::from_secs(1));
    }
}

#[cfg(test)]
mod pin_tests {
    use std::path::PathBuf;

    pub(super) fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "pin-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// A deploy renames a new build over the installed file. The pinned file must keep
    /// the build the module started as, and pinning a later build removes the earlier
    /// one's file.
    #[test]
    fn a_pinned_executable_survives_a_deploy_replacing_the_installed_file() {
        let root = scratch("deploy");
        let installed = root.join("ck-thalamus-harness");
        std::fs::write(&installed, b"build one").unwrap();
        let pins = root.join("host-supervisor");
        let pinned = super::pin_executable(
            &installed,
            &pins,
            "thalamus-host-supervisor/2:aaa:clean",
            &|_| false,
        )
        .unwrap();
        assert_eq!(
            pinned,
            pins.join(if cfg!(windows) {
                "thalamus-host-supervisor-2-aaa-clean.exe"
            } else {
                "thalamus-host-supervisor-2-aaa-clean"
            })
        );

        let staged = root.join("staged");
        std::fs::write(&staged, b"build two").unwrap();
        std::fs::rename(&staged, &installed).unwrap();
        assert_eq!(std::fs::read(&pinned).unwrap(), b"build one");

        let next = super::pin_executable(
            &installed,
            &pins,
            "thalamus-host-supervisor/2:bbb:clean",
            &|_| false,
        )
        .unwrap();
        assert_eq!(std::fs::read(&next).unwrap(), b"build two");
        let left: Vec<_> = std::fs::read_dir(&pins)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(
            left,
            vec![std::ffi::OsString::from(if cfg!(windows) {
                "thalamus-host-supervisor-2-bbb-clean.exe"
            } else {
                "thalamus-host-supervisor-2-bbb-clean"
            })]
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    /// A pinned file some earlier build's holder or keeper may still run from stays when a
    /// later build pins itself; only the files no one asks to keep go.
    #[test]
    fn pinning_keeps_every_file_a_running_holder_or_keeper_may_use() {
        let root = scratch("keep");
        let installed = root.join("ck-thalamus-harness");
        let pins = root.join("host-supervisor");
        // Each build is deployed as a deploy does it, renamed over the installed file, so
        // a pinned link keeps the build it was made from.
        let deploy = |bytes: &[u8]| {
            let staged = root.join("staged");
            std::fs::write(&staged, bytes).unwrap();
            std::fs::rename(&staged, &installed).unwrap();
        };
        deploy(b"build one");
        let one = super::pin_executable(&installed, &pins, "one", &|_| false).unwrap();
        deploy(b"build two");
        let two = super::pin_executable(&installed, &pins, "two", &|_| false).unwrap();
        assert!(!one.exists(), "nothing asked to keep build one's file");
        deploy(b"build three");
        let kept = two.clone();
        let three =
            super::pin_executable(&installed, &pins, "three", &|path| path == kept).unwrap();
        assert_eq!(std::fs::read(&two).unwrap(), b"build two");
        assert_eq!(std::fs::read(&three).unwrap(), b"build three");
        let _ = std::fs::remove_dir_all(&root);
    }
}
