//! A fresh, single-threaded supervisor image. Production re-execs the module's
//! hidden entry; tests build only this libc-only crate's small fixture binary.

pub const SUPERVISOR_ARGUMENT: &str = "--internal-thalamus-host-supervisor";
pub const SUPERVISOR_PROTOCOL: &str = "thalamus-host-supervisor/2";
pub const VERSION_SKEW_EXIT_CODE: i32 = 78;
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
/// removed. Call it once this process holds its store lease, so no other instance of
/// the module is still launching hosts from those files. A deploy that lands in the
/// moment between this process starting and this call pins the new build, which the
/// identity check then refuses, as before.
pub fn pin_self_executable(
    dir: &std::path::Path,
    identity: &str,
) -> std::io::Result<std::path::PathBuf> {
    #[cfg(target_os = "linux")]
    {
        let _ = (dir, identity);
        self_executable()
    }
    #[cfg(not(target_os = "linux"))]
    {
        let pinned = pin_executable(&std::env::current_exe()?, dir, identity)?;
        let _ = PINNED_EXECUTABLE.set(pinned.clone());
        Ok(pinned)
    }
}

#[cfg(any(test, not(target_os = "linux")))]
/// Link `source` into `dir` under a name derived from `identity`, copying it when a link
/// can't be made, then remove every other file in `dir`. The new file is completed under
/// a temporary name and renamed into place, so a supervisor already started from an
/// earlier copy keeps its own inode.
fn pin_executable(
    source: &std::path::Path,
    dir: &std::path::Path,
    identity: &str,
) -> std::io::Result<std::path::PathBuf> {
    let name: String = identity
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    std::fs::create_dir_all(dir)?;
    let target = dir.join(&name);
    let partial = dir.join(format!(".{name}.{}", std::process::id()));
    let _ = std::fs::remove_file(&partial);
    if std::fs::hard_link(source, &partial).is_err() {
        std::fs::copy(source, &partial)?;
    }
    std::fs::rename(&partial, &target)?;
    for entry in std::fs::read_dir(dir)?.flatten() {
        if entry.file_name() != name.as_str() {
            let _ = std::fs::remove_file(entry.path());
        }
    }
    Ok(target)
}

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
        eprintln!("host_supervisor_version_skew");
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

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) const START: i32 = -4;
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
mod pin_tests {
    use std::path::PathBuf;

    fn scratch(name: &str) -> PathBuf {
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
        let pinned =
            super::pin_executable(&installed, &pins, "thalamus-host-supervisor/2:aaa:clean")
                .unwrap();
        assert_eq!(pinned, pins.join("thalamus-host-supervisor-2-aaa-clean"));

        let staged = root.join("staged");
        std::fs::write(&staged, b"build two").unwrap();
        std::fs::rename(&staged, &installed).unwrap();
        assert_eq!(std::fs::read(&pinned).unwrap(), b"build one");

        let next = super::pin_executable(&installed, &pins, "thalamus-host-supervisor/2:bbb:clean")
            .unwrap();
        assert_eq!(std::fs::read(&next).unwrap(), b"build two");
        let left: Vec<_> = std::fs::read_dir(&pins)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(
            left,
            vec![std::ffi::OsString::from(
                "thalamus-host-supervisor-2-bbb-clean"
            )]
        );
        let _ = std::fs::remove_dir_all(&root);
    }
}
