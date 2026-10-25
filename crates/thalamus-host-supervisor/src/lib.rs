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

/// Linux's link names the running inode even after an atomic deploy unlinks it.
/// Other platforms use the path, guarded by the compiled-identity handshake.
pub fn self_executable() -> std::io::Result<std::path::PathBuf> {
    #[cfg(target_os = "linux")]
    {
        Ok(std::path::PathBuf::from("/proc/self/exe"))
    }
    #[cfg(not(target_os = "linux"))]
    {
        std::env::current_exe()
    }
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
