//! Holders: the process each held host runs under, so the host outlives a module restart.
//!
//! A holder is this module's own image re-executed in a hidden mode
//! ([`HOLDER_ARGUMENT`]). It is the host's only gatekeeper. Its child is the keeper, the host
//! supervisor in keeper mode, and the keeper's child is the host:
//! holder → keeper → host. Every one of them stays in the module's process group, the
//! containment the daemon keeps across a restart and ends on a terminal stop, and none of
//! them keeps the module's stdout or stderr.
//!
//! The holder is a new process rather than a changed `thalamus-host-supervisor`. The
//! supervisor is a fresh single-threaded image that does one thing: it is its host's
//! parent, watches whoever launched it, and stops the host (SIGTERM to the host's pid, then
//! SIGKILL 500 ms later, then reap) when that launcher dies or asks. That is exactly
//! the keeper's part, so the keeper is that supervisor, launched by the holder in keeper
//! mode. The holder needs what the supervisor deliberately lacks: an async runtime, loopback
//! listeners, JSON, a record file and a protocol that outlives module builds.
//!
//! Each held host has, in `<module data>/holders/` (owner-only):
//! - `<host id>.json`, the holder record ([`record`]): written first by the module that
//!   launches the holder, before it releases the holder, and only by the holder after that;
//! - `<host id>.secret`, which the holder creates when it starts and a module instance
//!   reads to prove itself on the control protocol ([`secret`]);
//! - `<host id>.stop-report` (JSON), the keeper's stop report: the host's direct children
//!   before each signal of a stop, which nothing signals;
//! - `<host id>.holder.log` and `<host id>.host.log`, the stderr of the holder and keeper
//!   and the output of the host.
//!
//! The launch, in order ([`launch`] on the module's side, [`process`] on the holder's):
//! 1. The module spawns the holder and hands it the launch spec on its stdin.
//! 2. The holder creates its secret, binds its control listener and announces the
//!    listener on its stdout.
//! 3. The module captures the holder's identity and writes the first record, naming the
//!    holder, the host id and the control endpoint, then releases the holder on its stdin.
//!    A holder whose stdin ends before the release exits and launches nothing.
//! 4. The holder launches the keeper, records the keeper's identity, asks the keeper to fork
//!    the host, records the host's identity, and only then lets the host run (START).
//!
//! A kill of the module, the holder or the keeper at any point leaves either no host and a
//! record whose recorded processes are all proven gone, or a recorded host a later module
//! instance can adopt. A missing keeper identity means no keeper or host ran; a missing host
//! identity means no host ran.

pub mod client;
pub mod host_calls;
mod overrides;
pub mod plugin;
pub mod process;
pub mod protocol;
pub mod proxy;
pub mod record;
pub mod secret;

pub use client::{launch, HolderLaunch, LaunchError, LaunchSpec};

/// The hidden first argument that runs this image as a holder.
pub const HOLDER_ARGUMENT: &str = "--internal-thalamus-holder";

/// The control protocol this build speaks, newest first. A holder can outlive many module
/// builds, so a build keeps serving older versions while any holder may still speak them.
pub const HOLDER_PROTOCOLS: &[&str] = &[protocol::HOLDER_PROTOCOL];

/// The keeper protocol: the host supervisor's, whose launch arguments and startup words
/// the holder and its keeper share.
pub const KEEPER_PROTOCOL: &str = thalamus_host_supervisor::SUPERVISOR_PROTOCOL;

/// The folder of holder records and secrets inside the module's data folder.
pub fn holders_dir(data: &std::path::Path) -> std::path::PathBuf {
    data.join("holders")
}

/// Run this process as a holder when its first argument asks for it. Call it in `main`
/// right after the supervisor entry, before configuration, logging or a runtime.
pub fn holder_entry() -> Option<i32> {
    let mut args = std::env::args_os();
    args.next();
    if args.next().as_deref() != Some(std::ffi::OsStr::new(HOLDER_ARGUMENT)) {
        return None;
    }
    if args.next().as_deref() != Some(std::ffi::OsStr::new(&crate::supervisor_build_identity())) {
        eprintln!("holder_version_skew");
        return Some(thalamus_host_supervisor::VERSION_SKEW_EXIT_CODE);
    }
    Some(process::run())
}
