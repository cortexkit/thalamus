//! A kernel watch on the module process's PID and a private supervisor own each host's cleanup.
//!
//! The module re-execs its hidden entry before supervising a host. Its listeners,
//! store handles, allocator state and runtime do not survive into the supervisor.

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod unix;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) use unix::{supervisor_target, OwnerWatch, PreparedWatch};

#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub use windows::OwnerWatch;
