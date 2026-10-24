//! Private hosts outlive neither their owner socket nor their own process group leader.
//!
//! The module re-execs its hidden entry before supervising a host. Its listeners,
//! store handles, allocator state and runtime do not survive into the supervisor.

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod unix;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) use unix::{supervisor_target, OwnerWatch, PreparedWatch};
