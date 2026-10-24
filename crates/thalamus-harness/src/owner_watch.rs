//! Private hosts outlive neither their owner socket nor their own process group leader.
//!
//! The watcher is forked in `pre_exec`, so it needs no separately installed executable.
//! Only async-signal-safe libc operations run in the supervisor: the module may have
//! other threads holding allocator or runtime locks when `Command` forks.

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod unix;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) use unix::{OwnerWatch, PreparedWatch};
