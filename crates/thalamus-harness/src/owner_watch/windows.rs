use crate::process_identity::{windows, IdentityError, ProcessIdentity};
use std::io;
use std::os::windows::io::OwnedHandle;
use windows_sys::Win32::System::Threading::INFINITE;

/// A keeper's watch on its owner. Waiting needs no control socket and continues to
/// refer to the same process even after the owner exits.
#[derive(Debug)]
pub struct OwnerWatch(Option<OwnedHandle>);

impl OwnerWatch {
    /// Watches the process named by a launch record. If the owner is already gone or
    /// the PID now belongs to another process, the watch is ready immediately.
    /// When the daemon retains the module's job across a restart, the keeper and host
    /// must survive the old owner's exit. Otherwise the keeper waits here before
    /// starting its host's stop ladder.
    pub fn open(owner: &ProcessIdentity) -> Result<Self, IdentityError> {
        Ok(Self(windows::open_recorded(owner)?))
    }

    /// Whether the owner has exited, without blocking.
    pub fn has_exited(&self) -> io::Result<bool> {
        match &self.0 {
            Some(process) => windows::wait_for_process(process, 0),
            None => Ok(true),
        }
    }

    /// Blocks until the owner exits.
    pub fn wait(&self) -> io::Result<()> {
        if let Some(process) = &self.0 {
            windows::wait_for_process(process, INFINITE)?;
        }
        Ok(())
    }
}
