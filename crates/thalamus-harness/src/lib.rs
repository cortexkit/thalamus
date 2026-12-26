//! Host-independent harness contracts and launch-only process ownership.
//! `owner_watch` supervises private hosts when their module's owner socket closes.
pub mod background;
pub mod contract;
pub mod files;
pub mod frozen_ref;
pub mod high_water;
pub mod ledger;
pub mod memory;
pub mod os_account;
pub mod owner_watch;
pub mod process_identity;
pub mod read_surface;
#[cfg(windows)]
pub mod registry;
pub mod session_events;
#[cfg(any(all(unix, test), all(any(unix, windows), feature = "test-support")))]
pub mod test_support;
#[cfg(windows)]
pub mod windows_pipe;

pub use contract::*;
pub use ledger::{Ledger, LedgerError, LedgerRefusal};
pub mod agent_data;
