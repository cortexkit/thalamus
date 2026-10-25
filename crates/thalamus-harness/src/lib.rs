//! Host-independent harness contracts and launch-only process ownership.
//! `owner_watch` supervises private hosts when their module's owner socket closes.
pub mod background;
pub mod contract;
pub mod files;
pub mod frozen_ref;
pub mod high_water;
pub mod ledger;
pub mod liveness;
pub mod mc_ui;
pub mod mcp_front;
pub mod owner_watch;
pub mod process_identity;
pub mod read_surface;
pub mod session_events;
#[cfg(all(unix, any(test, feature = "test-support")))]
pub mod test_support;

pub use contract::*;
pub use ledger::{Ledger, LedgerError, LedgerRefusal};
pub mod agent_data;
