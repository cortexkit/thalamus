//! Host-independent harness contracts. No adapter, daemon, or process is wired here;
//! `process_identity` reads and signals processes a host has already launched.
pub mod background;
pub mod contract;
pub mod files;
pub mod high_water;
pub mod ledger;
pub mod liveness;
pub mod mc_ui;
pub mod mcp_front;
pub mod process_identity;
pub mod read_surface;
pub mod session_events;
#[cfg(all(unix, feature = "test-support"))]
pub mod test_support;

pub use contract::*;
pub use ledger::{Ledger, LedgerError, LedgerRefusal};
pub mod agent_data;
