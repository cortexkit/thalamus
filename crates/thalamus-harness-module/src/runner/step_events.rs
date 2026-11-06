//! The publisher the runner's turn events (`turn_events`) are queued on once the write
//! that records them commits.
use super::Runner;
use crate::session_events::Publisher;
use std::sync::Arc;

impl Runner {
    pub(crate) fn set_step_publisher(&self, publisher: Arc<Publisher>) {
        *self
            .store
            .step_publisher
            .write()
            .unwrap_or_else(|p| p.into_inner()) = Some(publisher);
    }
}
