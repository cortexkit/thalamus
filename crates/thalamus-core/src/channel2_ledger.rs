//! Remembering which pressure notice reached the provider, until the next request can say so.
//!
//! The compaction module keeps serving a notice until this gateway reports it delivered,
//! and the report rides the NEXT request for the same conversation. So between the pass
//! that carried the notice and the pass that reports it, one fact has to survive here: the
//! id of the notice that actually reached the provider.
//!
//! Deliberately in memory and deliberately small. The durable record of an undelivered
//! notice belongs to the module, which re-serves it byte for byte until the report
//! arrives; a second durable copy here would be a second place for the two to disagree.
//! Losing this map costs a redelivery, which is the behaviour the contract already
//! defines for a gateway restart.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

/// How long an unreported delivery is kept before it is assumed abandoned.
///
/// Only reached when a conversation goes quiet immediately after receiving a notice, in
/// which case the module re-serves on whatever pass eventually arrives. Long enough that
/// an ordinary pause between turns never drops one.
const IDLE_TTL: Duration = Duration::from_secs(30 * 60);

#[derive(Debug, Clone)]
struct Entry {
    directive_id: String,
    recorded_at: Instant,
}

/// Delivered-but-unreported notice ids, keyed by exact conversation key.
#[derive(Debug, Clone, Default)]
pub struct Channel2Ledger {
    inner: Arc<Mutex<HashMap<String, Entry>>>,
}

impl Channel2Ledger {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record that the notice `directive_id` reached the provider for `conversation_key`.
    ///
    /// Called only after the upstream send succeeded. Recording earlier would let a pass
    /// that was refused, fenced or held report a delivery that never happened, and the
    /// module would stop serving a notice no model ever saw -- the one failure its
    /// re-serve cannot repair.
    pub fn record_delivered(&self, conversation_key: &str, directive_id: &str) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.insert(
            conversation_key.to_string(),
            Entry {
                directive_id: directive_id.to_string(),
                recorded_at: Instant::now(),
            },
        );
    }

    /// Take the id to report for `conversation_key`, if one is waiting.
    ///
    /// Taking rather than reading: once reported, this gateway stops claiming the same
    /// delivery on every later request. If the reporting pass never reaches the module the
    /// notice is simply re-served and delivered again, which is the same at-least-once
    /// shape the reduction commands use.
    pub fn take_pending_report(&self, conversation_key: &str) -> Option<String> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard
            .remove(conversation_key)
            .filter(|entry| entry.recorded_at.elapsed() < IDLE_TTL)
            .map(|entry| entry.directive_id)
    }

    /// Drop entries whose conversation went quiet before reporting.
    pub fn sweep(&self) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.retain(|_, entry| entry.recorded_at.elapsed() < IDLE_TTL);
    }

    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_recorded_delivery_is_reported_once_and_then_forgotten() {
        let ledger = Channel2Ledger::new();
        ledger.record_delivered("conv", "d-1");

        assert_eq!(ledger.take_pending_report("conv").as_deref(), Some("d-1"));
        assert_eq!(
            ledger.take_pending_report("conv"),
            None,
            "reporting twice would keep claiming a delivery already settled"
        );
    }

    /// Two conversations must not read each other's notices: reporting one conversation's
    /// delivery against another would settle a notice the other never received, and the
    /// module would stop serving it.
    #[test]
    fn conversations_do_not_read_each_others_deliveries() {
        let ledger = Channel2Ledger::new();
        ledger.record_delivered("parent", "d-parent");
        ledger.record_delivered("parent\u{241f}sub\u{241f}0", "d-sub");

        assert_eq!(
            ledger.take_pending_report("parent").as_deref(),
            Some("d-parent")
        );
        assert_eq!(
            ledger
                .take_pending_report("parent\u{241f}sub\u{241f}0")
                .as_deref(),
            Some("d-sub")
        );
    }

    /// A conversation that receives a second notice before reporting the first reports the
    /// newer one. The older is superseded rather than queued: the module serves one notice
    /// at a time, so an id it has already replaced would settle nothing.
    #[test]
    fn a_newer_notice_supersedes_one_not_yet_reported() {
        let ledger = Channel2Ledger::new();
        ledger.record_delivered("conv", "old");
        ledger.record_delivered("conv", "new");

        assert_eq!(ledger.take_pending_report("conv").as_deref(), Some("new"));
    }

    #[test]
    fn an_unknown_conversation_reports_nothing() {
        let ledger = Channel2Ledger::new();
        assert_eq!(ledger.take_pending_report("never-seen"), None);
    }
}
