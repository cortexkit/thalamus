//! The plugins' report queues (design §3, "Outbox"). A plugin that can't reach the module
//! keeps its step refusals and render reports in a durable queue, keyed by run, step and
//! attempt, and sends the queue to the module first when it attaches again. The module
//! applies each entry once and acknowledges it; an entry made before the store was
//! restored is acknowledged as discarded and never applied.
//!
//! A plugin says whether it keeps a queue: Pi's extension in its open, OpenCode 2's plugin
//! in every request. Only for a session whose plugin said so does this instance's recovery
//! of the session wait for the queue to drain, so that no run is sealed and nothing is
//! dispatched before the reports the plugin holds are applied. A plugin that says nothing
//! (an older one, or a rolled-back one) is served as before and never waited for.
use super::*;
use std::collections::{BTreeSet, HashMap};

/// Where a session's plugin's declaration that it keeps a report queue is kept, among the
/// session's request answers.
const DECLARED: &str = "outbox.declared";

/// Where each applied report's acknowledgement is kept, among the session's request
/// answers, by the report's key.
const ACKED: &str = "outbox.acked";

/// How long a session's recovery waits for its plugin's report queue: the plugins' own
/// bound on a module outage, past which they stop waiting and queue their reports.
pub(crate) const DRAIN_BOUND: std::time::Duration = std::time::Duration::from_secs(300);

/// The report queues this instance has heard of.
#[derive(Default)]
pub(crate) struct Outboxes {
    /// Each session's plugin's declaration, as last read or written.
    declared: Mutex<HashMap<String, bool>>,
    /// Sessions whose plugin's queue has drained since this instance started.
    drained: Mutex<BTreeSet<String>>,
    changed: tokio::sync::Notify,
}

/// A queued report's key: the run the module named for it, the plugin's step in that run
/// and its attempt at that step.
fn key(entry: &Value) -> Option<String> {
    let key = &entry["key"];
    let run_id = key["run_id"]
        .as_str()
        .filter(|run| run.len() <= 128 && !run.chars().any(char::is_control))?;
    let step = key["step"].as_u64()?;
    let attempt = key["attempt"].as_u64()?;
    Some(format!("{run_id}/{step}/{attempt}"))
}

impl Runner {
    /// The token a plugin keeps with each report it queues, which says which store the
    /// report was made against: it changes only when the store is found restored (the
    /// store's restore epoch), never on an ordinary restart. Opaque to the plugin.
    pub(crate) fn store_epoch_token(&self) -> String {
        use sha2::{Digest, Sha256};
        match self.store.epoch() {
            None => "none".to_owned(),
            Some(epoch) => Sha256::digest(epoch.as_bytes())[..16]
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect(),
        }
    }

    /// Record whether the plugin serving `session_ref` keeps a report queue. Written only
    /// when it changes; kept under the store's restore epoch, so a restored store forgets
    /// it until the plugin says so again.
    pub(crate) fn declare_outbox(&self, session_ref: &str, declared: bool) {
        if self.outbox_declared(session_ref) == declared {
            return;
        }
        let epoch = self.store.epoch();
        let written = self.store.write(session_ref, |tx| {
            if declared {
                tx.keep_request_answer(
                    DECLARED,
                    "plugin",
                    &json!({"declared": true}),
                    epoch.as_deref(),
                    None,
                    crate::now().0,
                )
            } else {
                tx.forget_request_answer(DECLARED, "plugin")
            }
        });
        match written {
            Ok(()) => {
                self.outbox
                    .declared
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(session_ref.to_owned(), declared);
                self.outbox.changed.notify_waiters();
            }
            Err(error) => {
                tracing::warn!(target: "runner", session = %session_ref, %error, declared,
                    "a plugin's report queue declaration could not be kept");
            }
        }
    }

    /// Whether the plugin serving `session_ref` said it keeps a report queue.
    pub(crate) fn outbox_declared(&self, session_ref: &str) -> bool {
        if let Some(declared) = self
            .outbox
            .declared
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
        {
            return *declared;
        }
        let epoch = self.store.epoch();
        let declared = self
            .store
            .read(session_ref, |tx| {
                tx.request_answer(DECLARED, "plugin", epoch.as_deref(), None)
            })
            .ok()
            .flatten()
            .is_some();
        self.outbox
            .declared
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(session_ref.to_owned(), declared);
        declared
    }

    /// Until the plugin of `session_ref` has sent its report queue to this instance, when
    /// that plugin said it keeps one, and at most `bound`.
    pub(crate) async fn await_outbox(&self, session_ref: &str, bound: std::time::Duration) {
        let deadline = tokio::time::Instant::now() + bound;
        loop {
            let changed = self.outbox.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if !self.outbox_declared(session_ref)
                || self
                    .outbox
                    .drained
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .contains(session_ref)
            {
                return;
            }
            if tokio::time::timeout_at(deadline, changed).await.is_err() {
                tracing::warn!(target: "runner", session = %session_ref,
                    "a plugin that keeps a report queue didn't send it within the outage bound; the session is recovered without it");
                return;
            }
        }
    }

    /// Apply the plugin's queued reports for `session_ref`, in order, with `apply`, and
    /// answer one acknowledgement for each: `acked` once applied, now or before;
    /// `discarded`, never applied, for a report made against a store since restored;
    /// `refused` for an entry that can't be read or applied, which the plugin drops. The
    /// session's queue counts as drained from then on.
    pub(crate) async fn drain_outbox<F, Fut>(
        &self,
        session_ref: &str,
        entries: &[Value],
        mut apply: F,
    ) -> Value
    where
        F: FnMut(Value) -> Fut,
        Fut: std::future::Future<Output = Result<(), &'static str>>,
    {
        let token = self.store_epoch_token();
        let epoch = self.store.epoch();
        let mut acks = Vec::with_capacity(entries.len());
        for entry in entries {
            let Some(key) = key(entry) else {
                acks.push(json!({"refused": "invalid_request"}));
                continue;
            };
            if entry["store_epoch"]
                .as_str()
                .is_some_and(|made| made != token)
            {
                tracing::info!(target: "runner", session = %session_ref, %key,
                    "a queued report made before the store was restored is discarded");
                acks.push(json!({"discarded": true}));
                continue;
            }
            let acked = self
                .store
                .read(session_ref, |tx| {
                    tx.request_answer(ACKED, &key, epoch.as_deref(), None)
                })
                .ok()
                .flatten()
                .is_some();
            if acked {
                acks.push(json!({"acked": true}));
                continue;
            }
            match apply(entry.clone()).await {
                Ok(()) => {
                    if let Err(error) = self.store.write(session_ref, |tx| {
                        tx.keep_request_answer(
                            ACKED,
                            &key,
                            &json!({"acked": true}),
                            epoch.as_deref(),
                            None,
                            crate::now().0,
                        )
                    }) {
                        tracing::warn!(target: "runner", session = %session_ref, %key, %error,
                            "a queued report's acknowledgement could not be kept");
                    }
                    acks.push(json!({"acked": true}));
                }
                Err(reason) => acks.push(json!({"refused": reason})),
            }
        }
        self.outbox
            .drained
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(session_ref.to_owned());
        self.outbox.changed.notify_waiters();
        json!({"acks": acks})
    }

    /// The stored live `harness` session whose host names it `native`, for a plugin's
    /// report queue that comes before this instance hosts the session again.
    pub(crate) fn live_native_session(
        &self,
        harness: &str,
        native: &str,
    ) -> Result<Option<String>, Error> {
        for session_ref in self.store.session_refs()? {
            let Ok(Some(session)) = self
                .store
                .snapshot(&session_ref, |tx| tx.session::<SessionRecord>())
            else {
                continue;
            };
            let Some(host) = &session.host else {
                continue;
            };
            if session.harness == harness
                && host.id.0 == native
                && session.ended_reason.is_none()
                && session.expired_at.is_none()
            {
                return Ok(Some(session_ref));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests;
