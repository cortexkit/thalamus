//! A plugin that can't reach the module keeps its step refusals and render reports in a
//! durable queue, keyed by run, step and attempt, and sends the queue to the module first
//! when it attaches again. The module skips an entry if its acknowledgement is still
//! stored. The store's epoch changes on restore, so the module discards reports that
//! carry an epoch token that no longer matches.
//!
//! A plugin says whether it keeps a queue: Pi's extension in its open, OpenCode 2's plugin
//! in every request. Recovery waits for a declared queue on an attached host with a live
//! run. It can proceed without a drain after the wait expires, or immediately if the
//! OpenCode 2 queue is already empty or this instance started the host's process itself:
//! the process that kept the queue is gone then, and its refusals no longer end a run. Older plugins that do not declare a queue do not
//! trigger the wait.
use super::*;
use std::collections::{BTreeSet, HashMap};

/// Where a session's plugin's declaration that it keeps a report queue is kept, among the
/// session's request answers.
const DECLARED: &str = "outbox.declared";

/// How long a session's recovery waits for its plugin's report queue: the plugins' own
/// bound on a module outage, past which they stop waiting and queue their reports.
pub const DRAIN_BOUND: std::time::Duration = std::time::Duration::from_secs(300);

/// The report queues this instance has heard of.
#[derive(Default)]
pub(crate) struct Outboxes {
    /// Each session's plugin's declaration, as last read or written.
    declared: Mutex<HashMap<String, bool>>,
    /// Sessions whose plugin's queue has drained since this instance started.
    drained: Mutex<BTreeSet<String>>,
    /// Each queue gets one wait budget per module instance, including recovery retries.
    waits: Mutex<BTreeMap<String, tokio::time::Instant>>,
    timed_out: Mutex<BTreeSet<String>>,
    changed: tokio::sync::Notify,
    /// Each report applied, by session and key, for a test that counts them, and every
    /// answer given to a queue, by session.
    #[cfg(any(test, feature = "test-seams"))]
    applied: Mutex<Vec<(String, String)>>,
    #[cfg(any(test, feature = "test-seams"))]
    answered: Mutex<Vec<(String, Value)>>,
}

/// A queued report's key: its kind (a step's refusal and its render report are two
/// reports), the run the module named for it, the plugin's step in that run and its
/// attempt at that step.
fn key(entry: &Value) -> Option<String> {
    let kind = entry["kind"]
        .as_str()
        .filter(|kind| matches!(*kind, "refused" | "rendered"))?;
    let key = &entry["key"];
    let run_id = key["run_id"]
        .as_str()
        .filter(|run| run.len() <= 128 && !run.chars().any(char::is_control))?;
    let step = key["step"].as_u64()?;
    let attempt = key["attempt"].as_u64()?;
    Some(format!("{kind}/{run_id}/{step}/{attempt}"))
}

impl Runner {
    /// The token a plugin keeps with each report it queues, which says which store the
    /// report was made against: it changes only when the store is found restored (the
    /// store's restore epoch), never on an ordinary restart. Opaque to the plugin.
    pub fn store_epoch_token(&self) -> String {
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
    pub fn declare_outbox(&self, session_ref: &str, declared: bool) {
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
    pub fn outbox_declared(&self, session_ref: &str) -> bool {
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

    /// Each report this instance applied, by session and key.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn outbox_applied(&self) -> Vec<(String, String)> {
        self.outbox.applied.lock().unwrap().clone()
    }

    /// Every queue this instance was sent, with its answers, by session.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn outbox_answered(&self) -> Vec<(String, Value)> {
        self.outbox.answered.lock().unwrap().clone()
    }

    /// Whether the plugin of `session_ref` said it keeps a report queue that hasn't reached
    /// this instance yet.
    pub fn awaits_outbox(&self, session_ref: &str) -> bool {
        self.outbox_declared(session_ref)
            && !self
                .outbox
                .drained
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(session_ref)
    }

    pub fn note_outbox_drained(&self, session_ref: &str) {
        self.outbox
            .drained
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(session_ref.to_owned());
        self.outbox.changed.notify_waiters();
    }

    /// The deadline of a queue still awaited before recovery may take an I/O slot.
    /// An unattached holder cannot deliver its plugin's queue to this instance; its
    /// runs stay open anyway, and the endpoint still requires a drain after attachment.
    pub async fn outbox_recovery_deadline(
        &self,
        session_ref: &str,
        bound: std::time::Duration,
    ) -> Option<tokio::time::Instant> {
        if !self.awaits_outbox(session_ref)
            || !self.has_live_run(session_ref)
            || self
                .outbox
                .timed_out
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(session_ref)
        {
            return None;
        }
        if self
            .session(session_ref)
            .ok()
            .flatten()
            .is_some_and(|session| {
                self.host_for(&session).is_ok_and(|host| {
                    host.held_classification(&session.key) != host::HeldClassification::Attached
                        // The process that kept the queue is gone. A new one hands the queue
                        // over before the session's next request, which this recovery has to
                        // bring about, so waiting for the queue would only run out the bound.
                        || host.plugin_since_ms(&session.key).is_some()
                })
            })
        {
            return None;
        }
        let deadline = *self
            .outbox
            .waits
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(session_ref.to_owned())
            .or_insert_with(|| tokio::time::Instant::now() + bound);
        // File metadata can block on a filesystem; it must not occupy an async worker.
        let runner = self.self_ref.upgrade()?;
        let reference = session_ref.to_owned();
        if tokio::task::spawn_blocking(move || runner.opencode2_outbox_is_empty(&reference))
            .await
            .unwrap_or(false)
        {
            self.outbox
                .drained
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(session_ref.to_owned());
            self.outbox.changed.notify_waiters();
            return None;
        }
        if tokio::time::Instant::now() >= deadline {
            if self
                .outbox
                .timed_out
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(session_ref.to_owned())
            {
                tracing::warn!(target: "runner", session = %session_ref,
                    "a plugin that keeps a report queue didn't send it within the outage bound; the session is recovered without it");
            }
            return None;
        }
        Some(deadline)
    }

    pub(crate) fn outbox_changed(&self) -> tokio::sync::futures::Notified<'_> {
        self.outbox.changed.notified()
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub async fn await_outbox(&self, session_ref: &str, bound: std::time::Duration) {
        loop {
            let changed = self.outbox.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let Some(deadline) = self.outbox_recovery_deadline(session_ref, bound).await else {
                return;
            };
            tokio::select! { _ = changed => {}, _ = tokio::time::sleep_until(deadline) => {} }
        }
    }

    fn opencode2_outbox_is_empty(&self, session_ref: &str) -> bool {
        let Ok(Some(session)) = self
            .store
            .read(session_ref, |tx| tx.session::<SessionRecord>())
        else {
            return false;
        };
        let Some(store::harness_content::ContentLocator::Opencode2 { server, session }) =
            session.content
        else {
            return false;
        };
        // The plugin uses encodeURIComponent for the native session's file name.
        let mut name = String::new();
        for byte in session.bytes() {
            if byte.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&byte) {
                name.push(char::from(byte));
            } else {
                use std::fmt::Write;
                write!(name, "%{byte:02X}").expect("writing to a string");
            }
        }
        let file = std::path::Path::new(&server)
            .join("state/thalamus-outbox")
            .join(format!("{name}.jsonl"));
        match std::fs::metadata(file) {
            Ok(metadata) => metadata.is_file() && metadata.len() == 0,
            Err(error) => error.kind() == std::io::ErrorKind::NotFound,
        }
    }

    /// Apply the plugin's queued reports for `session_ref`, in order, with `apply`, and
    /// answer one acknowledgement for each: `acked` once applied, now or before;
    /// `discarded`, never applied, for a report made against a store since restored;
    /// `refused` for an entry that can't be read or applied. The plugin drops permanent
    /// refusals but retains `shim_unavailable` until responsibility can transfer to the
    /// store. Recovery proceeds only when the queue has no transient refusals.
    pub async fn drain_outbox<F, Fut>(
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
        let plugin_since = self
            .session(session_ref)
            .ok()
            .flatten()
            .and_then(|session| {
                self.host_for(&session)
                    .ok()
                    .and_then(|host| host.plugin_since_ms(&session.key))
            });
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
                .read(session_ref, |tx| tx.report_acked(&key, epoch.as_deref()))
                .unwrap_or(false);
            if acked {
                acks.push(json!({"acked": true}));
                continue;
            }
            // Refusals transfer responsibility to the store in the same write as their
            // acknowledgement; no in-memory callback can make that transfer durable.
            let refused = entry["kind"] == "refused";
            // The turn whose step a process refused ended with that process. If its run is
            // still open, it has gone on since, and the old refusal must not end it.
            if refused
                && plugin_since.is_some_and(|since| {
                    entry["made_at_ms"]
                        .as_u64()
                        .is_some_and(|made| made < since)
                })
            {
                tracing::info!(target: "runner", session = %session_ref, %key,
                    reason = entry["reason"].as_str().unwrap_or_default(),
                    "a step refusal queued by a host process that is gone is discarded");
                acks.push(json!({"discarded": true}));
                continue;
            }
            let applied = if refused {
                validate_refusal(entry)
            } else {
                apply(entry.clone()).await
            };
            match applied {
                Ok(()) => {
                    if let Err(error) = self.store.write(session_ref, |tx| {
                        if refused {
                            tx.refuse_queued_step(entry, self.now())?;
                        }
                        tx.keep_report_ack(&key, epoch.as_deref(), crate::now().0)
                    }) {
                        tracing::warn!(target: "runner", session = %session_ref, %key, %error,
                            "a queued report's acknowledgement could not be kept");
                        acks.push(json!({"refused": "shim_unavailable"}));
                        continue;
                    }
                    if refused {
                        // The plugin could not render the step and sent the model nothing.
                        // Only this line says so outside the host's own log: the run ends
                        // with the reason alone. `detail` names what failed, by message
                        // id, never message text.
                        let detail: String = entry["detail"]
                            .as_str()
                            .unwrap_or_default()
                            .chars()
                            .take(300)
                            .collect();
                        tracing::warn!(target: "runner", session = %session_ref, %key,
                            reason = entry["reason"].as_str().unwrap_or_default(), %detail,
                            "the host's plugin refused a model step; its run ends with the reason");
                    }
                    #[cfg(any(test, feature = "test-seams"))]
                    self.outbox
                        .applied
                        .lock()
                        .unwrap()
                        .push((session_ref.to_owned(), key.clone()));
                    acks.push(json!({"acked": true}));
                }
                Err(reason) => acks.push(json!({"refused": reason})),
            }
        }
        let queued = entries.iter().filter_map(key).collect();
        if let Err(error) = self
            .store
            .write(session_ref, |tx| tx.retain_report_acks(&queued))
        {
            tracing::warn!(target: "runner", session = %session_ref, %error,
                "acknowledgements absent from the plugin's queue could not be pruned");
        }
        if !acks.iter().any(|ack| ack["refused"] == "shim_unavailable") {
            self.note_outbox_drained(session_ref);
        } else {
            self.outbox.changed.notify_waiters();
        }
        #[cfg(any(test, feature = "test-seams"))]
        self.outbox.answered.lock().unwrap().push((
            session_ref.to_owned(),
            json!({"entries": entries, "acks": acks}),
        ));
        json!({"acks": acks})
    }

    /// The stored live `harness` session whose host names it `native`, for a plugin's
    /// report queue that comes before this instance hosts the session again.
    pub fn live_native_session(
        &self,
        harness: &str,
        native: &str,
    ) -> Result<Option<String>, Error> {
        Ok(self.store.live_native_session(harness, native))
    }

    /// Whether `session_ref` has a run that is active, or pending its prompt.
    pub fn has_live_run(&self, session_ref: &str) -> bool {
        self.store
            .read(session_ref, |tx| {
                Ok(tx
                    .live_runs::<RunRecord>()?
                    .iter()
                    .any(|run| run.state == "active" || run.state == "pending"))
            })
            // A session whose runs can't be read is waited for, as one with a run would be.
            .unwrap_or(true)
    }

    /// Placement's idle status includes prompts already accepted but not yet running.
    /// An unreadable session yields no count, never a false report of idle.
    pub fn placement_live_runs(&self) -> Option<usize> {
        self.store.placement_live_runs().ok()
    }

    /// A step refusal the plugin queued (`entry`), recorded against the run it names and
    /// no other: the run's end then carries its reason. A run that has ended keeps the end
    /// it has. An entry that names no run (the plugin knew none) is the newest live run's
    /// only if that run had started when the plugin queued it (`made_at_ms`, by the
    /// plugin's clock): a run started later, such as the next one after an idle session's
    /// restart, never counts it as its own.
    pub fn refuse_queued_step(&self, session_ref: &str, entry: &Value) -> Result<(), &'static str> {
        validate_refusal(entry)?;
        self.store
            .write(session_ref, |tx| tx.refuse_queued_step(entry, self.now()))
            .map_err(|_| "shim_unavailable")
    }
}

fn validate_refusal(entry: &Value) -> Result<(), &'static str> {
    let reason = entry["reason"].as_str().ok_or("invalid_request")?;
    if reason.is_empty()
        || reason.len() > 64
        || !reason.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')
    {
        return Err("invalid_request");
    }
    let run_id = entry["key"]["run_id"].as_str().ok_or("invalid_request")?;
    if reason == super::media_limits::TOO_LARGE {
        if run_id.is_empty() {
            return Err("invalid_request");
        }
        super::media_limits::refusal_detail(entry)?;
    }
    Ok(())
}

impl store::Tx<'_> {
    fn refuse_queued_step(&mut self, entry: &Value, now: u64) -> rusqlite::Result<()> {
        let reason = entry["reason"].as_str().expect("validated refusal reason");
        let named = entry["key"]["run_id"]
            .as_str()
            .expect("validated refusal run");
        if reason == super::media_limits::TOO_LARGE {
            let limit =
                super::media_limits::refusal_detail(entry).expect("validated media refusal detail");
            super::media_limits::end_refused_media_step(self, named, now, limit)?;
            return Ok(());
        }
        let made_at = entry["made_at_ms"].as_u64();
        let runs = self.live_runs::<RunRecord>()?;
        let live = |run: &&RunRecord| run.state == "active" || run.state == "pending";
        let run = if named.is_empty() {
            runs.iter()
                .rev()
                .filter(live)
                .find(|run| run.state == "active")
                .or_else(|| runs.iter().rev().find(live))
                .filter(|run| match (run.started_at, made_at) {
                    (Some(started), Some(made)) => started <= made,
                    (None, Some(_)) => false,
                    (_, None) => true,
                })
                .map(|run| run.run_id.clone())
        } else {
            runs.iter()
                .filter(live)
                .find(|run| run.run_id == named)
                .map(|run| run.run_id.clone())
        };
        if let Some(run_id) = run {
            self.set_step_refusal(
                Some(&super::StepRefusal {
                    run_id,
                    reason: reason.to_owned(),
                }),
                now,
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
