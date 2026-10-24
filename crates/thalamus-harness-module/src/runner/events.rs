//! Keeping the runner's records in step with the host, retention, and the durable event
//! stream `session.subscribe` serves.
//!
//! [`Runner::observe_locked`] is the one place runner state moves on its own: it reads
//! each pending receipt from the ledger and the host's rows, and records deliveries,
//! run starts, run ends and new messages, each with its stream event in the same
//! transaction. It runs after every mutating op, before every read, and from the
//! watcher whenever a receipt changes or a second passes with work outstanding.
use super::read::{attribute, outcome, parse_rows, Row};
use super::send::delivered_for;
use super::*;
use cortexkit_role_llm_runner::subscribe::{kinds, SubscribeFrom};
use thalamus_harness::{
    contract::{DeliveryId, DeliveryOrigin, LandedVia},
    ledger::{LandedEvidence, NotSentReason, Receipt, ReceiptState, Timestamp},
};

const WATCH_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);
/// Events one subscription poll returns at most; the stream continues on the next poll.
pub const SUBSCRIBE_BATCH: usize = 256;
pub(super) const RECOVERY_CONCURRENCY: usize = 4;
pub(super) const RECOVERY_WAIT: std::time::Duration = std::time::Duration::from_secs(30);
// The daemon allows 25 seconds for module shutdown. Use at most five seconds to seal
// runs, leaving time to tear down hosts even if a session lock or observation
// stalls. Runs left unsealed are recorded as runner_crash at the next start.
const SHUTDOWN_SEAL_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);

fn interrupted_reason(recovering: bool, state: host::HostState, fallback: &str) -> String {
    if recovering {
        RUNNER_CRASH.into()
    } else if state == host::HostState::Ended {
        HOST_EXITED.into()
    } else {
        fallback.into()
    }
}

#[derive(Default)]
pub(super) struct Recovery {
    scan_needed: bool,
    running: bool,
    pending: BTreeSet<String>,
    active: BTreeSet<String>,
    priority: std::collections::VecDeque<String>,
    retries: BTreeMap<String, RecoveryRetry>,
}
struct RecoveryRetry {
    attempts: u32,
    last_error: String,
    next_attempt: tokio::time::Instant,
}

struct RecoveryPass<'a>(&'a Runner);
impl Drop for RecoveryPass<'_> {
    fn drop(&mut self) {
        let mut state = self.0.recovery.lock().unwrap_or_else(|p| p.into_inner());
        state.running = false;
        state.active.clear();
        drop(state);
        self.0.recovery_changed.notify_waiters();
    }
}

fn history_confirms(receipt: &Receipt, native_id: &str, rows: &[Row], files: &[Value]) -> bool {
    let Some(ids) = &receipt.host_metadata else {
        return false;
    };
    rows.iter().any(|row| {
        if row.id != ids.message_id.0 || row.role != "user" {
            return false;
        }
        let value: Value = serde_json::from_str(row.raw.get()).unwrap_or(Value::Null);
        let Some(parts) = value["parts"]
            .as_array()
            .filter(|p| p.len() == 1 + files.len())
        else {
            return false;
        };
        if !parts.iter().skip(1).zip(files).all(|(stored, file)| {
            thalamus_harness_opencode::runner::file_part_matches(
                stored,
                file,
                &ids.message_id.0,
                native_id,
            )
        }) {
            return false;
        }
        let part = &parts[0];
        value["info"]["sessionID"] == native_id
            && part["id"] == ids.part_id
            && part["messageID"] == ids.message_id.0
            && part["sessionID"] == native_id
            && part["type"] == "text"
            && part["text"].as_str().map(str::as_bytes) == Some(receipt.request.text.as_bytes())
            && part
                .get("synthetic")
                .and_then(Value::as_bool)
                .unwrap_or(false)
                == (receipt.request.origin == DeliveryOrigin::SystemNotice)
            && (part.get("synthetic").is_none() || part["synthetic"].is_boolean())
            && (part.get("ignored").is_none() || part["ignored"] == false)
    })
}

/// Whether a user row is completely written, so its first-seen bytes are final.
///
/// OpenCode 1.18.35 writes a user message as two kinds of record: the message first,
/// then each part (`createUserMessage`, packages/opencode/src/session/prompt.ts:1046-1047,
/// each a separate `MessageUpdated` / `PartUpdated` event, session/session.ts:629-643).
/// A history read between them returns the message with none or only some of its parts,
/// and user rows carry no completion time. A row is taken as complete when:
/// - the runner delivered it, and it holds exactly the delivered part, byte for byte
///   (the same check that confirms a landing);
/// - an assistant row answers it: OpenCode writes the parts before its loop starts the
///   step that answers them;
/// - or it is not the runner's, has parts, and the host is idle, so nothing is still
///   writing it.
fn user_row_complete(
    row: &Row,
    rows: &[Row],
    receipts: &BTreeMap<String, Receipt>,
    native_id: &str,
    state: host::HostState,
    files: impl Fn(&Receipt) -> Option<Vec<Value>>,
) -> bool {
    if rows
        .iter()
        .any(|r| r.role == "assistant" && r.parent.as_deref() == Some(row.id.as_str()))
    {
        return true;
    }
    if let Some(receipt) = receipts.get(&row.id) {
        return files(receipt).is_some_and(|files| {
            history_confirms(receipt, native_id, std::slice::from_ref(row), &files)
        });
    }
    let value: Value = serde_json::from_str(row.raw.get()).unwrap_or(Value::Null);
    state == host::HostState::Idle && value["parts"].as_array().is_some_and(|p| !p.is_empty())
}

/// Test-only record of what made the runner start a new lineage: the first stored row
/// that no longer matches the host, with its first-seen and current bytes summarised.
#[cfg(test)]
pub(crate) mod lineage_diagnostics {
    use super::*;
    use sha2::Digest;
    use std::sync::Mutex;

    static CHANGES: Mutex<Vec<(String, Value)>> = Mutex::new(Vec::new());

    fn summary(value: &Value) -> Value {
        let text = value.to_string();
        json!({
            "len": text.len(),
            "sha256": format!("{:x}", sha2::Sha256::digest(text.as_bytes())),
            "parts": value["parts"].as_array().map(Vec::len),
        })
    }

    /// The JSON paths (keys, and part indexes) whose values differ between two rows.
    fn differing(old: &Value, new: &Value, path: String, out: &mut Vec<String>) {
        match (old, new) {
            (Value::Object(a), Value::Object(b)) => {
                let keys: BTreeSet<&String> = a.keys().chain(b.keys()).collect();
                for key in keys {
                    let (x, y) = (
                        a.get(key).unwrap_or(&Value::Null),
                        b.get(key).unwrap_or(&Value::Null),
                    );
                    if x != y {
                        differing(x, y, format!("{path}.{key}"), out);
                    }
                }
            }
            (Value::Array(a), Value::Array(b)) if a.len() == b.len() => {
                for (i, (x, y)) in a.iter().zip(b).enumerate() {
                    if x != y {
                        differing(x, y, format!("{path}[{i}]"), out);
                    }
                }
            }
            _ => out.push(path),
        }
    }

    pub(crate) fn record(session_ref: &str, stored: &[Value], finished: &[&Row]) {
        for (index, old) in stored.iter().enumerate() {
            let new = finished
                .get(index)
                .map(|row| serde_json::from_str::<Value>(row.raw.get()).unwrap_or(Value::Null));
            let Some(new) = new else {
                CHANGES.lock().unwrap().push((
                    session_ref.to_owned(),
                    json!({"index": index, "mid": old["info"]["id"], "first_seen": summary(old), "current": null}),
                ));
                return;
            };
            if old["info"]["id"] != new["info"]["id"] || old["parts"] != new["parts"] {
                let mut keys = Vec::new();
                differing(old, &new, String::new(), &mut keys);
                CHANGES.lock().unwrap().push((
                    session_ref.to_owned(),
                    json!({"index": index, "mid": old["info"]["id"], "current_mid": new["info"]["id"], "role": old["info"]["role"], "first_seen": summary(old), "current": summary(&new), "differing": keys}),
                ));
                return;
            }
        }
    }

    /// Every lineage change recorded for `session_ref`.
    pub(crate) fn of(session_ref: &str) -> Vec<Value> {
        CHANGES
            .lock()
            .unwrap()
            .iter()
            .filter(|(s, _)| s == session_ref)
            .map(|(_, v)| v.clone())
            .collect()
    }
}

/// One open `session.subscribe`: the session it follows, the last event it served, and
/// the session's change signal.
#[derive(Clone, Debug)]
pub struct Subscription {
    pub session_ref: String,
    pub after: Option<Cursor>,
    changes: tokio::sync::watch::Receiver<u64>,
}

impl Runner {
    /// Seal unfinished runs before the module tears down its hosts. If teardown is
    /// killed before the shutdown write commits, startup recovery records a crash instead.
    pub(crate) async fn shutdown(&self) -> Result<(), Error> {
        let sealing = self.seal_shutdown_runs();
        tokio::time::timeout(SHUTDOWN_SEAL_BUDGET, sealing).await?
    }

    async fn seal_shutdown_runs(&self) -> Result<(), Error> {
        for session_ref in self.store.session_refs()? {
            let _guard = self.lock(&session_ref).await;
            self.observe_locked(&session_ref).await;
            let now = self.now();
            self.store.write(&session_ref, |tx| {
                let Some(session) = tx.session::<SessionRecord>()? else { return Ok(()); };
                for mut run in tx.runs::<RunRecord>()? {
                    if run.lineage == session.lineage && !run.terminal() {
                        run.state = "interrupted".into();
                        run.reason = Some(RUNNER_SHUTDOWN.into());
                        run.ended_at = Some(now);
                        tx.put_run(&run.run_id, &run)?;
                        tx.event(json!({"event":"run_ended", "run_id":run.run_id, "state":run.state, "reason":run.reason}));
                    }
                }
                Ok(())
            })?;
        }
        Ok(())
    }

    fn defer_recovery(&self, session_ref: &str, error: &Error) {
        let reason = error
            .downcast_ref::<super::recovery::Failure>()
            .map(|failure| failure.reason.clone())
            .unwrap_or_else(|| "recovery_failed".into());
        let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
        let attempts = state
            .retries
            .get(session_ref)
            .map_or(1, |retry| retry.attempts.saturating_add(1));
        let delay = 5u64
            .saturating_mul(1u64 << attempts.saturating_sub(1).min(6))
            .min(300);
        state.pending.insert(session_ref.into());
        state.retries.insert(
            session_ref.into(),
            RecoveryRetry {
                attempts,
                last_error: reason,
                next_attempt: tokio::time::Instant::now() + std::time::Duration::from_secs(delay),
            },
        );
    }

    /// A memory-only snapshot: health does no store or host I/O for recovery status.
    pub fn recovery_status(&self) -> Value {
        let state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
        let now = tokio::time::Instant::now();
        let pending: Vec<_> = state.pending.iter().map(|key| {
            let retry = state.retries.get(key);
            json!({"session_ref":key,"active":state.active.contains(key),
                "attempts":retry.map_or(0, |retry| retry.attempts),
                "last_error":retry.map(|retry| retry.last_error.as_str()),
                "retry_in_ms":retry.map_or(0, |retry| retry.next_attempt.saturating_duration_since(now).as_millis() as u64)})
        }).collect();
        json!({"scanning":state.scan_needed,"running":state.running,"pending":pending})
    }
    pub(super) async fn observe(&self, session_ref: &str) {
        let _guard = self.lock(session_ref).await;
        self.observe_locked(session_ref).await;
    }

    /// Bring `session_ref`'s records up to date. Callers hold its lock.
    pub(super) async fn observe_locked(&self, session_ref: &str) {
        match self.observe_inner(session_ref, false).await {
            Ok(host_state) => {
                self.observation_errors
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(session_ref);
                // Tags and notices follow every durable transcript write, and also catch
                // up after a crash between the write and them.
                let step = super::compaction::StepState::of_host(host_state);
                if let Err(error) = self.compaction_observed(session_ref, step).await {
                    tracing::warn!(target: "runner", reason = "compaction_observe_failed", error = %error, "tags or notices were not brought up to date");
                }
            }
            Err(error) => {
                self.observation_errors
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(session_ref.into(), error.to_string());
                tracing::warn!(target: "runner", reason = "observe_failed", error = %error, "runner state was not refreshed");
            }
        }
    }

    pub(super) fn observed(&self, session_ref: &str) -> Result<(), Refusal> {
        match self
            .observation_errors
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
        {
            Some(message) if message.contains("entry_storage_too_large") => Err(Refusal::new(
                "entry_storage_too_large",
                "a host entry exceeds the runner storage limit",
                None,
            )),
            Some(_) => Err(Refusal::transient("transcript observation failed")),
            None => Ok(()),
        }
    }

    /// Relaunch the private host for a lineage whose host this module no longer holds
    /// (after a module restart, say), resuming the same native session.
    async fn relaunch(
        &self,
        session_ref: &str,
        session: &mut SessionRecord,
    ) -> Result<(), super::recovery::Failure> {
        let _slot = self
            .relaunch_slots
            .acquire()
            .await
            .map_err(|_| super::recovery::Failure::transient("recovery_shutdown"))?;
        let mut launch = session.launch.clone();
        launch.open_id = {
            use sha2::{Digest, Sha256};
            let digest = Sha256::digest(format!(
                "{session_ref}:{}:{}",
                session.lineage_no, session.launches
            ));
            let mut bytes = [0u8; 16];
            bytes.copy_from_slice(&digest[..16]);
            uuid::Builder::from_random_bytes(bytes).into_uuid()
        };
        let launched = self
            .host
            .launch(&session.key, &launch, None)
            .await
            .map_err(|reply| super::recovery::Failure::refusal(&reply))?;
        if launched.registrations != session.registrations {
            self.host
                .stop(&session.key, &launched.session.id)
                .await
                .map_err(|_| super::recovery::Failure::transient("host_cleanup_unavailable"))?;
            return Err(super::recovery::Failure::refusal(
                &json!({"error":"plan_stale"}),
            ));
        }
        session.host = Some(launched.session);
        session.host_model = launched.model;
        session.launches += 1;
        Ok(())
    }

    /// Mark recovery before spawning it, so requests cannot race its initial scan.
    /// The frame loop owns and aborts this future on disconnect.
    pub(crate) fn background_recovery(
        self: &Arc<Self>,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        self.recovery
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .scan_needed = true;
        let runner = self.clone();
        async move {
            if let Err(error) = runner.recover_pending().await {
                tracing::warn!(target: "runner", reason = "recovery_scan_failed", error = %error, "startup recovery will retry from the watcher");
            }
            runner.wake.notify_waiters();
        }
    }

    /// A transient condition may clear and is retryable with the same request
    /// (llm-runner 0.3.2 CONTRACT.md §12.1, lines 1850 and 1856–1858).
    pub(super) fn recovery_ready(&self, session_ref: &str) -> Result<(), Refusal> {
        let state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
        if state.scan_needed || state.pending.contains(session_ref) {
            return Err(Refusal::transient(
                "the session is recovering after a module restart",
            ));
        }
        Ok(())
    }

    /// A requested session moves ahead of unstarted background work, never ahead
    /// of an already-running host. Notifications, not a timer, signal its completion.
    pub(super) async fn wait_for_recovery(
        &self,
        session_ref: &str,
        deadline: tokio::time::Instant,
    ) -> Result<(), Refusal> {
        tokio::time::timeout_at(deadline, async {
            let mut requested = false;
            loop {
                let changed = self.recovery_changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                {
                    let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
                    if !state.scan_needed && !state.pending.contains(session_ref) {
                        return;
                    }
                    if !requested
                        && !state.active.contains(session_ref)
                        && !state.priority.iter().any(|queued| queued == session_ref)
                    {
                        state.priority.push_back(session_ref.to_owned());
                    }
                }
                if !requested {
                    self.recovery_priority.notify_one();
                    self.wake.notify_one();
                    requested = true;
                }
                changed.await;
            }
        })
        .await
        .map_err(|_| {
            Refusal::transient("session recovery did not finish within the operation deadline")
        })
    }

    #[cfg(test)]
    pub(super) fn recovery_pass_active(&self) -> bool {
        let state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
        state.running || state.scan_needed
    }

    /// Explicit recovery is also used by restart tests without the wire loop.
    pub async fn recover(&self) -> Result<(), Error> {
        self.recovery
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .scan_needed = true;
        self.recover_pending().await
    }

    async fn recover_pending(&self) -> Result<(), Error> {
        use futures_util::{stream::FuturesUnordered, StreamExt};
        {
            let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
            if state.running {
                return Ok(());
            }
            state.running = true;
        }
        let _pass = RecoveryPass(self);
        let scan = self
            .recovery
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .scan_needed;
        if scan {
            let refs = self.store.session_refs()?;
            let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
            state.pending.extend(refs);
            state.scan_needed = false;
            drop(state);
            self.recovery_changed.notify_waiters();
        }
        let mut attempted = BTreeSet::new();
        let mut jobs = FuturesUnordered::new();
        loop {
            while jobs.len() < RECOVERY_CONCURRENCY {
                let next = {
                    let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
                    let mut priority = None;
                    for _ in 0..state.priority.len() {
                        let queued = state.priority.pop_front().expect("priority length checked");
                        if state.pending.contains(&queued)
                            && !attempted.contains(&queued)
                            && state.retries.get(&queued).is_none_or(|retry| {
                                retry.next_attempt <= tokio::time::Instant::now()
                            })
                        {
                            priority = Some(queued);
                            break;
                        } else if state.pending.contains(&queued) {
                            state.priority.push_back(queued);
                        }
                    }
                    let next = priority.or_else(|| {
                        state
                            .pending
                            .iter()
                            .find(|key| {
                                !attempted.contains(*key)
                                    && state.retries.get(*key).is_none_or(|retry| {
                                        retry.next_attempt <= tokio::time::Instant::now()
                                    })
                            })
                            .cloned()
                    });
                    if let Some(key) = &next {
                        state.active.insert(key.clone());
                    }
                    next
                };
                let Some(session_ref) = next else {
                    break;
                };
                attempted.insert(session_ref.clone());
                jobs.push(async move {
                    let result = self.recover_session(&session_ref).await;
                    (session_ref, result)
                });
            }
            if jobs.is_empty() {
                break;
            }
            let (session_ref, result) = tokio::select! {
                result = jobs.next() => result.expect("recovery jobs checked nonempty"),
                _ = self.recovery_priority.notified() => continue,
            };
            self.recovery
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .active
                .remove(&session_ref);
            if let Err(error) = result {
                self.defer_recovery(&session_ref, &error);
                tracing::warn!(target: "runner", reason = "session_recovery_failed", session_ref = %session_ref, error = %error, "session recovery will retry from the watcher");
            } else {
                let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
                state.pending.remove(&session_ref);
                state.retries.remove(&session_ref);
            }
            self.recovery_changed.notify_waiters();
        }
        Ok(())
    }

    /// One failed session never prevents another session's recovery. Its lock spans
    /// replay and sealing; its informational record commits before the first host I/O.
    async fn recover_session(&self, session_ref: &str) -> Result<(), Error> {
        let _guard = self.lock(session_ref).await;
        let Some(mut session) = self
            .store
            .read(session_ref, |tx| tx.session::<SessionRecord>())?
        else {
            return Ok(());
        };
        if session.expired_at.is_some() || self.expiry(session_ref, &session).is_some() {
            self.expire(session_ref, session).await?;
            return Ok(());
        }
        if session.ended_reason.is_some() {
            return Ok(());
        }
        self.store.write(session_ref, |tx| {
                let sends: Vec<SendRecord> = tx.sends()?;
                let runs: Vec<RunRecord> = tx.runs()?;
                let unhanded: Vec<_> = sends.iter().filter(|send| send.prompt.is_some())
                    .map(|send| &send.send_id).collect();
                let indeterminate: Vec<_> = runs.iter().flat_map(|run| &run.calls)
                    .filter(|call| call.outcome == "indeterminate")
                    .map(|call| &call.tool_call_id).collect();
                tx.event(json!({"event":"resume", "replays":"stored_transcript_and_receipts",
                    "redoes":{"host_admission":session.launch.native_id, "unhanded_sends":unhanded}, "indeterminate":indeterminate}));
                Ok(())
            })?;
        if let Err(failure) = self.relaunch(session_ref, &mut session).await {
            if !failure.permanent {
                return Err(failure.into());
            }
            session.ended_reason = Some(failure.reason);
        }
        self.store
            .write(session_ref, |tx| tx.put_session(&session, self.now()))?;
        self.seal_cut(session_ref, &mut session).await?;
        let host_state = self.observe_inner(session_ref, true).await?;
        self.compaction_observed(
            session_ref,
            super::compaction::StepState::of_host(host_state),
        )
        .await?;
        Ok(())
    }

    /// Reconcile host history and commit any replacement with its durable transition.
    /// Answers the host state the observation found, or `Unknown` when it has no usable
    /// one: it did not ask the host, or the host's state could not be read.
    async fn observe_inner(
        &self,
        session_ref: &str,
        recovering: bool,
    ) -> Result<host::HostState, Error> {
        let Some(mut session) = self
            .store
            .read(session_ref, |tx| tx.session::<SessionRecord>())?
        else {
            return Ok(host::HostState::Unknown);
        };
        if session.expired_at.is_some() {
            return Ok(host::HostState::Unknown);
        }
        // Compare OpenCode's whole history with the stored entries on every observation:
        // nothing yet proves that OpenCode left the earlier messages unchanged. Reading
        // only new messages needs such a proof first, for example OpenCode's own durable
        // record of message changes.
        let mut snapshot = self.store.snapshot(session_ref, |tx| {
            tx.temporary_full_snapshot(&session.lineage)
        })?;
        let mut crash_edits = self.store.read(session_ref, |tx| tx.crash_edits())?;
        let Some(host) = session.host.clone() else {
            return Ok(host::HostState::Unknown);
        };
        let mut state = self.host.state(&session.key, &host.id).await;
        if matches!(
            state,
            Err(thalamus_harness::read_surface::ReadError::NotAdmitted)
        ) && session.ended_reason.is_none()
        {
            match self.relaunch(session_ref, &mut session).await {
                Ok(()) => {
                    let host = session.host.clone().expect("relaunch sets the host");
                    state = self.host.state(&session.key, &host.id).await;
                }
                Err(failure) => {
                    if !failure.permanent {
                        let error: Error = failure.into();
                        if !self
                            .recovery
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .active
                            .contains(session_ref)
                        {
                            self.defer_recovery(session_ref, &error);
                        }
                        return Err(error);
                    }
                    session.ended_reason = Some(failure.reason);
                }
            }
        }
        let host = session.host.clone().expect("host checked above");
        let state = match state {
            _ if session.ended_reason.is_some() => host::HostState::Ended,
            Ok((state, _)) => state,
            Err(thalamus_harness::read_surface::ReadError::NotAdmitted) => host::HostState::Ended,
            Err(_) => host::HostState::Unknown,
        };
        let mut sends: Vec<SendRecord> = self.store.read(session_ref, |tx| tx.sends())?;
        let mut runs: Vec<RunRecord> = self.store.read(session_ref, |tx| tx.runs())?;
        let active_before: BTreeSet<_> = runs
            .iter()
            .filter(|r| r.state == "active")
            .map(|r| r.run_id.clone())
            .collect();
        #[cfg(feature = "runner-crash-hooks")]
        let closed_calls = |runs: &[RunRecord]| {
            runs.iter()
                .flat_map(|r| &r.calls)
                // A call with a result: neither unfinished in a finished row nor
                // still running in the row the host is writing.
                .filter(|c| c.outcome != "pending" && c.outcome != "indeterminate")
                .count()
        };
        #[cfg(feature = "runner-crash-hooks")]
        let closed_before = closed_calls(&runs);
        let mut events = Vec::new();
        let mut changed_sends = Vec::new();
        let mut changed_runs = BTreeSet::new();
        let now = self.now();
        let ceiling = match self.host.context_ceiling(&session.key, &host.id).await {
            Some(ceiling) => Some(ceiling),
            None => self.compaction_ceiling(session_ref),
        };
        // A refused model step ends only the run it belonged to. A record whose run is no
        // longer waiting (it ended, or the lineage moved on) is dropped unused.
        let refusal = self
            .compaction()
            .and_then(|compaction| compaction.step_refusal(session_ref));
        let refusal_live = refusal.as_ref().is_some_and(|refusal| {
            runs.iter().any(|r| {
                r.run_id == refusal.run_id
                    && r.lineage == session.lineage
                    && matches!(r.state.as_str(), "active" | "pending")
            })
        });
        if refusal.is_some() && !refusal_live {
            if let Some(compaction) = self.compaction() {
                compaction.set_step_refusal(session_ref, None);
            }
        }
        let refusal_error = refusal.filter(|_| refusal_live).map(|refusal| {
            (
                refusal.run_id,
                cortexkit_role_llm_runner::run::RunError::new(
                    "compaction",
                    format!("the model step was refused: {}", refusal.reason),
                    errors::provider_codes::COMPACTION_UNAVAILABLE,
                ),
            )
        });
        let mut refusal_reported = false;
        // Even an ended host may expose its persisted history. A failed read is not
        // an empty history and cannot prove that an uncertain POST never landed.
        let native_rows = match self.host.rows(&session.key, &host.id).await {
            Ok(rows) => {
                // Test builds count this whole-history read for the scaling benchmark.
                #[cfg(test)]
                crate::step_cost::history_read(&rows);
                Some(rows)
            }
            // Permanent relaunch refusal marks the session ended. Its durable transcript
            // remains readable, and its active runs must still be interrupted.
            Err(_) if session.ended_reason.is_some() => None,
            Err(_) => {
                return Err(super::recovery::Failure::transient("host_history_unavailable").into())
            }
        };
        let live_rows = if let Some(native_rows) = native_rows {
            if !crash_edits.is_empty() {
                self.store
                    .write(session_ref, |tx| tx.refresh_crash_positions(&native_rows))?;
                crash_edits = self.store.read(session_ref, |tx| tx.crash_edits())?;
            }
            Some(parse_rows(super::recovery::visible_rows(
                &crash_edits,
                native_rows,
            )))
        } else {
            None
        };
        for (index, send) in sends.iter_mut().enumerate() {
            if send.lineage != session.lineage || send.state != SendState::Accepted {
                continue;
            }
            if send.delivered.as_ref().is_some_and(|d| {
                d.is_delivered() || (d.r#as == "unknown" && send.reconcile_deadline_ms.is_none())
            }) {
                continue;
            }
            if let Some(ordered) = send.ordered.as_mut().filter(|_| send.delivery.is_empty()) {
                if ordered.expires_at_ms.is_some_and(|at| now >= at) {
                    send.state = SendState::Expired;
                    send.prompt = None;
                    changed_sends.push(index);
                    events.push(json!({"event": "send_expired", "send_id": send.send_id}));
                    continue;
                }
                if ceiling.is_some() {
                    continue;
                }
                let busy = state != host::HostState::Idle;
                let tool_due = busy && live_rows.as_deref().is_some_and(super::tool_result::due);
                let Some(mode) = super::delivery::choose(ordered, busy, tool_due) else {
                    continue;
                };
                if mode == cortexkit_role_llm_runner::delivery_order::Mode::ToolResult {
                    // Held for the model step that sends the tool result, which lands
                    // it (`tool_result_step`); a step without one leaves it here, and
                    // the next boundary falls through to the list's next mode.
                    continue;
                }
                let active = runs
                    .iter_mut()
                    .rev()
                    .find(|r| r.lineage == session.lineage && r.state == "active");
                if mode == cortexkit_role_llm_runner::delivery_order::Mode::Steer
                    && active.is_none()
                {
                    continue;
                }
                ordered.landed_as = Some(mode);
                send.delivery = if mode == cortexkit_role_llm_runner::delivery_order::Mode::Steer {
                    "steer"
                } else {
                    "queue"
                }
                .into();
                if let Some(active) = active.filter(|_| send.delivery == "steer") {
                    send.run_id = active.run_id.clone();
                    active.steers.push(send.send_id.clone());
                    changed_runs.insert(active.run_id.clone());
                } else {
                    runs.push(RunRecord {
                        held_calls: Vec::new(),
                        tag_rendered: session.render_tags,
                        directives: send.directives.clone().unwrap_or_default(),
                        run_id: send.run_id.clone(),
                        lineage: session.lineage.clone(),
                        send_id: send.send_id.clone(),
                        state: "pending".into(),
                        reason: None,
                        error: None,
                        context_ceiling: None,
                        calls: vec![],
                        call_cursors: BTreeMap::new(),
                        calls_lineage_changed: false,
                        start_message: None,
                        steers: vec![],
                        cancel_requested: false,
                        started_at: None,
                        ended_at: None,
                    });
                    changed_runs.insert(send.run_id.clone());
                }
                // Freeze the chosen mode and run before handing anything to the host.
                // Recovery must repeat this handoff, not choose a different boundary.
                self.store.write(session_ref, |tx| {
                    tx.put_send(&send.send_id, send)?;
                    for run in runs.iter().filter(|r| changed_runs.contains(&r.run_id)) {
                        tx.put_run(&run.run_id, run)?;
                    }
                    Ok(())
                })?;
                changed_sends.push(index);
            }
            let receipt = self
                .ledger
                .lock()
                .map_err(|_| "ledger mutex poisoned")?
                .record(&DeliveryId(send.delivery_id.clone()))?;
            let receipt = match receipt {
                Some(receipt) => receipt,
                None => {
                    // Accepted but never handed over: the runner died between its record
                    // and the handoff. Hand it over now.
                    if let Some(request) = send
                        .prompt
                        .as_deref()
                        .filter(|_| session.ended_reason.is_none())
                        .and_then(|p| Self::delivery_request(&session, send, p))
                    {
                        let _ = self.host.deliver(&session.key, request).await;
                    }
                    match self
                        .ledger
                        .lock()
                        .map_err(|_| "ledger mutex poisoned")?
                        .record(&DeliveryId(send.delivery_id.clone()))?
                    {
                        Some(receipt) => receipt,
                        None => {
                            send.delivered = Some(Delivered::new("unknown"));
                            changed_sends.push(index);
                            if let Some(run) = runs
                                .iter_mut()
                                .find(|run| run.run_id == send.run_id && !run.terminal())
                            {
                                run.state = "interrupted".into();
                                run.reason = Some(interrupted_reason(
                                    recovering,
                                    state,
                                    session.ended_reason.as_deref().unwrap_or("handoff_failed"),
                                ));
                                run.ended_at = Some(now);
                                changed_runs.insert(run.run_id.clone());
                                events.push(json!({"event":"run_ended", "run_id":run.run_id, "state":run.state, "reason":run.reason}));
                            }
                            continue;
                        }
                    }
                }
            };
            if send.prompt.take().is_some() {
                changed_sends.push(index);
            }
            // A queued send waits in the ledger while a turn runs; offer it again once
            // the host is idle. The ledger keeps the handoff idempotent.
            if receipt.state == ReceiptState::Accepted && state == host::HostState::Idle {
                let _ = self
                    .host
                    .deliver(&session.key, receipt.request.clone())
                    .await;
            }
            let mut receipt = self
                .ledger
                .lock()
                .map_err(|_| "ledger mutex poisoned")?
                .record(&DeliveryId(send.delivery_id.clone()))?
                .unwrap_or(receipt);
            if receipt.state == ReceiptState::Accepted && state == host::HostState::Ended {
                receipt = self
                    .ledger
                    .lock()
                    .map_err(|_| "ledger mutex poisoned")?
                    .transition(
                        &DeliveryId(send.delivery_id.clone()),
                        ReceiptState::NotSent {
                            reason: NotSentReason::RecheckUnavailable,
                        },
                        Timestamp(now),
                    )?;
            }
            let mut not_sent = matches!(receipt.state, ReceiptState::NotSent { .. });
            if !not_sent && receipt.state == ReceiptState::OutcomeUnknown {
                let deadline = match send.reconcile_deadline_ms {
                    Some(deadline) => deadline,
                    None => {
                        let deadline = now.saturating_add(DELIVERY_RECONCILE_WAIT_MS);
                        send.reconcile_deadline_ms = Some(deadline);
                        changed_sends.push(index);
                        deadline
                    }
                };
                let landed = live_rows.as_ref().is_some_and(|rows| {
                    self.store
                        .delivery_files(&receipt.request.delivery_id.0)
                        .ok()
                        .is_some_and(|files| {
                            history_confirms(&receipt, &host.native_id.0, rows, &files)
                        })
                });
                let absent = live_rows.as_ref().is_some_and(|rows| {
                    receipt
                        .host_metadata
                        .as_ref()
                        .is_some_and(|ids| !rows.iter().any(|row| row.id == ids.message_id.0))
                });
                let resolved = if landed {
                    Some(ReceiptState::Landed {
                        via: LandedVia::Native,
                        evidence: LandedEvidence::HostHistory {
                            message_id: receipt
                                .host_metadata
                                .as_ref()
                                .expect("confirmed metadata")
                                .message_id
                                .clone(),
                        },
                    })
                } else if (state == host::HostState::Ended || recovering) && absent {
                    not_sent = true;
                    Some(ReceiptState::NotSent {
                        reason: NotSentReason::HostExitedBeforeLanding,
                    })
                } else {
                    None
                };
                if let Some(resolved) = resolved {
                    receipt = self
                        .ledger
                        .lock()
                        .map_err(|_| "ledger mutex poisoned")?
                        .transition(
                            &DeliveryId(send.delivery_id.clone()),
                            resolved,
                            Timestamp(now),
                        )?;
                } else {
                    if now >= deadline {
                        if send.delivered.is_none() {
                            send.delivered = Some(Delivered::new("unknown"));
                            changed_sends.push(index);
                            events.push(json!({"event":"delivered", "send_id":send.send_id, "as":"unknown"}));
                        }
                        if let Some(run) = runs.iter_mut().find(|r| {
                            r.run_id == send.run_id
                                && r.send_id == send.send_id
                                && r.state == "pending"
                        }) {
                            run.state = "interrupted".into();
                            run.reason =
                                Some(interrupted_reason(recovering, state, "outcome_unknown"));
                            run.ended_at = Some(now);
                            changed_runs.insert(run.run_id.clone());
                            session.last_activity = now;
                            events.push(json!({"event":"run_ended", "run_id":run.run_id, "state":run.state, "reason":run.reason}));
                        }
                    }
                    continue;
                }
            }
            if send.reconcile_deadline_ms.take().is_some() {
                changed_sends.push(index);
            }
            if matches!(receipt.state, ReceiptState::Landed { .. })
                && send.delivered.as_ref().is_some_and(|d| d.r#as == "unknown")
            {
                // A final role receipt stays final, but the native ledger must still
                // record late evidence without reopening the run that timed out.
                events.push(
                    json!({"event":"landed_late", "send_id":send.send_id, "run_id":send.run_id}),
                );
                continue;
            }
            // OpenCode can write a steer's user row while a tool call is held.
            // A native HostHistory receipt proves the user-row write, not that a later
            // model step included it. The llm-runner contract (§9.7) waits for that step.
            // Ordered steers receive their final receipt from the shim's step input.
            if send.ordered.is_some()
                && send.delivery == "steer"
                && matches!(receipt.state, ReceiptState::Landed { .. })
            {
                if runs.iter().any(|r| r.run_id == send.run_id && r.terminal()) {
                    // The native row exists, but its run ended without a committed
                    // model step carrying it. Keep the delivery result final as `unknown`.
                    send.delivered = Some(Delivered::new("unknown"));
                    changed_sends.push(index);
                    events
                        .push(json!({"event":"delivered", "send_id":send.send_id, "as":"unknown"}));
                }
                continue;
            }
            let starts_run = runs
                .iter()
                .any(|r| r.run_id == send.run_id && r.send_id == send.send_id);
            let message = receipt
                .host_metadata
                .as_ref()
                .map(|m| m.message_id.0.clone());
            if let Some(delivered) =
                delivered_for(send, starts_run, &receipt.state, message.as_deref())
            {
                send.delivered = Some(delivered.clone());
                if !changed_sends.contains(&index) {
                    changed_sends.push(index);
                }
                events.push(json!({"event": "delivered", "send_id": send.send_id, "as": delivered.r#as, "ref": delivered.r#ref}));
            }
            if let Some(run) = runs
                .iter_mut()
                .find(|r| r.run_id == send.run_id && r.send_id == send.send_id)
            {
                if run.state == "pending" {
                    match &receipt.state {
                        ReceiptState::Landed { .. } => {
                            run.state = "active".into();
                            run.start_message = message.clone();
                            run.started_at = Some(now);
                            changed_runs.insert(run.run_id.clone());
                            events.push(json!({"event": "run_started", "run_id": run.run_id}));
                        }
                        _ if not_sent => {
                            run.state = "interrupted".into();
                            run.reason = Some(interrupted_reason(
                                recovering,
                                state,
                                session.ended_reason.as_deref().unwrap_or("not_sent"),
                            ));
                            run.ended_at = Some(now);
                            changed_runs.insert(run.run_id.clone());
                            events.push(json!({"event": "run_ended", "run_id": run.run_id, "state": run.state, "reason": run.reason}));
                        }
                        _ => {}
                    }
                }
            }
        }
        if let Some(rows) = &live_rows {
            // The receipts of this lineage's deliveries, by the host message id each
            // was written under, to tell when a delivered user row is complete.
            let receipts: BTreeMap<String, Receipt> = {
                let ledger = self.ledger.lock().map_err(|_| "ledger mutex poisoned")?;
                sends
                    .iter()
                    .filter(|s| s.lineage == session.lineage)
                    .filter_map(|s| ledger.record(&DeliveryId(s.delivery_id.clone())).ok()?)
                    .filter_map(|r| Some((r.host_metadata.as_ref()?.message_id.0.clone(), r)))
                    .collect()
            };
            // OpenCode's native compaction records are host bookkeeping the runner
            // writes; they are never transcript entries.
            let finished: Vec<_> = rows
                .iter()
                .filter(|r| !r.summary && !r.marker)
                .take_while(|r| match r.role.as_str() {
                    "assistant" => r.completed,
                    "user" => {
                        user_row_complete(r, rows, &receipts, &host.native_id.0, state, |receipt| {
                            self.store
                                .delivery_files(&receipt.request.delivery_id.0)
                                .ok()
                        })
                    }
                    _ => true,
                })
                .collect();
            // The history holds the host's finished rows in order, with the runner's own
            // entries for sends delivered with a tool result between them; only the
            // host's rows are compared with what the host holds now.
            let stored: Vec<Value> = snapshot
                .history
                .iter()
                .map(|stored| serde_json::from_str(stored).unwrap_or(Value::Null))
                .filter(|old| !crate::compaction::opencode::delivered_send(old))
                .collect();
            let changed = stored.iter().enumerate().any(|(i, old)| {
                let Some(row) = finished.get(i) else {
                    return true;
                };
                let new: Value = serde_json::from_str(row.raw.get()).unwrap_or(Value::Null);
                old["info"]["id"] != new["info"]["id"] || old["parts"] != new["parts"]
            });
            let host_rows = if changed { 0 } else { stored.len() };
            #[cfg(test)]
            if changed {
                lineage_diagnostics::record(session_ref, &stored, &finished);
            }
            if changed {
                // An edit or revert that reaches the model starts a new lineage;
                // already returned bytes must never change under an old cursor.
                session.lineage_generation += 1;
                let old = std::mem::replace(
                    &mut session.lineage,
                    super::compaction::lineage_id(session_ref, session.lineage_generation),
                );
                snapshot.history.clear();
                snapshot.written_at.clear();
                for (index, send) in sends
                    .iter_mut()
                    .enumerate()
                    .filter(|(_, s)| s.lineage == old)
                {
                    send.lineage = session.lineage.clone();
                    changed_sends.push(index);
                }
                for run in runs.iter_mut().filter(|r| r.lineage == old) {
                    run.lineage = session.lineage.clone();
                    run.calls.clear();
                    run.call_cursors.clear();
                    changed_runs.insert(run.run_id.clone());
                }
                events.push(json!({"event": "lineage_changed", "lineage_id": session.lineage}));
            }
            for row in finished.iter().skip(host_rows) {
                events.push(json!({"event": "message", "ordinal": snapshot.history.len(), "mid": row.id, "role": row.role}));
                snapshot.history.push(row.raw.get().to_owned());
                snapshot
                    .written_at
                    .push(super::read::written_at(&row.time, now));
                // When a new lineage re-ingests the host's rows, each send's own entry
                // goes right after the host row whose tool result carried it.
                for landing in super::tool_result::entries_after(
                    &sends,
                    &session.lineage,
                    &row.id,
                    &snapshot.history,
                ) {
                    events.push(json!({"event": "message", "ordinal": snapshot.history.len(), "mid": landing.entry_mid, "role": "user"}));
                    snapshot.history.push(landing.entry.clone());
                    snapshot.written_at.push(landing.at);
                }
            }
        }
        let rows = Some(parse_rows(
            snapshot
                .history
                .iter()
                .map(|s| {
                    serde_json::value::RawValue::from_string(s.clone()).expect("ingested JSON")
                })
                .collect(),
        ));
        // Decide which active runs have ended, from the host's own rows.
        let messages = {
            let ledger = self.ledger.lock().map_err(|_| "ledger mutex poisoned")?;
            let mut messages = BTreeMap::new();
            for send in sends.iter().filter(|s| s.lineage == session.lineage) {
                if let Ok(Some(receipt)) = ledger.record(&DeliveryId(send.delivery_id.clone())) {
                    if let Some(metadata) = receipt.host_metadata {
                        messages.insert(metadata.message_id.0, send.run_id.clone());
                    }
                }
            }
            for (send, landing) in super::tool_result::landings(&sends, &session.lineage) {
                messages.insert(landing.entry_mid.clone(), send.run_id.clone());
            }
            messages
        };
        let attribution = rows.as_ref().map(|rows| attribute(rows, &messages));
        // How each delivered send appears on a page, kept on its entry so a page read
        // needs no sends or receipts of its own.
        let deliveries = self.entry_deliveries(&sends)?;
        if let (Some(rows), Some(attribution)) = (&rows, &attribution) {
            // The assistant row the host is still writing comes right after the ingested
            // history (ingestion stops at it), so it will take the next ordinal. A call
            // the host is running sits there until its step finishes.
            let unfinished = live_rows.as_ref().and_then(|live| {
                live.iter()
                    .filter(|r| !r.summary && !r.marker)
                    .nth(rows.iter().filter(|r| !r.delivered).count())
                    .filter(|r| r.role == "assistant" && !r.completed)
            });
            // Its run, by the rule `attribute` applies to an assistant row: its parent
            // user row's run, or with no parent the run of the latest user row.
            let unfinished_run = unfinished.and_then(|row| match &row.parent {
                Some(parent) => messages.get(parent).cloned(),
                None => rows
                    .iter()
                    .zip(attribution)
                    .rev()
                    .find(|(r, _)| r.role == "user")
                    .and_then(|(_, run)| run.clone()),
            });
            for run in runs
                .iter_mut()
                .filter(|r| r.lineage == session.lineage && !r.calls_lineage_changed)
            {
                let mut calls: Vec<_> = rows
                    .iter()
                    .zip(attribution)
                    .enumerate()
                    .filter(|(_, (_, a))| a.as_deref() == Some(&run.run_id))
                    .flat_map(|(ordinal, (row, _))| {
                        super::tool_calls::calls(row, ordinal as u64, &session.registrations)
                    })
                    .collect();
                if let Some(row) =
                    unfinished.filter(|_| unfinished_run.as_ref() == Some(&run.run_id))
                {
                    calls.extend(super::tool_calls::unfinished_calls(
                        row,
                        rows.len() as u64,
                        &session.registrations,
                    ));
                }
                // A listed call stays listed (§6.3). When the host's rows could not be
                // read, the calls listed from its unfinished row are kept as they were.
                if live_rows.is_none() && run.calls.len() > calls.len() {
                    calls.extend(run.calls[calls.len()..].iter().cloned());
                }
                if run.calls != calls {
                    run.calls = calls;
                    changed_runs.insert(run.run_id.clone());
                }
            }
        }
        let starts: Vec<(String, usize)> = match (&rows, &attribution) {
            (Some(rows), Some(_)) => runs
                .iter()
                .filter_map(|r| {
                    let id = r.start_message.as_ref()?;
                    rows.iter()
                        .position(|row| &row.id == id)
                        .map(|i| (r.run_id.clone(), i))
                })
                .collect(),
            _ => vec![],
        };
        let max_steps = super::run_params::of_session(&session.frozen).max_steps;
        for run in runs
            .iter_mut()
            .filter(|r| r.lineage == session.lineage && r.state == "active")
        {
            let ended = if ceiling.is_some() {
                Some(("context_ceiling".to_owned(), None))
            } else if state == host::HostState::Ended {
                Some((
                    if run.cancel_requested {
                        "cancelled"
                    } else {
                        "interrupted"
                    }
                    .to_owned(),
                    None,
                ))
            } else if let (Some(rows), Some(attribution)) = (&rows, &attribution) {
                let start = starts
                    .iter()
                    .find(|(id, _)| *id == run.run_id)
                    .map(|(_, i)| *i);
                let later_started =
                    start.is_some_and(|s| starts.iter().any(|(id, i)| *id != run.run_id && *i > s));
                let mine: Vec<&super::read::Row> = rows
                    .iter()
                    .zip(attribution)
                    .filter(|(_, a)| a.as_deref() == Some(run.run_id.as_str()))
                    .map(|(r, _)| r)
                    .collect();
                if super::run_params::reached(max_steps, &mine) {
                    // The run's last allowed step asked for more: it ends here, before
                    // OpenCode sends another request, with that step's calls (blocked
                    // before execution) sealed in this same commit.
                    Some((
                        cortexkit_role_llm_runner::run::states::MAX_STEPS.to_owned(),
                        None,
                    ))
                } else {
                    match outcome(&mine, run.cancel_requested) {
                        Some(found) if state == host::HostState::Idle || later_started => {
                            Some(found)
                        }
                        None if later_started => Some(("interrupted".to_owned(), None)),
                        // The run's last allowed step asked for no tool call, but OpenCode
                        // did not record it as a final answer (a provider-reported
                        // `unknown`, say) and will start another step. The run completes
                        // here, with the finished step as its answer, before the next
                        // step is sent.
                        None if super::run_params::answered_at_limit(max_steps, &mine) => {
                            Some(("completed".to_owned(), None))
                        }
                        // The shim refused the model step and the host went idle without
                        // an answer: the run ends with the refusal, by code.
                        None if state == host::HostState::Idle
                            && refusal_error
                                .as_ref()
                                .is_some_and(|(run_id, _)| *run_id == run.run_id) =>
                        {
                            refusal_reported = true;
                            Some((
                                "error".to_owned(),
                                refusal_error.as_ref().map(|(_, error)| error.clone()),
                            ))
                        }
                        None if recovering
                            && state == host::HostState::Idle
                            && active_before.contains(&run.run_id) =>
                        {
                            Some(("interrupted".to_owned(), None))
                        }
                        _ => None,
                    }
                }
            } else {
                None
            };
            if let Some((terminal, error)) = ended {
                // A run a caller cancelled ends `cancelled` even when the host reports
                // the abort as a failure; one that completed first stays completed.
                let terminal = if run.cancel_requested && terminal != "completed" {
                    "cancelled".to_owned()
                } else {
                    terminal
                };
                run.state = terminal;
                if run.state == "interrupted" {
                    run.reason = Some(interrupted_reason(
                        recovering,
                        state,
                        session.ended_reason.as_deref().unwrap_or(HOST_EXITED),
                    ));
                }
                if run.state == "context_ceiling" {
                    run.context_ceiling = ceiling.clone();
                }
                run.error = error.map(|e| serde_json::to_value(e).expect("run error is JSON"));
                run.ended_at = Some(now);
                changed_runs.insert(run.run_id.clone());
                session.last_activity = now;
                events
                    .push(json!({"event": "run_ended", "run_id": run.run_id, "state": run.state}));
            }
        }
        let held = self.host.held_calls(&session.key).await;
        for run in runs.iter_mut().filter(|r| r.lineage == session.lineage) {
            let calls = if run.state == "active" {
                held.clone()
            } else {
                Vec::new()
            };
            if run.held_calls != calls {
                run.held_calls = calls;
                changed_runs.insert(run.run_id.clone());
                let mut event =
                    json!({"event":"run_status", "run_id":run.run_id, "state":run.state});
                if !run.held_calls.is_empty() {
                    event["held_calls"] = json!(run.held_calls);
                }
                events.push(event);
            }
        }
        if events.is_empty() && changed_sends.is_empty() && changed_runs.is_empty() {
            let unchanged = self
                .store
                .read(session_ref, |tx| tx.session::<SessionRecord>())?;
            // Stored attributions and deliveries must also match what the receipts say
            // now: a receipt can arrive after its message was stored.
            let projected = snapshot.entries.iter().enumerate().all(|(ordinal, entry)| {
                attribution
                    .as_ref()
                    .is_none_or(|a| a.get(ordinal).is_some_and(|run| *run == entry.run_id))
                    && entry.delivered_as.as_ref() == deliveries.get(&entry.mid)
            });
            if unchanged.as_ref().is_some_and(|u| {
                snapshot.entries.len() == snapshot.history.len()
                    && projected
                    && u.launches == session.launches
                    && u.ended_reason == session.ended_reason
            }) {
                return Ok(state);
            }
        }
        #[cfg(feature = "runner-crash-hooks")]
        let terminal_written = events.iter().any(|e| e["event"] == "run_ended");
        self.store.write(session_ref, |tx| {
            tx.put_transcript(
                &session,
                &snapshot,
                attribution.as_deref().unwrap_or_default(),
                &runs,
                Some(&deliveries),
            )?;
            tx.put_session(&session, now)?;
            for index in &changed_sends {
                tx.put_send(&sends[*index].send_id, &sends[*index])?;
            }
            for run in runs.iter().filter(|r| changed_runs.contains(&r.run_id)) {
                tx.put_run(&run.run_id, run)?;
            }
            for event in events {
                tx.event(event);
            }
            Ok(())
        })?;
        if refusal_reported {
            // The refusal has ended its run; a later run must not end from it.
            if let Some(compaction) = self.compaction() {
                compaction.set_step_refusal(session_ref, None);
            }
        }
        // This transaction is where ingested host rows become durable: a tool call's
        // result (on its finished row) and a run's terminal state. The runner observes
        // the host, so one transaction can carry both when the host finished quickly.
        #[cfg(feature = "runner-crash-hooks")]
        {
            if closed_calls(&runs) > closed_before {
                super::crash_hook::reached(cortexkit_role_llm_runner::points::TOOL_RESULT_RECORDED);
            }
            if terminal_written {
                super::crash_hook::reached(cortexkit_role_llm_runner::points::TERMINAL);
            }
        }
        Ok(state)
    }

    /// When the lineage expires: wall-clock last activity plus its retention, and never
    /// while a run has not ended. `None` while it has not expired.
    pub(super) fn expiry(&self, session_ref: &str, session: &SessionRecord) -> Option<u64> {
        let seconds = session.retention?;
        let runs: Vec<RunRecord> = self.store.snapshot(session_ref, |tx| tx.runs()).ok()?;
        if runs.iter().any(|r| {
            r.lineage == session.lineage && matches!(r.state.as_str(), "pending" | "active")
        }) {
            return None;
        }
        let sends: Vec<SendRecord> = self.store.snapshot(session_ref, |tx| tx.sends()).ok()?;
        if sends.iter().any(|s| {
            s.lineage == session.lineage
                && s.state == SendState::Accepted
                && s.delivery.is_empty()
                && s.ordered
                    .as_ref()
                    .is_some_and(|o| !o.expires_at_ms.is_some_and(|at| self.now() >= at))
        }) {
            return None;
        }
        let at = session
            .last_activity
            .saturating_add(seconds.saturating_mul(1000));
        (self.now() >= at).then_some(at)
    }

    /// Tombstone an expired lineage, then delete its transcript and every runner-held
    /// copy. The tombstone is written first and survives, so a crash mid-deletion is
    /// finished by the watcher and expiry stays distinguishable from a session never
    /// written.
    pub(super) async fn expire(
        &self,
        session_ref: &str,
        mut session: SessionRecord,
    ) -> Result<(), Error> {
        let expired_at = session
            .expired_at
            .or_else(|| self.expiry(session_ref, &session))
            .unwrap_or_else(|| self.now());
        // A pre-upgrade tombstone may not yet have a resumable cleanup receipt.
        let starting = !self
            .store
            .snapshot(session_ref, |tx| tx.cleanup_started(&session.lineage))?;
        if starting {
            let reason = if session.ended_reason.as_deref() == Some("deleted") {
                "deleted"
            } else {
                "expired"
            };
            let now = self.now();
            // Journaled before anything is erased, so an older copy of the store that
            // still holds this lifetime loses it again when it is opened or placed.
            self.store.remove(
                session_ref,
                crate::removals::RUNNER_SESSION,
                super::retention::removal_ids(session_ref, &session.lineage, expired_at, reason),
                |tx| super::retention::retire_lifetime(tx, &mut session, expired_at, reason, now),
            )?;
            // The tombstone and the content erasure are durable; the host's own copy
            // is not yet deleted.
            #[cfg(feature = "runner-crash-hooks")]
            super::crash_hook::reached(cortexkit_role_llm_runner::points::RETENTION_TOMBSTONED);
        }
        self.finish_cleanup(session_ref, &session).await?;
        Ok(())
    }

    /// One pass over every session: refresh the ones with work outstanding, and expire
    /// or finish deleting the ones past their retention.
    pub async fn sweep(&self) {
        if let Err(error) = self.recover_pending().await {
            tracing::warn!(target: "runner", reason = "recovery_scan_failed", error = %error, "session recovery scan will retry from the watcher");
        }
        let Ok(refs) = self.store.session_refs() else {
            return;
        };
        for session_ref in refs {
            let _guard = self.lock(&session_ref).await;
            let Ok(Some(session)) = self.session(&session_ref) else {
                continue;
            };
            if session.expired_at.is_some() || self.expiry(&session_ref, &session).is_some() {
                if self.expire(&session_ref, session).await.is_ok() {
                    let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
                    state.pending.remove(&session_ref);
                    state.retries.remove(&session_ref);
                    drop(state);
                    self.recovery_changed.notify_waiters();
                }
                continue;
            }
            if self.recovery_ready(&session_ref).is_err() {
                continue;
            }
            if let Err(error) = self.poll_user_commands(&session_ref, &session).await {
                tracing::warn!(target: "runner", ?error, "user command status pull will retry");
            }
            let outstanding = self
                .store
                .snapshot(&session_ref, |tx| {
                    let runs: Vec<RunRecord> = tx.runs()?;
                    let sends: Vec<SendRecord> = tx.sends()?;
                    Ok(runs
                        .iter()
                        .any(|r| r.lineage == session.lineage && !r.terminal())
                        || sends.iter().any(|s| {
                            s.lineage == session.lineage
                                && s.state == SendState::Accepted
                                && (s.delivered.is_none() || s.reconcile_deadline_ms.is_some())
                        }))
                })
                .unwrap_or(false);
            if outstanding {
                self.observe_locked(&session_ref).await;
            }
        }
    }

    /// Run [`Runner::sweep`] whenever a receipt changes, and at least every second.
    pub fn spawn_watcher(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let runner = Arc::downgrade(self);
        let wake = self.wake.clone();
        tokio::spawn(async move {
            loop {
                let _ = tokio::time::timeout(WATCH_INTERVAL, wake.notified()).await;
                let Some(runner) = runner.upgrade() else {
                    return;
                };
                runner.sweep().await;
            }
        })
    }

    /// Start a subscription on the bound session. `from` is `"start"`, `"live"` (the
    /// default), or a `head` cursor returned by an earlier read page or event.
    pub async fn subscribe(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Subscription, Refusal> {
        self.admit_session(binding, ops::SESSION_SUBSCRIBE)?;
        if let Some(name) = params
            .as_object()
            .and_then(|p| p.keys().find(|k| k.as_str() != "from"))
        {
            return Err(Refusal::invalid(name.clone()));
        }
        let from = match params.get("from") {
            None | Some(Value::Null) => SubscribeFrom::Live,
            Some(value) => {
                serde_json::from_value(value.clone()).map_err(|_| Refusal::invalid("from"))?
            }
        };
        let session_ref = binding.session_ref()?;
        self.wait_for_recovery(&session_ref, tokio::time::Instant::now() + RECOVERY_WAIT)
            .await?;
        if let Some(session) = self.session(&session_ref)? {
            if let Some(at) = session.expired_at {
                return Err(Refusal::expired(at));
            }
        }
        // Register on the change signal before the position is read, so an append that
        // commits in between is still signalled to this subscription.
        let changes = self.store.changes(&session_ref);
        let last = self.store.last_cursor(&session_ref)?;
        let after = match from {
            SubscribeFrom::Start => None,
            SubscribeFrom::Live => last,
            SubscribeFrom::After(head) => {
                let cursor: Cursor = serde_json::from_value(Value::Object(head))
                    .map_err(|_| Refusal::invalid("from"))?;
                // A position this stream never reached is not one to continue from.
                if cursor.epoch != self.store.epoch() || last.is_none_or(|last| cursor > last) {
                    return Err(Refusal::invalid("from"));
                }
                Some(cursor)
            }
        };
        Ok(Subscription {
            session_ref,
            after,
            changes,
        })
    }

    /// Wait for the next durable events after the subscription's position and return
    /// them as stream events.
    ///
    /// It reads the log, and when nothing is new it sleeps on the session's change
    /// signal with no timer: every append to this log goes through `Store::write` in this
    /// process, which signals after its commit, so there is no signal to lose and an idle
    /// subscription makes no reads at all. The signal is marked seen before each read, so
    /// an append committed between the read and the wait wakes the wait at once.
    pub async fn next_events(&self, subscription: &mut Subscription) -> Result<Vec<Value>, Error> {
        loop {
            subscription.changes.borrow_and_update();
            let events = self.poll(subscription)?;
            if !events.is_empty() {
                return Ok(events);
            }
            if subscription.changes.changed().await.is_err() {
                return Err("the session's change signal closed".into());
            }
        }
    }

    /// How many times the event log has been read, for tests that prove an idle
    /// subscription costs nothing.
    #[cfg(test)]
    pub(crate) fn event_reads(&self) -> u64 {
        self.store.event_reads()
    }

    /// Return the durable events after the subscription's position as stream events, and
    /// move the position past them.
    pub fn poll(&self, subscription: &mut Subscription) -> Result<Vec<Value>, Error> {
        let events = self.store.events_after(
            &subscription.session_ref,
            subscription.after.clone(),
            SUBSCRIBE_BATCH,
        )?;
        Ok(events
            .into_iter()
            .map(|(cursor, mut event)| {
                subscription.after = Some(cursor.clone());
                if let Some(object) = event.as_object_mut() {
                    object.insert("kind".into(), json!(kinds::CONTROL));
                    object.insert("cursor".into(), Value::Object(cursor.to_head()));
                }
                event
            })
            .collect())
    }
}

use std::collections::BTreeSet;
