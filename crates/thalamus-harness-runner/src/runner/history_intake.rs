use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::{watch, Semaphore};

pub(super) struct Intakes {
    background: Arc<Semaphore>,
    sessions: Mutex<BTreeMap<String, Intake>>,
    /// Why each chat's last read failed, so that a read tried again every second logs a
    /// reason once.
    told: Mutex<BTreeMap<String, String>>,
    stopping: AtomicBool,
}

impl Default for Intakes {
    fn default() -> Self {
        Self {
            background: Arc::new(Semaphore::new(1)),
            sessions: Default::default(),
            told: Default::default(),
            stopping: AtomicBool::new(false),
        }
    }
}

struct Intake {
    kind: Kind,
    stop: watch::Sender<bool>,
    notice_held: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Queued,
    Requested,
}

impl Intake {
    fn new(kind: Kind) -> Self {
        Self {
            kind,
            stop: watch::channel(false).0,
            notice_held: false,
        }
    }
}

impl Runner {
    fn intakes(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Intake>> {
        self.intakes
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
    }

    pub fn intake_running(&self, reference: &str) -> bool {
        self.intakes()
            .get(reference)
            .is_some_and(|job| job.kind != Kind::Queued && !*job.stop.borrow())
    }

    pub(super) fn intake_scheduled(&self, reference: &str) -> bool {
        self.intakes().contains_key(reference)
    }

    pub fn begin_intake(&self, reference: &str) -> bool {
        let mut jobs = self.intakes();
        if jobs.contains_key(reference) {
            return false;
        }
        jobs.insert(reference.to_owned(), Intake::new(Kind::Requested));
        true
    }

    /// Only the first accepted send or adoption opens intake. A host-started chat can
    /// receive a send before its owner adopts it, without that send binding ownership.
    pub(super) fn needs_first_history_read(
        &self,
        reference: &str,
        record: &SessionRecord,
    ) -> Result<bool, Error> {
        if !record.awaiting_adopt || record.host.is_none() {
            return Ok(false);
        }
        self.store.read(reference, |tx| {
            tx.tx.query_row(
                "SELECT NOT EXISTS(SELECT 1 FROM harness_runner_send WHERE session_ref=?1)",
                [reference],
                |row| row.get(0),
            )
        })
    }

    pub(super) fn queue_history_intake(&self, reference: &str) {
        self.schedule_history_intake(reference, Kind::Queued, true);
    }

    pub(super) fn start_send_history_intake(&self, reference: &str) {
        self.schedule_history_intake(reference, Kind::Requested, true);
    }

    /// Read the history again for sends that wait for it, if the last read ended without
    /// all of it: its host couldn't start, for example. Nothing else would go on with them.
    pub(super) fn read_history_for_waiting(
        &self,
        reference: &str,
        record: &SessionRecord,
        sends: &[SendRecord],
    ) {
        let waits = |send: &SendRecord| {
            send.state == SendState::Accepted
                && send.delivered.is_none()
                && send.not_delivered.is_none()
        };
        if record.history_intake_open
            && !self.intake_scheduled(reference)
            && !self.held(reference)
            && self.can_intake_history(reference, record)
            && sends.iter().any(waits)
        {
            self.start_send_history_intake(reference);
        }
    }

    pub(super) async fn wait_for_send_history(&self, reference: &str) -> Result<(), Refusal> {
        let report = self
            .intakes()
            .get(reference)
            .map(|job| job.stop.subscribe());
        if let Some(mut report) = report {
            // The sender is dropped when the report finishes, or signals if another
            // operation has cancelled it before the full transcript was stored.
            let _ = report.changed().await;
        }
        if matches!(self.session(reference)?, Some(record) if record.history_intake_open) {
            return Err(Refusal::transient(
                "the host's first history intake did not finish",
            ));
        }
        Ok(())
    }

    fn schedule_history_intake(&self, reference: &str, kind: Kind, start_host: bool) {
        let Some(runner) = self.self_ref.upgrade() else {
            return;
        };
        let mut jobs = self.intakes();
        if self.intakes.stopping.load(Ordering::Acquire) {
            return;
        }
        if let Some(previous) = jobs.get(reference) {
            if kind == Kind::Queued || (previous.kind != Kind::Queued && !*previous.stop.borrow()) {
                return;
            }
            // A send does not need the background slot. Wake the old waiter so it
            // leaves the line even if the slot is still held by another chat.
            previous.stop.send_replace(true);
        }
        let slot = (kind == Kind::Queued)
            .then(|| self.intakes.background.clone().try_acquire_owned().ok())
            .flatten();
        let kind = if slot.is_some() {
            Kind::Requested
        } else {
            kind
        };
        let job = Intake::new(kind);
        let stop = job.stop.clone();
        jobs.insert(reference.to_owned(), job);
        drop(jobs);
        let reference = reference.to_owned();
        tokio::spawn(async move {
            let mut cancelled = stop.subscribe();
            let _slot = if kind == Kind::Queued {
                tokio::select! {
                    _ = cancelled.wait_for(|stop| *stop) => None,
                    permit = runner.intakes.background.clone().acquire_owned() => permit.ok(),
                }
            } else {
                slot
            };
            let run = {
                let mut jobs = runner.intakes();
                jobs.get_mut(&reference).is_some_and(|job| {
                    if job.stop.same_channel(&stop) && !*stop.borrow() {
                        job.kind = Kind::Requested;
                        true
                    } else {
                        false
                    }
                })
            };
            if run {
                // Await a separate task so a host panic cannot leave a send held forever.
                let report = tokio::spawn({
                    let (runner, reference) = (runner.clone(), reference.clone());
                    async move {
                        tokio::select! {
                            biased;
                            _ = cancelled.wait_for(|stop| *stop) => Ok(()),
                            result = runner.read_first_history(&reference, start_host) => result,
                        }
                    }
                });
                let error = match report.await {
                    Ok(Ok(())) => None,
                    Ok(Err(error)) => Some(error.to_string()),
                    Err(error) => Some(error.to_string()),
                };
                runner.tell_intake_failure(&reference, error);
            }
            drop(_slot);
            runner.finish_history_intake(&reference, Some(&stop)).await;
        });
    }

    async fn read_first_history(&self, reference: &str, start_host: bool) -> Result<(), Error> {
        let Some(record) = self.session(reference).map_err(|why| why.message)? else {
            return Ok(());
        };
        if !record.history_intake_open || !self.can_intake_history(reference, &record) {
            return Ok(());
        }
        let Some(handle) = &record.host else {
            return Ok(());
        };
        let host = self.host_for(&record)?;
        if host
            .intake_history(&record.key, &handle.id, start_host)
            .await?
        {
            self.close_history_intake(reference, &record.lineage)
                .await?;
        }
        Ok(())
    }

    fn can_intake_history(&self, reference: &str, record: &SessionRecord) -> bool {
        !record.parked
            && record.ended_reason.is_none()
            && record.expired_at.is_none()
            && record.released.is_none()
            && self.check_move_intake(reference).is_ok()
            && self.host_drain_phase(record).is_none()
            && !self.intakes.stopping.load(Ordering::Acquire)
    }

    /// A host with a running server may continue an interrupted intake. Queue it like
    /// an adoption, but don't start a server if this one stops before its turn comes.
    pub async fn admit_history_pass(&self, reference: &str) -> bool {
        // An adoption or send registers its task while it still has the session lock.
        let _guard = self.lock(reference).await;
        if let Some(job) = self.intakes().get(reference) {
            return job.kind != Kind::Queued && !*job.stop.borrow();
        }
        let Ok(Some(record)) = self.session(reference) else {
            return false;
        };
        if record.history_intake_open {
            if self.can_intake_history(reference, &record) {
                self.schedule_history_intake(reference, Kind::Queued, false);
            }
            return false;
        }
        true
    }

    pub(super) fn cancel_history_intake(&self, reference: &str) {
        if let Some(job) = self.intakes().get(reference) {
            job.stop.send_replace(true);
        }
    }

    pub(super) fn stop_history_intakes(&self) {
        self.intakes.stopping.store(true, Ordering::Release);
        for job in self.intakes().values() {
            job.stop.send_replace(true);
        }
    }

    pub async fn close_history_intake(&self, reference: &str, lineage: &str) -> Result<(), Error> {
        let _guard = self.lock(reference).await;
        let Some(record) = self.session(reference).map_err(|why| why.message)? else {
            return Ok(());
        };
        if record.history_intake_open
            && record.lineage == lineage
            && self.can_intake_history(reference, &record)
        {
            self.store
                .write(reference, |tx| tx.close_history_intake(lineage))?;
        }
        Ok(())
    }

    pub async fn end_intake(self: &Arc<Self>, reference: &str) {
        self.finish_history_intake(reference, None).await;
    }

    async fn finish_history_intake(
        self: &Arc<Self>,
        reference: &str,
        stop: Option<&watch::Sender<bool>>,
    ) {
        let job = {
            let mut jobs = self.intakes();
            if jobs
                .get(reference)
                .is_some_and(|job| stop.is_none_or(|stop| job.stop.same_channel(stop)))
            {
                jobs.remove(reference)
            } else {
                None
            }
        };
        let Some(job) = job else { return };
        if *job.stop.borrow() {
            return;
        }
        let Ok(Some(record)) = self.session(reference) else {
            return;
        };
        if record.history_intake_open {
            // The sends that wait for the history wait for the host then, and end like any
            // other send whose host stays away.
            if self.can_intake_history(reference, &record) {
                let _guard = self.lock(reference).await;
                if let Err(error) = self.host_waiting(reference, Some("host_unreachable")) {
                    tracing::warn!(target: "runner", session = %reference, %error,
                        "could not note that a chat's messages wait for its harness");
                }
            }
            return;
        }
        // Check the session again so the sends held during intake can go to the host.
        self.observe(reference).await;
        if job.notice_held {
            self.compaction_wrote(reference);
        }
    }

    fn tell_intake_failure(&self, reference: &str, error: Option<String>) {
        let mut told = self.intakes.told.lock().unwrap_or_else(|p| p.into_inner());
        let Some(error) = error else {
            told.remove(reference);
            return;
        };
        if told.get(reference) != Some(&error) {
            tracing::warn!(target: "runner", session = %reference, %error,
                "the host could not complete its first history intake");
            told.insert(reference.to_owned(), error);
        }
    }

    /// Wait until the chat's first history intake is complete.
    #[cfg(any(test, feature = "test-seams"))]
    pub async fn intake_ended_for_test(&self, reference: &str) {
        let ended = async {
            while self.intake_scheduled(reference)
                || matches!(self.session(reference), Ok(Some(record)) if record.history_intake_open)
            {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(20), ended)
            .await
            .expect("the chat's first history intake ends");
    }

    pub(super) fn hold_notice_for_intake(&self, reference: &str) -> bool {
        if let Some(job) = self.intakes().get_mut(reference) {
            job.notice_held = true;
            return true;
        }
        false
    }
}

impl store::Tx<'_> {
    /// The first history is in. A watching reader hears it from an event of the same write:
    /// the last message's own event comes before it, while the head still says `running`.
    pub(super) fn close_history_intake(&mut self, lineage: &str) -> rusqlite::Result<()> {
        let closed = self.tx.execute(
            "UPDATE harness_runner_session SET record=json_remove(record,'$.history_intake_open')
             WHERE session_ref=?1 AND json_extract(record,'$.lineage')=?2
                 AND json_extract(record,'$.history_intake_open')=1",
            rusqlite::params![self.session_ref, lineage],
        )?;
        if closed > 0 {
            self.event(serde_json::json!({"event": cortexkit_role_llm_runner::subscribe::HISTORY_INTAKE_ENDED}));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::runner::stand_in;
    use serde_json::json;

    /// More than one path closes an intake, and a watching reader must hear of its end once.
    #[tokio::test]
    async fn the_end_of_an_intake_is_told_once() {
        let f = stand_in::fixture();
        let owner = stand_in::owner();
        let session = owner.session_ref().unwrap();
        let send = json!({"send_id": "first", "prompt": "hello",
            "model": {"provider": "anthropic", "model": "opus"}});
        f.call(&owner, "session.send", send).await.unwrap();
        let mut record = f.runner.session(&session).unwrap().unwrap();
        record.history_intake_open = true;
        let told = || -> i64 {
            f.store
                .with_read(|conn| {
                    conn.query_row(
                        "SELECT count(*) FROM harness_runner_event
                         WHERE instr(event, 'history_intake_ended')",
                        [],
                        |row| row.get(0),
                    )
                })
                .unwrap()
        };
        let store = &f.runner.store;
        store
            .write(&session, |tx| tx.put_session(&record, f.runner.now()))
            .unwrap();
        for _ in 0..2 {
            store
                .write(&session, |tx| tx.close_history_intake(&record.lineage))
                .unwrap();
            assert_eq!(told(), 1);
        }
    }
}
