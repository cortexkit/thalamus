use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::{watch, Semaphore};

pub(super) struct Intakes {
    background: Arc<Semaphore>,
    sessions: Mutex<BTreeMap<String, Intake>>,
    stopping: AtomicBool,
}

impl Default for Intakes {
    fn default() -> Self {
        Self {
            background: Arc::new(Semaphore::new(1)),
            sessions: Default::default(),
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
                if let Some(error) = error {
                    tracing::warn!(target: "runner", session = %reference, %error,
                        "the host could not complete its first history intake");
                }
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
        if *job.stop.borrow()
            || !matches!(self.session(reference), Ok(Some(record)) if !record.history_intake_open)
        {
            return;
        }
        // Check the session again so the sends held during intake can go to the host.
        self.observe(reference).await;
        if job.notice_held {
            self.compaction_wrote(reference);
        }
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
    pub(super) fn close_history_intake(&self, lineage: &str) -> rusqlite::Result<()> {
        self.tx.execute(
            "UPDATE harness_runner_session SET record=json_remove(record,'$.history_intake_open')
             WHERE session_ref=?1 AND json_extract(record,'$.lineage')=?2
                 AND json_extract(record,'$.history_intake_open')=1",
            rusqlite::params![self.session_ref, lineage],
        )?;
        Ok(())
    }
}
