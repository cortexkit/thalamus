//! Owner Stop while a held host is Unknown: end its logical run now, retain the
//! exact native target, and hold later sends until that target settles or is Gone.
use super::*;
use store::deferred_interrupts::Intent;

struct Draining<'a> {
    runner: &'a Runner,
    reference: String,
}
impl Drop for Draining<'_> {
    fn drop(&mut self) {
        self.runner
            .deferred_drains
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&self.reference);
    }
}

impl Runner {
    /// The owner has already ended this run; the native process must acknowledge its
    /// stored Stop before the plugin can dispatch any more work for the session.
    pub fn pending_native_stop(&self, reference: &str) -> Result<bool, Error> {
        let pending = !self
            .store
            .read(reference, |tx| tx.deferred_interrupts())?
            .is_empty();
        if pending {
            self.wake.notify_one();
        }
        Ok(pending)
    }

    /// The stop to keep for later when the held host that runs `run_id` is Unknown now.
    /// `None` when the host can be stopped at once.
    pub(super) fn stop_for_unknown_host(
        &self,
        session: &SessionRecord,
        run_id: &str,
    ) -> Result<Option<Intent>, Refusal> {
        let target = self.host_for(session)?;
        if !target.holder_managed(session.content.as_ref())
            || target.held_classification(&session.key) == host::HeldClassification::Attached
        {
            return Ok(None);
        }
        let expected_host = target
            .held_identity(session.content.as_ref())
            .ok_or_else(recovery_reads::recovering)?;
        let native = session
            .host
            .as_ref()
            .ok_or_else(recovery_reads::recovering)?;
        Ok(Some(Intent {
            run_id: run_id.to_owned(),
            native_session: native.id.0.clone(),
            expected_host,
            restore_epoch: self.store.epoch(),
            lineage: session.lineage.clone(),
        }))
    }

    pub(super) fn stop_unknown_run(
        &self,
        reference: &str,
        session: &SessionRecord,
        run: &mut RunRecord,
    ) -> Result<bool, Refusal> {
        let Some(intent) = self.stop_for_unknown_host(session, &run.run_id)? else {
            return Ok(false);
        };
        run.cancel_requested = true;
        run.state = "interrupted".into();
        run.reason = Some("host_unknown".into());
        run.ended_at = Some(self.now());
        self.store.write(reference,|tx| {
            tx.keep_deferred_interrupt(&intent)?;
            tx.put_run(&run.run_id,run)?;
            tx.event(json!({"event":"run_ended","run_id":run.run_id,"state":run.state,"reason":run.reason}));
            Ok(())
        })?;
        self.dispatched_calls.forget(reference);
        self.wake.notify_one();
        Ok(true)
    }

    pub async fn drain_deferred_interrupts(
        &self,
        reference: &str,
        guard: &mut Option<session_lock::SessionGuard>,
    ) -> Result<(), Error> {
        let pending = self.store.read(reference, |tx| tx.deferred_interrupts())?;
        if pending.is_empty() {
            return Ok(());
        }
        // Never wait on another drainer while holding the session lock: that drainer
        // must reacquire it after native I/O. A later recovery/observation retries.
        if !self
            .deferred_drains
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(reference.into())
        {
            return Err("the session's pending Stop is already settling".into());
        }
        let _draining = Draining {
            runner: self,
            reference: reference.into(),
        };
        for intent in pending {
            let Some(session) = self
                .session(reference)
                .map_err(|refusal| {
                    format!("pending Stop session read failed: {}", refusal.message)
                })?
                .map(Box::new)
            else {
                return Err("a pending Stop has no stored native session binding".into());
            };
            if intent.restore_epoch != self.store.epoch()
                || intent.lineage != session.lineage
                || thalamus_harness::process_identity::proven_gone(&intent.expected_host)
            {
                self.store
                    .write(reference, |tx| tx.forget_deferred_interrupt(&intent.run_id))?;
                continue;
            }
            let target = self.host_for(&session)?;
            let host = session
                .host
                .as_ref()
                .ok_or("a pending Stop has no native host")?;
            if host.id.0 != intent.native_session
                || target.held_classification(&session.key) != host::HeldClassification::Attached
                || target.held_identity(session.content.as_ref()).as_ref()
                    != Some(&intent.expected_host)
                || thalamus_harness::process_identity::read_identity(intent.expected_host.pid)
                    .ok()
                    .flatten()
                    .as_ref()
                    != Some(&intent.expected_host)
            {
                return Err("a pending Stop's exact native host is still Unknown".into());
            }
            let key = intent.op_id(reference);
            let _move_activity = self
                .store
                .cuts
                .gate
                .enter(reference, crate::agent_data::freeze::Work::Write)?;
            let settled = self
                .session_io(
                    reference,
                    guard,
                    target.interrupt_held(&session.key, &host.id, &key, &intent.expected_host),
                )
                .await?;
            match settled {
                Ok(()) => {
                    self.store
                        .write(reference, |tx| tx.forget_deferred_interrupt(&intent.run_id))?;
                }
                Err(_)
                    if thalamus_harness::process_identity::proven_gone(&intent.expected_host) =>
                {
                    self.store
                        .write(reference, |tx| tx.forget_deferred_interrupt(&intent.run_id))?;
                }
                Err(_) => {
                    tracing::warn!(target:"runner",session_ref=reference,run_id=%intent.run_id,"native Stop remains pending; later sends stay gated");
                    return Err(
                        "the exact native host has not acknowledged its pending Stop".into(),
                    );
                }
            }
        }
        Ok(())
    }
}
