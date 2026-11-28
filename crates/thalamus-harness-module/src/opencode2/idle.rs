//! The workers holder is needed only while its server has work.

use super::*;
use std::{ops::Deref, sync::Weak, time::Duration};
use tokio::time::Instant;

const WORKER_SERVER_IDLE_STOP_MINUTES: u64 = 2;

// Content readers know the recorded state folder, rather than the runner's host registry.
static WORKERS: Mutex<BTreeMap<String, Weak<Opencode2Host>>> = Mutex::new(BTreeMap::new());

pub(crate) fn worker_host(key: &str) -> Option<Arc<Opencode2Host>> {
    WORKERS.lock().unwrap().get(key).and_then(Weak::upgrade)
}

pub(super) struct Idle {
    clock: Arc<Mutex<Clock>>,
    pub(super) after: Mutex<Duration>,
}

#[derive(Default)]
struct Clock {
    calls: usize,
    since: Option<Instant>,
}

impl Default for Idle {
    fn default() -> Self {
        Self {
            clock: Arc::default(),
            after: Mutex::new(Duration::from_secs(60 * WORKER_SERVER_IDLE_STOP_MINUTES)),
        }
    }
}

impl Idle {
    pub(super) fn stop_if_elapsed(&self, busy: bool, commit: impl FnOnce()) -> bool {
        let after = *self.after.lock().unwrap();
        let mut clock = self.clock.lock().unwrap();
        if busy || clock.calls != 0 {
            clock.since = None;
            return false;
        }
        if clock.since.get_or_insert_with(Instant::now).elapsed() < after {
            return false;
        }
        commit();
        true
    }
}

pub(crate) struct Activity(Arc<Mutex<Clock>>);

impl Drop for Activity {
    fn drop(&mut self) {
        let mut clock = self.0.lock().unwrap();
        clock.calls -= 1;
        if clock.calls == 0 {
            clock.since = Some(Instant::now());
        }
    }
}

/// A worker client keeps the holder busy until the caller finishes, not just
/// until startup or the first HTTP request returns.
pub(crate) struct CallClient {
    client: Arc<Client>,
    _activity: Option<Activity>,
}

impl CallClient {
    pub(crate) fn new(client: Arc<Client>, activity: Option<Activity>) -> Self {
        Self {
            client,
            _activity: activity,
        }
    }
}

impl Deref for CallClient {
    type Target = Arc<Client>;

    fn deref(&self) -> &Self::Target {
        &self.client
    }
}

impl Opencode2Host {
    #[cfg(test)]
    pub(crate) fn set_workers_idle_for_test(&self, after: Duration) {
        let workers = &self.workers.as_ref().expect("workers configured").server;
        *workers.idle.as_ref().unwrap().after.lock().unwrap() = after;
    }

    pub(super) fn register_worker(self: &Arc<Self>) {
        if self.idle.is_some() {
            let mut workers = WORKERS.lock().unwrap();
            workers.retain(|_, host| host.strong_count() != 0);
            workers.insert(self.server_key(), Arc::downgrade(self));
        }
    }

    pub(super) fn standby_binding(
        &self,
        reference: &str,
        session: &StandbySession<'_>,
        check: StandbyCheck,
    ) -> Result<StandbyBind, crate::Error> {
        if matches!(check, StandbyCheck::Recovery) {
            // The runner already selected the adapter for the recorded session. A
            // dormant server needs only its in-memory binding, not a relaunch.
            return Ok(if self.remember_standby_session(reference, session) {
                StandbyBind::Bound
            } else {
                StandbyBind::NotHeld
            });
        }

        // Use the locator that identifies the session's stored messages. An observation
        // may arrive before startup has published that server's endpoint.
        let runner = self.runner.get().and_then(Weak::upgrade);
        let recorded;
        let content = if let Some(runner) = &runner {
            recorded = runner.recorded_content_locator(reference)?;
            recorded.as_ref()
        } else {
            session.content
        };
        let Some(ContentLocator::Opencode2 { server, .. }) = content else {
            return Ok(StandbyBind::NotHeld);
        };
        if server_endpoint(server).is_some() {
            return Ok(StandbyBind::NotHeld);
        }
        let Some(worker) = worker_host(server).filter(|host| host.unknown().is_none()) else {
            return Ok(StandbyBind::Unreachable);
        };
        if !worker.remember_standby_session(reference, session) {
            return Ok(StandbyBind::Starting);
        }
        let runner = runner.or_else(|| worker.runner.get().and_then(Weak::upgrade));
        // An unhanded send needs service. Observing an old run alone, for example
        // after a forced drain, must not start the replacement.
        if let Some(runner) = runner {
            if runner.session_has_unhanded_send(reference, session.lineage)? {
                return Ok(StandbyBind::NotHeld);
            }
        }
        Ok(StandbyBind::Bound)
    }

    fn remember_standby_session(&self, reference: &str, session: &StandbySession<'_>) -> bool {
        if self.this.get().is_none() || !self.worker_standby() {
            return false;
        }
        if let Some(handle) = session.handle {
            // Rebuild the same in-memory binding as a relaunch, without waking the holder.
            self.attach_session(
                session.key,
                Attached {
                    session: handle.id.clone(),
                    reference: reference.to_owned(),
                    directory: session.launch.project_root.clone(),
                },
                false,
            );
        }
        true
    }

    pub(super) fn activity(&self) -> Option<Activity> {
        let idle = self.idle.as_ref()?;
        let mut clock = idle.clock.lock().unwrap();
        clock.calls += 1;
        clock.since = None;
        Some(Activity(idle.clock.clone()))
    }

    pub(super) fn reset_idle(&self) {
        if let Some(idle) = &self.idle {
            idle.clock.lock().unwrap().since = Some(Instant::now());
        }
    }

    pub(super) fn worker_standby(&self) -> bool {
        self.idle.is_some()
            && !self.wanted.load(std::sync::atomic::Ordering::SeqCst)
            && self.unknown().is_none()
    }

    pub(crate) async fn content_client(&self) -> Result<CallClient, String> {
        self.client()
            .await
            .map_err(|error| format!("harness store unreadable: {error}"))
    }

    pub(crate) fn content_activity(&self) -> Option<Activity> {
        self.activity()
    }

    pub(super) fn clean_stopped_record(
        &self,
        record: &crate::holder::record::HolderRecord,
    ) -> bool {
        self.idle.is_some()
            && record.exit_reason == Some(crate::holder::record::ExitReason::Stopped)
            && matches!(ending::read(&self.ending_path()), Ok(None))
            && self
                .runner
                .get()
                .and_then(std::sync::Weak::upgrade)
                .is_some_and(|runner| {
                    matches!(
                        runner.server_has_outstanding_work(&self.server_key(), false),
                        Ok(false)
                    )
                })
    }

    pub(super) async fn maybe_stop_idle(&self) {
        let Some(idle) = &self.idle else { return };
        let mut server = self.server.lock().await;
        let Some(current) = server
            .as_ref()
            .filter(|s| s.ready && s.held.ended().is_none())
        else {
            return;
        };
        let busy = self.has_unresolved()
            || self
                .runner
                .get()
                .and_then(std::sync::Weak::upgrade)
                .is_none_or(|runner| {
                    !matches!(
                        runner.server_has_outstanding_work(&self.server_key(), true),
                        Ok(false)
                    )
                });
        if !idle.stop_if_elapsed(busy, || {
            // Commit to stopping while the activity count is still zero. A new
            // caller takes the server lock before using a client, so it waits for
            // the proven stop, then makes an ordinary on-demand start.
            self.wanted
                .store(false, std::sync::atomic::Ordering::SeqCst);
            publish_endpoint(&self.server_key(), None);
        }) {
            return;
        }
        let stopped = current.held.stop("idle").await;
        let end = current.held.end(self.stop_within()).await;
        if !matches!(end, Some(held::End::Exit(notice)) if notice.reason == crate::holder::record::ExitReason::Stopped)
        {
            // Do not detach or claim a clean stop if the holder did not confirm it.
            self.wanted.store(true, std::sync::atomic::Ordering::SeqCst);
            self.reset_idle();
            if current.held.ended().is_none() {
                publish_endpoint(
                    &self.server_key(),
                    Some(Reach::Held(current.held.endpoint.clone())),
                );
            }
            tracing::warn!(target: "opencode2", ?stopped, "the workers holder did not confirm its idle stop");
            return;
        }
        self.stop_server(&mut server);
        self.mark_dormant();
        match self.gone_within(self.stop_within()).await {
            Ok(()) => self.delete_holder_secret().await,
            Err(why) => {
                self.mark_unknown(format!("the idle workers holder {why} after its stop"));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn worker_idle_time_starts_when_the_last_call_finishes() {
        let idle = Idle::default();
        let after = Duration::from_secs(2);
        *idle.after.lock().unwrap() = after;
        idle.clock.lock().unwrap().calls = 2;
        let first = Activity(idle.clock.clone());
        let second = Activity(idle.clock.clone());
        tokio::time::advance(after).await;
        assert!(!idle.stop_if_elapsed(false, || panic!("two calls remain")));
        drop(first);
        tokio::time::advance(after).await;
        assert!(!idle.stop_if_elapsed(false, || panic!("one call remains")));
        drop(second);
        tokio::time::advance(after / 2).await;
        assert!(!idle.stop_if_elapsed(false, || panic!("the timer just restarted")));
        tokio::time::advance(after / 2).await;
        assert!(idle.stop_if_elapsed(false, || {}));
    }
}
