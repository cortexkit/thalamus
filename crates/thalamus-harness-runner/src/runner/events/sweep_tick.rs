//! One tick of the watcher ([`Runner::spawn_watcher`]). A chat's visit that has to wait, for
//! its harness above all, goes on beside the later ticks, so a chat that hangs doesn't delay
//! the care of the others.
use super::*;
use tokio::sync::{oneshot, Semaphore};

/// How many visits may go on beside the one a tick is at. Together they are as many as
/// recovery works on at once.
const BESIDE: usize = RECOVERY_CONCURRENCY - 1;

/// What the watcher started and doesn't wait for. All of it ends with the watcher.
pub(super) struct Beside {
    tasks: tokio::task::JoinSet<()>,
    visits: Arc<Semaphore>,
    recovery: Arc<Semaphore>,
    forks: Arc<Semaphore>,
}

impl Default for Beside {
    fn default() -> Self {
        Self {
            tasks: Default::default(),
            visits: Arc::new(Semaphore::new(BESIDE)),
            recovery: Arc::new(Semaphore::new(1)),
            forks: Arc::new(Semaphore::new(1)),
        }
    }
}

impl Beside {
    /// Do `work` here until it has to wait for something, and from then on in a task of its
    /// own, as soon as `slots` has room for one.
    async fn go_on(
        &mut self,
        slots: Arc<Semaphore>,
        work: impl std::future::Future<Output = ()> + Send + 'static,
    ) {
        while let Some(ended) = self.tasks.try_join_next() {
            if let Err(error) = ended {
                tracing::error!(target: "runner", %error, "a session's background visit failed");
            }
        }
        let mut work = Box::pin(work);
        let slot = tokio::select! {
            biased;
            () = &mut work => return,
            slot = slots.acquire_owned() => slot,
        };
        self.tasks.spawn(async move {
            work.await;
            drop(slot);
        });
    }
}

/// Why a tick visits a session.
#[derive(Default)]
struct Visit {
    /// The full list of sessions named it.
    listed: bool,
    /// It was written since its last visit.
    written: bool,
}

#[derive(Default)]
struct Tick {
    visits: BTreeMap<String, Visit>,
    stats: SweepPassStats,
    /// The backstop pass that ended with this tick, and the sessions it still had to visit.
    finished: Option<(tokio::time::Instant, SweepPassStats)>,
    left: BTreeSet<String>,
    /// A media backfill step ran, which may have finished the backfill's pass.
    backfilled: bool,
}

/// What a visit counted, and whether a media backfill step ran.
type Visited = (SweepPassStats, bool);

impl Tick {
    fn add(&mut self, session_ref: &str, (stats, backfilled): Visited) {
        match &mut self.finished {
            Some((_, finished)) if self.left.contains(session_ref) => finished.merge(stats),
            _ => self.stats.merge(stats),
        }
        self.backfilled |= backfilled;
    }
}

/// A session being visited: no other tick visits it until this is dropped.
struct Visiting<'a>(&'a Runner, &'a str);

impl Drop for Visiting<'_> {
    fn drop(&mut self) {
        let sets = self.0.sweep_sets.lock();
        sets.unwrap_or_else(|p| p.into_inner())
            .visiting
            .remove(self.1);
    }
}

impl Runner {
    /// One tick of the watcher: refresh the sessions with work outstanding, and expire or
    /// finish deleting the ones past their retention.
    ///
    /// Nearly every stored session has ended or sits idle, so a tick doesn't visit them
    /// all ([`crate::runner::SweepSets`]). It visits the sessions written since their last
    /// visit, the ones whose last visit found work outstanding, the ones whose next timed duty
    /// has come, and a share of the backstop pass, which visits every session once per
    /// [`SWEEP_PASS`] to catch anything the others missed. The first sweep after a start
    /// visits every session at once.
    ///
    /// This waits for each visit in turn. The watcher runs [`Self::sweep_beside`].
    pub async fn sweep(&self) {
        #[cfg(feature = "test-support")]
        let clock = crate::runner::retention::TestClockRequest::path();
        #[cfg(feature = "test-support")]
        let advance = clock
            .as_deref()
            .and_then(crate::runner::retention::TestClockRequest::pending);
        self.scrub_receipts();
        self.recover_due().await;
        self.reconcile_fork_bases();
        self.fork_retention().await;
        let Some(mut tick) = self.begin_tick() else {
            return;
        };
        #[cfg(feature = "test-support")]
        if let Some(request) = &advance {
            tick.visits
                .entry(request.session_ref.clone())
                .or_default()
                .listed = true;
        }
        #[cfg(any(test, feature = "test-seams"))]
        crate::runner::tests_sweep_cost::count("selected", tick.visits.len());
        for (session_ref, visit) in std::mem::take(&mut tick.visits) {
            if let Some(visited) = self.visit(&session_ref, visit).await {
                tick.add(&session_ref, visited);
            }
        }
        self.settle_backfill(tick.backfilled);
        #[cfg(feature = "test-support")]
        if let (Some(path), Some(request)) = (clock.as_deref(), advance) {
            if let Err(refusal) = self.acknowledge_test_retention_clock(path, &request) {
                tracing::warn!(target: "runner", reason = %refusal.message, "retention clock acknowledgement will retry");
            }
        }
        self.end_tick(tick);
    }

    /// [`Self::sweep`] for the watcher: recovery, the care of the forks and each visit go on
    /// in `beside` once they have to wait.
    pub(super) async fn sweep_beside(self: &Arc<Self>, beside: &mut Beside) {
        // A test that moves the clock is told once the session's visit is over.
        #[cfg(feature = "test-support")]
        if crate::runner::retention::TestClockRequest::path()
            .as_deref()
            .and_then(crate::runner::retention::TestClockRequest::pending)
            .is_some()
        {
            return self.sweep().await;
        }
        self.scrub_receipts();
        let recovers = self
            .recovery
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .has_work();
        if beside.recovery.available_permits() == 0 {
            // The pass under way looks for the retries that have come due meanwhile.
            self.recovery_priority.notify_one();
        } else if recovers {
            let runner = self.clone();
            let recovery = async move {
                if runner.recover_due().await {
                    // Visit the recovered sessions now rather than at the next interval.
                    runner.wake.notify_one();
                }
            };
            beside.go_on(beside.recovery.clone(), recovery).await;
        }
        // Every tick: these two read only the fork records, which are few (a fork's go an
        // hour after it finishes), and poll what decides a fork's end and its child's
        // deletion, a fork's own deadline, Astrocyte's read watermark and the backoff
        // after a failed delete, none of which writes anything a tick could wait for.
        self.reconcile_fork_bases();
        if beside.forks.available_permits() > 0 {
            let runner = self.clone();
            let forks = async move { runner.fork_retention().await };
            beside.go_on(beside.forks.clone(), forks).await;
        }
        let Some(mut tick) = self.begin_tick() else {
            return;
        };
        for (session_ref, visit) in std::mem::take(&mut tick.visits) {
            let (visited, mut answer) = oneshot::channel();
            let (runner, session) = (self.clone(), session_ref.clone());
            let work = async move {
                let Some(done) = runner.visit(&session, visit).await else {
                    return;
                };
                // The tick is over: the visit counts for the pass running now.
                if let Err((stats, backfilled)) = visited.send(done) {
                    runner.settle_backfill(backfilled);
                    let mut sets = runner.sweep_sets.lock().unwrap_or_else(|p| p.into_inner());
                    sets.pass_stats.merge(stats);
                }
            };
            beside.go_on(beside.visits.clone(), work).await;
            answer.close();
            if let Ok(visited) = answer.try_recv() {
                tick.add(&session_ref, visited);
            }
        }
        self.settle_backfill(tick.backfilled);
        self.end_tick(tick);
    }

    fn scrub_receipts(&self) {
        if let Err(error) = self.store.scrub_landed_receipt_text() {
            tracing::warn!(target: "runner", %error, "landed receipt text conversion will retry on the next sweep");
        }
    }

    async fn recover_due(&self) -> bool {
        self.recover_pending().await.unwrap_or_else(|error| {
            tracing::warn!(target: "runner", reason = "recovery_scan_failed", error = %error, "session recovery scan will retry from the watcher");
            false
        })
    }

    /// See whether the media backfill's pass finished, after a step that changed its list.
    fn settle_backfill(&self, backfilled: bool) {
        if backfilled {
            self.settle_media_backfill();
        }
    }

    /// The sessions this tick visits; `None` when they can't be read.
    fn begin_tick(&self) -> Option<Tick> {
        // Every tick: it checks one in-memory set and reads nothing while it is empty.
        self.delete_changed_lines_later();
        self.prune_events_later();
        let started = tokio::time::Instant::now();
        let mut tick = Tick::default();
        let starts_pass = self
            .sweep_sets
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .pass_ends
            .is_none_or(|ends| started >= ends);
        let listed = |session: String| {
            let visit = Visit {
                listed: true,
                written: false,
            };
            (session, visit)
        };
        if starts_pass {
            self.expire_harness_move_packages();
            let mut refs = self.store.session_refs().ok()?;
            refs.extend(self.store.held_deletions().ok()?);
            if let Err(error) = self.store.prune_deleted_calls(self.now()) {
                tracing::warn!(target: "runner", %error, "deleted call identities will be pruned on the next retention pass");
            }
            // Writes that change what billing declares publish at once
            // (`publish_billing_change`), and so do expiry's cleanup and a fork's
            // deletion; each pass publishes again for a write site that missed it.
            if let Err(error) = self.publish_billing(None) {
                tracing::info!(target: "runner", %error, "OpenCode billing roots publication will retry on the next retention sweep");
            }
            self.settle_media_backfill();
            self.forget_old_step_answers_later();
            self.list_old_events_later();
            let known: BTreeSet<&String> = refs.iter().collect();
            self.forget_unlisted_sessions(&known);
            self.forget_upload_copies(&known);
            self.sweep_skips
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .retain(|session, _| known.contains(session));
            let mut sets = self.sweep_sets.lock().unwrap_or_else(|p| p.into_inner());
            sets.active.retain(|session| known.contains(session));
            sets.due.retain(|session, _| known.contains(session));
            if let Some(ends) = sets.pass_ends.replace(started + SWEEP_PASS) {
                tick.finished = Some((ends - SWEEP_PASS, std::mem::take(&mut sets.pass_stats)));
                // Credit visits to the old pass if they were still on its backstop.
                tick.left.extend(sets.backstop.drain(..));
                tick.visits.extend(tick.left.iter().cloned().map(listed));
                sets.backstop = refs.into();
            } else {
                tick.visits.extend(refs.into_iter().map(listed));
            }
        }
        let now = self.now();
        let over = self.idle_processes_over();
        let written = self.store.written.take();
        #[cfg(any(test, feature = "test-seams"))]
        crate::runner::tests_sweep_cost::count("written", written.len());
        let mut sets = self.sweep_sets.lock().unwrap_or_else(|p| p.into_inner());
        // The pass's share for this tick: what it has left, spread over the seconds
        // it has left, so a pass of every session never lands on one tick.
        let seconds_left = sets
            .pass_ends
            .map_or(1, |ends| ends.saturating_duration_since(started).as_secs())
            .max(1);
        let share = sets
            .backstop
            .len()
            .div_ceil(usize::try_from(seconds_left).unwrap_or(usize::MAX));
        let share: Vec<String> = sets.backstop.drain(..share).collect();
        #[cfg(any(test, feature = "test-seams"))]
        crate::runner::tests_sweep_cost::count("backstop", share.len());
        tick.visits.extend(share.into_iter().map(listed));
        let due: Vec<String> = sets
            .due
            .iter()
            .filter(|(_, at)| **at <= now)
            .map(|(session, _)| session.clone())
            .collect();
        #[cfg(any(test, feature = "test-seams"))]
        {
            crate::runner::tests_sweep_cost::count("active", sets.active.len());
            crate::runner::tests_sweep_cost::count("due", due.len());
        }
        for session in written {
            tick.visits.entry(session).or_default().written = true;
        }
        for session in sets.active.iter().cloned().chain(due).chain(over) {
            tick.visits.entry(session).or_default();
        }
        Some(tick)
    }

    /// Visit the session and note what it needs next, unless a visit of an earlier tick is
    /// still at it.
    async fn visit(&self, session_ref: &str, visit: Visit) -> Option<Visited> {
        {
            let mut sets = self.sweep_sets.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(again) = sets.visiting.get_mut(session_ref) {
                // That visit may have read the session before it was written.
                *again |= visit.written;
                return None;
            }
            sets.visiting.insert(session_ref.to_owned(), false);
        }
        let _visiting = Visiting(self, session_ref);
        let mut stats = SweepPassStats::default();
        // A session found other than through the full list is visited only if that
        // list would name it, as before.
        let (next, media) = self
            .sweep_visit(session_ref, visit.listed, &mut stats)
            .await;
        self.leave_uploads_to_harness(session_ref).await;
        let session = session_ref.to_owned();
        let mut sets = self.sweep_sets.lock().unwrap_or_else(|p| p.into_inner());
        let next = if sets.visiting.get(session_ref) == Some(&true) {
            Next::Now
        } else {
            next
        };
        match next {
            Next::Now => {
                stats.now += 1;
                sets.due.remove(&session);
                sets.active.insert(session);
            }
            Next::At(at) => {
                sets.active.remove(&session);
                match at {
                    Some(at) => sets.due.insert(session, at),
                    None => sets.due.remove(&session),
                };
            }
            Next::Gone => {
                sets.active.remove(&session);
                sets.due.remove(&session);
            }
        }
        Some((stats, media))
    }

    /// Free the memory that an idle session's window takes, wherever it is kept. The next
    /// read of the window reads it from the harness again.
    pub(super) async fn let_go_of_window(&self, session_ref: &str, session: &sweep::SweepSession) {
        if let Some(compacting) = self.compaction() {
            compacting.sessions.let_go(session_ref, WINDOW_KEPT_IDLE);
        }
        if let Some(reader) = self.store.content.open_reader(session_ref) {
            reader.let_go(WINDOW_KEPT_IDLE);
        }
        if let (Some(host), Some(harness)) = (&session.host, self.hosts.get(&session.harness)) {
            harness.let_go_of_window(&host.id, WINDOW_KEPT_IDLE).await;
        }
    }

    fn end_tick(&self, tick: Tick) {
        self.sweep_sets
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .pass_stats
            .merge(tick.stats);
        if let Some((started, stats)) = tick.finished {
            tracing::info!(target: "runner", visited = stats.visited, observed = stats.observed,
                observed_parked = stats.observed_parked, observed_outstanding = stats.observed_outstanding,
                observed_unquiet = stats.observed_unquiet, now = stats.now, now_reasons = ?stats.now_reasons,
                elapsed_ms = started.elapsed().as_millis() as u64, "runner sweep pass completed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test(start_paused = true)]
    async fn four_visits_wait_at_a_time_and_the_next_starts_when_one_ends() {
        let started = Arc::new(AtomicUsize::new(0));
        let ended = Arc::new(Semaphore::new(0));
        let visits = {
            let (started, ended) = (started.clone(), ended.clone());
            tokio::spawn(async move {
                let mut beside = Beside::default();
                for _ in 0..6 {
                    let (started, ended) = (started.clone(), ended.clone());
                    let visit = async move {
                        started.fetch_add(1, Ordering::SeqCst);
                        ended.acquire().await.unwrap().forget();
                    };
                    beside.go_on(beside.visits.clone(), visit).await;
                }
                while beside.tasks.join_next().await.is_some() {}
            })
        };
        for (over, running) in [(0, 4), (1, 5), (1, 6)] {
            ended.add_permits(over);
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            assert_eq!(started.load(Ordering::SeqCst), running);
        }
        ended.add_permits(4);
        visits.await.unwrap();
    }
}
