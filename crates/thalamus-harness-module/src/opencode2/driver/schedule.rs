//! When the driver reads a session again. A change the server announces starts a pass a
//! moment later ([`DEBOUNCE`]), so a burst of events (a reply ending, its tool results,
//! the session going idle) costs one pass. While the session runs, a slow safety pass
//! ([`SAFETY`]) covers a change whose event never arrived. Right after the session's
//! execution ends it looks again sooner ([`SETTLE`]): OpenCode 2.2.3 publishes the end
//! (`session.execution.succeeded` and its siblings) a moment before it stops listing the
//! session as active (`run-coordinator.ts`: `settled` runs before `settle`), and a run
//! ends only once the session is idle.
//!
//! A pass that fails waits a growing backoff before the next one, however many events
//! arrive meanwhile. A pass that keeps failing the same way at ingest is stuck: the
//! driver reports that once and keeps retrying at the longest backoff, so a fix (the
//! person undoing the message, a store that recovers) heals the session. A pass that
//! found the runner too busy to take its messages is only retried: that says nothing
//! about the messages, so it never makes the session stuck.
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;
use tokio::time::{Duration, Instant};

/// How long a pass waits after the event that asked for it, so the events that follow it
/// closely fold into the same pass.
pub(super) const DEBOUNCE: Duration = Duration::from_millis(50);
/// How soon a running session is read again when no event says it changed.
pub(super) const SAFETY: Duration = Duration::from_secs(15);
/// How soon a session is read again while its execution has just ended but the server
/// still lists it active.
pub(super) const SETTLE: Duration = Duration::from_millis(500);
/// How long after an execution's end a still-active session is checked at the
/// [`SETTLE`] pace before the driver goes back to the normal safety interval.
pub(super) const SETTLE_FOR: Duration = Duration::from_secs(10);
/// The wait after a first failed pass; each further failure in a row doubles it.
pub(super) const BACKOFF_FIRST: Duration = Duration::from_secs(1);
/// The longest wait between failing passes.
pub(super) const BACKOFF_MAX: Duration = Duration::from_secs(60);
/// How many passes in a row must fail the same way at ingest before the session is
/// stuck.
pub(super) const STUCK_AFTER: u32 = 5;

/// What a pass learned of whether the session runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Activity {
    Idle,
    Busy,
    /// The server didn't say (its activity read failed, or a caller's pass didn't ask).
    /// Treated as running: taking it for idle would stop looking at a session that may
    /// still be writing.
    Unknown,
}

/// Why a pass failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Failure {
    /// Parking deliberately keeps the runner from taking in the host's transcript.
    Parked { during_ingest: bool },
    /// Reading the server failed. The server may answer again shortly, so this never
    /// makes the session stuck.
    Read(String),
    /// The runner refused the pass's messages unread because other work held the
    /// session's lock or the store's single writer for longer than the runner waits for
    /// them (`session_busy`, `store_busy`). Nothing is wrong with the messages and a
    /// later pass gets them in, so this never makes the session stuck, however often
    /// it repeats.
    Busy(String),
    /// The runner could not take in what the server holds. `at` is the oldest message the
    /// pass could not get past, when it got as far as one.
    Ingest { detail: String, at: Option<String> },
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Failure::Parked { .. } => f.write_str("host_parked"),
            Failure::Read(detail) => write!(f, "reading the server failed: {detail}"),
            Failure::Busy(detail) => write!(f, "the runner was busy with other work: {detail}"),
            Failure::Ingest { detail, .. } => write!(f, "{detail}"),
        }
    }
}

/// What a pass's outcome changed in the session's record of failures.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Note {
    /// The session is parked; wait for another wake, not a retry timer.
    Parked,
    /// It succeeded, and the session wasn't stuck.
    Fine,
    /// It succeeded after the session was stuck.
    Recovered,
    /// It failed; the next pass waits out the backoff.
    Failed,
    /// It failed at ingest the same way [`STUCK_AFTER`] or more times in a row: `first`
    /// the time the session became stuck.
    Stuck { first: bool },
}

/// A session's failed passes in a row: the backoff the next pass waits for, and whether
/// the session is stuck.
#[derive(Debug, Default)]
pub(super) struct Failures {
    /// The last failure, and how many passes in a row failed with exactly it.
    last: Option<Failure>,
    repeats: u32,
    /// How many passes in a row failed, whatever with: it sets the backoff.
    count: u32,
    retry_at: Option<Instant>,
    stuck: bool,
}

impl Failures {
    /// Record a pass's `outcome` at `now`.
    pub(super) fn note(&mut self, outcome: &Result<Activity, Failure>, now: Instant) -> Note {
        let failure = match outcome {
            Err(Failure::Parked { .. }) => {
                *self = Self::default();
                return Note::Parked;
            }
            Ok(_) => {
                let stuck = self.stuck;
                *self = Self::default();
                return if stuck { Note::Recovered } else { Note::Fine };
            }
            Err(failure) => failure,
        };
        // A pass that found the runner busy learned nothing about the session's messages,
        // so it neither adds to a run of identical ingest failures nor breaks one.
        if !matches!(failure, Failure::Busy(_)) {
            if self.last.as_ref() == Some(failure) {
                self.repeats += 1;
            } else {
                self.last = Some(failure.clone());
                self.repeats = 1;
            }
        }
        let doublings = self.count.min(16);
        self.count = self.count.saturating_add(1);
        let wait = BACKOFF_FIRST
            .saturating_mul(1 << doublings)
            .min(BACKOFF_MAX);
        self.retry_at = Some(now + wait);
        if matches!(failure, Failure::Ingest { .. }) && self.repeats >= STUCK_AFTER {
            let first = !self.stuck;
            self.stuck = true;
            return Note::Stuck { first };
        }
        Note::Failed
    }

    /// When the next pass may run, while passes are failing.
    pub(super) fn retry_at(&self) -> Option<Instant> {
        self.retry_at
    }
}

/// One session's pass schedule, shared by its task, the event stream that wakes it, and
/// the callers whose passes count toward its failures.
#[derive(Default)]
pub(super) struct Schedule {
    wake: Notify,
    /// A change the server announced that no pass has started to read yet.
    changed: AtomicBool,
    /// How many changes the server announced, and how many of them a pass has read.
    announced: AtomicU64,
    read: tokio::sync::watch::Sender<u64>,
    words: tokio::sync::watch::Sender<Words>,
    /// Keep the worker holder through debounce and backoff, not just the read.
    pending: Mutex<Option<super::super::idle::Activity>>,
    /// Until when the session's execution has just ended (see [`SETTLE`]).
    settling: Mutex<Option<Instant>>,
    pub(super) failures: Mutex<Failures>,
    /// The session's task was started.
    started: AtomicBool,
    /// The session is no longer hosted: its task ends.
    closed: AtomicBool,
}

/// The live words of the newest reply, as they wait for the messages before it.
#[derive(Default)]
enum Words {
    #[default]
    Out,
    Held(String),
    LetGo(String),
}

/// Says when it's dropped that the words it was given for went out.
pub(super) struct WordsOut(Arc<Schedule>);

impl Drop for WordsOut {
    fn drop(&mut self) {
        self.0.words.send_replace(Words::Out);
    }
}

impl Schedule {
    /// A change to read: a pass runs shortly. Answers `true` the first time, when the
    /// caller must start the session's task ([`run`]).
    pub(super) fn changed(&self, activity: Option<super::super::idle::Activity>) -> bool {
        if activity.is_some() {
            *self.pending.lock().unwrap() = activity;
        }
        self.announced.fetch_add(1, Ordering::SeqCst);
        self.changed.store(true, Ordering::SeqCst);
        self.wake.notify_one();
        !self.started.swap(true, Ordering::SeqCst)
    }

    /// How many changes the server has announced so far.
    pub(super) fn announced(&self) -> u64 {
        self.announced.load(Ordering::SeqCst)
    }

    /// Hold the words of `reply` until the messages before it are stored: until a pass has read
    /// the first `changes` changes, or comes to the reply itself. That takes at most `longest`.
    /// Answers whether they are stored, and a guard to drop once the words went out.
    pub(super) async fn hold_words(
        self: &Arc<Self>,
        reply: &str,
        changes: u64,
        longest: Duration,
    ) -> (WordsOut, bool) {
        self.words.send_replace(Words::Held(reply.to_owned()));
        let out = WordsOut(self.clone());
        let mut read = self.read.subscribe();
        let mut words = self.words.subscribe();
        let all_read = async { read.wait_for(|read| *read >= changes).await.is_ok() };
        let let_go = async {
            let go = |words: &Words| matches!(words, Words::LetGo(mid) if mid == reply);
            words.wait_for(go).await.is_ok()
        };
        let met = async {
            tokio::select! {
                met = all_read => met,
                met = let_go => met,
            }
        };
        (out, tokio::time::timeout(longest, met).await == Ok(true))
    }

    /// Whether the words of `reply` are held until the messages before it are stored.
    pub(super) fn holds_words(&self, reply: &str) -> bool {
        matches!(&*self.words.borrow(), Words::Held(mid) if mid == reply)
    }

    /// The messages before `reply` are stored: let its held words go, and wait until they went
    /// out, for a second at most. The runner drops the words of a reply that is stored, so a
    /// short reply that is complete when a pass reads it would never stream. Readers get a
    /// moment to take them.
    pub(super) async fn let_words_go(&self, reply: &str) {
        self.words.send_replace(Words::LetGo(reply.to_owned()));
        let mut words = self.words.subscribe();
        let out = words.wait_for(|words| !matches!(words, Words::LetGo(mid) if mid == reply));
        let _ = tokio::time::timeout(Duration::from_secs(1), out).await;
        tokio::time::sleep(DEBOUNCE).await;
    }

    /// The session's execution ended at `now`.
    pub(super) fn execution_ended(&self, now: Instant) {
        *self.settling.lock().unwrap() = Some(now + SETTLE_FOR);
    }

    /// The session's execution (re)started: a later busy answer is no longer the end
    /// settling.
    pub(super) fn execution_started(&self) {
        *self.settling.lock().unwrap() = None;
    }

    /// End the session's task.
    pub(super) fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.wake.notify_one();
    }

    fn closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// How soon a session that answered busy (or didn't say) is read again.
    fn recheck(&self, now: Instant) -> Duration {
        match *self.settling.lock().unwrap() {
            Some(until) if now < until => SETTLE,
            _ => SAFETY,
        }
    }
}

/// A session's task: run `pass` when the schedule says, until the schedule closes or
/// `pass` answers `None` (the driver is gone). `pass` records its own outcome in the
/// schedule's failures before answering.
pub(super) async fn run<P, F>(schedule: Arc<Schedule>, mut pass: P)
where
    P: FnMut() -> F,
    F: Future<Output = Option<Result<Activity, Failure>>>,
{
    let mut recheck: Option<Instant> = None;
    let mut working = None;
    loop {
        let woken = match recheck {
            Some(at) => tokio::select! {
                _ = schedule.wake.notified() => true,
                _ = tokio::time::sleep_until(at) => false,
            },
            None => {
                schedule.wake.notified().await;
                true
            }
        };
        if schedule.closed() {
            return;
        }
        if woken {
            tokio::time::sleep(DEBOUNCE).await;
            // A wake whose change an earlier pass already read: nothing to do yet.
            let due = recheck.is_some_and(|at| Instant::now() >= at);
            if !schedule.changed.load(Ordering::SeqCst) && !due {
                continue;
            }
        }
        // After a failed pass, the next one waits out its backoff; the changes announced
        // meanwhile are all read by that one pass.
        let retry_at = schedule.failures.lock().unwrap().retry_at();
        if let Some(at) = retry_at {
            tokio::time::sleep_until(at).await;
            if schedule.closed() {
                return;
            }
        }
        {
            let mut pending = schedule.pending.lock().unwrap();
            schedule.changed.store(false, Ordering::SeqCst);
            if pending.is_some() {
                working = pending.take();
            }
        }
        let announced = schedule.announced();
        let Some(outcome) = pass().await else {
            return;
        };
        if outcome.is_ok() {
            schedule.read.send_replace(announced);
        }
        let now = Instant::now();
        recheck = match outcome {
            Ok(Activity::Idle) | Err(Failure::Parked { .. }) => {
                working.take();
                *schedule.settling.lock().unwrap() = None;
                None
            }
            Ok(Activity::Busy | Activity::Unknown) => Some(now + schedule.recheck(now)),
            // A failed pass is retried once its backoff ends, even if no event comes.
            Err(_) => schedule.failures.lock().unwrap().retry_at(),
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::atomic::AtomicUsize;

    fn ingest(detail: &str) -> Failure {
        Failure::Ingest {
            detail: detail.into(),
            at: Some("msg_a".into()),
        }
    }

    /// Each failure in a row doubles the wait before the next pass, up to a minute; a
    /// success clears it.
    #[test]
    fn failed_passes_back_off_and_a_success_resets_them() {
        let now = Instant::now();
        let mut failures = Failures::default();
        let mut waits = Vec::new();
        for _ in 0..8 {
            failures.note(&Err(Failure::Read("refused".into())), now);
            waits.push(failures.retry_at().unwrap() - now);
        }
        let seconds: Vec<u64> = waits.iter().map(Duration::as_secs).collect();
        assert_eq!(seconds, [1, 2, 4, 8, 16, 32, 60, 60]);
        assert_eq!(failures.note(&Ok(Activity::Idle), now), Note::Fine);
        assert_eq!(failures.retry_at(), None);
        failures.note(&Err(Failure::Read("refused".into())), now);
        assert_eq!(failures.retry_at().unwrap() - now, BACKOFF_FIRST);
    }

    #[test]
    fn a_parked_session_does_not_retry_transcript_intake() {
        let now = Instant::now();
        let mut failures = Failures::default();
        failures.note(&Err(ingest("an earlier failure")), now);
        let parked = super::super::handing_failure("host_parked".into(), Some("msg_a".into()));
        for _ in 0..=STUCK_AFTER {
            let note = failures.note(&Err(parked.clone()), now);
            assert!(!matches!(note, Note::Stuck { .. }), "{note:?}");
            assert_eq!(failures.retry_at(), None, "parking armed an intake retry");
        }
    }

    /// The same ingest failure five times in a row makes the session stuck, reported once;
    /// a different failure starts the count again, a read failure never makes it stuck,
    /// and a success after it reports the recovery.
    #[test]
    fn repeated_identical_ingest_failures_make_the_session_stuck() {
        let now = Instant::now();
        let mut failures = Failures::default();
        for _ in 0..20 {
            assert_eq!(
                failures.note(&Err(Failure::Read("timed out".into())), now),
                Note::Failed
            );
        }
        let mut failures = Failures::default();
        for _ in 0..STUCK_AFTER - 1 {
            assert_eq!(
                failures.note(&Err(ingest("invalid_message")), now),
                Note::Failed
            );
        }
        assert_eq!(
            failures.note(&Err(ingest("window_ingest_failed")), now),
            Note::Failed,
            "a different failure starts the count again"
        );
        for _ in 2..STUCK_AFTER {
            assert_eq!(
                failures.note(&Err(ingest("window_ingest_failed")), now),
                Note::Failed
            );
        }
        assert_eq!(
            failures.note(&Err(ingest("window_ingest_failed")), now),
            Note::Stuck { first: true }
        );
        assert_eq!(
            failures.note(&Err(ingest("window_ingest_failed")), now),
            Note::Stuck { first: false }
        );
        assert_eq!(failures.retry_at().unwrap() - now, BACKOFF_MAX);
        assert_eq!(failures.note(&Ok(Activity::Busy), now), Note::Recovered);
        assert_eq!(failures.note(&Ok(Activity::Busy), now), Note::Fine);
    }

    /// A pass the runner refused because other work held its session lock or store writer
    /// backs off like any failure but never makes the session stuck, however often it
    /// repeats. Between identical ingest failures it neither counts toward the five nor
    /// starts the count again.
    #[test]
    fn a_busy_runner_never_makes_the_session_stuck() {
        let now = Instant::now();
        let mut failures = Failures::default();
        for busy in ["store_busy", "session_busy"] {
            for _ in 0..STUCK_AFTER * 4 {
                assert_eq!(
                    failures.note(&Err(Failure::Busy(busy.into())), now),
                    Note::Failed
                );
            }
        }
        assert_eq!(failures.retry_at().unwrap() - now, BACKOFF_MAX);
        assert_eq!(failures.note(&Ok(Activity::Busy), now), Note::Fine);
        assert_eq!(failures.retry_at(), None);

        for _ in 0..STUCK_AFTER - 1 {
            assert_eq!(
                failures.note(&Err(ingest("invalid_message")), now),
                Note::Failed
            );
            assert_eq!(
                failures.note(&Err(Failure::Busy("store_busy".into())), now),
                Note::Failed
            );
        }
        assert_eq!(
            failures.note(&Err(ingest("invalid_message")), now),
            Note::Stuck { first: true }
        );
    }

    /// A scripted pass: each call answers the next scripted outcome (the last one once
    /// the script runs out), records it in the schedule's failures as the driver's pass
    /// does, and counts itself.
    struct Script {
        schedule: Arc<Schedule>,
        outcomes: Mutex<VecDeque<Result<Activity, Failure>>>,
        last: Mutex<Option<Result<Activity, Failure>>>,
        passes: AtomicUsize,
    }

    impl Script {
        fn start(outcomes: Vec<Result<Activity, Failure>>) -> Arc<Self> {
            let script = Arc::new(Self {
                schedule: Arc::new(Schedule::default()),
                outcomes: Mutex::new(outcomes.into()),
                last: Mutex::new(None),
                passes: AtomicUsize::new(0),
            });
            let runner = script.clone();
            assert!(script.schedule.changed(None));
            tokio::spawn(run(script.schedule.clone(), move || {
                let script = runner.clone();
                async move {
                    script.passes.fetch_add(1, Ordering::SeqCst);
                    let outcome = {
                        let mut outcomes = script.outcomes.lock().unwrap();
                        let mut last = script.last.lock().unwrap();
                        if let Some(next) = outcomes.pop_front() {
                            *last = Some(next);
                        }
                        last.clone().unwrap()
                    };
                    script
                        .schedule
                        .failures
                        .lock()
                        .unwrap()
                        .note(&outcome, Instant::now());
                    Some(outcome)
                }
            }));
            script
        }

        fn passes(&self) -> usize {
            self.passes.load(Ordering::SeqCst)
        }
    }

    /// While passes fail, events arriving every 50 ms start no extra pass: the next pass
    /// waits out the backoff (1 s, then 2 s, then 4 s, then 8 s), and it runs then even
    /// with no new event.
    #[tokio::test(start_paused = true)]
    async fn a_failing_pass_waits_for_its_backoff_whatever_events_arrive() {
        let script = Script::start(vec![Err(Failure::Read("connection reset".into()))]);
        for _ in 0..70 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            script.schedule.changed(None);
        }
        // 3.5 s of events: the first pass (at 0.05 s), then one as each backoff ended
        // (at 1.05 s and 3.05 s).
        assert_eq!(script.passes(), 3);
        // The events after the third pass fold into the next one, 4 s after it.
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(script.passes(), 4);
        // No event since: the pass after the 8 s backoff runs all the same.
        tokio::time::sleep(Duration::from_secs(7)).await;
        assert_eq!(script.passes(), 5);
    }

    #[tokio::test(start_paused = true)]
    async fn parked_intake_waits_for_a_wake_instead_of_polling() {
        let parked = super::super::handing_failure("host_parked".into(), Some("msg_a".into()));
        let script = Script::start(vec![Err(parked), Ok(Activity::Idle)]);
        tokio::time::sleep(BACKOFF_MAX * 2).await;
        assert_eq!(script.passes(), 1, "a parked pass ran again on a timer");
        script.schedule.changed(None);
        tokio::time::sleep(DEBOUNCE + Duration::from_millis(10)).await;
        assert_eq!(
            script.passes(),
            2,
            "the next wake must still schedule intake"
        );
    }

    /// A session whose activity the server didn't say is looked at again, as a running one
    /// is; an idle one is left until its next event.
    #[tokio::test(start_paused = true)]
    async fn a_session_of_unknown_activity_is_read_again() {
        let unknown = Script::start(vec![Ok(Activity::Unknown)]);
        let idle = Script::start(vec![Ok(Activity::Idle)]);
        tokio::time::sleep(SAFETY * 2 + Duration::from_secs(1)).await;
        assert_eq!(unknown.passes(), 3);
        assert_eq!(idle.passes(), 1);
    }

    /// A running session is read again at the slow safety pace, but quickly while its
    /// execution has just ended and the server still lists it active.
    #[tokio::test(start_paused = true)]
    async fn a_busy_session_is_read_at_the_safety_pace_and_quickly_while_settling() {
        let busy = Script::start(vec![Ok(Activity::Busy)]);
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(
            busy.passes(),
            1,
            "no event, no end: only the safety pass waits"
        );
        busy.schedule.execution_ended(Instant::now());
        busy.schedule.changed(None);
        tokio::time::sleep(Duration::from_secs(2)).await;
        // The end's own pass, then one about every half second.
        let settling = busy.passes();
        assert!((4..=6).contains(&settling), "{settling} passes");
        // The settling window closes: back to the safety pace.
        tokio::time::sleep(SETTLE_FOR).await;
        let settled = busy.passes();
        tokio::time::sleep(SAFETY - Duration::from_secs(1)).await;
        assert!(
            busy.passes() - settled <= 1,
            "{settled} then {}",
            busy.passes()
        );
    }

    /// A reply's words wait for the pass that reads what was announced before it, and not
    /// longer than they are told to: a pass that fails reads nothing.
    #[tokio::test(start_paused = true)]
    async fn a_wait_ends_with_the_pass_that_read_the_change() {
        let waits = Duration::from_secs(3);
        let script = Script::start(vec![
            Ok(Activity::Busy),
            Err(Failure::Read("connection reset".into())),
            Ok(Activity::Busy),
        ]);
        let schedule = &script.schedule;
        let stored = |changes, longest| async move {
            let (_out, stored) = schedule.hold_words("msg_a", changes, longest).await;
            stored
        };
        let started = Instant::now();
        assert!(stored(schedule.announced(), waits).await);
        assert!(started.elapsed() <= DEBOUNCE * 2);
        // What is read already needs no wait.
        assert!(stored(1, Duration::ZERO).await);

        schedule.changed(None);
        let started = Instant::now();
        assert!(stored(2, waits).await);
        assert!(
            started.elapsed() >= BACKOFF_FIRST,
            "the failed pass counted"
        );
        assert!(!stored(3, waits).await);
    }

    /// A pass that comes to the reply lets its words go, and stores it only once they went out.
    #[tokio::test(start_paused = true)]
    async fn a_pass_lets_the_words_of_its_reply_go_first() {
        let schedule = Arc::new(Schedule::default());
        let words = {
            let schedule = schedule.clone();
            tokio::spawn(async move {
                let waits = Duration::from_secs(3);
                let (out, stored) = schedule.hold_words("msg_a", 1, waits).await;
                let let_go = Instant::now();
                tokio::time::sleep(Duration::from_millis(40)).await;
                drop(out);
                (stored, let_go)
            })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(schedule.holds_words("msg_a"));
        assert!(!schedule.holds_words("msg_b"));
        let came = Instant::now();
        schedule.let_words_go("msg_a").await;
        assert_eq!(came.elapsed(), Duration::from_millis(40) + DEBOUNCE);
        assert_eq!(words.await.unwrap(), (true, came));
        assert!(!schedule.holds_words("msg_a"));
    }

    /// A burst of events starts one pass, and an event during a pass one more.
    #[tokio::test(start_paused = true)]
    async fn a_burst_of_events_costs_one_pass() {
        let idle = Script::start(vec![Ok(Activity::Idle)]);
        for _ in 0..5 {
            idle.schedule.changed(None);
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(idle.passes(), 1);
        for _ in 0..5 {
            idle.schedule.changed(None);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(idle.passes() <= 3, "{} passes", idle.passes());
        idle.schedule.close();
        tokio::time::sleep(Duration::from_secs(1)).await;
        let closed = idle.passes();
        idle.schedule.changed(None);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(idle.passes(), closed, "a closed schedule runs no pass");
    }
}
