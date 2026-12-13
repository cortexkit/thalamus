use std::collections::HashMap;
use std::panic::Location;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// How long a wait for a session's lock goes before it names the holder, then again at
/// each further multiple.
const LONG_WAIT: Duration = Duration::from_secs(10);

/// The shortest hold of a session's lock worth a log line. Each place that takes the lock
/// logs a hold that is its longest so far for the session; without a floor every place
/// logs its first few holds of well under a millisecond after each start, which was close
/// to half of the module's log. A model step is meant to add at most about 10 ms, so a
/// hold below that delays nothing a person would look for.
const LOGGED_HOLD: Duration = Duration::from_millis(10);

#[derive(Clone, Copy)]
struct Held {
    started: Instant,
    caller: &'static Location<'static>,
}

#[derive(Default)]
struct Measurements {
    current: Option<Held>,
    longest: HashMap<(&'static str, u32), Duration>,
}

pub(super) struct SessionMutex {
    session: String,
    inner: Arc<tokio::sync::Mutex<()>>,
    measurements: Mutex<Measurements>,
}

impl SessionMutex {
    pub(super) fn new(session: &str) -> Self {
        Self {
            session: session.into(),
            inner: Arc::new(tokio::sync::Mutex::new(())),
            measurements: Mutex::new(Measurements::default()),
        }
    }

    pub(super) async fn lock(self: Arc<Self>, caller: &'static Location<'static>) -> SessionGuard {
        // One pinned wait across the warning intervals, so timing out to log never
        // restarts the acquisition or loses its place in the lock's queue.
        let wait = self.inner.clone().lock_owned();
        tokio::pin!(wait);
        let started = Instant::now();
        loop {
            match tokio::time::timeout(LONG_WAIT, &mut wait).await {
                Ok(guard) => return self.acquired(guard, caller),
                // A session's work holds its lock for milliseconds. A wait this long
                // means a holder is stuck, so name it while the wait goes on.
                Err(_) => {
                    let current = self
                        .measurements
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .current;
                    tracing::warn!(target:"thalamus-harness.session-lock", session=%self.session,
                        waiting_from=caller.file(), waiting_line=caller.line(),
                        waited_ms=started.elapsed().as_millis() as u64,
                        held_from=current.map(|held| held.caller.file()),
                        held_line=current.map(|held| held.caller.line()),
                        held_ms=current.map(|held| held.started.elapsed().as_millis() as u64),
                        "SESSION_LOCK_WAIT");
                }
            }
        }
    }

    /// For frequent probes that report their own contention, unlike the diagnostic
    /// test-only `try_lock`, which logs the current holder on every busy result.
    pub(super) fn try_lock_quiet(
        self: Arc<Self>,
        caller: &'static Location<'static>,
    ) -> Option<SessionGuard> {
        self.inner
            .clone()
            .try_lock_owned()
            .ok()
            .map(|guard| self.acquired(guard, caller))
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub(super) fn try_lock(
        self: Arc<Self>,
        caller: &'static Location<'static>,
    ) -> Option<SessionGuard> {
        match self.inner.clone().try_lock_owned() {
            Ok(guard) => Some(self.acquired(guard, caller)),
            Err(_) => {
                let current = self
                    .measurements
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .current;
                if let Some(held) = current {
                    tracing::info!(target:"thalamus-harness.session-lock", session=%self.session,
                        held_from=held.caller.file(), held_line=held.caller.line(),
                        elapsed_us=held.started.elapsed().as_micros() as u64, "SESSION_LOCK_BUSY");
                }
                None
            }
        }
    }

    fn acquired(
        self: Arc<Self>,
        guard: tokio::sync::OwnedMutexGuard<()>,
        caller: &'static Location<'static>,
    ) -> SessionGuard {
        let held = Held {
            started: Instant::now(),
            caller,
        };
        self.measurements
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .current = Some(held);
        SessionGuard {
            guard: Some(guard),
            mutex: self,
            held,
        }
    }
}

pub struct SessionGuard {
    guard: Option<tokio::sync::OwnedMutexGuard<()>>,
    mutex: Arc<SessionMutex>,
    held: Held,
}

#[cfg(any(test, feature = "test-seams"))]
impl SessionGuard {
    /// Where the hold this guard measures was taken.
    pub(super) fn held_at(&self) -> &'static Location<'static> {
        self.held.caller
    }
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        let elapsed = self.held.started.elapsed();
        let longest = {
            let mut measurements = self
                .mutex
                .measurements
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            measurements.current = None;
            let previous = measurements
                .longest
                .entry((self.held.caller.file(), self.held.caller.line()))
                .or_default();
            let longest = elapsed > *previous;
            *previous = (*previous).max(elapsed);
            longest
        };
        // Logging must not extend the measured critical section or retain its lock.
        drop(self.guard.take());
        if longest && elapsed >= LOGGED_HOLD {
            tracing::info!(target:"thalamus-harness.session-lock", session=%self.mutex.session,
                held_from=self.held.caller.file(), held_line=self.held.caller.line(),
                hold_us=elapsed.as_micros() as u64, "SESSION_LOCK_HOLD");
        }
    }
}
