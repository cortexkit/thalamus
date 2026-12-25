//! How often a running turn reads the agent's stored steps. The agent doesn't say when it
//! stores one, so the turn looks 20 times a second. While one of the plan's tools runs, which
//! can take hours, there is nothing new to find, and it looks once a second.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::Instant;

pub(in crate::antigravity) const QUICK: Duration = Duration::from_millis(50);
const SLOW: Duration = Duration::from_secs(1);
/// How long after a sign of the agent, or after a call's answer, the turn keeps looking
/// quickly: the agent stores what belongs to it a moment later. It is longer than a stored
/// reply waits for its last words.
const SETTLES: Duration = Duration::from_secs(2);

pub(in crate::antigravity) struct Pace {
    /// The calls the module's tool server is running for the agent.
    open: AtomicUsize,
    heard: Mutex<Instant>,
    pub woken: Notify,
    /// How often the turns read the steps because it was time to.
    #[cfg(test)]
    pub reads: AtomicUsize,
}

impl Default for Pace {
    fn default() -> Self {
        Self {
            open: AtomicUsize::new(0),
            heard: Mutex::new(Instant::now()),
            woken: Notify::new(),
            #[cfg(test)]
            reads: AtomicUsize::new(0),
        }
    }
}

impl Pace {
    /// The agent sent something, or one of its calls was answered.
    pub fn heard(&self) {
        *self.heard.lock().unwrap() = Instant::now();
        self.woken.notify_one();
    }

    pub fn call_opened(&self) {
        self.open.fetch_add(1, Ordering::AcqRel);
        self.heard();
    }

    pub fn call_answered(&self) {
        self.open.fetch_sub(1, Ordering::AcqRel);
        self.heard();
    }

    /// How long after one read the next is due.
    pub fn wait(&self) -> Duration {
        let quiet = self.heard.lock().unwrap().elapsed() >= SETTLES;
        if quiet && self.open.load(Ordering::Acquire) > 0 {
            SLOW
        } else {
            QUICK
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn steps_are_read_slowly_only_while_a_call_runs_and_nothing_comes() {
        let pace = Pace::default();
        tokio::time::advance(SETTLES).await;
        assert_eq!(pace.wait(), QUICK, "a turn without an open call");
        pace.call_opened();
        pace.call_opened();
        assert_eq!(pace.wait(), QUICK, "a call that just came");
        tokio::time::advance(SETTLES).await;
        assert_eq!(pace.wait(), SLOW);
        pace.heard();
        assert_eq!(pace.wait(), QUICK, "the agent sent something");
        tokio::time::advance(SETTLES).await;
        pace.call_answered();
        assert_eq!(pace.wait(), QUICK, "one of two calls was answered");
        tokio::time::advance(SETTLES).await;
        assert_eq!(pace.wait(), SLOW, "the other call still runs");
        pace.call_answered();
        tokio::time::advance(SETTLES).await;
        assert_eq!(pace.wait(), QUICK);
    }
}
