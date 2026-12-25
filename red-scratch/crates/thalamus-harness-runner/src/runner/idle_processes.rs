//! How long a session's own process may stand idle before the runner stops it. A chat goes on
//! where it was: its next message starts the process again.
//!
//! A worker's process waits a minute, an agent's chat (a head) as long as its host says
//! ([`host::Host::stops_idle_heads_after`]). When more processes stand idle than the computer
//! has memory for ([`fit`]), the ones idle the longest go sooner, down to a minute.
use super::*;
use std::collections::BTreeSet;

/// The installed memory that lets one more process stand idle. A Claude Code or Antigravity
/// process takes up to about half a gibibyte, so idle ones take at most about a quarter of
/// the memory.
const MEMORY_PER_IDLE_PROCESS: u64 = 2 << 30;
/// The number that fit when the system doesn't say how much memory it has.
const FIT_UNKNOWN: usize = 4;
/// How often the running processes are counted.
const COUNT_EVERY: std::time::Duration = std::time::Duration::from_secs(10);

/// How long a session waits idle before its process is stopped, in milliseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct IdleStop(pub u64);

/// The idle processes that are over the number that fits.
#[derive(Default)]
pub(super) struct IdleProcesses {
    counted: Option<tokio::time::Instant>,
    over: BTreeSet<String>,
    /// Stands in for the number that fits, for tests.
    #[cfg(any(test, feature = "test-seams"))]
    pub fit: Option<usize>,
    /// Stands in for every session's wait, in milliseconds, for tests.
    #[cfg(any(test, feature = "test-seams"))]
    wait_ms: Option<u64>,
}

/// How many processes may stand idle on a computer with `installed` bytes of memory.
fn fit(installed: Option<u64>) -> usize {
    installed.map_or(FIT_UNKNOWN, |bytes| {
        usize::try_from(bytes / MEMORY_PER_IDLE_PROCESS)
            .unwrap_or(usize::MAX)
            .max(1)
    })
}

impl Runner {
    pub(super) fn idle_processes(&self) -> std::sync::MutexGuard<'_, IdleProcesses> {
        self.idle_processes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
    }

    /// When the session's process is stopped for standing idle; `None` for one that the
    /// runner never stops.
    pub(super) fn idle_stop(&self, reference: &str, harness: &str, head: bool) -> Option<IdleStop> {
        let host = self.hosts.get(harness)?;
        if host.supervises_idle_parking() {
            return None;
        }
        #[cfg(any(test, feature = "test-seams"))]
        if let Some(wait) = self.idle_processes().wait_ms {
            return Some(IdleStop(wait));
        }
        let shortest = self.shortest_idle_ms();
        if !head {
            return Some(IdleStop(shortest));
        }
        let wait = host.stops_idle_heads_after()?;
        let wait = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX);
        let over = self.idle_processes().over.contains(reference);
        Some(IdleStop(if over { shortest } else { wait.max(shortest) }))
    }

    /// Have the watcher stop `reference`'s process as it does after a long idle time, and
    /// wait until it did. The usual waits hold again afterwards.
    #[cfg(any(test, feature = "test-seams"))]
    pub async fn idle_for_long(&self, reference: &str) {
        self.idle_processes().wait_ms = Some(0);
        let mut left = 60_000 / 20;
        while !self.session(reference).unwrap().unwrap().parked {
            left -= 1;
            assert!(left > 0, "the idle process wasn't stopped in a minute");
            self.sweep_sets
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .active
                .insert(reference.to_owned());
            self.wake.notify_one();
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        self.idle_processes().wait_ms = None;
    }

    pub(super) fn host_resumes_with_a_process(&self, harness: &str) -> bool {
        let host = self.hosts.get(harness);
        host.is_some_and(|host| host.resumes_with_a_process())
    }

    /// Count the processes that stand idle, every [`COUNT_EVERY`], and answer the sessions
    /// whose processes are over the number that fits: the ones idle the longest. Their next
    /// visit stops them once they are idle for a minute. A working session is never one.
    pub(super) fn idle_processes_over(&self) -> BTreeSet<String> {
        let fit = {
            let mut idle = self.idle_processes();
            if idle.counted.is_some_and(|at| at.elapsed() < COUNT_EVERY) {
                return BTreeSet::new();
            }
            idle.counted = Some(tokio::time::Instant::now());
            let installed = fit(thalamus_harness::memory::installed());
            #[cfg(any(test, feature = "test-seams"))]
            let installed = idle.fit.unwrap_or(installed);
            installed
        };
        let running: Vec<String> = self
            .hosts
            .values()
            .flat_map(|host| host.running_processes())
            .collect();
        let mut over = BTreeSet::new();
        if running.len() > fit {
            let mut idle: Vec<(u64, String)> = running
                .into_iter()
                .filter_map(|reference| {
                    let session = self.sweep_session(&reference).ok()??;
                    self.quiescent(&reference).then(|| {
                        (
                            self.quiet_since(&reference, session.last_activity),
                            reference,
                        )
                    })
                })
                .collect();
            idle.sort();
            let surplus = idle.len().saturating_sub(fit);
            over.extend(
                idle.into_iter()
                    .take(surplus)
                    .map(|(_, reference)| reference),
            );
        }
        self.idle_processes().over.clone_from(&over);
        over
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_number_of_idle_processes_follows_the_installed_memory() {
        const GIB: u64 = 1 << 30;
        let numbers = [2, 4, 8, 16, 64].map(|size| fit(Some(size * GIB)));
        assert_eq!(numbers, [1, 2, 4, 8, 32]);
        assert_eq!(fit(Some(GIB)), 1);
        assert_eq!(fit(None), FIT_UNKNOWN);
    }
}
