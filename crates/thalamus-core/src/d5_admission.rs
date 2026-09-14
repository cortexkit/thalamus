//! Bounded process-local admission for D5 work. These gates do not establish remote
//! fence authority, infer incarnation, or retire durable custody.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Notify, Semaphore};

pub const SCOPE_WAIT: Duration = Duration::from_secs(120);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionError {
    Saturated,
    Expired,
}

/// One active request and at most one pending request for an exact scope.
///
/// The runtime must retain the same gate while any request holds or awaits it.
/// Releasing an active slot reserves it for the pending request before notification,
/// so an arriving request cannot steal a wakeup or barge ahead of it.
#[derive(Debug, Default)]
pub struct ScopeAdmissionGate {
    inner: Arc<ScopeState>,
}

const IDLE: u8 = 0;
const ACTIVE: u8 = 1;
const QUEUED: u8 = 2;
const HANDOFF: u8 = 3;

#[derive(Debug, Default)]
struct ScopeState {
    state: AtomicU8,
    ready: Notify,
}

#[derive(Debug)]
#[must_use]
pub struct ScopePermit {
    inner: Arc<ScopeState>,
}

impl Drop for ScopePermit {
    fn drop(&mut self) {
        loop {
            let state = self.inner.state.load(Ordering::Acquire);
            let next = if state == QUEUED { HANDOFF } else { IDLE };
            if self
                .inner
                .state
                .compare_exchange(state, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                if next == HANDOFF {
                    self.inner.ready.notify_one();
                }
                return;
            }
        }
    }
}

struct PendingPermit {
    inner: Arc<ScopeState>,
    armed: bool,
}

impl Drop for PendingPermit {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        loop {
            let state = self.inner.state.load(Ordering::Acquire);
            let next = if state == QUEUED { ACTIVE } else { IDLE };
            if self
                .inner
                .state
                .compare_exchange(state, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return;
            }
        }
    }
}

impl ScopeAdmissionGate {
    pub async fn acquire(&self) -> Result<ScopePermit, AdmissionError> {
        self.acquire_with_wait(SCOPE_WAIT).await
    }

    async fn acquire_with_wait(&self, wait: Duration) -> Result<ScopePermit, AdmissionError> {
        loop {
            match self.inner.state.compare_exchange(
                IDLE,
                ACTIVE,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Ok(ScopePermit {
                        inner: Arc::clone(&self.inner),
                    })
                }
                Err(ACTIVE) => {
                    if self
                        .inner
                        .state
                        .compare_exchange(ACTIVE, QUEUED, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        break;
                    }
                }
                Err(_) => return Err(AdmissionError::Saturated),
            }
        }
        // This guard exists before the first suspension, including when the active
        // request releases between queue registration and notification polling.
        let mut pending = PendingPermit {
            inner: Arc::clone(&self.inner),
            armed: true,
        };
        tokio::time::timeout(wait, async {
            loop {
                let notified = self.inner.ready.notified();
                if self
                    .inner
                    .state
                    .compare_exchange(HANDOFF, ACTIVE, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    pending.armed = false;
                    return ScopePermit {
                        inner: Arc::clone(&self.inner),
                    };
                }
                notified.await;
            }
        })
        .await
        .map_err(|_| AdmissionError::Expired)
    }
}

/// A separate token pool for queued plus running durable jobs. A connection
/// permit must never be used here: an occupied connection may submit several
/// successive jobs whose callers time out while SQLite work still runs.
#[derive(Debug, Clone)]
pub struct DurableJobGate {
    slots: Arc<Semaphore>,
}

impl DurableJobGate {
    pub fn new(resolved_connection_limit: NonZeroUsize) -> Self {
        Self {
            slots: Arc::new(Semaphore::new(resolved_connection_limit.get())),
        }
    }

    /// Nonblocking admission happens before spawn. The closure, not the awaiting
    /// caller, owns the token until the job returns or unwinds. Dropping a Tokio
    /// join handle detaches a running blocking job rather than releasing its slot.
    pub fn submit<T, F>(&self, job: F) -> Result<tokio::task::JoinHandle<T>, AdmissionError>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let token = Arc::clone(&self.slots)
            .try_acquire_owned()
            .map_err(|_| AdmissionError::Saturated)?;
        Ok(tokio::task::spawn_blocking(move || {
            let _token = token;
            job()
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::task::Poll;

    async fn assert_pending<F: Future>(future: std::pin::Pin<&mut F>) {
        let mut future = future;
        std::future::poll_fn(|context| {
            assert!(future.as_mut().poll(context).is_pending());
            Poll::Ready(())
        })
        .await;
    }

    #[tokio::test]
    async fn d5_scope_cancelled_waiter_does_not_strand_pending() {
        let gate = ScopeAdmissionGate::default();
        let active = gate.acquire().await.unwrap();
        let mut cancelled = Box::pin(gate.acquire());
        assert_pending(cancelled.as_mut()).await;
        assert_eq!(gate.acquire().await.unwrap_err(), AdmissionError::Saturated);
        drop(cancelled);
        let mut replacement = Box::pin(gate.acquire());
        assert_pending(replacement.as_mut()).await;
        drop(active);
        let replacement = replacement.await.unwrap();
        drop(replacement);
        assert!(gate.acquire().await.is_ok());
    }

    #[tokio::test]
    async fn d5_scope_pending_request_cannot_lose_notification_or_be_barged() {
        let gate = ScopeAdmissionGate::default();
        let active = gate.acquire().await.unwrap();
        let mut pending = Box::pin(gate.acquire());
        assert_pending(pending.as_mut()).await;
        drop(active);
        // The queued future has not been polled again yet. Its slot is already
        // reserved by the handoff state, rather than exposed to this new arrival.
        assert_eq!(gate.acquire().await.unwrap_err(), AdmissionError::Saturated);
        let pending = pending.await.unwrap();
        drop(pending);
        assert!(gate.acquire().await.is_ok());
    }

    #[tokio::test]
    async fn d5_scope_cancelled_handoff_cannot_wedge_next_request() {
        let gate = ScopeAdmissionGate::default();
        let active = gate.acquire().await.unwrap();
        let mut cancelled = Box::pin(gate.acquire());
        assert_pending(cancelled.as_mut()).await;
        drop(active);
        drop(cancelled);
        let active = gate.acquire().await.unwrap();
        let mut next = Box::pin(gate.acquire());
        // A notification left by the abandoned handoff grants no authority.
        assert_pending(next.as_mut()).await;
        drop(active);
        assert!(next.await.is_ok());
    }

    #[tokio::test]
    async fn d5_scope_expired_waiter_returns_pending_capacity() {
        assert_eq!(SCOPE_WAIT, Duration::from_secs(120));
        let gate = ScopeAdmissionGate::default();
        let active = gate.acquire().await.unwrap();
        assert_eq!(
            gate.acquire_with_wait(Duration::ZERO).await.unwrap_err(),
            AdmissionError::Expired
        );
        let mut next = Box::pin(gate.acquire());
        assert_pending(next.as_mut()).await;
        drop(active);
        assert!(next.await.is_ok());
    }

    #[tokio::test]
    async fn d5_durable_job_drop_keeps_token_until_job_finishes() {
        let gate = DurableJobGate::new(NonZeroUsize::new(1).unwrap());
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (finish_tx, finish_rx) = std::sync::mpsc::channel();
        let handle = gate
            .submit(move || {
                started_tx.send(()).unwrap();
                finish_rx.recv().unwrap();
                17
            })
            .unwrap();
        started_rx.await.unwrap();
        drop(handle);
        assert_eq!(gate.submit(|| 23).unwrap_err(), AdmissionError::Saturated);
        finish_tx.send(()).unwrap();
        // Waiting on the pool directly is confined to this test, so production
        // still has no staging queue or admission waiters for durable jobs.
        let available = Arc::clone(&gate.slots).acquire_owned().await.unwrap();
        drop(available);
        assert_eq!(gate.submit(|| 23).unwrap().await.unwrap(), 23);
    }

    #[tokio::test]
    async fn d5_durable_jobs_each_own_a_distinct_token_and_unwind_releases() {
        let gate = DurableJobGate::new(NonZeroUsize::new(2).unwrap());
        let (finish_tx, finish_rx) = std::sync::mpsc::channel();
        let first = gate.submit(move || finish_rx.recv().unwrap()).unwrap();
        let second = gate.submit(|| panic!("deliberate job unwind")).unwrap();
        assert!(second.await.unwrap_err().is_panic());
        assert_eq!(gate.slots.available_permits(), 1);
        let (last_tx, last_rx) = std::sync::mpsc::channel();
        let last = gate.submit(move || last_rx.recv().unwrap()).unwrap();
        assert_eq!(gate.submit(|| ()).unwrap_err(), AdmissionError::Saturated);
        finish_tx.send(()).unwrap();
        last_tx.send(()).unwrap();
        first.await.unwrap();
        last.await.unwrap();
        assert_eq!(gate.slots.available_permits(), 2);
    }
}
