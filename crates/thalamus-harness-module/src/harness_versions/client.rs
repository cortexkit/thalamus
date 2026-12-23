use std::{
    sync::{Arc, RwLock},
    time::Duration,
};

use cortexkit_trust::VerifiedKeyList;
use jiff::Timestamp;
use rand::Rng;
use tokio::{
    sync::{oneshot, watch},
    task, time,
};

use super::ListState;

mod http;
pub use http::ListEndpoint;
use http::{Reply, Transport};

// Measure from attempt start, including the time spent waiting for the response.
const MIN_INTERVAL_SECS: u64 = 54 * 60;
const MAX_INTERVAL_SECS: u64 = 66 * 60;

type Context = dyn Fn() -> (Option<Arc<VerifiedKeyList>>, Timestamp) + Send + Sync;

struct Shared {
    state: RwLock<ListState>,
    context: Box<Context>,
    accepted: watch::Sender<()>,
}

/// A local list reader with optional background refresh. Construction never starts a fetch.
/// Keep one client (and one `ListState`) per module data directory.
pub struct ListClient {
    shared: Arc<Shared>,
    worker: Option<Worker>,
}

struct Worker {
    stop: oneshot::Sender<()>,
    task: task::JoinHandle<()>,
}

impl ListClient {
    /// `context` supplies the latest authenticated trust snapshot and wall-clock time, both for
    /// local reads and after a fetch completes. It must not wait on the network.
    pub fn new(
        state: ListState,
        context: impl Fn() -> (Option<Arc<VerifiedKeyList>>, Timestamp) + Send + Sync + 'static,
    ) -> Self {
        Self {
            shared: Arc::new(Shared {
                state: RwLock::new(state),
                context: Box::new(context),
                accepted: watch::Sender::new(()),
            }),
            worker: None,
        }
    }

    /// Run a synchronous, local read. Copy out any needed values before returning.
    pub fn read<T>(
        &self,
        read: impl FnOnce(&ListState, Option<&VerifiedKeyList>, Timestamp) -> T,
    ) -> T {
        let state = self.shared.state.read().expect("list state lock poisoned");
        let (trust, now) = (self.shared.context)();
        read(&state, trust.as_deref(), now)
    }

    /// Wakes when a refresh stored a newer list, whose labels can differ.
    pub(crate) fn accepted(&self) -> watch::Receiver<()> {
        self.shared.accepted.subscribe()
    }

    /// Wake [`Self::accepted`]'s listeners as a refresh does.
    #[cfg(test)]
    pub(crate) fn announce(&self) {
        self.shared.accepted.send_replace(());
    }

    /// On a Tokio runtime with I/O and timers enabled, start an immediate refresh followed by
    /// periodic refreshes. Leave the client unstarted when there is no configured endpoint.
    pub fn start(&mut self, endpoint: ListEndpoint) -> Result<(), String> {
        if self.worker.is_some() {
            return Err("a harness version list refresh worker is already running".into());
        }
        let runtime = tokio::runtime::Handle::try_current()
            .map_err(|why| format!("list refresh requires a Tokio runtime: {why}"))?;
        let transport = Transport::new(endpoint)?;
        let (stop, stopped) = oneshot::channel();
        let task = runtime.spawn(refresh_loop(self.shared.clone(), transport, stopped));
        self.worker = Some(Worker { stop, task });
        Ok(())
    }

    /// Cancel any in-flight request or scheduled wait and join the worker. A local list update
    /// already dispatched is allowed to finish. Dropping the client signals stop without joining.
    pub async fn shutdown(mut self) -> Result<(), task::JoinError> {
        if let Some(worker) = self.worker.take() {
            let _ = worker.stop.send(());
            worker.task.await?;
        }
        Ok(())
    }
}

async fn refresh_loop(shared: Arc<Shared>, transport: Transport, mut stop: oneshot::Receiver<()>) {
    while let Some((started, result)) = refresh_once(&shared, &transport, &mut stop).await {
        if let Err(why) = result {
            tracing::warn!(reason = %why, "harness version list refresh failed");
        }
        tokio::select! {
            biased;
            _ = &mut stop => return,
            _ = time::sleep_until(next_deadline(started)) => (),
        }
    }
}

fn next_deadline(started: time::Instant) -> time::Instant {
    let delay = rand::thread_rng().gen_range(MIN_INTERVAL_SECS..=MAX_INTERVAL_SECS);
    started + Duration::from_secs(delay)
}

async fn refresh_once(
    shared: &Arc<Shared>,
    transport: &Transport,
    stop: &mut oneshot::Receiver<()>,
) -> Option<(time::Instant, Result<(), String>)> {
    let started = time::Instant::now();
    let held = shared.clone();
    let seq = task::spawn_blocking(move || {
        held.state
            .read()
            .expect("list state lock poisoned")
            .held_seq()
    })
    .await;
    let seq = match seq {
        Ok(seq) => seq,
        Err(why) => return Some((started, Err(format!("cannot check the held list: {why}")))),
    };

    // Neither the state lock nor a trust snapshot is held across the network wait.
    let reply = tokio::select! {
        biased;
        _ = stop => return None,
        reply = transport.fetch(seq) => reply,
    };
    let result = match reply {
        Ok(reply) => {
            let shared = shared.clone();
            task::spawn_blocking(move || shared.apply(reply, seq))
                .await
                .map_err(|why| format!("cannot apply list response: {why}"))
                .and_then(|result| result)
        }
        Err(why) => Err(why),
    };
    Some((started, result))
}

impl Shared {
    fn apply(&self, reply: Reply, seq: Option<u64>) -> Result<(), String> {
        match reply {
            Reply::Envelope(bytes) => {
                let mut state = self.state.write().expect("list state lock poisoned");
                let (trust, now) = (self.context)();
                state
                    .accept(&bytes, trust.as_deref(), now)
                    .map_err(|why| why.to_string())?;
                drop(state);
                self.accepted.send_replace(());
            }
            Reply::NotModified => {
                let state = self.state.read().expect("list state lock poisoned");
                let (trust, now) = (self.context)();
                let current = state
                    .revalidate(trust.as_deref(), now)
                    .map_err(|why| why.to_string())?;
                if current.is_none() || current != seq {
                    return Err("HTTP 304 does not match a held verified list".into());
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
