//! The last few model requests a gateway forwarded for each session, for the forks a session
//! can be asked for (`runner::fork`). It knows no provider's format: each gateway says what a
//! request of its own is ([`Keepable`]).
//!
//! A session keeps its last [`KEPT`] requests, and only its newest once it has sent
//! nothing for an hour. They live in memory alone: a prepared fork saves its own base.
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
};

/// How many requests a session keeps. A request is roughly 0.3 to 1 MB, so this bounds a
/// head's kept requests at about 8 MB.
pub(crate) const KEPT: usize = 8;

/// How long a session sends nothing before it keeps only its newest request.
const IDLE_KEEPS_ONE_MS: u64 = 60 * 60 * 1_000;

/// What the ring reads of a gateway's kept request.
pub(crate) trait Keepable {
    /// When the request was sent, on this machine's wall clock in Unix milliseconds.
    fn sent_at_ms(&self) -> u64;
    /// The model the request named.
    fn model(&self) -> &str;
}

/// Every hosted session's kept requests, oldest first.
pub(crate) struct Ring<R> {
    sessions: Mutex<HashMap<String, VecDeque<Arc<Sent<R>>>>>,
}

impl<R> Default for Ring<R> {
    fn default() -> Self {
        Self {
            sessions: Mutex::default(),
        }
    }
}

/// A request on its way or answered.
pub(crate) struct Sent<R> {
    at_ms: u64,
    headers: tokio::sync::watch::Sender<Headers<R>>,
}

enum Headers<R> {
    Pending,
    Kept(Arc<R>),
    Unavailable,
}

impl<R> Sent<R> {
    pub(crate) fn request(&self) -> Option<Arc<R>> {
        match &*self.headers.borrow() {
            Headers::Kept(request) => Some(request.clone()),
            _ => None,
        }
    }

    pub(crate) async fn wait(&self) -> Option<Arc<R>> {
        let mut headers = self.headers.subscribe();
        let ready = headers
            .wait_for(|state| !matches!(state, Headers::Pending))
            .await
            .ok()?;
        match &*ready {
            Headers::Kept(request) => Some(request.clone()),
            _ => None,
        }
    }
}

/// A registered send. Dropped before it is answered, it can never be a base.
pub(crate) struct Sending<R: Keepable>(Arc<Sent<R>>);

impl<R: Keepable> Sending<R> {
    pub(crate) fn keep(self, request: R) -> Arc<R> {
        debug_assert_eq!(self.0.at_ms, request.sent_at_ms());
        let request = Arc::new(request);
        self.0.headers.send_replace(Headers::Kept(request.clone()));
        request
    }
}

impl<R: Keepable> Drop for Sending<R> {
    fn drop(&mut self) {
        self.0.headers.send_if_modified(|state| {
            if matches!(state, Headers::Pending) {
                *state = Headers::Unavailable;
                true
            } else {
                false
            }
        });
    }
}

impl<R: Keepable> Ring<R> {
    /// Make the send visible before waiting for headers. A fork must wait for this send
    /// rather than use an older request, even if this send eventually fails.
    pub(crate) fn sending(
        &self,
        hosts: impl Fn(&str) -> bool,
        session_ref: &str,
        at_ms: u64,
    ) -> Sending<R> {
        let sent = Arc::new(Sent {
            at_ms,
            headers: tokio::sync::watch::Sender::new(Headers::Pending),
        });
        let mut kept = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
        kept.retain(|kept, _| kept == session_ref || hosts(kept));
        // A session that has sent nothing for an hour keeps only its newest request: a
        // fork prepared from now on is based on that one, and an older one's prompt cache
        // has expired anyway (an hour is the longest lifetime a provider offers here).
        for (other, ring) in kept.iter_mut() {
            let idle = ring
                .back()
                .is_some_and(|newest| at_ms.saturating_sub(newest.at_ms) > IDLE_KEEPS_ONE_MS);
            if other != session_ref && idle {
                ring.drain(..ring.len() - 1);
            }
        }
        let ring = kept.entry(session_ref.to_owned()).or_default();
        ring.push_back(sent.clone());
        while ring.len() > KEPT {
            ring.pop_front();
        }
        Sending(sent)
    }

    #[cfg(test)]
    pub(crate) fn keep(
        &self,
        hosts: impl Fn(&str) -> bool,
        session_ref: &str,
        request: R,
    ) -> Arc<R> {
        self.sending(hosts, session_ref, request.sent_at_ms())
            .keep(request)
    }

    /// The newest request session `session_ref` sent at or before `at_ms`, if it is still
    /// kept. A session that has sent more than [`KEPT`] requests since then keeps none of
    /// that moment, and never answers a newer one in its place.
    pub(crate) fn sent(&self, session_ref: &str, at_ms: u64) -> Option<Arc<Sent<R>>> {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)?
            .iter()
            .rev()
            .find(|request| request.at_ms <= at_ms)
            .cloned()
    }

    /// Whether the newest request session `session_ref` sent is still waiting for the
    /// provider's answer.
    pub(crate) fn in_flight(&self, session_ref: &str) -> bool {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .and_then(VecDeque::back)
            .is_some_and(|sent| matches!(&*sent.headers.borrow(), Headers::Pending))
    }

    #[cfg(test)]
    pub(crate) fn base(&self, session_ref: &str, at_ms: u64) -> Option<Arc<R>> {
        self.sent(session_ref, at_ms)?.request()
    }

    /// The model the newest kept request of session `session_ref` named.
    pub(crate) fn newest_model(&self, session_ref: &str) -> Option<String> {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)?
            .iter()
            .rev()
            .find_map(|sent| sent.request())
            .map(|request| request.model().to_owned())
    }

    /// Drop every request session `session_ref` sent.
    pub(crate) fn forget(&self, session_ref: &str) {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref);
    }

    /// The send times of session `session_ref`'s kept requests, oldest first, for a test.
    #[cfg(test)]
    pub(crate) fn sent_at(&self, session_ref: &str) -> Vec<u64> {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .map(|ring| {
                ring.iter()
                    .filter_map(|sent| sent.request().map(|request| request.sent_at_ms()))
                    .collect()
            })
            .unwrap_or_default()
    }
}
