//! One watch per service, handed to every plugin that watches. Claustrum's
//! `auth.watch_scoped` and insula's `usage.watch` are both held once, however many
//! plugins watch (insula admits only 64 watches in all): the first plugin to watch opens
//! it, every notice goes to every plugin watching, and the last one to stop closes it.
//! A plugin stopping its own watch never ends anyone else's.
//!
//! A plugin that starts watching while the watch is open gets the newest notice at once,
//! as the service sent it, so it reads the state it can't have seen. When the watch ends,
//! every plugin watching hears how ([`Ending`]); a watch lost after it was accepted is
//! `transport_lost` to all of them, and each opens its own again, which opens a new one.

use super::vault::{End, Failure, Service, Vault};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::mpsc;

/// How many events a watching plugin may have waiting before it is dropped.
const SUBSCRIBER_BUFFER: usize = 64;

/// How a shared watch ended, as every plugin watching it hears.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Ending {
    /// The watch was lost (its route or connection, or after notices its stream), or it
    /// couldn't be opened: plugins open their watch again.
    TransportLost,
    /// The service ended it cleanly (insula's end of stream).
    Ended,
    /// Claustrum refused it with this reply body, unchanged.
    RefusedReply(Vec<u8>),
    /// Refused on the error lane with this code (`unknown_method` from a service that
    /// predates the watch, insula's `usage_watch_limit`).
    Refused(String),
    /// Claustrum closed it before any notice, and a listing then succeeded.
    NotAccepting,
}

/// What a watching plugin receives.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// A notice body, as the service sent it.
    Notice(Arc<[u8]>),
    /// The shared watch ended; nothing follows.
    End(Ending),
}

struct Subscriber {
    events: mpsc::Sender<Event>,
}

#[derive(Default)]
struct State {
    next_id: u64,
    subscribers: HashMap<u64, Subscriber>,
    /// The open watch's number and task, if one is open.
    watch: Option<(u64, tokio::task::AbortHandle)>,
    next_watch: u64,
    /// The newest notice of the open watch.
    newest: Option<Arc<[u8]>>,
}

/// Called with each notice before fanout, or with `None` when its watch closes.
type OnWatch = Box<dyn Fn(Option<&[u8]>) + Send + Sync>;

/// One service's shared watch.
pub struct Fanout {
    service: Service,
    vault: Arc<dyn Vault>,
    on_watch: OnWatch,
    state: Mutex<State>,
}

/// One plugin's watch. Dropping it stops that plugin's watch only.
pub struct Subscription {
    id: u64,
    pub events: mpsc::Receiver<Event>,
    fanout: Weak<Fanout>,
}

impl Drop for Subscription {
    fn drop(&mut self) {
        if let Some(fanout) = self.fanout.upgrade() {
            fanout.unsubscribe(self.id);
        }
    }
}

/// The request that opens `service`'s watch: Claustrum's `auth.watch_scoped` with empty
/// parameters (the module asks as itself, with no enrollment token), and insula's
/// `usage.watch` as common-auth sends it, with no parameters.
pub fn watch_request(service: Service) -> &'static [u8] {
    match service {
        Service::Claustrum => br#"{"method":"auth.watch_scoped","params":{}}"#,
        Service::Insula => br#"{"method":"usage.watch"}"#,
    }
}

impl Fanout {
    pub fn new(service: Service, vault: Arc<dyn Vault>, on_watch: OnWatch) -> Arc<Self> {
        Arc::new(Self {
            service,
            vault,
            on_watch,
            state: Mutex::new(State::default()),
        })
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Start one plugin's watch, opening the shared one if none is open.
    pub fn subscribe(self: &Arc<Self>) -> Subscription {
        let (events, received) = mpsc::channel(SUBSCRIBER_BUFFER);
        let mut state = self.state();
        let id = state.next_id;
        state.next_id += 1;
        if let Some(newest) = &state.newest {
            let _ = events.try_send(Event::Notice(newest.clone()));
        }
        state.subscribers.insert(id, Subscriber { events });
        if state.watch.is_none() {
            let number = state.next_watch;
            state.next_watch += 1;
            let task = tokio::spawn(self.clone().run(number));
            state.watch = Some((number, task.abort_handle()));
        }
        Subscription {
            id,
            events: received,
            fanout: Arc::downgrade(self),
        }
    }

    /// How many plugins watch now, for tests.
    #[cfg(test)]
    pub fn watching(&self) -> usize {
        self.state().subscribers.len()
    }

    fn unsubscribe(&self, id: u64) {
        let mut state = self.state();
        state.subscribers.remove(&id);
        if state.subscribers.is_empty() {
            if let Some(task) = self.clear_watch(&mut state) {
                task.abort();
            }
        }
    }

    /// Close the shared watch and drop every plugin's, as a stopping relay does.
    pub fn close(&self) {
        let mut state = self.state();
        if let Some(task) = self.clear_watch(&mut state) {
            task.abort();
        }
        state.subscribers.clear();
    }

    fn clear_watch(&self, state: &mut State) -> Option<tokio::task::AbortHandle> {
        let (_, task) = state.watch.take()?;
        state.newest = None;
        (self.on_watch)(None);
        Some(task)
    }

    async fn run(self: Arc<Self>, number: u64) {
        let opened = self
            .vault
            .subscribe(self.service, watch_request(self.service).to_vec())
            .await;
        let ending = match opened {
            Err(failure) => self.opening_failed(failure),
            Ok(mut stream) => {
                let mut notices = 0u64;
                while let Some(body) = stream.next().await {
                    notices += 1;
                    if !self.deliver(number, body) {
                        return;
                    }
                }
                let end = stream.end().await;
                self.ending(end, notices).await
            }
        };
        self.finish(number, ending);
    }

    /// Hand `body` to every plugin watching; `false` when this watch is no longer the
    /// open one.
    fn deliver(&self, number: u64, body: Vec<u8>) -> bool {
        let mut state = self.state();
        if state.watch.as_ref().map(|(open, _)| *open) != Some(number) {
            return false;
        }
        (self.on_watch)(Some(&body));
        let notice: Arc<[u8]> = body.into();
        state.newest = Some(notice.clone());
        // A plugin that let its events pile up is dropped; it sees its watch lost.
        state.subscribers.retain(|_, subscriber| {
            subscriber
                .events
                .try_send(Event::Notice(notice.clone()))
                .is_ok()
        });
        if state.subscribers.is_empty() {
            let _ = self.clear_watch(&mut state);
            return false;
        }
        true
    }

    fn finish(&self, number: u64, ending: Ending) {
        let mut state = self.state();
        if state.watch.as_ref().map(|(open, _)| *open) != Some(number) {
            return;
        }
        let _ = self.clear_watch(&mut state);
        for (_, subscriber) in state.subscribers.drain() {
            let _ = subscriber.events.try_send(Event::End(ending.clone()));
        }
    }

    fn opening_failed(&self, failure: Failure) -> Ending {
        match (self.service, failure) {
            // Claustrum's client reads only `unknown_method` at open as an answer (the
            // vault predates the watch); anything else is a lost transport.
            (Service::Claustrum, Failure::Refused(code)) if code == "unknown_method" => {
                Ending::Refused(code)
            }
            (Service::Insula, Failure::Refused(code)) => Ending::Refused(code),
            _ => Ending::TransportLost,
        }
    }

    async fn ending(&self, end: End, notices: u64) -> Ending {
        match self.service {
            Service::Insula => match end {
                End::Reply(_) | End::Ended => Ending::Ended,
                End::Refused(code) => Ending::Refused(code),
                End::Lost => Ending::TransportLost,
            },
            Service::Claustrum => match end {
                End::Reply(body) if refusal(&body) => Ending::RefusedReply(body),
                End::Refused(code) if code == "unknown_method" => Ending::Refused(code),
                // A stream the vault ended before any notice never was accepted: one
                // listing tells a refusal from a vault that isn't taking watches, as
                // claustrum's client tells them apart.
                End::Ended if notices == 0 => {
                    match self
                        .vault
                        .call(Service::Claustrum, super::server::LIST_REQUEST.to_vec())
                        .await
                    {
                        Ok(body) if refusal(&body) => Ending::RefusedReply(body),
                        Ok(_) => Ending::NotAccepting,
                        Err(_) => Ending::TransportLost,
                    }
                }
                _ => Ending::TransportLost,
            },
        }
    }
}

/// Whether a Claustrum reply body is a refusal: `{"result":{"error":{...}}}`.
pub fn refusal(body: &[u8]) -> bool {
    serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .is_some_and(|value| value["result"]["error"].is_object())
}
