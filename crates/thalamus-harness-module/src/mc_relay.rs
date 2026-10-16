//! Opaque, scoped MC calls. Record hydration, host identities and transform policy
//! belong to the injected-transport adapter, not to this byte transport.
use crate::management::SessionScope;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, path::PathBuf, sync::Arc};
use tokio::sync::{watch, Mutex, Semaphore};
use tokio::time::Instant;

#[cfg(test)]
mod conformance;
mod subc;
#[cfg(test)]
mod tests;

pub const SESSION_LIMIT: usize = 4;
pub const GLOBAL_LIMIT: usize = 32;
// Reserve 32 bytes for the SubC framing header so the header and opaque body
// together remain under the daemon's 4 MiB frame cap.
pub const MAX_BYTES: usize = 4 * 1024 * 1024 - 32;

#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub enabled: bool,
    pub connection_file: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Code {
    RelayUnavailable,
    SessionScopeMissing,
    Deadline,
    Aborted,
}

/// MC Error frames retain their original bytes, including code and message.
/// The HTTP layer carries the error source separately, without rewriting MC JSON.
#[derive(Debug, PartialEq, Eq)]
pub enum Reply {
    Answer(Vec<u8>),
    Module(Vec<u8>),
}

#[async_trait]
pub trait Route: Send + Sync {
    async fn request(&self, bytes: Vec<u8>) -> Result<Reply, Code>;
    fn close(&self);
}

#[async_trait]
pub trait Provider: Send + Sync {
    async fn open(
        &self,
        scope: &SessionScope,
        root: &std::path::Path,
        harness: &str,
        session: &str,
    ) -> Result<Arc<dyn Route>, Code>;
}

pub struct Relay {
    provider: Option<Arc<dyn Provider>>,
    permits: Arc<Semaphore>,
}
impl Relay {
    pub fn configured(config: &Config) -> Result<Arc<Self>, crate::Error> {
        let provider: Option<Arc<dyn Provider>> = if config.enabled {
            let connection = config
                .connection_file
                .as_ref()
                .filter(|p| p.is_absolute())
                .ok_or("mc_relay.connection_file must be absolute when enabled")?;
            Some(Arc::new(subc::Provider {
                connection: connection.clone(),
            }))
        } else {
            None
        };
        Ok(Self::new(provider, GLOBAL_LIMIT))
    }
    fn new(provider: Option<Arc<dyn Provider>>, limit: usize) -> Arc<Self> {
        Arc::new(Self {
            provider,
            permits: Arc::new(Semaphore::new(limit)),
        })
    }
    pub fn session(
        self: &Arc<Self>,
        scope: Option<SessionScope>,
        root: PathBuf,
        harness: String,
    ) -> Arc<Session> {
        Arc::new(Session {
            relay: self.clone(),
            scope,
            root,
            harness,
            route: Mutex::new(None),
            permits: Semaphore::new(SESSION_LIMIT),
            calls: std::sync::Mutex::new(HashMap::new()),
            closed: watch::channel(false).0,
        })
    }
}

pub struct Session {
    relay: Arc<Relay>,
    scope: Option<SessionScope>,
    root: PathBuf,
    harness: String,
    route: Mutex<Option<Arc<dyn Route>>>,
    permits: Semaphore,
    calls: std::sync::Mutex<HashMap<String, watch::Sender<bool>>>,
    closed: watch::Sender<bool>,
}

struct Call<'a> {
    session: &'a Session,
    id: &'a str,
}
impl Drop for Call<'_> {
    fn drop(&mut self) {
        self.session
            .calls
            .lock()
            .expect("relay calls")
            .remove(self.id);
    }
}
impl Session {
    pub fn accepts_root(&self, root: &str) -> bool {
        self.root.as_os_str() == std::ffi::OsStr::new(root)
    }
    pub fn cancel(&self, id: &str) {
        if let Some(call) = self.calls.lock().expect("relay calls").get(id) {
            call.send_replace(true);
        }
    }
    pub fn close(&self) {
        self.closed.send_replace(true);
        if let Ok(route) = self.route.try_lock() {
            if let Some(route) = route.as_ref() {
                route.close();
            }
        }
    }
    pub async fn request(
        &self,
        session: &str,
        id: &str,
        bytes: Vec<u8>,
        deadline: Instant,
    ) -> Result<Reply, Code> {
        let provider = self.relay.provider.as_ref().ok_or(Code::RelayUnavailable)?;
        let scope = self.scope.as_ref().ok_or(Code::SessionScopeMissing)?;
        if bytes.len() > MAX_BYTES {
            return Err(Code::RelayUnavailable);
        }
        let _global = self
            .relay
            .permits
            .try_acquire()
            .map_err(|_| Code::RelayUnavailable)?;
        let _local = self
            .permits
            .try_acquire()
            .map_err(|_| Code::RelayUnavailable)?;
        let mut closed = self.closed.subscribe();
        if *closed.borrow() {
            return Err(Code::Aborted);
        }
        let (cancel, mut cancelled) = watch::channel(false);
        {
            let mut calls = self.calls.lock().expect("relay calls");
            if calls.contains_key(id) {
                return Err(Code::RelayUnavailable);
            }
            calls.insert(id.into(), cancel);
        }
        let _call = Call { session: self, id };
        let cancel_flag = cancelled.clone();
        let close_flag = closed.clone();
        let work = async {
            let route = {
                let mut route = self.route.lock().await;
                if route.is_none() {
                    *route = Some(
                        provider
                            .open(scope, &self.root, &self.harness, session)
                            .await?,
                    );
                }
                route.as_ref().expect("opened route").clone()
            };
            let result = route.request(bytes).await;
            if result == Err(Code::RelayUnavailable) {
                let mut cached = self.route.lock().await;
                if cached
                    .as_ref()
                    .is_some_and(|current| Arc::ptr_eq(current, &route))
                {
                    cached.take();
                }
            }
            let reply = result?;
            // Recheck the caller's deadline and cancellation flags after receiving
            // bytes; a simultaneously expired or cancelled call must not return them.
            if Instant::now() >= deadline {
                return Err(Code::Deadline);
            }
            if *cancel_flag.borrow() || *close_flag.borrow() {
                return Err(Code::Aborted);
            }
            Ok(reply)
        };
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(deadline) => Err(Code::Deadline),
            _ = cancelled.changed() => Err(Code::Aborted),
            _ = closed.changed() => Err(Code::Aborted),
            reply = work => reply,
        }
    }
}
impl Drop for Session {
    fn drop(&mut self) {
        if let Some(route) = self.route.get_mut().as_ref() {
            route.close();
        }
    }
}
