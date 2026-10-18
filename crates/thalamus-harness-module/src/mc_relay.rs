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
mod diagnostics;
pub use diagnostics::{Diagnostics, Failure};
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
    async fn request(&self, bytes: Vec<u8>) -> Result<Reply, Failure>;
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
    ) -> Result<Arc<dyn Route>, Failure>;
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
    pub(crate) fn new(provider: Option<Arc<dyn Provider>>, limit: usize) -> Arc<Self> {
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
            diagnostics: Arc::new(Diagnostics::default()),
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
    diagnostics: Arc<Diagnostics>,
}

struct Call<'a> {
    session: &'a Session,
    id: &'a str,
}
struct RequestDiagnostic<'a> {
    diagnostics: &'a Diagnostics,
    completed: bool,
}
impl Drop for RequestDiagnostic<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.diagnostics
                .record(Failure::local("request_dropped", Code::Aborted));
        }
    }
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
    /// The adapter's stable permanent-deletion operation uses the same scoped provider route
    /// as a model step. It removes provider state, not memories or host history.
    pub(crate) async fn delete_state(&self, native: &str) -> Result<(), &'static str> {
        let bytes = delete_bytes(native, &self.harness);
        match self
            .request(
                native,
                &uuid::Uuid::new_v4().to_string(),
                bytes,
                Instant::now() + std::time::Duration::from_secs(10),
            )
            .await
        {
            Ok(Reply::Answer(bytes)) if bytes == br#"{"answer":"deleted"}"# => Ok(()),
            _ => Err("mc_delete_failed"),
        }
    }
    pub fn diagnostics(&self) -> Arc<Diagnostics> {
        self.diagnostics.clone()
    }
    pub(super) fn failure(&self, reason: &'static str) -> Code {
        self.diagnostics.record(Failure::new(reason))
    }
    pub(super) fn local_failure(&self, reason: &'static str, code: Code) -> Code {
        self.diagnostics.record(Failure::local(reason, code))
    }
    pub fn accepts_root(&self, root: &str) -> bool {
        let root = std::path::Path::new(root);
        root.is_absolute()
            && (self.root == root
                || self
                    .root
                    .canonicalize()
                    .ok()
                    .zip(root.canonicalize().ok())
                    .is_some_and(|(admitted, requested)| admitted == requested))
    }
    pub(crate) async fn invalidate(&self, route: &Arc<dyn Route>) {
        let mut cached = self.route.lock().await;
        if cached
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, route))
        {
            cached.take();
        }
    }
    /// Returns the session's cached scoped route, opening it if needed. It takes no
    /// step permits, so UI calls can share the route without sharing step capacity.
    pub(crate) async fn route(&self, session: &str) -> Result<Arc<dyn Route>, Failure> {
        let provider = self
            .relay
            .provider
            .as_ref()
            .ok_or_else(|| Failure::new("relay_disabled"))?;
        let scope = self.scope.as_ref().ok_or(Code::SessionScopeMissing)?;
        let mut route = self.route.lock().await;
        if route.is_none() {
            *route = Some(
                provider
                    .open(scope, &self.root, &self.harness, session)
                    .await?,
            );
        }
        Ok(route.as_ref().expect("opened route").clone())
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
        let mut diagnostic = RequestDiagnostic {
            diagnostics: &self.diagnostics,
            completed: false,
        };
        let result = self.request_inner(session, id, bytes, deadline).await;
        diagnostic.completed = true;
        match result {
            Ok(Reply::Module(bytes)) => {
                self.diagnostics
                    .record(Failure::upstream("module_error", &bytes));
                Ok(Reply::Module(bytes))
            }
            Ok(reply) => Ok(reply),
            Err(failure) => Err(self.diagnostics.record(failure)),
        }
    }
    async fn request_inner(
        &self,
        session: &str,
        id: &str,
        bytes: Vec<u8>,
        deadline: Instant,
    ) -> Result<Reply, Failure> {
        if bytes.len() > MAX_BYTES {
            return Err(Failure::new("request_too_large"));
        }
        let _global = self
            .relay
            .permits
            .try_acquire()
            .map_err(|_| Failure::new("global_capacity"))?;
        let _local = self
            .permits
            .try_acquire()
            .map_err(|_| Failure::new("session_capacity"))?;
        let mut closed = self.closed.subscribe();
        if *closed.borrow() {
            return Err(Failure::local("session_closed", Code::Aborted));
        }
        let (cancel, mut cancelled) = watch::channel(false);
        {
            let mut calls = self.calls.lock().expect("relay calls");
            if calls.contains_key(id) {
                return Err(Failure::new("duplicate_request"));
            }
            calls.insert(id.into(), cancel);
        }
        let _call = Call { session: self, id };
        let cancel_flag = cancelled.clone();
        let close_flag = closed.clone();
        let work = async {
            let route = self.route(session).await?;
            let result = route.request(bytes).await;
            if result
                .as_ref()
                .err()
                .is_some_and(|failure| failure.wire == Code::RelayUnavailable)
            {
                self.invalidate(&route).await;
            }
            let reply = result?;
            // Recheck the caller's deadline and cancellation flags after receiving
            // bytes; a simultaneously expired or cancelled call must not return them.
            if Instant::now() >= deadline {
                return Err(Failure::local("request_deadline", Code::Deadline));
            }
            if *cancel_flag.borrow() || *close_flag.borrow() {
                return Err(Failure::local("request_aborted", Code::Aborted));
            }
            Ok(reply)
        };
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(deadline) => Err(Failure::local("request_deadline", Code::Deadline)),
            _ = cancelled.changed() => Err(Failure::local("request_aborted", Code::Aborted)),
            _ = closed.changed() => Err(Failure::local("session_closed", Code::Aborted)),
            reply = work => reply,
        }
    }
}

fn delete_bytes(native: &str, harness: &str) -> Vec<u8> {
    #[derive(Serialize)]
    struct Params<'a> {
        session: &'a str,
        harness: &'a str,
    }
    #[derive(Serialize)]
    struct Delete<'a> {
        method: &'static str,
        params: Params<'a>,
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        accept_reply_pages: bool,
    }
    serde_json::to_vec(&Delete {
        method: "compaction.delete",
        params: Params {
            session: native,
            harness,
        },
        accept_reply_pages: harness == "pi",
    })
    .expect("delete request serializes")
}
impl Drop for Session {
    fn drop(&mut self) {
        if let Some(route) = self.route.get_mut().as_ref() {
            route.close();
        }
    }
}
