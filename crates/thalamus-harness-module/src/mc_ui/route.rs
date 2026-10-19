//! Scoped transport retained for the optional UI screens.
use crate::management::SessionScope;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, sync::Arc};
use tokio::sync::Mutex;

mod diagnostics;
pub(crate) use diagnostics::{Diagnostics, Failure};
mod subc;
#[cfg(test)]
mod tests;

pub(crate) const SESSION_LIMIT: usize = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Code {
    RelayUnavailable,
    SessionScopeMissing,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Reply {
    Answer(Vec<u8>),
    Module(Vec<u8>),
}

#[async_trait]
pub(crate) trait Route: Send + Sync {
    async fn request(&self, bytes: Vec<u8>) -> Result<Reply, Failure>;
    fn close(&self);
}

#[async_trait]
pub(crate) trait Provider: Send + Sync {
    async fn open(
        &self,
        scope: &SessionScope,
        root: &std::path::Path,
        harness: &str,
        session: &str,
    ) -> Result<Arc<dyn Route>, Failure>;
}

#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Config {
    pub connection_file: Option<PathBuf>,
}

pub(crate) struct Routes {
    provider: Option<Arc<dyn Provider>>,
}
impl Routes {
    pub(crate) fn configured(config: &Config, enabled: bool) -> Result<Arc<Self>, crate::Error> {
        let provider: Option<Arc<dyn Provider>> = if enabled {
            let connection = config
                .connection_file
                .as_ref()
                .filter(|path| path.is_absolute())
                .ok_or("mc_ui.connection_file must be absolute when enabled")?;
            Some(Arc::new(subc::Provider {
                connection: connection.clone(),
            }))
        } else {
            None
        };
        Ok(Arc::new(Self { provider }))
    }

    #[cfg(test)]
    pub(crate) fn with_provider(provider: Arc<dyn Provider>) -> Arc<Self> {
        Arc::new(Self {
            provider: Some(provider),
        })
    }

    pub(crate) fn session(
        self: &Arc<Self>,
        scope: Option<SessionScope>,
        root: PathBuf,
        harness: String,
    ) -> Arc<Session> {
        Arc::new(Session {
            routes: self.clone(),
            scope,
            root,
            harness,
            route: Mutex::new(None),
            diagnostics: Arc::new(Diagnostics::default()),
        })
    }
}

pub(crate) struct Session {
    routes: Arc<Routes>,
    scope: Option<SessionScope>,
    root: PathBuf,
    harness: String,
    route: Mutex<Option<Arc<dyn Route>>>,
    diagnostics: Arc<Diagnostics>,
}
impl Session {
    pub(crate) fn diagnostics(&self) -> Arc<Diagnostics> {
        self.diagnostics.clone()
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

    pub(crate) async fn route(&self, session: &str) -> Result<Arc<dyn Route>, Failure> {
        let provider = self
            .routes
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

    pub(crate) fn record(&self, failure: Failure) -> Code {
        self.diagnostics.record(failure)
    }

    pub(crate) fn close(&self) {
        if let Ok(route) = self.route.try_lock() {
            if let Some(route) = route.as_ref() {
                route.close();
            }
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
