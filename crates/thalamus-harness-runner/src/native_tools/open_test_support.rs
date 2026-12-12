use super::*;
use crate::runner::test_fakes::ProviderHandle;
use std::collections::VecDeque;
use std::sync::Mutex as StdMutex;

#[derive(Default)]
pub(crate) struct Opens {
    pub catalog: StdMutex<Option<(String, RouteRefusal)>>,
    pub dispatch: StdMutex<VecDeque<RouteRefusal>>,
    pub always: StdMutex<Option<RouteRefusal>>,
    pub attempts: StdMutex<Vec<tokio::time::Instant>>,
    pub attempted: tokio::sync::Notify,
    pub catalog_error: StdMutex<Option<Outcome>>,
}

pub(crate) fn refusal(code: &str, detail: Value) -> RouteRefusal {
    RouteRefusal {
        code: Some(code.into()),
        detail,
    }
}

pub(crate) struct Opening(pub ProviderHandle, pub Arc<Opens>);

struct RefusedCatalog(Arc<dyn Route>, Outcome);
#[async_trait]
impl Route for RefusedCatalog {
    async fn request(&self, body: Value, timeout: Duration) -> Result<Value, Outcome> {
        if body["name"] == "tool.catalog" {
            Err(self.1.clone())
        } else {
            self.0.request(body, timeout).await
        }
    }
    async fn close(&self) {
        self.0.close().await;
    }
}

#[async_trait]
impl Provider for Opening {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        self.0.modules().await
    }
    async fn execution_modes(
        &self,
    ) -> Result<Vec<(String, String, subc_protocol::manifest::ExecutionMode)>, Outcome> {
        self.0.execution_modes().await
    }
    async fn open(
        &self,
        module: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        self.open_detailed(module, bind, scope)
            .await
            .map_err(|error| error.outcome)
    }
    async fn open_detailed(
        &self,
        module: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, RouteOpenError> {
        let refusal = if module == "aft" {
            self.1
                .attempts
                .lock()
                .unwrap()
                .push(tokio::time::Instant::now());
            self.1.attempted.notify_one();
            self.1
                .dispatch
                .lock()
                .unwrap()
                .pop_front()
                .or_else(|| self.1.always.lock().unwrap().clone())
        } else {
            None
        };
        if let Some(refusal) = refusal {
            return Err(RouteOpenError {
                outcome: Outcome::unavailable_for(module),
                refusal: Some(Box::new(refusal)),
            });
        }
        self.0.open_detailed(module, bind, scope).await
    }

    async fn open_catalog(
        &self,
        module: &str,
        bind: &subc_protocol::BindIdentity,
        scope: &crate::management::SessionScope,
    ) -> Result<OpenedRoute, RouteOpenError> {
        let refusal = self
            .1
            .catalog
            .lock()
            .unwrap()
            .as_ref()
            .filter(|(target, _)| target == module)
            .map(|(_, refusal)| refusal.clone());
        if let Some(refusal) = refusal {
            return Err(RouteOpenError {
                outcome: Outcome::unavailable_for(module),
                refusal: Some(Box::new(refusal)),
            });
        }
        let mut opened = self.0.open_catalog(module, bind, scope).await?;
        if let Some(error) = self.1.catalog_error.lock().unwrap().clone() {
            opened.route = Arc::new(RefusedCatalog(opened.route, error));
        }
        Ok(opened)
    }
}
