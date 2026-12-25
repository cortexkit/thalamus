use super::super::tests::fakes::ProviderHandle;
use serde_json::Value;
use std::sync::Arc;
use subc_protocol::BindIdentity;

/// Keep the route's push channel alive until the tool route closes.
struct ToolRoute {
    inner: Arc<dyn crate::native_tools::Route>,
    _pushes: tokio::sync::mpsc::Sender<Value>,
}

#[async_trait::async_trait]
impl crate::native_tools::Route for ToolRoute {
    async fn request(
        &self,
        body: Value,
        timeout: std::time::Duration,
    ) -> Result<Value, crate::native_tools::Outcome> {
        self.inner.request(body, timeout).await
    }
    async fn request_model_tool(
        &self,
        body: Value,
        timeout: std::time::Duration,
    ) -> Result<crate::native_tools::ProviderReply, crate::native_tools::ToolFailure> {
        self.inner.request_model_tool(body, timeout).await
    }
    fn declares_tool_result_v1(&self) -> bool {
        self.inner.declares_tool_result_v1()
    }
    async fn close(&self) {
        self.inner.close().await;
    }
    fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }
}

/// The stand-in tool provider, with channels that live as long as their tool routes.
pub(super) struct Pushing {
    pub(super) inner: ProviderHandle,
}

#[async_trait::async_trait]
impl crate::native_tools::Provider for Pushing {
    async fn modules(&self) -> Result<Vec<String>, crate::native_tools::Outcome> {
        self.inner.modules().await
    }
    async fn system_text_default_modules(
        &self,
    ) -> Result<Vec<String>, crate::native_tools::Outcome> {
        self.inner.system_text_default_modules().await
    }
    async fn modules_providing(
        &self,
        capability: &str,
    ) -> Result<Vec<String>, crate::native_tools::Outcome> {
        self.inner.modules_providing(capability).await
    }
    async fn execution_modes(
        &self,
    ) -> Result<
        Vec<(String, String, subc_protocol::manifest::ExecutionMode)>,
        crate::native_tools::Outcome,
    > {
        self.inner.execution_modes().await
    }
    async fn open(
        &self,
        module_id: &str,
        bind: Option<&BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<crate::native_tools::OpenedRoute, crate::native_tools::Outcome> {
        let mut opened = self.inner.open(module_id, bind, scope).await?;
        if bind.is_some() {
            let (pushes, received) = tokio::sync::mpsc::channel(64);
            opened.route = Arc::new(ToolRoute {
                inner: opened.route,
                _pushes: pushes,
            });
            opened.pushes = received;
        }
        Ok(opened)
    }

    async fn open_release(
        &self,
        module_id: &str,
        bind: Option<&BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<crate::native_tools::OpenedRoute, crate::native_tools::RouteOpenError> {
        self.inner.open_release(module_id, bind, scope).await
    }

    async fn open_catalog(
        &self,
        module_id: &str,
        bind: &BindIdentity,
        scope: &crate::management::SessionScope,
    ) -> Result<crate::native_tools::OpenedRoute, crate::native_tools::RouteOpenError> {
        self.inner.open_catalog(module_id, bind, scope).await
    }
}
