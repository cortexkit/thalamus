//! Register Claude Code launches with the gateway using the daemon-issued harness
//! identity and launch nonce. Claude Code's dummy API key cannot authorize these RPCs.
use async_trait::async_trait;
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Arc, time::Duration};
use subc_client_rs::{CallOptions, ConsumerIdentity, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

pub const LIFETIME_MS: u64 = 120_000;
pub const RENEW_INTERVAL: Duration = Duration::from_secs(30);

#[async_trait]
pub trait GatewayClient: Send + Sync {
    async fn call(&self, method: &str, params: Value) -> Result<Value, GatewayError>;
}
#[derive(Debug)]
pub struct GatewayError;

pub struct LiveGateway {
    connection_file: PathBuf,
    root: PathBuf,
    options: CallOptions,
    consumer: tokio::sync::Mutex<Option<Arc<SubcConsumer>>>,
}
impl LiveGateway {
    pub fn from_process(root: PathBuf) -> Result<Self, crate::Error> {
        let crate::cli::Command::Run(connection_file) =
            crate::cli::parse(std::env::args_os().skip(1))?
        else {
            return Err("gateway registration requires supervised launch".into());
        };
        Self::from_environment(connection_file, root)
    }
    pub fn from_environment(connection_file: PathBuf, root: PathBuf) -> Result<Self, crate::Error> {
        let module_id = std::env::var("SUBC_MODULE_ID")?;
        if module_id != crate::MODULE_ID {
            return Err("gateway registration requires harness identity".into());
        }
        let nonce = subc_os::launch_nonce()?.ok_or("gateway registration requires launch nonce")?;
        Ok(Self {
            connection_file,
            root,
            options: CallOptions {
                consumer_identity: Some(ConsumerIdentity {
                    module_id,
                    launch_nonce: nonce.value().into(),
                }),
                timeout: Duration::from_secs(20),
                ..CallOptions::default()
            },
            consumer: tokio::sync::Mutex::new(None),
        })
    }
}
#[async_trait]
impl GatewayClient for LiveGateway {
    async fn call(&self, method: &str, params: Value) -> Result<Value, GatewayError> {
        let mut slot = self.consumer.lock().await;
        if slot.is_none() {
            *slot = Some(Arc::new(
                SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
                    .await
                    .map_err(|_| GatewayError)?,
            ));
        }
        let consumer = slot.as_ref().ok_or(GatewayError)?.clone();
        drop(slot);
        let bytes = serde_json::to_vec(&json!({"method":method,"params":params}))
            .map_err(|_| GatewayError)?;
        let reply = consumer
            .call(
                RouteTarget::ManagementSurface {
                    module_id: "thalamus".into(),
                },
                BindIdentity::new(self.root.clone(), "claude-code", "gateway-registration"),
                bytes,
                self.options.clone(),
            )
            .await
            .map_err(|_| GatewayError)?;
        let value: Value = serde_json::from_slice(&reply).map_err(|_| GatewayError)?;
        value.get("result").cloned().ok_or(GatewayError)
    }
}

/// Keep the launch's bearer token in memory, never in a registration journal or
/// diagnostic. Omitting Debug prevents accidental printing of its private fields.
pub struct Launch {
    client: Arc<dyn GatewayClient>,
    token: String,
    session: String,
}
impl Launch {
    pub async fn register(
        client: Arc<dyn GatewayClient>,
        token: String,
        session: String,
        model: &str,
    ) -> Result<Arc<Self>, GatewayError> {
        let launch = Arc::new(Self {
            client,
            token,
            session,
        });
        let mut params = launch.identity();
        params["credential_source"] = json!("claustrum");
        params["provider"] = json!("anthropic");
        params["harness"] = json!("claude-code");
        params["model"] = json!(model);
        params["lifetime_ms"] = json!(LIFETIME_MS);
        launch.invoke("instance.register", params).await?;
        Ok(launch)
    }
    fn identity(&self) -> Value {
        json!({"instance_token":self.token,"native_session_id":self.session})
    }
    async fn invoke(&self, op: &str, params: Value) -> Result<(), GatewayError> {
        tokio::time::timeout(Duration::from_secs(20), self.client.call(op, params))
            .await
            .map_err(|_| GatewayError)??;
        Ok(())
    }
    pub async fn admission(&self, admitted: bool) -> Result<(), GatewayError> {
        let mut params = self.identity();
        params["status"] = json!(if admitted { "admitted" } else { "refused" });
        self.invoke("instance.admission", params).await
    }
    pub async fn renew(&self) -> Result<(), GatewayError> {
        let mut params = self.identity();
        params["lifetime_ms"] = json!(LIFETIME_MS);
        self.invoke("instance.renew", params).await
    }
    pub async fn unregister(&self) -> Result<(), GatewayError> {
        self.invoke("instance.unregister", self.identity()).await
    }
}
