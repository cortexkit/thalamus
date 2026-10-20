//! Call the gateway's management surface as the daemon-attested harness module, using
//! the daemon-issued harness identity and launch nonce. The gateway's real-daemon tests
//! and the Codex conformance bridge use it to drive the gateway's `instance.*`
//! registration ops.
use async_trait::async_trait;
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Arc, time::Duration};
use subc_client_rs::{CallOptions, ConsumerIdentity, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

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
