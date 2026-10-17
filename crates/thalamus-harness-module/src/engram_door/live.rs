use super::{Client, DoorError};
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Arc, time::Duration};
use subc_client_rs::{CallOptions, ConsumerIdentity, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

pub struct LiveClient {
    connection_file: PathBuf,
    root: PathBuf,
    options: CallOptions,
    runtime: tokio::runtime::Handle,
    consumer: tokio::sync::Mutex<Option<Arc<SubcConsumer>>>,
}
impl LiveClient {
    pub fn new(
        connection_file: PathBuf,
        root: PathBuf,
        nonce: Option<&subc_os::LaunchNonce>,
    ) -> Self {
        Self {
            connection_file,
            root,
            options: CallOptions {
                consumer_identity: nonce.map(|nonce| ConsumerIdentity {
                    module_id: crate::MODULE_ID.into(),
                    launch_nonce: nonce.value().into(),
                }),
                timeout: Duration::from_secs(60),
                ..CallOptions::default()
            },
            runtime: tokio::runtime::Handle::current(),
            consumer: tokio::sync::Mutex::new(None),
        }
    }
    async fn invoke(&self, method: &str, params: Value) -> Result<Value, DoorError> {
        let unavailable = || DoorError {
            code: "unavailable".into(),
            expected_offset: None,
        };
        // Never fall back to a direct consumer: Engram admits only attested modules.
        if self.options.consumer_identity.is_none() {
            return Err(DoorError {
                code: "caller_forbidden".into(),
                expected_offset: None,
            });
        }
        let mut slot = self.consumer.lock().await;
        if slot.is_none() {
            *slot = Some(Arc::new(
                SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
                    .await
                    .map_err(|_| unavailable())?,
            ));
        }
        let consumer = slot.as_ref().ok_or_else(unavailable)?.clone();
        drop(slot);
        let reply = consumer
            .call(
                RouteTarget::InternalService {
                    module_id: "engram".into(),
                    service_id: "session-door".into(),
                },
                BindIdentity::new(self.root.clone(), "thalamus-harness", "agent-data"),
                serde_json::to_vec(&json!({"method":method,"params":params}))
                    .map_err(|_| unavailable())?,
                self.options.clone(),
            )
            .await
            .map_err(|error| DoorError {
                code: error.code().unwrap_or("unavailable").into(),
                expected_offset: match &error {
                    subc_client_rs::CallError::Module(body) => body
                        .detail
                        .as_ref()
                        .and_then(|detail| detail.get("expectedOffset"))
                        .and_then(Value::as_u64),
                    _ => None,
                },
            })?;
        let value: Value = serde_json::from_slice(&reply).map_err(|_| unavailable())?;
        value.get("result").cloned().ok_or_else(unavailable)
    }
}
impl Client for LiveClient {
    fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
        self.runtime.block_on(self.invoke(method, params))
    }
}
