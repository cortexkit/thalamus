use super::{Bus, Delivery, Publication, DURABLE};
use crate::async_compaction::contract::notice::AdvanceNotice;
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine};
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_nats::{ConnectConfig, NatsConnection};
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::HashMap, path::PathBuf, sync::Arc, time::Duration};
use subc_client_rs::{CallOptions, ConsumerIdentity, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::sync::Mutex;

#[derive(Deserialize)]
struct Credential {
    jwt: String,
    exp: u64,
    acct: String,
    server_url: String,
    inbox_prefix: String,
    credential_public: String,
}
struct Connection {
    credential: Credential,
    nats: NatsConnection,
}

/// Credentials and signatures stay with the daemon. No private signing key is
/// exported to this process, and credential bodies are never logged or stored.
pub struct LiveBus {
    consumer: Arc<SubcConsumer>,
    root: PathBuf,
    nonce: String,
    connection: Mutex<Option<Connection>>,
    pending: Mutex<HashMap<String, async_nats::jetstream::Message>>,
}
impl LiveBus {
    pub fn new(consumer: Arc<SubcConsumer>, root: PathBuf, nonce: String) -> Self {
        Self {
            consumer,
            root,
            nonce,
            connection: Mutex::new(None),
            pending: Mutex::new(HashMap::new()),
        }
    }
    async fn rpc(&self, method: &str, params: Value) -> Result<Value, String> {
        credential_rpc(
            self.consumer.clone(),
            self.root.clone(),
            self.nonce.clone(),
            method.into(),
            params,
        )
        .await
    }
    async fn connect(&self, previous: Option<&Credential>) -> Result<Connection, String> {
        let credential = if let Some(previous) = previous {
            match self
                .rpc(
                    "ckbus.credential_renew",
                    json!({"credential_public":previous.credential_public}),
                )
                .await
            {
                Ok(value) => Credential {
                    jwt: value["jwt"].as_str().ok_or("credential_decode")?.into(),
                    exp: value["exp"].as_u64().ok_or("credential_decode")?,
                    acct: previous.acct.clone(),
                    server_url: previous.server_url.clone(),
                    inbox_prefix: previous.inbox_prefix.clone(),
                    credential_public: previous.credential_public.clone(),
                },
                Err(_) => serde_json::from_value(self.rpc("ckbus.credential", json!({})).await?)
                    .map_err(|_| "credential_decode")?,
            }
        } else {
            serde_json::from_value(self.rpc("ckbus.credential", json!({})).await?)
                .map_err(|_| "credential_decode")?
        };
        let config =
            ConnectConfig::new(&credential.credential_public).map_err(|_| "credential_inbox")?;
        if config.inbox_prefix() != credential.inbox_prefix {
            return Err("credential_inbox".into());
        }
        if credential.exp <= crate::cc_step_lane::now_ms() / 1000 {
            return Err("credential_expired".into());
        }
        let public = credential.credential_public.clone();
        let consumer = self.consumer.clone();
        let root = self.root.clone();
        let launch = self.nonce.clone();
        let options = async_nats::ConnectOptions::with_jwt(credential.jwt.clone(), move |nonce| {
            let consumer = consumer.clone();
            let root = root.clone();
            let launch = launch.clone();
            let public = public.clone();
            // async-nats requires a Sync future; the RPC future is Send only.
            let task = tokio::spawn(async move {
                let value = credential_rpc(
                    consumer,
                    root,
                    launch,
                    "ckbus.nonce_sign".into(),
                    json!({"credential_public":public,"nonce_b64":STANDARD.encode(nonce)}),
                )
                .await
                .map_err(async_nats::AuthError::new)?;
                STANDARD
                    .decode(
                        value["signature_b64"]
                            .as_str()
                            .ok_or_else(|| async_nats::AuthError::new("nonce_sign_decode"))?,
                    )
                    .map_err(|_| async_nats::AuthError::new("nonce_sign_decode"))
            });
            async move {
                task.await
                    .map_err(|_| async_nats::AuthError::new("nonce_sign_task"))?
            }
        });
        let nats = NatsConnection::connect(&credential.server_url, options, config)
            .await
            .map_err(|e| format!("bus_connect: {e}"))?;
        Ok(Connection { credential, nats })
    }
    async fn maintain(&self, slot: &mut Option<Connection>) -> Result<(), String> {
        if slot.as_ref().is_none_or(|c| {
            c.credential.exp.saturating_sub(300) <= crate::cc_step_lane::now_ms() / 1000
        }) {
            let next = self.connect(slot.as_ref().map(|c| &c.credential)).await;
            *slot = Some(next?);
        }
        Ok(())
    }
}

async fn credential_rpc(
    consumer: Arc<SubcConsumer>,
    root: PathBuf,
    nonce: String,
    method: String,
    params: Value,
) -> Result<Value, String> {
    let bytes = consumer
        .call(
            RouteTarget::ManagementSurface {
                module_id: "ckbus".into(),
            },
            BindIdentity::new(root, "thalamus", "compaction"),
            serde_json::to_vec(&json!({"method":method,"params":params}))
                .map_err(|_| "credential_encode")?,
            CallOptions {
                consumer_identity: Some(ConsumerIdentity {
                    module_id: "thalamus".into(),
                    launch_nonce: nonce,
                }),
                timeout: Duration::from_secs(2),
                ..CallOptions::default()
            },
        )
        .await
        .map_err(|e| match e {
            // The module error code names the refusal; nothing from a credential body.
            subc_client_rs::CallError::Module(error) => format!("credential_call: {}", error.code),
            _ => "credential_call".to_string(),
        })?;
    serde_json::from_slice::<Value>(&bytes)
        .map_err(|_| "credential_decode")?
        .get("result")
        .cloned()
        .ok_or_else(|| "credential_decode".into())
}

#[async_trait]
impl Bus for LiveBus {
    async fn publish(&self, notice: &AdvanceNotice) -> Result<(), String> {
        let mut slot = self.connection.lock().await;
        self.maintain(&mut slot).await?;
        let connection = slot.as_ref().ok_or("bus_connect")?;
        let publication = Publication::advanced(&connection.credential.acct, notice);
        let mut headers = async_nats::HeaderMap::new();
        for (name, value) in publication.headers {
            headers.insert(name.as_str(), value.as_str());
        }
        headers.insert("Nats-Msg-Id", publication.message_id.as_str());
        headers.insert("Ck-Content-Digest", publication.digest.as_str());
        let context = async_nats::jetstream::new(connection.nats.client());
        let result = tokio::time::timeout(Duration::from_secs(2), async {
            context
                .publish_with_headers(publication.subject, headers, Vec::new().into())
                .await
                .map_err(|e| format!("bus_publish: {e}"))?
                .await
                .map_err(|e| format!("bus_ack: {e}"))?;
            Ok(())
        })
        .await
        .unwrap_or_else(|_| Err("bus_publish_timeout".to_string()));
        if result.is_err() {
            *slot = None;
        }
        result
    }
    async fn receive(&self) -> Result<Option<Delivery>, String> {
        // Hold the connection slot only to read the client. A fetch waits up to a
        // second for a message, and a publish needs the same slot; holding it
        // across the fetch would delay every advance notice behind the wait.
        let (account, client) = {
            let mut slot = self.connection.lock().await;
            self.maintain(&mut slot).await?;
            let connection = slot.as_ref().ok_or("bus_connect")?;
            let account =
                AccountNames::derive(&connection.credential.acct).map_err(|_| "bus_account")?;
            (account, connection.nats.client())
        };
        let context = async_nats::jetstream::new(client);
        tracing::debug!(stream=%account.streams().event, durable=DURABLE, "binding provisioned compaction consumer");
        // Bind the durable by name only. A module credential may read its own
        // consumer (`$JS.API.CONSUMER.INFO.<stream>.<durable>`) but not the stream's
        // info, so looking the stream up first is refused by the server's
        // permissions and no view_ready is ever fetched.
        let consumer: async_nats::jetstream::consumer::PullConsumer = context
            .get_consumer_from_stream(DURABLE, &account.streams().event)
            .await
            .map_err(|e| format!("bus_consumer_bind: {e}"))?;
        let mut messages = consumer
            .fetch()
            .max_messages(1)
            .expires(Duration::from_secs(1))
            .messages()
            .await
            .map_err(|e| format!("bus_consumer_fetch: {e}"))?;
        let Some(message) = messages.next().await else {
            return Ok(None);
        };
        let message = message.map_err(|e| format!("bus_consumer_message: {e}"))?;
        let receipt = message
            .info()
            .map_err(|_| "bus_message_info")?
            .stream_sequence
            .to_string();
        let headers = message
            .headers
            .as_ref()
            .map(|headers| {
                headers
                    .iter()
                    .map(|(k, values)| {
                        (
                            k.to_string(),
                            values
                                .iter()
                                .next()
                                .map(|v| v.as_str())
                                .unwrap_or_default()
                                .to_string(),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default();
        self.pending.lock().await.insert(receipt.clone(), message);
        Ok(Some(Delivery { receipt, headers }))
    }
    async fn ack(&self, receipt: &str) -> Result<(), String> {
        let mut pending = self.pending.lock().await;
        let message = pending.get(receipt).ok_or("bus_ack_unknown")?;
        message
            .double_ack()
            .await
            .map_err(|e| format!("bus_ack: {e}"))?;
        pending.remove(receipt);
        Ok(())
    }
}
