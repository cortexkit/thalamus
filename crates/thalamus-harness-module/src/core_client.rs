use crate::{health::Health, management::SharedLedger, Error};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, path::PathBuf, sync::Arc, time::Duration};
use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use thalamus_harness::{
    contract::{DeliveryClass, DeliveryId, SessionId},
    ledger::{Callback, CallbackRefusal},
};

pub const RECEIPT_OP: &str = "delivery.receipt";
pub const CURRENT_OP: &str = "delivery.still_current";
pub const CURRENT_DEADLINE: Duration = Duration::from_secs(1);
pub const RECEIPT_DEADLINE: Duration = Duration::from_secs(5);
const RETRY_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, Clone)]
pub struct CoreError {
    pub code: Option<String>,
    pub message: String,
}

#[async_trait]
pub trait CoreClient: Send + Sync {
    /// `body` is the operation body, not the management routing envelope.
    async fn call(&self, op: &str, body: Vec<u8>) -> Result<Vec<u8>, CoreError>;
}

/// One envelope encoder keeps operation bodies unchanged if core's routing shape changes.
pub fn management_envelope(op: &str, body: &[u8]) -> Result<Vec<u8>, Error> {
    let _: serde_json::Value = serde_json::from_slice(body)?;
    Ok(format!(
        "{{\"method\":{},\"params\":{}}}",
        serde_json::to_string(op)?,
        std::str::from_utf8(body)?
    )
    .into_bytes())
}

pub struct SubcCoreClient {
    connection_file: PathBuf,
    root: PathBuf,
    consumer: tokio::sync::Mutex<Option<Arc<SubcConsumer>>>,
}
impl SubcCoreClient {
    pub fn new(connection_file: PathBuf, root: PathBuf) -> Self {
        Self {
            connection_file,
            root,
            consumer: tokio::sync::Mutex::new(None),
        }
    }
}
#[async_trait]
impl CoreClient for SubcCoreClient {
    async fn call(&self, op: &str, body: Vec<u8>) -> Result<Vec<u8>, CoreError> {
        let unavailable = |message: String| CoreError {
            code: None,
            message,
        };
        let mut slot = self.consumer.lock().await;
        if slot.is_none() {
            let consumer = SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
                .await
                .map_err(|e| unavailable(e.to_string()))?;
            *slot = Some(Arc::new(consumer));
        }
        let consumer = slot
            .as_ref()
            .ok_or_else(|| unavailable("core consumer unavailable".into()))?
            .clone();
        drop(slot);
        let body = management_envelope(op, &body).map_err(|e| unavailable(e.to_string()))?;
        consumer
            .call(
                RouteTarget::ManagementSurface {
                    module_id: "prefrontal-core".into(),
                },
                BindIdentity::new(self.root.clone(), "thalamus-harness", "receipt-outbox"),
                body,
                CallOptions {
                    timeout: if op == CURRENT_OP {
                        CURRENT_DEADLINE
                    } else {
                        RECEIPT_DEADLINE
                    },
                    ..CallOptions::default()
                },
            )
            .await
            .map_err(|e| CoreError {
                code: e.code().map(str::to_owned),
                message: e.to_string(),
            })
    }
}

#[derive(Debug, Serialize)]
pub struct CurrentRequest {
    pub effect_id: DeliveryId,
    pub session: SessionId,
    pub class: DeliveryClass,
}
#[derive(Debug, PartialEq, Eq)]
pub enum Currentness {
    Current,
    NotCurrent { reason: String },
    Unavailable { reason: String },
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CurrentReply {
    current: bool,
    reason: Option<String>,
}

pub async fn still_current(client: &dyn CoreClient, request: &CurrentRequest) -> Currentness {
    let body = match serde_json::to_vec(request) {
        Ok(body) => body,
        Err(e) => {
            return Currentness::Unavailable {
                reason: e.to_string(),
            }
        }
    };
    match tokio::time::timeout(CURRENT_DEADLINE, client.call(CURRENT_OP, body)).await {
        Ok(Ok(bytes)) => match serde_json::from_slice::<CurrentReply>(&bytes) {
            Ok(CurrentReply {
                current: true,
                reason: None,
            }) => Currentness::Current,
            Ok(CurrentReply {
                current: false,
                reason: Some(reason),
            }) => Currentness::NotCurrent { reason },
            _ => Currentness::Unavailable {
                reason: "invalid delivery.still_current reply".into(),
            },
        },
        Ok(Err(e)) => Currentness::Unavailable { reason: e.message },
        Err(_) => Currentness::Unavailable {
            reason: "delivery.still_current timed out after 1 s".into(),
        },
    }
}

fn terminal(code: &str) -> bool {
    matches!(
        code,
        "unauthorized_caller" | "conflicting_receipt" | "backwards_transition" | "unknown_effect"
    )
}
fn refusal_code(bytes: &[u8]) -> Option<String> {
    let value: serde_json::Value = serde_json::from_slice(bytes).ok()?;
    value
        .get("error")
        .and_then(|e| {
            e.as_str()
                .or_else(|| e.get("code").and_then(|c| c.as_str()))
        })
        .or_else(|| value.get("code").and_then(|c| c.as_str()))
        .map(str::to_owned)
}
fn refusal_detail(refusals: &[CallbackRefusal], pending: &[Callback]) -> Option<String> {
    (!refusals.is_empty()).then(|| {
        refusals
            .iter()
            .map(|r| {
                let id = pending
                    .iter()
                    .find(|c| c.sequence == r.sequence)
                    .map(|c| c.receipt.request.delivery_id.0.as_str())
                    .unwrap_or("unknown");
                format!(
                    "callback {} ({id}): {} at {}",
                    r.sequence, r.code, r.refused_at.0
                )
            })
            .collect::<Vec<_>>()
            .join("; ")
    })
}

pub async fn drain_once(
    ledger: &SharedLedger,
    client: &dyn CoreClient,
    health: &Health,
) -> Result<usize, Error> {
    let snapshot = ledger.clone();
    let (pending, refusals) = tokio::task::spawn_blocking(move || -> Result<_, Error> {
        let ledger = snapshot.lock().map_err(|_| "ledger mutex poisoned")?;
        Ok((ledger.pending_callbacks()?, ledger.callback_refusals()?))
    })
    .await??;
    let stopped: HashSet<_> = refusals.iter().map(|r| r.sequence).collect();
    let mut held_recipients = HashSet::new();
    let mut detail = refusal_detail(&refusals, &pending);
    let mut acknowledged = 0;
    for callback in pending {
        let recipient = serde_json::to_string(&callback.recipient)?;
        if stopped.contains(&callback.sequence) || held_recipients.contains(&recipient) {
            held_recipients.insert(recipient);
            continue;
        }
        // Serialize the ledger's Callback itself, not a parallel DTO. The database
        // lock is gone before core I/O, so a dead receiver cannot block dispatch.
        let body = serde_json::to_vec(&callback)?;
        let reply = tokio::time::timeout(RECEIPT_DEADLINE, client.call(RECEIPT_OP, body)).await;
        let (ok, code, error) = match reply {
            Ok(Ok(bytes)) => {
                let ok = serde_json::from_slice::<serde_json::Value>(&bytes).ok()
                    == Some(serde_json::json!({"ok":true}));
                let code = refusal_code(&bytes);
                (
                    ok,
                    code,
                    format!("callback {}: core did not acknowledge", callback.sequence),
                )
            }
            Ok(Err(e)) => (
                false,
                e.code,
                format!("callback {}: {}", callback.sequence, e.message),
            ),
            Err(_) => (
                false,
                None,
                format!("callback {}: delivery.receipt timed out", callback.sequence),
            ),
        };
        if ok {
            let shared = ledger.clone();
            tokio::task::spawn_blocking(move || -> Result<(), Error> {
                shared
                    .lock()
                    .map_err(|_| "ledger mutex poisoned")?
                    .acknowledge(callback.sequence, &callback.recipient)?;
                Ok(())
            })
            .await??;
            acknowledged += 1;
        } else {
            held_recipients.insert(recipient);
            if let Some(code) = code.filter(|c| terminal(c)) {
                detail = Some(format!(
                    "callback {} ({}): {code}",
                    callback.sequence, callback.receipt.request.delivery_id.0
                ));
                let shared = ledger.clone();
                tokio::task::spawn_blocking(move || -> Result<(), Error> {
                    shared
                        .lock()
                        .map_err(|_| "ledger mutex poisoned")?
                        .stop_callback(&callback, &code, crate::now())?;
                    Ok(())
                })
                .await??;
            } else if detail.is_none() {
                detail = Some(error);
            }
        }
    }
    health.outbox(detail);
    Ok(acknowledged)
}

pub fn spawn_drainer(
    ledger: SharedLedger,
    store: Arc<cortexkit_store::SqliteStore>,
    client: Arc<dyn CoreClient>,
    health: Arc<Health>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(RETRY_INTERVAL);
        loop {
            tick.tick().await;
            let store = store.clone();
            let lease =
                tokio::task::spawn_blocking(move || store.with_conn_fenced(|_| Ok(()))).await;
            match lease {
                Ok(Ok(())) => health.lease(None),
                other => {
                    health.lease(Some(format!("writer lease unavailable: {other:?}")));
                    continue;
                }
            }
            if let Err(e) = drain_once(&ledger, client.as_ref(), &health).await {
                health.outbox(Some(e.to_string()));
            }
        }
    })
}
