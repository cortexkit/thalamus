use crate::{Error, MODULE_ID};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use thalamus_harness::{contract::*, ledger::*};

pub type SharedLedger = Arc<Mutex<Ledger>>;

#[derive(Debug, Deserialize)]
#[serde(tag = "method", deny_unknown_fields)]
pub enum Request {
    #[serde(rename = "harness.describe")]
    Describe {},
    #[serde(rename = "harness.open")]
    Open { params: OpenParams },
    #[serde(rename = "harness.close")]
    Close { params: SessionParams },
    #[serde(rename = "harness.interrupt")]
    Interrupt { params: SessionParams },
    #[serde(rename = "harness.deliver")]
    Deliver { params: DeliveryParams },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenParams {
    pub native_id: Option<NativeSessionId>,
    #[serde(default)]
    pub requires_magic_context: bool,
    pub scope: Option<SessionScope>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SessionScope {
    #[serde(deserialize_with = "scope_owner")]
    pub owner: subc_protocol::Principal,
    #[serde(rename = "ref")]
    pub scope_ref: String,
    pub epoch: u64,
}
fn scope_owner<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<subc_protocol::Principal, D::Error> {
    let mut owner = serde_json::Value::deserialize(deserializer)?;
    if let Some(module) = owner
        .as_str()
        .and_then(|owner| owner.strip_prefix("reserved:"))
    {
        owner = serde_json::json!({"kind":"reserved","module_id":module});
    }
    // Accept reserved:<module> on the management wire, then use SUBC's owner
    // decoder to reject a direct local client's non-module identity.
    let selector: subc_protocol::scope::ScopeSelector = serde_json::from_value(
        serde_json::json!({"owner":owner,"ref":"decode-owner","scope_epoch":1}),
    )
    .map_err(serde::de::Error::custom)?;
    Ok(selector.owner)
}
impl SessionScope {
    pub fn selector(&self) -> subc_protocol::scope::ScopeSelector {
        subc_protocol::scope::ScopeSelector {
            owner: self.owner.clone(),
            scope_ref: self.scope_ref.clone(),
            scope_epoch: Some(self.epoch),
        }
    }
    pub fn ledger_id(&self) -> ScopeId {
        // Preserve owner and epoch as well as ref: reuse of a scope name must
        // not grant a provider the old epoch's delivery authority.
        ScopeId(serde_json::to_string(self).expect("scope is JSON"))
    }
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionParams {
    pub session: SessionId,
}

// Reject unknown delivery RPC fields here. The ledger's DeliveryRequest also
// deserializes older persisted receipts, so wire-only strictness stays in this DTO.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveryParams {
    delivery_id: DeliveryId,
    session: SessionId,
    class: DeliveryClass,
    origin: DeliveryOrigin,
    text: String,
    caller: DeliveryCaller,
    hold_limit: Option<HoldLimit>,
}
impl From<DeliveryParams> for DeliveryRequest {
    fn from(p: DeliveryParams) -> Self {
        Self {
            delivery_id: p.delivery_id,
            session: p.session,
            class: p.class,
            origin: p.origin,
            text: p.text,
            caller: p.caller,
            hold_limit: p.hold_limit,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct DeliverRefusal {
    pub ok: bool,
    pub error: DeliverError,
    pub receipt: Receipt,
}

pub fn describe() -> serde_json::Value {
    serde_json::json!({"module_id":MODULE_ID,"contract_version":1,"operations":["harness.describe","harness.open","harness.deliver","harness.close","harness.interrupt"],"adapters":[crate::opencode::describe()],"admitted_adapters":0})
}

pub fn dispatch(request: Request, ledger: &SharedLedger) -> Result<serde_json::Value, Error> {
    match request {
        Request::Describe {} => Ok(describe()),
        Request::Open { .. } | Request::Close { .. } | Request::Interrupt { .. } => {
            Ok(serde_json::json!({"ok":false,"error":"no_adapter"}))
        }
        Request::Deliver { params } => {
            let mut ledger = ledger.lock().map_err(|_| "ledger mutex poisoned")?;
            let request = DeliveryRequest::from(params);
            let id = request.delivery_id.clone();
            let admission = ledger.accept(request, crate::now())?;
            // Acceptance is durable before refusal. A duplicate of an accepted row
            // after a crash can finish this transition without pretending a host ran.
            let receipt = if matches!(admission.receipt.state, ReceiptState::Accepted) {
                ledger.transition(
                    &id,
                    ReceiptState::NotSent {
                        reason: NotSentReason::AdapterRefused {
                            refusal: DeliverError::NoAdapter,
                        },
                    },
                    crate::now(),
                )?
            } else {
                admission.receipt
            };
            Ok(serde_json::to_value(DeliverRefusal {
                ok: false,
                error: DeliverError::NoAdapter,
                receipt,
            })?)
        }
    }
}

pub async fn dispatch_live(
    request: Request,
    caller: Option<&str>,
    manager: &crate::opencode::Manager,
) -> Result<serde_json::Value, Error> {
    let Some(caller) = caller else {
        return Ok(serde_json::json!({"ok":false,"error":"not_admitted"}));
    };
    match request {
        Request::Describe {} => Ok(describe()),
        Request::Open { params } => match manager
            .open_with_scope(
                caller,
                params.native_id.as_ref(),
                params.requires_magic_context,
                params.scope.as_ref(),
            )
            .await
        {
            Ok(session) => Ok(serde_json::json!({"ok":true,"session":session})),
            Err(crate::opencode::Refusal::ProviderCatalogUnavailable) => Ok(
                serde_json::json!({"ok":false,"error":"provider_catalog_unavailable: aft","retryable":true}),
            ),
            Err(error) => Ok(serde_json::json!({"ok":false,"error":error})),
        },
        Request::Deliver { params } => match manager.deliver(caller, params.into()).await {
            Ok(receipt) => Ok(serde_json::json!({"ok":true,"receipt":receipt})),
            Err(error) => Ok(serde_json::json!({"ok":false,"error":error})),
        },
        Request::Close { params } => match manager.close(caller, &params.session).await {
            Ok(()) => Ok(serde_json::json!({"ok":true})),
            Err(error) => Ok(serde_json::json!({"ok":false,"error":error})),
        },
        Request::Interrupt { params } => match manager.interrupt(caller, &params.session).await {
            Ok(()) => Ok(serde_json::json!({"ok":true})),
            Err(error) => Ok(serde_json::json!({"ok":false,"error":error})),
        },
    }
}
