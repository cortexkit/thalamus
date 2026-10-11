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
    #[serde(rename = "harness.deliver")]
    Deliver { params: DeliveryParams },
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
    serde_json::json!({"module_id":MODULE_ID,"contract_version":1,"operations":["harness.describe","harness.deliver"],"adapters":[],"admitted_adapters":0})
}

pub fn dispatch(request: Request, ledger: &SharedLedger) -> Result<serde_json::Value, Error> {
    match request {
        Request::Describe {} => Ok(describe()),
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
