//! Durable notices to a chat whose app, not this runner, owns the turn.
pub(crate) mod db;
mod dispatch;
#[cfg(test)]
mod tests;

use super::Apps;
use crate::runner::{Binding, Refusal};
use cortexkit_role_llm_runner::{
    capabilities as groups,
    delivery_order::{self, DeliveryOrder, Mode},
    describe::{self, Major, RoleDescribe},
    errors,
    retract::RetractRequest,
    send::{self, Delivery, SendRequest},
    send_status::SendStatusRequest,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::Arc;

const KEEP_MS: i64 = 86_400_000;
const MODES: [Mode; 2] = [Mode::Steer, Mode::IdleStart];
const HANDOVER: &str = "personal_app/notice";

fn now() -> i64 {
    i64::try_from(crate::now().0).unwrap_or(i64::MAX)
}

pub(crate) fn describe_chat(ops: &[&str]) -> RoleDescribe {
    RoleDescribe::new(
        vec![Major::new(
            cortexkit_role_llm_runner::PROVIDES,
            ops.iter().map(|op| (*op).to_owned()).collect(),
            "alpha",
        )],
        env!("CARGO_PKG_VERSION"),
    )
    .with_capabilities(
        [
            groups::TRANSCRIPT_READS,
            groups::HOST_HISTORY,
            groups::PLAN_VIEW,
            groups::STREAMING,
            groups::STEER,
            groups::QUEUE,
            groups::DELIVERY_ORDER,
            groups::SEND_STATUS,
            groups::RETRACT,
            groups::RETRACT_OWN_SEND,
        ]
        .map(str::to_owned)
        .to_vec(),
    )
    .with_session_capabilities_from(groups::source::ADMISSION)
    .with_max_bytes(
        crate::runner::MAX_BYTES_DEFAULT,
        crate::runner::MAX_BYTES_MAXIMUM,
    )
    .with_steer_receipt(describe::steer_receipt::CONFIRM)
    .with_delivery_order_modes(vec!["steer".into(), "idle_start".into()])
}

struct Incoming {
    send_id: String,
    text: String,
    order: DeliveryOrder,
    digest: Vec<u8>,
}

fn send_params(params: Value) -> Result<Incoming, Refusal> {
    let object = params
        .as_object()
        .ok_or_else(|| Refusal::invalid("params"))?;
    const FIELDS: &[&str] = &[
        "prompt",
        "send_id",
        "notice",
        "delivery",
        "dedupe_key",
        "expires_at_ms",
    ];
    if let Some(field) = object
        .keys()
        .find(|field| !FIELDS.contains(&field.as_str()))
    {
        return Err(Refusal::invalid(field));
    }
    if object.get("notice") != Some(&Value::Bool(true)) {
        return Err(Refusal::invalid("notice"));
    }
    let id = object
        .get("send_id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(|| Refusal::invalid("send_id"))?
        .to_owned();
    if object
        .get("prompt")
        .is_some_and(|value| !value.is_string() && !value.is_null())
    {
        return Err(Refusal::invalid("prompt"));
    }
    let request: SendRequest =
        serde_json::from_value(params.clone()).map_err(|_| Refusal::invalid("delivery"))?;
    request.check_prompt_for(false).map_err(Refusal::invalid)?;
    let order = DeliveryOrder::decode(request.delivery_order.as_deref(), &request.runner_params)
        .map_err(Refusal::invalid)?;
    let order = match order {
        Some(order) => order,
        None => {
            let legacy = request.delivery.unwrap_or(Delivery::Queue);
            let modes = delivery_order::legacy_equivalent(legacy).ok_or_else(|| {
                Refusal::new(
                    errors::DELIVERY_UNSUPPORTED,
                    "This chat cannot interrupt a turn.",
                    Some(json!({"delivery":legacy})),
                )
            })?;
            DeliveryOrder::new(modes.to_vec())
        }
    };
    if !order.modes.iter().any(|mode| MODES.contains(mode)) {
        return Err(Refusal::new(
            errors::DELIVERY_UNSUPPORTED,
            "This chat can't use those delivery modes.",
            Some(send::delivery_unsupported_detail(&order.modes)),
        ));
    }
    let text = request.prompt_text().to_owned();
    // A retry can carry another deadline, but never changes the accepted one's lifetime.
    let body = json!([text, object.get("delivery"), order.dedupe_key]);
    let digest = Sha256::digest(body.to_string()).to_vec();
    Ok(Incoming {
        send_id: id,
        text,
        order,
        digest,
    })
}

fn decode<T: DeserializeOwned>(params: Value, field: &str) -> Result<T, Refusal> {
    if let Some(extra) = params
        .as_object()
        .and_then(|object| object.keys().find(|name| *name != field))
    {
        return Err(Refusal::invalid(extra));
    }
    serde_json::from_value(params).map_err(|_| Refusal::invalid(field))
}

fn caller(binding: &Binding) -> Result<&str, Refusal> {
    match binding.attested() {
        Some(subc_protocol::Principal::Reserved { module_id }) => Ok(module_id),
        _ => Err(Refusal::new(
            "caller_forbidden",
            "This connection cannot use that chat.",
            None,
        )),
    }
}

pub(crate) fn send(apps: &Apps, binding: &Binding, params: Value) -> Result<Value, Refusal> {
    let accepted = db::accept(
        apps.db(),
        &binding.identity.session,
        caller(binding)?,
        send_params(params)?,
        now(),
    )?;
    if accepted.new {
        apps.notices_changed();
    }
    Ok(accepted.row.answer(now()))
}

pub(crate) fn status(
    apps: &Apps,
    binding: &Binding,
    params: Value,
) -> Result<Option<Value>, Refusal> {
    let request: SendStatusRequest = decode(params, "send_id")?;
    if request.send_id.is_empty() {
        return Err(Refusal::invalid("send_id"));
    }
    db::status(
        apps.db(),
        &binding.identity.session,
        caller(binding)?,
        &request.send_id,
    )
}

pub(crate) fn retract(
    apps: &Apps,
    binding: &Binding,
    params: Value,
) -> Result<Option<Value>, Refusal> {
    let request: RetractRequest = decode(params, "submission_id")?;
    db::retract(
        apps.db(),
        &binding.identity.session,
        caller(binding)?,
        &request.submission_id,
    )
    .map(|answer| answer.map(|answer| json!(answer)))
}

#[derive(Debug, Serialize)]
struct Handover<'a> {
    session_id: &'a str,
    message_id: &'a str,
    text: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    label: Option<&'a str>,
    source: &'a str,
    start: bool,
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "state", rename_all = "snake_case")]
enum Answer {
    In,
    Handed,
    Later,
    Gone,
}

pub(super) async fn serve(apps: Arc<Apps>) {
    dispatch::serve(apps).await;
}
