//! Ordered sends remain in the runner until a supported boundary is available.
use super::*;
use cortexkit_role_llm_runner::{
    delivery_order::{self as order, Boundary, DeliveryOrder, Mode, PlanSender},
    send::{Delivery, SendRequest},
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct OrderedSend {
    pub modes: Vec<Mode>,
    pub sender: String,
    pub dedupe_key: Option<String>,
    pub expires_at_ms: Option<u64>,
    pub landed_as: Option<Mode>,
    /// Set once the send went out with a tool result: which result carried it and the
    /// exact bytes appended to it, replayed on every later request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_result: Option<super::tool_result::Landing>,
}

pub(super) fn declared_modes(
    modes: &[Mode],
    describe: &cortexkit_role_llm_runner::describe::RoleDescribe,
) -> Vec<Mode> {
    modes
        .iter()
        .copied()
        .filter(|mode| mode.is_declared_by(describe))
        .collect()
}

pub(super) fn check_declared(
    modes: &[Mode],
    describe: &cortexkit_role_llm_runner::describe::RoleDescribe,
) -> Result<(), Refusal> {
    if declared_modes(modes, describe).is_empty() {
        return Err(Refusal::new(
            errors::DELIVERY_UNSUPPORTED,
            "no delivery mode in the list is declared",
            Some(cortexkit_role_llm_runner::send::delivery_unsupported_detail(modes)),
        ));
    }
    Ok(())
}

pub(super) fn sender(binding: &Binding) -> Result<String, Refusal> {
    match binding.attested() {
        Some(Principal::Reserved { module_id }) => Ok(module_id.clone()),
        _ => Err(Refusal::not_owner(None)),
    }
}

pub(super) fn request(object: &Map<String, Value>) -> Result<SendRequest, Refusal> {
    // Decode delivery separately so even a malformed list gets its own field name.
    let mut base = object.clone();
    base.remove("delivery");
    let mut request: SendRequest =
        serde_json::from_value(Value::Object(base)).map_err(|_| Refusal::invalid("template"))?;
    if let Some(delivery) = object.get("delivery").filter(|v| !v.is_null()) {
        if delivery.is_array() {
            let modes: Vec<Mode> = serde_json::from_value(delivery.clone())
                .map_err(|_| Refusal::invalid("delivery"))?;
            if modes.is_empty()
                || modes
                    .iter()
                    .collect::<std::collections::BTreeSet<_>>()
                    .len()
                    != modes.len()
            {
                return Err(Refusal::invalid("delivery"));
            }
            request.delivery_order = Some(modes);
        } else {
            request.delivery = serde_json::from_value(delivery.clone())
                .map_err(|_| Refusal::invalid("delivery"))?;
        }
    }
    request.check_prompt().map_err(Refusal::invalid)?;
    Ok(request)
}

pub(super) fn prepare(
    binding: &Binding,
    session: Option<&SessionRecord>,
    request: &SendRequest,
) -> Result<(String, String, Option<OrderedSend>), Refusal> {
    let caller = sender(binding)?;
    let plan_senders = match session {
        Some(session) => session.senders.clone(),
        None => request
            .plan
            .as_ref()
            .map(validate_senders)
            .transpose()?
            .unwrap_or_default(),
    };
    let list = DeliveryOrder::decode(request.delivery_order.as_deref(), &request.runner_params)
        .map_err(Refusal::invalid)?;
    let modes = list
        .as_ref()
        .map(|o| o.modes.clone())
        .or_else(|| order::legacy_equivalent(request.delivery.unwrap_or(Delivery::Queue)));
    if let Some(session) = session.filter(|s| !s.owner.admits(binding)) {
        if request.delivery == Some(Delivery::Interrupt) && list.is_none() {
            return Err(Refusal::not_owner(Some(&session.owner)));
        }
        order::admit(
            &caller,
            Some(""),
            &plan_senders,
            modes.as_deref().unwrap_or_default(),
        )
        .map_err(|(_code, field)| {
            field
                .map(Refusal::invalid)
                .unwrap_or_else(|| Refusal::not_owner(Some(&session.owner)))
        })?;
    }
    let text = match list.as_ref().and_then(|o| o.template.as_ref()) {
        Some(use_) => {
            let templates = plan_senders
                .iter()
                .find(|s| s.module == caller)
                .map(|s| s.templates.as_slice())
                .unwrap_or_default();
            // No part shows a tag number yet: this runner cannot yet name the number
            // a template part_tag slot refers to, so every such slot is refused.
            order::render(templates, use_, |_| None).map_err(|_| Refusal::invalid("template"))?
        }
        None => request.prompt_text().to_owned(),
    };
    let ordered = if let Some(DeliveryOrder {
        modes,
        dedupe_key,
        expires_at_ms,
        ..
    }) = list
    {
        check_declared(&modes, &describe_contract(host::RunLimitSupport::default()))?;
        Some(OrderedSend {
            modes,
            sender: caller,
            dedupe_key,
            expires_at_ms,
            landed_as: None,
            tool_result: None,
        })
    } else {
        None
    };
    let legacy = match request.delivery.unwrap_or(Delivery::Queue) {
        Delivery::Queue => "queue",
        Delivery::Steer => "steer",
        Delivery::Interrupt => "interrupt",
    };
    Ok((text, legacy.into(), ordered))
}

/// The first mode of the send's list possible at this boundary. `tool_due` says a tool
/// result is about to be sent for the first time; `tool_result` lands at the model
/// step that sends it, never here.
pub(super) fn choose(ordered: &OrderedSend, busy: bool, tool_due: bool) -> Option<Mode> {
    let mut boundary = if busy {
        Boundary::default().with_run_in_progress()
    } else {
        Boundary::default().with_idle()
    };
    if tool_due {
        boundary = boundary.with_tool_result();
    }
    order::choose(
        &declared_modes(
            &ordered.modes,
            &describe_contract(host::RunLimitSupport::default()),
        ),
        &boundary,
    )
}

pub(super) fn plan_senders(object: &Map<String, Value>) -> Result<Vec<PlanSender>, Refusal> {
    object
        .get("plan")
        .filter(|p| !p.is_null())
        .map(|p| validate_senders(p.as_object().ok_or_else(|| Refusal::invalid("plan"))?))
        .transpose()
        .map(Option::unwrap_or_default)
}

pub(super) fn validate_senders(plan: &Map<String, Value>) -> Result<Vec<PlanSender>, Refusal> {
    order::plan_senders(plan).map_err(Refusal::invalid)
}
