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
    /// The id of the plan template the send's text was rendered from. A host that
    /// stores template text in its own form (Pi stores it as an extension message)
    /// delivers it that way.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub template: Option<String>,
    /// Set once the send went out with a tool result: which result carried it and the
    /// exact bytes appended to it, replayed on every later request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_result: Option<super::tool_result::Landing>,
    /// The shim has installed this pending send, but no model input has carried it.
    #[serde(default)]
    pub staged: bool,
    #[serde(default)]
    pub withdraw_requested: bool,
    #[serde(default)]
    pub tool_result_passed: bool,
    #[serde(default)]
    pub offered: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proof_error: Option<Value>,
    #[serde(default)]
    pub proof_id: String,
    /// How many times the send, chosen as a steer for a run, went back to the queue
    /// because that run's model loop stopped before the steer's row reached the host.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub requeued: u32,
    /// For a send that went out as a turn note (`landed_as: turn_system`): the auth
    /// plugin's report that it left the note out of a request, which ends the note. Kept
    /// beside the note's landing record, which never changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_note_skipped: Option<super::turn_notes::Skip>,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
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

/// The send in `object`. `media_only_send` is whether the session's runner declares
/// `media_only_send`, which lets a send carry uploads and no prompt.
pub(super) fn request(
    object: &Map<String, Value>,
    media_only_send: bool,
) -> Result<SendRequest, Refusal> {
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
    request
        .check_prompt_for(media_only_send)
        .map_err(Refusal::invalid)?;
    Ok(request)
}

/// The numbers a session's next model request shows its parts under, by message id and
/// part id.
pub(crate) trait PartNumbers: Send + Sync {
    fn number_of(&self, mid: &str, part: &str) -> Option<u64>;
}

/// `numbering` answers the tag numbers the session's next model request shows; it is
/// asked only when the send uses a template. `mode` names the runner, whose groups and
/// delivery modes the send is checked against.
pub(super) fn prepare(
    binding: &Binding,
    session: Option<&SessionRecord>,
    request: &SendRequest,
    mode: crate::config::ModuleMode,
    numbering: impl FnOnce() -> Result<Option<Arc<dyn PartNumbers>>, Refusal>,
) -> Result<(String, String, Option<OrderedSend>), Refusal> {
    let groups = super::groups_for_harness(mode, binding.harness());
    let caller = sender(binding)?;
    let plan_senders = match session {
        Some(session) => (*session.senders).clone(),
        None => request
            .plan
            .as_ref()
            .map(|plan| validate_senders(plan, groups))
            .transpose()?
            .unwrap_or_default(),
    };
    let list = DeliveryOrder::decode(request.delivery_order.as_deref(), &request.runner_params)
        .map_err(Refusal::invalid)?;
    if let Some(session) = session.filter(|s| !s.owner.admits(binding)) {
        // Interrupt is a string with its own grant, not an empty delivery list.
        let admission = match &list {
            Some(list) => order::admit(&caller, Some(""), &plan_senders, &list.modes),
            None => order::admit_delivery(
                &caller,
                Some(""),
                &plan_senders,
                request.delivery.unwrap_or(Delivery::Queue),
            ),
        };
        admission.map_err(|(_code, field)| {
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
            // A part_tag slot renders the number the session's next request shows for
            // that part. A part that request does not show (no such part, or a session
            // that renders no tags) is refused `template_part_gone` naming the slot;
            // every other problem is `invalid_params` on `template`.
            let numbering = numbering()?;
            let shown = |part: &order::PartRef| {
                numbering
                    .as_deref()
                    .and_then(|numbering| numbering.number_of(&part.mid, &part.part))
            };
            order::render(templates, use_, shown).map_err(|problem| {
                let (code, detail) = problem.refusal();
                Refusal::new(code, "the send's template cannot render", Some(detail))
            })?
        }
        None => request.prompt_text().to_owned(),
    };
    let ordered = if let Some(DeliveryOrder {
        modes,
        dedupe_key,
        expires_at_ms,
        template,
        ..
    }) = list
    {
        check_declared(&modes, &super::delivery_describe(mode, binding.harness()))?;
        Some(OrderedSend {
            modes,
            sender: caller,
            dedupe_key,
            expires_at_ms,
            template: template.map(|template| template.id),
            landed_as: None,
            tool_result: None,
            staged: false,
            withdraw_requested: false,
            tool_result_passed: false,
            offered: false,
            proof_error: None,
            proof_id: String::new(),
            requeued: 0,
            turn_note_skipped: None,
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
/// result is about to be sent for the first time; `turn_system` says the model request
/// sending it could carry the send as a turn note (`turn_notes`). Both of those land at
/// the model request that sends the result, never here.
pub(super) fn choose(
    ordered: &OrderedSend,
    busy: bool,
    tool_due: bool,
    turn_system: bool,
    mode: crate::config::ModuleMode,
    harness: &str,
) -> Option<Mode> {
    let mut boundary = if busy {
        Boundary::default().with_run_in_progress()
    } else {
        Boundary::default().with_idle()
    };
    if tool_due {
        boundary = boundary.with_tool_result();
    }
    if tool_due && turn_system {
        boundary = boundary.with_turn_system();
    }
    order::choose(
        &declared_modes(&ordered.modes, &super::delivery_describe(mode, harness)),
        &boundary,
    )
}

pub(super) fn plan_senders(
    object: &Map<String, Value>,
    groups: &[&str],
) -> Result<Vec<PlanSender>, Refusal> {
    object
        .get("plan")
        .filter(|p| !p.is_null())
        .map(|p| {
            validate_senders(
                p.as_object().ok_or_else(|| Refusal::invalid("plan"))?,
                groups,
            )
        })
        .transpose()
        .map(Option::unwrap_or_default)
}

/// The send's plan's `readers` list (llm-runner `app_readers`); absent when the plan
/// names none or the send carries no plan.
pub(super) fn plan_readers(object: &Map<String, Value>) -> Result<Option<Vec<String>>, Refusal> {
    match object.get("plan").filter(|p| !p.is_null()) {
        Some(plan) => cortexkit_role_llm_runner::app_readers::plan_readers(
            plan.as_object().ok_or_else(|| Refusal::invalid("plan"))?,
        )
        .map_err(Refusal::invalid),
        None => Ok(None),
    }
}

pub(super) fn validate_senders(
    plan: &Map<String, Value>,
    groups: &[&str],
) -> Result<Vec<PlanSender>, Refusal> {
    // A sender's `attribution` member asks the runner to prefix that sender's messages
    // with a relay header. A runner that doesn't declare `sender_attribution` refuses the
    // member by its indexed name instead of admitting the plan and dropping it, and does
    // so before the senders are decoded, since decoding would accept it unread.
    cortexkit_role_llm_runner::attribution::check_plan(plan, groups).map_err(Refusal::invalid)?;
    // A sender's `person` mark says it carries the person's own messages, whose steer
    // hands back the session's waiting calls. It belongs to `call_yield`: a runner without
    // that group refuses the member by its indexed name, even `false`, before decoding.
    cortexkit_role_llm_runner::call_yield::check_plan(plan, groups).map_err(Refusal::invalid)?;
    // A plan may name senders only on a runner that declares `delivery_order`.
    order::check_plan(plan, groups).map_err(Refusal::invalid)?;
    // Before the ordinary check, so a refusal names the particular `succeeds` member.
    cortexkit_role_llm_runner::sender_succession::check_plan(plan, groups)
        .map_err(Refusal::invalid)?;
    order::plan_senders(plan).map_err(Refusal::invalid)
}

/// [`person_steer`] for a send that follows up on `session`, answering the host session
/// whose waiting calls the send hands back, if it does. The record is taken and given back
/// by value so that the async send path calling this never borrows it: an async function
/// keeps a local it once borrowed in its state across every later `.await`, even after
/// the local is moved, and a session record is large. Borrowed there, it grew the send's
/// state enough to overflow a debug build's 2 MiB stack on a real Pi test.
pub(super) fn hand_back_target(
    binding: &Binding,
    session: SessionRecord,
    object: &Map<String, Value>,
    groups: &[&str],
) -> (SessionRecord, Option<String>) {
    let target = person_steer(binding, &session.senders, object, groups)
        .then(|| session.host.as_ref().map(|host| host.id.0.clone()))
        .flatten();
    (session, target)
}

/// Whether the send in `object`, from the caller `binding` attests, is the person's own
/// steer (llm-runner `call_yield`): the runner declares `call_yield` (`groups`), the
/// sender is one the session's plan (`senders`) marks `person`, the send carries neither
/// the `notice` mark nor words spoken for an agent, and it steers first (legacy
/// `"steer"`, or a list starting with it). Only such a send asks the session's waiting
/// calls to hand back; a peer's message, a notice or a queued message never does.
pub(super) fn person_steer(
    binding: &Binding,
    senders: &[PlanSender],
    object: &Map<String, Value>,
    groups: &[&str],
) -> bool {
    if !groups.contains(&cortexkit_role_llm_runner::capabilities::CALL_YIELD) {
        return false;
    }
    let Ok(sender) = sender(binding) else {
        return false;
    };
    cortexkit_role_llm_runner::call_yield::is_person_steer(
        senders,
        &sender,
        object.get("delivery").unwrap_or(&Value::Null),
        object.get("notice") == Some(&Value::Bool(true)),
        object
            .get("speaks_for")
            .is_some_and(|marks| !marks.is_null()),
    )
}
