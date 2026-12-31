//! Ordered sends remain in the runner until a supported boundary is available.
use super::{store::Tx, *};
use cortexkit_role_llm_runner::{
    delivery_order::{self as order, Boundary, DeliveryOrder, Mode, PlanSender},
    send::{Delivery, SendRequest},
};
use thalamus_harness::{
    contract::SessionId,
    ledger::{DeliveryRequest, Receipt, ReceiptState},
};

#[derive(Clone, Copy)]
pub(super) enum Offer {
    Unrecorded,
    Unhanded,
}

pub(super) struct DeliveryOffer<'a> {
    runner: &'a Runner,
    id: String,
}

#[derive(PartialEq, Eq)]
pub(super) struct StarterStall {
    pub(super) send_id: String,
    pub(super) run_id: String,
    delivery_id: String,
}

impl Drop for DeliveryOffer<'_> {
    fn drop(&mut self) {
        self.runner.delivery_offers.lock().unwrap().remove(&self.id);
    }
}

impl Runner {
    /// `sends` is the current lineage's outstanding sends, in stored sequence order.
    /// A selected starter owns its place until the send or its pending run settles.
    /// In particular, even a NotSent receipt may still become a retry of the same send.
    pub(super) fn starter_head_in<'a>(
        &self,
        tx: &Tx<'_>,
        session: &SessionRecord,
        sends: &'a [SendRecord],
    ) -> rusqlite::Result<Option<&'a SendRecord>> {
        let now = self.now();
        let describe = self.delivery_describe(&session.harness);
        for send in sends {
            if send.not_delivered.is_some()
                || (super::selected_turn::tagged(send) && !self.selected_turn_on(&session.harness))
            {
                continue;
            }
            if super::selected_turn::waits_for_boundary(send) {
                if send.prompt.is_some()
                    && send.ordered.as_ref().is_some_and(|order| {
                        !order.withdraw_requested
                            && order.expires_at_ms.is_none_or(|at| now < at)
                            && !(order.staged
                                && !order.tool_result_passed
                                && order.modes.first() == Some(&Mode::ToolResult))
                            && choose(order, false, false, false, &describe)
                                == Some(Mode::IdleStart)
                    })
                {
                    return Ok(Some(send));
                }
            } else if tx
                .run_summary::<super::read::RunMeta>(&send.run_id)?
                .is_some_and(|run| run.send_id == send.send_id && run.state == "pending")
            {
                return Ok(Some(send));
            }
        }
        Ok(None)
    }

    /// Use the same durable head before preflight and again before releasing the
    /// session guard for a host offer. Choosing a mode, changing a delivery ID, or
    /// replacing the host cannot move a send to the back of the line.
    pub(super) fn starter_has_turn(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        send: &SendRecord,
    ) -> Result<bool, Error> {
        let selected = super::selected_turn::tagged(send);
        let selected_on = self.selected_turn_on(&session.harness);
        if selected && !selected_on {
            return Ok(false);
        }
        if self.stops_everything(session_ref) {
            return Ok(false);
        }
        // The host can report idle before the retry's refusal is attributed. Keep the
        // next start out until the run ends, but allow a steer to join a resumed turn.
        if self.takes_plan_pauses()
            && self.store.snapshot(session_ref, |tx| {
                Ok(tx
                    .live_runs_on::<super::read::RunMeta>(&session.lineage)?
                    .iter()
                    .any(|run| {
                        run.plan_pause().is_some()
                            || (run.state == "active"
                                && run.restart.as_ref().and_then(|r| r.plan()).is_some()
                                && run.run_id != send.run_id)
                    }))
            })?
        {
            return Ok(false);
        }
        if self.held(session_ref) {
            // A later send may still join the turn whose prompt has already gone out.
            return self.store.snapshot(session_ref, |tx| {
                let Some(run) = tx.run_summary::<super::read::RunMeta>(&send.run_id)? else {
                    return Ok(false);
                };
                if run.send_id == send.send_id || run.terminal() {
                    return Ok(false);
                }
                if run.state == "pending" {
                    return tx
                        .send::<SendRecord>(&run.send_id)?
                        .map_or(Ok(false), |starter| super::hold::handed_in(tx, &starter));
                }
                Ok(run.state == "active" && !super::hold::paused_in(tx, &run.run_id)?)
            });
        }
        // The fence is for held-host recovery. Hosts without a holder keep their
        // existing paths; Claude Code already hands its starts over one at a time.
        let keeps_order = session.hold.is_some()
            || self
                .host_for(session)?
                .holder_managed(session.content.as_ref());
        if !keeps_order && !selected_on {
            return Ok(true);
        }
        self.store.snapshot(session_ref, |tx| {
            let Some(current) = tx.send::<SendRecord>(&send.send_id)?.filter(|current| {
                current.state == SendState::Accepted
                    && current.lineage == session.lineage
                    && current.run_id == send.run_id
                    && current.delivery_id == send.delivery_id
            }) else {
                return Ok(false);
            };
            if !super::selected_turn::waits_for_boundary(&current) {
                let Some(run) = tx.run_summary::<super::read::RunMeta>(&send.run_id)? else {
                    return Ok(false);
                };
                if run.send_id != send.send_id {
                    return Ok(true); // A join does not compete for the next turn.
                }
                if run.state != "pending" {
                    return Ok(false);
                }
            }
            if session.hold.is_some()
                && tx
                    .live_runs::<RunRecord>()?
                    .iter()
                    .any(super::hold::waiting_run)
            {
                return Ok(false);
            }
            let sends = tx.live_sends_on(&session.lineage)?;
            let head = self.starter_head_in(tx, session, &sends)?;
            if !keeps_order && !selected && !sends.iter().any(super::selected_turn::tagged) {
                return Ok(true);
            }
            Ok(head.is_some_and(|head| head.send_id == send.send_id))
        })
    }

    fn handed_starter(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<Option<(StarterStall, String)>, Error> {
        let head = self.store.snapshot(session_ref, |tx| {
            let sends = tx.live_sends_on(&session.lineage)?;
            Ok(self
                .starter_head_in(tx, session, &sends)?
                .map(|send| StarterStall {
                    send_id: send.send_id.clone(),
                    run_id: send.run_id.clone(),
                    delivery_id: send.delivery_id.clone(),
                }))
        })?;
        let Some(head) = head else { return Ok(None) };
        let Some(message) = self
            .receipts
            .record(&DeliveryId(head.delivery_id.clone()))?
            .filter(|receipt| {
                matches!(
                    receipt.state,
                    ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown
                )
            })
            .and_then(|receipt| receipt.host_metadata)
            .map(|ids| ids.message_id.0)
        else {
            return Ok(None);
        };
        Ok(Some((head, message)))
    }

    pub(super) async fn check_stalled_starter(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        session: &SessionRecord,
        native: &SessionId,
        state: host::HostState,
    ) -> Result<(), Error> {
        let current = self.handed_starter(session_ref, session)?;
        {
            let mut stalled = self.stalled_starters.lock().unwrap();
            if stalled
                .get(session_ref)
                .is_some_and(|earlier| current.as_ref().is_none_or(|(head, _)| earlier != head))
            {
                stalled.remove(session_ref);
            }
        }
        let Some((head, message)) = current else {
            return Ok(());
        };
        if state != host::HostState::Idle || self.delivery_offer_in_flight(&head.delivery_id) {
            return Ok(());
        }
        let adapter = self.host_for(session)?;
        let key = &session.key;
        let absent = self
            .session_io(session_ref, guard, async {
                // A handover can start a turn after the observation's idle read. Read
                // history on both sides of the queue check in case the prompt moved there.
                // Even these reads cannot prove that the host won't enqueue it later.
                matches!(
                    adapter.state(key, native).await,
                    Ok((host::HostState::Idle, _))
                ) && matches!(adapter.message(key, native, &message).await, Ok(None))
                    && matches!(
                        adapter
                            .holds_unstored(key, native, &head.delivery_id, &message)
                            .await,
                        Ok(false)
                    )
                    && matches!(adapter.message(key, native, &message).await, Ok(None))
            })
            .await?;
        if absent
            && self
                .handed_starter(session_ref, session)?
                .is_some_and(|(current, _)| current == head)
        {
            // The head is unchanged under the session guard. Only report the first
            // absence for this attempt; a later idle observation still checks again.
            self.stalled_starters.lock().unwrap().entry(session_ref.to_owned()).or_insert_with(|| {
                tracing::warn!(target: "runner", session = session_ref, send = %head.send_id, run = %head.run_id,
                    "held start missing from host history and queue blocks later starts");
                head
            });
        }
        Ok(())
    }

    pub(super) fn claim_delivery_offer(&self, id: &str) -> Option<DeliveryOffer<'_>> {
        self.delivery_offers
            .lock()
            .unwrap()
            .insert(id.to_owned())
            .then(|| DeliveryOffer {
                runner: self,
                id: id.to_owned(),
            })
    }

    pub(super) fn delivery_offer_in_flight(&self, id: &str) -> bool {
        self.delivery_offers.lock().unwrap().contains(id)
    }

    /// Claim the offer before releasing the session lock. A competing pass must not
    /// infer refusal from a missing receipt while the adapter is still accepting it.
    pub(super) async fn offer_delivery(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        session: &SessionRecord,
        send: &SendRecord,
        request: DeliveryRequest,
        offer: Offer,
    ) -> Result<Option<Result<Receipt, host::HandoverError>>, crate::Error> {
        if !self.starter_has_turn(session_ref, session, send)? {
            return Ok(None);
        }
        let Some(_flight) = self.claim_delivery_offer(&request.delivery_id.0) else {
            return Ok(None);
        };
        // Preflight can release the session lock too. Check what the ledger holds now,
        // not what the caller saw before preflight ran.
        if let Some(receipt) = self
            .receipts
            .record(&request.delivery_id)?
            .filter(|receipt| {
                matches!(offer, Offer::Unrecorded) || receipt.state != ReceiptState::Accepted
            })
        {
            return Ok(Some(Ok(receipt)));
        }
        if !self.selected_turn_ready(session_ref, send)? {
            return Ok(None);
        }
        if super::selected_turn::tagged(send) && request.model != send.model {
            return Ok(None);
        }
        let _move_activity = self
            .store
            .cuts
            .gate
            .enter(session_ref, crate::agent_data::freeze::Work::Write)?;
        self.session_io(
            session_ref,
            guard,
            self.host_for(session)?.hand_over(&session.key, request),
        )
        .await
        .map(Some)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OrderedSend {
    pub modes: Vec<Mode>,
    pub sender: String,
    pub dedupe_key: Option<String>,
    pub expires_at_ms: Option<u64>,
    pub landed_as: Option<Mode>,
    /// The send was moved from the queue into a running turn by a promotion request.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub promoted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pi_resume: Option<super::promote::PiResume>,
    /// The id of the plan template the send's text was rendered from. A host that
    /// stores template text in its own form (Pi stores it as an extension message)
    /// delivers it that way.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub template: Option<String>,
    /// Set once the send went out with a tool result: which result carried it and the
    /// exact bytes appended to it, replayed on every later request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_result: Option<super::tool_result::Landing>,
    /// Set while the send's text is in the answer of a tool call whose result the agent
    /// hasn't been seen to store (`answer_notes`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_answer: Option<super::answer_notes::InAnswer>,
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
    /// For a send that went out as a turn note (`landed_as: turn_system_cleared`, or
    /// `turn_system`): the auth plugin's report that it left the note out of a request,
    /// which ends the note. Kept beside the note's landing record, which never changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_note_skipped: Option<super::turn_notes::Skip>,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

pub(super) fn idle_start(sender: String) -> OrderedSend {
    OrderedSend {
        modes: vec![Mode::IdleStart],
        sender,
        dedupe_key: None,
        expires_at_ms: None,
        template: None,
        landed_as: None,
        promoted: false,
        pi_resume: None,
        tool_result: None,
        in_answer: None,
        staged: false,
        withdraw_requested: false,
        tool_result_passed: false,
        offered: false,
        proof_error: None,
        proof_id: String::new(),
        requeued: 0,
        turn_note_skipped: None,
    }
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

/// The delivery list an admitted send keeps: its own list, without `turn_system_cleared`
/// unless `describe` declares it. An undeclared mode is never chosen, so leaving it out
/// changes no delivery, only the ride forms the list later gives. It is left out because
/// a build before llm-runner 0.8.29 can't decode that name: one stored send naming it
/// would leave the whole session unreadable there. While `TURN_SYSTEM_CLEARED` is on,
/// OpenCode 2 and Pi declare it and keep it, so a build shipping it on may only roll back
/// to one with 0.8.29's decoders or later.
fn stored_modes(
    modes: Vec<Mode>,
    describe: &cortexkit_role_llm_runner::describe::RoleDescribe,
) -> Vec<Mode> {
    if Mode::TurnSystemCleared.is_declared_by(describe) {
        return modes;
    }
    modes
        .into_iter()
        .filter(|mode| *mode != Mode::TurnSystemCleared)
        .collect()
}

pub fn sender(binding: &Binding) -> Result<String, Refusal> {
    match binding.attested() {
        Some(Principal::Reserved { module_id }) => Ok(module_id.clone()),
        _ => Err(Refusal::not_owner(None)),
    }
}

pub(super) fn sender_for_plan<'a>(senders: &'a [PlanSender], caller: &'a str) -> &'a str {
    crate::module_identity::matching_module(
        caller,
        senders.iter().map(|sender| sender.module.as_str()),
    )
}

pub(super) fn sender_grant<'a>(senders: &'a [PlanSender], caller: &str) -> Option<&'a PlanSender> {
    let module = sender_for_plan(senders, caller);
    senders.iter().find(|sender| sender.module == module)
}

fn delivery_order(
    harness: &str,
    request: &SendRequest,
    selected: bool,
) -> Result<Option<DeliveryOrder>, Refusal> {
    if selected {
        return Ok(Some(DeliveryOrder::new(vec![Mode::IdleStart])));
    }
    // Validate list-only members against the caller's delivery list before supplying
    // an internal list. Pi's legacy queue still waits where Send now can move it.
    let order = DeliveryOrder::decode(request.delivery_order.as_deref(), &request.runner_params)
        .map_err(Refusal::invalid)?;
    if order.is_none()
        && harness == crate::runner::host::PI
        && request.delivery.unwrap_or(Delivery::Queue) == Delivery::Queue
    {
        return Ok(Some(DeliveryOrder::new(vec![Mode::IdleStart])));
    }
    Ok(order)
}

fn authorize_send(
    binding: &Binding,
    session: &SessionRecord,
    caller: &str,
    list: Option<&DeliveryOrder>,
    legacy: Delivery,
) -> Result<(), Refusal> {
    if session.owner.admits(binding) {
        return Ok(());
    }
    let who = sender_for_plan(&session.senders, caller);
    // Legacy interrupt has its own grant, not an empty delivery list.
    match list {
        Some(list) => order::admit(who, Some(""), &session.senders, &list.modes),
        None => order::admit_delivery(who, Some(""), &session.senders, legacy),
    }
    .map_err(|(_code, field)| {
        field
            .map(Refusal::invalid)
            .unwrap_or_else(|| Refusal::not_owner(Some(&session.owner)))
    })?;
    Ok(())
}

/// The plan members used to prepare an uncommitted send. A refresh can take effect
/// while the lock is released, including while the send applies a pending plan.
pub(super) struct PreparedPolicy {
    request: SendRequest,
    pub(super) selected: Option<super::selected_turn::Request>,
    senders: Shared<Vec<PlanSender>>,
    step_items: Vec<super::step_transform::StepItem>,
    hand_back_fields: Map<String, Value>,
    urgent: bool,
}

impl PreparedPolicy {
    pub(super) fn new(
        session: &SessionRecord,
        request: SendRequest,
        object: &Map<String, Value>,
        urgent: bool,
        selected: Option<super::selected_turn::Request>,
    ) -> Self {
        Self {
            request,
            selected,
            senders: session.senders.clone(),
            step_items: session.step_items.clone(),
            hand_back_fields: ["delivery", "notice", "speaks_for"]
                .into_iter()
                .filter_map(|key| object.get(key).map(|value| (key.to_owned(), value.clone())))
                .collect(),
            urgent,
        }
    }

    /// Whether the caller sent a delivery list of its own.
    pub(super) fn names_an_order(&self) -> bool {
        self.request.delivery_order.is_some()
    }

    pub(super) fn check_current(
        &self,
        binding: &Binding,
        session: &SessionRecord,
    ) -> Result<(), Refusal> {
        let caller = sender(binding)?;
        let list = delivery_order(binding.harness(), &self.request, self.selected.is_some())?;
        authorize_send(
            binding,
            session,
            &caller,
            list.as_ref(),
            self.request.delivery.unwrap_or(Delivery::Queue),
        )?;

        fn template<'a>(
            senders: &'a [PlanSender],
            caller: &str,
            id: &str,
        ) -> Option<&'a order::Template> {
            sender_grant(senders, caller)?
                .templates
                .iter()
                .find(|template| template.id == id)
        }
        let template_changed = list
            .as_ref()
            .and_then(|list| list.template.as_ref())
            .is_some_and(|used| {
                template(&self.senders, &caller, &used.id)
                    != template(&session.senders, &caller, &used.id)
            });
        let groups = super::groups_for_harness(binding.harness());
        let person_steer_changed =
            person_steer(binding, &self.senders, &self.hand_back_fields, groups)
                != person_steer(binding, &session.senders, &self.hand_back_fields, groups);
        let urgent_changed = self.urgent
            && !matches!(
                notice_yield(
                    binding,
                    &self.request,
                    &session.senders,
                    session.launch.scope.as_ref().map(|scope| &scope.owner),
                ),
                Ok(true)
            );
        if template_changed
            || session.step_items != self.step_items
            || person_steer_changed
            || urgent_changed
        {
            return Err(Refusal::transient(
                "the plan changed how the send is prepared; retry",
            ));
        }
        Ok(())
    }
}

/// The send in `object`. `media_only_send` is whether the session's runner declares
/// `media_only_send`, which lets a send carry uploads and no prompt.
pub(super) fn request(
    object: &Map<String, Value>,
    media_only_send: bool,
) -> Result<SendRequest, Refusal> {
    if object.get("delivery").and_then(Value::as_str) == Some(super::selected_turn::MODE) {
        return Err(Refusal::invalid("delivery"));
    }
    // Decode delivery separately so even a malformed list gets its own field name.
    let mut base = object.clone();
    base.remove("delivery");
    // `session_class` too: a malformed label is refused naming `session_class`, not the
    // whole send. This runner doesn't declare the `session_class` group, so a
    // well-formed label is accepted and then ignored: nothing stores, freezes or checks
    // it against an earlier send's (llm-runner 0.8.38).
    if let Some(label) = base.remove("session_class") {
        let valid = label.as_str().is_some_and(|label| {
            SendRequest::new("", "")
                .with_session_class(label)
                .check_session_class(false, None)
                .is_ok()
        });
        if !valid {
            return Err(Refusal::invalid("session_class"));
        }
    }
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

/// Decode the ordinary fields of a guarded retry with the standard send-request decoder.
/// The caller checks the tag and guarded fields separately, then authorizes idle_start.
pub(super) fn selected_request(
    object: &Map<String, Value>,
    media_only_send: bool,
) -> Result<SendRequest, Refusal> {
    let mut ordinary = object.clone();
    ordinary.remove("delivery");
    ordinary.remove(super::selected_turn::REPLACES);
    ordinary.remove(super::cache_policy::FIELD);
    request(&ordinary, media_only_send)
}

/// The numbers a session's next model request shows its parts under, by message id and
/// part id.
pub(crate) trait PartNumbers: Send + Sync {
    fn number_of(&self, mid: &str, part: &str) -> Option<u64>;
}

/// Check the template, digest and slot values before reading the host's part numbers.
/// The text produced here is only a validation result; template sends render again
/// with the actual numbers before their prompt can be used.
pub(super) struct UncheckedPartNumbers;

impl PartNumbers for UncheckedPartNumbers {
    fn number_of(&self, _mid: &str, _part: &str) -> Option<u64> {
        Some(1)
    }
}

/// The text a send hands to its host, as far as it is known without asking the host or a
/// provider: `None` for a template that can't be rendered so, such as one that shows a part's
/// number. A plan's `pre_user` hooks can still change it.
pub(super) fn text_without_host(
    binding: &Binding,
    session: &SessionRecord,
    request: &SendRequest,
) -> Result<Option<String>, Refusal> {
    let list = delivery_order(binding.harness(), request, false)?;
    let Some(used) = list.and_then(|list| list.template) else {
        return Ok(Some(request.prompt_text().to_owned()));
    };
    let caller = sender(binding)?;
    let templates = sender_grant(&session.senders, &caller).map(|sender| &sender.templates);
    Ok(templates.and_then(|templates| order::render(templates, &used, |_| None).ok()))
}

/// `numbering` answers the tag numbers the session's next model request shows; it is
/// asked only when the send uses a template. The send is checked against the groups and
/// delivery modes of its session's harness, `describe` naming those modes
/// ([`Runner::delivery_describe`]). Answers the send's text, its legacy delivery,
/// its ordered delivery if it has one, and whether it is a marked sender's urgent message
/// that hands back the session's waiting calls (llm-runner `notice_yield`).
pub(super) fn prepare(
    binding: &Binding,
    session: Option<&SessionRecord>,
    request: &SendRequest,
    describe: &cortexkit_role_llm_runner::describe::RoleDescribe,
    selected: bool,
    numbering: impl FnOnce() -> Result<Option<Arc<dyn PartNumbers>>, Refusal>,
) -> Result<(String, String, Option<OrderedSend>, bool), Refusal> {
    let groups = super::groups_for_harness(binding.harness());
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
    // The scope owner of the session, or of the session this send creates, can grant
    // `yields` to any sender. The contract crate checks the plan and the route's attested
    // sender before anything is written.
    let scope_owner = match session {
        Some(session) => session.launch.scope.as_ref().map(|scope| &scope.owner),
        None => binding.stamp.as_ref().map(|stamp| &stamp.owner),
    };
    let urgent = notice_yield(binding, request, &plan_senders, scope_owner)?;
    let list = delivery_order(binding.harness(), request, selected)?;
    if let Some(session) = session {
        authorize_send(
            binding,
            session,
            &caller,
            list.as_ref(),
            request.delivery.unwrap_or(Delivery::Queue),
        )?;
    }
    let text = match list.as_ref().and_then(|o| o.template.as_ref()) {
        Some(use_) => {
            let templates = sender_grant(&plan_senders, &caller)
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
        check_declared(&modes, describe)?;
        let mut ordered = idle_start(caller);
        ordered.modes = stored_modes(modes, describe);
        ordered.dedupe_key = dedupe_key;
        ordered.expires_at_ms = expires_at_ms;
        ordered.template = template.map(|template| template.id);
        Some(ordered)
    } else {
        None
    };
    let legacy = if selected {
        super::selected_turn::MODE
    } else {
        match request.delivery.unwrap_or(Delivery::Queue) {
            Delivery::Queue => "queue",
            Delivery::Steer => "steer",
            Delivery::Interrupt => "interrupt",
        }
    };
    Ok((text, legacy.into(), ordered, urgent))
}

/// The module a principal names, if it names one. A scope owned by anything else has no
/// sender entry of its own in a plan.
fn module_of(principal: &Principal) -> Option<&str> {
    match principal {
        Principal::Reserved { module_id } => Some(module_id.as_str()),
        _ => None,
    }
}

/// Whether `request`, from the caller `binding` attests, is an urgent message
/// (llm-runner `notice_yield`), by the contract crate's own check: `yield: true`
/// is taken only on a runner declaring the group, from a sender that `senders` (the
/// session's plan senders) marks `yields`, steering first. A plan the send carries may
/// mark any sender if the session has a scope owner. Invalid marks are refused by field.
fn notice_yield(
    binding: &Binding,
    request: &SendRequest,
    senders: &[PlanSender],
    scope_owner: Option<&Principal>,
) -> Result<bool, Refusal> {
    // Normalize only disposable check inputs: persisted senders and send ids keep the
    // attested spelling. Select the caller's exact grant before aliases are collapsed.
    let caller = sender(binding)?;
    let grant = sender_for_plan(senders, &caller);
    let mut checked_senders = senders.to_vec();
    checked_senders.retain(|sender| {
        !crate::module_identity::same_module(&sender.module, &caller) || sender.module == grant
    });
    for sender in &mut checked_senders {
        sender.module = crate::module_identity::canonical_for_check(&sender.module).into();
    }
    let mut checked_request = request.clone();
    if let Some(plan) = checked_request.plan.as_mut() {
        crate::module_identity::sender_plan_for_check(plan);
    }
    checked_request
        .check_notice_yield(
            super::groups_for_harness(binding.harness()),
            scope_owner
                .and_then(module_of)
                .map(crate::module_identity::canonical_for_check),
            crate::module_identity::canonical_for_check(&caller),
            &checked_senders,
        )
        .map_err(Refusal::invalid)
}

/// The check [`prepare`] makes of a send's `yield` and its plan's `yields` marks, also
/// made before dispatch waits for host recovery. Refused yield marks must leave
/// the session unchanged.
/// `admission` is the session's admission record, absent before the session exists. A
/// send whose other members don't decode is left to the later checks, which name them.
pub(super) fn check_notice_yield(
    binding: &Binding,
    object: &Map<String, Value>,
    admission: Option<&super::store::Admission>,
) -> Result<(), Refusal> {
    let groups = super::groups_for_harness(binding.harness());
    if sender(binding).is_err() {
        return Ok(());
    }
    let mut object = object.clone();
    object.remove(super::cache_policy::FIELD);
    let Ok(request) = request(&object, groups.contains(&groups::MEDIA_ONLY_SEND)) else {
        return Ok(());
    };
    match admission {
        Some(admission) => notice_yield(
            binding,
            &request,
            &admission.senders,
            admission.scope.as_ref().map(|scope| &scope.owner),
        ),
        None => {
            let Ok(senders) = request
                .plan
                .as_ref()
                .map(|plan| validate_senders(plan, groups))
                .transpose()
            else {
                return Ok(());
            };
            notice_yield(
                binding,
                &request,
                &senders.unwrap_or_default(),
                binding.stamp.as_ref().map(|stamp| &stamp.owner),
            )
        }
    }
    .map(|_| ())
}

/// Check that a `yields` mark (llm-runner `notice_yield`) has a scope owner to grant it.
/// Without a scope owner or without the group, refuse even `false` by its field name
/// (`plan.senders[i].yields`). Called before a plan is fetched from providers or stored.
pub fn check_yields_owner(
    plan: &Map<String, Value>,
    groups: &[&str],
    scope_owner: Option<&Principal>,
) -> Result<(), Refusal> {
    let mut checked_plan = plan.clone();
    crate::module_identity::sender_plan_for_check(&mut checked_plan);
    cortexkit_role_llm_runner::call_yield::check_plan_for_owner(
        &checked_plan,
        groups,
        scope_owner
            .and_then(module_of)
            .map(crate::module_identity::canonical_for_check),
    )
    .map_err(Refusal::invalid)
}

/// The first mode of the send's list possible at this boundary, among the modes
/// `describe` declares. `tool_due` says a tool result is about to be sent for the first
/// time; `turn_note` says the model request sending it could carry the send as a turn
/// note (`turn_notes`), under whichever name `describe` declares for notes
/// (`turn_system`, or `turn_system_cleared`). Both of those land at the model request
/// that sends the result, never here.
pub fn choose(
    ordered: &OrderedSend,
    busy: bool,
    tool_due: bool,
    turn_note: bool,
    describe: &cortexkit_role_llm_runner::describe::RoleDescribe,
) -> Option<Mode> {
    let mut boundary = if busy {
        Boundary::default().with_run_in_progress()
    } else {
        Boundary::default().with_idle()
    };
    if tool_due {
        boundary = boundary.with_tool_result();
    }
    if tool_due && turn_note {
        boundary = turn_note_boundary(boundary);
    }
    order::choose(&declared_modes(&ordered.modes, describe), &boundary)
}

/// `boundary` where a send may go out as a turn note: under either name, since a
/// runner declares only one of them and an undeclared mode is never chosen.
pub(super) fn turn_note_boundary(boundary: Boundary) -> Boundary {
    boundary.with_turn_system().with_turn_system_cleared()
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

pub fn validate_senders(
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
    // The `yields` mark lets a sender's urgent messages hand them back too. It belongs
    // to `notice_yield` and requires a scope owner, checked by [`check_yields_owner`].
    cortexkit_role_llm_runner::call_yield::check_plan(plan, groups).map_err(Refusal::invalid)?;
    // A plan may name senders only on a runner that declares `delivery_order`.
    order::check_plan(plan, groups).map_err(Refusal::invalid)?;
    // Before the ordinary check, so a refusal names the particular `succeeds` member.
    cortexkit_role_llm_runner::sender_succession::check_plan(plan, groups)
        .map_err(Refusal::invalid)?;
    order::plan_senders(plan).map_err(Refusal::invalid)
}

/// For a send that follows up on `session`, the host session whose waiting calls the send
/// hands back, if it does, and the reason the providers are given: `urgent_notice` for the
/// marked sender's urgent message (`urgent`, as [`prepare`] admitted it: llm-runner
/// `notice_yield`), else `person_message` for the person's own steer ([`person_steer`]).
/// Either asks through the same hand-back. The record is taken and given back by value so
/// that the async send path calling this never borrows it: an async function keeps a local
/// it once borrowed in its state across every later `.await`, even after the local is
/// moved, and a session record is large. Borrowed there, it grew the send's state enough
/// to overflow a debug build's 2 MiB stack on a real Pi test.
pub(super) fn hand_back_target(
    binding: &Binding,
    session: SessionRecord,
    object: &Map<String, Value>,
    groups: &[&str],
    urgent: bool,
) -> (SessionRecord, Option<(String, &'static str)>) {
    let reason = if urgent {
        Some(crate::native_tools::URGENT_NOTICE)
    } else {
        person_steer(binding, &session.senders, object, groups)
            .then_some(crate::native_tools::PERSON_MESSAGE)
    };
    let target = reason.and_then(|reason| {
        session
            .host
            .as_ref()
            .map(|host| (host.id.0.clone(), reason))
    });
    (session, target)
}

/// Whether the send in `object`, from the caller `binding` attests, is the person's own
/// steer (llm-runner `call_yield`): the runner declares `call_yield` (`groups`), the
/// sender is one the session's plan (`senders`) marks `person`, the send carries neither
/// the `notice` mark nor words spoken for an agent, and it steers first (legacy
/// `"steer"`, or a list starting with it). Only such a send asks the session's waiting
/// calls to hand back; a peer's message, a notice or a queued message never does.
pub fn person_steer(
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
        sender_for_plan(senders, &sender),
        object.get("delivery").unwrap_or(&Value::Null),
        object.get("notice") == Some(&Value::Bool(true)),
        object
            .get("speaks_for")
            .is_some_and(|marks| !marks.is_null()),
    )
}

#[cfg(test)]
mod legacy_queue_tests {
    use super::*;

    #[test]
    fn pi_legacy_queue_uses_the_idle_start_queue() {
        legacy_queue_uses_the_idle_start_queue(crate::runner::host::PI);
    }

    fn legacy_queue_uses_the_idle_start_queue(harness: &str) {
        let mut binding = super::super::stand_in::binding_as("prefrontal-core");
        binding.identity = BindIdentity::new(harness, "s1");
        for delivery in [None, Some(json!("queue"))] {
            let mut body = json!({"send_id": "queued", "prompt": "same words"});
            if let Some(delivery) = delivery {
                body["delivery"] = delivery;
            }
            let request = request(body.as_object().unwrap(), false).unwrap();
            let (text, legacy, ordered, _) = prepare(
                &binding,
                None,
                &request,
                &super::super::describe_pi_contract(false, false),
                false,
                || Ok(None),
            )
            .unwrap();
            assert_eq!(text, "same words");
            assert_eq!(legacy, "queue");
            assert_eq!(ordered.unwrap().modes, [Mode::IdleStart]);
        }
    }
}

#[cfg(test)]
mod prefrontal_alias_tests {
    use super::*;

    #[test]
    fn prefrontal_notice_yield_uses_exact_grant_then_alias_without_rewriting() {
        for (caller, alias) in [
            ("prefrontal", "prefrontal-core"),
            ("prefrontal-core", "prefrontal"),
        ] {
            let binding = super::super::stand_in::binding_as(caller);
            let owner = Principal::Reserved {
                module_id: alias.into(),
            };
            let request: SendRequest = serde_json::from_value(json!({
                "send_id": "urgent", "prompt": "hi", "delivery": ["steer"], "yield": true
            }))
            .unwrap();
            let grant = PlanSender::new(alias).with_yields();
            assert!(notice_yield(
                &binding,
                &request,
                std::slice::from_ref(&grant),
                Some(&owner)
            )
            .unwrap());
            assert_eq!(grant.module, alias);
            let both = [grant, PlanSender::new(caller)];
            assert!(notice_yield(&binding, &request, &both, Some(&owner)).is_err());
            assert!(
                notice_yield(&binding, &request, &[PlanSender::new(caller)], Some(&owner)).is_err()
            );
            assert!(notice_yield(
                &super::super::stand_in::binding_as("other"),
                &request,
                &[PlanSender::new(alias).with_yields()],
                Some(&owner)
            )
            .is_err());
        }
    }
}
