//! `session.send` (admission and the three delivery modes), `session.adopt`,
//! `session.retract` and `run.cancel`.
use super::record_patch::RecordPatch;
use super::*;

#[cfg(any(test, feature = "test-seams"))]
tokio::task_local! {
    pub static SEND_RECORDED_BARRIER:
        std::cell::RefCell<Option<tokio::sync::oneshot::Sender<()>>>;
}
use crate::management::{Bootstrap, OpenModel, SessionScope};
use cortexkit_role_llm_runner::{
    adopt::{check_drift, AdoptReply, AdoptRequest},
    describe::Retention,
    retract::RetractRequest,
    run::RunCancelRequest,
    send::{delivered_as, SendReply},
};
use cortexkit_role_tool_provider::catalog::composition_digest;
use sha2::{Digest, Sha256};
use std::{future::Future, pin::Pin};
use thalamus_harness::{
    contract::{DeliveryClass, DeliveryId, DeliveryOrigin, NativeSessionId, SessionId},
    ledger::{DeliveryCaller, DeliveryRequest, HoldLimit, ReceiptState, RunModel},
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InterruptTarget {
    run_id: String,
    native_session: SessionId,
    generation: thalamus_harness::process_identity::ProcessIdentity,
}

pub(super) fn retract_submission(
    tx: &store::Tx<'_>,
    params: &Value,
) -> rusqlite::Result<Option<SendRecord>> {
    match params.get("submission_id").and_then(Value::as_str) {
        Some(id) => tx.send(id),
        None => Ok(None),
    }
}

pub(super) fn is_retract_sender(binding: &Binding, lineage: &str, send: &SendRecord) -> bool {
    send.lineage == lineage
        && matches!(binding.attested(), Some(Principal::Reserved { module_id })
            if send.sender.as_ref() == Some(module_id))
}

struct SendRunBoundary {
    active: Option<RunRecord>,
    drain: Option<super::host_drain::Phase>,
    idle: bool,
}

#[derive(PartialEq)]
struct AttachmentTarget {
    host: Option<SessionId>,
    joined: Option<String>,
    model: Option<OpenModel>,
}

/// Where a delivery's send stands with the run it names ([`Runner::delivery_place`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeliveryPlace {
    /// It starts the run, which hasn't started.
    StartsRun,
    /// It joins a run another send started, which hasn't ended.
    JoinsRun,
    /// The run it was sent for has ended.
    RunEnded,
}

fn may_join(
    active: Option<&RunRecord>,
    delivery: &str,
    ordered: Option<&delivery::OrderedSend>,
) -> bool {
    active.is_some()
        && ordered.map_or(delivery == "steer", |order| {
            order
                .modes
                .contains(&cortexkit_role_llm_runner::delivery_order::Mode::Steer)
        })
}

fn starting_model(session: &SessionRecord, named: Option<&RunModel>) -> Option<RunModel> {
    named.cloned().or_else(|| {
        session
            .head_selection
            .current
            .as_ref()
            .map(super::head_selection::Choice::run_model)
    })
}

pub(super) fn can_start_run(ordered: Option<&delivery::OrderedSend>) -> bool {
    ordered.is_none_or(|order| {
        order
            .modes
            .contains(&cortexkit_role_llm_runner::delivery_order::Mode::IdleStart)
    })
}

fn has_recorded_model(session: &SessionRecord) -> bool {
    session.head_selection.current.is_some()
        || session.head_selection.asked.is_some()
        || session.launch.model.is_some()
        || session.host_model.is_some()
}

fn attachment_target(
    session: &SessionRecord,
    joined: Option<&RunRecord>,
    starting: Option<&RunModel>,
) -> AttachmentTarget {
    let model = joined.map_or(starting, |run| run.model.as_ref());
    AttachmentTarget {
        host: session.host.as_ref().map(|host| host.id.clone()),
        joined: joined.map(|run| run.run_id.clone()),
        model: model
            .map(|model| OpenModel {
                provider: model.provider.clone(),
                id: model.model.clone(),
            })
            .or_else(|| session.host_model.clone()),
    }
}

/// Per-send members this runner cannot honour yet. Each is refused
/// `invalid_params` naming it, before anything is written, so the owner strips it by
/// capability rather than have it silently ignored. `tools`, `generation` and
/// `stop_when` are decoded by [`super::run_params`] instead, and `cache` is taken while the
/// runner declares `cache_policy` for the session's host ([`super::cache_policy`]).
pub(crate) const REFUSED_FIELDS: &[&str] = &[
    "budget",
    "tool_choice",
    "finalize_at_tool_calls",
    "finalize_text",
    "keep_warm",
    "cache",
    "prompt_blocks",
    "one_shot",
    "auth",
    "on_restart",
    "context_management",
];
/// Every member a send may carry: the contract's own request fields (the caller's
/// routing decision, `route_decision_id`, among them), then the runner params this
/// runner declares a group for (`model`, `template`, `expires_at_ms` and `dedupe_key`
/// for ordered sends, `client_message_id`, `structured_output`, `directives`, and the
/// run limits), then [`FROZEN_FIELDS`]. Any other member is refused naming it, before
/// anything is written, rather than ignored.
const ACCEPTED_FIELDS: &[&str] = &[
    "send_id",
    "prompt",
    "content",
    "delivery",
    "delivery_order",
    "plan",
    "retention",
    "retention_policy",
    "route_decision_id",
    "service_tier",
    "model",
    "template",
    "expires_at_ms",
    "dedupe_key",
    "client_message_id",
    "structured_output",
    "directives",
    "tools",
    "generation",
    "stop_when",
    // A storage label this runner, which doesn't declare `session_class`, accepts when
    // well-formed and ignores (`delivery::request` refuses a malformed one).
    "session_class",
    // A planless session's cache policy, on a runner declaring `cache_policy`; otherwise
    // refused with [`REFUSED_FIELDS`] first.
    "cache",
    // Display marks, refused by `message_marks` unless the runner declares the group.
    "speaks_for",
    "notice",
    // A sender's urgent hand-back, refused by `delivery::prepare` unless the runner
    // declares `notice_yield` and the sender and delivery qualify.
    "yield",
    // A notice's keep mark, refused by `message_marks` unless the runner declares
    // `notice_keep`.
    "keep",
];
/// Members frozen at admission that a later send must repeat exactly or omit.
const FROZEN_FIELDS: &[&str] = &[
    "model",
    "system",
    "agent",
    "permissions",
    "disabled_builtins",
];
type AdmissionCatalogs = (
    super::output_refs::Catalog,
    Vec<super::tool_discovery::Catalog>,
);
/// How long a queued send may wait behind a running turn before the host gives it up:
/// 7 days. A queued send is meant to wait for the turn to end, and a turn can run for
/// hours, so the limit sits far beyond any real turn instead of a few minutes.
const QUEUE_HOLD_MS: u64 = 7 * 24 * 60 * 60 * 1000;
/// How long a send of an ordered steer chosen for a running turn waits for the steer's
/// row to be written to the host before it answers.
const STEER_ROW_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// Let a test replace a failed host before observation schedules the retry. Sessions
/// have separate pauses so tests running alongside cannot release each other's work.
#[cfg(any(test, feature = "test-seams"))]
pub static ACCEPTED_OBSERVATION_PAUSES: std::sync::Mutex<
    BTreeMap<String, Arc<super::host::AdmissionPause>>,
> = std::sync::Mutex::new(BTreeMap::new());

#[cfg(any(test, feature = "test-seams"))]
thread_local! {
    // Each current-thread test observes only its own send reaching the steer-row wait.
    static STEER_ROW_WAIT_ENTERED: std::cell::RefCell<Option<tokio::sync::oneshot::Sender<()>>> = const { std::cell::RefCell::new(None) };
}

/// The canonical (JCS) digest of one send member, named `name`. Members are plain JSON
/// from the wire, so canonicalizing them does not fail in practice. If it ever does, the
/// send is refused naming the member: replays are matched by these digests, and hashing
/// some members another way would let one send take two identities.
fn digest(name: &str, value: &Value) -> Result<String, Refusal> {
    composition_digest(value).map_err(|_| Refusal::invalid(name.to_owned()))
}

/// The providers of a plan's tools as a host that installs them itself
/// (`reinstalls_in_place`) runs them: the module calls each tool on the provider whose
/// catalog answered it, so `tools`, each provider's names as the plan's fetch answered
/// them, are the session's registrations.
pub(super) fn in_place_registrations(
    tools: &[(String, Vec<String>)],
    selections: &[crate::native_tools::Selection],
) -> Vec<crate::native_tools::Registration> {
    tools
        .iter()
        .map(|(provider, names)| crate::native_tools::Registration {
            module_id: provider.clone(),
            preset: selections
                .iter()
                .find(|selection| &selection.module_id == provider)
                .and_then(|selection| selection.preset.clone()),
            names: names.clone(),
            dropped: Vec::new(),
        })
        .collect()
}

/// The send's optional `client_message_id`, checked against the contract's grammar: 1 to
/// 64 characters of `[A-Za-z0-9_-]`. An invalid value refuses the send naming the member.
pub(super) fn client_message_id(object: &Map<String, Value>) -> Result<Option<String>, Refusal> {
    use cortexkit_role_llm_runner::send::CLIENT_MESSAGE_ID_FIELD;
    let mut request = cortexkit_role_llm_runner::send::SendRequest::new("", "");
    if let Some(value) = object.get(CLIENT_MESSAGE_ID_FIELD).filter(|v| !v.is_null()) {
        request
            .runner_params
            .insert(CLIENT_MESSAGE_ID_FIELD.to_owned(), value.clone());
    }
    request
        .client_message_id(&[groups::CLIENT_MESSAGE_ID])
        .map(|id| id.map(str::to_owned))
        .map_err(Refusal::invalid)
}

/// The refusal of a send carrying no `send_id`, since this runner admits no unkeyed send.
/// From anyone but the session's owner it is `scope_owner_mismatch`, the refusal
/// llm-runner §9 names for a runner that doesn't admit unkeyed non-owner sends; the
/// owner's send without its key is malformed, refused naming `send_id`. Before the session
/// exists, the owner is the caller the creating send would make its owner: an attested
/// caller on a route acting for no flow or run, under its own scope or none.
fn unkeyed(binding: &Binding, session: Option<&SessionRecord>) -> Refusal {
    let owner = match session {
        Some(session) => session.owner.admits(binding),
        None => {
            binding.attested().is_some()
                && !binding.carried_by_flow_or_run()
                && binding.stamp.as_ref().is_none_or(|stamp| {
                    binding.principal.as_ref().is_some_and(|principal| {
                        crate::module_identity::same_principal(principal, &stamp.owner)
                    })
                })
        }
    };
    if owner {
        Refusal::invalid("send_id")
    } else {
        Refusal::not_owner(session.map(|session| &session.owner))
    }
}

/// The send's display marks (llm-runner `message_marks`): whose words it carries
/// (`speaks_for`) or that it is an automatic message (`notice`). Both are refused, naming
/// the member, unless the session's runner declares the group, and `speaks_for` only from
/// the owner of the route's scope. Under `notice_with_speaks_for` a send may carry both
/// marks at once (an agent's words relayed as an automatic message) and name the agent
/// (`speaks_for.name`, for display only); without that group both marks together are
/// refused naming `notice`, as before, and a name naming `speaks_for.name`. The name is
/// stored with the mark and is part of the send's retry identity, as the whole
/// `speaks_for` member is. A notice's `keep` mark
/// (llm-runner `notice_keep`: the notice carries the person's own words, so compaction
/// never drops it on its own) is admitted only on a runner declaring that group, only
/// beside `notice: true`, only from the owner of the route's scope, and never on a send
/// whose delivery list names `tool_result`: a ride belongs to a tool part, and keeping it
/// would pin that tool's output too. The sender and the scope owner are the ones the
/// daemon attested on the route, never a request field. Nothing is written here, so a
/// refusal leaves no trace.
pub fn message_marks(
    binding: &Binding,
    groups: &[&str],
    object: &Map<String, Value>,
) -> Result<cortexkit_role_llm_runner::message_marks::MessageMarks, Refusal> {
    let mut request = cortexkit_role_llm_runner::send::SendRequest::new("", "");
    for name in ["speaks_for", "notice", "keep"] {
        if let Some(value) = object.get(name) {
            request.runner_params.insert(name.to_owned(), value.clone());
        }
    }
    // Only whether the list names `tool_result` matters to the keep check. A list that
    // doesn't decode is left out here: the send's own decoding refuses it naming
    // `delivery`, as it refuses the legacy string `"tool_result"`, which is no mode.
    if let Some(modes) = object.get("delivery").filter(|value| value.is_array()) {
        request.delivery_order = serde_json::from_value(modes.clone()).ok();
    }
    fn module(principal: &Principal) -> Option<&str> {
        match principal {
            Principal::Reserved { module_id } => Some(module_id.as_str()),
            _ => None,
        }
    }
    let sender = binding.attested().and_then(module).unwrap_or_default();
    let scope_owner = binding
        .stamp
        .as_ref()
        .and_then(|stamp| module(&stamp.owner));
    let scope_owner = scope_owner.map(|owner| {
        if crate::module_identity::same_module(owner, sender) {
            sender
        } else {
            owner
        }
    });
    let mut marks = request
        .message_marks_with_notice_speaks_for(
            groups.contains(&groups::MESSAGE_MARKS),
            groups.contains(&groups::NOTICE_WITH_SPEAKS_FOR),
            scope_owner,
            sender,
        )
        .map_err(Refusal::invalid)?;
    marks.keep = request
        .check_notice_keep(groups.contains(&groups::NOTICE_KEEP), scope_owner, sender)
        .map_err(Refusal::invalid)?;
    Ok(marks)
}

/// Prefrontal's other name, for a caller under one of its two.
fn other_spelling(caller: &str) -> Option<&'static str> {
    let ids = crate::module_identity::PREFRONTAL_IDS;
    ids.contains(&caller)
        .then(|| ids.into_iter().find(|id| *id != caller))
        .flatten()
}

/// The members that make a send's text. The rest of a request can differ when an app repeats a
/// message: a file has another reference on another runner.
const TEXT_FIELDS: [&str; 2] = ["prompt", "template"];

/// A delivery's deadline is not part of a send's identity (llm-runner 0.7.42): a retry
/// that computed a later deadline still matches, and keeps the one first accepted.
const DEADLINE_FIELD: &str = "expires_at_ms";

/// The digest of every member that makes up a send's identity. `delivery` is part of it,
/// with an absent value meaning `queue`.
pub(super) fn field_digests(
    object: &Map<String, Value>,
) -> Result<BTreeMap<String, String>, Refusal> {
    let mut fields = BTreeMap::new();
    for (name, value) in object.iter().filter(|(k, v)| {
        // A `session_class` label is ignored by this runner, which doesn't declare its
        // group, so it is no part of the send's identity: a retry with another label is
        // the same send, and nothing of the label is stored.
        !matches!(k.as_str(), "send_id" | "session_class" | DEADLINE_FIELD) && !v.is_null()
    }) {
        fields.insert(name.clone(), digest(name, value)?);
    }
    if !fields.contains_key("delivery") {
        fields.insert("delivery".into(), digest("delivery", &json!("queue"))?);
    }
    Ok(fields)
}

/// The first member, by name, whose digest differs between two sends. A `notice` or
/// `keep` mark that is `false` is the same send as one without it (llm-runner
/// `message_marks`, `notice_keep`), so a retry that flips between the two replays.
/// Records hold such a mark's digest as it was sent, so it is set aside here, on both
/// sides, never left out of what is stored: a record kept before this rule still
/// matches its exact retry.
pub(super) fn reused_field(
    old: &BTreeMap<String, String>,
    new: &BTreeMap<String, String>,
) -> Option<String> {
    let unset = composition_digest(&Value::Bool(false)).ok();
    let member = |fields: &BTreeMap<String, String>, name: &str| -> Option<String> {
        fields
            .get(name)
            .filter(|digest| {
                !(matches!(name, "notice" | "keep") && Some(*digest) == unset.as_ref())
            })
            .cloned()
    };
    // Records stored before deadlines left the comparison still hold one.
    old.keys()
        .chain(new.keys())
        .filter(|k| k.as_str() != DEADLINE_FIELD)
        .filter(|k| member(old, k) != member(new, k))
        .min()
        .cloned()
}

pub fn short(text: &str) -> String {
    format!("{:x}", Sha256::digest(text.as_bytes()))[..24].to_owned()
}

/// Return an ordered steer that was chosen for a run, but whose row never reached the
/// host, to the queue: the next boundary chooses its mode again. It gets back the run
/// id it was accepted with, and a fresh delivery id, so the host reserves new native
/// ids for it then: ids reserved now would sort its row before that later run's input.
/// The caller retires the old delivery's receipt and copies its uploads.
pub(super) fn requeue_ordered_steer(send: &mut SendRecord, session_ref: &str) {
    let order = send.ordered.as_mut().expect("an ordered send");
    order.landed_as = None;
    order.promoted = false;
    order.staged = false;
    order.offered = false;
    order.requeued += 1;
    send.delivery.clear();
    send.run_id = format!(
        "run_{}",
        short(&format!("{session_ref}:{}:{}", send.lineage, send.send_id))
    );
    let stem = send
        .delivery_id
        .strip_suffix(":join")
        .or_else(|| send.delivery_id.strip_suffix(":start"))
        .unwrap_or(&send.delivery_id);
    let stem = stem
        .rsplit_once(":r")
        .filter(|(_, count)| count.parse::<u32>().is_ok())
        .map_or(stem, |(stem, _)| stem);
    send.delivery_id = format!("{stem}:r{}:start", order.requeued);
}

const ABORTED_START_SUFFIX: &str = ":again:start";

pub(super) fn replays_aborted_start(send: &SendRecord) -> bool {
    send.redelivered && send.delivery_id.ends_with(ABORTED_START_SUFFIX)
}

/// Make `send`, whose run its host stopped at the start before any model request reached
/// the provider (`Host::redelivers_aborted_start`), the start of a new run: it gets a new
/// run id and a fresh delivery id, so the host takes it as a prompt of its own, and its
/// delivery status starts over, following the new delivery's landing. Answers the delivery
/// id it had, whose uploads go with it. `prompt` is its text, which the earlier delivery's
/// receipt holds.
pub fn redeliver_aborted(send: &mut SendRecord, session_ref: &str, prompt: String) -> String {
    let earlier = send.delivery_id.clone();
    let stem = earlier
        .strip_suffix(":join")
        .or_else(|| earlier.strip_suffix(":start"))
        .unwrap_or(&earlier);
    // A send goes again only once, so these name the one new delivery and run.
    send.delivery_id = format!("{stem}{ABORTED_START_SUFFIX}");
    send.run_id = format!(
        "run_{}",
        short(&format!(
            "{session_ref}:{}:{}:again",
            send.lineage, send.send_id
        ))
    );
    send.delivered = None;
    send.prompt = Some(prompt);
    send.redelivered = true;
    // It starts the new run, whatever joined the old one.
    if send.delivery == "steer" {
        send.delivery = "queue".into();
    }
    earlier
}

/// Give `send`, a send starting its own run whose last delivery provably never reached its
/// host, a new delivery id for its next hand-over, with `prompt`, its text, kept on the
/// send until the ledger holds it again. Its run stays as it is, still pending. Answers
/// the delivery id it had, whose uploads go with it. Each hand-over gets an id of its own,
/// so the ledger's record of every earlier one stays as it was.
pub(super) fn hand_over_again(send: &mut SendRecord, prompt: String) -> String {
    let earlier = send.delivery_id.clone();
    let stem = earlier.strip_suffix(":start").unwrap_or(&earlier);
    let stem = match stem.rsplit_once(":again") {
        Some((base, "")) => format!("{base}:again2"),
        Some((base, number)) => match number.parse::<u64>() {
            Ok(number) => format!("{base}:again{}", number + 1),
            Err(_) => format!("{stem}:again"),
        },
        None => format!("{stem}:again"),
    };
    send.delivery_id = format!("{stem}:start");
    send.delivered = None;
    send.reconcile_deadline_ms = None;
    send.prompt = Some(prompt);
    earlier
}

/// Make `send`, a steer its host was handed for a run that was stopped before the host
/// took it in, and which the host now runs as a turn of its own, the start of a new run:
/// it gets a new run id and starts that run as an ordinary prompt does. Its delivery stays
/// the one already handed over, which lands on the new run, so nothing is sent again.
pub(super) fn start_untaken_steer(send: &mut SendRecord, session_ref: &str) {
    // A send is handed over once, so this names the one run it can start this way.
    send.run_id = format!(
        "run_{}",
        short(&format!(
            "{session_ref}:{}:{}:untaken",
            send.lineage, send.send_id
        ))
    );
    send.delivery = "queue".into();
    // Its delivery status follows the hand-over's landing, now on the new run.
    send.delivered = None;
    if let Some(order) = send.ordered.as_mut() {
        order.landed_as = Some(cortexkit_role_llm_runner::delivery_order::Mode::IdleStart);
    }
}

/// The stem `delivery_id` was made from: without its `:join` or `:start` ending.
fn delivery_stem(delivery_id: &str) -> &str {
    delivery_id
        .strip_suffix(":join")
        .or_else(|| delivery_id.strip_suffix(":start"))
        .unwrap_or(delivery_id)
}

/// Make `send`, a steer handed over for a run that has since ended, whose host provably
/// never took it in (a host that ended with the steer still waiting in its inbox, which
/// the next host withdrew: `held_ends`), the start of a run of its own, as a message that
/// arrives after its turn has ended starts a turn of its own. It gets a new run id and a
/// fresh delivery id, goes as a prompt (`queue`), never into a tool result or another
/// run, and keeps `prompt`, its text, until the ledger holds it again. Answers the delivery
/// id it had, whose uploads go with it. The caller writes its run.
pub(super) fn start_withdrawn_steer(
    send: &mut SendRecord,
    session_ref: &str,
    prompt: String,
) -> String {
    let earlier = send.delivery_id.clone();
    send.delivery_id = format!("{}:withdrawn:start", delivery_stem(&earlier));
    // A steer is withdrawn this way once: as a prompt of its own run, a second proven
    // failure reads `not_delivered`, as for any prompt handed over again.
    send.run_id = format!(
        "run_{}",
        short(&format!(
            "{session_ref}:{}:{}:withdrawn",
            send.lineage, send.send_id
        ))
    );
    send.delivery = "queue".into();
    send.delivered = None;
    send.reconcile_deadline_ms = None;
    send.prompt = Some(prompt);
    send.redelivered = true;
    if let Some(order) = send.ordered.as_mut() {
        order.landed_as = Some(cortexkit_role_llm_runner::delivery_order::Mode::IdleStart);
        order.staged = false;
    }
    earlier
}

/// Give `send`, a steer handed over for a run that is still waiting to start, whose host
/// provably never took it in (as for [`start_withdrawn_steer`]), a fresh delivery id under
/// which it is handed over again, still joining that run, with `prompt`, its text. Answers
/// the delivery id it had, whose uploads go with it.
pub(super) fn rejoin_withdrawn_steer(send: &mut SendRecord, prompt: String) -> String {
    let earlier = send.delivery_id.clone();
    send.delivery_id = format!("{}:withdrawn:join", delivery_stem(&earlier));
    send.delivered = None;
    send.reconcile_deadline_ms = None;
    send.prompt = Some(prompt);
    send.redelivered = true;
    if let Some(order) = send.ordered.as_mut() {
        order.staged = false;
    }
    earlier
}

/// A stable UUID for a launch, so a retried launch replays the manager's open record.
fn launch_id(session_ref: &str, lineage_no: u64, launch: u64) -> uuid::Uuid {
    let digest = Sha256::digest(format!("{session_ref}:{lineage_no}:{launch}"));
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Builder::from_random_bytes(bytes).into_uuid()
}

/// The send's optional `route_decision_id`: the caller's routing decision for the run
/// the send starts, a non-empty string. Anything else refuses the send naming it.
fn route_decision_id(object: &Map<String, Value>) -> Result<Option<String>, Refusal> {
    match object.get("route_decision_id") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(id)) if !id.is_empty() => Ok(Some(id.clone())),
        Some(_) => Err(Refusal::invalid("route_decision_id")),
    }
}

/// The send's `model` as the host's model and its optional variant.
pub(super) fn parse_model(
    value: Option<&Value>,
) -> Result<(Option<OpenModel>, Option<String>), Refusal> {
    let Some(value) = value.filter(|v| !v.is_null()) else {
        return Ok((None, None));
    };
    let object = value.as_object().ok_or_else(|| Refusal::invalid("model"))?;
    if let Some(name) = object
        .keys()
        .find(|k| !matches!(k.as_str(), "provider" | "model" | "variant"))
    {
        return Err(Refusal::invalid(format!("model.{name}")));
    }
    let text = |name: &str| {
        object
            .get(name)
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| Refusal::invalid(format!("model.{name}")))
    };
    let variant = if object.contains_key("variant") {
        Some(text("variant")?)
    } else {
        None
    };
    let model = OpenModel {
        provider: text("provider")?,
        id: text("model")?,
    };
    Ok((Some(model), variant))
}

fn bootstrap(object: &Map<String, Value>) -> Result<Bootstrap, Refusal> {
    let mut bootstrap = Bootstrap::default();
    for name in ["system", "agent", "permissions", "disabled_builtins"] {
        let Some(value) = object.get(name).filter(|v| !v.is_null()) else {
            continue;
        };
        let one: Bootstrap =
            serde_json::from_value(json!({ name: value })).map_err(|_| Refusal::invalid(name))?;
        match name {
            "system" => bootstrap.system = one.system,
            "agent" => bootstrap.agent = one.agent,
            "permissions" => bootstrap.permissions = one.permissions,
            _ => bootstrap.disabled_builtins = one.disabled_builtins,
        }
    }
    if bootstrap.permissions.as_ref().is_some_and(|p| !p.valid()) {
        return Err(Refusal::invalid("permissions"));
    }
    if bootstrap
        .agent
        .as_ref()
        .is_some_and(|a| !matches!(a.as_str(), "build" | "plan"))
    {
        return Err(Refusal::invalid("agent"));
    }
    Ok(bootstrap)
}

/// The launch codes a host answers with for a fault only an operator can fix: an invalid
/// configuration, a host version or platform it can't run on, or its executable gone.
/// Retrying can't clear any of them.
pub(super) const OPERATOR_FAULTS: &[&str] = &[
    "pi_sessions_agent_invalid",
    "pi_session_path_taken",
    "pi_owner_session_taken",
    "host_configuration_invalid",
    "host_version_unsupported",
    "host_platform_unsupported",
    "host_executable_missing",
];

/// Map a host's launch refusal onto the role's codes. A host's own code never reaches the
/// caller as the refusal's code: an operator fault is `host_unavailable`, which callers
/// don't retry, and any other failure, including a code this runner doesn't know, is
/// `transient`, which they do (llm-runner §9.5.1). Unless the host gave a more specific
/// detail, `detail.host_error` names the host's code.
pub(super) fn launch_refusal(reply: Value, offered: &[(String, Vec<String>)]) -> Refusal {
    let error = reply["error"].as_str().unwrap_or_default().to_owned();
    // An operator fault the host explained for a person, with its own message and a
    // `detail` naming the `reason` (machine-wide OpenCode configuration, say), keeps both,
    // so the refusal says exactly what to fix.
    if OPERATOR_FAULTS.contains(&error.as_str()) && reply["detail"]["reason"].is_string() {
        if let Some(message) = reply["message"]
            .as_str()
            .filter(|message| !message.trim().is_empty())
        {
            return Refusal::new(
                errors::HOST_UNAVAILABLE,
                message,
                Some(reply["detail"].clone()),
            );
        }
    }
    if let Some(refusal) = super::catalog_trust::TrustRefusal::from_reason(&error) {
        return refusal.refusal();
    }
    if let Some(refusal) = super::program_refusal::NoProgram::from_launch(&reply) {
        return refusal;
    }
    let with_host_message = |summary: &str| match reply["message"].as_str() {
        Some(message) if !message.trim().is_empty() => format!("{summary}: {message}"),
        _ => summary.to_owned(),
    };
    match error.as_str() {
        "native_catalog_unavailable" => Refusal::new(
            errors::FETCH_UNAVAILABLE,
            "a plan provider's catalog was unavailable at launch",
            Some(json!({"provider": reply["module_id"], "reason": "timeout"})),
        ),
        "native_preset_invalid" => Refusal::new(
            errors::FETCH_UNAVAILABLE,
            "a plan provider refused its preset",
            Some(
                json!({"provider": reply["module_id"], "reason": "refused", "provider_code": "invalid_request"}),
            ),
        ),
        "native_tool_name_collision" => {
            let name = reply["name"].as_str().unwrap_or_default();
            let providers: Vec<&String> = offered
                .iter()
                .filter(|(_, names)| names.iter().any(|n| n == name))
                .map(|(p, _)| p)
                .collect();
            Refusal::new(
                errors::TOOL_NAME_COLLISION,
                "plan tools share a model-facing name",
                Some(json!({"name": name, "providers": providers})),
            )
        }
        "bootstrap_unsupported" | "bootstrap_invalid" => {
            Refusal::invalid(reply["field"].as_str().unwrap_or("system"))
        }
        // The folder the route's scope names isn't there: the request's to fix, not the
        // host's, and the same request meets the same answer.
        "project_root_missing" => Refusal::new(
            errors::INVALID_PARAMS,
            "the folder the route's scope names doesn't exist",
            Some(json!({"field": "scope", "problem": "workdir_missing"})),
        ),
        "model_required" => Refusal::new(
            errors::INVALID_PARAMS,
            "this host runs a session only under a model, and neither the request nor its plan names one",
            Some(json!({"field": "model"})),
        ),
        "unsupported_model" => super::head_selection::send_model_refusal(),
        "models_unknown" => super::head_selection::models_unknown(host::ModelsUnknown::Unavailable),
        code if OPERATOR_FAULTS.contains(&code) => Refusal::new(
            errors::HOST_UNAVAILABLE,
            &with_host_message("the host can't start sessions until an operator fixes it"),
            Some(json!({"host_error": error})),
        ),
        "host_supervisor_startup_failed" => Refusal::new(
            errors::TRANSIENT,
            "the private host supervisor failed to start",
            Some(json!({"host_error": error, "supervisor_detail": reply["detail"]})),
        ),
        "" => Refusal::new(
            errors::TRANSIENT,
            "the host couldn't start the session and gave no reason",
            None,
        ),
        _ => Refusal::new(
            errors::TRANSIENT,
            &with_host_message("the host couldn't start the session"),
            Some(json!({"host_error": error})),
        ),
    }
}

/// For tests: the sessions whose next start is refused just after its host launched it,
/// standing in for any refusal decided once host work began.
#[cfg(any(test, feature = "test-seams"))]
static REFUSE_AFTER_LAUNCH: std::sync::Mutex<std::collections::BTreeSet<String>> =
    std::sync::Mutex::new(std::collections::BTreeSet::new());

/// Refuse `session_ref`'s next start just after its host launched it.
#[cfg(any(test, feature = "test-seams"))]
pub fn refuse_after_launch(session_ref: &str) {
    REFUSE_AFTER_LAUNCH
        .lock()
        .unwrap()
        .insert(session_ref.to_owned());
}

impl Runner {
    pub fn existing_send(
        &self,
        binding: &Binding,
        session: Option<&SessionRecord>,
        wire_send_id: &str,
    ) -> Result<Option<SendRecord>, Refusal> {
        let session_ref = binding.session_ref()?;
        let caller = delivery::sender(binding)?;
        let send_id = json!([caller, wire_send_id]).to_string();
        // A send recorded under prefrontal's other spelling is the same sender's: a send
        // caught across the prefrontal-core -> prefrontal rename stays readable, retractable
        // and deduplicated under the new name. Checked after the caller's own key, so a
        // send each spelling recorded keeps its own.
        let alias = other_spelling(&caller).map(|other| json!([other, wire_send_id]).to_string());
        // A sender the plan names as succeeding another checks that predecessor's record
        // for the same key first, one hop only (llm-runner `sender_succession`). A found
        // record decides: the caller compares payloads with it as with its own.
        let predecessor = session.and_then(|session| {
            cortexkit_role_llm_runner::sender_succession::predecessor(
                &session.senders,
                delivery::sender_for_plan(&session.senders, &caller),
            )
            .map(|module| json!([module, wire_send_id]).to_string())
        });
        Ok(self.store.snapshot(&session_ref, |tx| {
            if let Some(predecessor) = &predecessor {
                let send: Option<SendRecord> = tx.send(predecessor)?;
                if send.is_some() {
                    return Ok(send);
                }
            }
            let send: Option<SendRecord> = tx.send(&send_id)?;
            if send.is_some() {
                return Ok(send);
            }
            if let Some(alias) = &alias {
                let send: Option<SendRecord> = tx.send(alias)?;
                if send.is_some() {
                    return Ok(send);
                }
            }
            if !session.is_some_and(|s| s.owner.admits(binding)) {
                return Ok(None);
            }
            // Records written before sender namespaces belong only to the owner.
            let legacy: Option<SendRecord> = tx.send(wire_send_id)?;
            Ok(legacy.filter(|s| s.sender.is_none()))
        })?)
    }

    /// The answer to a send that repeats a message from before the chat came into this session,
    /// because the caller got no answer there: it is delivered, under the id it has here, and
    /// starts nothing. `None` for every other send.
    ///
    /// It reads only the store, so a chat whose host is away or recovering answers it too. The
    /// text is compared as the first request had it where this runner recorded that. Otherwise
    /// only the digest of what the host got is left, and a `pre_user` hook can have changed the
    /// text before: there a difference proves nothing.
    #[allow(clippy::too_many_arguments)]
    fn repeated_message(
        &self,
        binding: &Binding,
        session_ref: &str,
        session: &SessionRecord,
        wire_send_id: &str,
        object: &Map<String, Value>,
        request: &cortexkit_role_llm_runner::send::SendRequest,
        fields: &BTreeMap<String, String>,
    ) -> Result<Option<Value>, Refusal> {
        use cortexkit_role_llm_runner::send::{states, Delivered, CLIENT_MESSAGE_ID_FIELD};

        let client = client_message_id(object)?;
        // A send to an expired session starts it afresh, without its old messages.
        if session.expired_at.is_some() || self.expiry(session_ref, session).is_some() {
            return Ok(None);
        }
        let caller = delivery::sender(binding)?;
        let senders: Vec<&str> = std::iter::once(caller.as_str())
            .chain(other_spelling(&caller))
            .collect();
        let found = self.store.message_named(
            session_ref,
            &session.lineage,
            &senders,
            wire_send_id,
            client.as_deref(),
        )?;
        let Some(message) = found else {
            return Ok(None);
        };
        let text = delivery::text_without_host(binding, session, request)?;
        let digest = text.map(|text| thalamus_harness::ledger::delivery_text_sha256(&text));
        let same = match (&message.text_sha256, &digest, &message.fields) {
            (Some(sent), Some(digest), _) if sent == digest => true,
            (_, _, Some(sent)) => TEXT_FIELDS
                .iter()
                .all(|name| sent.get(*name) == fields.get(*name)),
            (Some(_), Some(_), None) => {
                super::step_transform::rewrites_prompts(&session.step_items)
            }
            _ => true,
        };
        if !same {
            // Without an app's id only the `send_id` is reused, and the text is what differs.
            let field = match client {
                Some(_) => CLIENT_MESSAGE_ID_FIELD,
                None => TEXT_FIELDS
                    .into_iter()
                    .find(|name| fields.contains_key(*name))
                    .unwrap_or(TEXT_FIELDS[0]),
            };
            return Err(Refusal::new(
                errors::SEND_ID_REUSE,
                "the id was used for a message with another text",
                Some(json!({ "field": field })),
            ));
        }
        let delivered = Delivered::new(delivered_as::STEP).with_ref(message.mid);
        Ok(Some(
            json!({"state": states::FINISHED, "delivered": delivered}),
        ))
    }

    fn check_retracted(send: &SendRecord) -> Result<(), Refusal> {
        if send.state == SendState::Retracted {
            return Err(Refusal::new(
                errors::SEND_RETRACTED,
                "this send was retracted",
                None,
            ));
        }
        Ok(())
    }

    pub(super) fn recorded_reply(
        &self,
        session_ref: &str,
        send_id: &str,
    ) -> Result<Value, Refusal> {
        let (session, send, run) = self.store.snapshot(session_ref, |tx| {
            let send: Option<SendRecord> = tx.send(send_id)?;
            let run = match &send {
                Some(send) => tx.run(&send.run_id)?,
                None => None,
            };
            Ok((tx.session::<SessionRecord>()?, send, run))
        })?;
        let send = send.ok_or_else(|| {
            Refusal::new(errors::UNKNOWN_SEND, "this send_id is not recorded", None)
        })?;
        Self::check_retracted(&send)?;
        let session = session.ok_or_else(|| Refusal::transient("session record missing"))?;
        Ok(self.reply_for(&session, &send, run.as_ref()))
    }

    pub(super) async fn send_status(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let request: cortexkit_role_llm_runner::send_status::SendStatusRequest =
            decode_strict(params, &["send_id"])?;
        if request.send_id.is_empty() {
            return Err(Refusal::invalid("send_id"));
        }
        let session_ref = binding.session_ref()?;
        let mut _guard = Some(self.lock(&session_ref).await);
        let session = self.store.snapshot(&session_ref, |tx| tx.session())?;
        let send = self
            .existing_send(binding, session.as_ref(), &request.send_id)?
            .ok_or_else(|| {
                Refusal::new(errors::UNKNOWN_SEND, "this send_id is not recorded", None)
            })?;
        // Status reads the records currently stored; unlike observation, it does not
        // deliver queued work or update retention.
        self.recorded_reply(&session_ref, &send.send_id)
    }

    pub(super) fn submission_id(send: &SendRecord) -> String {
        send.send_id.clone()
    }

    /// The reply to a send, from the records as they stand now: the state of its run,
    /// and its delivery receipt, which only moves forward.
    pub(super) fn reply_for(
        &self,
        session: &SessionRecord,
        send: &SendRecord,
        run: Option<&RunRecord>,
    ) -> Value {
        reply_for(
            &session.harness,
            &session.baseline,
            send,
            run,
            self.handed(send),
        )
    }

    /// Whether the send's prompt has left the ledger for the host: handed over, landed
    /// or in doubt. A send the ledger still holds (behind a running turn) has not.
    pub(super) fn handed(&self, send: &SendRecord) -> bool {
        self.receipts
            .record(&DeliveryId(send.delivery_id.clone()))
            .ok()
            .flatten()
            .is_some_and(|receipt| {
                matches!(
                    receipt.state,
                    ReceiptState::HandedToHost
                        | ReceiptState::OutcomeUnknown
                        | ReceiptState::Landed { .. }
                )
            })
    }

    /// Ask the waiting calls of the host's session `host_session` to hand back for the
    /// steer `send_id`, once the steer can reach the model request that follows their
    /// interim results. On OpenCode 2 it can at once: the prompt is in the server's inbox
    /// before the send is answered. Pi queues a steer only once the module has handed it
    /// (its receipt past `accepted`) and Pi has answered the command that gave it
    /// ([`Host::holds_handed`]). A call handed back sooner can end on its interim result
    /// before then, and Pi's next request goes out without the person's message. So on a
    /// host like Pi ([`Host::steer_reaches_model_once_claimed`]) the asks wait for the host
    /// to hold the steer, on a task of their own, at most the five
    /// seconds a provider has to answer a request to hand a call back. Past that they go
    /// out anyway: a call handed back with the steer one step late beats a call that is
    /// never handed back.
    fn hand_back_once_the_steer_can_reach(
        &self,
        binding: &Binding,
        session_ref: &str,
        send_id: &str,
        provider: Arc<dyn Provider>,
        host_session: String,
        reason: &'static str,
    ) {
        let waits = self
            .hosts
            .get(binding.harness())
            .is_some_and(|host| host.steer_reaches_model_once_claimed());
        if !waits {
            self.ask_for_steer(session_ref, send_id, &provider, &host_session, reason);
            return;
        }
        let delivery = self
            .store
            .snapshot(session_ref, |tx| tx.send::<SendRecord>(send_id))
            .ok()
            .flatten()
            .map(|send| DeliveryId(send.delivery_id));
        let host = self
            .session(session_ref)
            .ok()
            .flatten()
            .and_then(|session| {
                self.host_for(&session)
                    .ok()
                    .map(|host| (host.clone(), session.key.clone()))
            });
        let receipts = self.receipts.clone();
        let runner = self.self_ref.clone();
        let session_ref = session_ref.to_owned();
        let send_id = send_id.to_owned();
        tokio::spawn(async move {
            let budget = std::time::Duration::from_millis(
                cortexkit_role_tool_provider::CALL_YIELD_DEADLINE_MS,
            );
            let deadline = tokio::time::Instant::now() + budget;
            loop {
                let unclaimed = match &delivery {
                    Some(id) => {
                        matches!(
                            receipts
                                .record(id)
                                .map(|receipt| receipt.map(|receipt| receipt.state)),
                            Ok(None) | Ok(Some(ReceiptState::Accepted))
                        ) || host
                            .as_ref()
                            .is_some_and(|(host, key)| !host.holds_handed(key, &id.0))
                    }
                    // The send can't be read: nothing to wait for.
                    None => false,
                };
                if !unclaimed {
                    break;
                }
                if tokio::time::Instant::now() >= deadline {
                    tracing::warn!(target: "runner", session = %session_ref, send_id, reason,
                        "steer_unclaimed_at_hand_back: Pi had not claimed the steer within the yield's five seconds; the waiting calls are asked to hand back anyway, and the steer may reach the model a step after their interim results");
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            if let Some(runner) = runner.upgrade() {
                runner.ask_for_steer(&session_ref, &send_id, &provider, &host_session, reason);
            } else {
                crate::native_tools::hand_back(&provider, &host_session, reason);
            }
        });
    }

    fn ask_for_steer(
        &self,
        session_ref: &str,
        send_id: &str,
        provider: &Arc<dyn Provider>,
        host_session: &str,
        reason: &'static str,
    ) {
        if reason == crate::native_tools::PERSON_MESSAGE {
            // An ordered send still waiting for a mode has no steer delivery to mark.
            // Its arrival still asks the session's waiting calls to hand back; a later
            // mode choice does not repeat that request.
            let send = self
                .store
                .snapshot(session_ref, |tx| tx.send::<SendRecord>(send_id))
                .ok()
                .flatten()
                .filter(|send| send.delivery == "steer" && send.delivery_id.ends_with(":join"));
            if let Some(send) = send {
                let delivery = DeliveryId(send.delivery_id);
                crate::native_tools::hand_back_for_person(
                    provider,
                    host_session,
                    &delivery.0,
                    send.run_id.clone(),
                    || {
                        matches!(
                            self.store.snapshot(session_ref, |tx| {
                                tx.run_state::<super::read::RunMeta>(&send.run_id)
                            }),
                            Ok(Some(run)) if !run.terminal()
                        ) && self.receipts.record(&delivery).is_ok_and(|receipt| {
                            receipt.is_none_or(|receipt| {
                                receipt.request.session.0 == host_session
                                    && !receipt.state.reports_outcome()
                            })
                        })
                    },
                );
                return;
            }
        }
        crate::native_tools::hand_back(provider, host_session, reason);
    }

    pub fn delivery_request(
        &self,
        session: &SessionRecord,
        send: &SendRecord,
        prompt: &str,
    ) -> Option<DeliveryRequest> {
        let host = session.host.as_ref()?;
        // A host whose native steer only joins a running turn (Pi's) can't start a turn
        // with one: a legacy steer accepted as its own run must use prompt instead,
        // including after recovery. The stored delivery identity distinguishes starts
        // from joins. Ordered steers are not reclassified as legacy run starts.
        let run_start = self
            .host_for(session)
            .is_ok_and(|host| host.steer_joins_only_a_running_turn())
            && send.ordered.is_none()
            && send.delivery_id.ends_with(":start");
        let steer = send.delivery == "steer" && !run_start;
        Some(DeliveryRequest {
            delivery_id: DeliveryId(send.delivery_id.clone()),
            session: host.id.clone(),
            class: if steer {
                DeliveryClass::Steer
            } else {
                DeliveryClass::Queue
            },
            // Ordered steers append without starting a model request, even while
            // the host is idle waiting for the next owner's input.
            origin: if send.delivery == "steer" && send.ordered.is_some() {
                DeliveryOrigin::SystemNotice
            } else {
                DeliveryOrigin::Person
            },
            text: prompt.to_owned(),
            text_sha256: None,
            template: send
                .ordered
                .as_ref()
                .and_then(|order| order.template.clone()),
            caller: DeliveryCaller::Core,
            hold_limit: Some(HoldLimit(QUEUE_HOLD_MS)),
            // Only a delivery that starts a run switches the host's model; a steer joins
            // the run in progress under the model it started with.
            model: (!steer).then(|| send.model.clone()).flatten(),
        })
    }

    pub async fn send(&self, binding: &Binding, params: Value) -> Result<Value, Refusal> {
        self.send_inner(binding, params, false, false).await
    }

    pub(crate) async fn send_provider_notice(
        &self,
        binding: &Binding,
        params: Value,
    ) -> Result<Value, Refusal> {
        // Keep the ordinary dispatch admission, recovery and host catch-up before
        // intake. The internal marker preserves notice-specific recovery handling
        // without adding a wire send member.
        let body = json!({"method": ops::SESSION_SEND, "params": params}).to_string();
        self.dispatch_with_notice(
            binding,
            body.as_bytes(),
            tokio::time::Instant::now() + super::events::RECOVERY_WAIT,
            true,
        )
        .await
        .map(|_| json!({}))
    }

    pub(super) async fn send_inner(
        &self,
        binding: &Binding,
        params: Value,
        provider_notice: bool,
        catch_up: bool,
    ) -> Result<Value, Refusal> {
        let session_ref = binding.session_ref()?;
        self.check_move_intake(&session_ref)?;
        if !provider_notice
            && !super::recovery_reads::local_only()
            && params.get("template").is_none_or(Value::is_null)
        {
            if let Some(reply) = self
                .replay_recorded_send(binding, &params, catch_up)
                .await?
            {
                return Ok(reply);
            }
        }
        let mut send_gate = Some(self.send_gate(&session_ref).await);
        // The send gate serializes intake even while host I/O releases the session lock.
        self.check_move_intake(&session_ref)?;
        let mut _guard = Some(self.lock(&session_ref).await);
        if self.unadopted_import(&session_ref)?.is_some() {
            return Err(import::admission::session_moving());
        }
        let _move_activity =
            self.move_activity(&session_ref, crate::agent_data::freeze::Work::Write)?;
        super::send_clock::mark("gate");
        let object = params.as_object().cloned().unwrap_or_default();
        // An unkeyed send is refused first, by who sent it, before any other check reads
        // the send. Only the session record is read; nothing is written.
        if object.get("send_id").is_none_or(Value::is_null) {
            return Err(unkeyed(binding, self.session(&session_ref)?.as_ref()));
        }
        super::service_tier::require_declared(
            super::service_tier::parse(&object)?,
            &self.delivery_describe(binding.harness()),
        )?;
        let policy = super::retention::decode_policy(binding, &object)?;
        super::attachments::upload_ids(&object)?;
        let media_only_send =
            super::groups_for_harness(binding.harness()).contains(&groups::MEDIA_ONLY_SEND);
        // A top-level `cache` is checked on its own below, naming its own field
        // (`cache_policy`): decoded with the rest of the send, a malformed one would refuse
        // the whole send under another name.
        let request = if object.contains_key(super::cache_policy::FIELD) {
            let mut rest = object.clone();
            rest.remove(super::cache_policy::FIELD);
            delivery::request(&rest, media_only_send)?
        } else {
            delivery::request(&object, media_only_send)?
        };
        // Marks are checked first: the session may be awakened below, which writes.
        message_marks(
            binding,
            super::groups_for_harness(binding.harness()),
            &object,
        )?;
        let wire_send_id = object
            .get("send_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Refusal::invalid("send_id"))?
            .to_owned();
        let retention = match object.get("retention") {
            None | Some(Value::Null) => None,
            Some(value) => Some(
                value
                    .as_u64()
                    .ok_or_else(|| Refusal::invalid("retention"))?,
            ),
        };
        // A runner that doesn't declare the `retention` group refuses any retention,
        // naming the member, rather than ignoring it (llm-runner §9.1). Whether it is
        // declared is read from the group list the session harness's `role.describe`
        // serves. Nothing has been written yet: the wake of a parked session and every
        // record come later.
        if retention.is_some() && !super::declares_group(binding.harness(), groups::RETENTION) {
            return Err(Refusal::new(
                errors::INVALID_PARAMS,
                "this session's runner doesn't declare the retention group",
                Some(json!(
                    cortexkit_role_llm_runner::errors::RetentionInvalidDetail::new()
                )),
            ));
        }
        let fields = field_digests(&object)?;
        let mut record = self.session(&session_ref)?;
        if let Some(session) = &record {
            session.check_released()?;
        }
        // The caller first: a stranger repeating the owner's exact send is still refused.
        match &record {
            None if binding.attested().is_none() => return Err(Refusal::not_owner(None)),
            _ => {}
        }
        if record.is_none() {
            self.host_for_harness(binding.harness())?;
        }
        // Then the key, before the send is checked against the plan: a retry repeats a
        // send already accepted, and is answered from that send's record even when the
        // plan changed since (a template it was rendered from was removed, say). The same
        // key and payload answer the existing state; another payload under it is refused,
        // naming the member that differs. The namespace includes the attested sender, not
        // just the caller's key.
        let caller = delivery::sender(binding)?;
        let send_id = json!([caller, wire_send_id]).to_string();
        let existing = self.existing_send(binding, record.as_ref(), &wire_send_id)?;
        if let Some(existing) = existing {
            if let Some(field) = reused_field(&existing.fields, &fields) {
                return Err(Refusal::new(
                    errors::SEND_ID_REUSE,
                    "send_id was used for a different send",
                    Some(json!({ "field": field })),
                ));
            }
            Self::check_retracted(&existing)?;
            if super::recovery_reads::local_only() {
                // This is a stored receipt, not a new host-dependent mutation. A
                // recovering replay must never awaken, observe, renumber a template
                // before returning that receipt. Internal notices still wait for host
                // recovery before their caller can mark the late result dealt with.
                if provider_notice || record.is_none() {
                    return Err(super::recovery_reads::recovering());
                }
                return self.recorded_reply(&session_ref, &existing.send_id);
            }
            if record.is_none() {
                return Err(Refusal::transient("session record missing"));
            }
            if catch_up {
                super::send_clock::mark("checks");
                self.catch_up_send(&session_ref, &mut _guard).await?;
                super::send_clock::mark("catch_up");
            }
            if catch_up
                || record
                    .as_ref()
                    .is_some_and(|session| session.parked || session.parked_recovery)
            {
                self.awaken_guarded(&session_ref, &mut _guard).await?;
                super::send_clock::mark("awaken");
            }
            self.observe_locked(&session_ref, &mut _guard).await;
            return self.recorded_reply(&session_ref, &existing.send_id);
        }
        if let Some(session) = &record {
            if let Some(reply) = self.repeated_message(
                binding,
                &session_ref,
                session,
                &wire_send_id,
                &object,
                &request,
                &fields,
            )? {
                return Ok(reply);
            }
        }
        if super::recovery_reads::local_only() {
            // A program stopped because its catalog can't be used starts again only once a
            // new one is trusted. Say that, not that the program is on its way back.
            let stopped = record
                .as_ref()
                .and_then(|session| self.catalog_turn_refusal(session))
                .filter(|refusal| *refusal != super::catalog_trust::TrustRefusal::Changed);
            return Err(
                stopped.map_or_else(super::recovery_reads::recovering, |refusal| {
                    refusal.refusal()
                }),
            );
        }

        // Check the session's frozen policy and replacement owner before consulting the
        // plan's delivery grants. A grant to send is not a grant to replace the policy.
        let live = record.as_ref().filter(|session| {
            session.expired_at.is_none() && self.expiry(&session_ref, session).is_none()
        });
        if let Some(session) = live {
            super::retention::admit_policy(
                policy.as_ref(),
                Some(session),
                binding.attested(),
                crate::agent_streams::backs_up(session),
            )?;
        } else {
            super::retention::admit_start_policy(binding, policy.as_ref())?;
        }

        // Decode, check declaration and compile before waking or observing the host:
        // every structured-output refusal leaves the store untouched.
        self.structured_admit(binding, &object, record.as_ref())?;

        // A top-level cache policy is checked before anything is written, the wake of a
        // parked session below included: only a planless session's creating send carries
        // one (`cache_policy`). A send to an expired session creates it afresh.
        if self.declares_cache_policy(binding.harness()) {
            let creating = record.as_ref().is_none_or(|session| {
                session.expired_at.is_some() || self.expiry(&session_ref, session).is_some()
            });
            super::cache_policy::check_send(
                &object,
                creating,
                self.declares_cache_tool_waits(binding.harness()),
            )?;
        }
        let describe = self.delivery_describe(binding.harness());
        let template = object.get("template").is_some_and(|value| !value.is_null());
        let preflight = delivery::prepare(binding, record.as_ref(), &request, &describe, || {
            Ok(Some(Arc::new(delivery::UncheckedPartNumbers)))
        })?;
        if preflight.1 == "steer"
            || preflight.2.as_ref().is_some_and(|order| {
                order
                    .modes
                    .contains(&cortexkit_role_llm_runner::delivery_order::Mode::Steer)
            })
        {
            if let Some(run) = self.structured_run(&session_ref)? {
                super::structured::check_follow(&object, run.structured_request.as_ref())?;
            }
        }
        super::directives::requested(&object)?;
        client_message_id(&object)?;
        route_decision_id(&object)?;
        // A runner declaring `cache_policy` takes `cache`, checked above.
        let takes_cache = self.declares_cache_policy(binding.harness());
        if let Some(name) = REFUSED_FIELDS.iter().find(|f| {
            object.contains_key(**f)
                && !(takes_cache && **f == super::cache_policy::FIELD)
                && !(self.resume_after_restart() && **f == "on_restart")
        }) {
            return Err(Refusal::invalid(*name));
        }
        if let Some(name) = object.keys().find(|name| {
            !ACCEPTED_FIELDS.contains(&name.as_str())
                && !FROZEN_FIELDS.contains(&name.as_str())
                && !(self.resume_after_restart() && name.as_str() == "on_restart")
        }) {
            return Err(Refusal::invalid(name.clone()));
        }
        // A run limit the host cannot enforce is refused by name, whether the send
        // names it or the session froze it: nothing runs without its limits.
        super::run_params::check_support(
            &super::run_params::parse(&object)?,
            record.as_ref().map(|s| &*s.frozen),
            match record.as_ref() {
                Some(session) => self
                    .host_for(session)?
                    .session_run_limit_support(&session_ref, Some(&session.launch)),
                None => self
                    .host_for_harness(binding.harness())?
                    .session_run_limit_support(&session_ref, None),
            },
        )?;
        if let Some(session) = live {
            self.check_follow_plan(session, &object)?;
            self.check_follow_settings(session, &object, retention)?;
        }
        // A shared OpenCode server can otherwise take the model from another session.
        // Leave named (even malformed) models to the send and plan decoders below.
        if binding.harness() == crate::runner::host::OPENCODE2
            && can_start_run(preflight.2.as_ref())
            && object.get("model").is_none_or(Value::is_null)
            && !self
                .host_for_harness(binding.harness())?
                .has_configured_model()
        {
            let missing_model = match live {
                Some(session) => !has_recorded_model(session),
                None => object.get("plan").is_none_or(|plan| {
                    plan.is_null()
                        || (plan.is_object() && plan.get("model").is_none_or(Value::is_null))
                }),
            };
            // Only a legacy steer can turn into a start at this boundary. An ordered
            // list with idle_start can start later even if a run is joinable now.
            if missing_model {
                let joining = match live {
                    Some(session) if preflight.1 == "steer" && preflight.2.is_none() => self
                        .send_run_boundary(&session_ref, session)?
                        .active
                        .is_some(),
                    _ => false,
                };
                if !joining {
                    return Err(Refusal::invalid("model"));
                }
            }
        }
        self.check_program(&session_ref, &mut _guard, binding.harness(), live)
            .await?;
        self.check_catalog_trust(
            &session_ref,
            &mut _guard,
            binding.harness(),
            live,
            &preflight.1,
            preflight.2.as_ref(),
        )
        .await?;
        let uploads = self.send_uploads(&session_ref, record.is_some(), &object)?;
        // Catch-up can ingest host rows and waking a private host renews retention.
        // Neither should happen for a request local validation already refuses.
        super::send_clock::mark("checks");
        if catch_up {
            self.catch_up_send(&session_ref, &mut _guard).await?;
            super::send_clock::mark("catch_up");
        }
        let parked = record
            .as_ref()
            .is_some_and(|s| s.parked || s.parked_recovery);
        if catch_up || parked {
            let woken = self.awaken_guarded(&session_ref, &mut _guard).await?;
            super::send_clock::mark("awaken");
            if parked {
                record = woken;
            }
        }
        let (prompt, delivery, ordered, urgent) = if template || parked {
            let numbering = if template {
                self.session_io_host(
                    &session_ref,
                    &mut _guard,
                    Box::pin(self.next_shown_numbers(&session_ref)),
                )
                .await??
            } else {
                None
            };
            super::send_clock::mark("template");
            delivery::prepare(binding, record.as_ref(), &request, &describe, || {
                Ok(numbering)
            })?
        } else {
            preflight
        };
        if let Some(session) = record.as_ref() {
            // A host may take a send's text and files only up to a size of its own (a
            // hosted Pi's holder line, say). Such a send could never reach it, so it is
            // refused here, before anything is recorded for it.
            let images: Vec<(&str, u64)> = uploads
                .iter()
                .map(|(mime, size)| (mime.as_str(), *size))
                .collect();
            if let Some((bytes, limit)) =
                self.host_for(session)?.delivery_too_large(&prompt, &images)
            {
                return Err(Refusal::new(
                    errors::TOO_LARGE,
                    "the message and its attachments are too large for one delivery to the host",
                    Some(json!({"bytes": bytes, "limit": limit})),
                ));
            }
        }
        // A lineage past its retention is expired even before deletion finishes; a send
        // to it starts a fresh lineage and never replays the expired content.
        if let Some(session) = &record {
            if self.expiry(&session_ref, session).is_some() || session.expired_at.is_some() {
                self.expire(&session_ref, session.clone(), &mut _guard)
                    .await?;
                if !self.cleanup_complete(&session_ref, &session.lineage)? {
                    if let Some(done_at_ms) = self.billing_waiting(&session_ref, &session.lineage) {
                        tracing::info!(target: "runner", session = %session_ref, done_at_ms, "re-admission waits for Astrocyte billing watermark");
                    }
                    return Err(Refusal::transient("session deletion is still pending"));
                }
                record = None;
            }
        }
        // An existing session's prompt passes its admitted hooks before the send is
        // written. A creating send does the same in admission, once its plan is known.
        // A retried send was answered from its record above.
        super::send_clock::mark("checks");
        let prompt = match &record {
            Some(session) if !session.step_items.is_empty() => {
                self.session_io_host(
                    &session_ref,
                    &mut _guard,
                    self.pre_user_prompt(session, prompt, Some(delivery.as_str())),
                )
                .await??
            }
            _ => prompt,
        };
        super::send_clock::mark("hook");
        match record {
            None => {
                self.admit_boxed(
                    binding,
                    &session_ref,
                    object,
                    prompt,
                    send_id,
                    delivery,
                    retention,
                    fields,
                    ordered,
                    None,
                    &mut _guard,
                    &mut send_gate,
                )
                .await
            }
            Some(session) => {
                let policy = Box::new(delivery::PreparedPolicy::new(
                    &session, request, &object, urgent,
                ));
                // The person's own steer, or a marked sender's urgent message, asks the
                // session's waiting calls to hand back (`call_yield`, `notice_yield`). That
                // goes out only once the send is stored, on a task of its own: the reply
                // never waits on a provider, and no provider is called under the session's
                // lock. A person's steer joining a run can also hand back calls that
                // start before its delivery settles.
                let (session, hand_back) = delivery::hand_back_target(
                    binding,
                    session,
                    &object,
                    super::groups_for_harness(binding.harness()),
                    urgent,
                );
                let reply = self
                    .follow_boxed(
                        binding,
                        &session_ref,
                        session,
                        object,
                        prompt,
                        send_id.clone(),
                        delivery,
                        retention,
                        fields,
                        ordered,
                        policy,
                        &mut _guard,
                        &mut send_gate,
                    )
                    .await?;
                if let (Some((host_session, reason)), Some(provider)) =
                    (hand_back, self.plan_provider())
                {
                    self.hand_back_once_the_steer_can_reach(
                        binding,
                        &session_ref,
                        &send_id,
                        provider,
                        host_session,
                        reason,
                    );
                }
                match send_gate {
                    Some(send_gate) => {
                        self.await_steer_row(&session_ref, &send_id, &mut _guard, send_gate, reply)
                            .await
                    }
                    None => Ok(reply),
                }
            }
        }
    }

    /// An accepted prompt can be waiting in the hand-over task while that task owns
    /// the send gate. Repeating its key reads the receipt, never queues another hand-over.
    /// A replay can also report acceptance while the original call checks routing:
    /// reading the receipt never hands over a prompt, so it cannot bypass that check.
    async fn replay_recorded_send(
        &self,
        binding: &Binding,
        params: &Value,
        catch_up: bool,
    ) -> Result<Option<Value>, Refusal> {
        let Some(object) = params.as_object() else {
            return Ok(None);
        };
        let Some(wire_send_id) = object
            .get("send_id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
        else {
            return Ok(None);
        };
        let session_ref = binding.session_ref()?;
        let mut guard = Some(self.lock(&session_ref).await);
        let record = self.session(&session_ref)?;
        if let Some(session) = &record {
            session.check_released()?;
        }
        let Some(session) = record.as_ref() else {
            return Ok(None);
        };
        let parked = session.parked || session.parked_recovery;
        if parked && !self.resume_after_restart() {
            return Ok(None);
        }
        let Some(existing) = self.existing_send(binding, Some(session), wire_send_id)? else {
            return Ok(None);
        };
        let run: Option<RunRecord> = self
            .store
            .read(&session_ref, |tx| tx.run(&existing.run_id))?;
        let restart_wait = run.as_ref().and_then(RunRecord::restart_wait).is_some();
        if parked && !restart_wait {
            return Ok(None);
        }
        let idle_ordered = existing.ordered.is_some()
            && run.is_none()
            && self
                .store
                .read(&session_ref, |tx| tx.live_runs::<RunRecord>())?
                .is_empty();
        if !restart_wait
            && !idle_ordered
            && !run
                .as_ref()
                .is_some_and(|run| run.send_id == existing.send_id)
        {
            return Ok(None);
        }
        // Validate the same request fields and retraction status as a retry that
        // takes the send gate before answering from stored records.
        super::retention::decode_policy(binding, object)?;
        super::attachments::upload_ids(object)?;
        let media_only =
            super::groups_for_harness(binding.harness()).contains(&groups::MEDIA_ONLY_SEND);
        let mut request = object.clone();
        request.remove(super::cache_policy::FIELD);
        delivery::request(&request, media_only)?;
        message_marks(
            binding,
            super::groups_for_harness(binding.harness()),
            object,
        )?;
        if let Some(value) = object.get("retention").filter(|value| !value.is_null()) {
            value
                .as_u64()
                .ok_or_else(|| Refusal::invalid("retention"))?;
            if !super::declares_group(binding.harness(), groups::RETENTION) {
                return Err(Refusal::new(
                    errors::INVALID_PARAMS,
                    "this session's runner doesn't declare the retention group",
                    Some(json!(
                        cortexkit_role_llm_runner::errors::RetentionInvalidDetail::new()
                    )),
                ));
            }
        }
        let fields = field_digests(object)?;
        if let Some(field) = reused_field(&existing.fields, &fields) {
            return Err(Refusal::new(
                errors::SEND_ID_REUSE,
                "send_id was used for a different send",
                Some(json!({"field": field})),
            ));
        }
        Self::check_retracted(&existing)?;
        if catch_up && !restart_wait {
            super::send_clock::mark("checks");
            self.catch_up_send(&session_ref, &mut guard).await?;
            super::send_clock::mark("catch_up");
            self.awaken_guarded(&session_ref, &mut guard).await?;
            super::send_clock::mark("awaken");
        }
        Ok(Some(self.recorded_reply(&session_ref, &existing.send_id)?))
    }

    async fn catch_up_send(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<(), Refusal> {
        // A head imported with existing history can take sends while its first
        // history report runs.
        if !self.intake_running(session_ref) {
            self.session_io_host(session_ref, guard, self.catch_up(session_ref))
                .await?;
        }
        Ok(())
    }

    /// An ordered steer chosen for a running turn (say, one waiting on a held tool
    /// call) must have its row written before that turn's next model step, or the step
    /// goes out without it. The row is written only after the shim stages the steer, so
    /// the send waits for that, at most [`STEER_ROW_WAIT`], holding neither the session
    /// lock nor the send gate, and waking on the session's change signal. It answers
    /// from the records as they stand when the wait ends: `pending` while the steer
    /// waits for its step, the retraction if it was retracted meanwhile. When the bound
    /// passes, observation's rule takes over: the row is never posted once the turn's
    /// loop has stopped, and the steer returns to the queue instead.
    async fn await_steer_row(
        &self,
        session_ref: &str,
        send_id: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        send_gate: tokio::sync::OwnedMutexGuard<()>,
        reply: Value,
    ) -> Result<Value, Refusal> {
        // Subscribed before the first check, so no change after it is missed.
        let mut changes = self.store.changes(session_ref);
        if !self.steer_row_awaited(session_ref, send_id, true)? {
            return Ok(reply);
        }
        drop(guard.take());
        drop(send_gate);
        #[cfg(any(test, feature = "test-seams"))]
        STEER_ROW_WAIT_ENTERED.with(|entered| {
            if let Some(entered) = entered.borrow_mut().take() {
                let _ = entered.send(());
            }
        });
        let deadline = tokio::time::Instant::now() + STEER_ROW_WAIT;
        while self.steer_row_awaited(session_ref, send_id, false)? {
            match tokio::time::timeout_at(deadline, changes.changed()).await {
                Ok(Ok(())) => {}
                // The bound passed, or the runner is shutting down.
                _ => break,
            }
        }
        *guard = Some(self.lock(session_ref).await);
        self.recorded_reply(session_ref, send_id)
    }

    /// Whether `send_id` is an ordered steer chosen for an active run whose row has not
    /// been handed to the host. `chosen_now` also requires the run to be active, which
    /// only the first check needs: a steer reserved ahead of an idle owner's input never
    /// waits.
    fn steer_row_awaited(
        &self,
        session_ref: &str,
        send_id: &str,
        chosen_now: bool,
    ) -> Result<bool, Refusal> {
        let (send, run) = self.store.snapshot(session_ref, |tx| {
            let send: Option<SendRecord> = tx.send(send_id)?;
            let run: Option<RunRecord> = match &send {
                Some(send) => tx.run(&send.run_id)?,
                None => None,
            };
            Ok((send, run))
        })?;
        let Some(send) = send else {
            return Ok(false);
        };
        let waiting = send.state == SendState::Accepted
            && send.delivery == "steer"
            && send.ordered.is_some()
            && send
                .delivered
                .as_ref()
                .is_none_or(|d| d.r#as == delivered_as::PENDING)
            && !self.handed(&send)
            // No row can come before that host's agent stores the steer, which it does only
            // when its running tool call is over.
            && !self
                .session(session_ref)?
                .and_then(|session| self.host_for(&session).ok().cloned())
                .is_some_and(|host| host.keeps_steers_until_stored());
        Ok(waiting && (!chosen_now || run.is_some_and(|run| run.state == "active")))
    }

    /// Where the send of `delivery`, one the host still keeps unsent, stands with its run.
    /// `None` when no accepted, undelivered send of the session has this delivery.
    pub fn delivery_place(
        &self,
        session_ref: &str,
        delivery: &DeliveryId,
    ) -> Result<Option<DeliveryPlace>, Error> {
        self.store.snapshot(session_ref, |tx| {
            let Some(send) = tx.live_sends::<SendRecord>()?.into_iter().find(|send| {
                send.delivery_id == delivery.0
                    && send.state == SendState::Accepted
                    && !send.delivered.as_ref().is_some_and(|d| d.is_delivered())
            }) else {
                return Ok(None);
            };
            Ok(tx.run_state::<RunRecord>(&send.run_id)?.map(|run| {
                if run.terminal() {
                    DeliveryPlace::RunEnded
                } else if run.send_id == send.send_id && run.state == "pending" {
                    DeliveryPlace::StartsRun
                } else {
                    DeliveryPlace::JoinsRun
                }
            }))
        })
    }

    /// When the send of `delivery` expires, if it does.
    pub fn delivery_expiry(
        &self,
        session_ref: &str,
        delivery: &DeliveryId,
    ) -> Result<Option<u64>, Error> {
        self.store.snapshot(session_ref, |tx| {
            Ok(tx
                .live_sends::<SendRecord>()?
                .into_iter()
                .find(|send| send.delivery_id == delivery.0)
                .and_then(|send| send.ordered?.expires_at_ms))
        })
    }

    /// Boxed here so unoptimised callers keep pointers, not stack copies of the awaited future.
    #[allow(clippy::too_many_arguments)]
    fn admit_boxed<'a>(
        &'a self,
        binding: &'a Binding,
        session_ref: &'a str,
        object: Map<String, Value>,
        prompt: String,
        send_id: String,
        delivery: String,
        retention: Option<u64>,
        fields: BTreeMap<String, String>,
        ordered: Option<delivery::OrderedSend>,
        head: Option<NativeSessionId>,
        guard: &'a mut Option<super::session_lock::SessionGuard>,
        send_gate: &'a mut Option<tokio::sync::OwnedMutexGuard<()>>,
    ) -> Pin<Box<dyn Future<Output = Result<Value, Refusal>> + Send + 'a>> {
        Box::pin(self.admit(
            binding,
            session_ref,
            object,
            prompt,
            send_id,
            delivery,
            retention,
            fields,
            ordered,
            head,
            guard,
            send_gate,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn admit(
        &self,
        binding: &Binding,
        session_ref: &str,
        object: Map<String, Value>,
        prompt: String,
        send_id: String,
        delivery: String,
        retention: Option<u64>,
        fields: BTreeMap<String, String>,
        ordered: Option<delivery::OrderedSend>,
        head: Option<NativeSessionId>,
        guard: &mut Option<super::session_lock::SessionGuard>,
        send_gate: &mut Option<tokio::sync::OwnedMutexGuard<()>>,
    ) -> Result<Value, Refusal> {
        let mut clock = super::send_clock::Admission::start(session_ref);
        let selected_host = self.host_for_harness(binding.harness())?;
        let (mut model, mut variant) = parse_model(object.get("model"))?;
        let head_selection = self.declares_head_selection(binding.harness());
        if let Some(model) = model
            .as_ref()
            .filter(|model| !selected_host.serves_provider(&model.provider))
        {
            return Err(Refusal::new(
                errors::INVALID_PARAMS,
                &format!(
                    "this runner's hosts don't load the provider {}",
                    model.provider
                ),
                Some(json!({"field": "model", "provider": model.provider})),
            ));
        }
        let mut bootstrap = bootstrap(&object)?;
        let plan = match object.get("plan") {
            None | Some(Value::Null) => None,
            Some(Value::Object(plan)) => Some(plan.clone()),
            Some(_) => return Err(Refusal::invalid("plan")),
        };
        if let Some(seconds) = retention {
            if seconds == 0 {
                return Err(Refusal::invalid("retention"));
            }
            if seconds > RETENTION_MAX_SECONDS {
                return Err(Refusal::new(
                    errors::INVALID_PARAMS,
                    "retention is above the runner's maximum",
                    Some(json!({"field": "retention", "max_seconds": RETENTION_MAX_SECONDS})),
                ));
            }
        }
        // Only a plain scope's owner may create a session under it (llm-runner 0.8.2).
        // This runner admits no creation from a flow or run scope, which the contract
        // lets a runner refuse, so it never freezes a sender.
        if let Some(stamp) = &binding.stamp {
            use cortexkit_role_llm_runner::scope_admission::{check_start, ScopeKind, StartPolicy};
            let attributes = &stamp.attributes;
            let kind = match (attributes.flow_id.as_deref(), attributes.run_id.as_deref()) {
                (Some(flow_id), _) => ScopeKind::Flow { flow_id },
                (None, Some(run_id)) => ScopeKind::Run { run_id },
                (None, None) => ScopeKind::Plain,
            };
            let key = |principal: &Principal| serde_json::to_string(principal).unwrap_or_default();
            let opener = binding.principal.as_ref().map(key).unwrap_or_default();
            if let Err((code, field)) = check_start(
                &key(&stamp.owner),
                &opener,
                kind,
                attributes.agent_id.as_deref(),
                StartPolicy::new(false, false),
            ) {
                return Err(Refusal::new(
                    code,
                    "only the scope's owner may start a session under it",
                    field.map(|field| json!({"field": field})),
                ));
            }
        }
        let scope = binding.stamp.as_ref().map(|stamp| SessionScope {
            owner: stamp.owner.clone(),
            scope_ref: stamp.scope_ref.clone(),
            epoch: stamp.scope_epoch,
            project_id: stamp.project_id.clone(),
        });
        let retention_policy = super::retention::decode_policy(binding, &object)?;
        super::retention::admit_start_policy(binding, retention_policy.as_ref())?;
        // A new session runs in the folder its scope names; nothing else on the route
        // says which project it belongs to. A plan send without a scope is refused for
        // its plan first, below.
        let folder = binding
            .project_root()
            .map(|root| root.to_string_lossy().into_owned());
        let moving = self.store.read(session_ref, |tx| {
            crate::agent_data::receive::admission(tx.tx, session_ref)
        })?;
        let moving_pi = moving
            .as_ref()
            .is_some_and(|(_, pending)| pending.kind == crate::agent_data::receive::Kind::Pi);
        let imported = self.unadopted_import(session_ref)?;
        let head = match &imported {
            Some(imported) => Some(imported.start_native(binding, head.is_some())?),
            None => head,
        };
        let translated = self.store.read(session_ref, |tx| {
            super::harness_move::admission(
                tx.tx,
                binding.harness(),
                &binding.identity.session,
                session_ref,
            )
        })?;
        if let Some((intent, ready)) = &translated {
            let matches_scope = binding.stamp.as_ref().is_some_and(|stamp| {
                stamp.kind == subc_protocol::scope::ScopeKind::Head
                    && stamp.attributes.agent_id.as_deref() == Some(intent.agent.as_str())
                    && stamp.project_id == intent.project
            });
            if ready.is_none()
                || moving.is_some()
                || head.is_none()
                || !matches_scope
                || folder.as_deref() != Some(intent.folder.as_str())
                || !binding
                    .attested()
                    .is_some_and(crate::module_identity::is_prefrontal)
            {
                return Err(Refusal::new(
                    "session_moving",
                    "This agent is being moved between harnesses. Try again when the move is complete.",
                    None,
                ));
            }
        }
        let head = translated
            .as_ref()
            .map(|(intent, _)| NativeSessionId(intent.native()))
            .or(head);
        let native_id = if let Some((activated, pending)) = &moving {
            let matches_scope = binding.stamp.as_ref().is_some_and(|stamp| {
                stamp.kind == subc_protocol::scope::ScopeKind::Head
                    && stamp.attributes.agent_id.as_deref() == Some(&pending.agent)
                    && stamp.project_id.as_deref() == Some(&pending.folder.project)
            });
            if !activated
                || pending.kind.harness() != binding.harness()
                || head.is_some() == moving_pi
                || !matches_scope
                || !binding
                    .attested()
                    .is_some_and(crate::module_identity::is_prefrontal)
                || folder.as_deref() != Some(&pending.folder.path)
            {
                return Err(Refusal::new(
                    "session_moving",
                    "This agent is being moved between computers. Try again when the move is complete.",
                    None,
                ));
            }
            Some(NativeSessionId(pending.native.clone()))
        } else {
            head.clone()
        };
        let imported_pi = if moving_pi {
            let receiver = self
                .move_receiver
                .get()
                .ok_or_else(|| Refusal::transient("the move receiver is not running"))?;
            Some((
                receiver
                    .pi_paths(session_ref, &moving.as_ref().expect("Pi move metadata").1)
                    .map_err(|why| Refusal::transient(&why.message))?,
                self.store.read(session_ref, |tx| {
                    crate::agent_data::receive::pending_lineage(tx.tx, session_ref)
                })?,
            ))
        } else {
            None
        };
        let private_host_paths =
            if binding.harness() == host::PI && (imported.is_some() || translated.is_some()) {
                Some(self.import_launch_paths(session_ref)?)
            } else {
                imported_pi.as_ref().map(|(paths, _)| paths.clone())
            };
        let no_folder = || {
            let problem = if binding.stamp.is_none() {
                "scope_required"
            } else {
                "workdir_required"
            };
            Refusal::new(
                errors::INVALID_PARAMS,
                "a new session takes its folder from the route's scope, and this route's scope names none",
                Some(json!({"field": "scope", "problem": problem})),
            )
        };
        let previous = self
            .store
            .read(session_ref, |tx| tx.session::<SessionRecord>())?;
        let lineage_no = imported_pi
            .as_ref()
            .map(|(_, (_, number))| *number)
            .unwrap_or_else(|| {
                previous
                    .as_ref()
                    .map_or(1, |p| p.lineage_no + 1)
                    .max(self.store.lineage_floor().saturating_add(1))
            });
        let mut compaction_item = None;
        let mut interactive = true;
        let mut plan_model = None;
        let mut serving_facts = None;
        let limits = super::run_params::parse(&object)?;
        let mut step_items = Vec::new();
        // The plan's display-only end-of-turn word, kept with the plan in force.
        let mut turn_end_word = None;
        let mut reply_method = None;
        // The session's cache policy (`cache_policy`): a planless session's own `cache`,
        // or its plan's, taken from the plan below. Checked here too, since a head's host
        // start reaches admission without a send's checks.
        let cache_policy = self.cache_declared(binding.harness());
        let mut cache = if cache_policy.group {
            super::cache_policy::check_send(&object, true, cache_policy.tool_waits)?
        } else {
            None
        };
        let plan_without_effort = plan
            .as_ref()
            .map(super::session_change::identity_without_effort)
            .transpose()?;
        // Starting an existing copy attaches to its native content. A fresh head
        // has no copy locator and keeps the host's default placement.
        let server = if head.is_some() {
            self.store
                .snapshot(session_ref, |tx| tx.scenario_copy_content())?
                .filter(|content| content.harness() == binding.harness())
                .and_then(|content| content.server().map(str::to_owned))
        } else {
            None
        };
        let open_id = launch_id(session_ref, lineage_no, 0);
        clock.step("records");
        // A host can check a new session's project folder before admission asks that
        // folder for its model catalog.
        if let Some(check) = folder.as_deref().and_then(|project_root| {
            selected_host.check_new_session_project_root(
                project_root,
                head.as_ref(),
                &open_id,
                server.as_deref(),
                binding.stamp.as_ref(),
            )
        }) {
            self.session_io_host(session_ref, guard, check)
                .await?
                .map_err(|reply| launch_refusal(reply, &[]))?;
        }
        clock.step("root_check");
        let (admitted, plan_identity) = match &plan {
            None => (None, None),
            Some(plan) => {
                // A plan carries the session's system text and tools; a send must not
                // carry them beside it.
                if bootstrap.system.is_some() {
                    return Err(Refusal::invalid("system"));
                }
                let spec = plan::PlanSpec::decode_with(
                    plan,
                    self.implements_compaction_for(&binding.identity.harness),
                    &super::declared_host_groups(&binding.identity.harness),
                    cache_policy,
                )?;
                // A head started from its host (`host_start`) reaches here without a
                // send's checks, so who may carry `yields` is checked here too, before the
                // plan's providers are asked for anything.
                delivery::check_yields_owner(
                    plan,
                    super::groups_for_harness(&binding.identity.harness),
                    binding.stamp.as_ref().map(|stamp| &stamp.owner),
                )?;
                cache = spec.cache.clone();
                compaction_item = spec.compaction.clone();
                interactive = spec.interactive;
                let scope = scope.as_ref().ok_or_else(|| {
                    Refusal::new(
                        errors::INVALID_PARAMS,
                        "a plan is fetched under the route's scope, and this route has none",
                        Some(json!({"field": "plan", "problem": "scope_required"})),
                    )
                })?;
                let project_root = folder.as_deref().ok_or_else(no_folder)?;
                // The plan's model is checked before anything is accepted: one the host
                // can't select refuses the send with nothing written.
                plan_model = self
                    .check_plan_model(
                        session_ref,
                        guard,
                        &Value::Object(plan.clone()),
                        binding.harness(),
                        project_root,
                    )
                    .await?;
                clock.step("plan_model");
                if let Some((provider, model)) =
                    super::head_selection::named(&Value::Object(plan.clone()))
                {
                    serving_facts = self.cached_serving_facts(&provider, &model);
                }
                let provider = self.plans.clone().ok_or_else(|| {
                    let provider = spec
                        .tool_items
                        .iter()
                        .chain(&spec.system_text_items)
                        .next()
                        .map(|i| i.provider.clone())
                        .unwrap_or_default();
                    Refusal::new(
                        errors::FETCH_UNAVAILABLE,
                        "plan providers are not reachable from this module",
                        Some(json!({"provider": provider, "reason": "unknown_module"})),
                    )
                })?;
                let bind = crate::native_tools::SessionBind::new(
                    binding.harness(),
                    &binding.identity.session,
                );
                let admitted = self
                    .session_io(
                        session_ref,
                        guard,
                        plan::fetch(&spec, &provider, &bind.identity, scope),
                    )
                    .await??;
                clock.step("plan_fetch");
                self.session_io(
                    session_ref,
                    guard,
                    self.admit_step_items(&spec, project_root, None),
                )
                .await??;
                clock.step("step_declare");
                step_items = spec.step_items.clone();
                turn_end_word = spec.turn_end_word.clone();
                reply_method = spec.reply_method;
                bootstrap.system = admitted.system.clone();
                (Some(admitted), Some(spec.identity))
            }
        };
        if head.is_none()
            && binding.harness() == crate::runner::host::OPENCODE2
            && can_start_run(ordered.as_ref())
            && model.is_none()
            && plan_model.is_none()
            && !selected_host.has_configured_model()
        {
            return Err(Refusal::invalid("model"));
        }
        if translated.is_some() && (compaction_item.is_none() || self.compaction().is_none()) {
            return Err(Refusal::new(
                "compaction_unavailable",
                "a translated head needs a compaction provider to install its moved view",
                None,
            ));
        }
        if imported.is_some()
            && (self.compaction().is_none()
                || compaction_item
                    .as_ref()
                    .is_none_or(|item| item.provider != "magic-context"))
        {
            return Err(import::admission::compaction_unavailable());
        }
        let project_root = folder.ok_or_else(no_folder)?;
        // On a harness with head selection, the first run runs under the send's own model,
        // else the plan's; either must be one the host can select in this folder.
        if head_selection {
            if let Some(named) = &model {
                if !selected_host.checks_launch_model(session_ref)
                    && self
                        .session_io(
                            session_ref,
                            guard,
                            selected_host.model_route(named, &project_root),
                        )
                        .await?
                        .map_err(super::head_selection::models_unknown)?
                        .is_none()
                {
                    return Err(super::head_selection::send_model_refusal());
                }
                if let Some(variant) = variant.as_deref() {
                    super::head_selection::check_variant(&**selected_host, named, variant)?;
                }
            } else if let Some(planned) = &plan_model {
                model = Some(OpenModel {
                    provider: planned.provider.clone(),
                    id: planned.model.clone(),
                });
                variant = planned.variant.clone();
            }
        }
        let first_model = head_selection
            .then_some(model.as_ref())
            .flatten()
            .map(|model| RunModel {
                provider: model.provider.clone(),
                model: model.id.clone(),
                variant: variant.clone(),
            });
        let tier = super::service_tier::parse(&object)?;
        let starting_tier = tier
            .or_else(|| plan_model.as_ref().and_then(|model| model.service_tier))
            .unwrap_or_default();
        let tier_after_launch =
            !starting_tier.is_standard() && selected_host.checks_launch_model(session_ref);
        if !tier_after_launch {
            self.check_start_tier(
                session_ref,
                guard,
                binding.harness(),
                &project_root,
                model.as_ref(),
                starting_tier,
            )
            .await?;
        }
        clock.step("model_checks");
        // Structured output is checked against the tools the run is offered: none with
        // `tools: []`, otherwise the plan's.
        let structured = super::structured::parse(&object)?;
        if let Some(request) = &structured {
            let tools: Vec<String> = if limits.no_tools {
                Vec::new()
            } else {
                admitted
                    .as_ref()
                    .map(|a| {
                        a.tools
                            .iter()
                            .flat_map(|(_, names)| names.clone())
                            .collect()
                    })
                    .unwrap_or_default()
            };
            super::structured::admit(request, &tools)?;
        }
        let key = format!("runner:{session_ref}:{lineage_no}");
        let agent = crate::session_events::session_agent(scope.as_ref(), binding.stamp.as_ref());
        let structured = structured
            .as_ref()
            .map(|request| {
                super::structured::Frozen::new_for_journal(
                    request,
                    selected_host.journal_ordered_submits(session_ref, None),
                )
            })
            .transpose()?;
        let in_place = selected_host.reinstalls_in_place();
        let serves_admitted = selected_host.serves_admitted_tools();
        let open_surface = serves_admitted.then(|| {
            let mut surface = json!({
                "generation": admitted.as_ref().map_or(0, |a| a.baseline.applied_generation),
                "system_text": bootstrap.system,
                "tools": admitted.as_ref().filter(|_| !limits.no_tools)
                    .map(|a| a.tool_definitions.as_slice()).unwrap_or_default(),
            });
            if let Some(frozen) = &structured {
                surface = super::structured::apply_surface(surface, frozen);
            }
            serde_json::from_value(surface).expect("admission constructs a launch surface")
        });
        let records_billing_owner = selected_host.records_billing_owner();
        let launch = host::Launch {
            session_ref: session_ref.to_owned(),
            project_root: translated
                .as_ref()
                .and_then(|(intent, _)| intent.claude_project.clone())
                .unwrap_or_else(|| project_root.clone()),
            model,
            variant,
            bootstrap: bootstrap.into(),
            selections: admitted
                .as_ref()
                .map(|a| a.selections.clone())
                .unwrap_or_default()
                .into(),
            scope,
            native_id,
            server,
            open_id,
            no_tools: limits.no_tools,
            submit: None,
            agent,
            host_text_rules: selected_host.host_text_rules(),
            private_host_paths,
            owner_session: records_billing_owner.then(|| binding.identity.session.clone()),
            owner_principal: records_billing_owner
                .then(|| match binding.attested() {
                    Some(subc_protocol::Principal::Reserved { module_id }) => {
                        Some(module_id.clone())
                    }
                    Some(subc_protocol::Principal::Direct) => Some(crate::MODULE_ID.to_owned()),
                    _ => None,
                })
                .flatten(),
            open_surface,
        };
        let offered = admitted
            .as_ref()
            .map(|a| a.tools.clone())
            .unwrap_or_default();
        // The plan's senders and readers are checked before the host is asked for anything,
        // so a plan refused for them leaves no host session behind.
        let senders = delivery::plan_senders(
            &object,
            super::groups_for_harness(&binding.identity.harness),
        )?;
        let readers = delivery::plan_readers(&object)?;
        // The launch's outcome is kept even when the session changed while the host
        // launched it, so a session the launch made is not left behind by the refusal.
        let mut outcome = None;
        let launching = self
            .session_io(session_ref, guard, async {
                outcome = Some(
                    selected_host
                        .launch(&key, &launch, binding.stamp.as_ref())
                        .await,
                );
            })
            .await;
        let launched = match (launching, outcome) {
            (Ok(()), Some(launched)) => {
                launched.map_err(|reply| launch_refusal(reply, &offered))?
            }
            (Err(error), Some(Ok(launched))) => {
                self.abandon_launch(session_ref, guard, selected_host, &key, &launched)
                    .await;
                return Err(error.into());
            }
            (Err(error), _) => return Err(error.into()),
            (Ok(()), None) => unreachable!("session_io awaits the launch to its end"),
        };
        if tier_after_launch {
            self.check_launched_tier(
                session_ref,
                guard,
                binding.harness(),
                selected_host,
                &key,
                &launch,
                &launched,
                starting_tier,
            )
            .await?;
        }
        clock.step("launch");
        // A host that serves admission's own tools (`serves_admitted_tools`) runs them in
        // the module: there is no second fetch to drift.
        let mut launched = launched;
        if serves_admitted {
            launched.registrations = admitted
                .as_ref()
                .map(|admitted| in_place_registrations(&admitted.tools, &admitted.selections))
                .unwrap_or_default();
        }
        // A host that serves admission's tools also needs them after relaunch, even
        // when it reinstalls by replacing its process rather than updating it in place.
        let host_tools = admitted
            .as_ref()
            .filter(|_| in_place || serves_admitted)
            .map(|admitted| json!(admitted.tool_definitions));
        // The host registers the plan's tools from its own fetch. If it registered other
        // names than admission froze, the plan changed in between: refuse, and leave no
        // host behind.
        for (provider, names) in &offered {
            let registered: Vec<&String> = launched
                .registrations
                .iter()
                .filter(|r| &r.module_id == provider)
                .flat_map(|r| r.names.iter())
                .collect();
            if registered
                .iter()
                .map(|s| s.as_str())
                .collect::<std::collections::BTreeSet<_>>()
                != names.iter().map(String::as_str).collect()
            {
                self.abandon_launch(session_ref, guard, selected_host, &key, &launched)
                    .await;
                return Err(Refusal::new(
                    errors::PLAN_STALE,
                    "the host registered different tools than admission fetched",
                    Some(
                        json!({"differences": [{"kind": "tools", "provider": provider, "missing": names, "unexpected": registered}]}),
                    ),
                ));
            }
        }
        // What a refusal before the record is written undoes (`abandon_launch`).
        let undo = launched.clone();
        let rich_ui = admitted
            .as_ref()
            .and_then(|admitted| admitted.rich_ui.clone());
        let rich_ui_answers = admitted
            .as_ref()
            .map(|admitted| admitted.rich_ui_answers.clone())
            .unwrap_or_default();
        let reference_slots = admitted
            .as_ref()
            .map(|admitted| admitted.reference_slots.clone())
            .unwrap_or_default();
        let tool_catalogs = admitted
            .as_ref()
            .map(|admitted| admitted.tool_catalogs.clone())
            .unwrap_or_default();
        let tools_digest = admitted
            .as_ref()
            .map(|admitted| admitted.tools_digest.clone());
        let routes = admitted.as_ref().map(|admitted| admitted.routes.clone());
        let mut baseline = match admitted {
            Some(admitted) => admitted.baseline,
            None => Baseline::plan_less(
                launched
                    .registrations
                    .iter()
                    .flat_map(|r| r.names.clone())
                    .collect(),
            ),
        };
        // The change rungs this session supports, stated from admission on.
        baseline.rungs = Some(super::session_change::supported_rungs(binding.harness()));
        super::session_change::declare_mid_run_apply(
            &mut baseline,
            binding.harness(),
            selected_host.as_ref(),
            &launch,
        );
        let now = self.now();
        let owner = Owner {
            principal: binding
                .attested()
                .cloned()
                .expect("admission requires an attested caller"),
            scope_owner: binding.stamp.as_ref().map(|s| s.owner.clone()),
        };
        let mut frozen: Map<String, Value> = FROZEN_FIELDS
            .iter()
            .filter_map(|f| {
                object
                    .get(*f)
                    .filter(|v| !v.is_null())
                    .map(|v| ((*f).to_owned(), v.clone()))
            })
            .collect();
        frozen.extend(super::run_params::frozen(&limits));
        if let Some(host_tools) = host_tools {
            frozen.insert(super::session_change::HOST_TOOLS.into(), host_tools);
        }
        if let Some(routes) = routes.as_ref() {
            crate::native_tools::tool_routes::freeze(&mut frozen, routes);
        }
        super::rich_ui::freeze(&mut frozen, rich_ui.as_ref());
        super::rich_ui::freeze_answers(
            &mut frozen,
            &rich_ui_answers,
            plan_identity.as_deref(),
            baseline.applied_generation,
        );
        super::cache_policy::accept(&mut frozen, cache.as_ref());
        let lineage = imported_pi
            .map(|(_, (lineage, _))| lineage)
            .unwrap_or_else(|| {
                format!(
                    "lin_{}",
                    short(&format!(
                        "{session_ref}:{lineage_no}:{}",
                        launched.session.native_id.0
                    ))
                )
            });
        let mut launch = launch;
        launch.native_id = Some(launched.session.native_id.clone());
        launch.private_host_paths = launched.private_host_paths;
        launch.open_surface = None;
        let session = SessionRecord {
            harness: binding.harness().to_owned(),
            project_root,
            session: binding.identity.session.clone(),
            lineage: lineage.clone(),
            lineage_no,
            history_version: self.history_floor(session_ref),
            owner,
            head_scope: binding
                .stamp
                .as_ref()
                .is_some_and(|stamp| stamp.kind == subc_protocol::scope::ScopeKind::Head),
            key,
            launch,
            launch_commit: launched.commit,
            host: Some(launched.session),
            content: launched.content,
            registrations: launched.registrations,
            // A session admitted without a plan names no providers; its plan view is
            // refused for having no plan, not for these.
            registrations_generation: Some(baseline.applied_generation),
            plan_identity,
            senders: senders.into(),
            readers,
            turn_end_word,
            reply_method,
            baseline,
            admission_send_id: send_id.clone(),
            frozen: frozen.into(),
            retention,
            retention_policy: retention_policy.map(super::retention::FrozenPolicy::starter),
            released: None,
            last_activity: now,
            parked: false,
            parked_recovery: false,
            restore_recovery: false,
            launches: 1,
            expired_at: None,
            compaction: compaction_item,
            serving_facts,
            lineage_generation: self.store.lineage_floor(),
            host_model: launched.model,
            head_selection: {
                let mut selection = super::head_selection::HeadSelection::default();
                selection.plan_accepted(plan_model, now);
                selection
            },
            render_tags: false,
            ended_reason: None,
            relaunch_failure: None,
            tool_result_step: None,
            turn_notes: Default::default(),
            incarnation: super::new_incarnation(),
            head: head.is_some(),
            hosted_since: head.is_some().then(|| self.now()),
            awaiting_adopt: head.is_some(),
            change: Box::new(super::session_change::ChangeState {
                tools_digest,
                plan_without_effort,
                ..Default::default()
            }),
            step_items,
            imported_calls: Vec::new(),
            excluded_message_ids: Default::default(),
            // Set by the store when it writes a new record (`Tx::put_session`).
            serves_server_fallback: false,
        };
        if head.is_some() {
            // Until the record is written, a refusal undoes the launch, so a refused start
            // leaves no host session behind (llm-runner §9.5.1).
            let mut declared = Ok(());
            #[cfg(any(test, feature = "test-seams"))]
            if REFUSE_AFTER_LAUNCH.lock().unwrap().remove(session_ref) {
                declared = Err(Refusal::transient(
                    "a test refused the start after its host launched it",
                ));
            }
            // A host that declares its sessions elsewhere does so before the record lands,
            // so a failed declaration leaves nothing recorded and a retried start redoes it.
            if let (Ok(()), Some(handle)) = (&declared, &session.host) {
                declared = selected_host
                    .session_recorded(
                        &session.key,
                        session_ref,
                        &session.session,
                        &handle.id,
                        &session.owner.principal,
                        true,
                    )
                    .map_err(|error| {
                        Refusal::transient(&format!(
                            "the host couldn't declare the session: {error}"
                        ))
                    });
            }
            if let Err(refusal) = declared {
                self.abandon_launch(session_ref, guard, selected_host, &session.key, &undo)
                    .await;
                return Err(refusal);
            }
            if let Some((intent, Some(ready))) = &translated {
                if let Err(refusal) = self
                    .validate_move_attachment(intent, ready, session.content.as_ref())
                    .await
                {
                    self.abandon_launch(session_ref, guard, selected_host, &session.key, &undo)
                        .await;
                    return Err(refusal);
                }
            }
            // Host start applies the plan and starts the host; it writes no message and
            // starts no run.
            let now = self.now();
            let import_facts = if imported.is_some() {
                match self.compaction_facts(&session).await {
                    Ok(Some(facts)) => Some(facts),
                    result => {
                        self.abandon_launch(session_ref, guard, selected_host, &session.key, &undo)
                            .await;
                        return Err(result
                            .err()
                            .unwrap_or_else(import::admission::compaction_unavailable));
                    }
                }
            } else {
                None
            };
            let mut rejected = None;
            let write = || {
                self.store.write(session_ref, |tx| {
                    tx.activate_setup_lifetime(&session.lineage)?;
                    tx.put_session(&session, now)?;
                    // Prefrontal's head start creates the receiver record with its local plan.
                    // The portable indexes must land with it, before any driver can ingest.
                    let lineage = if moving.is_some() || translated.is_some() || imported.is_some()
                    {
                        crate::agent_data::receive::take_pending(tx.tx, session_ref)?;
                        if let Some((intent, _)) = &translated {
                            super::harness_move::commit(tx.tx, intent)?;
                        }
                        tx.session::<SessionRecord>()?
                            .ok_or(rusqlite::Error::InvalidQuery)?
                            .lineage
                    } else {
                        session.lineage.clone()
                    };
                    let views = imported
                        .as_ref()
                        .zip(import_facts.as_ref())
                        .map(|(imported, facts)| {
                            imported.apply(tx.tx, session_ref, facts, &mut rejected)
                        })
                        .transpose()?;
                    tx.save_tool_catalogs(
                        self.discovers_tools_on(&session.harness),
                        session.baseline.applied_generation,
                        session.baseline.applied_generation,
                        &tool_catalogs,
                        now,
                    )?;
                    tx.put_output_ref_catalog(
                        session.plan_identity.as_deref().unwrap_or_default(),
                        &reference_slots,
                    )?;
                    tx.reset_user_commands(interactive)?;
                    tx.event(json!({"event": "host_started", "lineage_id": lineage}));
                    Ok(views)
                })
            };
            let written = self.commit_head_start(session_ref, imported.is_some(), write);
            if let Err(error) = written {
                self.abandon_launch(session_ref, guard, selected_host, &session.key, &undo)
                    .await;
                return Err(rejected.unwrap_or_else(|| error.into()));
            }
            self.publish_billing_change(None, &session).await?;
            return Ok(json!({"started": true}));
        }
        // The session need not be stored to open its scoped provider routes. Use the
        // admitted record so the first prompt has the same hook identity as later ones,
        // and undo the launch if a hook refuses before anything is written.
        let prompt = if session.step_items.is_empty() {
            prompt
        } else {
            let transformed = self
                .session_io_host(
                    session_ref,
                    guard,
                    self.pre_user_prompt(&session, prompt, Some(delivery.as_str())),
                )
                .await
                .map_err(Refusal::from)
                .and_then(|prompt| prompt);
            match transformed {
                Ok(prompt) => prompt,
                Err(refusal) => {
                    self.abandon_launch(session_ref, guard, selected_host, &session.key, &undo)
                        .await;
                    return Err(refusal);
                }
            }
        };
        clock.step("pre_user");
        // The line is logged here, before the send is written: what the send's `prepare`
        // part holds beyond it is the first send's own checks and its run's setup.
        drop(clock);
        self.accept_boxed(
            session_ref,
            session,
            prompt,
            send_id,
            delivery,
            fields,
            None,
            ordered,
            None,
            super::directives::requested(&object)?,
            client_message_id(&object)?,
            route_decision_id(&object)?,
            tier,
            binding.spend_agent(),
            first_model,
            structured,
            Some(interactive),
            Some((reference_slots, tool_catalogs)),
            super::attachments::upload_ids(&object)?,
            message_marks(
                binding,
                super::groups_for_harness(binding.harness()),
                &object,
            )?,
            guard,
            send_gate,
        )
        .await
    }

    /// Boxed for the same stack-copy reason as [`Self::admit_boxed`].
    #[allow(clippy::too_many_arguments)]
    fn follow_boxed<'a>(
        &'a self,
        binding: &'a Binding,
        session_ref: &'a str,
        session: SessionRecord,
        object: Map<String, Value>,
        prompt: String,
        send_id: String,
        delivery: String,
        retention: Option<u64>,
        fields: BTreeMap<String, String>,
        ordered: Option<delivery::OrderedSend>,
        policy: Box<delivery::PreparedPolicy>,
        guard: &'a mut Option<super::session_lock::SessionGuard>,
        send_gate: &'a mut Option<tokio::sync::OwnedMutexGuard<()>>,
    ) -> Pin<Box<dyn Future<Output = Result<Value, Refusal>> + Send + 'a>> {
        Box::pin(self.follow(
            binding,
            session_ref,
            session,
            object,
            prompt,
            send_id,
            delivery,
            retention,
            fields,
            ordered,
            policy,
            guard,
            send_gate,
        ))
    }

    fn check_follow_plan(
        &self,
        session: &SessionRecord,
        object: &Map<String, Value>,
    ) -> Result<(), Refusal> {
        if let Some(reason) = &session.ended_reason {
            return Err(Refusal::new("session_ended", reason, None));
        }
        if let Some(plan) = object.get("plan").filter(|p| !p.is_null()) {
            let plan = plan.as_object().ok_or_else(|| Refusal::invalid("plan"))?;
            let sent = plan::identity(plan)?;
            // The caller may name either the applied plan or the latest accepted one.
            let accepted = session
                .change
                .pending
                .as_ref()
                .map(|p| p.plan_identity.as_str());
            if let Err(detail) = cortexkit_role_llm_runner::session_change::check_send_drift(
                session.plan_identity.as_deref(),
                accepted,
                &sent,
            ) {
                return Err(Refusal::new(
                    errors::PLAN_DRIFT,
                    "the plan differs from the one the session froze",
                    Some(json!(detail)),
                ));
            }
        }
        Ok(())
    }

    fn check_follow_settings(
        &self,
        session: &SessionRecord,
        object: &Map<String, Value>,
        retention: Option<u64>,
    ) -> Result<(), Refusal> {
        // The run's model selection has its own check on harnesses that allow it.
        let head_selection = self.declares_head_selection(&session.harness);
        for field in FROZEN_FIELDS {
            if head_selection && *field == "model" {
                continue;
            }
            if let Some(value) = object.get(*field).filter(|v| !v.is_null()) {
                if session.frozen.get(*field) != Some(value) {
                    return Err(Refusal::invalid(*field));
                }
            }
        }
        super::run_params::check_follow(object, &session.frozen)?;
        if let Some(seconds) = retention {
            let limits = Retention::new(RETENTION_MAX_SECONDS, RETENTION_DELETE_WITHIN_MS);
            let check = cortexkit_role_llm_runner::send::SendRequest::new("", "")
                .with_retention(seconds)
                .check_retention(Some(&limits), Some(session.retention));
            if let Err(detail) = check {
                return Err(Refusal::new(
                    errors::INVALID_PARAMS,
                    "retention may only be shortened",
                    Some(
                        serde_json::to_value(detail)
                            .unwrap_or_else(|_| json!({"field": "retention"})),
                    ),
                ));
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn follow(
        &self,
        binding: &Binding,
        session_ref: &str,
        mut session: SessionRecord,
        object: Map<String, Value>,
        prompt: String,
        send_id: String,
        delivery: String,
        retention: Option<u64>,
        fields: BTreeMap<String, String>,
        ordered: Option<delivery::OrderedSend>,
        policy: Box<delivery::PreparedPolicy>,
        guard: &mut Option<super::session_lock::SessionGuard>,
        send_gate: &mut Option<tokio::sync::OwnedMutexGuard<()>>,
    ) -> Result<Value, Refusal> {
        self.check_follow_plan(&session, &object)?;
        // A change waiting for a run boundary applies before this send starts a run. Boxed,
        // so its restart path doesn't enlarge every send's future; skipped without a read
        // when nothing is pending.
        // Reloaded whether or not it applied: a failed restart records its failure, which
        // decides below whether a required change ends this send's run.
        if session.change.pending.is_some() || session.change.flush_requested {
            Box::pin(self.apply_change_at_send(session_ref, guard)).await?;
            session = self
                .session(session_ref)?
                .ok_or_else(|| Refusal::transient("session vanished while applying a change"))?;
        }
        // The record as this send read it. The send waits on its host below without the
        // session's lock, so it writes back only the members it changes from here on
        // ([`RecordPatch`]), never this copy whole.
        let read = Box::new(session.clone());
        session.observe_head_scope(binding.stamp.as_ref());
        self.check_follow_settings(&session, &object, retention)?;
        if let Some(policy) = super::retention::decode_policy(binding, &object)? {
            session.retention_policy = Some(super::retention::FrozenPolicy::starter(policy));
        }
        let head_selection = self.declares_head_selection(&session.harness);
        let send_model = if head_selection {
            // Only between runs: a run's own switch may still be on its way to the host.
            let between_runs = self
                .store
                .snapshot(session_ref, |tx| tx.live_runs::<Value>())?
                .is_empty();
            if between_runs {
                self.note_host_switch(session_ref, guard, &mut session)
                    .await?;
            }
            self.send_model(session_ref, guard, &object, &session)
                .await?
        } else {
            None
        };
        if let Some(seconds) = retention {
            session.retention = Some(seconds);
        }
        session.last_activity = self.now();
        // A session admitted before its launch recorded an agent learns it from the next
        // send whose stamp names one for the session's own scope, so the next relaunch's
        // events carry it.
        if session.launch.agent.is_none() {
            session.launch.agent = crate::session_events::session_agent(
                session.launch.scope.as_ref(),
                binding.stamp.as_ref(),
            );
        }
        self.follow_scope(session_ref, &mut session, binding);
        let structured = self.structured_admit(binding, &object, Some(&session))?;
        self.accept_boxed(
            session_ref,
            session,
            prompt,
            send_id,
            delivery,
            fields,
            Some(read),
            ordered,
            Some((binding, policy)),
            super::directives::requested(&object)?,
            client_message_id(&object)?,
            route_decision_id(&object)?,
            super::service_tier::parse(&object)?,
            binding.spend_agent(),
            send_model,
            structured,
            None,
            None,
            super::attachments::upload_ids(&object)?,
            message_marks(
                binding,
                super::groups_for_harness(binding.harness()),
                &object,
            )?,
            guard,
            send_gate,
        )
        .await
    }

    /// Boxed for the same stack-copy reason as [`Self::admit_boxed`].
    #[allow(clippy::too_many_arguments)]
    fn accept_boxed<'a>(
        &'a self,
        session_ref: &'a str,
        session: SessionRecord,
        prompt: String,
        send_id: String,
        delivery: String,
        fields: BTreeMap<String, String>,
        read: Option<Box<SessionRecord>>,
        ordered: Option<delivery::OrderedSend>,
        policy: Option<(&'a Binding, Box<delivery::PreparedPolicy>)>,
        directives: Option<Vec<cortexkit_role_llm_runner::directives::DirectiveName>>,
        client_message_id: Option<String>,
        route_decision_id: Option<String>,
        tier: Option<super::service_tier::ServiceTier>,
        agent_id: Option<String>,
        send_model: Option<RunModel>,
        structured_request: Option<super::structured::Frozen>,
        interactive: Option<bool>,
        plan_catalogs: Option<AdmissionCatalogs>,
        uploads: Vec<String>,
        marks: cortexkit_role_llm_runner::message_marks::MessageMarks,
        guard: &'a mut Option<super::session_lock::SessionGuard>,
        send_gate: &'a mut Option<tokio::sync::OwnedMutexGuard<()>>,
    ) -> Pin<Box<dyn Future<Output = Result<Value, Refusal>> + Send + 'a>> {
        Box::pin(self.accept(
            session_ref,
            session,
            prompt,
            send_id,
            delivery,
            fields,
            read,
            ordered,
            policy,
            directives,
            client_message_id,
            route_decision_id,
            tier,
            agent_id,
            send_model,
            structured_request,
            interactive,
            plan_catalogs,
            uploads,
            marks,
            guard,
            send_gate,
        ))
    }

    /// Find the run a send using `steer` delivery can join, including a pending run
    /// whose prompt was handed off before its first model request or user row appeared.
    fn send_run_boundary(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<SendRunBoundary, Refusal> {
        let live: Vec<super::read::RunMeta> = self.store.read(session_ref, |tx| tx.live_runs())?;
        let live: Vec<_> = live
            .into_iter()
            .filter(|run| run.lineage == session.lineage)
            .collect();
        let drain = self.host_drain_phase(session);
        let boundary = |active| SendRunBoundary {
            active,
            drain,
            idle: live.is_empty(),
        };
        if drain == Some(super::host_drain::Phase::Stopping) {
            return Ok(boundary(None));
        }
        if let Some(active) = live.iter().rev().find(|run| run.state == "active") {
            let run = self.store.read(session_ref, |tx| tx.run(&active.run_id))?;
            return Ok(boundary(run));
        }
        for run in live.iter().rev().filter(|run| run.state == "pending") {
            let deliveries = self.store.read(session_ref, |tx| {
                // A queue entry without a handoff doesn't make a run joinable. Only
                // the starter and any previously joined steers can prove handoff.
                let steers = tx.run_steers(&run.run_id)?;
                let mut deliveries = Vec::new();
                for id in std::iter::once(&run.send_id).chain(&steers) {
                    if let Some(send) = tx
                        .send::<SendRecord>(id)?
                        .filter(|send| send.lineage == run.lineage && send.run_id == run.run_id)
                    {
                        deliveries.push(DeliveryId(send.delivery_id));
                    }
                }
                Ok(deliveries)
            })?;
            if deliveries.iter().any(|id| {
                self.receipts
                    .record(id)
                    .ok()
                    .flatten()
                    .is_some_and(|receipt| {
                        matches!(
                            receipt.state,
                            ReceiptState::HandedToHost
                                | ReceiptState::OutcomeUnknown
                                | ReceiptState::Landed { .. }
                        )
                    })
            }) {
                let run = self.store.read(session_ref, |tx| tx.run(&run.run_id))?;
                return Ok(boundary(run));
            }
        }
        Ok(boundary(None))
    }

    /// Refuse a send whose turn could not start because the model catalog is withdrawn,
    /// can't be checked or can't be read again, before anything is recorded for it. A send
    /// that may join the turn in progress is accepted, because it starts no turn. So is one
    /// whose program only has to be replaced: it waits for the replacement, as it does while
    /// a host update drains.
    async fn check_catalog_trust(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        harness: &str,
        live: Option<&SessionRecord>,
        delivery: &str,
        ordered: Option<&delivery::OrderedSend>,
    ) -> Result<(), Refusal> {
        use super::catalog_trust::TrustRefusal;
        let host = match live {
            Some(session) => self.host_for(session)?,
            None => self.host_for_harness(harness)?,
        };
        let refusal = self
            .catalog_start_refusal(session_ref, guard, &**host, live)
            .await?;
        let Some(refusal) = refusal.filter(|refusal| *refusal != TrustRefusal::Changed) else {
            return Ok(());
        };
        if let Some(session) = live {
            let active = self.send_run_boundary(session_ref, session)?.active;
            if active.is_some()
                && (delivery == "steer" || super::service_tier::has_joining_mode(ordered))
            {
                return Ok(());
            }
        }
        tracing::info!(target: "runner", session = session_ref, reason = refusal.reason(),
            "a send was refused: the model catalog's trust state allows no new turn");
        Err(refusal.refusal())
    }

    #[allow(clippy::too_many_arguments)]
    async fn check_attachment_target(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        read: Option<&SessionRecord>,
        delivery: &str,
        ordered: Option<&delivery::OrderedSend>,
        send_model: Option<&RunModel>,
        policy: Option<(&Binding, &delivery::PreparedPolicy)>,
        uploads: &[String],
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<AttachmentTarget, Refusal> {
        let current = if let Some(read) = read {
            let mut current = Box::new(
                self.session(session_ref)?
                    .ok_or_else(|| Refusal::transient("session record missing"))?,
            );
            let before = (
                current.host_model.clone(),
                current.head_selection.current.clone(),
            );
            RecordPatch::between(read, session).apply(&mut current);
            Some((current, before))
        } else {
            None
        };
        let session = current.as_ref().map_or(session, |(current, _)| current);
        let target = || {
            let boundary = self.send_run_boundary(session_ref, session)?;
            let active = boundary.active.as_ref();
            let joined = active.filter(|_| may_join(active, delivery, ordered));
            Ok::<_, Refusal>(attachment_target(
                session,
                joined,
                starting_model(session, send_model).as_ref(),
            ))
        };
        let checked = target()?;
        let input = self
            .session_io_host(
                session_ref,
                guard,
                self.model_input_cached(session, checked.model.as_ref()),
            )
            .await??;
        if let Some((_, (host_model, selection))) = &current {
            let latest = self
                .session(session_ref)?
                .ok_or_else(|| Refusal::transient("session record missing"))?;
            if &latest.host_model != host_model
                || &latest.head_selection.current != selection
                || target()? != checked
            {
                return Err((Box::new(super::io_phase::Stale) as crate::Error).into());
            }
            if let Some((binding, policy)) = policy {
                policy.check_current(binding, &latest)?;
            }
        }
        for (mime, _) in self.upload_facts(session_ref, uploads)? {
            super::attachments::check_model(&input, &mime, &session.harness)?;
        }
        Ok(checked)
    }

    /// Write the send, its run and the session in one transaction, then hand the prompt
    /// to the host. The reply follows the write: a crash after it is recovered by the
    /// watcher, which hands over any accepted send that has no receipt yet.
    #[allow(clippy::too_many_arguments)]
    async fn accept(
        &self,
        session_ref: &str,
        mut session: SessionRecord,
        prompt: String,
        send_id: String,
        delivery: String,
        fields: BTreeMap<String, String>,
        read: Option<Box<SessionRecord>>,
        ordered: Option<delivery::OrderedSend>,
        policy: Option<(&Binding, Box<delivery::PreparedPolicy>)>,
        directives: Option<Vec<cortexkit_role_llm_runner::directives::DirectiveName>>,
        client_message_id: Option<String>,
        route_decision_id: Option<String>,
        tier: Option<super::service_tier::ServiceTier>,
        agent_id: Option<String>,
        send_model: Option<RunModel>,
        structured_request: Option<super::structured::Frozen>,
        interactive: Option<bool>,
        plan_catalogs: Option<AdmissionCatalogs>,
        uploads: Vec<String>,
        marks: cortexkit_role_llm_runner::message_marks::MessageMarks,
        guard: &mut Option<super::session_lock::SessionGuard>,
        send_gate: &mut Option<tokio::sync::OwnedMutexGuard<()>>,
    ) -> Result<Value, Refusal> {
        // `read` is the record a later send read before waiting on the host; the first
        // send of a session makes its record, so it has none.
        let first = read.is_none();
        if first && interactive.is_none() {
            return Err(super::user_commands::missing_policy());
        }
        // Observation can write pending host progress. Refuse incompatible media
        // against the current run boundary before asking the host to settle it.
        let checked_attachments = if uploads.is_empty() {
            None
        } else {
            Some(
                Box::pin(
                    self.check_attachment_target(
                        session_ref,
                        &session,
                        read.as_deref(),
                        &delivery,
                        ordered.as_ref(),
                        send_model.as_ref(),
                        policy
                            .as_ref()
                            .map(|(binding, policy)| (*binding, policy.as_ref())),
                        &uploads,
                        guard,
                    ),
                )
                .await?,
            )
        };
        // The host can finish between owner requests: a legacy steer is refused while the
        // run it would join is ending (`refuse_steer_while_run_ends`), then the session is
        // observed so the steer chooses between joining and starting a run on fresh state.
        // `base` is then the record as stored, which this send's own changes are written
        // onto: anything another operation committed while the send waited on the host
        // (a plan change's model selection, say) stays.
        let base = match read {
            None => None,
            Some(read) => {
                // What the send changed on its copy so far (see `follow`): the agent and
                // the newer scope version (`launch.agent`, `launch.scope`) that the daemon's
                // stamp on the send's route named; a model the host switched to on its own;
                // the send's retention.
                let changes = RecordPatch::between(&read, &session);
                if delivery == "steer" && ordered.is_none() {
                    Box::pin(self.refuse_steer_while_run_ends(session_ref, guard)).await?;
                }
                self.observe_locked(session_ref, guard).await;
                let base = Box::new(
                    self.session(session_ref)?
                        .ok_or_else(|| Refusal::transient("session record missing"))?,
                );
                session = (*base).clone();
                changes.apply(&mut session);
                session.last_activity = self.now();
                Some(base)
            }
        };
        // A required plan change whose host restart failed at this boundary: nothing runs
        // on the old definitions, so this send's run ends `error` with
        // `host_relaunch_failed`, and the change stays pending for the next boundary.
        // A host that installs changes itself retries a failed one at the run's own start,
        // so the send is delivered and that handshake decides; one that installs them
        // between runs (`Host::applies_between_runs`) tried just now, before this send.
        //
        // A send to a session whose host could not be relaunched at all also ends its run
        // `error` with `host_relaunch_failed`: the wake above tried the relaunch again,
        // and the session stays for a later send to retry.
        let relaunch_failed = if let Some(reason) = &session.relaunch_failure {
            Some(reason.clone())
        } else if self
            .tool_change_at_run_start(&session)
            .is_some_and(|pending| pending.required)
            || (self.host_for(&session)?.reinstalls_in_place()
                && !self.host_for(&session)?.applies_between_runs())
        {
            None
        } else {
            super::session_change::required_relaunch_failure(&session)
        };
        if !first {
            let current = self
                .session(session_ref)?
                .ok_or_else(|| Refusal::transient("session record missing"))?;
            if (current.parked && current.relaunch_failure.is_none())
                || current.parked_recovery
                || current.ended_reason.is_some()
                || current.expired_at.is_some()
                || current.lineage != session.lineage
                || current.host.as_ref().map(|host| &host.id)
                    != session.host.as_ref().map(|host| &host.id)
            {
                return Err(Refusal::transient(
                    "private host changed during send preparation",
                ));
            }
            if let Some((binding, policy)) = policy {
                policy.check_current(binding, &current)?;
            }
        }
        // Only the history line's runs in progress can be joined: they're read through
        // their own index, and only the one joined is loaded whole.
        let SendRunBoundary {
            active,
            drain,
            idle,
        } = self.send_run_boundary(session_ref, &session)?;
        let sender = serde_json::from_str::<Vec<String>>(&send_id)
            .ok()
            .and_then(|v| v.first().cloned());
        // An idle legacy queue send already starts a run with its own identity.
        // For a host that needs runner-side queuing, defer naming a run for this
        // send until the host is ready to start another turn.
        let queue_waits = active.is_some();
        #[cfg(any(test, feature = "test-support", feature = "test-seams"))]
        let queue_waits = queue_waits || super::test_queue::held(session_ref);
        let held_for_update = drain.is_some() && !(delivery == "steer" && active.is_some());
        let ordered = if ordered.is_none()
            && (held_for_update
                || (delivery == "queue"
                    && queue_waits
                    && self.host_for(&session)?.runner_holds_queued_sends()))
        {
            Some(delivery::idle_start(sender.clone().ok_or_else(|| {
                Refusal::transient("accepted send has no sender identity")
            })?))
        } else {
            ordered
        };
        let delivery = if ordered.is_some() {
            String::new()
        } else {
            delivery
        };
        let joins = delivery == "steer" && active.is_some();
        let may_join = may_join(active.as_ref(), &delivery, ordered.as_ref());
        if may_join
            && directives
                .as_ref()
                .is_some_and(|names| names != &active.as_ref().expect("joining run").directives)
        {
            return Err(Refusal::invalid("directives"));
        }
        // A run keeps the decision it started under: a joining send may omit it, but
        // may not name another one.
        if may_join {
            if structured_request.as_ref().is_some_and(|sent| {
                Some(sent)
                    != active
                        .as_ref()
                        .and_then(|run| run.structured_request.as_ref())
            }) {
                return Err(Refusal::invalid("structured_output"));
            }
            let mut request = cortexkit_role_llm_runner::send::SendRequest::new("", "");
            request.route_decision_id = route_decision_id.clone();
            // `Some(None)`: the active run started without a decision, so naming one
            // now is a different value too.
            let running = active.as_ref().map(|run| run.route_decision_id.as_deref());
            request
                .check_route_decision_id(running)
                .map_err(Refusal::invalid)?;
            // Likewise the model: a joining send may omit it, but not name another one.
            if send_model.is_some()
                && active.as_ref().and_then(|run| run.model.as_ref()) != send_model.as_ref()
            {
                return Err(Refusal::invalid("model"));
            }
        }
        // The model a run started now runs under: the send's own, else the session's
        // selection (both only on a harness with head selection).
        let run_model = starting_model(&session, send_model.as_ref());
        let requested_tier = match active
            .as_ref()
            .filter(|_| may_join || super::service_tier::has_joining_mode(ordered.as_ref()))
        {
            Some(run) => super::service_tier::joining(tier, run.requested_tier)?,
            None if first => tier.unwrap_or_else(|| session.head_selection.default_tier()),
            None if ordered.is_some() && tier.is_none() => Default::default(),
            None => {
                self.check_follow_tier(session_ref, guard, &session, run_model.as_ref(), tier)
                    .await?
            }
        };
        // The run a legacy steer could join at preflight may have ended in observation.
        if session.harness == crate::runner::host::OPENCODE2
            && !joins
            && can_start_run(ordered.as_ref())
            && run_model.is_none()
            && !has_recorded_model(&session)
            && !self.host_for(&session)?.has_configured_model()
        {
            return Err(Refusal::invalid("model"));
        }
        if let Some(checked) = checked_attachments {
            let joined = active.as_ref().filter(|_| may_join);
            // Observation can replace the host or change which run owns the send.
            // Retry rather than accept it for a different target than we checked.
            if checked != attachment_target(&session, joined, run_model.as_ref()) {
                return Err((Box::new(super::io_phase::Stale) as crate::Error).into());
            }
            self.upload_facts(session_ref, &uploads)?;
        }
        if first {
            self.store.write(session_ref, |tx| {
                tx.activate_setup_lifetime(&session.lineage)
            })?;
        }
        if !joins && run_model.is_some() {
            session.head_selection.asked = run_model.clone();
        }
        let run_id = match (&active, joins) {
            (Some(active), true) => active.run_id.clone(),
            _ => format!(
                "run_{}",
                short(&format!("{session_ref}:{}:{send_id}", session.lineage))
            ),
        };
        let delivery_id = format!(
            "{DELIVERY_PREFIX}{session_ref}:{}:{}:{}",
            session.lineage_no,
            short(&send_id),
            if joins { "join" } else { "start" }
        );
        let mut ordered = ordered;
        if let Some(order) = ordered.as_mut() {
            order.proof_id = format!("landing_{}", short(&delivery_id));
        }
        let interrupting = delivery == "interrupt" && active.is_some();
        let interrupt_target = if interrupting {
            session
                .host
                .as_ref()
                .zip(active.as_ref())
                .and_then(|(native, run)| {
                    self.host_for(&session)
                        .ok()?
                        .held_identity(session.content.as_ref())
                        .map(|generation| InterruptTarget {
                            run_id: run.run_id.clone(),
                            native_session: native.id.clone(),
                            generation,
                        })
                })
        } else {
            None
        };
        let send = SendRecord {
            directives: directives.clone(),
            send_id: send_id.clone(),
            sender,
            lineage: session.lineage.clone(),
            fields,
            delivery: delivery.clone(),
            ordered,
            run_id: run_id.clone(),
            delivery_id,
            state: SendState::Accepted,
            delivered: None,
            first,
            accepted_at: self.now(),
            reconcile_deadline_ms: None,
            host_wait: None,
            send_awaits: None,
            prompt: Some(prompt.clone()),
            client_message_id,
            route_decision_id: route_decision_id.clone(),
            requested_tier: tier,
            agent_id,
            structured_request: structured_request.clone(),
            routing_checked: None,
            interrupt_target,
            interrupt_started: interrupting,
            model: (!joins).then(|| run_model.clone()).flatten(),
            notice_maps: marks.notice,
            marks,
            redelivered: false,
            pi_replay: None,
            not_delivered: None,
        };
        // No prompt reaches the host, and the run ends `error`, when a required plan
        // change's host restart failed, or when the plan names a compaction provider and
        // the session's host can't render its views. On a host that renders them, each
        // step asks for its view first and is refused there when none is managed.
        let mut send = send;
        let unmanaged = super::steps::compaction_unavailable(&session)
            .filter(|_| !self.implements_compaction_for(&session.harness));
        let blocked = relaunch_failed.is_some() || unmanaged.is_some();
        if blocked {
            send.prompt = None;
            send.delivery = if delivery.is_empty() {
                "queue".into()
            } else {
                delivery.clone()
            };
            send.delivered = Some(Delivered::new("not_sent"));
        }
        let joins = joins && !blocked;
        let interrupting = interrupting && !blocked;
        if blocked {
            send.interrupt_started = false;
            send.interrupt_target = None;
        }
        let now = self.now();
        // The send, its run and its events, written in the same transaction as the session.
        let record_send = |tx: &mut super::store::Tx<'_>,
                           session: &SessionRecord|
         -> rusqlite::Result<()> {
            if first {
                if let Some(interactive) = interactive {
                    tx.reset_user_commands(interactive)?;
                }
                if let Some((catalog, requests)) = &plan_catalogs {
                    tx.save_tool_catalogs(
                        self.discovers_tools_on(&session.harness),
                        session.baseline.applied_generation,
                        session.baseline.applied_generation,
                        requests,
                        self.now(),
                    )?;
                    tx.put_output_ref_catalog(
                        session.plan_identity.as_deref().unwrap_or_default(),
                        catalog,
                    )?;
                }
                tx.event(json!({"event": "admitted", "lineage_id": session.lineage}));
            }
            if let Some(order) = &send.ordered {
                // Only a send still waiting can be replaced, so the waiting ones are read
                // through their own index.
                let previous: Vec<SendRecord> = tx.live_sends()?;
                for mut old in previous {
                    if old.lineage == session.lineage
                        && old.state == SendState::Accepted
                        && old.delivery.is_empty()
                        && old.ordered.as_ref().is_some_and(|o| {
                            cortexkit_role_llm_runner::delivery_order::replaces(
                                &order.sender,
                                order.dedupe_key.as_deref(),
                                &o.sender,
                                o.dedupe_key.as_deref(),
                                false,
                            )
                        })
                    {
                        old.state = SendState::Superseded;
                        old.prompt = None;
                        tx.put_send(&old.send_id, &old)?;
                        tx.event(json!({"event": "send_superseded", "send_id": old.send_id}));
                    }
                }
            }
            tx.put_send(&send_id, &send)?;
            if !blocked && !joins {
                if let Some(wait) = self.admitted_drain_wait(session, &send, active.is_some()) {
                    tx.set_send_awaits(&send_id, Some(&wait))?;
                }
            }
            tx.send_uploads(&send.delivery_id, &uploads)?;
            tx.event(json!({"event": "send_accepted", "send_id": send_id, "delivery": delivery, "run_id": run_id}));
            if joins {
                let mut run: RunRecord = tx.run(&run_id)?.expect("active run exists");
                run.steers.push(send_id.clone());
                tx.put_run(&run_id, &run)?;
            } else if let Some(error) = relaunch_failed
                .as_ref()
                .map(|reason| {
                    let class =
                        cortexkit_role_llm_runner::errors::run_error_classes::HOST_RELAUNCH_FAILED;
                    cortexkit_role_llm_runner::run::RunError::new(class, reason.clone(), class)
                })
                .or_else(|| unmanaged.clone())
            {
                tx.put_run(
                    &run_id,
                    &RunRecord {
                        held_calls: Vec::new(),
                        restart: None,
                        tag_rendered: session.render_tags,
                        directives: directives.clone().unwrap_or_default(),
                        run_id: run_id.clone(),
                        lineage: session.lineage.clone(),
                        send_id: send_id.clone(),
                        scope: session.launch.scope.clone(),
                        agent_id: send.agent_id.clone(),
                        budget_hold: None,
                        spend_checks: None,
                        state: "error".into(),
                        reason: None,
                        error: Some(serde_json::to_value(error).expect("run error is JSON")),
                        end_detail: None,
                        context_ceiling: None,
                        calls: vec![],
                        call_cursors: BTreeMap::new(),
                        calls_lineage_changed: false,
                        start_message: None,
                        first_reply: None,
                        steers: vec![],
                        cancel_requested: false,
                        started_at: None,
                        ended_at: Some(now),
                        structured_output: None,
                        structured_request: structured_request.clone(),
                        accepted_submits: Vec::new(),
                        rich_ui: None,
                        rich_ui_steps: Vec::new(),
                        reply_method: None,
                        reply_method_steps: Vec::new(),
                        route_decision_id: route_decision_id.clone(),
                        requested_tier,
                        applied_tier: Default::default(),
                        routed_limits: None,
                        model: run_model.clone(),
                        effort_change_cache: None,
                        // The run never starts.
                        cache: None,
                        catalog: None,
                    },
                )?;
                tx.event(json!({"event": "run_ended", "run_id": run_id, "state": "error"}));
            } else if send.ordered.is_none() {
                tx.put_run(
                    &run_id,
                    &RunRecord {
                        held_calls: Vec::new(),
                        restart: None,
                        tag_rendered: session.render_tags,
                        directives: directives.clone().unwrap_or_default(),
                        run_id: run_id.clone(),
                        lineage: session.lineage.clone(),
                        send_id: send_id.clone(),
                        scope: session.launch.scope.clone(),
                        agent_id: send.agent_id.clone(),
                        budget_hold: None,
                        spend_checks: None,
                        state: "pending".into(),
                        reason: None,
                        error: None,
                        end_detail: None,
                        context_ceiling: None,
                        calls: vec![],
                        call_cursors: BTreeMap::new(),
                        calls_lineage_changed: false,
                        start_message: None,
                        first_reply: None,
                        steers: vec![],
                        cancel_requested: false,
                        started_at: None,
                        ended_at: None,
                        structured_output: None,
                        structured_request: structured_request.clone(),
                        accepted_submits: Vec::new(),
                        // Provisional: the head reports a run whose prompt was handed
                        // to the host as active before it lands, and its stamp then.
                        // Landing overwrites it from the plan in effect at that point.
                        rich_ui: super::rich_ui::for_start(session),
                        rich_ui_steps: Vec::new(),
                        reply_method: None,
                        reply_method_steps: Vec::new(),
                        route_decision_id: route_decision_id.clone(),
                        requested_tier,
                        applied_tier: Default::default(),
                        routed_limits: None,
                        model: run_model.clone(),
                        effort_change_cache: None,
                        // Provisional like the stamp: landing fixes it as the run starts.
                        cache: super::cache_policy::of_frozen(&session.frozen),
                        catalog: self.run_catalog_period(session),
                    },
                )?;
            }
            if interrupting {
                let mut current = active.clone().expect("interrupt has an active run");
                current.cancel_requested = true;
                tx.put_run(&current.run_id, &current)?;
            }
            Ok(())
        };
        super::send_clock::mark("prepare");
        match &base {
            None => self.store.write(session_ref, |tx| {
                tx.put_session(&session, now)?;
                if session.harness == crate::runner::host::PI
                    && crate::agent_data::receive::admission(tx.tx, session_ref)?.is_some()
                {
                    crate::agent_data::receive::take_pending(tx.tx, session_ref)?;
                    session = tx.session()?.ok_or(rusqlite::Error::InvalidQuery)?;
                }
                record_send(tx, &session)
            })?,
            Some(base) => {
                session = self
                    .write_patch(
                        session_ref,
                        &RecordPatch::between(base, &session),
                        record_send,
                    )?
                    .ok_or_else(|| Refusal::transient("session record missing"))?
                    .0;
            }
        }
        if base
            .as_ref()
            .is_some_and(|base| base.launch.scope != session.launch.scope)
        {
            self.rescope_lane(session_ref);
        }
        self.publish_billing_change(base.as_deref().map(billing::declared_part), &session)
            .await?;
        super::send_clock::mark("write");
        // The conformance kit's Admitted and SendRecorded crash points both fire here:
        // after the transaction above has durably written the session, this send and its
        // run, and before the prompt is handed to the host. A crash here must leave the
        // send recoverable on restart.
        #[cfg(feature = "runner-crash-hooks")]
        {
            if first {
                super::crash_hook::reached(cortexkit_role_llm_runner::points::ADMITTED);
            }
            super::crash_hook::reached(cortexkit_role_llm_runner::points::SEND_RECORDED);
        }
        #[cfg(any(test, feature = "test-seams"))]
        if let Ok(Some(entered)) = SEND_RECORDED_BARRIER.try_with(|barrier| barrier.take()) {
            let _ = entered.send(());
            std::future::pending::<()>().await;
        }
        // An idle owner's input must not outrun older queued steers. Observation
        // offers those sends first and starts this input after their native rows
        // are staged and posted; the caller can receive pending in the meantime.
        let queued_steers = !joins
            && active.is_none()
            && self.store.snapshot(session_ref, |tx| {
                Ok(tx.live_sends::<SendRecord>()?.iter().any(|pending| {
                    pending.send_id != send_id
                        && pending.delivery.is_empty()
                        && pending.ordered.as_ref().is_some_and(|order| {
                            order
                                .modes
                                .contains(&cortexkit_role_llm_runner::delivery_order::Mode::Steer)
                        })
                }))
            })?;
        let would_start = send.ordered.is_none() && !blocked && !queued_steers;
        // While a moved head's first history intake runs, a send that would start a run is
        // accepted and held: the intake's end hands it to the host (`Runner::end_intake`),
        // so its prompt lands after the whole history, and its run's first model step
        // doesn't wait behind the intake (OpenCode 2's plugin gives a step 30 s). A send
        // joining the running run goes at once, as always.
        let drain = self.host_drain_phase(&session);
        let starter_turn = joins || self.starter_has_turn(session_ref, &session, &send)?;
        let starts_now = would_start
            && starter_turn
            && drain != Some(super::host_drain::Phase::Stopping)
            && (joins || (drain.is_none() && !self.intake_running(session_ref)));
        // A run started under the caller's routing decision checks it with routing
        // before its prompt reaches the host; a refused decision ends the run there.
        let decision_ready = !starts_now
            || joins
            || Box::pin(self.run_start_preflight(session_ref, guard, &session, &send)).await?;
        super::send_clock::mark("routing");
        // Ordered sends on an idle session have no run until observation chooses
        // their mode. Their durable receipt can be answered before that pass too.
        // A send that starts its own run on an idle session is answered the same way,
        // whatever its delivery: an `interrupt` with no run active has nothing to stop,
        // so it is an ordinary start and answers `pending` like a queued one.
        let idle_ordered = send.ordered.is_some() && idle && !blocked;
        if idle_ordered || (starts_now && !joins && active.is_none() && decision_ready) {
            let reply = self.recorded_reply(session_ref, &send_id)?;
            let runner = self.self_ref.clone();
            let session_ref = session_ref.to_owned();
            let send_gate = send_gate.take().expect("send holds its admission gate");
            // Keep later admissions behind this hand-over, but let this caller read
            // its durable pending receipt without waiting for the host to answer.
            tokio::spawn(async move {
                let _send_gate = send_gate;
                let Some(runner) = runner.upgrade() else {
                    return;
                };
                if let Err(error) = runner.hand_over_accepted(&session_ref, &send_id).await {
                    tracing::warn!(target: "runner", session = %session_ref, send = %send_id,
                        ?error, "accepted send hand-over task failed; observation will reconcile it");
                }
            });
            return Ok(reply);
        }
        // Most hosts take the prompt first and then stop the running turn; a host that
        // drops a prompt posted before its interrupt takes it after.
        let retained_interrupt = send.interrupt_target.is_some();
        let interrupt_ready = !retained_interrupt
            || (starter_turn
                && decision_ready
                && Box::pin(self.settle_send_interrupt(session_ref, guard, &session, &send))
                    .await?);
        let interrupt_first = interrupting
            && !retained_interrupt
            && self.host_for(&session)?.interrupts_before_delivery();
        if interrupt_first && starter_turn {
            self.interrupt_host(session_ref, guard, &session).await?;
        }
        if let Some(request) = (starts_now && decision_ready && interrupt_ready)
            .then(|| self.delivery_request(&session, &send, &prompt))
            .flatten()
        {
            // A delivery refusal is not a send refusal: the send is durable and its
            // receipt says what happened.
            let _handed = self
                .offer_delivery(
                    session_ref,
                    guard,
                    &session,
                    &send,
                    request,
                    delivery::Offer::Unrecorded,
                )
                .await;
            #[cfg(all(feature = "runner-crash-hooks", debug_assertions))]
            if !matches!(_handed, Ok(None)) && super::crash_hook::handoff_matches(&send_id) {
                super::crash_hook::wait_after_handoff(&run_id, &send_id).await;
            }
        }
        if interrupting && !interrupt_first && !retained_interrupt && starter_turn {
            self.interrupt_host(session_ref, guard, &session).await?;
        }
        super::send_clock::mark("deliver");
        self.observe_locked(session_ref, guard).await;
        let (session, send, run) = self.store.read(session_ref, |tx| {
            let send: SendRecord = tx.send(&send_id)?.expect("send was written");
            let run = tx.run(&send.run_id)?;
            Ok((
                tx.session::<SessionRecord>()?.expect("session was written"),
                send,
                run,
            ))
        })?;
        let reply = self.reply_for(&session, &send, run.as_ref());
        super::send_clock::mark("observe");
        Ok(reply)
    }

    async fn hand_over_accepted(&self, session_ref: &str, send_id: &str) -> Result<(), Refusal> {
        let mut guard = Some(self.lock(session_ref).await);
        if self.waits_for_restart(session_ref)? {
            return Ok(());
        }
        let _move_activity =
            self.move_activity(session_ref, crate::agent_data::freeze::Work::Write)?;
        let (session, send, run) = self.store.read(session_ref, |tx| {
            let send: Option<SendRecord> = tx.send(send_id)?;
            let run = send
                .as_ref()
                .map(|send| tx.run::<RunRecord>(&send.run_id))
                .transpose()?
                .flatten();
            Ok((tx.session::<SessionRecord>()?, send, run))
        })?;
        let (Some(session), Some(send)) = (session, send) else {
            return Ok(());
        };
        if send.ordered.is_some() {
            // Mode selection, run creation and hand-over stay in the ordinary pass,
            // which also recovers an accepted ordered send after a restart.
            self.observe_locked_at_send(session_ref, &mut guard).await;
            return Ok(());
        }
        let Some(run) = run else {
            return Ok(());
        };
        // A stop, retraction or another observation may have settled the send before
        // this task acquired the lock. Never revive its prompt from an older copy.
        if run.terminal()
            || send.prompt.is_none()
            || session.ended_reason.is_some()
            || session.expired_at.is_some()
            || session.lineage != send.lineage
        {
            return Ok(());
        }
        // When the host has no holder, keep deferring to observation for older
        // pending runs that have not yet received their first ledger receipt.
        let older_waits = !self
            .host_for(&session)?
            .holder_managed(session.content.as_ref())
            && self
                .store
                .read(session_ref, |tx| {
                    // The runs are few; only the sends whose own runs are pending, and this one,
                    // are read, not every live send of the session.
                    let runs: Vec<RunRecord> = tx.live_runs()?;
                    let mut wanted: Vec<&str> = runs
                        .iter()
                        .filter(|run| run.state == "pending")
                        .map(|run| run.send_id.as_str())
                        .chain([send.send_id.as_str()])
                        .collect();
                    wanted.sort_unstable();
                    wanted.dedup();
                    let sends: Vec<SendRecord> = tx.live_sends_among(&wanted)?;
                    Ok(sends
                        .into_iter()
                        .take_while(|older| older.send_id != send.send_id)
                        .filter(|older| {
                            older.prompt.is_some()
                                && older.delivered.is_none()
                                && runs.iter().any(|run| {
                                    run.run_id == older.run_id
                                        && run.send_id == older.send_id
                                        && run.state == "pending"
                                })
                        })
                        .map(|older| older.delivery_id)
                        .collect::<Vec<_>>())
                })?
                .into_iter()
                .any(|id| !matches!(self.receipts.record(&DeliveryId(id)), Ok(Some(_))));
        let starter_turn = self.starter_has_turn(session_ref, &session, &send)?;
        if let Some(request) = send
            .prompt
            .as_deref()
            .filter(|_| starter_turn && !older_waits && self.host_drain_phase(&session).is_none())
            .and_then(|prompt| self.delivery_request(&session, &send, prompt))
        {
            if !Box::pin(self.run_start_preflight(session_ref, &mut guard, &session, &send)).await?
            {
                return Ok(());
            }
            let _handed = self
                .offer_delivery(
                    session_ref,
                    &mut guard,
                    &session,
                    &send,
                    request,
                    delivery::Offer::Unrecorded,
                )
                .await?;
            #[cfg(all(feature = "runner-crash-hooks", debug_assertions))]
            if _handed.is_some() && super::crash_hook::handoff_matches(send_id) {
                super::crash_hook::wait_after_handoff(&run.run_id, send_id).await;
            }
        }
        #[cfg(any(test, feature = "test-seams"))]
        {
            let pause = ACCEPTED_OBSERVATION_PAUSES
                .lock()
                .unwrap()
                .remove(session_ref);
            if let Some(pause) = pause {
                pause.reached.notify_one();
                pause.go.notified().await;
            }
        }
        self.observe_locked_at_send(session_ref, &mut guard).await;
        Ok(())
    }

    /// The stop key of an interrupting send whose prompt hasn't been offered. The
    /// tool and step routes already know the session's harness. Only hosts that both
    /// wait on calls and declare interrupt delivery need a store read. The intent is
    /// durable so a recovered call or step sees the same fence.
    pub fn pending_interrupt(
        &self,
        reference: &str,
        harness: &str,
    ) -> Result<Option<String>, Error> {
        if !self
            .hosts
            .get(harness)
            .is_some_and(|host| host.interrupt_waits_for_calls())
            || !super::declares_group(harness, groups::INTERRUPT)
        {
            return Ok(None);
        }
        Ok(self
            .store
            .snapshot(reference, |tx| tx.pending_interrupt_delivery())?
            .map(|delivery_id| format!("interrupt-send:{delivery_id}")))
    }

    /// Settle the stop while the caller holds the send gate, before offering the prompt.
    pub(super) async fn settle_send_interrupt(
        &self,
        reference: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        session: &SessionRecord,
        send: &SendRecord,
    ) -> Result<bool, Refusal> {
        let Some(intent) = &send.interrupt_target else {
            return Ok(true);
        };
        let Some(native) = &session.host else {
            return Ok(false);
        };
        let adapter = self.host_for(session)?;
        let attached =
            adapter.held_classification(&session.key) == host::HeldClassification::Attached;
        let generation = adapter.held_identity(session.content.as_ref());
        let same_host =
            native.id == intent.native_session && generation.as_ref() == Some(&intent.generation);
        if !attached && same_host {
            return Ok(false);
        }
        let target_current = || {
            self.store.snapshot(reference, |tx| {
                let runs = tx.live_runs_on::<super::read::RunMeta>(&session.lineage)?;
                Ok(runs
                    .iter()
                    .rev()
                    .find(|run| run.state == "active")
                    .is_some_and(|run| run.run_id == intent.run_id))
            })
        };
        let send_current = || {
            self.store.snapshot(reference, |tx| {
                Ok(tx
                    .send::<SendRecord>(&send.send_id)?
                    .is_some_and(|current| {
                        current.state == SendState::Accepted
                            && current.delivery_id == send.delivery_id
                    }))
            })
        };
        if same_host && target_current()? {
            let state = self
                .session_io(reference, guard, adapter.state(&session.key, &native.id))
                .await?;
            if !send_current()? {
                return Ok(false);
            }
            match state {
                Ok((host::HostState::Busy, _)) if target_current()? => {
                    // The send gate keeps another runner send from starting before the
                    // abort. The target can finish on its own while the abort travels;
                    // in that case the native session is idle and there is nothing to stop.
                    if self
                        .session_io_host(
                            reference,
                            guard,
                            adapter.interrupt_held(
                                &session.key,
                                &native.id,
                                &format!("interrupt-send:{}", send.delivery_id),
                                &intent.generation,
                            ),
                        )
                        .await?
                        .is_err()
                    {
                        return Ok(false);
                    }
                }
                Ok((host::HostState::Unknown, _)) | Err(_) => return Ok(false),
                _ => {}
            }
        }
        Ok(self.store.write(reference, |tx| {
            let Some(mut current) = tx.send::<SendRecord>(&send.send_id)?.filter(|current| {
                current.state == SendState::Accepted && current.delivery_id == send.delivery_id
            }) else {
                return Ok(false);
            };
            current.interrupt_target = None;
            tx.put_send(&current.send_id, &current)?;
            Ok(true)
        })?)
    }

    /// Stop the session's running turn on its host, for an interrupting send. A failed
    /// interrupt is not a send refusal: the send is durable, and the run it stops ends
    /// from what the host reports.
    pub(super) async fn interrupt_host(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        session: &SessionRecord,
    ) -> Result<(), Refusal> {
        if let Some(host) = &session.host {
            let _ = self
                .session_io(
                    session_ref,
                    guard,
                    self.host_for(session)?.interrupt(&session.key, &host.id),
                )
                .await;
        }
        Ok(())
    }

    /// `harness.host_start {send_id, plan, model}`: start the head instance for
    /// the native OpenCode session the route is bound to, from the database seeded into
    /// its head folder, and apply `plan` there exactly as first-send admission applies
    /// one. It records the caller as owner, writes no message and starts no run;
    /// `session.adopt` then confirms the same plan. An exact repeat replays the first
    /// reply; the same `send_id` with another request is refused `send_id_reuse`; a new
    /// `send_id` after the head started answers `plan_drift` unless its plan is the one
    /// already applied.
    pub(super) async fn host_start(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let object = params
            .as_object()
            .ok_or_else(|| Refusal::invalid("params"))?
            .clone();
        if let Some(name) = object
            .keys()
            .find(|k| !matches!(k.as_str(), "send_id" | "plan" | "model"))
        {
            return Err(Refusal::invalid(name.clone()));
        }
        let send_id = object
            .get("send_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Refusal::invalid("send_id"))?
            .to_owned();
        let plan = object
            .get("plan")
            .and_then(Value::as_object)
            .cloned()
            .ok_or_else(|| Refusal::invalid("plan"))?;
        if !object.get("model").is_some_and(Value::is_object) {
            return Err(Refusal::invalid("model"));
        }
        let sent = plan::identity(&plan)?;
        let request = digest("params", &Value::Object(object.clone()))?;
        let session_ref = binding.session_ref()?;
        // Starts and sends of one session are taken one at a time, across the waits on the
        // plan's providers and the host as well: a second start under the same `send_id`
        // then finds the first one's head and replays its reply, instead of launching a
        // second host session beside it.
        let mut send_gate = Some(self.send_gate(&session_ref).await);
        self.check_move_intake(&session_ref)?;
        let mut guard = Some(self.lock(&session_ref).await);
        // An abort can have dropped the staged chat while this start waited for the session.
        // Without its journal the start would open an empty Pi under the moved chat's name.
        if !self.serves_route_method(
            binding.harness(),
            &binding.identity.session,
            HOST_START_EXTENSION,
        ) {
            return Err(self.unserved_method(binding, HOST_START_EXTENSION)?);
        }
        self.check_import_start(binding, &session_ref, &plan)?;
        if binding.attested().is_none() || binding.stamp.is_none() {
            return Err(Refusal::not_owner(None));
        }
        if let Some((intent, _)) = self.store.read(&session_ref, |tx| {
            super::harness_move::admission(
                tx.tx,
                binding.harness(),
                &binding.identity.session,
                &session_ref,
            )
        })? {
            if !binding
                .attested()
                .is_some_and(crate::module_identity::is_prefrontal)
            {
                return Err(Refusal::not_owner(None));
            }
            let (model, _) = parse_model(object.get("model"))?;
            intent.check_setup(&plan, model.as_ref())?;
        }
        let key = format!("host_start:{send_id}");
        #[derive(Serialize, Deserialize)]
        struct Started {
            request: String,
            reply: Value,
        }
        if let Some(record) = self.session(&session_ref)? {
            if !record.owner.admits(binding) {
                return Err(Refusal::not_owner(Some(&record.owner)));
            }
            let earlier: Option<Started> = self.store.read(&session_ref, |tx| tx.adopt(&key))?;
            if let Some(earlier) = earlier {
                return if earlier.request == request {
                    Ok(earlier.reply)
                } else {
                    Err(Refusal::new(
                        errors::SEND_ID_REUSE,
                        "send_id was used to start this head with another request",
                        Some(json!({"field": "plan"})),
                    ))
                };
            }
            check_drift(record.plan_identity.as_deref(), &sent).map_err(|detail| {
                Refusal::new(
                    errors::PLAN_DRIFT,
                    "the head already started with another plan",
                    Some(json!(detail)),
                )
            })?;
            return Ok(json!({"started": true, "applied_plan_digest": sent}));
        }
        self.check_program(&session_ref, &mut guard, binding.harness(), None)
            .await?;
        let native = NativeSessionId(binding.identity.session.clone());
        let _move_activity =
            self.move_activity(&session_ref, crate::agent_data::freeze::Work::Write)?;
        self.admit(
            binding,
            &session_ref,
            object,
            String::new(),
            send_id.clone(),
            String::new(),
            None,
            BTreeMap::new(),
            None,
            Some(native),
            &mut guard,
            &mut send_gate,
        )
        .await?;
        let reply = json!({"started": true, "applied_plan_digest": sent});
        let started = Started {
            request,
            reply: reply.clone(),
        };
        self.store
            .write(&session_ref, |tx| tx.put_adopt(&key, &started))?;
        Ok(reply)
    }

    pub(super) async fn adopt(&self, binding: &Binding, params: &Value) -> Result<Value, Refusal> {
        if let Some(object) = params.as_object() {
            super::retention::decode_policy(binding, object)?;
        }
        let request: AdoptRequest =
            decode_strict(params, &["send_id", "plan", "retention_policy"])?;
        let session_ref = binding.session_ref()?;
        // A person-started Pi head applies its plan while holding this gate, across the
        // owner's reply and the write. The owner adopts right after replying, so the adopt
        // waits here until the plan is applied instead of finding none.
        let _gate = self.send_gate(&session_ref).await;
        let mut _guard = Some(self.lock(&session_ref).await);
        let record = self.session(&session_ref)?;
        if let Some(imported) = self.unadopted_import(&session_ref)? {
            imported.check_owner_and_view(binding)?;
        }
        if binding.attested().is_none() {
            return Err(Refusal::not_owner(record.as_ref().map(|r| &r.owner)));
        }
        if let Some(record) = &record {
            if !record.awaiting_adopt && !record.owner.admits(binding) {
                return Err(Refusal::not_owner(Some(&record.owner)));
            }
        }
        if let Some((intent, _)) = self.store.read(&session_ref, |tx| {
            super::harness_move::admission(
                tx.tx,
                binding.harness(),
                &binding.identity.session,
                &session_ref,
            )
        })? {
            if !binding
                .attested()
                .is_some_and(crate::module_identity::is_prefrontal)
            {
                return Err(Refusal::not_owner(
                    record.as_ref().map(|record| &record.owner),
                ));
            }
            // Host start already checked the launch model. An adoption can replay
            // after a later model switch; check what this plan actually names.
            intent.check_setup(&request.plan, None)?;
        }
        #[derive(Serialize, Deserialize)]
        struct Adoption {
            request: AdoptRequest,
            reply: AdoptReply,
        }
        let earlier: Option<Adoption> = self
            .store
            .read(&session_ref, |tx| tx.adopt(&request.send_id))?;
        if let Some(earlier) = earlier {
            return match request.reused_field(&earlier.request) {
                None => Ok(serde_json::to_value(earlier.reply).expect("adopt reply is JSON")),
                Some(field) => Err(Refusal::new(
                    errors::SEND_ID_REUSE,
                    "send_id was used to adopt another plan",
                    Some(json!({ "field": field })),
                )),
            };
        }
        let sent = plan::identity(&request.plan)?;
        let applied = record.as_ref().and_then(|r| r.plan_identity.clone());
        let reopened = applied.is_some()
            && self.store.read(&session_ref, |tx| {
                crate::agent_data::receive::reopen_adoption(tx.tx, &session_ref, binding)
            })?;
        if !reopened {
            check_drift(applied.as_deref(), &sent).map_err(|detail| {
                Refusal::new(
                    errors::PLAN_DRIFT,
                    "the plan differs from the one applied at host start",
                    Some(json!(detail)),
                )
            })?;
        }
        let mut record = record.expect("a plan was applied, so the session exists");
        record.check_released()?;
        let before = billing::declared_part(&record);
        let mut reply = AdoptReply::new(applied.as_deref().unwrap_or(&sent));
        let catalog = self
            .store
            .read(&session_ref, |tx| tx.entry_catalog(&record.lineage))?;
        if catalog.end > catalog.first_ordinal {
            reply = reply.with_last_ordinal(catalog.end - 1);
        }
        let adoption = Adoption { request, reply };
        // The first adoption of a host-started head records its caller as the owner,
        // in the same transaction as the adoption.
        let bound = record.awaiting_adopt;
        if bound {
            record.awaiting_adopt = false;
            record.owner = Owner {
                principal: binding
                    .attested()
                    .cloned()
                    .expect("adopt refuses a caller without an attested principal"),
                scope_owner: binding.stamp.as_ref().map(|s| s.owner.clone()),
            };
        }
        super::retention::admit_policy(
            adoption.request.retention_policy.as_ref(),
            Some(&record),
            binding.attested(),
            crate::agent_streams::backs_up(&record),
        )?;
        if let Some(policy) = adoption.request.retention_policy.clone() {
            record.retention_policy = Some(super::retention::FrozenPolicy::starter(policy));
        }
        let now = self.now();
        let records_activity = super::declares_group(binding.harness(), groups::SESSION_RETENTION)
            && (record.retention_policy.is_some() || record.retention.is_none());
        if records_activity {
            record.last_activity = now;
        }
        self.store.write(&session_ref, |tx| {
            if bound || records_activity {
                tx.put_session(&record, now)?;
            }
            tx.put_adopt(&adoption.request.send_id, &adoption)?;
            if reopened {
                tx.tx.execute(
                    "UPDATE runner_move_receive SET started=1 WHERE session_ref=?1",
                    [&session_ref],
                )?;
            }
            tx.event(json!({"event": "adopted", "send_id": adoption.request.send_id}));
            Ok(())
        })?;
        if bound {
            self.publish_billing_change(Some(before), &record).await?;
        }
        Ok(serde_json::to_value(adoption.reply).expect("adopt reply is JSON"))
    }
}

mod cancel;

/// The delivered receipt a send's ledger receipt implies, for a send that starts its
/// own run (`turn`, naming the run) or joins one (`step`, naming the host message).
pub(super) fn delivered_for(
    send: &SendRecord,
    starts_run: bool,
    state: &ReceiptState,
    message: Option<&str>,
) -> Option<Delivered> {
    match state {
        ReceiptState::Landed { .. } if starts_run => {
            Some(Delivered::new(delivered_as::TURN).with_ref(&send.run_id))
        }
        ReceiptState::Landed { .. } => {
            let delivered = Delivered::new(delivered_as::STEP);
            Some(match message {
                Some(id) => delivered.with_ref(id),
                None => delivered,
            })
        }
        // The host may or may not have taken it, or it will never land: either way the
        // owner must not send it again, which is what `unknown` tells it.
        ReceiptState::OutcomeUnknown | ReceiptState::NotSent { .. } => {
            Some(Delivered::new(delivered_as::UNKNOWN))
        }
        ReceiptState::Accepted | ReceiptState::HandedToHost => None,
    }
}

/// `stamp`'s scope when it is a newer epoch of `recorded`: the same owner and ref. The
/// same epoch counts too when the owner's name changed to another name of the same module
/// ([`crate::module_identity::same_principal`]): a provider matches a route's owner exactly
/// against the runs it sees, so routes must open under the name the owner uses now.
fn newer_scope(
    recorded: Option<&crate::management::SessionScope>,
    stamp: Option<&subc_protocol::scope::ScopeStamp>,
) -> Option<crate::management::SessionScope> {
    let (recorded, stamp) = (recorded?, stamp?);
    let renamed = stamp.scope_epoch == recorded.epoch && recorded.owner != stamp.owner;
    (crate::module_identity::same_principal(&recorded.owner, &stamp.owner)
        && recorded.scope_ref == stamp.scope_ref
        && (stamp.scope_epoch > recorded.epoch || renamed))
        .then(|| crate::management::SessionScope {
            owner: stamp.owner.clone(),
            scope_ref: stamp.scope_ref.clone(),
            epoch: stamp.scope_epoch,
            project_id: stamp.project_id.clone(),
        })
}

/// Routing's refusal of a caller's decision it doesn't know, expired decisions included.
const UNKNOWN_DECISION: &str = "unknown_decision";

/// The scope a call on `binding` moves `session` to, if any: the owner can publish its
/// scope again at a new epoch (to give it a project id, say, or after re-registering a
/// head whose scope ended), and the runner opens every route for the session under the
/// recorded scope, so it follows the owner's newer epoch of the same scope, never another
/// scope or an older epoch.
pub(super) fn scope_to_follow(
    session: &SessionRecord,
    binding: &Binding,
) -> Option<crate::management::SessionScope> {
    session
        .owner
        .admits(binding)
        .then(|| newer_scope(session.launch.scope.as_ref(), binding.stamp.as_ref()))
        .flatten()
}

impl Runner {
    /// Moves `session` to its scope's newer epoch when the owner's call on `binding` names
    /// one (`scope_to_follow`). The record is changed in memory only; the caller stores it
    /// with the rest of its change, and the session's tool routes open under the stored
    /// scope from then on. Answers the scope it moved to.
    pub(super) fn follow_scope(
        &self,
        session_ref: &str,
        session: &mut SessionRecord,
        binding: &Binding,
    ) -> Option<crate::management::SessionScope> {
        let scope = scope_to_follow(session, binding)?;
        tracing::info!(target: "runner", session_ref, epoch = scope.epoch,
            project_id = scope.project_id.as_deref().unwrap_or(""), "session follows its scope's new epoch");
        session.launch.scope = Some(scope.clone());
        Some(scope)
    }

    /// Only the send that starts a run asks routing before handing over. A concurrent
    /// observation must wait for that result, not offer the prompt on its own.
    pub(super) async fn run_start_preflight(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        session: &SessionRecord,
        send: &SendRecord,
    ) -> Result<bool, Refusal> {
        if !self.starter_has_turn(session_ref, session, send)? {
            return Ok(false);
        }
        if session.change.pending.is_some()
            && !Box::pin(self.run_start_tools_preflight(session_ref, guard, session, send)).await?
        {
            return Ok(false);
        }
        if !self
            .freeze_run_effort_fact(session_ref, guard, session, send)
            .await?
        {
            return Ok(false);
        }
        let Some(decision) = send.route_decision_id.as_deref() else {
            return Ok(true);
        };
        let ready = |stored: &SendRecord| {
            stored.state == SendState::Accepted
                && stored.delivery_id == send.delivery_id
                && stored.delivered.is_none()
        };
        let (stored, own_run) = self.store.snapshot(session_ref, |tx| {
            Ok((
                tx.send::<SendRecord>(&send.send_id)?,
                tx.run_state::<RunRecord>(&send.run_id)?,
            ))
        })?;
        let Some(stored) = stored.filter(ready) else {
            return Ok(false);
        };
        let Some(run) = own_run else { return Ok(false) };
        if run.send_id != send.send_id {
            return Ok(true);
        }
        if run.state != "pending" {
            return Ok(false);
        }
        if stored.routing_checked.as_deref() == Some(&send.delivery_id) {
            return Ok(true);
        }
        let key = (session_ref.to_owned(), run.run_id.clone());
        if !self.route_preflights.lock().unwrap().insert(key.clone()) {
            return Ok(false);
        }
        let _flight = RoutePreflight { runner: self, key };
        if self
            .route_decision_refused(
                session_ref,
                guard,
                session,
                &run,
                send.model.as_ref(),
                decision,
            )
            .await?
        {
            return Ok(false);
        }
        Ok(self.store.write(session_ref, |tx| {
            let Some(mut current) = tx.send::<SendRecord>(&send.send_id)?.filter(ready) else {
                return Ok(false);
            };
            if !tx
                .run_summary::<super::read::RunMeta>(&run.run_id)?
                .is_some_and(|current| current.state == "pending")
            {
                return Ok(false);
            }
            current.routing_checked = Some(send.delivery_id.clone());
            tx.put_send(&current.send_id, &current)?;
            Ok(true)
        })?)
    }

    /// Before a run started under the caller's routing decision hands its prompt to the
    /// host, ask routing for the run's account under that decision. The run's later
    /// account requests reuse routing's answer. When routing refuses the decision as
    /// `unknown_decision`, the run ends `error` with `routing_decision_refused` before
    /// any model call, and this returns true: otherwise the host's auth plugin, getting
    /// no account from the runner, would pick one itself. Without a routing relay, or
    /// without a model to ask about, nothing is checked here, and the plugin's own
    /// account requests carry the decision.
    ///
    /// The model asked about is `run_model`, the one the run runs under, when the
    /// harness records one. The model the session was launched with is only the fallback:
    /// a session whose plan has since changed its model no longer uses it, and the
    /// caller's decision was made for the model in use.
    async fn route_decision_refused(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        session: &SessionRecord,
        run: &RunRecord,
        run_model: Option<&thalamus_harness::ledger::RunModel>,
        decision: &str,
    ) -> Result<bool, Refusal> {
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let model = run_model
            .map(|m| (m.provider.clone(), m.model.clone()))
            .or_else(|| {
                session
                    .launch
                    .model
                    .as_ref()
                    .map(|m| (m.provider.clone(), m.id.clone()))
            })
            .or_else(|| {
                session
                    .host_model
                    .as_ref()
                    .map(|m| (m.provider.clone(), m.id.clone()))
            });
        let (Some(relay), Some((provider, model))) = (relay, model) else {
            return Ok(false);
        };
        // The session lock is released while routing answers (module calls never run
        // under it).
        let selection = self
            .session_io(
                session_ref,
                guard,
                relay.select_with_fence_until(
                    session_ref,
                    &run.run_id,
                    &provider,
                    &model,
                    None,
                    None,
                    None,
                    Some(decision),
                    None,
                    false,
                    run.scope.as_ref(),
                    // The spending check needs a run the host has already taken.
                    // This prompt is still pending, but its speed is already known.
                    None,
                    run.requested_tier,
                    tokio::time::Instant::now() + crate::routing::TIMEOUT,
                    || self.now(),
                ),
            )
            .await?;
        // The plugin can reuse this admission without another routing answer.
        // Record even a downgrade to Standard before making it reusable.
        if let Some(tier) = selection.tier_chosen {
            if let Err(reason) = self.freeze_applied_tier(session_ref, run, Some(tier)) {
                if let Some(id) = selection.admission_id.as_deref() {
                    relay.unused(session_ref, id);
                }
                tracing::warn!(target: "routing", session_ref, reason, "could not record the preflight service tier");
                return Ok(true);
            }
        }
        relay.remember_selection(session_ref, &run.run_id, &provider, &model, &selection);
        if selection.refused.as_deref() != Some(UNKNOWN_DECISION) {
            return Ok(false);
        }
        let mut error = cortexkit_role_llm_runner::run::RunError::new(
            "provider",
            "routing refused the run's routing decision",
            cortexkit_role_llm_runner::errors::provider_codes::ROUTING_DECISION_REFUSED,
        )
        .with_reason(UNKNOWN_DECISION);
        error.provider = Some(provider);
        self.end_run_before_delivery(session_ref, &run.run_id, error)?;
        Ok(true)
    }

    pub(super) fn end_run_before_delivery(
        &self,
        session_ref: &str,
        run_id: &str,
        error: cortexkit_role_llm_runner::run::RunError,
    ) -> Result<(), Refusal> {
        let error = serde_json::to_value(error).expect("run error is JSON");
        let now = self.now();
        self.store.write(session_ref, |tx| {
            let Some(mut run) = tx.run::<RunRecord>(run_id)? else {
                return Ok(());
            };
            if run.terminal() {
                return Ok(());
            }
            run.state = "error".into();
            run.error = Some(error.clone());
            run.ended_at = Some(now);
            tx.put_run(run_id, &run)?;
            if let Some(mut send) = tx.send::<SendRecord>(&run.send_id)? {
                send.prompt = None;
                send.delivered = Some(Delivered::new("not_sent"));
                tx.put_send(&run.send_id, &send)?;
            }
            tx.event(json!({"event": "run_ended", "run_id": run_id, "state": "error"}));
            Ok(())
        })?;
        Ok(())
    }
}

struct RoutePreflight<'a> {
    runner: &'a Runner,
    key: (String, String),
}

impl Drop for RoutePreflight<'_> {
    fn drop(&mut self) {
        self.runner
            .route_preflights
            .lock()
            .unwrap()
            .remove(&self.key);
    }
}

#[cfg(test)]
#[path = "send_unkeyed_tests.rs"]
mod unkeyed_tests;

/// The llm-runner contract's own retry cases for message marks (`message-marks-retry.json`):
/// a resend under an accepted send's `send_id` whose marks differ is refused naming the
/// differing mark, with `speaks_for` compared as a whole object and a false `notice` or
/// `keep` the same as none. Each case's two sends are otherwise identical, so the member
/// this runner's retry identity names is the one the contract names.
#[cfg(test)]
mod mark_retry_vectors {
    use super::*;

    #[test]
    fn retry_identity_names_the_mark_the_contracts_cases_name() {
        let file: Value = serde_json::from_str(
            cortexkit_role_llm_runner::vectors::file("message-marks-retry.json")
                .expect("the contract publishes its mark retry cases"),
        )
        .unwrap();
        let cases = file["cases"].as_array().unwrap();
        assert!(!cases.is_empty());
        let digests = |marks: &Value| {
            let mut object = json!({"send_id": "same", "prompt": "the same words"})
                .as_object()
                .unwrap()
                .clone();
            object.extend(marks.as_object().unwrap().clone());
            field_digests(&object).unwrap()
        };
        for case in cases {
            assert_eq!(
                reused_field(&digests(&case["accepted"]), &digests(&case["resent"])).as_deref(),
                case["field"].as_str(),
                "{}",
                case["name"]
            );
        }
    }
}

/// How a host's launch refusal is answered: always under one of the codes llm-runner
/// §9.5.1 has a start expect, never under the host's own code, which is kept in
/// `detail.host_error` instead.
#[cfg(test)]
#[path = "send_launch_refusal_tests.rs"]
mod launch_refusal_tests;

/// Whether a `pending` reply in `session` names the send's `submission_id`: exactly when
/// its harness declares `retract`, the one use of the id (llm-runner §9). Later answers
/// report the delivery and its run, never the submission.
fn names_submission(harness: &str) -> bool {
    crate::runner::declares_group(harness, groups::RETRACT)
}

/// The stored send-status projection, shared by status reads and transactional notices.
/// Of the session it reads only its harness and baseline, so a notice can be built
/// without decoding the session's whole record.
pub(super) fn reply_for(
    harness: &str,
    baseline: &Baseline,
    send: &SendRecord,
    run: Option<&RunRecord>,
    handed: bool,
) -> Value {
    if matches!(send.state, SendState::Superseded | SendState::Expired) {
        return json!({"state": if send.state == SendState::Superseded {"superseded"} else {"expired"}});
    }
    // A send proved not to have landed and unable to land later: final, the same on
    // every read, with no `delivered` receipt. Its run id is
    // named only when that run was recorded: an ordered send that never started a turn
    // has a provisional id no `run.status` or `run.result` knows.
    if let Some(not_delivered) = &send.not_delivered {
        let mut reply = SendReply::new(cortexkit_role_llm_runner::send::states::NOT_DELIVERED)
            .with_reason(&not_delivered.reason);
        if run.is_some() {
            reply = reply.with_run_id(&send.run_id);
        }
        // The contract's answer for this reason names the submission too.
        if not_delivered.reason == cortexkit_role_llm_runner::send::REASON_CATALOG_WITHDRAWN
            && names_submission(harness)
        {
            reply = reply.with_submission_id(Runner::submission_id(send));
        }
        if send.first {
            reply = reply.with_baseline(baseline.clone());
        }
        return serde_json::to_value(reply).expect("send reply is JSON");
    }
    if let Some(run) = run.filter(|run| run.restart_wait().is_some()) {
        let mut reply = SendReply::new("paused")
            .with_pause_reason(super::restart::REASON)
            .with_run_id(&run.run_id);
        if let Some(delivered) = &send.delivered {
            reply = reply.with_delivered(delivered.clone());
        }
        if send.first {
            reply = reply.with_baseline(baseline.clone());
        }
        return serde_json::to_value(reply).expect("send reply is JSON");
    }
    // An ordered steer can be handed to the host while a tool is still running,
    // before the next step delivers it. Selection is not confirmation:
    // keep its submission pending until the receipt becomes final.
    let awaiting_ordered_steer = send.delivery == "steer"
        && send
            .delivered
            .as_ref()
            .is_none_or(|d| d.r#as == delivered_as::PENDING);
    if send.ordered.is_some()
        && ((send.delivery.is_empty()
            && send
                .delivered
                .as_ref()
                .is_none_or(|d| d.r#as == delivered_as::PENDING))
            || awaiting_ordered_steer)
    {
        let mut reply = json!({"state": "pending"});
        if names_submission(harness) {
            reply["submission_id"] = json!(Runner::submission_id(send));
        }
        if send.first {
            reply["baseline"] = json!(baseline);
        }
        if let Some(wait) = &send.send_awaits {
            reply["send_awaits"] = json!(wait);
        }
        return reply;
    }
    let mut reply = match run {
        // A send that starts its own run has started once the host has it, even
        // before the landing is confirmed: `active` with its run, and `delivered`
        // absent until the receipt confirms delivery. Before hand-over, a send can name the
        // pending run committed with it without claiming that the host has it.
        Some(run) if run.state == "pending" && run.send_id == send.send_id && handed => {
            SendReply::new(cortexkit_role_llm_runner::send::states::ACTIVE).with_run_id(&run.run_id)
        }
        Some(run) if run.state == "pending" => {
            let reply = SendReply::new(cortexkit_role_llm_runner::send::states::PENDING)
                .with_run_id(&run.run_id);
            if names_submission(harness) {
                reply.with_submission_id(Runner::submission_id(send))
            } else {
                reply
            }
        }
        // A steer whose run ended before the host had it still goes out: it starts a run of
        // its own. Until then `finished` would read as delivered into the run that ended.
        Some(run)
            if run.terminal()
                && send.delivery == "steer"
                && run.send_id != send.send_id
                && send.delivered.is_none()
                && !handed =>
        {
            let reply = SendReply::new(cortexkit_role_llm_runner::send::states::PENDING);
            if names_submission(harness) {
                reply.with_submission_id(Runner::submission_id(send))
            } else {
                reply
            }
        }
        Some(run) if run.terminal() => {
            SendReply::new(cortexkit_role_llm_runner::send::states::FINISHED)
                .with_run_id(&run.run_id)
        }
        Some(run) => {
            SendReply::new(cortexkit_role_llm_runner::send::states::ACTIVE).with_run_id(&run.run_id)
        }
        None => SendReply::new(cortexkit_role_llm_runner::send::states::FINISHED),
    };
    if let Some(delivered) = &send.delivered {
        reply = reply.with_delivered(delivered.clone());
        if delivered.is_delivered() || delivered.r#as == delivered_as::UNKNOWN {
            // Use the run_id stored on the send even if retention removed the run
            // row or the run has not advanced past pending yet.
            reply = reply.with_run_id(&send.run_id);
        }
    }
    if send.first {
        reply = reply.with_baseline(baseline.clone());
    }
    if reply.state == cortexkit_role_llm_runner::send::states::PENDING {
        if let Some(wait) = &send.send_awaits {
            reply = reply.with_send_awaits((**wait).clone());
        }
    }
    serde_json::to_value(reply).expect("send reply is JSON")
}

#[cfg(test)]
mod prefrontal_alias_tests {
    use super::*;

    #[test]
    fn prefrontal_message_marks_keep_and_relay_accept_alias_scope_owners() {
        for (caller, owner) in [
            ("prefrontal", "prefrontal-core"),
            ("prefrontal-core", "prefrontal"),
        ] {
            let mut binding = super::super::stand_in::binding_as(caller);
            binding.stamp.as_mut().unwrap().owner = Principal::Reserved {
                module_id: owner.into(),
            };
            for params in [
                json!({"notice": true, "keep": true}),
                json!({"speaks_for": {"agent_id": "agent-a"}}),
            ] {
                message_marks(
                    &binding,
                    super::super::GROUPS_OPENCODE2,
                    params.as_object().unwrap(),
                )
                .unwrap();
                let mut other = binding.clone();
                other.principal = Some(Principal::Reserved {
                    module_id: "other".into(),
                });
                assert!(message_marks(
                    &other,
                    super::super::GROUPS_OPENCODE2,
                    params.as_object().unwrap()
                )
                .is_err());
            }
        }
    }

    #[test]
    fn prefrontal_newer_scope_accepts_alias_owner_but_not_another_scope() {
        for (recorded, caller) in [
            ("prefrontal-core", "prefrontal"),
            ("prefrontal", "prefrontal-core"),
        ] {
            let mut binding = super::super::stand_in::binding_as(caller);
            let stamp = binding.stamp.as_mut().unwrap();
            stamp.owner = Principal::Reserved {
                module_id: caller.into(),
            };
            stamp.scope_epoch = 2;
            let scope = crate::management::SessionScope {
                owner: Principal::Reserved {
                    module_id: recorded.into(),
                },
                scope_ref: stamp.scope_ref.clone(),
                epoch: 1,
                project_id: None,
            };
            assert_eq!(newer_scope(Some(&scope), Some(stamp)).unwrap().epoch, 2);
            // The same epoch under the other spelling is the rename: the scope follows the
            // owner's new name; under the recorded spelling it is unchanged.
            stamp.scope_epoch = 1;
            let renamed = newer_scope(Some(&scope), Some(stamp)).unwrap();
            assert_eq!((renamed.epoch, renamed.owner), (1, stamp.owner.clone()));
            stamp.owner = scope.owner.clone();
            assert!(newer_scope(Some(&scope), Some(stamp)).is_none());
            stamp.scope_epoch = 0;
            stamp.owner = Principal::Reserved {
                module_id: caller.into(),
            };
            assert!(newer_scope(Some(&scope), Some(stamp)).is_none());
            stamp.scope_epoch = 2;
            stamp.owner = Principal::Reserved {
                module_id: "other".into(),
            };
            assert!(newer_scope(Some(&scope), Some(stamp)).is_none());
        }
    }
}
