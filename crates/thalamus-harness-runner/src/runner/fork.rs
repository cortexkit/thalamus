//! Fork answers (llm-runner `fork_answer`: a side question answered from a head's request
//! as of the fork's preparation, never written to the head) on OpenCode 2, Pi, Claude
//! Code and Antigravity heads. The records, admission, claims and rules below are the same
//! on all of them; what a host does for a fork is behind [`ForkHost`], and the others' ways
//! are described in [`pi`], [`claude_code`] and [`antigravity`]. What follows is how
//! OpenCode 2 serves them.
//!
//! A fork answers side questions against a head's model request without touching the
//! head: the newest request the head had sent when the fork was prepared. That request
//! is not here: an OpenCode 2 head's plugin builds most requests itself and keeps the
//! last few exactly as they went out, each with the time it went out. So
//! `session.fork_prepare` records when it ran (`ForkRecord::based_at_ms`) and the newest
//! message the head stores then. `session.fork_ask` posts the question in the fork's own
//! session on the shared server: an empty child session of the head, which OpenCode
//! 2.2.3 gives the head's prompt-cache identity, so the fork's request reaches the head's
//! cache. Nothing of the head is copied into it. When the plugin asks for the child's
//! model request, the module answers with that time, and the plugin takes as the base the
//! newest request it sent for the head by then, with the head's answer to it when that
//! answer was finished by then and asks for no tool, and puts the fork's earlier
//! questions and answers and the new question after it (`forkBase` and `renderFork` in
//! opencode2-plugin/thalamus/index.ts). What the head sends after the prepare never moves
//! the base, and the plugin writes a base it took to the server's state folder, so a
//! fork that has asked keeps its base when the server is replaced. A head whose request
//! of that moment is no longer kept at the fork's first question (too many newer ones, a
//! replaced server), or that no longer holds the message it stored at the prepare (an
//! undo), has no base: the question is refused `fork_base_unavailable`, never answered
//! from another request, and the caller prepares a new fork. `session.fork_end` ends it.
//!
//! The head is never touched: its transcript, events, compaction provider, conditions and
//! usage never see a fork, and a fork takes no head lock. A fork's spend is kept on its
//! own ask records, under the attempt's own run id. Each attempt has its own routing
//! admission for the head's account, made when the plugin asks for the model request and
//! before any model call, so a refusal never lets an auth plugin fall back to an account
//! of its own.
use super::*;
use cortexkit_role_llm_runner::fork_answer::{
    self, ForkAskReply, ForkAskRequest, ForkEffort, ForkEndReply, ForkFinish, ForkPrepareReply,
};
use cortexkit_role_llm_runner::usage::RunUsage;

pub mod effort;
pub(crate) mod keys;
pub mod state;
pub mod tools;

pub use state::{Flight, Forks, FormerBase};

/// The three operations the `fork_answer` group serves.
pub(crate) const OPS: &[&str] = &[
    ops::SESSION_FORK_PREPARE,
    ops::SESSION_FORK_ASK,
    ops::SESSION_FORK_END,
];

/// How long a fork lives without a question, in seconds (`role.describe.fork_idle_s`).
/// The provider's prompt cache that makes a fork cheap keeps the head's request for
/// minutes, so a fork left alone longer than this has lost what it was for.
pub const FORK_IDLE_S: u64 = 600;

/// How long a fork's records are kept after it ends or expires: its stored answers
/// replay for at least an hour (`fork_answer.replay`).
const ANSWERS_KEPT_MS: u64 = 3_600_000;

/// The longest a fork's question waits for its answer before the attempt is stopped and
/// answered `model_error`.
pub const ASK_LIMIT: std::time::Duration = std::time::Duration::from_secs(600);

/// The step refusal of a second model request in one ask: OpenCode carrying on after a
/// tool call, which a fork never runs.
pub const STEP_LIMIT: &str = "fork_step_limit";

/// Why a fork's tool call never runs, as the plugin's tool route answers it.
pub const TOOL_CALL_REFUSED: &str = "tool_call_refused";

/// The refusal of a model request in a fork's session while no question is asked there.
pub const NOT_ASKING: &str = "fork_not_asking";

/// The refusals of a fork's model request that end the turn at once. An ask answers them as
/// they are when they come before any model call. The spending limit comes only after one, so
/// its ask answers `model_error` with the usage of the requests that went out. Any other
/// refusal is the plugin failing on its own, which the ask answers `model_error`, too.
pub const REFUSALS: &[&str] = &[
    errors::FORK_BASE_UNAVAILABLE,
    errors::FORK_ACCOUNT_HELD,
    errors::FORK_ACCOUNT_BLOCKED,
    cortexkit_role_budget::SPEND_LIMIT_REACHED,
];

/// Routing refusals that are only a hold on the head's account: the ask may be retried.
const HELD_CODES: &[&str] = &[
    "account_hold",
    "account_pool_exhausted",
    "account_selection_unavailable",
];

/// The head's account a fork is pinned to: the one routing admitted last for the head's
/// session, on the route of the head's served request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FrozenAccount {
    pub account_id: String,
    pub credential_id: String,
    pub provider: String,
    pub model: String,
    /// The head's own `conversation_key`, from which the fork's is derived.
    pub head_key: String,
}

/// A prepared fork, as stored.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ForkRecord {
    pub fork_id: String,
    /// The head's runner reference.
    pub session_ref: String,
    /// The module that prepared the fork; only it may ask or end it.
    pub principal: String,
    /// The head's OpenCode session.
    pub head: String,
    /// The fork's child session on the OpenCode 2 server.
    pub child: String,
    /// The newest message the head stored when the fork was prepared. A head that no
    /// longer holds it (an undo) has no base for this fork. Empty in a record an earlier
    /// build wrote; such a fork has no base any more.
    #[serde(default)]
    pub at: String,
    /// When the fork was prepared, on this machine's wall clock in Unix milliseconds.
    /// It names the fork's base: the newest model request the head had sent by then,
    /// which only the plugin in the OpenCode 2 server holds, stamped with the same
    /// clock. It is never a test's clock (`prepared_at_ms` can be), because the plugin
    /// compares it with real time. Zero in a record an earlier build wrote.
    #[serde(default)]
    pub based_at_ms: u64,
    /// The model the head was on when the fork was prepared, as OpenCode names it
    /// (`{providerID, id, variant?}`): the child session is created on it.
    #[serde(default)]
    pub model: Value,
    #[serde(default)]
    pub base: FormerBase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account: Option<FrozenAccount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    route_decision_id: Option<String>,
    /// The model catalog's trust period when the base was prepared. The fork's questions
    /// go out only in the same one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog: Option<super::catalog_trust::Held>,
    pub prepared_at_ms: u64,
    /// When the fork's idle lifetime counts from: its prepare, then each answered ask.
    pub active_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at_ms: Option<u64>,
    /// A plan change dropped the fork's principal: nothing about the fork is served again.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub revoked: bool,
    /// The head's owner, as the bare module id the billing roots file records: the
    /// fork's child session is declared to Astrocyte under it (`runner::billing`).
    #[serde(default)]
    pub owner_principal: String,
    /// When the fork was found to take no more questions (ended, expired or revoked) with
    /// none in flight. From then on its child session is declared done to Astrocyte.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at_ms: Option<u64>,
    /// The child session was deleted from the shared server, and is declared no more.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub child_deleted: bool,
    /// The child session's messages that are the fork's earlier questions and answers, in
    /// order: a failed question and its partial answer are never among them.
    #[serde(default)]
    pub branch: Vec<String>,
}

impl ForkRecord {
    /// When the fork expires: `fork_idle_s` after its prepare or its last answered ask.
    fn expires_at(&self) -> u64 {
        self.active_at_ms.saturating_add(FORK_IDLE_S * 1000)
    }

    /// When the fork stopped taking questions, if it has: its end, or its expiry.
    fn finished_at(&self, now: u64) -> Option<u64> {
        let expiry = self.expires_at();
        match self.ended_at_ms {
            Some(ended) => Some(ended.min(expiry)),
            None => (now >= expiry).then_some(expiry),
        }
    }
}

/// One attempt of an ask that was in flight, as stored while it is.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FlightRecord {
    pub attempt: u64,
    pub run_id: String,
    /// The question's message in the fork's child session.
    pub question_mid: String,
    /// The routing admission the attempt holds, `(admission_id, routing module)`, so a
    /// restart can release it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission: Option<(String, String)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget_hold: Option<crate::routing::PlacedHold>,
    #[serde(
        default,
        deserialize_with = "crate::routing::read_paid_credits",
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub paid_credits: bool,
    /// A retry of a check must not change its estimate under the same request id.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    budget_questions: BTreeMap<u64, crate::runner::spend_check::Question>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort_hint: Option<effort::Hint>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort_change: Option<effort::Change>,
    /// Grants are saved before the host is allowed to send a request.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub steps: u64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub reports: BTreeMap<u64, tools::StepReport>,
    /// Granted steps the host knows ended with recorded usage or without a purchase.
    #[serde(default, skip_serializing_if = "std::collections::BTreeSet::is_empty")]
    pub settled_steps: std::collections::BTreeSet<u64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub calls: BTreeMap<String, tools::CallRoute>,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

impl FlightRecord {
    pub fn new(attempt: u64, run_id: String, question_mid: String) -> Self {
        Self {
            attempt,
            run_id,
            question_mid,
            admission: None,
            budget_hold: None,
            paid_credits: false,
            budget_questions: BTreeMap::new(),
            effort_hint: None,
            effort_change: None,
            steps: 0,
            reports: BTreeMap::new(),
            settled_steps: Default::default(),
            calls: BTreeMap::new(),
        }
    }

    pub fn usage(&self) -> RunUsage {
        let mut usage = RunUsage::new();
        for report in self.reports.values() {
            usage.record_step(&report.provider, &report.model, None, report.usage.into());
        }
        usage
    }
}

/// One ask on a fork, as stored: its question, how many attempts it took, its answer once
/// one is stored, and the attempt in flight while one is. Refusals are never stored, but
/// the attempts they took are counted.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AskRecord {
    pub question: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<ForkEffort>,
    #[serde(flatten)]
    pub policy: tools::AskPolicy,
    pub attempts: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer: Option<ForkAskReply>,
    /// The answer as the model wrote it, where `answer` left out numbers of messages that the
    /// model had copied from its request. The fork's next request repeats this one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub written: Option<String>,
    /// The run identity the answer's spend is recorded under.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flight: Option<FlightRecord>,
}

impl AskRecord {
    fn replay(
        &self,
        request: &ForkAskRequest,
        policy: &tools::AskPolicy,
    ) -> Result<Option<Value>, Refusal> {
        let reason = if &self.policy != policy {
            Some("this ask id was used with different allowed_tools or framing")
        } else if (self.answer.is_some() || policy.enabled())
            && (self.question != request.question || self.effort != request.effort)
        {
            Some("this ask id was used for another question or effort")
        } else {
            None
        };
        if let Some(reason) = reason {
            return Err(Refusal::new(errors::ASK_ID_REUSE, reason, None));
        }
        Ok(self
            .answer
            .as_ref()
            .map(|answer| serde_json::to_value(answer).expect("an answer is JSON")))
    }
}

fn unknown_fork() -> Refusal {
    Refusal::new(
        errors::UNKNOWN_FORK,
        "no such fork is open to this caller",
        None,
    )
}

pub fn base_unavailable(message: &str) -> Refusal {
    Refusal::new(errors::FORK_BASE_UNAVAILABLE, message, None)
}

pub fn unsupported() -> Refusal {
    Refusal::new(
        errors::FORK_UNSUPPORTED,
        "this session's host serves no forks",
        None,
    )
}

fn held(mismatch: Option<&str>) -> Refusal {
    let mismatch = mismatch.map(|which| ("mismatch".to_owned(), json!(which)));
    account_held(mismatch.into_iter().collect())
}

fn account_held(detail: Map<String, Value>) -> Refusal {
    Refusal::new(
        errors::FORK_ACCOUNT_HELD,
        "routing can't supply the head's account for the fork now",
        (!detail.is_empty()).then_some(Value::Object(detail)),
    )
}

fn blocked(routing_code: &str) -> Refusal {
    Refusal::new(
        errors::FORK_ACCOUNT_BLOCKED,
        "routing refused the fork's account",
        Some(json!({ "routing_code": routing_code })),
    )
}

/// The caller's attested principal as a plan's `fork_callers` names it: the bare module
/// id, spelled and matched as the plan's `readers` entries are (llm-runner §9.19), never
/// `reserved:<module id>`. It is also the principal a fork is bound to.
fn principal(binding: &Binding) -> Option<String> {
    match binding.attested() {
        Some(Principal::Reserved { module_id }) => Some(module_id.clone()),
        _ => None,
    }
}

/// Whether `principal` is among a plan's fork `callers`, matched as the same module.
fn listed(callers: &[String], principal: &str) -> bool {
    callers
        .iter()
        .any(|caller| crate::module_identity::same_module(caller, principal))
}

/// `params` as a strict request: a member outside `allowed` is refused by name before
/// anything else is read, as the group's new request types require.
fn strict<T: serde::de::DeserializeOwned>(params: &Value, allowed: &[&str]) -> Result<T, Refusal> {
    let object = params
        .as_object()
        .ok_or_else(|| Refusal::invalid("params"))?;
    if let Some(name) = object.keys().find(|key| !allowed.contains(&key.as_str())) {
        return Err(Refusal::invalid(name.clone()));
    }
    serde_json::from_value(params.clone()).map_err(|_| {
        let field = allowed
            .iter()
            .find(|name| !object.get(**name).is_some_and(Value::is_string))
            .copied()
            .unwrap_or("params");
        Refusal::invalid(field)
    })
}

/// The text of an OpenCode 2 assistant row's text items, in order, up to the item at
/// `until` (all of them when `None`).
fn row_text(row: &Value, until: Option<usize>) -> String {
    row["content"]
        .as_array()
        .into_iter()
        .flatten()
        .take(until.unwrap_or(usize::MAX))
        .filter(|item| item["type"] == "text")
        .filter_map(|item| item["text"].as_str())
        .collect()
}

/// What an ask's turn in the fork's session came to: the answer, the child session's
/// messages that join the fork's branch, and whether the answer ends the fork.
#[derive(Debug, PartialEq)]
pub struct Decided {
    pub reply: ForkAskReply,
    pub kept: Vec<String>,
    pub ends: bool,
    /// The payer row the fork's model request is billed with, written in the same store
    /// write as the answer. Hosts that send their own requests bill from the answer's
    /// usage. A host with a child session can instead match billing reports to its saved
    /// replies.
    pub payer: Option<crate::payer::report::Row>,
}

/// How a fork's one model request ended, as its host saw it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplyFinish {
    /// The model finished its answer.
    EndTurn,
    /// The provider cut the answer at its output limit.
    MaxTokens,
    /// The model asked for a tool, which a fork never runs.
    ToolCall,
    /// The eighth reply asked for a tool instead of finishing its answer.
    StepLimit,
    /// The request failed, or never got an answer.
    ModelError,
}

/// What a fork's model request came to, whichever host made it: the answer's text (for
/// a tool call, the text before the call), how it finished, and its usage. [`decide_reply`]
/// turns it into the stored answer, so the rules for the branch and the fork's end are
/// the same on every host.
#[derive(Clone, Debug, PartialEq)]
pub struct ForkReply {
    pub text: String,
    pub effort_applied: Option<ForkEffort>,
    pub finish: ReplyFinish,
    pub usage: RunUsage,
    /// The host's own ids of the answer's messages that join the fork's branch after the
    /// question when the answer does (OpenCode 2's stored rows); empty where the host keeps
    /// none.
    pub messages: Vec<String>,
    /// The payer row for the request, when the host bills it itself.
    pub payer: Option<crate::payer::report::Row>,
}

impl ForkReply {
    /// A request that came to nothing usable: no text, and the usage it reported.
    pub fn failed(usage: RunUsage) -> Self {
        Self {
            text: String::new(),
            effort_applied: None,
            finish: ReplyFinish::ModelError,
            usage,
            messages: Vec::new(),
            payer: None,
        }
    }
}

/// Decide an ask from what its model request came to. The question is the branch entry
/// `question`. A tool call answers with the text before the call, `tool_call_refused`,
/// and ends the fork; a failed request answers `model_error` with no text, and neither
/// the question nor a partial answer joins the branch; any other reply answers its text,
/// `max_tokens` when the provider cut it at its output limit.
pub fn decide_reply(question: &str, reply: ForkReply) -> Decided {
    let kept = || {
        let mut kept = vec![question.to_owned()];
        kept.extend(reply.messages.iter().cloned());
        kept
    };
    let (answer, finish, kept, ends) = match reply.finish {
        ReplyFinish::ToolCall => (
            reply.text.clone(),
            ForkFinish::ToolCallRefused,
            kept(),
            true,
        ),
        ReplyFinish::EndTurn => (reply.text.clone(), ForkFinish::EndTurn, kept(), false),
        ReplyFinish::MaxTokens => (reply.text.clone(), ForkFinish::MaxTokens, kept(), false),
        ReplyFinish::StepLimit => (reply.text.clone(), ForkFinish::StepLimit, kept(), false),
        ReplyFinish::ModelError => (String::new(), ForkFinish::ModelError, Vec::new(), false),
    };
    let mut answer = ForkAskReply::new(answer, finish, reply.usage);
    answer.effort_applied = reply.effort_applied;
    Decided {
        reply: answer,
        kept,
        ends,
        payer: reply.payer,
    }
}

/// Decide an ask from the rows the fork's session stored after its question
/// (`question_mid`), oldest first, by [`rows_reply`] and [`decide_reply`].
#[cfg(any(test, feature = "test-seams"))]
pub(crate) fn decide(question_mid: &str, rows: &[Value]) -> Decided {
    decide_reply(question_mid, rows_reply(rows))
}

/// What the rows an OpenCode 2 fork's child session stored after its question came to,
/// oldest first. Every finished model step adds its usage. The first reply holding a
/// tool call is the answer, up to the call; otherwise the last reply is, when it
/// completed without an error; anything else failed.
pub fn rows_reply(rows: &[Value]) -> ForkReply {
    rows_reply_inner(rows, None)
}

/// Interpret a tool-enabled OpenCode turn using the runner's granted request count.
/// Its loop can store an error for the refused continuation; that row made no request
/// and cannot replace reply eight as the answer, or contribute spend to the ask.
pub fn rows_reply_for_steps(rows: &[Value], steps: u64) -> ForkReply {
    rows_reply_inner(rows, Some(steps))
}

fn rows_reply_inner(rows: &[Value], granted: Option<u64>) -> ForkReply {
    let assistants: Vec<&Value> = rows
        .iter()
        .filter(|row| row["type"] == "assistant")
        .take(granted.map_or(usize::MAX, |steps| steps as usize))
        .collect();
    let mut usage = RunUsage::new();
    for row in &assistants {
        let step = crate::runner::usage::step(row);
        let errored = row.get("error").is_some_and(|e| !e.is_null());
        let completed = row["time"]["completed"].is_number();
        if (completed && !errored) || step.is_reported() {
            usage.record_step(
                row["model"]["providerID"].as_str().unwrap_or_default(),
                row["model"]["id"].as_str().unwrap_or_default(),
                row["model"]["variant"].as_str(),
                step,
            );
        }
    }
    let tool_in = |row: &&Value| {
        let at = row["content"]
            .as_array()?
            .iter()
            .position(|item| item["type"] == "tool")?;
        Some(at)
    };
    let terminal_tool = match granted {
        None => assistants
            .iter()
            .find_map(|row| Some((*row, tool_in(row)?))),
        Some(_) => assistants
            .last()
            .and_then(|row| Some((*row, tool_in(row)?))),
    };
    if let Some((row, at)) = terminal_tool {
        if granted.is_some_and(|steps| assistants.len() != steps as usize) {
            return ForkReply::failed(usage);
        }
        return ForkReply {
            text: row_text(row, Some(at)),
            effort_applied: None,
            finish: ReplyFinish::ToolCall,
            usage,
            messages: if granted.is_some() {
                assistants
                    .iter()
                    .filter_map(|row| row["id"].as_str().map(str::to_owned))
                    .collect()
            } else {
                row["id"].as_str().map(str::to_owned).into_iter().collect()
            },
            payer: None,
        };
    }
    match assistants.last() {
        Some(row)
            if row.get("error").is_none_or(Value::is_null)
                && row["time"]["completed"].is_number() =>
        {
            let finish = if row["finish"] == "length" {
                ReplyFinish::MaxTokens
            } else {
                ReplyFinish::EndTurn
            };
            ForkReply {
                text: row_text(row, None),
                effort_applied: None,
                finish,
                usage,
                messages: assistants
                    .iter()
                    .filter_map(|row| row["id"].as_str().map(str::to_owned))
                    .collect(),
                payer: None,
            }
        }
        _ => ForkReply::failed(usage),
    }
}

/// What a fork needs of the host serving its head: the OpenCode 2 server, or the Pi the
/// head runs in. Everything else about a fork (its records, admission, claims, ask records,
/// idle clock, retention and refusals) is the same on every host.
#[async_trait::async_trait]
pub trait ForkHost: Send + Sync {
    /// The questions this host's forks are asking now, and the forks' clock.
    fn forks(&self) -> &Arc<Forks>;

    /// The fork's own session for a new fork whose id ends in `id`: the session its
    /// model request is made and billed under.
    fn fork_session(&self, id: &str) -> String;

    /// The branch entry that stands for ask `ask_id`'s question.
    fn question_entry(&self, ask_id: &str) -> String;

    /// Whether the host can serve forks on `session` at all: `fork_unsupported` when it
    /// can't.
    fn serves(&self, _session: &SessionRecord) -> Result<(), Refusal> {
        Ok(())
    }

    /// The model the head's newest request went to, as OpenCode names a model
    /// (`{providerID, id, variant?}`); `None` when the host can't say.
    async fn session_model(&self, session: &SessionRecord, head: &str) -> Option<Value>;

    /// Whether the head has a model request the host served at or before its stored
    /// message `at`, the fork's base; `fork_base_unavailable` when it has none, decided
    /// before a fork id is given (llm-runner `fork_answer`). The default admits: a host
    /// that takes its base itself checks it when the fork prepares or first asks.
    async fn served_base(
        &self,
        _runner: &Runner,
        _session: &SessionRecord,
        _at: &str,
    ) -> Result<(), Refusal> {
        Ok(())
    }

    /// OpenCode needs both a listed variant and a matching plugin effort marker. Other
    /// hosts own their frozen request and resolve a gated hint themselves.
    async fn effort_change(
        &self,
        _runner: &Runner,
        _fork: &ForkRecord,
        _hint: effort::Hint,
    ) -> Option<effort::Change> {
        None
    }

    /// What the host needs before the fork's first question. `record` is stored by then;
    /// a refusal drops it again.
    async fn prepare(
        &self,
        runner: &Runner,
        session: &SessionRecord,
        record: &ForkRecord,
    ) -> Result<(), Refusal>;

    /// The flight of the attempt `record` of ask `ask_id`, whose question is `question`.
    fn flight(
        &self,
        runner: &Runner,
        fork: &ForkRecord,
        ask_id: &str,
        question: &str,
        record: &FlightRecord,
    ) -> Arc<Flight>;

    /// Make the attempt's one model request and answer what it came to, or why it was
    /// refused before any model call.
    async fn turn(
        &self,
        runner: &Runner,
        fork: &ForkRecord,
        flight: &Arc<Flight>,
        question: &str,
    ) -> Result<ForkReply, Refusal>;

    /// Carry on attempt `record` of ask `ask_id`, which was in flight when the last module
    /// instance stopped, on `claim`: the flight it flies, and what its request came to.
    /// Refused (the ask staying in flight) while the host can't be reached.
    async fn resume(
        &self,
        runner: &Runner,
        fork: &ForkRecord,
        ask_id: &str,
        ask: &AskRecord,
        record: &FlightRecord,
        claim: &mut state::Claim,
    ) -> Result<(Arc<Flight>, Result<ForkReply, Refusal>), Refusal>;

    /// Stop the fork's current model request if the host can interrupt it.
    async fn interrupt(&self, _runner: &Runner, _fork: &ForkRecord) {}

    /// Remove what the host keeps of `fork`, which is finished and has no question in
    /// flight. Answers whether it is gone; one that isn't is tried again on a later pass.
    async fn end(&self, runner: &Runner, fork: &ForkRecord) -> bool;
}

impl Runner {
    pub fn fork_store(&self) -> &Store {
        &self.store
    }

    /// The host serving forks on sessions of `harness`, if it serves any.
    pub fn fork_host(&self, harness: &str) -> Option<&dyn ForkHost> {
        self.hosts.get(harness).and_then(|host| host.fork_host())
    }

    /// The host serving `fork`, by the session its records name.
    pub fn fork_host_of(&self, fork: &ForkRecord) -> Option<&dyn ForkHost> {
        let harness = if pi::is_fork_session(&fork.child) {
            crate::runner::host::PI
        } else if claude_code::is_fork_session(&fork.child) {
            crate::runner::host::CLAUDE_CODE
        } else if antigravity::is_fork_session(&fork.child) {
            crate::runner::host::ANTIGRAVITY
        } else {
            crate::runner::host::OPENCODE2
        };
        self.fork_host(harness)
    }

    /// The fork's earlier questions and their answers, oldest first: the asks its branch
    /// lists, each with its stored answer. For a host that keeps no messages of its own for
    /// a fork, which lists its asks by their ids.
    pub fn fork_branch(&self, fork: &ForkRecord) -> Vec<(String, String)> {
        let asks: std::collections::HashMap<String, AskRecord> = self
            .store
            .read(&fork.session_ref, |tx| tx.fork_asks(&fork.fork_id))
            .unwrap_or_default()
            .into_iter()
            .collect();
        fork.branch
            .iter()
            .filter_map(|ask_id| {
                let ask = asks.get(ask_id)?;
                let answer = ask
                    .written
                    .clone()
                    .or(Some(ask.answer.as_ref()?.answer.clone()))?;
                Some((ask.question.clone(), answer))
            })
            .collect()
    }

    /// Serve `session.fork_prepare`, `session.fork_ask` or `session.fork_end` on the
    /// session the route is bound to. These decide their own admission: a fork's caller
    /// is the principal the plan lists in `fork_callers`, never the session's owner as
    /// such, and an unknown, foreign or revoked fork is told apart from none.
    pub(super) async fn fork_dispatch(
        &self,
        binding: &Binding,
        method: &str,
        params: &Value,
        deadline: tokio::time::Instant,
    ) -> Result<Value, Refusal> {
        match method {
            ops::SESSION_FORK_PREPARE => self.fork_prepare(binding, params).await,
            ops::SESSION_FORK_ASK => self.fork_ask_until(binding, params, deadline).await,
            ops::SESSION_FORK_END => self.fork_end(binding, params).await,
            _ => Err(Refusal::invalid("method")),
        }
    }

    /// [`Self::fork_dispatch`] for an in-process test of a host whose harness doesn't
    /// declare the `fork_answer` capability group yet (Pi), so that the runner's dispatch
    /// never routes its fork operations here.
    #[cfg(any(test, feature = "test-seams"))]
    pub async fn fork_call_for_test(
        &self,
        binding: &Binding,
        method: &str,
        params: Value,
    ) -> Result<Value, Refusal> {
        self.fork_dispatch(
            binding,
            method,
            &params,
            tokio::time::Instant::now() + std::time::Duration::from_secs(60),
        )
        .await
    }
}

/// Whether a fork's own session `session` is billed by the payer rows its host writes
/// alone, with no session on any server for Astrocyte to read: a Pi, Claude Code or
/// Antigravity fork's.
/// The billing roots file never lists one.
pub fn billed_by_rows(session: &str) -> bool {
    pi::is_fork_session(session)
        || claude_code::is_fork_session(session)
        || antigravity::is_fork_session(session)
}

/// One fork model request its host bills itself, as its `fork_answer` payer row states it.
pub struct ForkBill<'a> {
    /// The head's harness, as the payer store names it.
    pub harness: &'a str,
    /// The attempt's run id, which names the row.
    pub run_id: &'a str,
    pub provider: &'a str,
    pub model: &'a str,
    pub credential_id: String,
    pub account_id: Option<String>,
    pub paid_credits: bool,
    pub charge_basis: Option<String>,
    /// `completed`, `cut` or `failed`.
    pub outcome: &'a str,
    pub provider_request_id: Option<String>,
    pub provider_response_id: Option<String>,
    /// The counts the answer reported; `None` when it reported none.
    pub usage: Option<crate::payer::report::Usage>,
}

/// The payer row of a fork's model request under the fork's own session: `fork_answer`,
/// row-less (no transcript row stands for the request, so the row carries the usage its
/// answer reported for its model).
pub fn fork_answer_row(fork: &ForkRecord, bill: ForkBill<'_>) -> crate::payer::report::Row {
    use crate::payer::report::{kinds, ModelUsage, Report, Row};
    let report = Report {
        attempt_id: bill.run_id.to_owned(),
        request_kind: kinds::FORK_ANSWER.to_owned(),
        credential_id: bill.credential_id,
        sign_in: None,
        account_id: bill.account_id,
        paid_credits: bill.paid_credits,
        admission_id: None,
        step_token: None,
        provider: bill.provider.to_owned(),
        model: bill.model.to_owned(),
        provider_request_id: bill.provider_request_id,
        provider_response_id: bill.provider_response_id,
        user_message_id: None,
        status: None,
        outcome: bill.outcome.to_owned(),
        usage: None,
        usage_by_model: bill.usage.map(|usage| {
            vec![ModelUsage {
                model_used: bill.model.to_owned(),
                usage,
            }]
        }),
        attempt: 1,
        charge_basis: bill.charge_basis,
        cache: None,
        cache_chain: None,
        fallback: None,
        billing_exhausted: false,
        gateway_run: None,
    };
    Row::row_less(&report, bill.harness, &fork.child, kinds::FORK_ANSWER)
}

pub mod antigravity;
pub mod claude_code;
pub mod opencode2;
mod ops_impl;
pub mod pi;
mod reconcile;
mod spending;
pub(super) use reconcile::BaseReconciliation;

#[cfg(any(test, feature = "test-seams"))]
pub(crate) mod stand_in;
#[cfg(test)]
mod tests;
