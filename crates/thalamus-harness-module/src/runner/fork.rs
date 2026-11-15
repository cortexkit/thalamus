//! Fork answers (llm-runner `fork_answer`, contract §9.20) on OpenCode 2 heads.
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
    self, ForkAskReply, ForkAskRequest, ForkEndReply, ForkFinish, ForkPrepareReply,
};
use cortexkit_role_llm_runner::usage::RunUsage;

pub(crate) mod keys;
pub(crate) mod state;

pub(crate) use state::{Flight, Forks, FormerBase};

/// The three operations the `fork_answer` group serves.
pub(crate) const OPS: &[&str] = &[
    ops::SESSION_FORK_PREPARE,
    ops::SESSION_FORK_ASK,
    ops::SESSION_FORK_END,
];

/// How long a fork lives without a question, in seconds (`role.describe.fork_idle_s`).
/// The provider's prompt cache that makes a fork cheap keeps the head's request for
/// minutes, so a fork left alone longer than this has lost what it was for.
pub(crate) const FORK_IDLE_S: u64 = 600;

/// How long a fork's records are kept after it ends or expires: its stored answers
/// replay for at least an hour (`fork_answer.replay`).
const ANSWERS_KEPT_MS: u64 = 3_600_000;

/// The longest a fork's question waits for its answer before the attempt is stopped and
/// answered `model_error`.
const ASK_LIMIT: std::time::Duration = std::time::Duration::from_secs(600);

/// How often an ask looks whether the fork's session finished its turn.
const ASK_POLL: std::time::Duration = std::time::Duration::from_millis(100);

/// How long an ask waits for the fork's session to start its turn before it takes the
/// turn as never started.
const START_LIMIT: std::time::Duration = std::time::Duration::from_secs(10);

/// The step refusal of a second model request in one ask: OpenCode carrying on after a
/// tool call, which a fork never runs.
pub(crate) const STEP_LIMIT: &str = "fork_step_limit";

/// Why a fork's tool call never runs, as the plugin's tool route answers it.
pub(crate) const TOOL_CALL_REFUSED: &str = "tool_call_refused";

/// The refusal of a model request in a fork's session while no question is asked there.
pub(crate) const NOT_ASKING: &str = "fork_not_asking";

/// The refusals of a fork's model request an ask answers as they are. Any other refusal
/// is the plugin failing on its own, before any model call, which the ask answers
/// `model_error`.
const REFUSALS: &[&str] = &[
    errors::FORK_BASE_UNAVAILABLE,
    errors::FORK_ACCOUNT_HELD,
    errors::FORK_ACCOUNT_BLOCKED,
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
pub(crate) struct FrozenAccount {
    pub account_id: String,
    pub credential_id: String,
    pub provider: String,
    pub model: String,
    /// The head's own `conversation_key`, from which the fork's is derived.
    pub head_key: String,
}

/// A prepared fork, as stored.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ForkRecord {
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
pub(crate) struct FlightRecord {
    pub attempt: u64,
    pub run_id: String,
    /// The question's message in the fork's child session.
    pub question_mid: String,
    /// The routing admission the attempt holds, `(admission_id, routing module)`, so a
    /// restart can release it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission: Option<(String, String)>,
}

/// One ask on a fork, as stored: its question, how many attempts it took, its answer once
/// one is stored, and the attempt in flight while one is. Refusals are never stored, but
/// the attempts they took are counted.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct AskRecord {
    pub question: String,
    pub attempts: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer: Option<ForkAskReply>,
    /// The run identity the answer's spend is recorded under.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flight: Option<FlightRecord>,
}

fn unknown_fork() -> Refusal {
    Refusal::new(
        errors::UNKNOWN_FORK,
        "no such fork is open to this caller",
        None,
    )
}

fn base_unavailable(message: &str) -> Refusal {
    Refusal::new(errors::FORK_BASE_UNAVAILABLE, message, None)
}

fn unsupported() -> Refusal {
    Refusal::new(
        errors::FORK_UNSUPPORTED,
        "this session's host serves no forks",
        None,
    )
}

fn held(routing_code: Option<&str>, mismatch: Option<&str>) -> Refusal {
    let mut detail = Map::new();
    if let Some(code) = routing_code {
        detail.insert("routing_code".into(), json!(code));
    }
    if let Some(mismatch) = mismatch {
        detail.insert("mismatch".into(), json!(mismatch));
    }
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
pub(crate) struct Decided {
    pub reply: ForkAskReply,
    pub kept: Vec<String>,
    pub ends: bool,
}

/// Decide an ask from the rows the fork's session stored after its question
/// (`question_mid`), oldest first. Every finished model step adds its usage. A reply
/// holding a tool call answers with the text before the call, `tool_call_refused`, and
/// ends the fork; a failed turn answers `model_error` with no text, and neither the
/// question nor the partial answer joins the branch; any other reply answers its text,
/// `max_tokens` when the provider cut it at its output limit.
pub(crate) fn decide(question_mid: &str, rows: &[Value]) -> Decided {
    let assistants: Vec<&Value> = rows
        .iter()
        .filter(|row| row["type"] == "assistant")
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
    let tool = assistants.iter().find_map(|row| {
        let at = row["content"]
            .as_array()?
            .iter()
            .position(|item| item["type"] == "tool")?;
        Some((*row, at))
    });
    if let Some((row, at)) = tool {
        let mut kept = vec![question_mid.to_owned()];
        kept.extend(row["id"].as_str().map(str::to_owned));
        return Decided {
            reply: ForkAskReply::new(row_text(row, Some(at)), ForkFinish::ToolCallRefused, usage),
            kept,
            ends: true,
        };
    }
    match assistants.last() {
        Some(row)
            if row.get("error").is_none_or(Value::is_null)
                && row["time"]["completed"].is_number() =>
        {
            let finish = if row["finish"] == "length" {
                ForkFinish::MaxTokens
            } else {
                ForkFinish::EndTurn
            };
            let mut kept = vec![question_mid.to_owned()];
            kept.extend(
                assistants
                    .iter()
                    .filter_map(|row| row["id"].as_str().map(str::to_owned)),
            );
            Decided {
                reply: ForkAskReply::new(row_text(row, None), finish, usage),
                kept,
                ends: false,
            }
        }
        _ => Decided {
            reply: ForkAskReply::new("", ForkFinish::ModelError, usage),
            kept: Vec::new(),
            ends: false,
        },
    }
}

impl Runner {
    /// The OpenCode 2 host, which serves forks for its sessions.
    fn fork_host(&self) -> Option<&crate::opencode2::Opencode2Host> {
        self.hosts
            .get(crate::opencode2::HARNESS)
            .and_then(|host| host.opencode2())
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
    ) -> Result<Value, Refusal> {
        match method {
            ops::SESSION_FORK_PREPARE => self.fork_prepare(binding, params).await,
            ops::SESSION_FORK_ASK => self.fork_ask(binding, params).await,
            ops::SESSION_FORK_END => self.fork_end(binding, params).await,
            _ => Err(Refusal::invalid("method")),
        }
    }
}

mod ops_impl;

#[cfg(test)]
mod tests;
