//! The gateway builds and sends a fork's model request without the agent.
//!
//! A fork answers a side question from its chat's newest planner request as of the fork's
//! preparation (`kept.rs`). No agent sees the fork, and the chat's step journal never holds
//! it. The request is that kept body with its `contents` extended by the chat's finished
//! answer (when it joins), the fork's earlier questions and answers, and the question.
//! Every other member is copied byte for byte (`fork/body.rs`), so Google's prefix cache
//! still matches; only `maxOutputTokens` may go down.
//!
//! Around it goes the same envelope as around the chat's requests, with the chat's own
//! conversation and session ids. The fork is a trajectory of its own in that conversation,
//! so its request ids never equal one of the chat's and the chat's step count stays as it is
//! (`native_forward/fork.rs`).
use super::{
    kept::{Kept, KeptRequest},
    provider_error::{self, Outcome},
    services::{CATALOG_WITHDRAWN, CREDENTIAL_ROTATED},
    stream, Account, AccountReport, CatalogCheck, CatalogGate, ForkCall, ForwardCall, Receipt,
    ReceiptRead, RunBinding, Session, State, VaultReport,
};
use crate::antigravity::fork::ToolAsk;
use crate::catalog_trust::{Held, TrustRefusal};
use crate::claude_code::mcp;
use crate::native_tools::Outcome as ToolOutcome;
use crate::payer::report::names;
use crate::runner::{
    fork::{ForkReply, ReplyFinish},
    host::{ModelToolCall, ToolPosition},
    Refusal,
};
use crate::upload::Progress;
use cortexkit_role_llm_runner::usage::RunUsage;
use hyper::header::{HeaderValue, CONTENT_TYPE};
use hyper::StatusCode;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;

mod base_file;
mod body;
mod reply;

pub(crate) use base_file::{load_answers, save_answers};
pub(crate) use body::ForkBody;
use reply::Call;
pub(crate) use reply::{repeated, Reply};

/// How much of a refusal's body is read, as for the chat's own requests.
const MAX_ERROR_BYTES: usize = 64 * 1024;

/// How the module reaches what the gateway keeps for forks, and sends a fork's request.
pub(crate) struct ForkLane {
    state: Arc<State>,
    #[cfg(test)]
    before_publication: Mutex<Option<PublicationHold>>,
}

#[cfg(test)]
type PublicationHold = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

/// The kept request a fork is prepared on, and the chat's answer to it when that joins.
/// Both are fixed here: an answer that comes later never joins, even in the same
/// millisecond.
pub(crate) struct KeptBase {
    request: Arc<KeptRequest>,
    answer: Option<Value>,
}

impl KeptBase {
    pub(crate) fn account(&self) -> &Account {
        &self.request.account
    }
}

/// A fork's base as it was saved, which every question of the fork is asked on.
pub(crate) struct ForkBase {
    body: String,
    answer: Option<Value>,
    user_agent: Option<HeaderValue>,
    model: String,
    route_id: String,
    account: Account,
    generation: Option<u64>,
    /// The chat had a compaction provider when it sent the request. All of the fork's
    /// requests follow that, whatever the chat has later.
    has_provider: bool,
    catalog: Held,
}

impl ForkBase {
    /// The model the chat's request went to, which the fork's goes to.
    pub(crate) fn model(&self) -> &str {
        &self.model
    }

    pub(crate) fn answer_joins(&self) -> bool {
        self.answer.is_some()
    }
}

/// An earlier question of the fork, and the item its answer is repeated as.
pub(crate) type Turn = (String, Option<Value>);

/// What one fork question is asked with.
pub(crate) struct ForkAsk<'a> {
    /// The chat's reference, whose conversation the request belongs to.
    pub session_ref: &'a str,
    /// The fork's own session.
    pub fork_session: &'a str,
    pub run_id: &'a str,
    pub branch: &'a [Turn],
    pub question: &'a str,
    /// The chat's own output limit; the request's is the lower of it and the base's.
    pub max_tokens: Option<u64>,
    /// The account routing admitted for the question; the base's own when it admitted none.
    pub account: Option<Account>,
    pub limit: Duration,
    /// Stops the request once it holds `true` (the fork ended).
    pub stop: &'a tokio::sync::watch::Sender<bool>,
    pub trust: &'a dyn Trust,
}

/// Whether what was built from the model catalog may still go out.
#[async_trait::async_trait]
pub(crate) trait Trust: Send + Sync {
    async fn check(&self, held: &Held) -> Result<(), TrustRefusal>;
}

/// The gateway's check before each send, for a fork: the chat's run hears nothing of it.
struct BaseCatalog<'a> {
    trust: &'a dyn Trust,
    held: &'a Held,
    refused: Mutex<Option<TrustRefusal>>,
}

#[async_trait::async_trait]
impl CatalogCheck for BaseCatalog<'_> {
    async fn check(&self, _session: &Session) -> Result<(), super::Refusal> {
        self.trust.check(self.held).await.map_err(|refusal| {
            *self.refused.lock().unwrap_or_else(|p| p.into_inner()) = Some(refusal);
            super::Refusal::new(
                StatusCode::BAD_REQUEST,
                CATALOG_WITHDRAWN,
                refusal.message(),
            )
        })
    }
}

/// Why a fork's question wasn't sent.
#[derive(Debug, PartialEq)]
pub(crate) enum NotSent {
    /// The model catalog its base was built from isn't the trusted one.
    Untrusted(TrustRefusal),
    Failed(String),
}

impl From<String> for NotSent {
    fn from(why: String) -> Self {
        Self::Failed(why)
    }
}

impl From<super::Refusal> for NotSent {
    fn from(refusal: super::Refusal) -> Self {
        Self::Failed(refusal.message)
    }
}

impl std::fmt::Display for NotSent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Untrusted(refusal) => refusal.fmt(f),
            Self::Failed(why) => f.write_str(why),
        }
    }
}

/// What a fork's request came to.
pub(crate) struct ForkSent {
    /// Google's HTTP status, or `None` when no answer came.
    pub status: Option<u16>,
    /// How far the last request came: Google can have worked on one that it got some of.
    pub progress: Arc<Progress>,
    pub reply: Reply,
    pub finish: ReplyFinish,
    pub model: String,
    pub account: Account,
    pub request_id: Option<String>,
    /// How Google's answer ended, in payer row terms: `completed`, `cut` or `failed`.
    pub outcome: &'static str,
    /// What Google's refusal says of the account, for routing.
    pub refused: Option<AccountReport>,
}

impl ForkLane {
    pub(super) fn new(state: Arc<State>) -> Self {
        Self {
            state,
            #[cfg(test)]
            before_publication: Mutex::default(),
        }
    }

    fn kept(&self) -> &Kept {
        &self.state.kept
    }

    /// Whether the chat `session_ref` has sent a request a fork could be based on.
    pub(crate) fn has_base(&self, session_ref: &str) -> bool {
        self.kept().sent(session_ref, u64::MAX).is_some()
    }

    /// The newest request the chat had sent by `at_ms`, with its answer as it stands now. A
    /// request still on its way is waited for: an older one never stands in for it.
    pub(crate) async fn wait_base(
        &self,
        session_ref: &str,
        at_ms: u64,
        deadline: tokio::time::Instant,
    ) -> Option<KeptBase> {
        let sent = self.kept().sent(session_ref, at_ms)?;
        let request = tokio::time::timeout_at(deadline, sent.wait())
            .await
            .ok()??;
        let answer = request.answer_by(at_ms);
        Some(KeptBase { request, answer })
    }

    pub(crate) fn save_base(
        &self,
        base: &KeptBase,
        path: &std::path::Path,
        head: &str,
        fork_id: &str,
    ) -> std::io::Result<()> {
        base.save(path, head, fork_id, || {
            #[cfg(test)]
            {
                let hold = self.before_publication.lock().unwrap().take();
                if let Some((paused, release)) = hold {
                    let _ = paused.send(());
                    let _ = release.blocking_recv();
                }
            }
        })
    }

    #[cfg(test)]
    pub(crate) fn hold_next_base_publication(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (paused, waiting) = tokio::sync::oneshot::channel();
        let (release, held) = tokio::sync::oneshot::channel();
        *self.before_publication.lock().unwrap() = Some((paused, held));
        (waiting, release)
    }

    /// The model the chat's newest kept request went to.
    pub(crate) fn newest_model(&self, session_ref: &str) -> Option<String> {
        self.kept().newest_model(session_ref)
    }

    /// Drop what is kept for a chat the module no longer hosts.
    pub(crate) fn forget(&self, session_ref: &str) {
        self.kept().forget(session_ref);
    }

    /// Send a fork's question on `base` and read its reply. `Err` says why nothing was sent.
    pub(crate) async fn ask(
        &self,
        base: &ForkBase,
        ask: &ForkAsk<'_>,
    ) -> Result<ForkSent, NotSent> {
        let body = question_body(base, ask, ask.question)?;
        self.send(base, ask, &body).await
    }

    /// Ask with the caller's tool list: the shared runner grants each send and decides each
    /// call, and the calls with their results go after the question for the next send.
    pub(crate) async fn ask_with_tools(
        &self,
        base: &ForkBase,
        mut ask: ForkAsk<'_>,
        run: ToolAsk<'_>,
    ) -> Result<ForkReply, Refusal> {
        let failed = || ForkReply::failed(RunUsage::new());
        let question = match &run.policy.framing {
            Some(framing) => format!("{framing}\n\n{}", ask.question),
            None => ask.question.to_owned(),
        };
        let asked = match question_body(base, &ask, &question) {
            Ok(body) => body,
            Err(why) => {
                tracing::warn!(target: "antigravity", %why, "the fork's request couldn't be built");
                return Ok(failed());
            }
        };
        run.base(base.generation);
        // One deadline for the whole question: each send gets only what is left of it.
        let deadline = tokio::time::Instant::now() + ask.limit;
        let mut suffix: Vec<Value> = Vec::new();
        loop {
            let grant = run.step().await?;
            let Some(step) = grant["step"].as_u64() else {
                return Ok(failed());
            };
            let last = grant["append"].as_str();
            if let Some(instruction) = last {
                let Some(results) = suffix
                    .last_mut()
                    .and_then(|results| results["parts"].as_array_mut())
                else {
                    run.not_bought(step)?;
                    return Ok(failed());
                };
                results.push(json!({"text": instruction}));
            }
            let body = match asked.with(&suffix) {
                Ok(body) => body,
                Err(why) => {
                    run.not_bought(step)?;
                    tracing::warn!(target: "antigravity", %why, "the fork's continuation couldn't be built");
                    return Ok(failed());
                }
            };
            ask.account = run.account();
            ask.limit = deadline.saturating_duration_since(tokio::time::Instant::now());
            let sent = match self.send(base, &ask, &body).await {
                Ok(sent) => sent,
                Err(why) => {
                    run.not_bought(step)?;
                    if let NotSent::Untrusted(refusal) = why {
                        if step == 1 {
                            return Err(refusal.refusal());
                        }
                        return Ok(failed());
                    }
                    tracing::warn!(target: "antigravity", %why, "the fork's request couldn't be sent");
                    return Ok(failed());
                }
            };
            if !run.report(step, &sent, &body)? {
                return Ok(failed());
            }
            if *ask.stop.borrow() {
                return Ok(failed());
            }
            if sent.finish != ReplyFinish::ToolCall || run.policy.allowed_tools.is_none() {
                return Ok(run.reply(&sent).await);
            }
            let (Some(calls), Some(reply)) = (sent.reply.calls(), sent.reply.item()) else {
                return Ok(failed());
            };
            let results = run_calls(&run, step, &sent.reply, calls).await;
            if *ask.stop.borrow() {
                return Ok(failed());
            }
            if last.is_some() {
                // The runner decides the finish from its own step count and this tool reply.
                return Ok(run.reply(&sent).await);
            }
            suffix.push(repeated(reply, base.has_provider));
            suffix.push(json!({"role": "user", "parts": results}));
        }
    }

    /// One model request, sent again only when the account's token had just been renewed: a
    /// rate limit ends the question, whose caller can ask again.
    async fn send(
        &self,
        base: &ForkBase,
        ask: &ForkAsk<'_>,
        body: &ForkBody,
    ) -> Result<ForkSent, NotSent> {
        let deadline = tokio::time::Instant::now() + ask.limit;
        let mut stop = ask.stop.subscribe();
        let account = ask.account.clone().unwrap_or_else(|| base.account.clone());
        let mut sent = ForkSent {
            status: None,
            progress: Arc::default(),
            reply: Reply::default(),
            finish: ReplyFinish::ModelError,
            model: base.model.clone(),
            account,
            request_id: None,
            outcome: names::FAILED,
            refused: None,
        };
        // Dropping the exchange closes its connection, which cancels the request.
        let cut = tokio::select! {
            biased;
            _ = stop.wait_for(|stopped| *stopped) => true,
            () = tokio::time::sleep_until(deadline) => {
                tracing::warn!(target: "antigravity",
                    "a fork's answer didn't end within its limit; it is dropped");
                true
            }
            exchanged = self.exchange(base, ask, body, &mut sent) => {
                exchanged?;
                false
            }
        };
        if sent.status == Some(200) {
            if sent.reply.complete() && !cut {
                sent.outcome = names::COMPLETED;
                sent.finish = sent.reply.finish();
            } else {
                sent.outcome = names::CUT;
            }
        }
        Ok(sent)
    }

    async fn exchange(
        &self,
        base: &ForkBase,
        ask: &ForkAsk<'_>,
        body: &ForkBody,
        sent: &mut ForkSent,
    ) -> Result<(), NotSent> {
        let deps = &self.state.deps;
        // Named for the fork, so nothing below can take it for the chat's run.
        let session = Session {
            session_ref: ask.fork_session.to_owned(),
            run: RunBinding {
                run_id: ask.run_id.to_owned(),
                turn_id: String::new(),
                model: base.model.clone(),
                route_id: base.route_id.clone(),
                input_token_limit: 0,
                output_token_limit: 0,
                spend_admission_id: None,
            },
        };
        let catalog = BaseCatalog {
            trust: ask.trust,
            held: &base.catalog,
            refused: Mutex::default(),
        };
        let account = sent.account.clone();
        let mut receipt = self.receipt(&account, ReceiptRead::Current).await?;
        let at_ms = crate::now().0;
        let (mut reread, mut renewed) = (false, false);
        loop {
            sent.progress = Arc::default();
            let response = deps
                .forward
                .send_fork(ForkCall {
                    call: ForwardCall {
                        session_ref: ask.session_ref,
                        project: &receipt.project,
                        route_id: &base.route_id,
                        body: &Value::Null,
                        account: &account,
                        record_version: receipt.record_version,
                        user_agent: base.user_agent.as_ref(),
                        retry: renewed,
                        fresh: renewed,
                        catalog: CatalogGate {
                            check: &catalog,
                            session: &session,
                        },
                    },
                    body,
                    trajectory: ask.fork_session,
                    at_ms,
                    progress: &sent.progress,
                })
                .await;
            let response = match response {
                Ok(response) => response,
                Err(refusal) if refusal.code == CREDENTIAL_ROTATED && !reread => {
                    receipt = self.receipt(&account, ReceiptRead::Fresh).await?;
                    reread = true;
                    continue;
                }
                // Google may have worked on it: `sent` says that no answer came.
                Err(refusal) if super::upload::was_sent(&refusal) => return Ok(()),
                Err(refusal) => {
                    let untrusted = catalog
                        .refused
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .take();
                    return Err(untrusted.map_or_else(|| refusal.into(), NotSent::Untrusted));
                }
            };
            let status = response.status();
            sent.status = Some(status.as_u16());
            sent.request_id = response
                .headers()
                .get("request-id")
                .and_then(|value| value.to_str().ok())
                .filter(|id| !id.is_empty())
                .map(str::to_owned);
            if status.is_success() {
                let streamed = response
                    .headers()
                    .get(CONTENT_TYPE)
                    .and_then(|kind| kind.to_str().ok())
                    .is_some_and(|kind| kind.starts_with("text/event-stream"));
                if streamed {
                    let read = stream::read(response.into_body(), |event| sent.reply.event(event));
                    if let Err(error) = read.await {
                        tracing::warn!(target: "antigravity", %error, "a fork's answer broke off");
                    }
                }
                return Ok(());
            }
            let observed_at_ms = crate::now().0;
            let named = super::generate::retry_after(&response);
            let refusal = super::native_forward::collect(response, MAX_ERROR_BYTES)
                .await
                .unwrap_or_default();
            tracing::warn!(target: "antigravity", status = status.as_u16(),
                "Google refused a fork's request");
            match provider_error::classify(status, &refusal) {
                Outcome::Exhausted { resets_at_ms } => {
                    sent.refused = Some(AccountReport::Exhausted { resets_at_ms });
                }
                Outcome::TransientBackoff => {
                    let wait = named.unwrap_or(super::generate::BACKOFF_UNNAMED);
                    sent.refused = Some(AccountReport::TransientBackoff {
                        retry_at_ms: observed_at_ms
                            .saturating_add(u64::try_from(wait.as_millis()).unwrap_or(u64::MAX)),
                    });
                }
                Outcome::SignedOut { condition, .. } => {
                    sent.refused = Some(AccountReport::SignedOut);
                    let status = status.as_u16();
                    self.report(
                        receipt,
                        VaultReport::Condition {
                            reason: condition,
                            status,
                        },
                    )
                    .await;
                }
                Outcome::Unauthorized if !renewed => {
                    receipt = self.receipt(&account, ReceiptRead::Fresh).await?;
                    renewed = true;
                    continue;
                }
                Outcome::Unauthorized => {
                    let status = status.as_u16();
                    self.report(receipt, VaultReport::AuthFailure { status })
                        .await;
                }
                Outcome::Unavailable | Outcome::Refusal => {}
            }
            return Ok(());
        }
    }

    async fn receipt(&self, account: &Account, read: ReceiptRead) -> Result<Receipt, NotSent> {
        Ok(super::generate::receipt(&self.state, account, read).await?)
    }

    /// The report belongs to the credential Google refused, also when the question it was
    /// refused for is stopped meanwhile.
    async fn report(&self, receipt: Receipt, report: VaultReport) {
        super::generate::report_terminal_vault(&self.state, receipt, report).await;
    }
}

/// `base`'s body with the chat's answer when it joins, the fork's earlier questions and
/// answers, and `question`. An earlier question whose answer has no words is left out with
/// it: a model item needs a part.
fn question_body(base: &ForkBase, ask: &ForkAsk<'_>, question: &str) -> Result<ForkBody, String> {
    let answered = |item: &Value| repeated(item.clone(), base.has_provider);
    let mut items: Vec<Value> = base.answer.iter().map(answered).collect();
    for (asked, answer) in ask.branch {
        if let Some(answer) = answer {
            items.push(user(asked));
            items.push(answered(answer));
        }
    }
    items.push(user(question));
    ForkBody::new(&base.body, ask.max_tokens)?.with(&items)
}

fn user(text: &str) -> Value {
    json!({"role": "user", "parts": [{"text": text}]})
}

/// Have the runner decide and run the reply's calls, in order, and answer the parts of the
/// item with their results: each result under its call's name, then any pictures.
async fn run_calls(run: &ToolAsk<'_>, step: u64, reply: &Reply, calls: &[Call]) -> Vec<Value> {
    let model_calls: Vec<_> = calls
        .iter()
        .map(|call| ModelToolCall {
            id: call.id.clone(),
            name: call.name.clone(),
            arguments: call.arguments.clone(),
            refused: false,
        })
        .collect();
    let mut results = Vec::with_capacity(calls.len());
    let mut pictures = Vec::new();
    for call in calls {
        let position = reply
            .response_id
            .as_deref()
            .and_then(|id| ToolPosition::find(id, &call.id, model_calls.clone()));
        let outcome = run
            .execute(step, &call.name, &call.id, call.arguments.clone(), position)
            .await;
        results.push(tool_result(&call.declared, outcome, &mut pictures));
    }
    results.append(&mut pictures);
    results
}

/// A call's result as the agent puts one into a request, from the same MCP result its tool
/// server would have answered the agent with.
fn tool_result(name: &str, outcome: ToolOutcome, pictures: &mut Vec<Value>) -> Value {
    let answer = json!({"accepted": true, "result": outcome});
    let result = mcp::reply::result(&answer, &Value::Null);
    let mut words = Vec::new();
    for part in result["content"].as_array().into_iter().flatten() {
        if let Some(text) = part["text"].as_str() {
            words.push(text);
        } else if part["type"] == "image" {
            pictures.push(json!({"inlineData": {
                "mimeType": part["mimeType"], "data": part["data"]}}));
        }
    }
    let member = if result["isError"] == true {
        "error"
    } else {
        "output"
    };
    json!({"functionResponse": {"name": name, "response": {member: words.join("\n")}}})
}

#[cfg(test)]
mod tests;
