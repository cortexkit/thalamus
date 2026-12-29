//! The gateway builds and sends a fork's model request without a Claude Code process.
//!
//! A fork answers a side question from its head's newest request as of the fork's
//! preparation, kept here exactly as it went out (`kept.rs`), without ever writing to the
//! head: no Claude Code process sees the fork, and its session file never holds it. The
//! request is that kept body with its `messages` extended by the head's finished answer
//! (when it joins), the fork's earlier questions and answers, and the question. Every
//! other top-level member is copied byte for byte (`system`, `tools`, `thinking`, effort,
//! `metadata`, `stream`), so the provider's prompt cache reads the head's prefix up to the
//! base's last cache marker. Only `max_tokens` may change, lowered to the fork's own limit:
//! the cache doesn't key on it. No cache marker is added, since the appended messages are
//! small and a marker would pay a cache write for nothing.
//!
//! The request goes out with the headers the head's request went with and the fork's
//! credential, and its streamed reply is read here: the text before the first tool call,
//! and how it ended. When a question supplies a tool allowlist, native assistant blocks
//! and matching tool results are appended to the same request bytes for each continuation.
use super::{
    credential,
    forward::{self, Sender},
    kept::{Assembler, Kept, KeptRequest, ReplyUsage},
    scan, State,
};
use crate::claude_code::fork::ToolAsk;
use crate::payer::report::names;
use crate::runner::fork::{effort::Hint, ForkReply, ReplyFinish};
use crate::upload::{Progress, Reached};
use crate::{native_tools::Outcome, runner::Refusal};
use bytes::Bytes;
use cortexkit_role_llm_runner::fork_answer::ForkEffort;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

pub(super) mod base_file;

/// The largest whole (non-streamed) reply read. Claude Code asks for a stream, which a
/// fork's request keeps, so a whole one is only a provider's fallback.
const MESSAGE_CAP: usize = 64 * 1024 * 1024;

/// Why a fork's question wasn't sent.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum NotSent {
    /// The model catalog its base was built from isn't the trusted one.
    Untrusted(crate::catalog_trust::TrustRefusal),
    Failed(String),
}

impl From<String> for NotSent {
    fn from(why: String) -> Self {
        Self::Failed(why)
    }
}

impl From<&str> for NotSent {
    fn from(why: &str) -> Self {
        Self::Failed(why.into())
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

/// How the module reaches what the gateway keeps for forks, and sends a fork's request.
pub(crate) struct ForkLane {
    kept: Arc<Kept>,
    prepared: Mutex<HashMap<String, Prepared>>,
    sender: Arc<Sender>,
    vault: Arc<credential::Vault>,
    /// The module's sessions, asked before each send whether it may still go out.
    sessions: Arc<dyn super::GatewaySessions>,
    #[cfg(test)]
    before_publication: Mutex<Option<PublicationHold>>,
}

#[cfg(test)]
type PublicationHold = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

/// The request a fork is based on, and the head's answer to it when that joins.
pub(crate) struct ForkBase {
    request: Arc<KeptRequest>,
    answer: Option<Vec<Value>>,
}

/// A link to the exact kept request picked at preparation, not a second request cache.
/// If the kept-request ring drops it, the fork reads its saved base. The answer's
/// eligibility is frozen too: a later reply can't join, even in the same millisecond.
struct Prepared {
    request: Weak<KeptRequest>,
    answer_joins: bool,
}

impl ForkBase {
    /// The model the head's request went to, which the fork's goes to.
    pub(crate) fn model(&self) -> &str {
        &self.request.model
    }

    /// Whether the head's answer to the request joins the fork's request.
    pub(crate) fn answer_joins(&self) -> bool {
        self.answer.is_some()
    }

    /// The kept request's body, for a test.
    #[cfg(test)]
    pub(super) fn body(&self) -> Bytes {
        self.request.body.whole()
    }
}

/// What one fork question is asked with.
pub(crate) struct ForkAsk<'a> {
    /// Lets the conformance stand-in identify a fork without changing its prompt.
    #[cfg(feature = "test-support")]
    pub test_fork_id: Option<&'a str>,
    pub effort: Option<Hint>,
    /// The fork's earlier questions and their answers, oldest first.
    pub branch: &'a [(String, String)],
    pub question: &'a str,
    /// The fork's own output limit; the request's `max_tokens` is the lower of it and the
    /// base's.
    pub max_tokens: Option<u64>,
    /// The account routing admitted for the question; the base's own account when routing
    /// admitted none.
    pub account: Option<crate::routing::Choice>,
    /// How long the request may take before it is dropped.
    pub limit: Duration,
    /// Stops the request when notified (the fork ended).
    pub stop: &'a tokio::sync::watch::Sender<bool>,
}

/// What a fork's request came to.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ForkSent {
    pub effort_applied: Option<ForkEffort>,
    /// The provider's HTTP status, or `None` when no answer came (unreachable, or the
    /// request was dropped before its response began).
    pub status: Option<u16>,
    /// Whether the provider got at least some of the request, so that it can have worked on it.
    pub reached: bool,
    /// The answer's text before its first tool call.
    pub text: String,
    pub finish: ReplyFinish,
    pub blocks: Vec<Value>,
    pub usage: ReplyUsage,
    pub model: String,
    /// The login the request went out with.
    pub credential_id: String,
    pub account_id: String,
    pub paid_credits: bool,
    pub sign_in: Option<cortexkit_role_routing::sign_in::AttemptSignIn>,
    /// The provider's `request-id` header and the reply's message id.
    pub request_id: Option<String>,
    pub message_id: Option<String>,
    /// How the provider's answer ended, in payer row terms: `completed`, `cut` or `failed`.
    pub outcome: &'static str,
    pub stopped: Option<StoppedReply>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct StoppedReply {
    pub request: Bytes,
    pub started: bool,
    pub blocks: Vec<Value>,
    pub output: Option<u64>,
}

impl ForkLane {
    pub(super) fn new(state: &State) -> Self {
        Self {
            kept: state.kept.clone(),
            prepared: Mutex::default(),
            sender: state.sender.clone(),
            vault: state.vault.clone(),
            sessions: state.sessions.clone(),
            #[cfg(test)]
            before_publication: Mutex::default(),
        }
    }

    pub(crate) fn save_base(
        &self,
        base: &ForkBase,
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

    /// The base of a fork of session `session_ref` prepared at `at_ms`: the newest request
    /// the session sent at or before then, still kept, with the head's answer to it when
    /// that answer was whole by then, finished its turn and asks for no tool. `None` when
    /// none of that moment is kept.
    #[cfg(test)]
    pub(crate) fn base(&self, session_ref: &str, at_ms: u64) -> Option<ForkBase> {
        let request = self.kept.base(session_ref, at_ms)?;
        let answer = request.answer_by(at_ms);
        Some(ForkBase { request, answer })
    }

    pub(crate) async fn wait_base(
        &self,
        session_ref: &str,
        at_ms: u64,
        deadline: tokio::time::Instant,
    ) -> Option<ForkBase> {
        let sent = self.kept.sent(session_ref, at_ms)?;
        let request = tokio::time::timeout_at(deadline, sent.wait())
            .await
            .ok()??;
        let answer = request.answer_by(at_ms);
        Some(ForkBase { request, answer })
    }

    pub(crate) fn remember_base(&self, fork_id: &str, base: &ForkBase) {
        self.prepared
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(
                fork_id.to_owned(),
                Prepared {
                    request: Arc::downgrade(&base.request),
                    answer_joins: base.answer_joins(),
                },
            );
    }

    pub(crate) fn prepared_base(&self, fork_id: &str, at_ms: u64) -> Option<ForkBase> {
        let prepared = self.prepared.lock().unwrap_or_else(|p| p.into_inner());
        let base = prepared.get(fork_id)?;
        let request = base.request.upgrade()?;
        let answer_joins = base.answer_joins;
        drop(prepared);
        let answer = answer_joins.then(|| request.answer_by(at_ms)).flatten();
        Some(ForkBase { request, answer })
    }

    pub(crate) fn forget_base(&self, fork_id: &str) {
        self.prepared
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(fork_id);
    }

    /// The model session `session_ref`'s newest kept request went to.
    pub(crate) fn newest_model(&self, session_ref: &str) -> Option<String> {
        self.kept.newest_model(session_ref)
    }

    /// Drop what is kept for session `session_ref`, which the module no longer hosts.
    pub(crate) fn forget(&self, session_ref: &str) {
        self.kept.forget(session_ref);
    }

    /// The send times of session `session_ref`'s kept requests, oldest first, for a test.
    #[cfg(test)]
    pub(super) fn kept_sent_at(&self, session_ref: &str) -> Vec<u64> {
        self.kept.sent_at(session_ref)
    }

    /// Send a fork's question on `base` and read its reply. `Err` says why nothing was
    /// sent: the request couldn't be built, or no token could be read for its account.
    pub(crate) async fn ask(&self, base: &ForkBase, ask: ForkAsk<'_>) -> Result<ForkSent, NotSent> {
        let effort = ask.effort.and_then(|hint| lowered(&base.request, hint));
        let body = fork_body(
            &base.request.body.whole(),
            base.answer.as_deref(),
            ask.branch,
            ask.question,
            ask.max_tokens,
            effort,
        )?;
        self.send(base, &ask, body, effort).await
    }

    pub(crate) async fn ask_with_tools(
        &self,
        base: &ForkBase,
        mut ask: ForkAsk<'_>,
        run: ToolAsk<'_>,
    ) -> Result<ForkReply, Refusal> {
        let failed = || ForkReply::failed(cortexkit_role_llm_runner::usage::RunUsage::new());
        let effort = ask.effort.and_then(|hint| lowered(&base.request, hint));
        let question = run
            .policy
            .framing
            .as_ref()
            .map(|framing| format!("{framing}\n\n{}", ask.question));
        let ask_body = match fork_body(
            &base.request.body.whole(),
            base.answer.as_deref(),
            ask.branch,
            question.as_deref().unwrap_or(ask.question),
            ask.max_tokens,
            effort,
        ) {
            Ok(body) => body,
            Err(why) => {
                tracing::warn!(target: "claude_code", %why, "the fork's request couldn't be built");
                return Ok(failed());
            }
        };
        run.base(base.request.generation);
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
                    .and_then(|user| user["content"].as_array_mut())
                else {
                    run.not_bought(step)?;
                    return Ok(failed());
                };
                results.push(json!({"type": "text", "text": instruction}));
            }
            let body = if suffix.is_empty() {
                ask_body.clone()
            } else {
                match append_messages(&ask_body, &suffix, None) {
                    Ok(body) => body,
                    Err(why) => {
                        run.not_bought(step)?;
                        tracing::warn!(target: "claude_code", %why, "the fork's continuation couldn't be built");
                        return Ok(failed());
                    }
                }
            };
            ask.account = run.account();
            ask.limit = deadline.saturating_duration_since(tokio::time::Instant::now());
            let sent = match self.send(base, &ask, body, effort).await {
                Ok(sent) => sent,
                Err(why) => {
                    run.not_bought(step)?;
                    if let NotSent::Untrusted(refusal) = why {
                        if step == 1 {
                            return Err(refusal.refusal());
                        }
                        return Ok(failed());
                    }
                    tracing::warn!(target: "claude_code", %why, "the fork's request couldn't be sent");
                    return Ok(failed());
                }
            };
            if !run.report(step, &sent)? {
                return Ok(failed());
            }
            if sent.finish != ReplyFinish::ToolCall || run.policy.allowed_tools.is_none() {
                return Ok(run.reply(&sent));
            }
            let Some(calls) = tool_calls(&sent.blocks) else {
                return Ok(failed());
            };
            use crate::runner::host::{ModelToolCall, ToolPosition};
            let model_calls: Vec<_> = calls
                .iter()
                .map(|(id, name, input)| ModelToolCall {
                    id: (*id).to_owned(),
                    name: (*name).to_owned(),
                    arguments: input.clone(),
                    refused: false,
                })
                .collect();
            let mut results = Vec::with_capacity(calls.len());
            for (id, name, input) in calls {
                let position = sent
                    .message_id
                    .as_deref()
                    .and_then(|mid| ToolPosition::find(mid, id, model_calls.clone()));
                let outcome = run.execute(step, name, id, input, position).await;
                if *ask.stop.borrow() {
                    return Ok(failed());
                }
                results.push(tool_result(id, outcome));
            }
            if last.is_some() {
                // The runner decides the finish from its own step count and this tool reply.
                return Ok(run.reply(&sent));
            }
            suffix.push(json!({"role": "assistant", "content": sent.blocks}));
            suffix.push(json!({"role": "user", "content": results}));
        }
    }

    async fn send(
        &self,
        base: &ForkBase,
        ask: &ForkAsk<'_>,
        body: Vec<u8>,
        effort: Option<ForkEffort>,
    ) -> Result<ForkSent, NotSent> {
        let deadline = tokio::time::Instant::now() + ask.limit;
        let mut stop = ask.stop.subscribe();
        let account = async {
            Ok::<_, String>(match ask.account.clone() {
                Some(choice) => credential::routed_account(&self.vault, choice)
                    .await
                    .map_err(|refusal| refusal.message)?,
                None => base.request.account.clone(),
            })
        };
        let (account, lease) = tokio::select! {
            biased;
            _ = stop.wait_for(|stopped| *stopped) => return Err("the fork was stopped".into()),
            () = tokio::time::sleep_until(deadline) => return Err("the fork's request timed out before sending".into()),
            credential = async {
                let account = account.await?;
                let lease = self.vault.lease(&account, false).await.map_err(|refusal| refusal.message)?;
                Ok::<_, String>((account, lease))
            } => credential?,
        };
        let headers =
            forward::upstream_headers(&base.request.headers, &lease.token, &lease.upstream)
                .map_err(|refusal| refusal.message)?;
        #[cfg(feature = "test-support")]
        let headers = match ask
            .test_fork_id
            .filter(|_| self.sender.uses_test_upstream(&lease.upstream))
        {
            Some(id) => {
                let mut headers = headers;
                headers.insert(
                    "x-thalamus-test-fork",
                    id.parse().map_err(|_| "invalid test fork id")?,
                );
                headers
            }
            None => headers,
        };
        let mut sent = ForkSent {
            effort_applied: effort,
            status: None,
            reached: false,
            text: String::new(),
            finish: ReplyFinish::ModelError,
            blocks: Vec::new(),
            usage: ReplyUsage::default(),
            model: base.request.model.clone(),
            credential_id: account.credential_id.clone(),
            account_id: account.account_id.clone(),
            paid_credits: lease.account.paid_credits(),
            sign_in: lease
                .account
                .routing
                .as_ref()
                .and_then(|choice| choice.plan_sign_in()),
            request_id: None,
            message_id: None,
            outcome: names::FAILED,
            stopped: None,
        };
        let cleared = forward::clear(&*self.sessions, &base.request.catalog)
            .await
            .map_err(NotSent::Untrusted)?;
        // The question's own deadline ends the wait for an answer that isn't streamed.
        let progress = Arc::<Progress>::default();
        let wait = forward::Wait {
            since: tokio::time::Instant::now(),
            streamed: false,
            progress: progress.clone(),
        };
        let request = Bytes::from(body);
        let response = tokio::select! {
            biased;
            _ = stop.wait_for(|stopped| *stopped) => None,
            () = tokio::time::sleep_until(deadline) => {
                tracing::warn!(target: "claude_code", "a fork's request had no answer within its limit; it is dropped");
                None
            }
            response = self.sender.send(cleared, &lease.upstream, &base.request.path, headers, request.clone(), wait) => match response {
                Ok(response) => Some(response),
                Err(refusal) => {
                    tracing::warn!(target: "claude_code", reason = %refusal.message,
                        "a fork's request got no answer");
                    None
                }
            },
        };
        sent.reached = progress.reached() != Reached::Nothing;
        let Some(response) = response else {
            if sent.reached && *stop.borrow() {
                sent.stopped = Some(StoppedReply {
                    request,
                    started: false,
                    blocks: Vec::new(),
                    output: None,
                });
            }
            return Ok(sent);
        };
        let status = response.status().as_u16();
        sent.status = Some(status);
        sent.request_id = response
            .headers()
            .get("request-id")
            .and_then(|value| value.to_str().ok())
            .filter(|id| !id.is_empty())
            .map(str::to_owned);
        // A refused token (401) is reported so the vault stops serving it; the fork's
        // request is not sent again, and the question fails. A 403 refuses the request,
        // not the token, so it is not reported (see the main send path).
        if status == 401 && !lease.upstream.gateway() {
            self.vault.report_auth_failure(&lease, status).await;
        }
        if status != 200 {
            tracing::warn!(target: "claude_code", status, "the provider refused a fork's request");
            return Ok(sent);
        }
        let streamed = response
            .headers()
            .get(hyper::header::CONTENT_TYPE)
            .and_then(|kind| kind.to_str().ok())
            .is_some_and(|kind| kind.starts_with("text/event-stream"));
        let mut assembler = Assembler::default();
        let mut whole = Vec::new();
        let mut body = response.into_body();
        // Dropping the body closes the connection, which cancels the request.
        let cut = loop {
            let frame = tokio::select! {
                biased;
                _ = stop.wait_for(|stopped| *stopped) => break true,
                () = tokio::time::sleep_until(deadline) => {
                    tracing::warn!(target: "claude_code", "a fork's answer didn't end within its limit; it is dropped");
                    break true;
                }
                frame = body.frame() => frame,
            };
            match frame {
                None => break false,
                Some(Err(_)) => break true,
                Some(Ok(frame)) => {
                    let Ok(data) = frame.into_data() else {
                        continue;
                    };
                    if streamed {
                        assembler.feed(&data);
                    } else if whole.len() + data.len() > MESSAGE_CAP {
                        break true;
                    } else {
                        whole.extend_from_slice(&data);
                    }
                }
            }
        };
        drop(body);
        if streamed {
            assembler.end();
        } else if !cut {
            if let Ok(message) = serde_json::from_slice::<Value>(&whole) {
                assembler.message(&message);
            }
        }
        let complete = assembler.complete && !cut;
        sent.usage = assembler.usage;
        sent.message_id = assembler.message_id.clone();
        sent.outcome = if complete {
            names::COMPLETED
        } else {
            names::CUT
        };
        if complete && !assembler.errored {
            sent.blocks = assembler.blocks();
            (sent.text, sent.finish) =
                answer_blocks(&sent.blocks, assembler.stop_reason.as_deref());
        } else if *stop.borrow() {
            // Anthropic's first output count is provisional; only a delta supplies the
            // running output count. Input and cache usage from message_start still stand.
            sent.stopped = Some(StoppedReply {
                request,
                started: assembler.started,
                blocks: assembler.cut_blocks(),
                output: assembler.output_delta,
            });
        }
        Ok(sent)
    }

    /// Keep a request as if session `session_ref` had sent it through the gateway at
    /// `sent_at_ms` on the subscription `(credential_id, account_id)`, with `reply` (its
    /// content blocks, stop reason, whether it came whole, and when it ended), for a test.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn keep_for_test(
        &self,
        session_ref: &str,
        body: &[u8],
        model: &str,
        sent_at_ms: u64,
        login: (&str, &str),
        reply: Option<(Vec<Value>, &str, bool, u64)>,
    ) {
        let mut headers = hyper::HeaderMap::new();
        headers.insert(
            "anthropic-version",
            hyper::header::HeaderValue::from_static(cortexkit_anthropic_policy::ANTHROPIC_VERSION),
        );
        headers.insert(
            "content-type",
            hyper::header::HeaderValue::from_static("application/json"),
        );
        let request = self.kept.keep(
            |kept| self.sessions.hosts(kept),
            session_ref,
            KeptRequest::new(
                Bytes::copy_from_slice(body),
                &headers,
                "/v1/messages?beta=true",
                model,
                sent_at_ms,
                credential::Account {
                    credential_id: login.0.to_owned(),
                    account_id: login.1.to_owned(),
                    plan_tier: Some("max".to_owned()),
                    routing: None,
                },
            ),
        );
        if let Some((blocks, stop, complete, ended_at_ms)) = reply {
            request.finished(super::kept::KeptReply {
                blocks,
                stop_reason: Some(stop.to_owned()),
                complete,
                ended_at_ms,
            });
        }
    }
}

/// The whole reply's text before its first tool call, and how it finished:
/// `end_turn` and `stop_sequence` end the turn, `max_tokens` is cut at the output limit, a
/// tool call (or `tool_use`) asks for a tool, and any other stop failed.
fn answer_blocks(blocks: &[Value], stop: Option<&str>) -> (String, ReplyFinish) {
    let tool = blocks.iter().position(|block| block["type"] == "tool_use");
    let text: String = blocks
        .iter()
        .take(tool.unwrap_or(usize::MAX))
        .filter(|block| block["type"] == "text")
        .filter_map(|block| block["text"].as_str())
        .collect();
    let stop = stop.unwrap_or_default();
    let finish = if tool.is_some() || stop == "tool_use" {
        ReplyFinish::ToolCall
    } else {
        match stop {
            "end_turn" | "stop_sequence" => ReplyFinish::EndTurn,
            "max_tokens" => ReplyFinish::MaxTokens,
            _ => return (String::new(), ReplyFinish::ModelError),
        }
    };
    (text, finish)
}

#[cfg(test)]
fn answer(assembler: &Assembler) -> (String, ReplyFinish) {
    answer_blocks(&assembler.blocks(), assembler.stop_reason.as_deref())
}

/// Reject a malformed reply before dispatching any call: it cannot be followed by a
/// valid Anthropic user message with one result per id.
fn tool_calls(blocks: &[Value]) -> Option<Vec<(&str, &str, Value)>> {
    let mut ids = HashSet::new();
    let calls = blocks
        .iter()
        .filter(|block| block["type"] == "tool_use")
        .map(|block| {
            let id = block["id"].as_str().filter(|id| !id.is_empty())?;
            let name = block["name"].as_str()?;
            ids.insert(id).then(|| (id, name, block["input"].clone()))
        })
        .collect::<Option<Vec<_>>>()?;
    (!calls.is_empty()).then_some(calls)
}

/// Build an Anthropic result block. The fork tool gate returns a disallowed call's
/// fixed refusal text as a completed result, not a provider error.
fn tool_result(id: &str, outcome: Outcome) -> Value {
    let mut block = json!({"type": "tool_result", "tool_use_id": id});
    let Outcome::Completed { result } = outcome else {
        block["is_error"] = json!(true);
        let mut outcome = json!(outcome);
        if outcome["outcome"] == "outcome_unknown" {
            outcome["message"] = json!(crate::native_tools::OUTCOME_UNKNOWN_MESSAGE);
        }
        block["content"] = json!(outcome.to_string());
        return block;
    };
    if result["isError"] == true {
        block["is_error"] = json!(true);
    }
    block["content"] = if let Some(text) = result.as_str().or_else(|| result["output"].as_str()) {
        json!(text)
    } else if let Some(parts) = result["content"].as_array() {
        Value::Array(
            parts
                .iter()
                .filter_map(|part| match part["type"].as_str() {
                    Some("text") => Some(json!({"type": "text", "text": part["text"].as_str()?})),
                    Some("image") => Some(json!({"type": "image", "source": {"type": "base64",
                        "media_type": part["mimeType"].as_str()?, "data": part["data"].as_str()?}})),
                    _ => None,
                })
                .collect(),
        )
    } else {
        json!(result.to_string())
    };
    block
}

/// A user message holding `text` as one text block.
fn user(text: &str) -> Value {
    json!({"role": "user", "content": [{"type": "text", "text": text}]})
}

/// The betas under which the provider takes an effort change between messages: Claude Code
/// sends the first with every request, OpenCode the second. The fork's request keeps the
/// head's headers.
const PER_MESSAGE_EFFORT_BETAS: [&str; 2] = [
    "per-turn-control-2026-07-01",
    "mid-conversation-output-config-2026-07-01",
];

/// The effort a fork's question on `base` runs at: `hint`'s when it is below the effort the
/// head's request ran at (its last control message's, else its top-level
/// `output_config.effort`: on a model that keeps its cache across effort changes the
/// gateway pins the top-level one, `render::pin_effort`), the request went with a
/// per-message effort beta, and, when the model lowers only under adaptive thinking, the
/// request's thinking was adaptive. `None` keeps the head's effort.
fn lowered(base: &KeptRequest, hint: Hint) -> Option<ForkEffort> {
    const EFFORTS: [&str; 5] = ["low", "medium", "high", "xhigh", "max"];
    let beta = base
        .headers
        .get_all("anthropic-beta")
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|beta| PER_MESSAGE_EFFORT_BETAS.contains(&beta.trim()));
    let body = base.body.whole();
    let member = |name: &str| -> Option<Value> {
        let root = scan::root(&body).ok()?;
        let members = scan::object(&body, &root).ok()?;
        let member = scan::member(&members, name)?;
        serde_json::from_slice(&body[member.value.clone()]).ok()
    };
    if !beta
        || (hint.requires_adaptive
            && member("thinking").is_none_or(|thinking| thinking["type"] != "adaptive"))
    {
        return None;
    }
    let head = super::render::control_efforts(&body)
        .pop()
        .map(Value::String)
        .or_else(|| member("output_config").map(|config| config["effort"].clone()))?;
    let head = EFFORTS.iter().position(|e| head == *e)?;
    let wanted = serde_json::to_value(hint.effort).ok()?;
    let wanted_at = EFFORTS.iter().position(|e| wanted == *e)?;
    (wanted_at < head).then_some(hint.effort)
}

/// The fork's request body: `base` (a kept request's body) with its `messages` extended by
/// the head's `answer` blocks when given, each earlier question and its answer in `branch`,
/// and `question`. With `effort`, one effort change goes right before the question: the
/// provider runs the question at it, while the top-level effort stays the head's, so the
/// head's cached prefix still matches. An earlier question's change is never carried. Every
/// other byte of `base` is kept, but for `max_tokens`, which is lowered to `max_tokens` when
/// that is lower. An earlier question whose answer has no text is left out with it: an
/// assistant message needs content.
pub(super) fn fork_body(
    base: &[u8],
    answer: Option<&[Value]>,
    branch: &[(String, String)],
    question: &str,
    max_tokens: Option<u64>,
    effort: Option<ForkEffort>,
) -> Result<Vec<u8>, String> {
    let mut appended = Vec::new();
    if let Some(blocks) = answer {
        appended.push(json!({"role": "assistant", "content": blocks}));
    }
    for (asked, answered) in branch.iter().filter(|(_, answered)| !answered.is_empty()) {
        appended.push(user(asked));
        appended
            .push(json!({"role": "assistant", "content": [{"type": "text", "text": answered}]}));
    }
    if let Some(effort) = effort {
        appended
            .push(json!({"role": "system", "content": [], "output_config": {"effort": effort}}));
    }
    appended.push(user(question));
    append_messages(base, &appended, max_tokens)
}

/// Insert messages without reserializing the base or the existing ask messages.
fn append_messages(
    base: &[u8],
    appended: &[Value],
    max_tokens: Option<u64>,
) -> Result<Vec<u8>, String> {
    let malformed = |_| "the kept request can't be read".to_owned();
    let root = scan::root(base).map_err(malformed)?;
    let members = scan::object(base, &root).map_err(malformed)?;
    let messages = scan::member(&members, "messages")
        .filter(|member| scan::is_array(base, &member.value))
        .ok_or("the kept request has no messages")?;
    let items = scan::array(base, &messages.value).map_err(malformed)?;
    let mut text = Vec::new();
    for (at, message) in appended.iter().enumerate() {
        if at > 0 || !items.is_empty() {
            text.push(b',');
        }
        serde_json::to_writer(&mut text, message).map_err(|error| error.to_string())?;
    }
    let at = items
        .last()
        .map_or(messages.value.start + 1, |last| last.end);
    let mut edits = scan::Edits::default();
    edits.replace(at..at, text);
    if let (Some(limit), Some(member)) = (max_tokens, scan::member(&members, "max_tokens")) {
        let written = serde_json::from_slice::<u64>(&base[member.value.clone()]).ok();
        if written.is_some_and(|written| limit < written) {
            edits.replace(member.value.clone(), limit.to_string().into_bytes());
        }
    }
    edits.apply(base).map_err(malformed)
}

#[cfg(test)]
mod tests;
