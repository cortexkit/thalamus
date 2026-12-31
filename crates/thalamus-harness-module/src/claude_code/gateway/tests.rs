//! The gateway end to end: requests captured from Claude Code 2.1.318 (see
//! `fixtures/README.md`) sent through a running gateway to a stand-in provider, with a
//! stand-in vault and module.

use super::*;
use cortexkit_claustrum_client::{
    CredentialErrorClass, CredentialResolver, CredentialResolverError, CredentialResolverFuture,
    ListedCredential, ResolvedCredential, ScopedCredentialListing,
};
use hyper::Method;
use hyper_util::{client::legacy::Client, rt::TokioExecutor};
use std::{
    collections::{HashMap, VecDeque},
    convert::Infallible,
    sync::Mutex,
    time::{Duration, Instant},
};

mod ingress;

const FIXTURE: &str = include_str!("fixtures/claude-code-2.1.318-requests.jsonl");

/// The session id Claude Code used in the capture.
const SESSION: &str = "7ddacb9a-1002-4a95-ab1d-9032796cb30d";
const SESSION_REF: &str = "ses_ref_1";

struct Captured {
    kind: String,
    path: String,
    headers: Vec<(String, String)>,
    body: String,
}

fn captured() -> Vec<Captured> {
    FIXTURE
        .lines()
        .map(|line| {
            let entry: Value = serde_json::from_str(line).unwrap();
            Captured {
                kind: entry["kind"].as_str().unwrap().to_owned(),
                path: entry["path"].as_str().unwrap().to_owned(),
                headers: entry["headers"]
                    .as_object()
                    .unwrap()
                    .iter()
                    .map(|(name, value)| (name.clone(), value.as_str().unwrap().to_owned()))
                    .collect(),
                body: entry["body"].as_str().unwrap().to_owned(),
            }
        })
        .collect()
}

#[test]
fn captured_requests_use_the_same_synthetic_scratch_root() {
    let requests = captured();
    assert_eq!(requests.len(), 7);
    for request in &requests {
        assert!(request
            .body
            .contains("Primary working directory: /scratch/claude-gateway-fixture/quiet/cwd"));
        assert_eq!(
            header(request, "content-length").parse::<usize>().unwrap(),
            request.body.len()
        );
    }
    let transcript = format!(
        "/scratch/claude-gateway-fixture/quiet/home/cfg/projects/\
         -scratch-claude-gateway-fixture-quiet-cwd/{SESSION}.jsonl"
    );
    assert!(requests[6].body.contains(&transcript));
    assert!(!FIXTURE.contains("/motor-home/"));
}

fn main_requests() -> Vec<Captured> {
    let main: Vec<_> = captured()
        .into_iter()
        .filter(|c| c.kind == "main")
        .collect();
    assert_eq!(main.len(), 6);
    main
}

fn header<'a>(captured: &'a Captured, name: &str) -> &'a str {
    &captured.headers.iter().find(|(n, _)| n == name).unwrap().1
}

/// What the model should see for a captured body, worked out without the gateway's
/// code: the placeholder tool's bytes cut out, and the MCP prefix dropped from every
/// name. In these captures every occurrence of the prefix is a tool's name or a tool
/// call's name, which the count below confirms.
fn model_view(original: &str) -> String {
    let value: Value = serde_json::from_str(original).unwrap();
    let tools = value["tools"].as_array().unwrap().len() - 1;
    let calls = value["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["content"].as_array())
        .flatten()
        .filter(|block| block["type"] == "tool_use")
        .count();
    assert_eq!(original.matches("\"mcp__thalamus__").count(), tools + calls);
    let start = original
        .find(r#"{"name":"DeferredToolPlaceholder""#)
        .unwrap();
    let next = start + original[start..].find(r#",{"name":"#).unwrap() + 1;
    format!("{}{}", &original[..start], &original[next..]).replace("\"mcp__thalamus__", "\"")
}

/// One spend check the gateway made: run, messages' digest, and the selected credential
/// when it had one.
type SpendCheck = (String, String, Option<String>);

#[derive(Default)]
struct Sessions {
    idle: std::sync::atomic::AtomicBool,
    run: AtomicU64,
    run_refusals: Mutex<HashMap<String, RunRefusals>>,
    /// Whether the session's file holds no compaction boundary; by default it holds one,
    /// so a first message shaped like a marker must be the exact marker.
    no_boundary: std::sync::atomic::AtomicBool,
    /// The plan generation of each request the gateway handed to the provider.
    forwarded: Mutex<Vec<u64>>,
    /// The run of each main-thread request the gateway handed to the provider.
    step_forwards: Mutex<Vec<Option<String>>>,
    hosted: Mutex<HashMap<String, HostedSession>>,
    /// What routing answers `account_for` with, in turn; the last one again once the
    /// others are used.
    admissions: Mutex<VecDeque<Admission>>,
    account_request_ids: Mutex<Vec<String>>,
    /// The accounts named as refusing, for each question after a usage limit.
    after_limit: Mutex<Vec<Vec<crate::routing::Choice>>>,
    /// What routing answers those questions, in turn; no account once they are used.
    continued: Mutex<VecDeque<crate::routing::Choice>>,
    calls: Mutex<Vec<(String, Value)>>,
    billed_runs: Mutex<Vec<Option<String>>>,
    outcomes: Mutex<Vec<(String, ResponseOutcome)>>,
    /// Every typed rate-limit report, with its session and sequence.
    limits: Mutex<Vec<(String, u64, RateLimited)>>,
    /// Every provider answer the gateway passed on: session, status and wait.
    answered: Mutex<Vec<(String, u16, Option<f64>)>>,
    /// Retry times derived from 429 receipts, not sent to routing by the gateway.
    retry_at_ms: Mutex<Vec<u64>>,
    /// Every length refusal the gateway read: session and the provider's message.
    too_long: Mutex<Vec<(String, String)>>,
    /// Whether the session's process was started offering the model no tool.
    offers_none: std::sync::atomic::AtomicBool,
    /// What the session's requests are rendered from; `None` sends them as written.
    rendering: Mutex<Option<Rendering>>,
    exact_output_limit: Mutex<Option<u64>>,
    temperature: Mutex<Option<f64>>,
    /// The run's exact limit from the next question after a usage limit on, as routing's
    /// answer to it can lower the limit.
    limit_of_next_account: Mutex<Option<u64>>,
    /// The compaction step's answer on a session that compacts; `None` for one that
    /// doesn't.
    step: Mutex<Option<Result<crate::neutral::plan::HostPlan, String>>>,
    /// What the session's history knows, by message hash: an identical message repeated
    /// is known once for each time it stands in the history, in order.
    known: Mutex<HashMap<String, Vec<KnownMessage>>>,
    /// Every compaction step the gateway refused itself: its code and why.
    refused_steps: Mutex<Vec<(String, String)>>,
    /// The account each compaction step was told the request goes out on.
    step_accounts: Mutex<Vec<Option<String>>>,
    held_reasons: Mutex<Vec<String>>,
    credential_refusals: Mutex<Vec<(String, u64, crate::routing::GatewayCredentialRefused)>>,
    lost_logins: Mutex<Vec<(String, LostLogin)>>,
    /// Every media ask the gateway made, and what the runner answers them with, in turn.
    media_asks: Mutex<Vec<Value>>,
    media_answers: Mutex<VecDeque<Value>>,
    /// The limit each media refusal ended its run with.
    media_refusals: Mutex<Vec<String>>,
    /// The history change each compaction step reports.
    step_history: Mutex<Option<crate::neutral::session::HistoryChange>>,
    /// The rendering a mid-run apply switches the session to; `None` applies nothing.
    mid_run_surface: Mutex<Option<Rendering>>,
    /// Every mid-run apply asked: history change, cache expiry, newest message.
    mid_run_asks: Mutex<Vec<(Option<crate::neutral::session::HistoryChange>, bool, String)>>,
    /// What the spending limits answer each spend check with, in turn; `Forward` with no
    /// token once they are used.
    spend_answers: Mutex<VecDeque<crate::claude_code::spend_gate::Answer>>,
    /// Every spend check: the run, the messages' digest, and the selected credential,
    /// if it had one.
    spend_checks: Mutex<Vec<SpendCheck>>,
    /// Every main-thread account question that named its step: run and digest.
    main_steps: Mutex<Vec<(String, String)>>,
    /// Every session the gateway told the host a spending limit paused.
    spend_pauses: Mutex<Vec<String>>,
    /// Whether a restart begins once a request has passed the first look for one.
    restarts_meanwhile: std::sync::atomic::AtomicBool,
    restart_looks: std::sync::atomic::AtomicUsize,
    held_for_restart: tokio::sync::Notify,
    /// The run rendering a request starts, as landing a queued send's request does.
    run_after_render: Mutex<Option<u64>>,
    /// How many more sends the model catalog's trust state allows; without one, every send.
    catalog_allows: Mutex<Option<usize>>,
    /// Every refusal the gateway told the host a run ends with.
    catalog_refusals: Mutex<Vec<(String, TrustRefusal)>>,
}

impl Sessions {
    fn calls(&self, op: &str) -> Vec<Value> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, call)| call["op"] == op)
            .map(|(_, call)| call.clone())
            .collect()
    }

    /// The reports routing hears. The gateway's billing reports travel the same accessor,
    /// but the runner takes each one before routing could see it
    /// (`Runner::take_billing_report`), so they are left out.
    fn routing_reports(&self) -> Vec<Value> {
        self.calls("report")
            .into_iter()
            .filter(|call| call["report"]["kind"] != "billing")
            .collect()
    }

    /// The billing report of each request the gateway forwarded to the provider, in the
    /// order the reports came.
    fn billing_reports(&self) -> Vec<Value> {
        self.calls("report")
            .into_iter()
            .filter(|call| call["report"]["kind"] == "billing")
            .map(|call| call["report"].clone())
            .collect()
    }

    fn answer(&self, admissions: impl IntoIterator<Item = Admission>) {
        *self.admissions.lock().unwrap() = admissions.into_iter().collect();
    }
}

fn chosen(account_id: &str, credential_id: &str) -> Admission {
    Admission::Chosen(crate::routing::Choice {
        account_id: account_id.to_owned(),
        credential_id: credential_id.to_owned(),
        paid_credits: false,
        method: None,
        provider: None,
    })
}

#[async_trait]
impl GatewaySessions for Sessions {
    async fn account_for_request(
        &self,
        session_ref: &str,
        request_id: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: u64,
        main: Option<(&str, &str)>,
    ) -> Admission {
        self.account_request_ids
            .lock()
            .unwrap()
            .push(request_id.to_owned());
        if let Some((run, digest)) = main {
            self.main_account_for(session_ref, run, digest, provider, model, hold_wait_max_s)
                .await
        } else {
            self.account_for(session_ref, provider, model, hold_wait_max_s)
                .await
        }
    }

    async fn account_after_limit(
        &self,
        _session_ref: &str,
        _provider: &str,
        _model: &str,
        request: crate::runner::routing::LimitedRequest<'_>,
    ) -> Option<crate::routing::Choice> {
        self.account_request_ids
            .lock()
            .unwrap()
            .push(request.request_id.to_owned());
        self.after_limit
            .lock()
            .unwrap()
            .push(request.refused.to_vec());
        if let Some(limit) = self.limit_of_next_account.lock().unwrap().take() {
            *self.exact_output_limit.lock().unwrap() = Some(limit);
        }
        self.continued.lock().unwrap().pop_front()
    }

    async fn gateway_credential_refused(
        &self,
        session_ref: &str,
        sequence: u64,
        refusal: crate::routing::GatewayCredentialRefused,
    ) {
        self.credential_refusals
            .lock()
            .unwrap()
            .push((session_ref.into(), sequence, refusal));
    }
    fn login_lost(&self, session_ref: &str, lost: LostLogin) {
        self.lost_logins
            .lock()
            .unwrap()
            .push((session_ref.to_owned(), lost));
    }
    async fn held(&self, _session_ref: &str, reason: &str) {
        self.held_reasons.lock().unwrap().push(reason.to_owned());
    }
    fn session(&self, claude_session_id: &str) -> Option<HostedSession> {
        self.hosted.lock().unwrap().get(claude_session_id).cloned()
    }

    fn admitted_run(&self, session_ref: &str) -> Result<Option<AdmittedRun>, &'static str> {
        let run = (!self.idle.load(Ordering::SeqCst))
            .then(|| self.run.load(Ordering::SeqCst).to_string());
        Ok(self
            .run_refusals
            .lock()
            .unwrap()
            .entry(session_ref.to_owned())
            .or_default()
            .for_run(run))
    }

    fn offers_tools(&self, _session_ref: &str) -> bool {
        !self.offers_none.load(std::sync::atomic::Ordering::SeqCst)
    }

    async fn account_for(
        &self,
        session_ref: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: u64,
    ) -> Admission {
        self.calls.lock().unwrap().push((
            session_ref.to_owned(),
            json!({"op": "account_for", "provider": provider, "model": model,
                   "hold_wait_max_s": hold_wait_max_s}),
        ));
        let mut admissions = self.admissions.lock().unwrap();
        if admissions.len() > 1 {
            admissions.pop_front().unwrap()
        } else {
            admissions.front().cloned().unwrap_or(Admission::NoRouter)
        }
    }

    async fn route_account(&self, session_ref: &str, request: Value) -> Value {
        self.calls
            .lock()
            .unwrap()
            .push((session_ref.to_owned(), request));
        Value::Null
    }

    async fn bill_attempt(&self, session_ref: &str, report: Value, run_id: Option<&str>) {
        self.billed_runs
            .lock()
            .unwrap()
            .push(run_id.map(str::to_owned));
        self.route_account(session_ref, json!({"op": "report", "report": report}))
            .await;
    }

    async fn main_account_for(
        &self,
        session_ref: &str,
        run_id: &str,
        messages_digest: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: u64,
    ) -> Admission {
        self.main_steps
            .lock()
            .unwrap()
            .push((run_id.to_owned(), messages_digest.to_owned()));
        self.account_for(session_ref, provider, model, hold_wait_max_s)
            .await
    }

    async fn spend_gate(
        &self,
        _session_ref: &str,
        run_id: &str,
        messages_digest: &str,
        credential_id: Option<&str>,
    ) -> crate::claude_code::spend_gate::Answer {
        self.spend_checks.lock().unwrap().push((
            run_id.to_owned(),
            messages_digest.to_owned(),
            credential_id.map(str::to_owned),
        ));
        self.spend_answers
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(crate::claude_code::spend_gate::Answer::Forward { step_token: None })
    }

    async fn hold_before_restart(&self, _session_ref: &str) {
        let looked = self.restart_looks.fetch_add(1, Ordering::SeqCst) > 0;
        if looked && self.restarts_meanwhile.load(Ordering::SeqCst) {
            self.held_for_restart.notify_one();
            std::future::pending::<()>().await;
        }
    }

    fn spend_paused(&self, session_ref: &str) {
        self.spend_pauses
            .lock()
            .unwrap()
            .push(session_ref.to_owned());
    }

    fn response_finished(&self, session_ref: &str, outcome: &ResponseOutcome) {
        self.outcomes
            .lock()
            .unwrap()
            .push((session_ref.to_owned(), outcome.clone()));
    }

    async fn rate_limited(&self, session_ref: &str, sequence: u64, limit: RateLimited) {
        self.limits
            .lock()
            .unwrap()
            .push((session_ref.to_owned(), sequence, limit));
    }

    fn provider_answered(
        &self,
        session_ref: &str,
        status: u16,
        retry_after_secs: Option<f64>,
        retry_at_ms: Option<u64>,
    ) {
        self.answered
            .lock()
            .unwrap()
            .push((session_ref.to_owned(), status, retry_after_secs));
        if let Some(at) = retry_at_ms {
            self.retry_at_ms.lock().unwrap().push(at);
        }
    }

    fn provider_refused_as_too_long(&self, session_ref: &str, message: &str) {
        self.too_long
            .lock()
            .unwrap()
            .push((session_ref.to_owned(), message.to_owned()));
    }

    async fn render_plan(&self, _session_ref: &str, _request: &MainRequest<'_>) -> RenderPlan {
        if let Some(run) = self.run_after_render.lock().unwrap().take() {
            self.run.store(run, Ordering::SeqCst);
        }
        match self.rendering.lock().unwrap().clone() {
            Some(rendering) => RenderPlan::Render(Box::new(rendering)),
            None => RenderPlan::AsWritten,
        }
    }

    fn forwarded(&self, _session_ref: &str, generation: u64) {
        self.forwarded.lock().unwrap().push(generation);
    }

    fn step_forwarded(&self, _session_ref: &str, run_id: Option<&str>) {
        self.step_forwards
            .lock()
            .unwrap()
            .push(run_id.map(str::to_owned));
    }

    async fn wrote_boundary(&self, _session_ref: &str) -> bool {
        !self.no_boundary.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn run_temperature(&self, _session_ref: &str, _run_id: &str) -> Result<Option<f64>, String> {
        Ok(*self.temperature.lock().unwrap())
    }

    fn exact_output_limit(&self, _session_ref: &str, run_id: &str) -> Result<Option<u64>, String> {
        let cap = *self.exact_output_limit.lock().unwrap();
        if cap.is_some() {
            let steps = self.main_steps.lock().unwrap();
            assert_eq!(
                steps.last().map(|(run, _)| run.as_str()),
                Some(run_id),
                "the gateway must read the exact cap after asking routing for this run"
            );
        }
        Ok(cap)
    }

    async fn compacts(&self, _session_ref: &str) -> bool {
        self.step.lock().unwrap().is_some()
    }

    async fn known_messages(
        &self,
        _session_ref: &str,
        hashes: &[String],
    ) -> Result<Vec<Option<KnownMessage>>, String> {
        let known = self.known.lock().unwrap();
        Ok(hashes
            .iter()
            .enumerate()
            .map(|(at, hash)| {
                let repeat = hashes[..at]
                    .iter()
                    .filter(|earlier| *earlier == hash)
                    .count();
                known.get(hash).and_then(|known| known.get(repeat)).cloned()
            })
            .collect())
    }

    async fn compaction_step(
        &self,
        _session_ref: &str,
        _at_ms: u64,
        _thinking: crate::runner::ThinkingMode,
        account: Option<&str>,
    ) -> Result<Option<super::StepAnswer>, String> {
        self.step_accounts
            .lock()
            .unwrap()
            .push(account.map(str::to_owned));
        self.step.lock().unwrap().clone().transpose().map(|plan| {
            plan.map(|plan| super::StepAnswer {
                plan,
                render_epoch: 1,
                view_version: None,
                history: self.step_history.lock().unwrap().clone(),
                cache_expired: false,
            })
        })
    }

    async fn apply_mid_run(
        &self,
        _session_ref: &str,
        history: Option<&crate::neutral::session::HistoryChange>,
        cache_expired: bool,
        _view_version: Option<u64>,
        entries: &[String],
    ) -> bool {
        self.mid_run_asks.lock().unwrap().push((
            history.cloned(),
            cache_expired,
            entries.first().cloned().unwrap_or_default(),
        ));
        match self.mid_run_surface.lock().unwrap().take() {
            Some(rendering) => {
                *self.rendering.lock().unwrap() = Some(rendering);
                true
            }
            None => false,
        }
    }

    async fn check_catalog(&self, _held: &Held) -> Result<(), TrustRefusal> {
        match self.catalog_allows.lock().unwrap().as_mut() {
            None => Ok(()),
            Some(0) => Err(TrustRefusal::Withdrawn),
            Some(left) => {
                *left -= 1;
                Ok(())
            }
        }
    }

    fn catalog_refused(&self, session_ref: &str, refusal: TrustRefusal) {
        self.catalog_refusals
            .lock()
            .unwrap()
            .push((session_ref.to_owned(), refusal));
    }

    async fn compaction_refused(&self, _session_ref: &str, code: &str, why: &str) {
        self.refused_steps
            .lock()
            .unwrap()
            .push((code.to_owned(), why.to_owned()));
    }

    async fn media_step_ask(&self, _session_ref: &str, body: &Value) -> Value {
        self.media_asks.lock().unwrap().push(body.clone());
        self.media_answers
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| json!({"media_outcome": "refused", "refused": "shim_unavailable"}))
    }

    async fn media_step_refused(
        &self,
        _session_ref: &str,
        _run_id: &str,
        limit: Option<&str>,
    ) -> bool {
        self.media_refusals
            .lock()
            .unwrap()
            .push(limit.unwrap_or_default().to_owned());
        true
    }
}

/// A vault holding one API key and two subscriptions. Each credential's reads return
/// the tokens queued for it in turn, then the last one again.
pub(crate) struct FakeVault {
    rows: Mutex<Vec<ListedCredential>>,
    /// How often the vault was asked for its listing.
    listings: std::sync::atomic::AtomicUsize,
    tokens: Mutex<HashMap<String, VecDeque<(String, u64)>>>,
    reads: Mutex<Vec<String>>,
    failures: Mutex<Vec<(String, u64, u16)>>,
    fail_auth_report: std::sync::atomic::AtomicBool,
    /// Once a token was reported as refused, the vault answers no read of one.
    away_after_report: std::sync::atomic::AtomicBool,
    /// The account id every token read names, when it differs from the listing's (the
    /// vault rewrote the row after the gateway listed it).
    read_account: Mutex<Option<String>>,
}

fn row(id: &str, account: &str, subscription: bool) -> ListedCredential {
    ListedCredential {
        id: id.to_owned(),
        categories: vec![if subscription {
            "anthropic-native"
        } else {
            "anthropic-platform"
        }
        .to_owned()],
        credential_type: "secret".to_owned(),
        provider_ids: vec!["anthropic".to_owned()],
        auth_method: Some(if subscription { "oauth" } else { "apikey" }.to_owned()),
        refresh_adapter: subscription.then(|| "anthropic".to_owned()),
        state: "active".to_owned(),
        record_version: 1,
        operations: vec!["read".to_owned()],
        account_id: Some(account.to_owned()),
        ..ListedCredential::default()
    }
}

const API_KEY: &str = "a-key:anthropic:paid";
pub(crate) const ONE: &str = "oauth:anthropic:one";
pub(crate) const TWO: &str = "oauth:anthropic:two";

impl FakeVault {
    pub(crate) fn new() -> Self {
        let tokens = [
            (API_KEY, "sk-ant-api-paid"),
            (ONE, "token-one"),
            (TWO, "token-two"),
        ]
        .into_iter()
        .map(|(id, token)| (id.to_owned(), VecDeque::from([(token.to_owned(), 1)])))
        .collect();
        Self {
            rows: Mutex::new(vec![
                row(API_KEY, "acct-paid", false),
                row(TWO, "acct-2", true),
                row(ONE, "acct-1", true),
            ]),
            listings: Default::default(),
            tokens: Mutex::new(tokens),
            reads: Mutex::default(),
            failures: Mutex::default(),
            fail_auth_report: false.into(),
            away_after_report: false.into(),
            read_account: Mutex::default(),
        }
    }
}

impl CredentialResolver for FakeVault {
    fn resolve<'a>(
        &'a self,
        _raw_handle: &'a str,
        _min_ttl_ms: Option<u64>,
        _force_refresh: bool,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(async { Err(CredentialResolverError::unavailable()) })
    }

    fn get_scoped<'a>(
        &'a self,
        _credential_id: &'a str,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(async { Err(CredentialResolverError::unavailable()) })
    }

    fn get_scoped_with_min_ttl<'a>(
        &'a self,
        credential_id: &'a str,
        _min_ttl_ms: u64,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(async move {
            self.reads.lock().unwrap().push(credential_id.to_owned());
            if self.away_after_report.load(Ordering::SeqCst)
                && !self.failures.lock().unwrap().is_empty()
            {
                return Err(CredentialResolverError::unavailable());
            }
            let rows = self.rows.lock().unwrap().clone();
            let row = rows
                .iter()
                .find(|row| row.id == credential_id)
                .ok_or_else(|| {
                    CredentialResolverError::new(CredentialErrorClass::CredentialAbsent, "absent")
                })?;
            let mut tokens = self.tokens.lock().unwrap();
            let queue = tokens.get_mut(credential_id).unwrap();
            let (token, version) = if queue.len() > 1 {
                queue.pop_front().unwrap()
            } else {
                queue[0].clone()
            };
            let mut credential =
                ResolvedCredential::new(token.into_bytes(), version.to_string(), Some(i64::MAX));
            credential.account_id = self
                .read_account
                .lock()
                .unwrap()
                .clone()
                .or_else(|| row.account_id.clone());
            Ok(credential)
        })
    }

    fn report_auth_failure<'a>(
        &'a self,
        credential_id: &'a str,
        record_version: u64,
        provider_status: u16,
    ) -> CredentialResolverFuture<'a, Result<bool, CredentialResolverError>> {
        Box::pin(async move {
            self.failures.lock().unwrap().push((
                credential_id.to_owned(),
                record_version,
                provider_status,
            ));
            if self.fail_auth_report.load(Ordering::SeqCst) {
                Err(CredentialResolverError::unavailable())
            } else {
                Ok(true)
            }
        })
    }

    fn list_scoped(
        &self,
    ) -> CredentialResolverFuture<'_, Result<ScopedCredentialListing, CredentialResolverError>>
    {
        Box::pin(async move {
            self.listings.fetch_add(1, Ordering::SeqCst);
            Ok(ScopedCredentialListing {
                credentials: self.rows.lock().unwrap().clone(),
                ..ScopedCredentialListing::default()
            })
        })
    }
}

pub(crate) struct Received {
    pub(crate) path: String,
    pub(crate) headers: HeaderMap,
    pub(crate) body: Vec<u8>,
}

pub(crate) struct Reply {
    pub(crate) status: u16,
    pub(crate) headers: Vec<(&'static str, String)>,
    pub(crate) body: Vec<u8>,
}

/// The stream the stand-in provider answers with unless told otherwise: text, then
/// calls to two plan tools by the model's names, then a tool Claude Code doesn't offer.
fn stream_reply() -> String {
    concat!(
        "event: message_start\n",
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-haiku-5-5\",\"content\":[],\"stop_reason\":null,\"usage\":{\"input_tokens\":1000,\"cache_read_input_tokens\":800,\"cache_creation_input_tokens\":0,\"output_tokens\":1}}}\n\n",
        "event: content_block_start\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
        "event: content_block_delta\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Calling echo and read_file.\"}}\n\n",
        "event: content_block_stop\n",
        "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
        "event: content_block_start\n",
        "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"echo\",\"input\":{}}}\n\n",
        "event: content_block_delta\n",
        "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"text\\\": \\\"hi\\\"}\"}}\n\n",
        "event: content_block_stop\n",
        "data: {\"type\":\"content_block_stop\",\"index\":1}\n\n",
        "event: content_block_start\n",
        "data: {\"type\":\"content_block_start\",\"index\":2,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_2\",\"name\":\"read_file\",\"input\":{}}}\n\n",
        "event: content_block_start\n",
        "data: {\"type\":\"content_block_start\",\"index\":3,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_3\",\"name\":\"Bash\",\"input\":{}}}\n\n",
        "event: message_delta\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\",\"stop_sequence\":null},\"usage\":{\"output_tokens\":50}}\n\n",
        "event: message_stop\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    )
    .to_owned()
}

fn default_reply() -> Reply {
    Reply {
        status: 200,
        headers: vec![
            ("content-type", "text/event-stream".to_owned()),
            ("request-id", "req_standin_1".to_owned()),
            ("anthropic-ratelimit-unified-status", "allowed".to_owned()),
            (
                "anthropic-ratelimit-unified-5h-utilization",
                "0.25".to_owned(),
            ),
        ],
        body: stream_reply().into_bytes(),
    }
}

/// Under `display: "updates"`, reasoning still opens a thinking block and sends an empty
/// thinking delta followed by its signature before the tool block starts.
pub(crate) fn thinking_updates_reply(id: &str) -> Reply {
    let events = [
        json!({"type":"message_start","message":{"id":id,"type":"message","role":"assistant","model":"claude-haiku-5-5","content":[],"stop_reason":null,"usage":{"input_tokens":10,"output_tokens":1}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"","signature":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"standin-updates-signature"}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"toolu_updates","name":"echo","input":{},"caller":{"type":"direct"}}}),
        json!({"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"text\":\"hi\"}"}}),
        json!({"type":"content_block_stop","index":1}),
        json!({"type":"message_delta","delta":{"stop_reason":"tool_use","stop_sequence":null},"usage":{"output_tokens":5}}),
        json!({"type":"message_stop"}),
    ];
    Reply {
        status: 200,
        headers: vec![("content-type", "text/event-stream".into())],
        body: events
            .iter()
            .map(|event| {
                format!(
                    "event: {}\ndata: {event}\n\n",
                    event["type"].as_str().unwrap()
                )
            })
            .collect::<String>()
            .into_bytes(),
    }
}

/// A stand-in for Anthropic's API: records each request and answers from a queue. With
/// `pace` set, an answer streams one server-sent event at a time, that long apart. Test
/// holds can instead pause the next answer after specific events.
pub(crate) struct Provider {
    pub(crate) authority: String,
    pub(crate) received: Arc<Mutex<Vec<Received>>>,
    pub(crate) replies: Arc<Mutex<VecDeque<Reply>>>,
    pub(crate) pace: Arc<Mutex<Option<std::time::Duration>>>,
    holds: Arc<Mutex<Vec<StreamHold>>>,
    pub(crate) headers_held: Arc<Mutex<Option<Arc<tokio::sync::Notify>>>>,
    /// Read each request and close its connection without an answer.
    pub(crate) closes: Arc<std::sync::atomic::AtomicBool>,
}

struct StreamHold {
    after_events: usize,
    release: Arc<tokio::sync::Notify>,
}

impl Provider {
    /// Pause the next response at each given SSE event count until its notifier is signaled.
    pub(crate) fn hold_next_stream<const N: usize>(
        &self,
        after_events: [usize; N],
    ) -> [Arc<tokio::sync::Notify>; N] {
        let releases = after_events.map(|_| Arc::new(tokio::sync::Notify::new()));
        *self.holds.lock().unwrap() = after_events
            .into_iter()
            .zip(releases.iter().cloned())
            .map(|(after_events, release)| StreamHold {
                after_events,
                release,
            })
            .collect();
        releases
    }
}

/// `body` cut after each server-sent event (each blank line), for a paced answer.
fn events_of(body: Vec<u8>) -> Vec<Bytes> {
    let mut events = Vec::new();
    let mut rest = body.as_slice();
    while let Some(at) = rest.windows(2).position(|pair| pair == b"\n\n") {
        events.push(Bytes::copy_from_slice(&rest[..at + 2]));
        rest = &rest[at + 2..];
    }
    if !rest.is_empty() {
        events.push(Bytes::copy_from_slice(rest));
    }
    events
}

pub(crate) async fn provider() -> Provider {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let authority = listener.local_addr().unwrap().to_string();
    let received: Arc<Mutex<Vec<Received>>> = Arc::default();
    let replies: Arc<Mutex<VecDeque<Reply>>> = Arc::default();
    let pace: Arc<Mutex<Option<std::time::Duration>>> = Arc::default();
    let holds: Arc<Mutex<Vec<StreamHold>>> = Arc::default();
    let headers_held: Arc<Mutex<Option<Arc<tokio::sync::Notify>>>> = Arc::default();
    let header_hold = headers_held.clone();
    let closes: Arc<std::sync::atomic::AtomicBool> = Arc::default();
    let closing = closes.clone();
    let (record, queue, paced, held) = (
        received.clone(),
        replies.clone(),
        pace.clone(),
        holds.clone(),
    );
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let (header_hold, closes) = (header_hold.clone(), closing.clone());
            let (record, queue, paced, held) =
                (record.clone(), queue.clone(), paced.clone(), held.clone());
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |request: Request<Incoming>| {
                    let (header_hold, closes) = (header_hold.clone(), closes.clone());
                    let (record, queue, paced, held) =
                        (record.clone(), queue.clone(), paced.clone(), held.clone());
                    async move {
                        let (parts, body) = request.into_parts();
                        let body = body.collect().await.unwrap().to_bytes().to_vec();
                        let headers = header_hold.lock().unwrap().take();
                        record.lock().unwrap().push(Received {
                            path: parts.uri.to_string(),
                            headers: parts.headers,
                            body,
                        });
                        if closes.load(Ordering::SeqCst) {
                            return Err("the provider closed the connection");
                        }
                        let reply = queue
                            .lock()
                            .unwrap()
                            .pop_front()
                            .unwrap_or_else(default_reply);
                        if let Some(held) = headers {
                            held.notified().await;
                        }
                        let pause = *paced.lock().unwrap();
                        let holds = std::mem::take(&mut *held.lock().unwrap());
                        let body = if pause.is_none() && holds.is_empty() {
                            Full::new(Bytes::from(reply.body)).boxed_unsync()
                        } else {
                            use futures_util::StreamExt;
                            let frames = futures_util::stream::iter(events_of(reply.body))
                                .enumerate()
                                .then(move |(index, event)| {
                                    let release = holds
                                        .iter()
                                        .find(|hold| index == hold.after_events)
                                        .map(|hold| hold.release.clone());
                                    async move {
                                        if let Some(release) = release {
                                            release.notified().await;
                                        }
                                        if let Some(pause) = pause {
                                            tokio::time::sleep(pause).await;
                                        }
                                        Ok::<_, Infallible>(hyper::body::Frame::data(event))
                                    }
                                });
                            http_body_util::StreamBody::new(frames).boxed_unsync()
                        };
                        let mut response = Response::new(body);
                        *response.status_mut() = StatusCode::from_u16(reply.status).unwrap();
                        for (name, value) in reply.headers {
                            response
                                .headers_mut()
                                .insert(name, HeaderValue::from_str(&value).unwrap());
                        }
                        Ok::<_, &'static str>(response)
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    Provider {
        authority,
        received,
        replies,
        pace,
        holds,
        headers_held,
        closes,
    }
}

struct Rig {
    gateway: Gateway,
    provider: Provider,
    sessions: Arc<Sessions>,
    vault: Arc<FakeVault>,
    secret: LaunchSecret,
}

async fn rig() -> Rig {
    rig_with_vault(FakeVault::new()).await
}

async fn rig_with_vault(vault: FakeVault) -> Rig {
    rig_with_source(vault, |vault, _provider| vault).await
}

async fn rig_with_source(
    vault: FakeVault,
    configure: impl FnOnce(Vault, &Provider) -> Vault,
) -> Rig {
    let provider = provider().await;
    let sessions = Arc::new(Sessions::default());
    let secret = LaunchSecret::generate();
    sessions.hosted.lock().unwrap().insert(
        SESSION.to_owned(),
        HostedSession {
            session_ref: SESSION_REF.to_owned(),
            launch_secret: secret.clone(),
            image_notes: None,
            continuations_out: false,
            resume_continuations_out: false,
        },
    );
    sessions.answer([chosen("acct-1", ONE)]);
    let vault = Arc::new(vault);
    let gateway = Gateway::start(GatewayConfig {
        upstream: Upstream::plain_http(&provider.authority).unwrap(),
        sessions: sessions.clone(),
        vault: configure(Vault::new(vault.clone()), &provider),
    })
    .await
    .unwrap();
    Rig {
        gateway,
        provider,
        sessions,
        vault,
        secret,
    }
}

struct Answer {
    status: StatusCode,
    headers: HeaderMap,
    body: Vec<u8>,
}

impl Rig {
    async fn send(
        &self,
        method: Method,
        path: &str,
        headers: &[(String, String)],
        body: &[u8],
    ) -> Answer {
        let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
        let mut request = Request::builder()
            .method(method)
            .uri(format!("{}{path}", self.gateway.base_url()));
        for (name, value) in headers {
            request = request.header(name, value);
        }
        let response = client
            .request(
                request
                    .body(Full::new(Bytes::copy_from_slice(body)))
                    .unwrap(),
            )
            .await
            .unwrap();
        let (parts, body) = response.into_parts();
        Answer {
            status: parts.status,
            headers: parts.headers,
            body: body.collect().await.unwrap().to_bytes().to_vec(),
        }
    }

    /// The captured request as Claude Code sends it, carrying this launch's secret as
    /// its key, after `edit` has changed its headers.
    async fn send_captured(
        &self,
        captured: &Captured,
        edit: impl FnOnce(&mut Vec<(String, String)>),
    ) -> Answer {
        let mut headers: Vec<(String, String)> = captured
            .headers
            .iter()
            .filter(|(name, _)| !matches!(name.as_str(), "host" | "content-length" | "connection"))
            .map(|(name, value)| {
                let value = if name == "x-api-key" {
                    self.secret.expose().to_owned()
                } else {
                    value.clone()
                };
                (name.clone(), value)
            })
            .collect();
        edit(&mut headers);
        self.send(
            Method::POST,
            &captured.path,
            &headers,
            captured.body.as_bytes(),
        )
        .await
    }

    fn received(&self) -> usize {
        self.provider.received.lock().unwrap().len()
    }
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

async fn eventually<T>(mut probe: impl FnMut() -> Option<T>) -> T {
    for _ in 0..500 {
        if let Some(value) = probe() {
            return value;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("never happened");
}

#[tokio::test]
async fn captured_requests_reach_the_provider_renamed_and_otherwise_unchanged() {
    let rig = rig().await;
    let requests = main_requests();
    for (index, captured) in requests.iter().enumerate() {
        let answer = rig.send_captured(captured, |_| {}).await;
        assert_eq!(
            answer.status,
            StatusCode::OK,
            "{}",
            String::from_utf8_lossy(&answer.body)
        );

        let received = rig.provider.received.lock().unwrap();
        assert_eq!(received.len(), index + 1);
        let got = &received[index];
        assert_eq!(got.path, captured.path);
        assert_eq!(
            String::from_utf8(got.body.clone()).unwrap(),
            model_view(&captured.body),
            "request {index}"
        );

        // The account's credential replaces Claude Code's key, with the OAuth beta and app.
        let authorization: Vec<_> = got.headers.get_all("authorization").iter().collect();
        assert_eq!(authorization, ["Bearer token-one"]);
        assert!(got.headers.get("x-api-key").is_none());
        assert_eq!(
            got.headers["anthropic-beta"],
            format!("{},oauth-2025-04-20", header(captured, "anthropic-beta"))
        );
        assert_eq!(got.headers["x-app"], "cli");
        assert_eq!(got.headers["accept-encoding"], "identity");
        for name in [
            "user-agent",
            SESSION_HEADER,
            "anthropic-version",
            "anthropic-dangerous-direct-browser-access",
            "x-stainless-retry-count",
            "x-stainless-timeout",
            "content-type",
            "accept",
        ] {
            assert_eq!(got.headers[name], header(captured, name), "{name}");
        }
        let secret = rig.secret.expose().as_bytes();
        assert!(!contains(&got.body, secret));
        assert!(got
            .headers
            .values()
            .all(|value| !contains(value.as_bytes(), secret)));

        // The tool calls come back under Claude Code's names, the rest as sent.
        let expected = stream_reply()
            .replace("\"name\":\"echo\"", "\"name\":\"mcp__thalamus__echo\"")
            .replace(
                "\"name\":\"read_file\"",
                "\"name\":\"mcp__thalamus__read_file\"",
            );
        assert_eq!(String::from_utf8(answer.body).unwrap(), expected);
        assert_eq!(answer.headers["request-id"], "req_standin_1");
    }

    // Routing chose the account for each request and heard back that each was served.
    let asked = rig.sessions.calls("account_for");
    assert_eq!(asked.len(), requests.len());
    assert_eq!(
        asked[0],
        json!({"op": "account_for", "provider": "anthropic", "model": "claude-haiku-5-5",
               "hold_wait_max_s": credential::HOLD_WAIT_MAX.as_secs()})
    );
    let reports = eventually(|| {
        let reports = rig.sessions.routing_reports();
        (reports.len() == requests.len()).then_some(reports)
    })
    .await;
    let mut ids = rig.sessions.account_request_ids.lock().unwrap().clone();
    ids.sort_unstable();
    let mut reported_ids = Vec::new();
    for r in &reports {
        let report = &r["report"];
        let started_at_ms = report["started_at_ms"].as_u64().unwrap();
        assert!(started_at_ms > 0);
        let request_id = report["request_id"].as_str().unwrap();
        reported_ids.push(request_id.to_owned());
        assert_eq!(
            report,
            &json!({"account_id": "acct-1", "credential_id": ONE, "outcome": "served",
            "request_id":request_id, "started_at_ms":started_at_ms,
            "headers": {"anthropic-ratelimit-unified-5h-utilization": "0.25",
                        "anthropic-ratelimit-unified-status": "allowed"}})
        );
    }
    reported_ids.sort_unstable();
    assert_eq!(reported_ids, ids);
    ids.dedup();
    assert_eq!(ids.len(), requests.len());
    let mut sequences: Vec<_> = reports
        .iter()
        .map(|r| r["sequence"].as_u64().unwrap())
        .collect();
    sequences.sort_unstable();
    sequences.dedup();
    assert_eq!(sequences.len(), requests.len());

    // Each forwarded request has its billing report, for its payer row: the login the
    // gateway sent on, and the provider's request id, which names the reply's entry.
    let billed = eventually(|| {
        let billed = rig.sessions.billing_reports();
        (billed.len() == requests.len()).then_some(billed)
    })
    .await;
    for report in &billed {
        assert_eq!(report["request_kind"], "primary", "{report}");
        assert_eq!(report["outcome"], "completed", "{report}");
        assert_eq!(report["status"], 200, "{report}");
        assert_eq!(
            (&report["credential_id"], &report["account_id"]),
            (&json!(ONE), &json!("acct-1")),
            "{report}"
        );
        assert_eq!(report["provider_request_id"], "req_standin_1", "{report}");
        assert!(report.get("charge_basis").is_none(), "{report}");
        // Astrocyte refuses a main report that carries cache facts; the step hint has them.
        assert!(report.get("cache").is_none(), "{report}");
    }
    let mut attempts: Vec<&str> = billed
        .iter()
        .map(|report| report["attempt_id"].as_str().unwrap())
        .collect();
    attempts.sort_unstable();
    attempts.dedup();
    assert_eq!(
        attempts.len(),
        requests.len(),
        "each request is its own attempt"
    );

    let outcomes = rig.sessions.outcomes.lock().unwrap();
    assert_eq!(outcomes.len(), requests.len());
    assert_eq!(outcomes[0].0, SESSION_REF);
    assert!(outcomes[0].1.complete);
    assert_eq!(outcomes[0].1.usage.cache_read_input_tokens, Some(800));
    assert_eq!(outcomes[0].1.usage.output_tokens, Some(50));
}

#[tokio::test]
async fn neither_the_secret_nor_another_key_from_claude_code_is_forwarded() {
    let rig = rig().await;
    let captured = &main_requests()[1];
    // Claude Code's own credential beside the launch key, and the launch key sent as a
    // bearer token (the form ANTHROPIC_AUTH_TOKEN gives) instead of an API key.
    let own = "sk-ant-oat01-claude-codes-own-token";
    let with_own = rig
        .send_captured(captured, |headers| {
            headers.push(("authorization".to_owned(), format!("Bearer {own}")));
        })
        .await;
    let secret = rig.secret.expose().to_owned();
    let as_bearer = rig
        .send_captured(captured, |headers| {
            headers.retain(|(name, _)| name != "x-api-key");
            headers.push(("authorization".to_owned(), format!("Bearer {secret}")));
        })
        .await;
    let company_alone = rig
        .send_captured(captured, |headers| {
            headers.retain(|(name, _)| name != "x-api-key");
            headers.push(("authorization".to_owned(), format!("Bearer {own}")));
        })
        .await;
    assert_eq!(company_alone.status, StatusCode::UNAUTHORIZED);
    assert_eq!(with_own.status, StatusCode::OK);
    assert_eq!(as_bearer.status, StatusCode::OK);
    for got in rig.provider.received.lock().unwrap().iter() {
        let authorization: Vec<_> = got.headers.get_all("authorization").iter().collect();
        assert_eq!(authorization, ["Bearer token-one"]);
        for value in got.headers.values() {
            assert!(!contains(value.as_bytes(), own.as_bytes()));
            assert!(!contains(value.as_bytes(), secret.as_bytes()));
        }
    }
}

#[tokio::test]
async fn side_requests_are_refused_without_a_retry_and_never_reach_the_provider() {
    let rig = rig().await;
    let all = captured();
    let summary = all.iter().find(|c| c.kind == "compaction-summary").unwrap();
    let main = &main_requests()[0];
    let mut answers = vec![
        (
            "the compaction summary",
            rig.send_captured(summary, |_| {}).await,
        ),
        (
            "a subagent's request",
            rig.send_captured(main, |headers| {
                headers.push((request::AGENT_HEADER.to_owned(), "agent-1".to_owned()));
            })
            .await,
        ),
    ];
    let mut headers = main.headers.clone();
    headers.retain(|(name, _)| !matches!(name.as_str(), "host" | "content-length" | "connection"));
    for (name, value) in headers.iter_mut() {
        if name == "x-api-key" {
            *value = rig.secret.expose().to_owned();
        }
    }
    answers.push((
        "token counting",
        rig.send(
            Method::POST,
            "/v1/messages/count_tokens?beta=true",
            &headers,
            main.body.as_bytes(),
        )
        .await,
    ));
    answers.push((
        "a model listing",
        rig.send(Method::GET, "/v1/models", &headers, b"").await,
    ));
    let mut no_tools: Value = serde_json::from_str(&main.body).unwrap();
    no_tools.as_object_mut().unwrap().remove("tools");
    answers.push((
        "a request offering no tools",
        rig.send(
            Method::POST,
            &main.path,
            &headers,
            no_tools.to_string().as_bytes(),
        )
        .await,
    ));
    for (what, answer) in answers {
        assert_eq!(answer.status, StatusCode::BAD_REQUEST, "{what}");
        assert_eq!(answer.headers["x-should-retry"], "false", "{what}");
        let error: Value = serde_json::from_slice(&answer.body).unwrap();
        assert_eq!(error["error"]["type"], "invalid_request_error", "{what}");
    }
    assert_eq!(rig.received(), 0);
    assert!(rig.vault.reads.lock().unwrap().is_empty());
    assert!(rig.sessions.calls.lock().unwrap().is_empty());
    assert_eq!(
        *rig.sessions.held_reasons.lock().unwrap(),
        [HOST_POLICY_REFUSED]
    );
}

/// A session whose process was started offering the model no tool (one admitted with
/// `tools: []`) sends its main-thread requests without tools: they reach the provider.
/// Its side requests are still refused by what else tells them apart.
#[tokio::test]
async fn a_session_offering_no_tool_has_its_main_requests_without_tools_served() {
    let rig = rig().await;
    rig.sessions
        .offers_none
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let all = captured();
    let summary = all.iter().find(|c| c.kind == "compaction-summary").unwrap();
    let main = &main_requests()[0];
    let mut body: Value = serde_json::from_str(&main.body).unwrap();
    body.as_object_mut().unwrap().remove("tools");
    let bare = Captured {
        kind: main.kind.clone(),
        path: main.path.clone(),
        headers: main.headers.clone(),
        body: body.to_string(),
    };
    let served = rig.send_captured(&bare, |_| {}).await;
    assert_eq!(
        served.status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&served.body)
    );
    assert_eq!(rig.received(), 1);
    let refused = rig.send_captured(summary, |_| {}).await;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST);
    assert_eq!(rig.received(), 1);
}

#[tokio::test]
async fn a_request_without_its_sessions_launch_secret_is_refused() {
    let rig = rig().await;
    let other = LaunchSecret::generate();
    rig.sessions.hosted.lock().unwrap().insert(
        "another-session".to_owned(),
        HostedSession {
            session_ref: "ses_ref_2".to_owned(),
            launch_secret: other.clone(),
            image_notes: None,
            continuations_out: false,
            resume_continuations_out: false,
        },
    );
    let main = &main_requests()[0];
    let set = |name: &'static str, value: Option<String>| {
        move |headers: &mut Vec<(String, String)>| {
            headers.retain(|(n, _)| n != name);
            if let Some(value) = value {
                headers.push((name.to_owned(), value));
            }
        }
    };
    let answers = [
        rig.send_captured(main, set("x-api-key", None)).await,
        rig.send_captured(
            main,
            set("x-api-key", Some("sk-ant-standin-dummy-key".to_owned())),
        )
        .await,
        rig.send_captured(main, set("x-api-key", Some(other.expose().to_owned())))
            .await,
        rig.send_captured(main, set(SESSION_HEADER, Some("not-hosted".to_owned())))
            .await,
        rig.send_captured(main, set(SESSION_HEADER, None)).await,
    ];
    for answer in answers {
        assert_eq!(answer.status, StatusCode::UNAUTHORIZED);
        assert_eq!(answer.headers["x-should-retry"], "false");
    }
    assert_eq!(rig.received(), 0);
    assert!(rig.vault.reads.lock().unwrap().is_empty());
    assert!(rig.sessions.calls.lock().unwrap().is_empty());
}

/// The subscription kept for a session while routing had no say is forgotten once the
/// module no longer hosts that session, so the gateway keeps nothing for ended sessions.
#[tokio::test]
async fn the_account_kept_for_a_session_goes_with_the_session() {
    struct Hosting(Mutex<std::collections::BTreeSet<String>>);
    #[async_trait]
    impl GatewaySessions for Hosting {
        fn session(&self, _claude_session_id: &str) -> Option<HostedSession> {
            None
        }
        fn admitted_run(&self, _: &str) -> Result<Option<AdmittedRun>, &'static str> {
            Ok(Some(AdmittedRun::default()))
        }
        fn hosts(&self, session_ref: &str) -> bool {
            self.0.lock().unwrap().contains(session_ref)
        }
        async fn account_for(&self, _: &str, _: &str, _: &str, _: u64) -> Admission {
            Admission::NoRouter
        }
        async fn main_account_for(
            &self,
            session_ref: &str,
            _run_id: &str,
            _messages_digest: &str,
            provider: &str,
            model: &str,
            hold_wait_max_s: u64,
        ) -> Admission {
            self.account_for(session_ref, provider, model, hold_wait_max_s)
                .await
        }
        async fn spend_gate(
            &self,
            _session_ref: &str,
            _run_id: &str,
            _messages_digest: &str,
            _credential_id: Option<&str>,
        ) -> crate::claude_code::spend_gate::Answer {
            crate::claude_code::spend_gate::Answer::Forward { step_token: None }
        }
        fn spend_paused(&self, _session_ref: &str) {}
        async fn route_account(&self, _session_ref: &str, _request: Value) -> Value {
            Value::Null
        }
    }
    let sessions = Hosting(Mutex::new(["ses_a".into(), "ses_b".into()].into()));
    let vault = Vault::new(Arc::new(FakeVault::new()));
    let choose = |reference: &'static str| {
        let (sessions, vault) = (&sessions, &vault);
        async move {
            assert!(
                credential::choose(sessions, vault, reference, "claude-haiku-5-5")
                    .await
                    .is_ok(),
                "{reference}"
            );
        }
    };
    choose("ses_a").await;
    choose("ses_b").await;
    assert_eq!(vault.kept_sessions(), ["ses_a", "ses_b"]);
    sessions.0.lock().unwrap().remove("ses_a");
    choose("ses_b").await;
    assert_eq!(vault.kept_sessions(), ["ses_b"]);
}

/// Without a router an admitted run can use a subscription of its own, never an API key.
#[tokio::test]
async fn an_admitted_run_without_a_router_keeps_one_subscription_and_never_an_api_key() {
    let rig = rig().await;
    let main = &main_requests()[0];
    rig.sessions.answer([Admission::NoRouter]);
    for _ in 0..2 {
        assert_eq!(rig.send_captured(main, |_| {}).await.status, StatusCode::OK);
    }
    for got in rig.provider.received.lock().unwrap().iter() {
        assert_eq!(got.headers["authorization"], "Bearer token-one");
    }
    // An account routing didn't choose is not reported to routing; each request sent on
    // it still has its billing report, naming the login it went out on.
    let billed = eventually(|| {
        let billed = rig.sessions.billing_reports();
        (billed.len() == 2).then_some(billed)
    })
    .await;
    for report in &billed {
        assert_eq!(report["credential_id"], ONE, "{report}");
        assert_eq!(report["outcome"], "completed", "{report}");
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(rig.sessions.routing_reports().is_empty());

    rig.sessions.answer([chosen("acct-paid", API_KEY)]);
    let refused = rig.send_captured(main, |_| {}).await;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST);
    assert_eq!(rig.received(), 2);
    // A request refused before it was sent reached no provider, so it has no report.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(rig.sessions.billing_reports().len(), 2);
    assert!(!rig
        .vault
        .reads
        .lock()
        .unwrap()
        .iter()
        .any(|id| id == API_KEY));
}

#[tokio::test]
async fn an_idle_session_without_a_router_cannot_spend_a_subscription() {
    let rig = rig().await;
    rig.sessions.answer([Admission::NoRouter]);
    rig.sessions.idle.store(true, Ordering::SeqCst);
    let refused = rig.send_captured(&main_requests()[0], |_| {}).await;
    assert_eq!(refused.status, StatusCode::FORBIDDEN);
    assert!(String::from_utf8_lossy(&refused.body).contains("no_live_run"));
    assert!(rig.vault.reads.lock().unwrap().is_empty());
    assert!(rig.sessions.calls.lock().unwrap().is_empty());
    assert_eq!(rig.received(), 0);
}

#[tokio::test]
async fn routing_no_run_does_not_fall_back_to_a_subscription() {
    let rig = rig().await;
    rig.sessions.answer([Admission::NoRun]);
    let refused = rig.send_captured(&main_requests()[0], |_| {}).await;
    assert_eq!(refused.status, StatusCode::FORBIDDEN);
    assert!(String::from_utf8_lossy(&refused.body).contains("no_live_run"));
    assert_eq!(rig.sessions.calls("account_for").len(), 1);
    assert!(rig.vault.reads.lock().unwrap().is_empty());
    assert_eq!(rig.received(), 0);
}

/// A refusal is answered with routing's code and no retry; routing that couldn't answer
/// is answered for Claude Code to retry later. Neither spends an account.
#[tokio::test]
async fn routing_refusals_and_outages_are_refused_without_an_account() {
    let rig = rig().await;
    let main = &main_requests()[0];
    for (admission, status, retry, says) in [
        (
            Admission::Refused("account_pool_exhausted".into()),
            StatusCode::BAD_REQUEST,
            false,
            "account_pool_exhausted",
        ),
        (
            Admission::Refused("account_selection_unavailable".into()),
            StatusCode::SERVICE_UNAVAILABLE,
            true,
            "account_selection_unavailable",
        ),
        (
            Admission::Unavailable("timeout"),
            StatusCode::SERVICE_UNAVAILABLE,
            true,
            "timeout",
        ),
    ] {
        rig.sessions.answer([admission.clone()]);
        let answer = rig.send_captured(main, |_| {}).await;
        assert_eq!(answer.status, status, "{admission:?}");
        assert_eq!(
            answer.headers.get("x-should-retry").is_none(),
            retry,
            "{admission:?}"
        );
        let error: Value = serde_json::from_slice(&answer.body).unwrap();
        assert!(
            error["error"]["message"].as_str().unwrap().contains(says),
            "{error}"
        );
    }
    assert_eq!(rig.received(), 0);
    assert!(rig.vault.reads.lock().unwrap().is_empty());
}

/// Routing holds the session on its account: the gateway waits the hold out, then asks
/// again and sends on the account routing admits then, not on the one the hold named.
#[tokio::test]
async fn routing_holds_then_the_gateway_asks_again_and_sends_with_the_account_admitted() {
    let rig = rig().await;
    rig.sessions.answer([
        Admission::Hold {
            retry_after_ms: 150,
            account: Some(crate::routing::Choice {
                account_id: "acct-1".to_owned(),
                credential_id: ONE.to_owned(),
                paid_credits: false,
                method: None,
                provider: None,
            }),
        },
        chosen("acct-2", TWO),
    ]);
    let started = Instant::now();
    let answer = rig.send_captured(&main_requests()[0], |_| {}).await;
    assert_eq!(answer.status, StatusCode::OK);
    assert!(started.elapsed() >= Duration::from_millis(150));
    assert_eq!(rig.sessions.calls("account_for").len(), 2);
    assert_eq!(
        rig.provider.received.lock().unwrap()[0].headers["authorization"],
        "Bearer token-two"
    );
}

/// The module's side as the runner answers it, through the real routing relay: the
/// session's one active run asks routing, whose answers the test sets.
struct Relayed {
    hosted: HostedSession,
    relay: Arc<crate::routing::Relay>,
}

#[async_trait]
impl GatewaySessions for Relayed {
    fn session(&self, claude_session_id: &str) -> Option<HostedSession> {
        (claude_session_id == SESSION).then(|| self.hosted.clone())
    }

    fn admitted_run(&self, _: &str) -> Result<Option<AdmittedRun>, &'static str> {
        Ok(Some(AdmittedRun::default()))
    }

    async fn account_for(
        &self,
        session_ref: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: u64,
    ) -> Admission {
        self.relay
            .select(
                session_ref,
                "run",
                provider,
                model,
                Some(hold_wait_max_s),
                None,
                None,
                || 100,
            )
            .await
            .admission
    }

    async fn main_account_for(
        &self,
        session_ref: &str,
        _run_id: &str,
        _messages_digest: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: u64,
    ) -> Admission {
        self.account_for(session_ref, provider, model, hold_wait_max_s)
            .await
    }

    async fn spend_gate(
        &self,
        _session_ref: &str,
        _run_id: &str,
        _messages_digest: &str,
        _credential_id: Option<&str>,
    ) -> crate::claude_code::spend_gate::Answer {
        crate::claude_code::spend_gate::Answer::Forward { step_token: None }
    }

    fn spend_paused(&self, _session_ref: &str) {}

    async fn route_account(&self, _session_ref: &str, _request: Value) -> Value {
        Value::Null
    }
}

/// When routing refuses, can't answer, or holds a session it has admitted no account
/// for, the request is refused: the gateway never spends a subscription routing didn't
/// choose, which routing would never hear about.
#[tokio::test]
async fn a_routing_refusal_spends_no_account() {
    let provider = provider().await;
    let router = crate::routing::tests::Fake::new();
    let secret = LaunchSecret::generate();
    let vault = Arc::new(FakeVault::new());
    let gateway = Gateway::start(GatewayConfig {
        upstream: Upstream::plain_http(&provider.authority).unwrap(),
        sessions: Arc::new(Relayed {
            hosted: HostedSession {
                session_ref: SESSION_REF.to_owned(),
                launch_secret: secret.clone(),
                image_notes: None,
                continuations_out: false,
                resume_continuations_out: false,
            },
            relay: crate::routing::Relay::new(router.clone()),
        }),
        vault: Vault::new(vault.clone()),
    })
    .await
    .unwrap();
    let rig = Rig {
        gateway,
        provider,
        sessions: Arc::default(),
        vault,
        secret,
    };
    for answer in [
        Err(json!({"code": "account_pool_exhausted", "detail": {}})),
        Err(json!({"code": "account_not_authorized"})),
        Ok(json!({"account": {"account_id": "acct-1"}})),
    ] {
        *router.answer.lock().unwrap() = answer.clone();
        let refused = rig.send_captured(&main_requests()[0], |_| {}).await;
        assert_ne!(refused.status, StatusCode::OK, "{answer:?}");
        assert_eq!(rig.received(), 0, "{answer:?}");
    }
    // A hold on a session routing has admitted no account for: the gateway waits and
    // asks again, and never sends on an account of its own meanwhile.
    let asked = || {
        router
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, method, _)| method == "route.account_for")
            .count()
    };
    let before = asked();
    *router.answer.lock().unwrap() =
        Err(json!({"code": "account_hold", "detail": {"until_ms": 150}}));
    let main = &main_requests()[0];
    let (held, ()) = tokio::join!(rig.send_captured(main, |_| {}), async {
        eventually(|| (asked() > before).then_some(())).await;
        *router.answer.lock().unwrap() = Err(json!({"code": "account_not_authorized"}));
    });
    assert_ne!(held.status, StatusCode::OK);
    assert_eq!(rig.received(), 0);
    assert_eq!(
        asked(),
        before + 2,
        "the gateway asked routing again after the hold"
    );
    assert!(rig.vault.reads.lock().unwrap().is_empty());
}

/// A rate-limit refusal naming a spent subscription window goes to routing as a typed
/// report, never in the plugins' report shape: the window in routing's name, and the
/// reset the provider stated in its headers, with that source.
#[tokio::test]
async fn a_spent_subscription_window_is_reported_to_routing() {
    let rig = rig().await;
    let body = br#"{"type":"error","error":{"type":"rate_limit_error","message":"limit"}}"#;
    rig.provider.replies.lock().unwrap().push_back(Reply {
        status: 429,
        headers: vec![
            ("content-type", "application/json".to_owned()),
            ("anthropic-ratelimit-unified-status", "rejected".to_owned()),
            (
                "anthropic-ratelimit-unified-representative-claim",
                "five_hour".to_owned(),
            ),
            ("anthropic-ratelimit-unified-reset", "1900000000".to_owned()),
        ],
        body: body.to_vec(),
    });
    let answer = rig.send_captured(&main_requests()[0], |_| {}).await;
    assert_eq!(answer.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(answer.body, body);
    let (session, _, limit) = eventually(|| rig.sessions.limits.lock().unwrap().pop()).await;
    assert_eq!(session, SESSION_REF);
    assert_eq!(
        limit,
        RateLimited {
            account: crate::routing::Choice {
                account_id: "acct-1".into(),
                credential_id: ONE.into(),
                paid_credits: false,
                method: None,
                provider: None,
            },
            limit_window: Some("five_hour"),
            pool: None,
            resets_at: Some((1_900_000_000_000, crate::routing::ResetSource::Header)),
            headers: [
                ("anthropic-ratelimit-unified-status", "rejected"),
                (
                    "anthropic-ratelimit-unified-representative-claim",
                    "five_hour"
                ),
                ("anthropic-ratelimit-unified-reset", "1900000000"),
            ]
            .into_iter()
            .map(|(name, value)| (name.to_owned(), value.to_owned()))
            .collect(),
        }
    );
    assert!(rig.sessions.routing_reports().is_empty());
    let outcome = eventually(|| rig.sessions.outcomes.lock().unwrap().pop()).await;
    assert_eq!((outcome.1.status, outcome.1.complete), (429, false));
    // The refused request reached the provider, so it has its billing report, as a
    // request that failed.
    let billed = eventually(|| rig.sessions.billing_reports().pop()).await;
    assert_eq!(
        (
            &billed["status"],
            &billed["outcome"],
            &billed["credential_id"]
        ),
        (&json!(429), &json!("failed"), &json!(ONE)),
        "{billed}"
    );
}

/// A plain 429 can still be retried by Claude Code. The gateway passes it through
/// without making a routing observation about the run's outcome.
#[tokio::test]
async fn a_plain_rate_limit_is_not_reported_by_the_gateway() {
    for (header, expected_wait, offset) in [(Some("30"), Some(30.0), 30_000), (None, None, 5_000)] {
        let rig = rig().await;
        let mut headers = vec![
            ("content-type", "application/json".to_owned()),
            ("anthropic-ratelimit-unified-status", "allowed".to_owned()),
        ];
        if let Some(header) = header {
            headers.push(("retry-after", header.to_owned()));
        }
        rig.provider.replies.lock().unwrap().push_back(Reply {
            status: 429,
            headers,
            body: br#"{"type":"error","error":{"type":"rate_limit_error","message":"This request would exceed your account's rate limit. Please try again later."}}"#.to_vec(),
        });
        let before = millis(std::time::SystemTime::now());
        let answer = rig.send_captured(&main_requests()[0], |_| {}).await;
        let after = millis(std::time::SystemTime::now());
        assert_eq!(answer.status, StatusCode::TOO_MANY_REQUESTS);
        let reports = rig.sessions.routing_reports();
        assert!(
            reports.is_empty(),
            "the gateway reported a plain 429: {reports:?}"
        );
        assert!(rig.sessions.limits.lock().unwrap().is_empty());
        let retry_times = rig.sessions.retry_at_ms.lock().unwrap();
        assert_eq!(retry_times.len(), 1);
        assert!((before + offset..=after + offset).contains(&retry_times[0]));
        assert_eq!(
            *rig.sessions.answered.lock().unwrap(),
            [(SESSION_REF.to_owned(), 429, expected_wait)]
        );
    }
}

/// A provider's 400 refusing the request as too long reaches Claude Code byte for byte,
/// and the session hears the provider's own words, which state the request's size: Claude
/// Code keeps only "Prompt is too long" of it.
#[tokio::test]
async fn a_length_refusal_passes_through_and_the_session_hears_the_providers_words() {
    let rig = rig().await;
    let body = br#"{"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 213456 tokens > 200000 maximum"}}"#;
    rig.provider.replies.lock().unwrap().push_back(Reply {
        status: 400,
        headers: vec![("content-type", "application/json".to_owned())],
        body: body.to_vec(),
    });
    let answer = rig.send_captured(&main_requests()[0], |_| {}).await;
    assert_eq!(answer.status, StatusCode::BAD_REQUEST);
    assert_eq!(answer.body, body.to_vec());
    assert_eq!(
        *rig.sessions.too_long.lock().unwrap(),
        [(
            SESSION_REF.to_owned(),
            "prompt is too long: 213456 tokens > 200000 maximum".to_owned()
        )]
    );
}

/// Any other 400 passes through the same, and the session hears no length refusal.
#[tokio::test]
async fn another_400_is_not_taken_for_a_length_refusal() {
    let rig = rig().await;
    let body = br#"{"type":"error","error":{"type":"invalid_request_error","message":"messages.1.content: tool_use ids must be unique"}}"#;
    rig.provider
        .replies
        .lock()
        .unwrap()
        .extend((0..3).map(|_| provider_400(body)));
    for answer in repaired_requests(&rig).await {
        assert_eq!(answer.status, StatusCode::BAD_REQUEST);
        assert_eq!(answer.body.as_slice(), body);
    }
    assert_eq!(rig.received(), 3);
    assert!(rig.sessions.too_long.lock().unwrap().is_empty());
}

fn provider_400(body: &[u8]) -> Reply {
    Reply {
        status: 400,
        headers: vec![
            ("content-type", "application/json".to_owned()),
            ("x-should-retry", "false".to_owned()),
        ],
        body: body.to_vec(),
    }
}

/// Send the request and its two repairs: remove an optional beta, then the thinking
/// display option. Both repairs still carry `claude-code-20250219` in `anthropic-beta`.
async fn repaired_requests(rig: &Rig) -> [Answer; 3] {
    let mut request = main_requests().remove(0);
    let mut body: Value = serde_json::from_str(&request.body).unwrap();
    body["thinking"] = json!({"type":"adaptive", "display":"summarized"});
    request.body = body.to_string();
    let first = rig
        .send_captured(&request, |headers| {
            headers
                .iter_mut()
                .find(|(key, _)| key == "anthropic-beta")
                .unwrap()
                .1
                .push_str(",optional-feature-2099-01-01");
        })
        .await;
    let without_beta = rig.send_captured(&request, |_| {}).await;
    body["thinking"].as_object_mut().unwrap().remove("display");
    request.body = body.to_string();
    let without_display = rig.send_captured(&request, |_| {}).await;
    [first, without_beta, without_display]
}

#[tokio::test]
async fn a_length_400_goes_upstream_once_and_does_not_follow_a_cancelled_run() {
    let rig = rig().await;
    let body = br#"{ "error": {"message":"prompt is too long: 213456 tokens > 200000 maximum"} }"#;
    rig.provider
        .replies
        .lock()
        .unwrap()
        .push_back(provider_400(body));
    for answer in repaired_requests(&rig).await {
        assert_eq!(answer.status, StatusCode::BAD_REQUEST);
        assert_eq!(answer.body.as_slice(), body);
        assert_eq!(answer.headers["content-type"], "application/json");
    }
    let mut without_deferred = main_requests().remove(0);
    let mut written: Value = serde_json::from_str(&without_deferred.body).unwrap();
    written.as_object_mut().unwrap().remove("tools");
    without_deferred.body = written.to_string();
    let without_deferred = rig.send_captured(&without_deferred, |_| {}).await;
    assert_eq!(without_deferred.status, StatusCode::BAD_REQUEST);
    assert_eq!(without_deferred.body.as_slice(), body);
    assert_eq!(rig.received(), 1);
    assert_eq!(rig.sessions.answered.lock().unwrap().len(), 1);
    eventually(|| (rig.sessions.billing_reports().len() == 1).then_some(())).await;
    assert_eq!(rig.sessions.too_long.lock().unwrap().len(), 1);

    // Cancel and replace the run without an intervening request that could clear the refusal.
    rig.sessions.idle.store(true, Ordering::SeqCst);
    rig.sessions.run.fetch_add(1, Ordering::SeqCst);
    rig.sessions.idle.store(false, Ordering::SeqCst);
    let next = rig.send_captured(&main_requests()[0], |_| {}).await;
    assert_eq!(next.status, StatusCode::OK);
    assert_eq!(rig.received(), 2);
}

#[tokio::test]
async fn a_successful_answer_clears_the_held_400_of_its_run() {
    let rig = rig().await;
    let main = main_requests();
    let body = br#"{"error":{"message":"prompt is too long: 213456 tokens > 200000 maximum"}}"#;
    rig.provider
        .replies
        .lock()
        .unwrap()
        .extend([default_reply(), provider_400(body)]);
    let release = Arc::new(tokio::sync::Notify::new());
    *rig.provider.headers_held.lock().unwrap() = Some(release.clone());
    let pending = rig.send_captured(&main[0], |_| {});
    tokio::pin!(pending);
    tokio::select! {
        _ = &mut pending => panic!("the provider did not hold the successful response"),
        _ = eventually(|| (rig.received() == 1).then_some(())) => {}
    }
    assert_eq!(
        rig.send_captured(&main[1], |_| {}).await.body.as_slice(),
        body
    );
    assert_eq!(
        rig.send_captured(&main[1], |_| {}).await.body.as_slice(),
        body
    );
    assert_eq!(rig.received(), 2);
    release.notify_one();
    assert_eq!(pending.await.status, StatusCode::OK);

    assert_eq!(
        rig.send_captured(&main[2], |_| {}).await.status,
        StatusCode::OK
    );
    assert_eq!(rig.received(), 3);
}

/// A refusal body larger than the gateway reads is no refusal it recognizes: it still
/// reaches Claude Code with the provider's status and every byte, whether or not media
/// limits read the status (413), and for a 400 as much as for a 413.
#[tokio::test]
async fn a_refusal_over_the_read_bound_passes_through_whole() {
    for (status, sample) in [
        (
            413,
            &include_bytes!(
                "../../../test-vectors/provider-media-refusals-v2/anthropic-request-bytes-413.json"
            )[..],
        ),
        (
            400,
            &include_bytes!(
                "../../../test-vectors/provider-media-refusals-v2/anthropic-count-400.json"
            )[..],
        ),
    ] {
        let rig = rig().await;
        let mut body = sample.to_vec();
        body.resize(1024 * 1024 + 1, b' ');
        rig.provider.replies.lock().unwrap().push_back(Reply {
            status,
            headers: vec![("content-type", "application/json".to_owned())],
            body: body.clone(),
        });
        let answer = rig.send_captured(&main_requests()[0], |_| {}).await;
        assert_eq!(answer.status.as_u16(), status);
        assert_eq!(answer.body, body);
    }
}

#[tokio::test]
async fn media_400_repairs_replay_the_same_refusal_without_reaching_the_provider() {
    let rig = rig().await;
    let body =
        include_bytes!("../../../test-vectors/provider-media-refusals-v2/anthropic-count-400.json");
    rig.provider
        .replies
        .lock()
        .unwrap()
        .extend((0..3).map(|_| provider_400(body)));
    for answer in repaired_requests(&rig).await {
        assert_eq!(answer.status, StatusCode::BAD_REQUEST);
        assert_eq!(answer.body.as_slice(), body);
    }
    assert_eq!(rig.received(), 1);
    assert!(rig.sessions.too_long.lock().unwrap().is_empty());
}

fn usage_limit() -> Reply {
    Reply {
        status: 429,
        headers: vec![
            ("content-type", "application/json".to_owned()),
            ("x-should-retry", "false".to_owned()),
            ("anthropic-ratelimit-unified-status", "rejected".to_owned()),
            (
                "anthropic-ratelimit-unified-representative-claim",
                "five_hour".to_owned(),
            ),
            ("anthropic-ratelimit-unified-reset", "1900000000".to_owned()),
        ],
        body: br#"{"type":"error","error":{"type":"rate_limit_error","message":"limit"}}"#.to_vec(),
    }
}

fn login(account_id: &str, credential_id: &str) -> crate::routing::Choice {
    let Admission::Chosen(choice) = chosen(account_id, credential_id) else {
        unreachable!()
    };
    choice
}

/// A request that met its account's usage limit goes out again, the same bytes, on the
/// account routing names: another one, and then the first one again. Claude Code sees only
/// the answer. Every attempt has its own billing row and its own report id.
#[tokio::test]
async fn a_request_that_met_a_usage_limit_goes_out_again_on_the_account_routing_names_with_its_paid_credits(
) {
    let rig = rig().await;
    let mut first = login("acct-1", ONE);
    first.paid_credits = true;
    first.provider = Some("anthropic".into());
    first.method = Some("oauth".into());
    rig.sessions.answer([Admission::Chosen(first.clone())]);
    rig.sessions
        .continued
        .lock()
        .unwrap()
        .extend([login("acct-2", TWO), login("acct-1", ONE)]);
    rig.provider
        .replies
        .lock()
        .unwrap()
        .extend([usage_limit(), usage_limit(), default_reply()]);
    let answer = rig.send_captured(&main_requests()[0], |_| {}).await;
    assert_eq!(answer.status, StatusCode::OK);
    {
        let received = rig.provider.received.lock().unwrap();
        assert_eq!(
            received
                .iter()
                .map(|got| got.headers["authorization"].to_str().unwrap().to_owned())
                .collect::<Vec<_>>(),
            ["Bearer token-one", "Bearer token-two", "Bearer token-one"]
        );
        assert!(received.iter().all(|got| got.body == received[0].body));
    }
    assert_eq!(
        *rig.sessions.after_limit.lock().unwrap(),
        [vec![first.clone()], vec![first, login("acct-2", TWO)]]
    );
    let ids: std::collections::BTreeSet<_> = rig
        .sessions
        .account_request_ids
        .lock()
        .unwrap()
        .iter()
        .cloned()
        .collect();
    assert_eq!(ids.len(), 3, "each attempt is asked for under its own id");
    let limited: Vec<_> = rig
        .sessions
        .limits
        .lock()
        .unwrap()
        .iter()
        .map(|(_, _, limit)| limit.account.credential_id.clone())
        .collect();
    assert_eq!(limited, [ONE, TWO]);
    // The spending limits are asked before each attempt, about the account that sends it.
    let checked: Vec<_> = rig
        .sessions
        .spend_checks
        .lock()
        .unwrap()
        .iter()
        .map(|(_, _, credential)| credential.clone().unwrap())
        .collect();
    assert_eq!(checked, [ONE, TWO, ONE]);
    let last = rig.sessions.account_request_ids.lock().unwrap()[2].clone();
    let served = eventually(|| rig.sessions.routing_reports().pop()).await;
    assert_eq!(served["report"]["request_id"], last);
    assert_eq!(served["report"]["credential_id"], ONE);
    let billed = eventually(|| {
        let billed = rig.sessions.billing_reports();
        (billed.len() == 3).then_some(billed)
    })
    .await;
    for row in &billed {
        if row["paid_credits"] == true {
            assert_eq!(
                row["sign_in"],
                json!({"provider":"anthropic","auth_method":"oauth"})
            );
        }
        assert_eq!(
            row.get("paid_credits"),
            (row["credential_id"] == ONE && row["outcome"] == "failed")
                .then_some(&Value::Bool(true))
        );
    }
    let mut billed: Vec<_> = billed
        .iter()
        .map(|row| {
            (
                row["credential_id"].as_str().unwrap().to_owned(),
                row["outcome"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    billed.sort_unstable();
    assert_eq!(
        billed,
        [(ONE, "completed"), (ONE, "failed"), (TWO, "failed")]
            .map(|(login, outcome)| (login.to_owned(), outcome.to_owned()))
    );
    // Only the answer Claude Code got is told as the provider's answer.
    assert_eq!(rig.sessions.answered.lock().unwrap().len(), 1);
}

/// The next account may be one that costs money. A spending limit that pauses the step there
/// keeps the request from it, and only the first attempt is billed.
#[tokio::test]
async fn a_spending_limit_keeps_a_limited_request_from_the_next_account() {
    use crate::claude_code::spend_gate::Answer;
    let rig = rig().await;
    rig.sessions.answer([chosen("acct-1", ONE)]);
    let next = login("acct-2", TWO);
    rig.sessions.continued.lock().unwrap().push_back(next);
    rig.sessions.spend_answers.lock().unwrap().extend([
        Answer::Forward { step_token: None },
        Answer::Pause {
            spend_limit: spend_limit(),
        },
    ]);
    rig.provider
        .replies
        .lock()
        .unwrap()
        .push_back(usage_limit());
    let refused = rig.send_captured(&main_requests()[0], |_| {}).await;
    assert_eq!(refused.status, StatusCode::FORBIDDEN);
    assert!(String::from_utf8_lossy(&refused.body).contains("spend_limit:"));
    assert_eq!(rig.received(), 1);
    assert_eq!(rig.sessions.spend_pauses.lock().unwrap().len(), 1);
    eventually(|| rig.sessions.billing_reports().pop()).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let billed = rig.sessions.billing_reports();
    assert_eq!(billed.len(), 1, "{billed:?}");
    assert_eq!(billed[0]["credential_id"], ONE);
}

/// The next account can allow a shorter reply than the one that refused.
#[tokio::test]
async fn a_limited_request_goes_out_again_with_the_next_accounts_reply_limit() {
    let rig = rig().await;
    let captured = &main_requests()[0];
    let value: Value = serde_json::from_str(&captured.body).unwrap();
    let plan_text = value["system"][2]["text"].as_str().unwrap().to_owned();
    *rig.sessions.rendering.lock().unwrap() = Some(Rendering {
        plan_text: plan_text.clone(),
        plan_text_from: "the test",
        claude_version: None,
        system: plan_text,
        tools: Vec::new(),
        notes: Vec::new(),
        sends: Vec::new(),
        answers: Vec::new(),
        max_tokens: Some(72_000),
        generation: Some(7),
        effort_keeps_cache: false,
        media_limits: None,
        cache_ttl: None,
        account: None,
    });
    rig.sessions.answer([chosen("acct-1", ONE)]);
    let next = login("acct-2", TWO);
    rig.sessions.continued.lock().unwrap().push_back(next);
    *rig.sessions.exact_output_limit.lock().unwrap() = Some(41_000);
    *rig.sessions.limit_of_next_account.lock().unwrap() = Some(23_000);
    rig.provider
        .replies
        .lock()
        .unwrap()
        .extend([usage_limit(), default_reply()]);
    let answer = rig.send_captured(captured, |_| {}).await;
    assert_eq!(answer.status, StatusCode::OK);
    let received = rig.provider.received.lock().unwrap();
    let sent: Vec<Value> = received
        .iter()
        .map(|got| serde_json::from_slice(&got.body).unwrap())
        .collect();
    let limits: Vec<_> = sent.iter().map(|body| &body["max_tokens"]).collect();
    assert_eq!(limits, [41_000, 23_000]);
    assert_eq!(sent[0]["messages"], sent[1]["messages"]);
    assert_eq!(sent[0]["system"], sent[1]["system"]);
}

/// A run's temperature goes into its request, unless the request lets the model think. The
/// rest of the request stays as it was, and without a temperature so does all of it.
#[tokio::test]
async fn a_runs_temperature_goes_into_a_request_that_does_not_think() {
    let captured = &main_requests()[0];
    let thinking: Value = serde_json::from_str(&captured.body).unwrap();
    assert_eq!(thinking["thinking"]["type"], "adaptive");
    let mut plain = thinking.clone();
    plain.as_object_mut().unwrap().remove("thinking");
    let mut own = plain.clone();
    own["temperature"] = json!(1);
    let plan_text = thinking["system"][2]["text"].as_str().unwrap().to_owned();
    // What the last request without a run's temperature became. Each body starts with one.
    let mut unset = Value::Null;
    for (body, temperature, expected) in [
        (&thinking, None, None),
        (&thinking, Some(0.2), None),
        (&plain, None, None),
        (&plain, Some(0.2), Some(0.2)),
        (&own, None, Some(1.0)),
        (&own, Some(0.2), Some(0.2)),
    ] {
        let rig = rig().await;
        *rig.sessions.rendering.lock().unwrap() = Some(Rendering {
            plan_text: plan_text.clone(),
            plan_text_from: "the test",
            claude_version: None,
            system: plan_text.clone(),
            tools: Vec::new(),
            notes: Vec::new(),
            sends: Vec::new(),
            answers: Vec::new(),
            max_tokens: None,
            generation: Some(7),
            effort_keeps_cache: false,
            media_limits: None,
            cache_ttl: None,
            account: None,
        });
        *rig.sessions.temperature.lock().unwrap() = temperature;
        let request = Captured {
            kind: captured.kind.clone(),
            path: captured.path.clone(),
            headers: captured.headers.clone(),
            body: body.to_string(),
        };
        let length = request.body.len().to_string();
        let answer = rig
            .send_captured(&request, |headers| {
                for (name, value) in headers.iter_mut() {
                    if name == "content-length" {
                        value.clone_from(&length);
                    }
                }
            })
            .await;
        assert_eq!(answer.status, StatusCode::OK);
        let received = rig.provider.received.lock().unwrap();
        let mut sent: Value = serde_json::from_slice(&received[0].body).unwrap();
        assert_eq!(sent["temperature"].as_f64(), expected, "{temperature:?}");
        sent.as_object_mut().unwrap().remove("temperature");
        if temperature.is_none() {
            unset = sent;
        } else {
            assert_eq!(sent, unset, "only the temperature differs");
        }
    }
}

/// Without an account to go on with, Claude Code gets the provider's own refusal, reported
/// and billed once. A rate limit that proves no usage limit, an overload and a refused
/// permission never lead to a second question.
#[tokio::test]
async fn only_a_proved_usage_limit_asks_for_another_account() {
    let plain = |status: u16| Reply {
        status,
        headers: vec![("content-type", "application/json".to_owned())],
        body: br#"{"type":"error","error":{"type":"other","message":"no"}}"#.to_vec(),
    };
    for (reply, status, asked) in [
        (usage_limit(), 429, 1),
        (plain(429), 429, 0),
        (plain(529), 529, 0),
        (plain(500), 500, 0),
        (plain(403), 403, 0),
    ] {
        let body = reply.body.clone();
        let rig = rig().await;
        rig.sessions.answer([chosen("acct-1", ONE)]);
        rig.provider.replies.lock().unwrap().push_back(reply);
        let answer = rig.send_captured(&main_requests()[0], |_| {}).await;
        assert_eq!(answer.status.as_u16(), status);
        assert_eq!(answer.body, body, "{status}");
        assert_eq!(rig.received(), 1, "{status}");
        assert_eq!(
            rig.sessions.after_limit.lock().unwrap().len(),
            asked,
            "{status}"
        );
        assert_eq!(rig.sessions.limits.lock().unwrap().len(), asked, "{status}");
        let billed = eventually(|| {
            let billed = rig.sessions.billing_reports();
            (!billed.is_empty()).then_some(billed)
        })
        .await;
        assert_eq!(billed.len(), 1, "{billed:?}");
    }
}

/// The account the gateway chose itself, in the absence of a router, was never
/// routing's choice, so nothing about it is reported: not its rate limit, not its quota.
#[tokio::test]
async fn an_account_the_gateway_chose_itself_is_never_reported() {
    let rig = rig().await;
    rig.sessions.answer([Admission::NoRouter]);
    rig.provider.replies.lock().unwrap().extend([
        Reply {
            status: 429,
            headers: vec![
                ("content-type", "application/json".to_owned()),
                ("retry-after", "30".to_owned()),
            ],
            body: br#"{"type":"error","error":{"type":"rate_limit_error","message":"limit"}}"#
                .to_vec(),
        },
        default_reply(),
    ]);
    let refused = rig.send_captured(&main_requests()[0], |_| {}).await;
    assert_eq!(refused.status, StatusCode::TOO_MANY_REQUESTS);
    let served = rig.send_captured(&main_requests()[0], |_| {}).await;
    assert_eq!(served.status, StatusCode::OK);
    let _ = eventually(|| (rig.sessions.outcomes.lock().unwrap().len() == 2).then_some(())).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(rig.sessions.limits.lock().unwrap().is_empty());
    assert!(rig.sessions.routing_reports().is_empty());
    // Both requests reached the provider, so each has its billing report: the refused
    // one as failed, the served one as completed.
    let billed = eventually(|| {
        let billed = rig.sessions.billing_reports();
        (billed.len() == 2).then_some(billed)
    })
    .await;
    let mut ended: Vec<(u64, &str)> = billed
        .iter()
        .map(|report| {
            (
                report["status"].as_u64().unwrap(),
                report["outcome"].as_str().unwrap(),
            )
        })
        .collect();
    ended.sort_unstable();
    assert_eq!(ended, [(200, "completed"), (429, "failed")], "{billed:?}");
}

/// Request logs identify the chooser and outcome, not the account itself.
#[tokio::test]
async fn each_request_logs_who_chose_the_account_without_its_id() {
    let log = AnswerLines::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let rig = rig().await;
    rig.sessions
        .answer([chosen("acct-1", ONE), Admission::NoRouter]);
    rig.provider.replies.lock().unwrap().extend([
        default_reply(),
        Reply {
            status: 429,
            headers: vec![
                ("content-type", "application/json".to_owned()),
                ("retry-after", "30".to_owned()),
            ],
            body: br#"{"type":"error","error":{"type":"rate_limit_error","message":"limit"}}"#
                .to_vec(),
        },
    ]);
    rig.send_captured(&main_requests()[0], |_| {}).await;
    rig.send_captured(&main_requests()[0], |_| {}).await;
    let lines = std::mem::take(&mut *log.0.lock().unwrap());
    let expected = |level, pairs: &[(&str, &str)]| {
        (
            level,
            pairs
                .iter()
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                .collect::<std::collections::BTreeMap<_, _>>(),
        )
    };
    assert_eq!(
        lines,
        [
            expected(
                tracing::Level::INFO,
                &[
                    ("session", SESSION_REF),
                    ("chosen_by", "routing"),
                    ("why", "-"),
                    ("status", "200"),
                ]
            ),
            expected(
                tracing::Level::WARN,
                &[
                    ("session", SESSION_REF),
                    ("chosen_by", "gateway"),
                    ("why", "no_router"),
                    ("status", "429"),
                    ("retry_after_secs", "Some(30.0)"),
                ]
            ),
        ]
    );
    let logged = format!("{lines:?}");
    assert!(!logged.contains("token-one"), "{logged}");
}

/// One captured "gateway request" line: its level and its fields by name.
type AnswerLine = (tracing::Level, std::collections::BTreeMap<String, String>);

#[tokio::test]
async fn a_failed_vault_auth_report_logs_no_credential_id() {
    let log = AnswerLines::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let rig = rig().await;
    rig.vault.fail_auth_report.store(true, Ordering::SeqCst);
    rig.provider
        .replies
        .lock()
        .unwrap()
        .push_back(unauthorized_reply());
    let answer = rig.send_captured(&main_requests()[0], |_| {}).await;
    assert_eq!(answer.status, StatusCode::UNAUTHORIZED);
    let lines = log.0.lock().unwrap();
    let (level, fields) = &lines[0];
    assert_eq!(*level, tracing::Level::WARN);
    assert_eq!(fields, &[("status".to_owned(), "401".to_owned())].into());
}

/// The gateway's "gateway request" lines, each as its level and fields. Captured
/// through the shared test dispatcher, as the relay's tests capture theirs.
#[derive(Clone, Default)]
struct AnswerLines(Arc<Mutex<Vec<AnswerLine>>>);

impl crate::test_tracing::Capture for AnswerLines {
    fn event(&self, event: &tracing::Event<'_>) {
        struct Visit<'a>(&'a mut std::collections::BTreeMap<String, String>);
        impl tracing::field::Visit for Visit<'_> {
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                self.0.insert(field.name().into(), value.into());
            }
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.insert(field.name().into(), format!("{value:?}"));
            }
        }
        let mut fields = std::collections::BTreeMap::new();
        event.record(&mut Visit(&mut fields));
        if matches!(
            fields.remove("message").as_deref(),
            Some("gateway request" | "the vault did not take the provider's refusal of a token")
        ) {
            self.0
                .lock()
                .unwrap()
                .push((*event.metadata().level(), fields));
        }
    }
}

fn millis(at: std::time::SystemTime) -> u64 {
    at.duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn unauthorized_reply() -> Reply {
    Reply {
        status: 401,
        headers: vec![("content-type", "application/json".to_owned())],
        body: br#"{"type":"error","error":{"type":"authentication_error","message":"expired"}}"#
            .to_vec(),
    }
}

#[tokio::test]
async fn a_refused_token_is_reported_and_replaced_once_by_a_newer_one() {
    let rig = rig().await;
    rig.vault.tokens.lock().unwrap().insert(
        ONE.to_owned(),
        VecDeque::from([("token-old".to_owned(), 1), ("token-new".to_owned(), 2)]),
    );
    rig.provider
        .replies
        .lock()
        .unwrap()
        .push_back(unauthorized_reply());
    let answer = rig.send_captured(&main_requests()[0], |_| {}).await;
    assert_eq!(answer.status, StatusCode::OK);
    let sent: Vec<_> = rig
        .provider
        .received
        .lock()
        .unwrap()
        .iter()
        .map(|got| got.headers["authorization"].clone())
        .collect();
    assert_eq!(sent, ["Bearer token-old", "Bearer token-new"]);
    assert_eq!(
        *rig.vault.failures.lock().unwrap(),
        [(ONE.to_owned(), 1, 401)]
    );
}

#[tokio::test]
async fn a_refused_token_the_vault_has_not_replaced_is_not_sent_again() {
    let rig = rig().await;
    rig.provider
        .replies
        .lock()
        .unwrap()
        .push_back(unauthorized_reply());
    let answer = rig.send_captured(&main_requests()[0], |_| {}).await;
    assert_eq!(answer.status, StatusCode::UNAUTHORIZED);
    assert_eq!(rig.received(), 1);
    assert_eq!(
        *rig.vault.failures.lock().unwrap(),
        [(ONE.to_owned(), 1, 401)]
    );
}

/// The vault restarts just when the provider refuses a token. Whether it holds a newer one can't
/// be told, so Claude Code hears that it should ask again, and not that the sign-in is over.
#[tokio::test]
async fn a_refused_token_while_the_vault_is_away_is_asked_for_again() {
    let rig = rig().await;
    rig.vault.away_after_report.store(true, Ordering::SeqCst);
    let replies = &rig.provider.replies;
    replies.lock().unwrap().push_back(unauthorized_reply());
    let answer = rig.send_captured(&main_requests()[0], |_| {}).await;
    assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(rig.received(), 1);
    // The refused attempt reached the provider, so it has its billing row.
    let billed = rig.sessions.billing_reports();
    assert_eq!(billed.len(), 1, "{billed:?}");
}

#[tokio::test]
async fn a_permission_refusal_is_passed_on_without_reporting_the_token() {
    let rig = rig().await;
    rig.provider.replies.lock().unwrap().push_back(Reply {
        status: 403,
        headers: vec![("content-type", "application/json".to_owned())],
        body: br#"{"type":"error","error":{"type":"permission_error","message":"not allowed"}}"#
            .to_vec(),
    });
    let answer = rig.send_captured(&main_requests()[0], |_| {}).await;
    assert_eq!(answer.status, StatusCode::FORBIDDEN);
    assert_eq!(rig.received(), 1);
    assert!(rig.vault.failures.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_history_the_provider_would_refuse_is_refused_before_an_account_is_used() {
    let rig = rig().await;
    let captured = &main_requests()[1];
    let mut body: Value = serde_json::from_str(&captured.body).unwrap();
    // Drop the tool results, leaving the tool calls before them unanswered.
    body["messages"]
        .as_array_mut()
        .unwrap()
        .retain(|message| !message.to_string().contains("tool_result"));
    let headers: Vec<(String, String)> = captured
        .headers
        .iter()
        .filter(|(name, _)| !matches!(name.as_str(), "host" | "content-length" | "connection"))
        .map(|(name, value)| {
            let value = if name == "x-api-key" {
                rig.secret.expose().to_owned()
            } else {
                value.clone()
            };
            (name.clone(), value)
        })
        .collect();
    let answer = rig
        .send(
            Method::POST,
            &captured.path,
            &headers,
            body.to_string().as_bytes(),
        )
        .await;
    assert_eq!(answer.status, StatusCode::BAD_REQUEST);
    assert!(String::from_utf8_lossy(&answer.body).contains("does not answer"));
    assert_eq!(rig.received(), 0);
    assert!(rig.sessions.calls.lock().unwrap().is_empty());
    assert!(rig.vault.reads.lock().unwrap().is_empty());
}

#[test]
fn launch_secrets_are_random_and_match_only_themselves() {
    let (a, b) = (LaunchSecret::generate(), LaunchSecret::generate());
    assert_ne!(a.expose(), b.expose());
    assert!(a.matches(a.expose().as_bytes()));
    assert!(!a.matches(b.expose().as_bytes()));
    assert!(!a.matches(&a.expose().as_bytes()[1..]));
    assert!(!format!("{a:?}").contains(a.expose()));
}

/// The plan generation a request was rendered from counts as the session's newest step only
/// once the request is handed to the provider. A request refused before that, here because
/// routing named a credential the vault doesn't hold, leaves no step behind.
#[tokio::test]
async fn routed_limits_are_applied_after_claude_code_picks_the_account() {
    let rig = rig().await;
    let captured = &main_requests()[0];
    let value: Value = serde_json::from_str(&captured.body).unwrap();
    let plan_text = value["system"][2]["text"].as_str().unwrap().to_owned();
    *rig.sessions.rendering.lock().unwrap() = Some(Rendering {
        plan_text: plan_text.clone(),
        plan_text_from: "the test",
        claude_version: None,
        system: plan_text,
        tools: Vec::new(),
        notes: Vec::new(),
        sends: Vec::new(),
        answers: Vec::new(),
        max_tokens: Some(72_000),
        generation: Some(7),
        effort_keeps_cache: false,
        media_limits: None,
        cache_ttl: None,
        account: None,
    });
    *rig.sessions.exact_output_limit.lock().unwrap() = Some(41_000);
    let answer = rig.send_captured(captured, |_| {}).await;
    assert_eq!(
        answer.status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&answer.body)
    );
    let received = rig.provider.received.lock().unwrap();
    let actual: Value = serde_json::from_slice(&received[0].body).unwrap();
    let expected: Value = serde_json::from_str(&model_view(&captured.body)).unwrap();
    assert_eq!(actual["max_tokens"], 41_000);
    assert_eq!(actual["messages"], expected["messages"]);
    assert_eq!(actual["system"], expected["system"]);
}

#[tokio::test]
async fn a_request_refused_before_it_is_sent_is_not_recorded_as_forwarded() {
    let rig = rig().await;
    let captured = &main_requests()[0];
    let value: Value = serde_json::from_str(&captured.body).unwrap();
    let plan_text = value["system"][2]["text"].as_str().unwrap().to_owned();
    *rig.sessions.rendering.lock().unwrap() = Some(Rendering {
        plan_text: plan_text.clone(),
        plan_text_from: "the test",
        claude_version: None,
        system: plan_text,
        tools: Vec::new(),
        notes: Vec::new(),
        sends: Vec::new(),
        answers: Vec::new(),
        max_tokens: None,
        generation: Some(7),
        effort_keeps_cache: false,
        media_limits: None,
        cache_ttl: None,
        account: None,
    });
    rig.sessions
        .answer([chosen("acct-gone", "credential-gone")]);
    let refused = rig.send_captured(captured, |_| {}).await;
    assert_ne!(refused.status, StatusCode::OK);
    assert_eq!(rig.received(), 0);
    assert!(rig.sessions.forwarded.lock().unwrap().is_empty());
    rig.sessions.answer([chosen("acct-1", ONE)]);
    assert_eq!(
        rig.send_captured(captured, |_| {}).await.status,
        StatusCode::OK
    );
    assert_eq!(*rig.sessions.forwarded.lock().unwrap(), [7]);
}

/// The vault rewrites a Claude login's account id from `<account>` to
/// `<account>:<organization>` in place, and its listing, its token reads and routing's
/// choice each see the rewrite at their own moment. Until they agree, a request still goes
/// out on the login routing chose. A different organization is a different account.
#[tokio::test]
async fn a_claude_account_id_gaining_its_organization_names_the_same_login() {
    for (listed, read, routed, served) in [
        ("acct-1", None, "acct-1:org-9", true),
        ("acct-1:org-9", None, "acct-1", true),
        ("acct-1", Some("acct-1:org-9"), "acct-1", true),
        ("acct-1:org-9", Some("acct-1"), "acct-1:org-9", true),
        ("acct-1:org-8", None, "acct-1:org-9", false),
        ("acct-1", Some("acct-1:org-8"), "acct-1:org-9", false),
        ("acct-1", Some("acct-10"), "acct-1", false),
    ] {
        let mut vault = FakeVault::new();
        *vault.rows.get_mut().unwrap() = vec![row(TWO, "acct-2", true), row(ONE, listed, true)];
        *vault.read_account.lock().unwrap() = read.map(str::to_owned);
        let rig = rig_with_vault(vault).await;
        rig.sessions.answer([chosen(routed, ONE)]);
        let status = rig.send_captured(&main_requests()[0], |_| {}).await.status;
        assert_eq!(
            status == StatusCode::OK,
            served,
            "listed {listed}, read {read:?}, routed {routed}: {status}"
        );
        assert_eq!(rig.received(), usize::from(served));
    }
}

/// A person whose account is empty signs in to another one and sends at once. Routing knows
/// the new account before the kept listing does.
#[tokio::test]
async fn an_account_signed_in_to_after_the_listing_was_read_is_used_at_once() {
    let mut vault = FakeVault::new();
    vault.rows.get_mut().unwrap().retain(|row| row.id != TWO);
    let rig = rig_with_vault(vault).await;
    let send = async |routed| {
        rig.sessions.answer([routed]);
        rig.send_captured(&main_requests()[0], |_| {}).await.status
    };
    assert_eq!(send(chosen("acct-1", ONE)).await, StatusCode::OK);
    assert_eq!(rig.vault.listings.load(Ordering::SeqCst), 1);

    let short_lived = "oauth:anthropic:four";
    let added = [row(TWO, "acct-2", true), row(short_lived, "acct-4", true)];
    rig.vault.rows.lock().unwrap().extend(added);
    assert_eq!(send(chosen("acct-2", TWO)).await, StatusCode::OK);
    assert_eq!(rig.vault.listings.load(Ordering::SeqCst), 2);

    assert!(rig.sessions.lost_logins.lock().unwrap().is_empty());
    let unknown = send(chosen("acct-3", "oauth:anthropic:three")).await;
    assert_eq!(unknown, StatusCode::BAD_REQUEST);
    // Removed since: the kept listing still has it, and only its read says so.
    {
        let mut rows = rig.vault.rows.lock().unwrap();
        rows.retain(|row| row.id != short_lived);
    }
    let removed = send(chosen("acct-4", short_lived)).await;
    assert_eq!(removed, StatusCode::BAD_REQUEST);
    assert_eq!(rig.received(), 2);
    let lost = rig.sessions.lost_logins.lock().unwrap();
    let lost: Vec<_> = lost.iter().map(|(_, lost)| *lost).collect();
    assert_eq!(lost, [LostLogin::Removed; 2]);
}

/// The provider read the whole request and closed the connection. What it did with it isn't
/// known, and the billing row says so instead of leaving the attempt out.
#[tokio::test]
async fn a_request_the_provider_never_answered_is_billed_with_unknown_counts() {
    let rig = rig().await;
    rig.provider.closes.store(true, Ordering::SeqCst);
    let answer = rig.send_captured(&main_requests()[0], |_| {}).await;
    assert_eq!(answer.status, StatusCode::BAD_GATEWAY);
    assert_eq!(rig.received(), 1);
    let billed = eventually(|| rig.sessions.billing_reports().pop()).await;
    assert_eq!(billed["outcome"], "failed", "{billed}");
    assert_eq!(billed["usage"], json!({}), "{billed}");
    assert!(billed.get("status").is_none(), "{billed}");
}

/// A person stops the chat before the provider begins to answer, so Claude Code closes its
/// connection. The provider has the request all the same.
#[tokio::test]
async fn a_request_given_up_before_its_answer_is_billed_with_paid_credits_and_unknown_counts() {
    let rig = rig().await;
    let mut choice = login("acct-1", ONE);
    choice.paid_credits = true;
    rig.sessions.answer([Admission::Chosen(choice)]);
    *rig.provider.headers_held.lock().unwrap() = Some(Arc::default());
    let requests = main_requests();
    {
        let sending = rig.send_captured(&requests[0], |_| {});
        let arrived = eventually(|| (rig.received() == 1).then_some(()));
        tokio::select! {
            _ = sending => panic!("the provider holds its answer back"),
            () = arrived => {}
        }
    }
    let billed = eventually(|| rig.sessions.billing_reports().pop()).await;
    assert_eq!(billed["outcome"], "failed", "{billed}");
    assert_eq!(billed["paid_credits"], true);
    assert_eq!(billed["usage"], json!({}), "{billed}");
    assert!(billed.get("status").is_none(), "{billed}");
}

/// Set `sessions` up to compact the captured request `captured`: rendered from the plan
/// text it carries, every message known to the session's history (each block its own
/// part, a call by its id, a result no part), and a plan keeping every entry as it is.
fn compacting(sessions: &Sessions, captured: &Captured) {
    let value: Value = serde_json::from_str(&captured.body).unwrap();
    let plan_text = value["system"][2]["text"].as_str().unwrap().to_owned();
    *sessions.rendering.lock().unwrap() = Some(Rendering {
        plan_text: plan_text.clone(),
        plan_text_from: "the test",
        claude_version: None,
        system: plan_text,
        tools: Vec::new(),
        notes: Vec::new(),
        sends: Vec::new(),
        answers: Vec::new(),
        max_tokens: None,
        generation: None,
        effort_keeps_cache: false,
        media_limits: None,
        cache_ttl: None,
        account: None,
    });
    let mut items = Vec::new();
    let mut known = sessions.known.lock().unwrap();
    for (at, message) in value["messages"].as_array().unwrap().iter().enumerate() {
        let mid = format!("m{at}");
        let blocks = match &message["content"] {
            Value::Array(blocks) => blocks.clone(),
            _ => vec![message["content"].clone()],
        };
        let parts = blocks
            .iter()
            .enumerate()
            .map(|(index, block)| match block["type"].as_str() {
                Some("tool_result") => None,
                Some("tool_use") => block["id"].as_str().map(str::to_owned),
                _ => Some(index.to_string()),
            })
            .collect();
        known
            .entry(crate::claude_code::journal::message_hash(message))
            .or_default()
            .push(KnownMessage {
                mid: mid.clone(),
                ordinal: at as u64 + 1,
                parts,
            });
        items.push(json!({"item": "entry", "mid": mid, "ordinal": at + 1, "parts": []}));
    }
    *sessions.step.lock().unwrap() = Some(Ok(crate::neutral::plan::HostPlan {
        items: serde_json::from_value(Value::Array(items)).unwrap(),
        drop: Default::default(),
        through: Some(format!(
            "m{}",
            value["messages"].as_array().unwrap().len() - 1
        )),
        last_tag: 0,
        signs_above: None,
    }));
}

/// A request rendered from the session's compaction view goes out with Claude Code's
/// `system` blocks, billing header included, and its tool list's markers as Claude Code
/// wrote them, and with the gateway's own two markers on its messages: at the end of the
/// part before the newest run's prompt, and on the newest message. Every other byte of
/// its messages is what Claude Code sends for them.
#[tokio::test]
async fn a_compacted_request_keeps_claude_codes_system_and_tools_and_carries_the_gateways_message_markers(
) {
    let rig = rig().await;
    let captured = &main_requests()[3];
    compacting(&rig.sessions, captured);
    let answer = rig.send_captured(captured, |_| {}).await;
    assert_eq!(
        answer.status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&answer.body)
    );
    let sent: Value =
        serde_json::from_slice(&rig.provider.received.lock().unwrap()[0].body).unwrap();
    let written: Value = serde_json::from_str(&model_view(&captured.body)).unwrap();
    assert_eq!(sent["system"], written["system"]);
    assert!(sent["system"][0]["text"]
        .as_str()
        .unwrap()
        .starts_with("x-anthropic-billing-header: cc_version=2.1.318."));
    assert_eq!(sent["tools"], written["tools"]);
    let served = |body: &Value| -> Vec<Value> {
        body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(crate::claude_code::journal::served_form)
            .collect()
    };
    assert_eq!(served(&sent), served(&written));
    let mut marked = Vec::new();
    for (at, message) in sent["messages"].as_array().unwrap().iter().enumerate() {
        for (index, block) in message["content"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
        {
            if block.get("cache_control").is_some() {
                marked.push((at, index));
            }
        }
    }
    // Message 5 is the answer before the newest run's prompt (message 6), and message 10
    // the request's last.
    assert_eq!(marked, [(5, 0), (10, 0)]);
    assert!(rig.sessions.refused_steps.lock().unwrap().is_empty());
}

fn media_limits(sessions: &Sessions, limits: Value) {
    sessions
        .rendering
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .media_limits = Some(Box::new(limits));
}

/// A request under every media limit the runner states goes out as it is, asking the
/// runner nothing about its media.
#[tokio::test]
async fn a_request_under_its_media_limits_forwards_the_same_bytes_without_a_media_ask() {
    let captured = &main_requests()[3];
    let baseline = rig().await;
    compacting(&baseline.sessions, captured);
    let with_limits = rig().await;
    compacting(&with_limits.sessions, captured);
    media_limits(
        &with_limits.sessions,
        json!({"count": {"max": 600}, "request_bytes": 128_000_000}),
    );

    let original = baseline.send_captured(captured, |_| {}).await;
    let answer = with_limits.send_captured(captured, |_| {}).await;
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(answer.status, original.status);
    assert_eq!(answer.body, original.body);
    assert_eq!(baseline.received(), 1);
    assert_eq!(with_limits.received(), 1);
    assert_eq!(
        with_limits.provider.received.lock().unwrap()[0].body,
        baseline.provider.received.lock().unwrap()[0].body
    );
    assert!(with_limits.sessions.media_asks.lock().unwrap().is_empty());
    assert!(with_limits
        .sessions
        .media_refusals
        .lock()
        .unwrap()
        .is_empty());
}

/// A request over a stated limit rides once: the view the runner applied has it rendered
/// again, on the account already chosen for it. Still over, it asks for the runner's last
/// resort; one the last resort can't help is refused, never forwarded, and its run ends
/// with the limit it breaks.
#[tokio::test]
async fn a_request_over_its_media_limits_rides_once_then_is_refused_with_its_limit() {
    let rig = rig().await;
    let captured = &main_requests()[3];
    compacting(&rig.sessions, captured);
    media_limits(&rig.sessions, json!({"request_bytes": 10}));
    rig.sessions.media_answers.lock().unwrap().extend([
        json!({"media_outcome": "view", "view_version": 2}),
        json!({"media_outcome": "refused", "refused": "media_too_large"}),
    ]);
    let answer = rig.send_captured(captured, |_| {}).await;
    assert_eq!(answer.status, StatusCode::BAD_REQUEST);
    assert!(String::from_utf8_lossy(&answer.body).contains("media_too_large"));
    assert_eq!(rig.received(), 0);
    let asks = rig.sessions.media_asks.lock().unwrap().clone();
    assert_eq!(asks.len(), 2);
    assert_eq!(asks[0]["media_over"][0]["limit"], "request_bytes");
    assert_eq!(asks[0].get("phase"), None);
    assert_eq!(asks[1]["phase"], "fallback");
    assert_eq!(asks[1]["request_bytes"], asks[1]["media_over"][0]["actual"]);
    assert_eq!(
        *rig.sessions.media_refusals.lock().unwrap(),
        ["request_bytes"]
    );
    // Rendered twice from the view, on one account choice.
    assert_eq!(rig.sessions.step_accounts.lock().unwrap().len(), 2);
    assert_eq!(rig.sessions.calls("account_for").len(), 1);
}

/// A compacted session's first prompt may quote a compaction marker. In a session where
/// Claude Code never wrote a boundary, that is the person's text and goes out as it is;
/// once the file holds a boundary, a first message shaped like a marker that isn't the
/// exact one refuses the step.
#[tokio::test]
async fn a_quoted_marker_in_a_first_prompt_is_the_persons_text_before_any_boundary() {
    let source = &main_requests()[3];
    let mut body: Value = serde_json::from_str(&source.body).unwrap();
    let first = &mut body["messages"][0];
    if let Value::String(text) = &first["content"] {
        first["content"] = json!([{"type": "text", "text": text}]);
    }
    first["content"].as_array_mut().unwrap().insert(
        0,
        json!({"type": "text", "text": "<thalamus-marker id=\"example\" checkpoint=\"1\"/> is what a marker looks like."}),
    );
    let captured = Captured {
        kind: source.kind.clone(),
        path: source.path.clone(),
        headers: source.headers.clone(),
        body: body.to_string(),
    };
    for boundary in [false, true] {
        let rig = rig().await;
        rig.sessions
            .no_boundary
            .store(!boundary, std::sync::atomic::Ordering::SeqCst);
        compacting(&rig.sessions, &captured);
        let answer = rig.send_captured(&captured, |_| {}).await;
        let expected = if boundary {
            StatusCode::BAD_REQUEST
        } else {
            StatusCode::OK
        };
        assert_eq!(
            answer.status,
            expected,
            "boundary {boundary}: {}",
            String::from_utf8_lossy(&answer.body)
        );
        assert_eq!(rig.received(), usize::from(!boundary));
    }
}

/// A compacted session's step is told the account its request goes out on, chosen before
/// the step, so an account change can ride before the request loses its cache. A session
/// that doesn't compact asks for none before it is rendered.
#[tokio::test]
async fn a_compacted_requests_step_knows_the_account_it_goes_out_on() {
    let rig = rig().await;
    let captured = &main_requests()[3];
    compacting(&rig.sessions, captured);
    let answer = rig.send_captured(captured, |_| {}).await;
    assert_eq!(answer.status, StatusCode::OK);
    let stepped = rig.sessions.step_accounts.lock().unwrap().clone();
    assert_eq!(stepped.len(), 1, "{stepped:?}");
    let account = stepped[0].as_deref().expect("the step names the account");
    assert!(
        rig.vault
            .rows
            .lock()
            .unwrap()
            .iter()
            .any(|row| row.account_id.as_deref() == Some(account)),
        "{account} isn't one of the vault's accounts"
    );
}

/// A later request whose new view keeps no cached history asks the module to apply the
/// session's pending plan change; when one applies, the request goes out once, planned
/// and rendered under the new surface. A step without a history change asks nothing.
#[tokio::test]
async fn a_riding_step_applies_the_pending_plan_and_goes_out_under_it() {
    let captured = &main_requests()[3];
    for riding in [false, true] {
        let rig = rig().await;
        compacting(&rig.sessions, captured);
        let before = rig.sessions.rendering.lock().unwrap().clone().unwrap();
        let after = Rendering {
            system: "the system text of the applied plan".into(),
            generation: Some(before.generation.unwrap_or(0) + 1),
            ..before.clone()
        };
        if riding {
            *rig.sessions.step_history.lock().unwrap() =
                Some(crate::neutral::session::HistoryChange {
                    from_first: true,
                    items_after: 3,
                    first_ordinal: Some(0),
                });
        }
        *rig.sessions.mid_run_surface.lock().unwrap() = Some(after.clone());
        let answer = rig.send_captured(captured, |_| {}).await;
        assert_eq!(answer.status, StatusCode::OK);
        assert_eq!(rig.received(), 1);
        let sent =
            String::from_utf8_lossy(&rig.provider.received.lock().unwrap()[0].body).into_owned();
        let asks = rig.sessions.mid_run_asks.lock().unwrap().clone();
        if riding {
            assert_eq!(asks.len(), 1, "{asks:?}");
            assert!(asks[0].0.as_ref().is_some_and(|history| history.from_first));
            assert!(!asks[0].2.is_empty(), "the newest message is named");
            assert!(sent.contains("the system text of the applied plan"));
            assert_eq!(
                *rig.sessions.forwarded.lock().unwrap(),
                [after.generation.unwrap()]
            );
            // Planned and stepped again under the applied surface.
            assert_eq!(rig.sessions.step_accounts.lock().unwrap().len(), 2);
        } else {
            assert!(asks.is_empty(), "{asks:?}");
            assert!(!sent.contains("the system text of the applied plan"));
            assert_eq!(rig.sessions.step_accounts.lock().unwrap().len(), 1);
        }
    }
}

/// A compaction step that is refused, by the runner or by the gateway, is answered at
/// once with an invalid-request error naming the refusal, which Claude Code doesn't
/// retry; nothing reaches the provider. A refusal the gateway makes itself is told to the
/// module, which ends the run with its code.
#[tokio::test]
async fn a_refused_compaction_step_is_answered_with_an_error_claude_code_doesnt_retry() {
    let rig = rig().await;
    let captured = &main_requests()[0];
    compacting(&rig.sessions, captured);
    *rig.sessions.step.lock().unwrap() = Some(Err("compaction_unavailable".to_owned()));
    let answer = rig.send_captured(captured, |_| {}).await;
    assert_eq!(answer.status, StatusCode::BAD_REQUEST);
    assert_eq!(answer.headers["x-should-retry"], "false");
    let error: Value = serde_json::from_slice(&answer.body).unwrap();
    assert_eq!(error["error"]["type"], "invalid_request_error");
    let message = error["error"]["message"].as_str().unwrap();
    assert!(
        message.contains("refused (compaction_unavailable)"),
        "{message}"
    );
    assert!(rig.sessions.refused_steps.lock().unwrap().is_empty());

    // A message the session's history never learns of.
    rig.sessions.known.lock().unwrap().clear();
    let started = Instant::now();
    let answer = rig.send_captured(captured, |_| {}).await;
    assert!(started.elapsed() >= NEWEST_WAIT);
    assert_eq!(answer.status, StatusCode::BAD_REQUEST);
    assert_eq!(answer.headers["x-should-retry"], "false");
    let error: Value = serde_json::from_slice(&answer.body).unwrap();
    let message = error["error"]["message"].as_str().unwrap();
    assert!(message.contains("isn't in the session file"), "{message}");
    let refused = rig.sessions.refused_steps.lock().unwrap().clone();
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].0, COMPACTION_UNAVAILABLE);
    assert_eq!(rig.received(), 0);
    assert!(rig.vault.reads.lock().unwrap().is_empty());
}

/// A step the gateway refused because one of its messages wasn't in the session file yet
/// is not its run's last attempt: Claude Code sends the request again, and once the
/// message is there the resend goes out. Only the resend tells the module that a step of
/// the run went out, which keeps the run from ending with the earlier refusal.
#[tokio::test]
async fn a_resend_after_a_refused_compaction_step_goes_out_and_tells_the_module() {
    let rig = rig().await;
    let captured = &main_requests()[3];
    compacting(&rig.sessions, captured);
    let value: Value = serde_json::from_str(&captured.body).unwrap();
    let first = crate::claude_code::journal::message_hash(&value["messages"][0]);
    // The session file doesn't hold the request's first message yet.
    let held = rig.sessions.known.lock().unwrap().remove(&first).unwrap();
    let answer = rig.send_captured(captured, |_| {}).await;
    assert_eq!(answer.status, StatusCode::BAD_REQUEST);
    let refused = rig.sessions.refused_steps.lock().unwrap().clone();
    assert_eq!(refused.len(), 1, "{refused:?}");
    assert_eq!(refused[0].0, COMPACTION_UNAVAILABLE);
    assert!(
        refused[0].1.starts_with("message 1 of the request"),
        "{refused:?}"
    );
    assert_eq!(rig.received(), 0);
    assert!(rig.sessions.step_forwards.lock().unwrap().is_empty());

    // The message lands, and Claude Code sends the same request again.
    rig.sessions.known.lock().unwrap().insert(first, held);
    let answer = rig.send_captured(captured, |_| {}).await;
    assert_eq!(
        answer.status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&answer.body)
    );
    assert_eq!(rig.received(), 1);
    assert_eq!(rig.sessions.refused_steps.lock().unwrap().len(), 1);
    let run = rig.sessions.run.load(Ordering::SeqCst).to_string();
    assert_eq!(*rig.sessions.step_forwards.lock().unwrap(), [Some(run)]);
}

/// The pass-through mode, which sends Claude Code's own credential upstream instead of
/// one from the vault, is compiled only into a build with the `test-support` feature: the
/// one declaration of its module carries that feature's `cfg`. Nothing else can name the
/// module's items in a build without the feature, since a default build (which the gate
/// compiles) would fail to.
#[test]
fn the_pass_through_mode_is_built_only_with_test_support() {
    let lines: Vec<&str> = include_str!("mod.rs").lines().map(str::trim).collect();
    let declared: Vec<usize> = lines
        .iter()
        .enumerate()
        .filter(|(_, line)| line.ends_with("mod pass_through;"))
        .map(|(at, _)| at)
        .collect();
    assert_eq!(declared.len(), 1, "one declaration of the module");
    assert_eq!(lines[declared[0]], "mod pass_through;", "a private module");
    assert_eq!(
        lines[declared[0] - 1],
        "#[cfg(feature = \"test-support\")]",
        "the module is built only with test-support"
    );
}

mod catalog_trust;
mod fork;
#[cfg(feature = "test-support")]
mod pass_through;
/// What one part of a measured compaction step cost: the process's CPU time over it and the
/// wall time it took, both in microseconds, and the minor page faults the process took
/// meanwhile.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Spent {
    pub cpu_us: u64,
    pub wall_us: u64,
    pub minor_faults: u64,
}

/// The process counters a measurement reads around each part: its CPU time in microseconds,
/// and its minor page faults so far.
pub(crate) struct Clocks<'a> {
    pub cpu_us: &'a dyn Fn() -> u64,
    pub minor_faults: &'a dyn Fn() -> u64,
}

/// Measures one part of a step. The page faults are read outside the CPU clock's readings,
/// so reading them costs the part nothing.
struct Meter<'a> {
    clocks: &'a Clocks<'a>,
    faults_at: u64,
    cpu_at: u64,
    wall_at: Instant,
}

impl<'a> Meter<'a> {
    fn start(clocks: &'a Clocks<'a>) -> Self {
        let faults_at = (clocks.minor_faults)();
        Self {
            clocks,
            faults_at,
            cpu_at: (clocks.cpu_us)(),
            wall_at: Instant::now(),
        }
    }

    fn stop(self) -> Spent {
        let cpu_us = (self.clocks.cpu_us)().saturating_sub(self.cpu_at);
        let wall_us = u64::try_from(self.wall_at.elapsed().as_micros()).unwrap_or(u64::MAX);
        Spent {
            cpu_us,
            wall_us,
            minor_faults: (self.clocks.minor_faults)().saturating_sub(self.faults_at),
        }
    }
}

/// The parts [`measured_compaction_step`] times, in the order they run.
pub(crate) const STEP_PARTS: [&str; 8] = [
    // Claude Code's marker taken out of the first message, and the messages it dropped put
    // back from the session file (`GatewaySessions::marker_messages`).
    "marker_restore",
    // Claude Code's content hash of every message of the request.
    "message_hashes",
    // The entry each message is, found by its hash (`GatewaySessions::known_messages`).
    "known_messages",
    // The request with its messages put back, the plan's tool names and the messages walked.
    "request_prepare",
    // The runner's compaction step: the render plan (`GatewaySessions::compaction_step`).
    "compaction_step",
    // The plan rendered over the messages (`anthropic::render_anthropic`, then the notes,
    // here none).
    "render_anthropic",
    // The gateway's own cache markers (`anthropic::cache_markers`).
    "cache_markers",
    // The rendered messages written back into the request.
    "splice",
];

/// A compaction step measured part by part ([`STEP_PARTS`]), the number of messages the
/// request carried once the marker's messages were put back, and the body it rendered.
pub(crate) struct MeasuredStep {
    pub parts: Vec<(&'static str, Spent)>,
    pub messages: usize,
    pub body: Vec<u8>,
}

/// Where a request body's `messages` array is, and its items' bytes.
fn split_messages(body: &[u8]) -> Result<(scan::Span, Vec<Vec<u8>>), String> {
    let walk = |scan::Malformed(at)| format!("the request body could not be walked at byte {at}");
    let top = scan::object(body, &scan::root(body).map_err(walk)?).map_err(walk)?;
    let messages = scan::member(&top, "messages")
        .filter(|messages| scan::is_array(body, &messages.value))
        .ok_or("the request has no messages")?;
    let items = scan::array(body, &messages.value).map_err(walk)?;
    Ok((
        messages.value.clone(),
        items.into_iter().map(|item| body[item].to_vec()).collect(),
    ))
}

/// `body` with `messages` as its `messages` array, at `span`.
fn splice_messages(
    body: &[u8],
    span: &scan::Span,
    messages: &[Vec<u8>],
) -> Result<Vec<u8>, String> {
    let mut array = b"[".to_vec();
    array.extend(messages.join(&b","[..]));
    array.push(b']');
    let mut edits = scan::Edits::default();
    edits.replace(span.clone(), array);
    edits
        .apply(body)
        .map_err(|scan::Malformed(at)| format!("the request body could not be walked at byte {at}"))
}

/// The request body of the first main-thread request Claude Code 2.1.318 sent in the
/// capture: its system blocks, tools and settings, for a measurement that replaces its
/// messages.
pub(crate) fn captured_main_request() -> Value {
    serde_json::from_str(&main_requests()[0].body).unwrap()
}

/// The compaction step the gateway takes for `body`, a main-thread request as Claude Code
/// sent it, on a session whose plan names a compaction provider, with no plan notes or turn
/// notes: `compaction::messages` taken one part at a time, in its order and with its calls,
/// so each part's cost is measured alone, read from `clocks`. Unlike `compaction::messages`, it asks the session's history once rather
/// than waiting for messages it doesn't hold yet, and a step it can't render is an `Err`
/// rather than a refusal recorded against the run. [`compaction_step_body`] renders the
/// same request through `compaction::messages` itself, so a measurement can check that the
/// two agree.
pub(crate) async fn measured_compaction_step(
    sessions: &dyn GatewaySessions,
    hosted: &HostedSession,
    body: &[u8],
    clocks: &Clocks<'_>,
) -> Result<MeasuredStep, String> {
    let session = hosted.session_ref.as_str();
    let mut parts = Vec::with_capacity(STEP_PARTS.len());

    let meter = Meter::start(clocks);
    let (span, mut sent) = split_messages(body)?;
    let taken = match sent.first() {
        Some(first) => compaction::taken_marker(first)?,
        None => None,
    };
    if let Some(taken) = taken {
        let mut messages = sessions.marker_messages(session, &taken.marker).await?;
        messages.extend(taken.rest);
        messages.extend(sent.drain(1..));
        sent = messages;
    }
    parts.push(("marker_restore", meter.stop()));

    let meter = Meter::start(clocks);
    let hashes = sent
        .iter()
        .map(|message| {
            serde_json::from_slice(message)
                .map(|message| crate::claude_code::journal::message_hash(&message))
                .map_err(|_| "a message of the request is not JSON".to_owned())
        })
        .collect::<Result<Vec<_>, _>>()?;
    parts.push(("message_hashes", meter.stop()));

    let meter = Meter::start(clocks);
    let known = sessions.known_messages(session, &hashes).await?;
    parts.push(("known_messages", meter.stop()));
    let known = known
        .into_iter()
        .enumerate()
        .map(|(at, known)| {
            known.ok_or_else(|| {
                format!(
                    "message {} of the request ({}) isn't in the session's history",
                    at + 1,
                    hashes[at]
                )
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    let meter = Meter::start(clocks);
    let spliced = splice_messages(body, &span, &sent)?;
    let mut prepared = request::to_model_names(&spliced)?.body;
    if let Some(notes) = &hosted.image_notes {
        prepared = request::strip_image_notes(&prepared, notes)?;
    }
    let (span, items) = split_messages(&prepared)?;
    let messages = items
        .into_iter()
        .map(anthropic::Message::parse)
        .collect::<Result<Vec<_>, _>>()?;
    parts.push(("request_prepare", meter.stop()));

    let meter = Meter::start(clocks);
    let at_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        });
    let super::StepAnswer {
        plan, render_epoch, ..
    } = sessions
        .compaction_step(session, at_ms, render::thinking_mode(body), None)
        .await
        .map_err(|code| format!("the runner refused the step: {code}"))?
        .ok_or("the session's plan names no compaction provider")?;
    parts.push(("compaction_step", meter.stop()));

    let meter = Meter::start(clocks);
    let mut out = anthropic::render_anthropic(&messages, &known, &plan, render_epoch)?;
    anthropic::place_notes(&mut out, &[], &[])?;
    parts.push(("render_anthropic", meter.stop()));

    let meter = Meter::start(clocks);
    let marker = messages
        .iter()
        .flat_map(anthropic::Message::cache_markers)
        .next_back()
        .unwrap_or_else(|| br#"{"type":"ephemeral"}"#.to_vec());
    anthropic::cache_markers(&mut out, anthropic::run_start(&messages), &marker)?;
    parts.push(("cache_markers", meter.stop()));

    let meter = Meter::start(clocks);
    let rendered: Vec<Vec<u8>> = out.into_iter().map(|message| message.bytes).collect();
    let body = splice_messages(&prepared, &span, &rendered)?;
    parts.push(("splice", meter.stop()));

    Ok(MeasuredStep {
        parts,
        messages: sent.len(),
        body,
    })
}

/// The body `compaction::messages` renders for `body`, with no plan notes or turn notes:
/// what [`measured_compaction_step`] must render too. `None` when the session's plan names
/// no compaction provider; `Err` with the refusal's code and reason.
pub(crate) async fn compaction_step_body(
    sessions: &dyn GatewaySessions,
    hosted: &HostedSession,
    body: &[u8],
) -> Result<Option<Vec<u8>>, String> {
    let rendering = render::Rendering {
        plan_text: String::new(),
        plan_text_from: "a step-cost measurement",
        claude_version: None,
        system: String::new(),
        tools: Vec::new(),
        notes: Vec::new(),
        sends: Vec::new(),
        answers: Vec::new(),
        max_tokens: None,
        generation: None,
        effort_keeps_cache: false,
        media_limits: None,
        cache_ttl: None,
        account: None,
    };
    compaction::messages(sessions, hosted, body, &rendering)
        .await
        .map(|compacted| compacted.map(|compacted| compacted.body))
        .map_err(|refused| format!("{}: {}", refused.code, refused.why))
}

async fn stored_charge_basis(plan_tier: Option<&str>) -> Option<String> {
    let mut vault = FakeVault::new();
    for row in vault.rows.get_mut().unwrap() {
        // The selected credential's plan, and another plan on every other record.
        row.plan_tier = if row.id == ONE {
            plan_tier.map(str::to_owned)
        } else {
            Some("max_5x".into())
        };
    }
    let rig = rig_with_vault(vault).await;
    assert_eq!(
        rig.send_captured(&main_requests()[0], |_| {}).await.status,
        StatusCode::OK
    );
    let reports = eventually(|| {
        let reports = rig.sessions.billing_reports();
        (reports.len() == 1).then_some(reports)
    })
    .await;
    assert_eq!(reports[0]["credential_id"], ONE);
    let report = match crate::payer::report::Report::read(&reports[0]) {
        crate::payer::report::Read::Billing(report) => report,
        other => panic!("{other:?}"),
    };
    let dir = tempfile::tempdir().unwrap();
    let payer = crate::payer::Payer::open(dir.path(), None).unwrap();
    let row = crate::payer::report::Row::main(
        &report,
        "claude-code",
        SESSION,
        Some("req_standin_1".into()),
    );
    assert_eq!(payer.insert(&[row]).unwrap(), 1);
    payer
        .store()
        .with_read(|c| c.query_row("SELECT charge_basis FROM payer_record", [], |r| r.get(0)))
        .unwrap()
}

/// A Claude Code main row states no charge basis, whatever plan the chosen vault record
/// names: the Spending Tracker values the call from the vault's record of the login.
#[tokio::test]
async fn a_claude_code_main_row_stores_no_charge_basis() {
    assert_eq!(stored_charge_basis(Some("max_20x")).await, None);
    assert_eq!(stored_charge_basis(None).await, None);
    assert_eq!(stored_charge_basis(Some(" ")).await, None);
}

#[path = "upstream_tests.rs"]
mod upstream_tests;

#[path = "vault_upstream_tests.rs"]
pub(crate) mod vault_upstream_tests;

/// A spending limit a run reached, as the run status samples record one.
fn spend_limit() -> cortexkit_role_budget::SpendLimitReached {
    serde_json::from_value(json!({"card_id": "card-a", "limit": {"limit_nanos": 80000,
        "period": "month", "resets_at_ms": 2000000, "scope": "overall",
        "spent_nanos": 80000}}))
    .unwrap()
}

/// A main-thread step names its run and its messages' digest when it asks for an account,
/// and is checked against the spending limits on the lease that sends it. The step's token
/// goes on its billing report; the run ID travels separately on the internal callback.
#[tokio::test]
async fn a_step_the_spending_limits_allow_goes_out_with_its_token_on_the_billing_report() {
    use crate::claude_code::spend_gate::{messages_digest, Answer};
    let rig = rig().await;
    let main = &main_requests()[0];
    let digest = messages_digest(&serde_json::from_str::<Value>(&main.body).unwrap()["messages"]);
    rig.sessions.answer([chosen("acct-1", ONE)]);
    rig.sessions
        .spend_answers
        .lock()
        .unwrap()
        .push_back(Answer::Forward {
            step_token: Some("tok-1".into()),
        });
    assert_eq!(rig.send_captured(main, |_| {}).await.status, StatusCode::OK);
    assert_eq!(rig.received(), 1);
    let run = rig.sessions.run.load(Ordering::SeqCst).to_string();
    assert_eq!(
        *rig.sessions.main_steps.lock().unwrap(),
        [(run.clone(), digest.clone())]
    );
    assert_eq!(
        *rig.sessions.spend_checks.lock().unwrap(),
        [(run.clone(), digest, Some(ONE.to_owned()))]
    );
    let billed = eventually(|| rig.sessions.billing_reports().pop()).await;
    assert_eq!(billed["step_token"], "tok-1", "{billed}");
    assert_eq!(*rig.sessions.billed_runs.lock().unwrap(), [Some(run)]);
    assert!(billed.get("run_id").is_none());
    assert!(rig.sessions.spend_pauses.lock().unwrap().is_empty());
}

#[tokio::test]
async fn spending_key_claude_loads_the_new_credential_for_the_held_step() {
    use crate::claude_code::spend_gate::Answer;
    use crate::runner::spend_check::SwitchedKey;
    let rig = rig().await;
    rig.sessions.answer([chosen("acct-1", ONE)]);
    rig.sessions
        .spend_answers
        .lock()
        .unwrap()
        .push_back(Answer::Switched {
            step_token: Some("checked-on-two".into()),
            selection: SwitchedKey {
                choice: login("acct-2", TWO),
                admission_id: "admission-two".into(),
            },
        });
    assert_eq!(
        rig.send_captured(&main_requests()[0], |_| {}).await.status,
        StatusCode::OK
    );
    assert_eq!(rig.received(), 1);
    assert_eq!(
        rig.sessions.spend_checks.lock().unwrap()[0].2.as_deref(),
        Some(ONE)
    );
    let billed = eventually(|| rig.sessions.billing_reports().pop()).await;
    assert_eq!(billed["credential_id"], TWO);
    assert_eq!(billed["step_token"], "checked-on-two");
    assert!(rig.sessions.after_limit.lock().unwrap().is_empty());
}

/// A request that lands a queued send starts that send's run while it is rendered. Its
/// account question and spend check name the run it belongs to, not the one that was
/// current when it arrived, which has ended.
#[tokio::test]
async fn a_request_that_starts_a_queued_run_is_checked_under_that_run() {
    let rig = rig().await;
    let main = &main_requests()[0];
    rig.sessions.answer([chosen("acct-1", ONE)]);
    let arrived = rig.sessions.run.load(Ordering::SeqCst);
    let started = arrived + 1;
    *rig.sessions.run_after_render.lock().unwrap() = Some(started);
    assert_eq!(rig.send_captured(main, |_| {}).await.status, StatusCode::OK);
    assert_eq!(rig.received(), 1);
    let runs = |checks: &[(String, String)]| -> Vec<String> {
        checks.iter().map(|(run, _)| run.clone()).collect()
    };
    assert_eq!(
        runs(&rig.sessions.main_steps.lock().unwrap()),
        [started.to_string()]
    );
    let checked: Vec<String> = rig
        .sessions
        .spend_checks
        .lock()
        .unwrap()
        .iter()
        .map(|(run, _, _)| run.clone())
        .collect();
    assert_eq!(checked, [started.to_string()]);
}

/// A step a spending limit pauses, or whose run already ended, is neither sent nor billed,
/// and Claude Code is told not to retry it. A pause also has the host stop the process.
#[tokio::test]
async fn a_step_the_spending_limits_stop_is_neither_sent_nor_billed() {
    use crate::claude_code::spend_gate::Answer;
    for (answer, words, pauses) in [
        (
            Answer::Pause {
                spend_limit: spend_limit(),
            },
            "spend_limit:",
            1,
        ),
        (Answer::Unchecked, "spend_check:", 1),
        (Answer::Stop, "run_ended:", 0),
    ] {
        let rig = rig().await;
        rig.sessions.answer([chosen("acct-1", ONE)]);
        rig.sessions.spend_answers.lock().unwrap().push_back(answer);
        let refused = rig.send_captured(&main_requests()[0], |_| {}).await;
        assert_eq!(refused.status, StatusCode::FORBIDDEN);
        assert!(String::from_utf8_lossy(&refused.body).contains(words));
        assert_eq!(rig.received(), 0);
        assert_eq!(rig.sessions.spend_pauses.lock().unwrap().len(), pauses);
        // Stopped at the last check, on the lease that would have sent it.
        assert!(rig.sessions.spend_checks.lock().unwrap()[0].2.is_some());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(rig.sessions.billing_reports().is_empty());
    }
}

/// A request can wait for its account while a restart begins, and the restart doesn't wait for
/// it. It must not go out afterwards.
#[tokio::test]
async fn a_step_that_waited_into_a_restart_never_goes_out() {
    let rig = rig().await;
    rig.sessions.answer([chosen("acct-1", ONE)]);
    rig.sessions
        .restarts_meanwhile
        .store(true, Ordering::SeqCst);
    let requests = main_requests();
    tokio::select! {
        _ = rig.send_captured(&requests[0], |_| {}) => panic!("the step was answered"),
        () = rig.sessions.held_for_restart.notified() => {}
    }
    assert_eq!(rig.sessions.spend_checks.lock().unwrap().len(), 1);
    assert_eq!(rig.received(), 0);
    assert!(rig.sessions.billing_reports().is_empty());
    assert!(rig.sessions.forwarded.lock().unwrap().is_empty());
}

/// A step that got no account still asks the spending limits, with no lease: a run paused
/// at a limit is answered as paused, not as the account refusal.
#[tokio::test]
async fn a_step_with_no_account_is_answered_as_paused_when_its_run_is() {
    use crate::claude_code::spend_gate::Answer;
    let paused = rig().await;
    paused
        .sessions
        .answer([Admission::Refused("account_limit_exhausted".into())]);
    paused
        .sessions
        .spend_answers
        .lock()
        .unwrap()
        .push_back(Answer::Pause {
            spend_limit: spend_limit(),
        });
    let refused = paused.send_captured(&main_requests()[0], |_| {}).await;
    assert!(String::from_utf8_lossy(&refused.body).contains("spend_limit:"));
    let checks = paused.sessions.spend_checks.lock().unwrap().clone();
    assert_eq!(checks.len(), 1);
    assert_eq!(checks[0].2, None);
    assert_eq!(paused.received(), 0);

    // With no pause stored, the account refusal stands.
    let refused_only = rig().await;
    refused_only
        .sessions
        .answer([Admission::Refused("account_limit_exhausted".into())]);
    let refused = refused_only
        .send_captured(&main_requests()[0], |_| {})
        .await;
    assert!(!String::from_utf8_lossy(&refused.body).contains("spend_limit:"));
    assert_eq!(refused_only.sessions.spend_checks.lock().unwrap().len(), 1);
}
