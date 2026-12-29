//! The gateway's payer rows: one per request it forwarded to the provider, failures
//! included, written once the provider's answer ends (`crate::payer`). A request the
//! gateway holds or refuses never reaches the provider and gets none. One that the provider
//! got and never answered, or that Claude Code gave up before, gets a row whose counts say
//! that they aren't known.
//!
//! The gateway hands each row to the runner as a `billing` report, the shape the auth
//! plugins of the other hosts send, through the routing accessor it already reports
//! routing's answers through. The runner writes it to the payer store from its own store,
//! so a restart loses none. Its `provider_request_id` is Anthropic's `request-id`
//! response header, which Claude Code stores on the reply's entry as `requestId`: the
//! row's `step_ref` exactly, with no matching needed. An upstream that sends no
//! `request-id` leaves that member out, and the runner then names the row by the
//! reply's message id (`provider_response_id`). Everything here runs after the
//! response, on its own task; it never delays or fails the request it reports.
//!
//! A row names the login that paid (`credential_id`, `account_id`) but no charge basis:
//! the Spending Tracker values each call from the vault's own record of that login, so
//! the gateway sends no guess of its own.
use super::{
    credential::Chosen,
    stream::{Completed, Finish, Live, LiveFrame, ResponseOutcome},
    GatewaySessions, HostedSession,
};
use crate::payer::report::names;
use crate::upload::{Progress, Reached};
use hyper::HeaderMap;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

/// The provider the gateway sends to.
pub(super) const PROVIDER: &str = "anthropic";

/// One forwarded request, from the provider's answer until its response ends.
pub(super) struct Attempt {
    sessions: Arc<dyn GatewaySessions>,
    session_ref: String,
    run_id: Option<String>,
    /// The report as far as it is known once the provider answered.
    report: Value,
    /// The provider's message id (`msg_…`), once the response named it.
    message: Mutex<Option<String>>,
    /// The row went to the runner.
    sent: std::sync::atomic::AtomicBool,
}

/// The payer row of one warm the gateway sent on `lease` (`super::warm`), as a whole
/// report once the warm's response was read: a `keep_warm` request, answered with
/// `status` and `headers`. A warm leaves no transcript entry for the row to be joined to,
/// so the row carries the counts the provider reported itself (`usage`, Anthropic's
/// `usage` member), and, when the provider took the warm, the cache it kept alive for
/// `ttl_ms`.
pub(super) fn warm(
    lease: &super::credential::Lease,
    model: &str,
    status: Option<u16>,
    headers: &HeaderMap,
    usage: Option<&Value>,
    ttl_ms: u64,
) -> Value {
    let answered = status.is_some_and(|status| (200..300).contains(&status));
    let mut report = json!({
        names::KIND: names::BILLING,
        names::ATTEMPT_ID: uuid::Uuid::new_v4().to_string(),
        names::REQUEST_KIND: names::KEEP_WARM,
        names::CREDENTIAL_ID: lease.account.credential_id,
        names::ACCOUNT_ID: lease.account.account_id,
        names::PROVIDER: PROVIDER,
        names::MODEL: model,
        names::ATTEMPT: 1,
        names::OUTCOME: if answered { names::COMPLETED } else { names::FAILED },
    });
    if let Some(request_id) = headers
        .get("request-id")
        .and_then(|value| value.to_str().ok())
        .filter(|id| !id.is_empty())
    {
        report[names::PROVIDER_REQUEST_ID] = request_id.into();
    }
    match status {
        Some(status) => report[names::STATUS] = status.into(),
        // It may have cost something, and nobody can say what.
        None => report[names::USAGE] = json!({}),
    }
    if let Some(usage) = usage {
        report[names::USAGE] = counts(usage);
    }
    if answered {
        report[names::CACHE] = json!({"ttl_ms": ttl_ms, "warming": {"on": true}});
    }
    mark(&mut report, &lease.account);
    report
}

fn mark(report: &mut Value, account: &super::credential::Account) {
    if account.paid_credits() {
        report["paid_credits"] = Value::Bool(true);
    }
    if let Some(sign_in) = account
        .routing
        .as_ref()
        .and_then(|choice| choice.plan_sign_in())
    {
        report["sign_in"] = json!(sign_in);
    }
}

/// Anthropic's `usage` member as a billing report's counts.
fn counts(usage: &Value) -> Value {
    let mut counts = serde_json::Map::new();
    for (name, pointer) in [
        (names::INPUT, "/input_tokens"),
        (names::OUTPUT, "/output_tokens"),
        (names::CACHE_READ, "/cache_read_input_tokens"),
        (names::CACHE_WRITE, "/cache_creation_input_tokens"),
        (
            names::CACHE_WRITE_5M,
            "/cache_creation/ephemeral_5m_input_tokens",
        ),
        (
            names::CACHE_WRITE_1H,
            "/cache_creation/ephemeral_1h_input_tokens",
        ),
    ] {
        if let Some(count) = usage.pointer(pointer).and_then(Value::as_u64) {
            counts.insert(name.to_owned(), count.into());
        }
    }
    Value::Object(counts)
}

/// The request `hosted` sent as `model` on the login `chosen` was answered. `run_id`
/// is the admitted run at send time. `step_token` is the spending limits' token, when they gave
/// one. The runner validates the token against a retained placement and writes that
/// placement's `admission_id` on an eligible payer row; `payer.db` does not store the token.
pub(super) fn answered<B>(
    sessions: &Arc<dyn GatewaySessions>,
    hosted: &HostedSession,
    chosen: &Chosen,
    model: &str,
    response: &hyper::Response<B>,
    run_id: Option<&str>,
    step_token: Option<&str>,
) -> Arc<Attempt> {
    let mut attempt = attempt(sessions, hosted, chosen, model, run_id, step_token);
    attempt.report[names::STATUS] = response.status().as_u16().into();
    let request_id = response
        .headers()
        .get("request-id")
        .and_then(|value| value.to_str().ok())
        .filter(|id| !id.is_empty());
    if let Some(request_id) = request_id {
        attempt.report[names::PROVIDER_REQUEST_ID] = request_id.into();
    }
    Arc::new(attempt)
}

/// A request of a session on its way to the provider, from before it is sent until the head of
/// its answer is there. Dropped before that, because the answer never came or Claude Code gave
/// the request up (after a stop, say), it sends the request's row when the provider got at
/// least some of it: the provider may have worked on it, and the counts say that they aren't
/// known.
pub(super) struct Waiting {
    attempt: Attempt,
    progress: Arc<Progress>,
}

impl Waiting {
    pub(super) fn new(
        sessions: &Arc<dyn GatewaySessions>,
        hosted: &HostedSession,
        chosen: &Chosen,
        model: &str,
        run_id: Option<&str>,
        step_token: Option<&str>,
    ) -> Self {
        Self {
            attempt: attempt(sessions, hosted, chosen, model, run_id, step_token),
            progress: Arc::default(),
        }
    }

    pub(super) fn progress(&self) -> Arc<Progress> {
        self.progress.clone()
    }

    /// The answer's head came. The row of what follows is [`answered`]'s.
    pub(super) fn answered(self) {
        self.attempt.forget();
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        if self.progress.reached() != Reached::Nothing {
            self.attempt.send(names::FAILED, Some(Default::default()));
        }
        self.attempt.forget();
    }
}

fn attempt(
    sessions: &Arc<dyn GatewaySessions>,
    hosted: &HostedSession,
    chosen: &Chosen,
    model: &str,
    run_id: Option<&str>,
    step_token: Option<&str>,
) -> Attempt {
    let mut report = json!({
        names::KIND: names::BILLING,
        names::ATTEMPT_ID: uuid::Uuid::new_v4().to_string(),
        // Every request the gateway forwards is a main-thread request
        // (`request::main_thread`): its reply is the session's next transcript entry.
        names::REQUEST_KIND: names::PRIMARY,
        names::CREDENTIAL_ID: chosen.lease.account.credential_id,
        names::ACCOUNT_ID: chosen.lease.account.account_id,
        // Pricing and the transcript join use the catalog provider the call was
        // served as. This host serves Anthropic, not the gateway's own provider id.
        names::PROVIDER: PROVIDER,
        names::MODEL: model,
        names::ATTEMPT: 1,
    });
    mark(&mut report, &chosen.lease.account);
    if let Some(token) = step_token {
        report[names::STEP_TOKEN] = token.into();
    }
    Attempt {
        sessions: sessions.clone(),
        session_ref: hosted.session_ref.clone(),
        run_id: run_id.map(str::to_owned),
        report,
        message: Mutex::default(),
        sent: Default::default(),
    }
}

impl Attempt {
    fn message(&self, message: &str) {
        let mut known = self.message.lock().unwrap_or_else(|p| p.into_inner());
        if known.is_none() && !message.is_empty() {
            *known = Some(message.to_owned());
        }
    }

    /// The response ended with `outcome`: the row goes to the runner.
    fn finished(&self, outcome: &ResponseOutcome) {
        let answered = (200..300).contains(&outcome.status);
        let ended = match (answered, outcome.complete) {
            (true, true) => names::COMPLETED,
            (true, false) => names::CUT,
            (false, _) => names::FAILED,
        };
        if ended == names::CUT {
            if let Some(message) = &outcome.message_id {
                self.message(message);
            }
        }
        self.send(
            ended,
            (ended == names::CUT).then(|| outcome.usage.payer_usage()),
        );
    }

    /// The provider refused the request, and the gateway sends it again on a renewed
    /// token or, after a usage limit, on the account routing names: the refused request's row goes to the runner now.
    pub(super) fn refused(&self) {
        self.send(names::FAILED, None);
    }

    /// No row goes out from here on.
    fn forget(&self) {
        self.sent.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn send(&self, ended: &str, usage: Option<crate::payer::report::Usage>) {
        if self.sent.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        let mut report = self.report.clone();
        report[names::OUTCOME] = ended.into();
        if let Some(usage) = usage {
            report[names::USAGE] = json!(usage);
        }
        if let Some(message) = self
            .message
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        {
            report[names::PROVIDER_RESPONSE_ID] = message.into();
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            tracing::warn!(target: "payer", session = %self.session_ref,
                "a forwarded request's payer row had no runtime to go out on");
            return;
        };
        let (sessions, session_ref, run_id) = (
            self.sessions.clone(),
            self.session_ref.clone(),
            self.run_id.clone(),
        );
        runtime.spawn(async move {
            sessions
                .bill_attempt(&session_ref, report, run_id.as_deref())
                .await;
        });
    }
}

/// A response Claude Code never got (the gateway refused the provider's answer, such as a
/// compressed one it couldn't read): the request reached the provider, so its row goes
/// out, as one that left no transcript entry.
impl Drop for Attempt {
    fn drop(&mut self) {
        self.send(names::FAILED, None);
    }
}

/// `inner`, telling `attempt` how the response ended first.
pub(super) fn on_finish(attempt: Option<Arc<Attempt>>, inner: Finish) -> Finish {
    match attempt {
        None => inner,
        Some(attempt) => Box::new(move |outcome| {
            attempt.finished(&outcome);
            inner(outcome)
        }),
    }
}

/// `inner`, telling `attempt` the response's message id first.
pub(super) fn on_completed(attempt: Option<Arc<Attempt>>, inner: Completed) -> Completed {
    match attempt {
        None => inner,
        Some(attempt) => Box::new(move |message, blocks, usage| {
            attempt.message(message);
            inner(message, blocks, usage)
        }),
    }
}

/// `inner`, telling `attempt` the message id a streamed response starts with first.
pub(super) fn on_live(attempt: Option<Arc<Attempt>>, inner: Live) -> Live {
    match attempt {
        None => inner,
        Some(attempt) => Box::new(move |frame| {
            if let LiveFrame::Started { message } = &frame {
                attempt.message(message);
            }
            inner(frame)
        }),
    }
}
