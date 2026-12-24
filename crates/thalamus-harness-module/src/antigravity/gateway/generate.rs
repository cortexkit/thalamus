use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::Full;
use hyper::header::{CONTENT_TYPE, RETRY_AFTER};
use hyper::{Response, StatusCode};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::super::{prompt_text, resume};
use super::kept::Keeping;
use super::payer::Attempt;
use super::provider_error::{self, Outcome};
use super::services::{AttemptTimes, CREDENTIAL_ROTATED};
use super::{
    request, run_limits, stream, Account, AccountReport, Body, ForwardCall, ModelRequest, Receipt,
    ReceiptRead, Refusal, Registration, RequestClass, State, VaultReport,
};

const PROVIDER: &str = "google";
const PLANE: &str = "antigravity";
/// The code a request held for a person's message is refused with, once the agent's turn is
/// over. The agent doesn't ask again after a 400; normally it closed the request already.
pub(super) const RUN_STEERED: &str = "RUN_STEERED";
/// The code the request after a run's last allowed model step (`stop_when.max_steps`) is
/// refused with, once the agent's turn is over.
const MAX_STEPS_REACHED: &str = "RUN_STEPS_REACHED";
const MAX_TRANSIENT_RETRIES: u8 = 2;
const MAX_RETRY_WAIT: Duration = Duration::from_secs(5);
/// How long this gateway waits before it asks again when a rate limit names no time.
const RETRY_UNNAMED: Duration = Duration::from_secs(1);
/// How long routing is told to leave an account alone whose rate limit names no time, from
/// when the refusal came.
pub(super) const BACKOFF_UNNAMED: Duration = Duration::from_secs(5);
pub(super) const UPSTREAM_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_ERROR_BYTES: usize = 64 * 1024;

pub(super) type Client = hyper_util::client::legacy::Client<HttpConnector, Full<Bytes>>;

pub(super) fn client() -> Client {
    hyper_util::client::legacy::Client::builder(TokioExecutor::new())
        .retry_canceled_requests(false)
        .build_http()
}

#[derive(Default)]
pub(super) struct RunAccount {
    choice: Option<Account>,
    terminal: Option<Refusal>,
    /// The limit that took the run's account away. It stays until a request is served: the
    /// agent can give up on a held request and send it again.
    limit: Option<Limit>,
    /// How many limits the run has met. Each account after one is asked for, and reported
    /// about, under an id of its own, so that a late report can't be taken for the new one.
    limits: u32,
}

struct Limit {
    status: StatusCode,
    resets_at_ms: Option<u64>,
    refused: Vec<Account>,
}

impl RunAccount {
    fn request_id(&self, run_id: &str) -> String {
        match self.limits {
            0 => run_id.to_owned(),
            limits => format!("{run_id}:limit-{limits}"),
        }
    }

    fn limited(&mut self, status: StatusCode, resets_at_ms: Option<u64>) {
        let refused = self.choice.take();
        self.limits += 1;
        let limit = self.limit.get_or_insert_with(|| Limit {
            status,
            resets_at_ms,
            refused: Vec::new(),
        });
        (limit.status, limit.resets_at_ms) = (status, resets_at_ms);
        limit.refused.extend(refused);
    }
}

pub(super) async fn serve(
    state: &State,
    registration: &Registration,
    mut request: ModelRequest,
    user_agent: Option<&hyper::header::HeaderValue>,
) -> Result<Response<Body>, Refusal> {
    let deps = &state.deps;
    let session = &registration.session;
    prompt_text::restore_request(&mut request.body);
    // Before anything looks at the request: the model never learns that a restart cut the
    // turn, and what goes out is the request that was cut.
    if resume::mentions(&request.body) {
        let left_out = deps.render.left_out(session).await.map_err(|why| {
            tracing::warn!(target: "antigravity", session = %session.session_ref, reason = %why,
                "a request was refused: what a restart left behind in it can't be told");
            unread()
        })?;
        resume::strip(&mut request.body, &left_out);
    }
    let mut class = request::classify(&request.body);
    if class == RequestClass::Checkpoint {
        match deps.render.checkpoint_answer(session, &request.body).await {
            Ok(request::Checkpoint::Answer(answer)) => {
                tracing::info!(target: "antigravity", session = %session.session_ref,
                    "answered the agent's own checkpoint request without calling the upstream");
                return Ok(stream::answer(&answer));
            }
            Ok(request::Checkpoint::Planner) => class = RequestClass::Planner,
            Ok(request::Checkpoint::Forward) => {}
            Err(error) => {
                registration
                    .terminal
                    .send_replace(Some(super::history::run_error()));
                return Err(error);
            }
        }
    }
    if class == RequestClass::Planner
        && deps
            .render
            .hold_submit_request(session, &request.body)
            .await
    {
        return Err(Refusal::new(
            StatusCode::BAD_REQUEST,
            "RUN_COMPLETED",
            "the run ended with submit_result",
        ));
    }
    if class == RequestClass::Planner && deps.render.hold_at_step_limit(session).await {
        return Err(Refusal::new(
            StatusCode::BAD_REQUEST,
            MAX_STEPS_REACHED,
            "the run made its last allowed model step",
        ));
    }
    // Before anything counts the request: no step, no account, no spend and no billing row.
    if class == RequestClass::Planner && deps.render.hold_for_steer(session, &request.body).await {
        return Err(Refusal::new(
            StatusCode::BAD_REQUEST,
            RUN_STEERED,
            "a message waits to go in before this request",
        ));
    }
    let digest = format!("{:x}", Sha256::digest(request.body["contents"].to_string()));
    let rendered = match deps.render.render(request, class, session).await {
        Ok(rendered) => rendered,
        Err(refusal) => {
            // The agent doesn't end a turn whose request was refused: end it here, so the
            // run ends with the refusal's reason rather than waiting on the agent.
            let ending = match refusal.code {
                super::system::REFUSAL_STATUS => Some(super::system::run_error()),
                super::history::COMPACTION_UNAVAILABLE | super::history::COMPACTION_REFUSED => {
                    Some(super::history::run_error())
                }
                super::history::pictures::MEDIA_TOO_LARGE => {
                    refusal.run_error.clone().map(|error| *error)
                }
                _ => None,
            };
            if let Some(error) = ending {
                registration.terminal.send_replace(Some(error));
            }
            return Err(refusal);
        }
    };
    if rendered.model != session.run.route_id || !rendered.body.is_object() {
        return Err(Refusal::invalid(
            "the renderer returned an invalid request for this run",
        ));
    }
    let prompt_cap = rendered.reported_prompt_cap;
    // Shared, not copied: the request is kept for forks as it is sent.
    let mut body = Arc::new(rendered.body);
    let generation = if class == RequestClass::Planner {
        deps.render.forwarding(session).await
    } else {
        None
    };

    // Keep selection and terminal account refusals in the same lane. Concurrent side
    // requests must not pick a second account or retry one just refused for this run.
    let mut run = registration.account.lock().await;
    check_live(registration)?;
    if let Some(refusal) = &run.terminal {
        return Err(refusal.clone());
    }
    let mut account = choose(state, registration, &mut run).await?;
    if class == RequestClass::Planner {
        limit_output(state, session, &mut body).await?;
    }
    let mut receipt = receipt(state, &account, ReceiptRead::Current).await?;
    let mut refreshed = false;
    let mut backed_off = 0;
    let mut sent = false;
    let mut reread_receipt = false;
    // The renderer caps what it reports exactly when the chat has a compaction provider.
    let mut keeping = Keeping::new(prompt_cap.is_some());
    loop {
        check_live(registration)?;
        let admission_id = if class == RequestClass::Planner {
            deps.spend.check(session, &digest, &account).await?
        } else {
            None
        };
        check_live(registration)?;
        let mut attempt = Attempt::new(deps.payer.clone(), session, &account, class, admission_id);
        let started_at_ms = crate::now().0;
        if class == RequestClass::Planner {
            keeping.sending(state, session, started_at_ms);
        }
        let response = deps
            .forward
            .send(ForwardCall {
                session_ref: &session.session_ref,
                project: &receipt.project,
                route_id: &rendered.model,
                body: &body,
                account: &account,
                record_version: receipt.record_version,
                user_agent,
                retry: sent,
                fresh: refreshed,
                catalog: super::CatalogGate {
                    check: &*deps.catalog,
                    session,
                },
            })
            .await;
        let times = AttemptTimes {
            started_at_ms,
            observed_at_ms: crate::now().0,
        };
        let response = match response {
            Err(refusal) if refusal.code == CREDENTIAL_ROTATED => {
                // The token changed before any upstream call. Pair it with a new
                // receipt rather than sending or reporting against the old version.
                attempt.not_sent();
                if reread_receipt {
                    return Err(refusal);
                }
                check_live(registration)?;
                receipt = self::receipt(state, &account, ReceiptRead::Fresh).await?;
                reread_receipt = true;
                continue;
            }
            Err(refusal) if refusal.code == super::services::CATALOG_WITHDRAWN => {
                // The agent doesn't end a turn whose request was refused, and it may ask
                // again: every later request of the run gets this answer.
                attempt.not_sent();
                run.terminal = Some(refusal.clone());
                if let Some(error) = &refusal.run_error {
                    registration
                        .terminal
                        .send_replace(Some(error.as_ref().clone()));
                }
                return Err(refusal);
            }
            response => response?,
        };
        if let Some(generation) = generation.filter(|_| !sent) {
            deps.render.forwarded(session, generation, &body).await;
        }
        keeping.answered(state, session, &body, user_agent, &account, generation);
        sent = true;
        reread_receipt = false;
        let status = response.status();
        if status.is_success() {
            let is_sse = response
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| {
                    value
                        .split(';')
                        .next()
                        .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("text/event-stream"))
                });
            if !is_sse {
                return Err(upstream_unavailable());
            }
            attempt.accept(response.headers());
            run.limit = None;
            deps.routing
                .report(
                    session,
                    &account,
                    &run.request_id(&session.run.run_id),
                    AccountReport::Served,
                    times,
                )
                .await;
            let cut = {
                let session = session.session_ref.clone();
                move || {
                    tracing::warn!(target: "antigravity", %session,
                        "a reply went on with a made-up message from the other side; it ends before that")
                }
            };
            let mut kept = keeping.answering();
            let observe = move |value: &serde_json::Value, finish| {
                attempt.observe(value, finish);
                if let Some(kept) = &mut kept {
                    kept.observe(value, finish);
                }
            };
            let keeps_cut = class == RequestClass::Planner;
            let body = stream::relay(response.into_body(), prompt_cap, keeps_cut, observe, cut);
            return Ok(Response::builder()
                .header(CONTENT_TYPE, "text/event-stream")
                .body(body)
                .expect("valid stream response"));
        }

        let named = retry_after(&response);
        let retry = named.unwrap_or(RETRY_UNNAMED);
        drop(attempt);
        let answer = super::native_forward::collect(response, MAX_ERROR_BYTES)
            .await
            .unwrap_or_default();
        match provider_error::classify(status, &answer) {
            Outcome::Exhausted { resets_at_ms } => {
                deps.routing
                    .report(
                        session,
                        &account,
                        &run.request_id(&session.run.run_id),
                        AccountReport::Exhausted { resets_at_ms },
                        times,
                    )
                    .await;
                // The agent has seen nothing of a reply, so the same request can go out
                // again on the account routing continues the run with.
                run.limited(status, resets_at_ms);
                account = choose(state, registration, &mut run).await?;
                if class == RequestClass::Planner {
                    limit_output(state, session, &mut body).await?;
                }
                receipt = self::receipt(state, &account, ReceiptRead::Current).await?;
                refreshed = false;
                backed_off = 0;
            }
            Outcome::TransientBackoff => {
                let gives_up = backed_off >= MAX_TRANSIENT_RETRIES || retry > MAX_RETRY_WAIT;
                // While this gateway keeps retrying, routing is told when it tries again.
                let blocked = named.unwrap_or(if gives_up { BACKOFF_UNNAMED } else { retry });
                let retry_at_ms = times
                    .observed_at_ms
                    .saturating_add(blocked.as_millis().try_into().unwrap_or(u64::MAX));
                deps.routing
                    .report(
                        session,
                        &account,
                        &run.request_id(&session.run.run_id),
                        AccountReport::TransientBackoff { retry_at_ms },
                        times,
                    )
                    .await;
                if gives_up {
                    return Err(Refusal::new(
                        status,
                        "RESOURCE_EXHAUSTED",
                        "the upstream is temporarily rate limited",
                    ));
                }
                backed_off += 1;
                tokio::time::sleep(retry).await;
            }
            Outcome::SignedOut { condition, reason } => {
                let refusal = Refusal::new(
                    status,
                    "ACCOUNT_SIGNED_OUT",
                    "the upstream refused this account",
                );
                run.terminal = Some(refusal.clone());
                deps.routing
                    .report(
                        session,
                        &account,
                        &run.request_id(&session.run.run_id),
                        AccountReport::SignedOut,
                        times,
                    )
                    .await;
                registration
                    .terminal
                    .send_replace(Some(provider_error::account_auth_error(status, reason)));
                report_terminal_vault(
                    state,
                    receipt,
                    VaultReport::Condition {
                        reason: condition,
                        status: status.as_u16(),
                    },
                )
                .await;
                return Err(refusal);
            }
            Outcome::Unauthorized if !refreshed => {
                check_live(registration)?;
                receipt = self::receipt(state, &account, ReceiptRead::Fresh).await?;
                refreshed = true;
            }
            Outcome::Unauthorized => {
                let refusal = Refusal::new(
                    status,
                    "UNAUTHENTICATED",
                    "the upstream refused the renewed account receipt",
                );
                run.terminal = Some(refusal.clone());
                registration
                    .terminal
                    .send_replace(Some(provider_error::account_auth_error(
                        status,
                        "UNAUTHENTICATED",
                    )));
                report_terminal_vault(
                    state,
                    receipt,
                    VaultReport::AuthFailure {
                        status: status.as_u16(),
                    },
                )
                .await;
                return Err(refusal);
            }
            Outcome::Refusal => {
                return Err(Refusal::new(
                    status,
                    "UPSTREAM_REFUSAL",
                    "the upstream refused the request",
                ));
            }
        }
    }
}

/// The answer to a request whose session can't be looked up. The agent asks again.
fn unread() -> Refusal {
    Refusal::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "UNAVAILABLE",
        "the session's record can't be read right now",
    )
}

/// Refuse a request because what its session is allowed can't be told (`why`).
pub(super) fn record_unread(session: &super::Session, why: &str) -> Refusal {
    tracing::warn!(target: "antigravity", session = %session.session_ref, reason = %why,
        "a request was refused: what the session's run is allowed can't be told");
    unread()
}

/// Hold the reply to `body` to the run's output limit. Routing can name one with the account
/// it answers, so this waits for the account.
async fn limit_output(
    state: &State,
    session: &super::Session,
    body: &mut Arc<Value>,
) -> Result<(), Refusal> {
    let limit = state.deps.render.output_limit(session).await;
    let limit = limit.map_err(|why| record_unread(session, &why))?;
    if let Some(limit) = limit.and_then(|limit| run_limits::lowered(body, limit)) {
        run_limits::set_output_limit(Arc::make_mut(body), limit);
    }
    Ok(())
}

/// The account the run's next model request goes out on. The question to routing is held
/// while routing says to wait. That wait ends with the request: when the agent closes it, or
/// when the session's registration is replaced or forgotten.
async fn choose(
    state: &State,
    registration: &Registration,
    run: &mut RunAccount,
) -> Result<Account, Refusal> {
    if let Some(account) = &run.choice {
        return Ok(account.clone());
    }
    let session = &registration.session;
    let request_id = run.request_id(&session.run.run_id);
    let routing = &state.deps.routing;
    let mut live = registration.live.subscribe();
    let question = async {
        match &run.limit {
            None => {
                routing
                    .account_for(session, PROVIDER, PLANE, &request_id)
                    .await
            }
            Some(limit) => routing
                .account_after_limit(session, PROVIDER, &request_id, &limit.refused)
                .await
                .ok_or_else(|| {
                    Refusal::new(
                        limit.status,
                        "ACCOUNT_LIMIT_EXHAUSTED",
                        "the account's usage limit was reached",
                    )
                    .ending_run(provider_error::account_limit_error(limit.resets_at_ms))
                }),
        }
    };
    let answer = tokio::select! {
        biased;
        _ = live.wait_for(|live| !live) => None,
        answer = question => Some(answer),
    };
    check_live(registration)?;
    match answer.expect("only a registration that is no longer live has no answer") {
        Ok(account) => {
            run.choice = Some(account.clone());
            Ok(account)
        }
        Err(refusal) => {
            // No account for the run: nothing is sent, and the run ends with this answer
            // rather than with whatever the agent makes of the refusal. Later requests of
            // the run get the same refusal.
            if let Some(error) = &refusal.run_error {
                run.terminal = Some(refusal.clone());
                registration
                    .terminal
                    .send_replace(Some(error.as_ref().clone()));
            }
            Err(refusal)
        }
    }
}

pub(super) async fn report_terminal_vault(state: &State, receipt: Receipt, report: VaultReport) {
    let vault = state.deps.vault.clone();
    // ACP cancel can close the HTTP request before the vault answers. The report
    // still belongs to the credential version that Google refused.
    let _ = tokio::spawn(async move { vault.report(&receipt, report).await }).await;
}

pub(super) async fn receipt(
    state: &State,
    account: &Account,
    read: ReceiptRead,
) -> Result<Receipt, Refusal> {
    let receipt = state.deps.vault.receipt(account, read).await?;
    if receipt.account != *account || receipt.project.trim().is_empty() {
        return Err(Refusal::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "ACCOUNT_UNAVAILABLE",
            "the vault receipt does not identify the selected account and project",
        ));
    }
    Ok(receipt)
}

fn check_live(registration: &Registration) -> Result<(), Refusal> {
    if *registration.live.borrow() {
        Ok(())
    } else {
        Err(Refusal::new(
            StatusCode::UNAUTHORIZED,
            "UNAUTHENTICATED",
            "the gateway registration is no longer live",
        ))
    }
}

/// The wait the upstream names, if it names one.
pub(super) fn retry_after<B>(response: &Response<B>) -> Option<Duration> {
    response
        .headers()
        .get(RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .map(Duration::from_secs)
}

pub(super) fn upstream_unavailable() -> Refusal {
    Refusal::new(
        StatusCode::BAD_GATEWAY,
        "UNAVAILABLE",
        "the synthetic upstream did not answer with a model stream",
    )
}
