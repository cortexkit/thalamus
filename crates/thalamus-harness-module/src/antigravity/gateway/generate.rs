use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::header::{CONTENT_TYPE, RETRY_AFTER};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use serde_json::json;
use sha2::{Digest, Sha256};

use super::payer::Attempt;
use super::provider_error::{self, Outcome};
use super::{
    request, stream, Account, AccountReport, Body, ModelRequest, Receipt, ReceiptRead, Refusal,
    Registration, RequestClass, State, VaultReport,
};

const PROVIDER: &str = "google";
const PLANE: &str = "antigravity";
const MAX_TRANSIENT_RETRIES: u8 = 2;
const MAX_RETRY_WAIT: Duration = Duration::from_secs(5);
const UPSTREAM_TIMEOUT: Duration = Duration::from_secs(30);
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
}

pub(super) async fn serve(
    state: &State,
    registration: &Registration,
    request: ModelRequest,
) -> Result<Response<Body>, Refusal> {
    let deps = &state.deps;
    let session = &registration.session;
    let class = request::classify(&request.body);
    let digest = format!("{:x}", Sha256::digest(request.body["contents"].to_string()));
    let rendered = deps.render.render(request, class, session)?;
    if rendered.model != session.run.route_id || !rendered.body.is_object() {
        return Err(Refusal::invalid(
            "the renderer returned an invalid request for this run",
        ));
    }

    // Keep selection and terminal account refusals in the same lane. Concurrent side
    // requests must not pick a second account or retry one just refused for this run.
    let mut run = registration.account.lock().await;
    check_live(registration)?;
    if let Some(refusal) = &run.terminal {
        return Err(refusal.clone());
    }
    if run.choice.is_none() {
        run.choice = Some(deps.routing.account_for(session, PROVIDER, PLANE).await?);
    }
    let account = run.choice.as_ref().expect("selected above").clone();
    let mut receipt = receipt(state, &account, ReceiptRead::Current).await?;
    let mut refreshed = false;
    let mut backed_off = 0;
    loop {
        check_live(registration)?;
        let payload =
            json!({"project": receipt.project, "model": rendered.model, "input": rendered.body});
        let upstream = Request::builder()
            .method(Method::POST)
            .uri(format!("http://{}/stream", deps.upstream))
            .header(CONTENT_TYPE, "application/json")
            .body(Full::new(Bytes::from(payload.to_string())))
            .expect("a loopback socket address forms a valid HTTP URI");
        let admission_id = if class == RequestClass::Planner {
            deps.spend.check(session, &digest, &account).await?
        } else {
            None
        };
        check_live(registration)?;
        let mut attempt = Attempt::new(deps.payer.clone(), session, &account, class, admission_id);
        let response = tokio::time::timeout(UPSTREAM_TIMEOUT, state.client.request(upstream))
            .await
            .map_err(|_| upstream_unavailable())?
            .map_err(|_| upstream_unavailable())?;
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
            deps.routing
                .report(session, &account, AccountReport::Served)
                .await;
            let body = stream::relay(response.into_body(), move |value, finish| {
                attempt.observe(value, finish)
            });
            return Ok(Response::builder()
                .header(CONTENT_TYPE, "text/event-stream")
                .body(body)
                .expect("valid stream response"));
        }

        let retry = retry_wait(&response);
        drop(attempt);
        let body = tokio::time::timeout(
            UPSTREAM_TIMEOUT,
            Limited::new(response.into_body(), MAX_ERROR_BYTES).collect(),
        )
        .await
        .ok()
        .and_then(Result::ok)
        .map_or_else(Bytes::new, |collected| collected.to_bytes());
        match provider_error::classify(status, &body) {
            Outcome::Exhausted { resets_at_ms } => {
                let refusal = Refusal::new(
                    status,
                    "ACCOUNT_LIMIT_EXHAUSTED",
                    "the account's usage limit was reached",
                );
                run.terminal = Some(refusal.clone());
                deps.routing
                    .report(session, &account, AccountReport::Exhausted { resets_at_ms })
                    .await;
                return Err(refusal);
            }
            Outcome::TransientBackoff => {
                let retry_at_ms = crate::now()
                    .0
                    .saturating_add(retry.as_millis().try_into().unwrap_or(u64::MAX));
                deps.routing
                    .report(
                        session,
                        &account,
                        AccountReport::TransientBackoff { retry_at_ms },
                    )
                    .await;
                if backed_off >= MAX_TRANSIENT_RETRIES || retry > MAX_RETRY_WAIT {
                    return Err(Refusal::new(
                        status,
                        "RESOURCE_EXHAUSTED",
                        "the upstream is temporarily rate limited",
                    ));
                }
                backed_off += 1;
                tokio::time::sleep(retry).await;
            }
            Outcome::SignedOut { condition } => {
                let refusal = Refusal::new(
                    status,
                    "ACCOUNT_SIGNED_OUT",
                    "the upstream refused this account",
                );
                run.terminal = Some(refusal.clone());
                deps.routing
                    .report(session, &account, AccountReport::SignedOut)
                    .await;
                deps.vault
                    .report(
                        &receipt,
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
                deps.vault
                    .report(
                        &receipt,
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

async fn receipt(state: &State, account: &Account, read: ReceiptRead) -> Result<Receipt, Refusal> {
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
    if registration.live.load(std::sync::atomic::Ordering::Acquire) {
        Ok(())
    } else {
        Err(Refusal::new(
            StatusCode::UNAUTHORIZED,
            "UNAUTHENTICATED",
            "the gateway registration is no longer live",
        ))
    }
}

fn retry_wait(response: &Response<Incoming>) -> Duration {
    response
        .headers()
        .get(RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .map_or(Duration::from_secs(1), Duration::from_secs)
}

fn upstream_unavailable() -> Refusal {
    Refusal::new(
        StatusCode::BAD_GATEWAY,
        "UNAVAILABLE",
        "the synthetic upstream did not answer with a model stream",
    )
}
