//! Connect the loopback transport to the runner's account, spend, and payer lanes.
//! The vault port in this build only returns synthetic project metadata, and the
//! upstream is a local stand-in for Cloud Code, reached in the native request form.

use super::gateway::{
    native_forward::{AccessToken, NativeForward, TokenVault},
    services::{Account, AccountReport, Receipt, ReceiptRead, VaultReport},
    GatewayDeps, IdentityRender, PayerSink, Refusal, Routing, Session, SpendGate, Vault,
};
use crate::runner::Runner;
use crate::Error;
use hyper::StatusCode;
use serde_json::json;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

pub(crate) fn deps(
    runner: &Arc<Runner>,
    upstream: SocketAddr,
    synthetic_account: bool,
) -> Result<GatewayDeps, Error> {
    let runner = Arc::downgrade(runner);
    Ok(GatewayDeps {
        forward: Arc::new(NativeForward::loopback(Arc::new(StandInTokens), upstream)?),
        render: Arc::new(IdentityRender),
        routing: Arc::new(Accounts {
            runner: runner.clone(),
            synthetic_account,
            sequence: AtomicU64::new(1),
            choices: Mutex::default(),
        }),
        vault: Arc::new(SyntheticProjects),
        spend: Arc::new(RunnerPort(runner.clone())),
        payer: Arc::new(RunnerPort(runner)),
    })
}

struct RunnerPort(Weak<Runner>);

/// A token the stand-in upstream accepts; it never leaves the loopback rig.
struct StandInTokens;

#[async_trait::async_trait]
impl TokenVault for StandInTokens {
    async fn token(&self, _account: &Account, _fresh: bool) -> Result<AccessToken, Refusal> {
        Ok(AccessToken::new("stand-in-token".to_owned()))
    }
}

struct Accounts {
    runner: Weak<Runner>,
    synthetic_account: bool,
    sequence: AtomicU64,
    choices: Mutex<HashMap<String, crate::routing::Choice>>,
}

fn unavailable(code: &'static str, message: &'static str) -> Refusal {
    Refusal::new(StatusCode::SERVICE_UNAVAILABLE, code, message.to_owned())
}

#[async_trait::async_trait]
impl Routing for Accounts {
    async fn account_for(
        &self,
        session: &Session,
        provider: &str,
        _plane: &str,
    ) -> Result<Account, Refusal> {
        if self.synthetic_account {
            return Ok(Account {
                account_id: "antigravity-fixture-account".into(),
                credential_id: "antigravity-fixture-credential".into(),
            });
        }
        let runner = self
            .runner
            .upgrade()
            .ok_or_else(|| unavailable("no_runner", "the Antigravity runner stopped"))?;
        let admission = runner
            .admit_gateway_account(&session.session_ref, provider, &session.run.model)
            .await;
        let crate::routing::Admission::Chosen(choice) = admission else {
            return Err(unavailable(
                "account_unavailable",
                "routing did not admit an Antigravity account",
            ));
        };
        let account = Account {
            account_id: choice.account_id.clone(),
            credential_id: choice.credential_id.clone(),
        };
        self.choices
            .lock()
            .unwrap()
            .insert(session.session_ref.clone(), choice);
        Ok(account)
    }

    async fn report(&self, session: &Session, account: &Account, observation: AccountReport) {
        let Some(runner) = self.runner.upgrade().filter(|_| !self.synthetic_account) else {
            return;
        };
        let reference = &session.session_ref;
        let seq = self.sequence.fetch_add(1, Ordering::Relaxed);
        match observation {
            AccountReport::Served => {
                runner.route_account_reply(reference, &json!({"op":"report","sequence":seq,"report":{
                    "outcome":"served","account_id":account.account_id,"credential_id":account.credential_id,
                }})).await;
            }
            AccountReport::TransientBackoff { retry_at_ms } => {
                runner.route_account_reply(reference, &json!({"op":"report","sequence":seq,"report":{
                    "kind":"transient_backoff","retry_at_ms":retry_at_ms,
                    "account_id":account.account_id,"credential_id":account.credential_id,"status":429,
                }})).await;
            }
            AccountReport::Exhausted { resets_at_ms } => {
                if let Some(choice) = self
                    .choices
                    .lock()
                    .unwrap()
                    .get(reference)
                    .filter(|choice| {
                        choice.account_id == account.account_id
                            && choice.credential_id == account.credential_id
                    })
                    .cloned()
                {
                    runner.rate_limited(
                        reference,
                        seq,
                        &crate::routing::RateLimited {
                            account: choice,
                            limit_window: None,
                            resets_at: resets_at_ms
                                .map(|ms| (ms, crate::routing::ResetSource::Body)),
                            headers: Default::default(),
                        },
                    );
                }
            }
            AccountReport::SignedOut => runner.report_gateway_signed_out(
                reference,
                seq,
                &account.account_id,
                &account.credential_id,
            ),
        }
    }
}

#[async_trait::async_trait]
impl SpendGate for RunnerPort {
    async fn check(
        &self,
        session: &Session,
        contents_digest: &str,
        account: &Account,
    ) -> Result<Option<String>, Refusal> {
        use crate::runner::spend_check::Answer;
        let runner = self
            .0
            .upgrade()
            .ok_or_else(|| unavailable("no_runner", "the Antigravity runner stopped"))?;
        match runner
            .check_claude_spend(
                &session.session_ref,
                &session.run.run_id,
                contents_digest,
                Some(&account.credential_id),
            )
            .await
        {
            Answer::Forward { .. } => Ok(runner
                .admitted_run(&session.session_ref)
                .ok()
                .flatten()
                .filter(|run| run.run_id == session.run.run_id)
                .and_then(|run| run.budget_hold)
                .map(|hold| hold.admission_id)),
            Answer::Pause { .. } => Err(Refusal::new(
                StatusCode::TOO_MANY_REQUESTS,
                "spend_limit_reached",
                "the run is waiting for spend capacity".to_owned(),
            )),
            Answer::Stop => Err(unavailable("no_live_run", "the Antigravity run ended")),
        }
    }
}

impl PayerSink for RunnerPort {
    fn record(&self, mut row: crate::payer::report::Row) {
        let Some(runner) = self.0.upgrade() else {
            return;
        };
        let Some(payer) = runner.payer() else { return };
        // The gateway authenticates the runner-level reference. The billing feed
        // joins attempts on the native session id, as it does for other hosts.
        if let Ok(Some(record)) = runner.session(&row.session) {
            if let Some(host) = record.host {
                row.session = host.native_id.0;
            }
        }
        if let Err(error) = payer.insert(&[row]) {
            tracing::warn!(target:"antigravity", %error, "Antigravity gateway payer row was not stored");
        }
    }
}

struct SyntheticProjects;

#[async_trait::async_trait]
impl Vault for SyntheticProjects {
    async fn receipt(&self, account: &Account, _read: ReceiptRead) -> Result<Receipt, Refusal> {
        Ok(Receipt {
            account: Account {
                account_id: account.account_id.clone(),
                credential_id: account.credential_id.clone(),
            },
            project: "synthetic-antigravity-project".into(),
            record_version: 1,
        })
    }

    async fn report(&self, _receipt: &Receipt, _observation: VaultReport) {}
}
