//! Connect the loopback transport to the module vault, account routing, spend checks,
//! and billing. The offline real-agent tests use synthetic vault responses instead.

use super::gateway::{
    native_forward::{AccessToken, NativeForward, TokenVault},
    services::{Account, AccountReport, Receipt, ReceiptRead, VaultReport},
    Compaction, GatewayDeps, HistoryRender, HistoryStep, PayerSink, Refusal, Routing, Session,
    SpendGate, StepPlan, Vault,
};
use crate::runner::Runner;
use crate::Error;
use cortexkit_claustrum_client::CredentialResolver;
use hyper::StatusCode;
use serde_json::json;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

pub(super) mod vault;

pub(crate) fn deps(
    runner: &Arc<Runner>,
    host: &Arc<super::host::AntigravityHost>,
    upstream: SocketAddr,
    synthetic_account: bool,
    resolver: Option<Arc<dyn CredentialResolver>>,
) -> Result<GatewayDeps, Error> {
    let (tokens, vault): (Arc<dyn TokenVault>, Arc<dyn Vault>) = if synthetic_account {
        (Arc::new(StandInTokens), Arc::new(SyntheticProjects))
    } else {
        let resolver = resolver.ok_or("Antigravity gateway requires the module's vault")?;
        let vault = Arc::new(vault::ModuleVault::new(resolver));
        (vault.clone(), vault)
    };
    let history = Arc::new(HistoryPort {
        runner: Arc::downgrade(runner),
        host: Arc::downgrade(host),
    });
    let runner = Arc::downgrade(runner);
    Ok(GatewayDeps {
        forward: Arc::new(NativeForward::loopback(tokens, upstream)?),
        render: Arc::new(HistoryRender::new(history)),
        routing: Arc::new(Accounts {
            runner: runner.clone(),
            synthetic_account,
            sequence: AtomicU64::new(1),
            choices: Mutex::default(),
        }),
        vault,
        spend: Arc::new(RunnerPort(runner.clone())),
        payer: Arc::new(RunnerPort(runner)),
    })
}

struct RunnerPort(Weak<Runner>);

/// A token the stand-in upstream accepts; it never leaves the loopback rig.
struct StandInTokens;

#[async_trait::async_trait]
impl TokenVault for StandInTokens {
    async fn token(
        &self,
        _account: &Account,
        _record_version: u64,
        _fresh: bool,
    ) -> Result<AccessToken, Refusal> {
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

/// The session's compaction for the gateway's history render: the runner's step, and the
/// host's stored steps for pairing.
struct HistoryPort {
    runner: Weak<Runner>,
    host: Weak<super::host::AntigravityHost>,
}

#[async_trait::async_trait]
impl Compaction for HistoryPort {
    async fn manages(&self, session: &Session) -> bool {
        self.runner.upgrade().is_some_and(|runner| {
            runner
                .session(&session.session_ref)
                .ok()
                .flatten()
                .is_some_and(|record| record.compaction.is_some())
        })
    }

    async fn step(
        &self,
        session: &Session,
        thinking: crate::runner::ThinkingMode,
    ) -> Result<Option<StepPlan>, String> {
        let runner = self.runner.upgrade().ok_or("the runner isn't attached")?;
        let reference = &session.session_ref;
        let surface = runner
            .surface_in_effect(reference)
            .await
            .map_err(|refusal| refusal.code)?;
        let digest = crate::runner::store::transcript::digest(
            &json!({"system": surface["system_text"], "tools": surface["tools"]}),
        );
        let system = surface["system_text"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        match runner
            .compaction_step_with_thinking_mode(
                reference,
                &digest,
                Some((&system, &surface["tools"])),
                Some(crate::now().0),
                // A plan change goes in effect when the agent's process starts again, never
                // offered at a run's first request.
                None,
                crate::runner::compaction::RequestFacts {
                    thinking: Some(thinking),
                    account: None,
                },
            )
            .await
        {
            Ok(step) => Ok(step.map(|step| StepPlan {
                plan: step.plan,
                view_version: step.view_version,
            })),
            Err(refusal) => {
                tracing::warn!(target: "antigravity", session = %reference, code = %refusal.code,
                    refusal_message = %refusal.message, "a model step was refused");
                Err(refusal.code)
            }
        }
    }

    async fn steps_after(&self, session: &Session, after: i64) -> Result<Vec<HistoryStep>, String> {
        let host = self.host.upgrade().ok_or("the Antigravity host stopped")?;
        let journal = host
            .journal(&session.session_ref)
            .ok_or("the session isn't open on the Antigravity host")?;
        let rows = tokio::task::spawn_blocking(move || journal.page(after))
            .await
            .map_err(|error| error.to_string())??;
        Ok(rows
            .into_iter()
            .map(|(idx, body)| HistoryStep { idx, body })
            .collect())
    }

    async fn render_failed(
        &self,
        session: &Session,
        view_version: u64,
        mid: &str,
        part: &str,
    ) -> bool {
        let Some(runner) = self.runner.upgrade() else {
            return false;
        };
        let at = crate::neutral::views::FailedAt {
            mid: Some(mid.to_owned()),
            part: Some(part.to_owned()),
            field: None,
        };
        runner
            .render_failed(&session.session_ref, view_version, at)
            .await
            .unwrap_or_else(|refusal| {
                tracing::warn!(target: "antigravity", session = %session.session_ref, view_version,
                    code = %refusal.code, refusal_message = %refusal.message,
                    "a view edit the gateway couldn't render couldn't be reported");
                false
            })
    }

    async fn refused(&self, session: &Session, _why: &str) {
        if let Some(runner) = self.runner.upgrade() {
            runner.refuse_step(
                &session.session_ref,
                crate::runner::steps::COMPACTION_UNAVAILABLE,
            );
        }
    }
}
