//! Connect the gateway to Cloud Code, the module vault, account routing, spend checks and
//! billing. The offline real-agent tests forward to a loopback stand-in instead, and may
//! use synthetic vault answers.

use super::gateway::{
    native_forward::{AccessToken, NativeForward, TokenVault},
    services::{
        Account, AccountReport, AttemptTimes, Receipt, ReceiptRead, SpendClearance, VaultReport,
        CATALOG_WITHDRAWN,
    },
    CatalogCheck, Compaction, Forward, GatewayDeps, HistoryRender, HistoryStep, PayerSink, Refusal,
    Routing, Session, SpendGate, StepPlan, Vault,
};
use crate::runner::{plan_notes::First, Runner};
use crate::Error;
use cortexkit_claustrum_client::CredentialResolver;
use hyper::StatusCode;
use serde_json::json;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

mod models;
pub(super) mod vault;

use models::ModelsPort;

/// Where the gateway sends model requests.
pub(crate) enum Upstream {
    /// Google's Cloud Code service, with the login routing chose for the run.
    Google,
    /// A local stand-in for Cloud Code, for the real-agent test rig. With
    /// `synthetic_account`, the rig needs neither routing nor the vault.
    #[cfg(any(test, feature = "test-support"))]
    Loopback {
        addr: std::net::SocketAddr,
        synthetic_account: bool,
    },
    /// Google's own addresses with a synthetic account, for a test whose proxy leads them to
    /// the stand-in.
    #[cfg(test)]
    GoogleStandIn,
}

impl Upstream {
    fn synthetic_account(&self) -> bool {
        match self {
            Self::Google => false,
            #[cfg(any(test, feature = "test-support"))]
            Self::Loopback {
                synthetic_account, ..
            } => *synthetic_account,
            #[cfg(test)]
            Self::GoogleStandIn => true,
        }
    }
}

pub(crate) fn deps(
    runner: &Arc<Runner>,
    host: &Arc<super::host::AntigravityHost>,
    upstream: Upstream,
    resolver: Option<Arc<dyn CredentialResolver>>,
) -> Result<GatewayDeps, Error> {
    let synthetic_account = upstream.synthetic_account();
    let (tokens, vault) = vault_ports(synthetic_account, resolver)?;
    let forward: Arc<dyn Forward> = match upstream {
        Upstream::Google => Arc::new(NativeForward::new(tokens)?),
        #[cfg(test)]
        Upstream::GoogleStandIn => Arc::new(NativeForward::new(tokens)?),
        #[cfg(any(test, feature = "test-support"))]
        Upstream::Loopback { addr, .. } => Arc::new(NativeForward::loopback(tokens, addr)?),
    };
    let history = Arc::new(HistoryPort {
        runner: Arc::downgrade(runner),
        host: Arc::downgrade(host),
        rendered: Mutex::default(),
    });
    let runner = Arc::downgrade(runner);
    let host = Arc::downgrade(host);
    Ok(GatewayDeps {
        forward,
        render: Arc::new(HistoryRender::new(history)),
        routing: Arc::new(Accounts {
            runner: runner.clone(),
            synthetic_account,
            sequence: AtomicU64::new(1),
            choices: Mutex::default(),
        }),
        vault,
        spend: Arc::new(RunnerPort(runner.clone())),
        models: Arc::new(ModelsPort {
            runner: runner.clone(),
            host: host.clone(),
        }),
        payer: Arc::new(PayerPort {
            runner: runner.clone(),
            host: host.clone(),
        }),
        catalog: Arc::new(CatalogPort { runner, host }),
    })
}

type VaultPorts = (Arc<dyn TokenVault>, Arc<dyn Vault>);

fn module_vault(resolver: Option<Arc<dyn CredentialResolver>>) -> Result<VaultPorts, Error> {
    let resolver = resolver.ok_or("Antigravity gateway requires the module's vault")?;
    let vault = Arc::new(vault::ModuleVault::new(resolver));
    Ok((vault.clone(), vault))
}

#[cfg(any(test, feature = "test-support"))]
fn vault_ports(
    synthetic_account: bool,
    resolver: Option<Arc<dyn CredentialResolver>>,
) -> Result<VaultPorts, Error> {
    if synthetic_account {
        return Ok((Arc::new(StandInTokens), Arc::new(SyntheticProjects)));
    }
    module_vault(resolver)
}

#[cfg(not(any(test, feature = "test-support")))]
fn vault_ports(
    _synthetic_account: bool,
    resolver: Option<Arc<dyn CredentialResolver>>,
) -> Result<VaultPorts, Error> {
    module_vault(resolver)
}

struct RunnerPort(Weak<Runner>);

struct PayerPort {
    runner: Weak<Runner>,
    host: Weak<super::host::AntigravityHost>,
}

/// Checks each model request against the catalog trust period its run was admitted in.
struct CatalogPort {
    runner: Weak<Runner>,
    host: Weak<super::host::AntigravityHost>,
}

#[async_trait::async_trait]
impl CatalogCheck for CatalogPort {
    async fn check(&self, session: &Session) -> Result<(), Refusal> {
        let (Some(runner), Some(host)) = (self.runner.upgrade(), self.host.upgrade()) else {
            return Err(Refusal::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "UNAVAILABLE",
                "the module is stopping",
            ));
        };
        let held = runner.run_catalog(&session.session_ref);
        let Err(refusal) = host.catalog_trust.check(&held).await else {
            return Ok(());
        };
        tracing::warn!(target: "antigravity", session = %session.session_ref, reason = refusal.reason(),
            "a model request was not sent: the model catalog it was built from is not trusted");
        runner.refuse_step_for_catalog(&session.session_ref, refusal);
        Err(Refusal::new(
            StatusCode::BAD_REQUEST,
            CATALOG_WITHDRAWN,
            refusal.message(),
        )
        .ending_run(refusal.run_error()))
    }

    fn held(&self, session: &Session) -> crate::catalog_trust::Held {
        self.runner
            .upgrade()
            .map_or(crate::catalog_trust::Held::Data(None), |runner| {
                runner.run_catalog(&session.session_ref)
            })
    }
}

/// A token the stand-in upstream accepts; it never leaves the loopback rig.
#[cfg(any(test, feature = "test-support"))]
struct StandInTokens;

#[cfg(any(test, feature = "test-support"))]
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
    /// Set only by the test rig's loopback upstream, which needs no routing.
    synthetic_account: bool,
    sequence: AtomicU64,
    choices: Mutex<HashMap<String, crate::routing::Choice>>,
}

impl Accounts {
    fn keep(&self, session: &Session, choice: crate::routing::Choice) -> Account {
        let account = Account {
            account_id: choice.account_id.clone(),
            credential_id: choice.credential_id.clone(),
            paid_credits: choice.paid_credits,
        };
        self.choices
            .lock()
            .unwrap()
            .insert(session.session_ref.clone(), choice);
        account
    }
}

fn unavailable(code: &'static str, message: &'static str) -> Refusal {
    Refusal::new(StatusCode::SERVICE_UNAVAILABLE, code, message.to_owned())
}

#[async_trait::async_trait]
impl Routing for Accounts {
    fn decision_in_force(&self, session: &Session) -> bool {
        !self.synthetic_account
            && self
                .runner
                .upgrade()
                .is_none_or(|runner| runner.gateway_has_decision(&session.session_ref))
    }

    fn decision_refusal(
        &self,
        session: &Session,
    ) -> Option<cortexkit_role_llm_runner::run::RunError> {
        self.decision_in_force(session)
            .then(|| self.runner.upgrade())??
            .withheld_refusal_error(&session.session_ref, &session.run.run_id)
    }

    fn may_reuse(&self, session: &Session, provider: &str, account: &Account) -> bool {
        self.synthetic_account
            || self.runner.upgrade().is_some_and(|runner| {
                runner.may_use_gateway_account(
                    &session.session_ref,
                    Some(&session.run.run_id),
                    provider,
                    &session.run.model,
                    &account.account_id,
                    &account.credential_id,
                )
            })
    }

    async fn account_for(
        &self,
        session: &Session,
        provider: &str,
        _plane: &str,
        request_id: &str,
    ) -> Result<Account, Refusal> {
        #[cfg(any(test, feature = "test-support"))]
        if self.synthetic_account {
            return Ok(Account {
                account_id: "antigravity-fixture-account".into(),
                credential_id: "antigravity-fixture-credential".into(),
                paid_credits: false,
            });
        }
        let runner = self
            .runner
            .upgrade()
            .ok_or_else(|| unavailable("no_runner", "the Antigravity runner stopped"))?;
        // Held while routing says to wait. The gateway drops this question when the agent
        // gives up on its request, which ends the wait with it.
        let admission = runner
            .admit_gateway_request(
                &session.session_ref,
                provider,
                &session.run.model,
                None,
                None,
                Some(request_id),
                true,
                std::future::pending::<()>(),
            )
            .await;
        let choice = match admission {
            crate::routing::Admission::Chosen(choice) => choice,
            // Routing refused the run an account. The relay keeps its answer, so the run
            // ends with the error the llm-runner contract maps that answer to
            // (`account_limit_exhausted` for an exhausted pool, say, with routing's code
            // and wait), as a run on any host that withholds its request does.
            crate::routing::Admission::Refused(code) => {
                let refusal = Refusal::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "account_unavailable",
                    format!("routing refused the session an account ({code})"),
                );
                return Err(
                    match runner.withheld_refusal_error(&session.session_ref, &session.run.run_id) {
                        Some(error) => refusal.ending_run(error),
                        None => refusal,
                    },
                );
            }
            _ => {
                return Err(unavailable(
                    "account_unavailable",
                    "routing did not admit an Antigravity account",
                ))
            }
        };
        Ok(self.keep(session, choice))
    }

    async fn account_after_limit(
        &self,
        session: &Session,
        provider: &str,
        request_id: &str,
        refused: &[Account],
    ) -> Option<Account> {
        if self.synthetic_account {
            return None;
        }
        let refused: Vec<_> = refused
            .iter()
            .map(|account| crate::routing::Choice {
                account_id: account.account_id.clone(),
                credential_id: account.credential_id.clone(),
                paid_credits: account.paid_credits,
                method: None,
                provider: None,
            })
            .collect();
        let choice = self
            .runner
            .upgrade()?
            .admit_after_limit(
                &session.session_ref,
                provider,
                &session.run.model,
                crate::runner::routing::LimitedRequest {
                    request_id,
                    refused: &refused,
                    main: None,
                    for_run: true,
                },
                std::future::pending::<()>(),
            )
            .await?;
        Some(self.keep(session, choice))
    }

    fn waiting(&self, session: &Session, retry: Option<crate::runner::host_retry::RetryScheduled>) {
        let Some(runner) = self.runner.upgrade() else {
            return;
        };
        match retry {
            Some(retry) => runner.host_retry_scheduled(&session.session_ref, retry),
            None => runner.host_retry_cleared(&session.session_ref),
        }
    }

    async fn report(
        &self,
        session: &Session,
        account: &Account,
        request_id: &str,
        observation: AccountReport,
        times: AttemptTimes,
    ) {
        let Some(runner) = self.runner.upgrade().filter(|_| !self.synthetic_account) else {
            return;
        };
        let reference = &session.session_ref;
        let seq = self.sequence.fetch_add(1, Ordering::Relaxed);
        if observation != AccountReport::Served {
            runner.discard_gateway_decision_grant(
                reference,
                &account.account_id,
                &account.credential_id,
            );
        }
        match observation {
            AccountReport::Served => {
                runner.route_account_reply(reference, &json!({"op":"report","sequence":seq,"report":{
                    "outcome":"served","account_id":account.account_id,"credential_id":account.credential_id,
                    "request_id":request_id,"started_at_ms":times.started_at_ms,
                }})).await;
            }
            AccountReport::TransientBackoff { retry_at_ms } => {
                runner.route_account_reply(reference, &json!({"op":"report","sequence":seq,"report":{
                    "kind":"transient_backoff","retry_at_ms":retry_at_ms,
                    "account_id":account.account_id,"credential_id":account.credential_id,"status":429,
                    "request_id":request_id,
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
                    let pool = super::gateway::provider_error::quota_pool(
                        &session.run.model,
                        resets_at_ms,
                        crate::now().0,
                    );
                    runner.rate_limited_for(
                        reference,
                        seq,
                        &crate::routing::RateLimited {
                            account: choice,
                            limit_window: pool.as_ref().map(|(window, _)| *window),
                            pool: pool.map(|(_, pool)| pool),
                            resets_at: resets_at_ms
                                .map(|ms| (ms, crate::routing::ResetSource::Body)),
                            headers: Default::default(),
                        },
                        Some(request_id),
                        Some(times.started_at_ms),
                        Some(times.observed_at_ms),
                    );
                }
            }
            AccountReport::SignedOut => runner.report_gateway_signed_out(
                reference,
                seq,
                &account.account_id,
                &account.credential_id,
                Some(request_id),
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
    ) -> Result<SpendClearance, Refusal> {
        use crate::runner::spend_check::Answer;
        let runner = self
            .0
            .upgrade()
            .ok_or_else(|| unavailable("no_runner", "the Antigravity runner stopped"))?;
        // A bill names the admission for the sake of its hold. Without a limit there is none.
        let held = || {
            let run = runner.admitted_run(&session.session_ref).ok().flatten()?;
            let hold = (run.run_id == session.run.run_id).then_some(run.budget_hold)??;
            Some(hold.admission_id)
        };
        match runner
            .check_claude_spend(
                &session.session_ref,
                &session.run.run_id,
                contents_digest,
                Some(&account.credential_id),
            )
            .await
        {
            Answer::Forward { .. } => Ok(SpendClearance {
                admission_id: held(),
                account: None,
            }),
            Answer::Switched { selection, .. } => Ok(SpendClearance {
                admission_id: held(),
                account: Some(Account {
                    account_id: selection.choice.account_id,
                    credential_id: selection.choice.credential_id,
                    paid_credits: selection.choice.paid_credits,
                }),
            }),
            Answer::Pause { .. } => Err(Refusal::new(
                StatusCode::TOO_MANY_REQUESTS,
                "spend_limit_reached",
                "the run is waiting for spend capacity".to_owned(),
            )),
            Answer::Unchecked => Err(Refusal::new(
                StatusCode::TOO_MANY_REQUESTS,
                "spend_check_unavailable",
                "the run waits until spending limits can be checked".to_owned(),
            )),
            Answer::ModelChangeFailed => Err(Refusal::new(
                StatusCode::CONFLICT,
                "model_change_failed",
                "the previous model is in effect again".to_owned(),
            )),
            Answer::Stop => Err(unavailable("no_live_run", "the Antigravity run ended")),
        }
    }
}

impl PayerSink for PayerPort {
    fn answer_check_reply(
        &self,
        reference: &str,
        run: &str,
        response: &str,
        users: crate::runner::AnswerCheckRequest,
    ) {
        if let Some(host) = self.host.upgrade() {
            host.record_answer_check(reference, run, response, users);
        }
    }

    fn answered(
        &self,
        row: &crate::payer::report::Row,
        times: AttemptTimes,
        finish: Option<&'static str>,
    ) {
        if let Some(host) = self.host.upgrade() {
            host.record_answer(&row.session, row, times, finish);
        }
    }

    fn record(&self, mut row: crate::payer::report::Row) {
        let Some(runner) = self.runner.upgrade() else {
            return;
        };
        // The gateway authenticates the runner-level reference. The billing feed
        // joins attempts on the native session id, as it does for other hosts.
        if let Ok(Some(record)) = runner.session(&row.session) {
            if let Some(host) = record.host {
                row.session = host.native_id.0;
            }
        }
        runner.queue_payer_row(row);
    }
}

#[cfg(any(test, feature = "test-support"))]
struct SyntheticProjects;

#[cfg(any(test, feature = "test-support"))]
#[async_trait::async_trait]
impl Vault for SyntheticProjects {
    async fn receipt(&self, account: &Account, _read: ReceiptRead) -> Result<Receipt, Refusal> {
        Ok(Receipt {
            account: Account {
                account_id: account.account_id.clone(),
                credential_id: account.credential_id.clone(),
                paid_credits: account.paid_credits,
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
    /// What each session's newest planned request renders first, and the version of its
    /// compaction view, until the request went out ([`HistoryPort::record_render`]).
    rendered: Mutex<HashMap<String, (First, Option<u64>)>>,
}

impl HistoryPort {
    /// Keep what the request that just went out rendered first and its view, which the next
    /// run's first request is compared with (`host::run_start`).
    async fn record_render(&self, runner: &Runner, reference: &str) {
        let planned = self.rendered.lock().unwrap().remove(reference);
        let kept = match planned {
            Some((first, version)) => {
                runner
                    .record_request_render(reference, Some(first), version)
                    .await
            }
            // Without a compaction view the agent's own history goes out from its start.
            None => match runner.transcript_first(reference) {
                Ok(first) => runner.record_request_first(reference, first).await,
                Err(refusal) => Err(refusal),
            },
        };
        if let Err(refusal) = kept {
            tracing::warn!(target: "antigravity", session = %reference, code = %refusal.code,
                "what a request rendered first could not be kept");
        }
    }
}

#[async_trait::async_trait]
impl Compaction for HistoryPort {
    async fn hold_submit_request(&self, session: &Session, body: &serde_json::Value) -> bool {
        let Some(host) = self.host.upgrade() else {
            return false;
        };
        host.hold_submit_request(&session.session_ref, &session.run.run_id, body)
            .await
    }

    async fn hold_for_steer(&self, session: &Session, body: &serde_json::Value) -> bool {
        let Some(host) = self.host.upgrade() else {
            return false;
        };
        host.hold_for_steer(&session.session_ref, &session.run.run_id, body)
            .await
    }

    async fn hold_before_restart(&self, session: &Session) {
        if let Some(runner) = self.runner.upgrade() {
            runner.hold_before_restart(&session.session_ref).await;
        }
    }

    async fn hold_at_step_limit(&self, session: &Session) -> bool {
        let Some(host) = self.host.upgrade() else {
            return false;
        };
        host.hold_at_step_limit(&session.session_ref, &session.run.run_id)
            .await
    }

    async fn output_limit(&self, session: &Session) -> Result<Option<u64>, String> {
        let runner = self.runner.upgrade().ok_or("the runner isn't attached")?;
        let limits = || {
            let asked = runner.run_limits(&session.session_ref)?.max_output_tokens;
            // `None` unless routing named a limit for the run.
            let routed = runner.exact_output_limit(&session.session_ref, &session.run.run_id)?;
            Ok(asked.into_iter().chain(routed).min())
        };
        limits().map_err(|refusal: crate::runner::Refusal| refusal.message)
    }

    async fn temperature(&self, session: &Session) -> Result<Option<f64>, String> {
        let runner = self.runner.upgrade().ok_or("the runner isn't attached")?;
        runner
            .run_temperature(&session.session_ref, &session.run.run_id)
            .map_err(|refusal| refusal.message)
    }

    async fn only_tools(&self, session: &Session) -> Result<Option<Vec<String>>, String> {
        self.request_tools(session).await.map(|(tools, _)| tools)
    }

    async fn request_tools(
        &self,
        session: &Session,
    ) -> Result<(Option<Vec<String>>, bool), String> {
        let runner = self.runner.upgrade().ok_or("the runner isn't attached")?;
        let reference = &session.session_ref;
        let (limits, answer_check) = runner
            .gateway_run_limits(reference)
            .map_err(|refusal| refusal.message)?;
        if !limits.no_tools {
            return Ok((None, answer_check));
        }
        // The runner leaves the plan's tools out of this surface. What stays is the tool the
        // running run hands in its structured output with, if it asked for one.
        let surface = runner.surface_in_effect(reference).await;
        let surface = surface.map_err(|refusal| refusal.message)?;
        let names = surface["tools"].as_array().into_iter().flatten();
        Ok((
            Some(
                names
                    .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
                    .collect(),
            ),
            false,
        ))
    }

    fn answer_check_users(
        &self,
        session: &Session,
        users: &[String],
    ) -> Option<crate::runner::AnswerCheckRequest> {
        self.runner
            .upgrade()?
            .answer_check_rendered(
                &session.session_ref,
                &session.run.run_id,
                users.iter().rev().map(String::as_str),
            )
            .ok()
            .flatten()
    }

    async fn left_out(
        &self,
        session: &Session,
    ) -> Result<std::collections::BTreeSet<String>, String> {
        self.runner
            .upgrade()
            .ok_or("the runner isn't attached")?
            .excluded_host_messages(&session.session_ref)
            .map_err(|error| error.to_string())
    }

    async fn manages(&self, session: &Session) -> Result<bool, String> {
        let record = self
            .runner
            .upgrade()
            .ok_or("the runner isn't attached")?
            .session(&session.session_ref)
            .map_err(|refusal| refusal.message)?
            .ok_or("the session isn't registered")?;
        Ok(record.compaction.is_some())
    }

    async fn keep_steps(&self, session: &Session, through: i64) -> Result<(), String> {
        let host = self.host.upgrade().ok_or("the Antigravity host stopped")?;
        host.keep_steps(&session.session_ref, through).await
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
                // A plan change goes in effect at a run's start before its prompt reaches
                // the agent (`AntigravityHost::install_due_change`), never offered at a
                // run's first request.
                None,
                crate::runner::compaction::RequestFacts {
                    thinking: Some(thinking),
                    account: None,
                    own_signs: true,
                },
            )
            .await
        {
            Ok(None) => {
                self.rendered.lock().unwrap().remove(reference);
                Ok(None)
            }
            Ok(Some(step)) => {
                let host = self.host.upgrade().ok_or("the Antigravity host stopped")?;
                let journal = host
                    .journal(reference)
                    .ok_or("the session isn't open on the Antigravity host")?;
                self.rendered.lock().unwrap().insert(
                    reference.to_owned(),
                    (First::of_plan(&step.plan), step.view_version),
                );
                Ok(Some(StepPlan {
                    plan: step.plan,
                    names: journal.names().clone(),
                    cut: step.cut,
                    view_version: step.view_version,
                    render_epoch: step.render_epoch,
                }))
            }
            Err(refusal) => {
                tracing::warn!(target: "antigravity", session = %reference, code = %refusal.code,
                    refusal_message = %refusal.message, "a model step was refused");
                Err(refusal.code)
            }
        }
    }

    async fn notes(&self, session: &Session) -> Result<super::gateway::history::Notes, String> {
        let runner = self.runner.upgrade().ok_or("the runner isn't attached")?;
        let mut notes = super::gateway::history::Notes::new();
        for ride in runner
            .request_rides(&session.session_ref)
            .map_err(|error| error.to_string())?
        {
            notes
                .entry(ride.call_key)
                .or_default()
                .push(format!("\n\n{}", ride.text));
        }
        Ok(notes)
    }

    async fn steps_after(&self, session: &Session, after: i64) -> Result<Vec<HistoryStep>, String> {
        let host = self.host.upgrade().ok_or("the Antigravity host stopped")?;
        let journal = host
            .journal(&session.session_ref)
            .ok_or("the session isn't open on the Antigravity host")?;
        let rows = tokio::task::spawn_blocking(move || journal.sent_page(after))
            .await
            .map_err(|error| error.to_string())??;
        Ok(rows.into_iter().map(HistoryStep::from).collect())
    }

    async fn tail_steps(
        &self,
        session: &Session,
        slots: usize,
    ) -> Result<Vec<HistoryStep>, String> {
        let host = self.host.upgrade().ok_or("the Antigravity host stopped")?;
        let journal = host
            .journal(&session.session_ref)
            .ok_or("the session isn't open on the Antigravity host")?;
        tokio::task::spawn_blocking(move || super::gateway::history::tail::read(&journal, slots))
            .await
            .map_err(|error| error.to_string())?
    }

    async fn restore_checkpoint(
        &self,
        session: &Session,
        items: &mut Vec<serde_json::Value>,
        cut: Option<i64>,
    ) -> Result<(), String> {
        let host = self.host.upgrade().ok_or("the Antigravity host stopped")?;
        let journal = host
            .journal(&session.session_ref)
            .ok_or("the session isn't open on the Antigravity host")?;
        let runner = self.runner.upgrade().ok_or("the runner isn't attached")?;
        let reference = session.session_ref.clone();
        let mut contents = std::mem::take(items);
        *items = tokio::task::spawn_blocking(move || {
            super::gateway::history::checkpoint::restore(
                &reference,
                &journal,
                &mut contents,
                cut,
                |rows| {
                    let tip = runner
                        .newest_stored_entry(&reference)
                        .map_err(|e| e.to_string())?
                        .ok_or("checkpoint has no indexed history")?;
                    let newest = journal
                        .names()
                        .index(&tip.mid)
                        .ok_or("the index has a non-step id")?;
                    // The index numbers the steps readers see one after another. What a
                    // restart left behind takes no number, so a step's number can be lower
                    // than its place in the journal.
                    let mut before = None;
                    for (idx, body) in rows.iter().filter(|(idx, _)| *idx <= newest) {
                        let mid = journal.names().mid(*idx);
                        let known = runner
                            .stored_entry_by_mid(&reference, &mid)
                            .map_err(|e| e.to_string())?
                            .filter(|known| {
                                before.is_none_or(|before| known.ordinal == before + 1)
                                    && known.entry_digest
                                        == crate::runner::store::harness_content::entry_digest(body)
                            })
                            .ok_or_else(|| {
                                format!("the stored checkpoint step {mid} does not match the index")
                            })?;
                        before = Some(known.ordinal);
                    }
                    Ok(())
                },
            )?;
            Ok::<_, String>(contents)
        })
        .await
        .map_err(|e| e.to_string())??;
        Ok(())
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

    async fn pictures_of(
        &self,
        session: &Session,
        idx: i64,
    ) -> Result<Option<crate::runner::step_pictures::StepPictures>, String> {
        let runner = self.runner.upgrade().ok_or("the runner isn't attached")?;
        let host = self.host.upgrade().ok_or("the Antigravity host stopped")?;
        let journal = host
            .journal(&session.session_ref)
            .ok_or("the session isn't open on the Antigravity host")?;
        let mid = journal.names().mid(idx);
        if let Some(kept) = runner
            .pictures_of_stored_step(&session.session_ref, &mid)
            .map_err(|error| error.to_string())?
        {
            return Ok(kept);
        }
        // The agent can ask before the runner has taken the step in. The runner will keep the
        // same then.
        tokio::task::spawn_blocking(move || match journal.point(idx)? {
            Some(body) => journal.pictures(&body),
            None => Ok(None),
        })
        .await
        .map_err(|error| error.to_string())?
    }

    async fn picture(
        &self,
        session: &Session,
        idx: i64,
        place: usize,
    ) -> Option<(String, Vec<u8>)> {
        let found = self.pictures_of(session, idx).await.ok().flatten()?;
        let picture = found.pictures.into_iter().nth(place)?;
        let journal = self.host.upgrade()?.journal(&session.session_ref)?;
        let bytes = tokio::task::spawn_blocking(move || {
            crate::runner::attachments::step_picture(
                &*journal,
                &journal.names().mid(idx),
                place,
                &picture.sha256,
            )
        })
        .await
        .ok()?
        .ok()??;
        Some((picture.mime, bytes))
    }

    async fn media_limits(&self, session: &Session) -> Option<serde_json::Value> {
        self.runner
            .upgrade()?
            .request_media_limits(&session.session_ref)
            .await
    }

    async fn media_notes(&self, session: &Session) -> Vec<serde_json::Value> {
        let Some(runner) = self.runner.upgrade() else {
            return Vec::new();
        };
        let notes = runner.media_notes(&session.session_ref).await;
        notes.into_iter().map(|note| json!(note)).collect()
    }

    async fn media_step_ask(
        &self,
        session: &Session,
        ask: &serde_json::Value,
    ) -> serde_json::Value {
        match self.runner.upgrade() {
            Some(runner) => {
                runner
                    .answer_media_step_wire(&session.session_ref, ask)
                    .await
            }
            None => serde_json::Value::Null,
        }
    }

    async fn media_refused(&self, session: &Session, limit: Option<&str>) {
        let Some(runner) = self.runner.upgrade() else {
            return;
        };
        let limit = crate::runner::media_limits::refused_limit(limit).unwrap_or_default();
        let ended = runner.refuse_media_step(&session.session_ref, &session.run.run_id, limit);
        if let Err(error) = ended {
            tracing::warn!(target: "antigravity", session = %session.session_ref,
                error_message = %error.message, "a run whose request broke a media limit couldn't be ended");
        }
    }

    async fn refused(&self, session: &Session, why: &str) {
        if let Some(runner) = self.runner.upgrade() {
            runner.refuse_step_because(
                &session.session_ref,
                crate::runner::steps::COMPACTION_UNAVAILABLE,
                Some(why),
            );
        }
    }

    async fn plan_texts(&self, session: &Session) -> Result<Option<(String, String)>, String> {
        let runner = self.runner.upgrade().ok_or("the runner isn't attached")?;
        let host = self.host.upgrade().ok_or("the Antigravity host stopped")?;
        let reference = &session.session_ref;
        let start = host
            .start_text(reference)
            .await
            .ok_or("the session's agent isn't running on the Antigravity host")?;
        let surface = runner
            .surface_in_effect(reference)
            .await
            .map_err(|refusal| refusal.message)?;
        let applied = surface["system_text"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        Ok(Some((start, applied)))
    }

    async fn listed_tools(&self, session: &Session) -> Vec<serde_json::Value> {
        match self.host.upgrade() {
            Some(host) => host.listed_tools(&session.session_ref).await,
            None => Vec::new(),
        }
    }

    async fn plan_render_failed(&self, session: &Session, _why: &str) {
        if let Some(runner) = self.runner.upgrade() {
            runner.refuse_step(
                &session.session_ref,
                super::gateway::system::PLAN_RENDER_FAILED,
            );
        }
    }

    async fn forwarding(&self, session: &Session) -> Option<u64> {
        let runner = self.runner.upgrade()?;
        let record = runner.session(&session.session_ref).ok()??;
        let generation = record.baseline.applied_generation;
        runner.request_handed(&session.session_ref, generation);
        Some(generation)
    }

    async fn forwarded(&self, session: &Session, generation: u64, body: &serde_json::Value) {
        if let Some(host) = self.host.upgrade() {
            host.record_tool_order(&session.session_ref, generation, body);
        }
        if let Some(runner) = self.runner.upgrade() {
            self.record_render(&runner, &session.session_ref).await;
        }
    }
}

#[cfg(test)]
#[path = "ports/limits_tests.rs"]
mod limits_tests;
