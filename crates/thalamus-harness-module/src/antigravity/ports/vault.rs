use std::sync::Arc;
use std::time::Duration;

use cortexkit_claustrum_client::{CredentialResolver, ResolvedCredential};
use hyper::StatusCode;

use super::super::gateway::services::{CREDENTIAL_ROTATED, LOGIN_LOST};
use super::VaultReport;
use crate::runner::lost_login::LostLogin;

use super::{unavailable, AccessToken, Account, Receipt, ReceiptRead, Refusal, TokenVault, Vault};

const MIN_TTL_MS: u64 = 10 * 60 * 1000;
const VAULT_BUDGET: Duration = Duration::from_secs(5);

pub(in crate::antigravity) struct ModuleVault(Arc<dyn CredentialResolver>);

impl ModuleVault {
    pub(in crate::antigravity) fn new(resolver: Arc<dyn CredentialResolver>) -> Self {
        Self(resolver)
    }

    // Both current and fresh requests go directly to the vault. A 401 retry or a
    // reread after a credential change must not reuse a cached token or project.
    async fn read(&self, account: &Account) -> Result<ResolvedCredential, Refusal> {
        let read = self
            .0
            .get_scoped_with_min_ttl(&account.credential_id, MIN_TTL_MS);
        match tokio::time::timeout(VAULT_BUDGET, read).await {
            Ok(Ok(credential)) => Ok(credential),
            Ok(Err(error)) => Err(LostLogin::told_by(error.class).map_or_else(
                || {
                    unavailable(
                        "vault_unavailable",
                        "the vault refused the selected credential",
                    )
                },
                |lost| {
                    let error = lost.run_error();
                    let message = error.message.clone();
                    Refusal::new(StatusCode::SERVICE_UNAVAILABLE, LOGIN_LOST, message)
                        .ending_run(error)
                },
            )),
            Err(_) => Err(unavailable(
                "vault_unavailable",
                "reading the selected credential timed out",
            )),
        }
    }
}

fn version(credential: &ResolvedCredential) -> Result<u64, Refusal> {
    credential.record_version.parse().map_err(|_| {
        unavailable(
            "credential_version_invalid",
            "the selected credential has no usable record version",
        )
    })
}

#[async_trait::async_trait]
impl TokenVault for ModuleVault {
    async fn token(
        &self,
        account: &Account,
        record_version: u64,
        _fresh: bool,
    ) -> Result<AccessToken, Refusal> {
        let credential = self.read(account).await?;
        if version(&credential)? != record_version {
            return Err(unavailable(
                CREDENTIAL_ROTATED,
                "the selected credential changed while preparing the upstream request",
            ));
        }
        let token = credential.expose();
        if token.is_empty() || !token.iter().all(u8::is_ascii_graphic) {
            return Err(unavailable(
                "credential_token_invalid",
                "the selected credential's access token cannot be sent in a header",
            ));
        }
        Ok(AccessToken::new(
            std::str::from_utf8(token)
                .expect("graphic ASCII is UTF-8")
                .to_owned(),
        ))
    }
}

#[async_trait::async_trait]
impl Vault for ModuleVault {
    async fn receipt(&self, account: &Account, _read: ReceiptRead) -> Result<Receipt, Refusal> {
        let mut credential = self.read(account).await?;
        let project = credential
            .project_id
            .take()
            .filter(|project| !project.trim().is_empty())
            .ok_or_else(|| {
                unavailable(
                    "project_unknown",
                    "the selected login has no Google Cloud Code project in the vault",
                )
            })?;
        Ok(Receipt {
            account: account.clone(),
            project,
            record_version: version(&credential)?,
        })
    }

    async fn report(&self, receipt: &Receipt, observation: VaultReport) {
        if let VaultReport::Condition { reason, status } = observation {
            let report = self.0.report_condition(
                &receipt.account.credential_id,
                receipt.record_version,
                reason,
                status,
                None,
                None,
            );
            if !matches!(
                tokio::time::timeout(VAULT_BUDGET, report).await,
                Ok(Ok(true))
            ) {
                tracing::warn!(target: "antigravity", reason, status, "the vault did not take the upstream's account condition");
            }
            return;
        }
        let VaultReport::AuthFailure { status: 401 } = observation else {
            return;
        };
        let report =
            self.0
                .report_auth_failure(&receipt.account.credential_id, receipt.record_version, 401);
        if !matches!(tokio::time::timeout(VAULT_BUDGET, report).await, Ok(Ok(_))) {
            tracing::warn!(target: "antigravity", "the vault did not take the upstream's refusal of a token");
        }
    }
}
