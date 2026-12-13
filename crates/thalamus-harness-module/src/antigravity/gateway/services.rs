use async_trait::async_trait;
use thalamus_harness_runner::payer::report::Row;

use super::{Refusal, Session};

/// A selection made by routing, not by the agent or the upstream.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Account {
    pub account_id: String,
    pub credential_id: String,
}

/// Account observations made by the gateway. A terminal refusal is not an invitation to
/// choose a replacement account for the same run.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AccountReport {
    Served,
    Exhausted { resets_at_ms: Option<u64> },
    TransientBackoff { retry_at_ms: u64 },
    SignedOut,
}

#[async_trait]
pub trait Routing: Send + Sync {
    async fn account_for(
        &self,
        session: &Session,
        provider: &str,
        plane: &str,
    ) -> Result<Account, Refusal>;

    async fn report(&self, session: &Session, account: &Account, observation: AccountReport);
}

/// The metadata the loopback transport needs from the selected account's vault receipt.
/// The stand-in does not receive (or require) provider token material.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Receipt {
    pub account: Account,
    pub project: String,
    pub record_version: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReceiptRead {
    Current,
    Fresh,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VaultReport {
    Condition { reason: &'static str, status: u16 },
    AuthFailure { status: u16 },
}

#[async_trait]
pub trait Vault: Send + Sync {
    async fn receipt(&self, account: &Account, read: ReceiptRead) -> Result<Receipt, Refusal>;

    async fn report(&self, receipt: &Receipt, observation: VaultReport);
}

#[async_trait]
pub trait SpendGate: Send + Sync {
    /// Check the planner request immediately before sending. On success, return the
    /// verified admission id for the spend hold, if there is one.
    async fn check(
        &self,
        session: &Session,
        contents_digest: &str,
        account: &Account,
    ) -> Result<Option<String>, Refusal>;
}

pub trait PayerSink: Send + Sync {
    /// Record a finished, refused or cut physical upstream attempt. The sink must be
    /// callable even when the response is dropped before its first event is read.
    fn record(&self, row: Row);
}
