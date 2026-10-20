//! The bus carries claim checks, not conversation contents. Implementations bind
//! the provisioned pull consumer by name; they must never create a consumer.

use super::contract::notice::{event_subject, AdvanceNotice, ADVANCED_EVENT};
use async_trait::async_trait;
use std::collections::BTreeMap;

mod live;
pub use live::LiveBus;

pub const DURABLE: &str = "m_thalamus";
pub const PROVIDER_FILTER: &str = "event.magic-context.compaction.>";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Publication {
    pub subject: String,
    pub message_id: String,
    pub digest: String,
    pub headers: BTreeMap<String, String>,
}

impl Publication {
    pub fn advanced(account: &str, notice: &AdvanceNotice) -> Self {
        Self {
            subject: event_subject(account, "thalamus", ADVANCED_EVENT),
            message_id: notice.message_id(),
            digest: notice.digest(),
            headers: notice.to_headers(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Delivery {
    pub receipt: String,
    pub headers: BTreeMap<String, String>,
}

#[async_trait]
pub trait Bus: Send + Sync {
    /// Return only after the stream acknowledges the publication. The caller
    /// retains its durable outbox row if either the publish or its ack is lost.
    async fn publish(&self, notice: &AdvanceNotice) -> Result<(), String>;
    /// Receive from the existing explicit-ack durable. None means no event yet;
    /// it is not permission to forward untransformed history. At the context
    /// ceiling the caller can request a fitting replacement with compaction.ride.
    async fn receive(&self) -> Result<Option<Delivery>, String>;
    async fn ack(&self, receipt: &str) -> Result<(), String>;
}
