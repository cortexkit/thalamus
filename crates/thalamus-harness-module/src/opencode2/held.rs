//! The shared OpenCode 2 server under its holder (`thalamus_holder`): launched through a new
//! holder, or adopted from the holder an earlier module instance launched, and reached only
//! through it.
//!
//! The module never learns the server's address or password. It attaches to the holder at
//! its generation and gets the holder's host-call listener with a token for that generation;
//! every call to the server goes there ([`Held::client`]). The attachment carries the rest
//! ([`thalamus_holder::attached`]): the server's events, which the holder follows and the
//! driver takes in ([`HeldEvent`]); the plugin's requests, which the holder proxies from its
//! own listener and the module answers through its plugin endpoint; the fenced `stop`; and
//! the `exit` notice when the server ends.

use std::sync::Arc;
use thalamus_harness_opencode::{http::HolderEndpoint, v2::Client};
pub(crate) use thalamus_holder::attached::{End, HeldEvent, PluginAnswerer};
use thalamus_holder::{attached::Attached, record::HolderRecord};

/// The holder's host id for the shared OpenCode 2 server.
pub(crate) use crate::runner::host::{
    OPENCODE2_HOLDER as HOST_ID, OPENCODE2_WORKERS_HOLDER as WORKERS_HOST_ID,
};

pub(crate) fn is_server(host_id: &str) -> bool {
    matches!(host_id, HOST_ID | WORKERS_HOST_ID)
}

/// An attachment to the shared server's holder.
pub(crate) struct Held {
    /// The holder's record as it attached.
    pub record: HolderRecord,
    /// The server's client, through the holder's host-call listener.
    pub client: Arc<Client>,
    pub endpoint: HolderEndpoint,
    /// This server can clear the retry member of an already completed assistant row.
    pub retry_free_seals: bool,
    /// The version the server reported, once it did.
    pub version: Option<String>,
    attached: Arc<Attached>,
}

impl Held {
    /// Attach to the holder `record` names, using its secret in Claustrum, as this module
    /// instance at `generation`, waiting at most `wait` ([`thalamus_holder::hello_wait`]).
    /// Events go to `events`, and plugin requests are answered by `plugin`.
    pub(crate) async fn attach(
        secrets: &crate::module_secrets::Secrets,
        record: &HolderRecord,
        generation: u64,
        wait: std::time::Duration,
        events: impl Into<thalamus_holder::attached::EventSink>,
        plugin: Option<PluginAnswerer>,
        compat: &crate::holder_launch::compat::Compat,
    ) -> Result<Self, String> {
        let attached =
            Attached::attach(secrets, record, generation, wait, events, plugin, compat).await?;
        Self::from_attached(attached)
    }

    /// The server reached through `attached`, an attachment to its holder.
    pub(crate) fn from_attached(attached: Attached) -> Result<Self, String> {
        let grant = attached
            .proxy
            .clone()
            .ok_or("the holder gives no host calls")?;
        let endpoint = HolderEndpoint {
            base_url: grant.endpoint,
            token: grant.token,
            generation: Some(attached.generation),
        };
        let client =
            Arc::new(Client::through_holder(endpoint.clone()).map_err(|error| error.to_string())?);
        Ok(Self {
            record: attached.record.clone(),
            client,
            endpoint,
            retry_free_seals: false,
            version: None,
            attached: Arc::new(attached),
        })
    }

    pub(super) fn note_version(&mut self, version: &str) {
        self.retry_free_seals = retry_free_seals(version);
        self.version = Some(version.to_owned());
    }

    /// The attachment itself, for work that must not wait on the server's lock (reading
    /// an op's outcome from the server and resolving it).
    pub(crate) fn attachment(&self) -> Arc<Attached> {
        self.attached.clone()
    }

    /// Why the attachment ended, once it has.
    pub(crate) fn ended(&self) -> Option<End> {
        self.attached.ended()
    }

    /// Until the attachment ends, at most `within`: why it ended.
    pub(crate) async fn end(&self, within: std::time::Duration) -> Option<End> {
        self.attached.end(within).await
    }

    /// Ask the holder to stop the server, fenced at this attachment's generation: the
    /// keeper stops it by its pid with its ladder, and the holder's `exit` notice follows.
    pub(crate) async fn stop(&self, reason: &str) -> Result<(), String> {
        self.attached.stop(reason).await
    }
}

fn retry_free_seals(version: &str) -> bool {
    let mut parts = version.split('.');
    let (Some(major), Some(minor), Some(patch), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    let (Ok(major), Ok(minor), Ok(patch)) = (
        major.parse::<u32>(),
        minor.parse::<u32>(),
        patch.parse::<u32>(),
    ) else {
        return false;
    };
    (major, minor, patch) >= (2, 4, 5)
}

#[test]
fn only_versions_that_can_clear_completed_retry_use_retry_free_seals() {
    assert!(!retry_free_seals("2.4.4"));
    assert!(!retry_free_seals("2.0.26"));
    assert!(!retry_free_seals("unknown"));
    assert!(retry_free_seals("2.4.5"));
    assert!(retry_free_seals("2.10.0"));
}
