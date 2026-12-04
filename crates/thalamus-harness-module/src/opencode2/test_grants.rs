//! An in-memory, read-only grant for conformance tests. Not shipped.

use super::Opencode2Host;
use serde::Serialize;
use thalamus_harness::process_identity::ProcessIdentity;
use thalamus_holder::proxy::ProxyGrant;

#[derive(Serialize)]
pub(crate) struct ReadGrant {
    holder: ProcessIdentity,
    grant: ProxyGrant,
}

impl Opencode2Host {
    pub(crate) async fn read_grant_for_test(&self) -> Result<ReadGrant, String> {
        let attached = self
            .server
            .lock()
            .await
            .as_ref()
            .map(|server| server.held.attachment())
            .ok_or("the private read oracle has no attached OpenCode host")?;
        let grant = attached.read_grant_for_test().await?;
        Ok(ReadGrant {
            holder: attached.record.holder.identity.clone(),
            grant,
        })
    }
}
