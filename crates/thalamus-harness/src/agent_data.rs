//! Stored agent-data records and the delivery ledger's move-fence check.
use crate::contract::{HarnessIdentity, NativeSessionId, SessionId};
use crate::ledger::{LedgerError, LedgerRefusal};
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionRecord {
    pub harness: HarnessIdentity,
    pub native_id: NativeSessionId,
    pub project_root: String,
    pub lane: String,
}
pub(crate) fn writable(
    connection: &Connection,
    session: &SessionId,
) -> std::result::Result<(), LedgerError> {
    let holder: Option<Option<String>> = connection
        .query_row(
            "SELECT holder FROM harness_agent_fence WHERE session=?1",
            [&session.0],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(holder) = holder {
        return Err(LedgerRefusal::SessionMoving { holder }.into());
    }
    Ok(())
}

#[cfg(test)]
mod tests;
