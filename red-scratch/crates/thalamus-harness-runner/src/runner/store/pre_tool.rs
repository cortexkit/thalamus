//! What the plan's `pre_tool` hooks did to a call: the arguments they left, who changed
//! them, or why the call was refused. The row is written with the call's own record, so a
//! host that asks for the call again gets what was decided and no provider is asked twice.
//!
//! A table of its own, because older builds copy and compare the call records column by
//! column. They ignore these rows: they send and answer the call by its own record.
use super::*;
use serde::Deserialize;

/// The name of the refusal in a `record`, as a query column: `NULL` without a row or for a
/// call that wasn't refused. `?1` is the session and `?2` the call's key.
pub(super) const REFUSED: &str = "(SELECT json_extract(p.record,'$.refused') \
     FROM harness_runner_pre_tool p WHERE p.session_ref=?1 AND p.call_key=?2)";

/// One change a hook made to a call's arguments.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Change {
    /// The provider that answered.
    pub module: String,
    pub hook: String,
    pub phase: String,
    pub op: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// What the hooks did to one call.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PreTool {
    /// The arguments the call was sent with, when a hook changed them. Absent for a refused
    /// call, which was sent with none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args: Option<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changes: Vec<Change>,
    /// Why the call was refused before it was sent (`pre_tool_denied`, for example).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refused: Option<String>,
}

/// The reason of a call whose arguments a hook changed so that they no longer fit the tool.
pub(crate) const INVALID_ARGUMENTS: &str = "invalid_arguments";

/// Whether `cause` is a reason for which the plan's checks refuse a call.
pub(in crate::runner) fn is_reason(cause: &str) -> bool {
    use cortexkit_role_llm_runner::errors::tool_result_reasons::{
        PRE_TOOL_DENIED, PRE_TOOL_UNAVAILABLE,
    };
    [PRE_TOOL_DENIED, PRE_TOOL_UNAVAILABLE, INVALID_ARGUMENTS].contains(&cause)
}

/// How reads name a call that the reason `refused` kept from being sent: denied by a
/// provider, or not executed because its check couldn't be made.
pub(in crate::runner) fn unanswered(refused: &str) -> &'static str {
    use cortexkit_role_llm_runner::{errors::tool_result_reasons, live, tool_calls::outcomes};
    if refused == tool_result_reasons::PRE_TOOL_DENIED {
        live::tool_outcomes::DENIED
    } else {
        outcomes::NOT_EXECUTED
    }
}

impl Tx<'_> {
    pub(super) fn put_pre_tool(&self, key: &str, record: &PreTool) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT OR REPLACE INTO harness_runner_pre_tool(session_ref,call_key,record) VALUES (?1,?2,?3)",
            params![self.session_ref, key, encode(record)?],
        )?;
        Ok(())
    }
}
