//! The chat that moves, as much of it as a translation needs. A chat of this module has a
//! session record that says it. One that comes from another module has none here: what is known
//! about it stands in its package and on the route of the import.

use super::SessionRecord;
use crate::management::OpenModel;
use subc_protocol::Principal;

#[derive(Clone, Copy)]
pub struct Leaving<'a> {
    pub harness: &'a str,
    /// The session's name at the runner it leaves.
    pub session: &'a str,
    pub project_root: &'a str,
    pub project: Option<&'a str>,
    pub agent: Option<&'a str>,
    pub owner: &'a Principal,
    pub model: Option<&'a OpenModel>,
    /// `None` for a chat without a compaction provider.
    pub preset: Option<&'a str>,
    pub last_activity: u64,
}

impl<'a> From<&'a SessionRecord> for Leaving<'a> {
    fn from(session: &'a SessionRecord) -> Self {
        let scope = session.launch.scope.as_ref();
        Self {
            harness: &session.harness,
            session: &session.session,
            project_root: &session.project_root,
            project: scope.and_then(|scope| scope.project_id.as_deref()),
            agent: session.launch.agent.as_deref(),
            owner: &session.owner.principal,
            model: session.launch.model.as_ref(),
            preset: session.compaction.as_ref().map(|item| item.preset.as_str()),
            last_activity: session.last_activity,
        }
    }
}
