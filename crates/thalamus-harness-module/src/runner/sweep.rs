//! Read-only sweep facts. Large request markers and refresh replay answers stay in
//! the stored session; a duty that mutates a session loads the full record itself.
use super::*;
use std::collections::BTreeSet;

#[derive(Clone, Deserialize, PartialEq)]
pub(super) struct SweepSession {
    #[serde(skip)]
    pub eligible: bool,
    pub harness: String,
    pub project_root: String,
    pub session: String,
    pub lineage: String,
    pub host: Option<SessionHandle>,
    pub retention: Option<u64>,
    pub retention_policy: Option<retention::FrozenPolicy>,
    pub released: Option<cortexkit_role_llm_runner::session_retention::Released>,
    pub last_activity: u64,
    pub expired_at: Option<u64>,
    pub parked: Option<bool>,
    pub relaunch_failure: Option<String>,
    pub head: Option<bool>,
    pub ended_reason: Option<String>,
    pub content: Option<store::harness_content::ContentLocator>,
    pub render_tags: Option<bool>,
    compaction_provider: Option<String>,
    frozen: Option<Shared<Map<String, Value>>>,
    pub scope: Option<crate::management::SessionScope>,
    selections: Option<Shared<Vec<crate::native_tools::Selection>>>,
    commands: Option<Vec<CommandProvider>>,
    pub pending_policy: Option<String>,
    tools_changed: Option<bool>,
    system_changed: Option<bool>,
    pub flush_requested: Option<bool>,
    pub reconcile: Option<Value>,
    pub pending_since_ms: Option<u64>,
    pub restore_recovery: Option<bool>,
}

#[derive(Clone, Deserialize, PartialEq)]
struct CommandProvider {
    provider: String,
}

pub(crate) struct Maintenance<'a> {
    pub(super) harness: &'a str,
    pub(super) has_content: bool,
    pub(super) cleans_replies: bool,
}

impl<'a> From<&'a SweepSession> for Maintenance<'a> {
    fn from(session: &'a SweepSession) -> Self {
        Self {
            harness: &session.harness,
            has_content: session.content.is_some(),
            cleans_replies: session.cleans_replies(),
        }
    }
}

impl<'a> From<&'a SessionRecord> for Maintenance<'a> {
    fn from(session: &'a SessionRecord) -> Self {
        Self {
            harness: &session.harness,
            has_content: session.content.is_some(),
            cleans_replies: session.cleans_replies(),
        }
    }
}

impl SweepSession {
    pub(super) const PATHS: &'static [&'static str] = &[
        "$.harness",
        "$.project_root",
        "$.session",
        "$.lineage",
        "$.host",
        "$.retention",
        "$.retention_policy",
        "$.released",
        "$.last_activity",
        "$.expired_at",
        "$.parked",
        "$.relaunch_failure",
        "$.head",
        "$.ended_reason",
        "$.content",
        "$.render_tags",
        "$.compaction.provider",
        "$.frozen",
        "$.launch.scope",
        "$.launch.selections",
        "$.baseline.user_commands",
        "$.change.pending.policy",
        "$.change.pending.tools_changed",
        "$.change.pending.system_changed",
        "$.change.flush_requested",
        "$.change.reconcile",
        "$.change.pending_since_ms",
        "$.restore_recovery",
    ];

    fn check_window(
        tx: &store::Tx<'_>,
        mut session: Option<Self>,
    ) -> rusqlite::Result<Option<Self>> {
        if let Some(session) = &mut session {
            session.eligible = session.expired_at.is_some()
                || session.released.is_some()
                || session.retention_policy.is_some()
                || tx.has_window_on(&session.lineage)?;
        }
        Ok(session)
    }

    pub(super) fn parked(&self) -> bool {
        self.parked.unwrap_or(false)
    }

    pub(super) fn head(&self) -> bool {
        self.head.unwrap_or(false)
    }

    pub(super) fn change_due(&self, now: u64) -> bool {
        if self.pending_no_surface() {
            return false;
        }
        self.flush_requested.unwrap_or(false)
            || self.pending_policy.as_deref() == Some(cortexkit_role_llm_runner::rungs::IMMEDIATELY)
            || self.reconcile.is_some()
            || self.pending_since_ms.is_some_and(|since| {
                now.saturating_sub(since) >= super::plan_notes::PENDING_CEILING_MS
            })
    }

    pub(super) fn pending_no_surface(&self) -> bool {
        self.pending_policy.is_some()
            && super::session_change::changed_surfaces(
                self.tools_changed.unwrap_or(false),
                self.system_changed.unwrap_or(false),
            )
            .is_empty()
    }

    pub(super) fn cleans_replies(&self) -> bool {
        let empty = Map::new();
        super::cleans_replies(
            self.render_tags.unwrap_or(false),
            self.compaction_provider.is_some(),
            self.frozen.as_deref().unwrap_or(&empty),
        )
    }

    pub(super) fn providers(&self) -> BTreeSet<&str> {
        self.selections
            .iter()
            .flat_map(|selections| selections.iter())
            .map(|selection| selection.module_id.as_str())
            .chain(
                self.commands
                    .iter()
                    .flatten()
                    .map(|command| command.provider.as_str()),
            )
            .collect()
    }
}

impl From<&SessionRecord> for SweepSession {
    fn from(session: &SessionRecord) -> Self {
        Self {
            eligible: true,
            harness: session.harness.clone(),
            project_root: session.project_root.clone(),
            session: session.session.clone(),
            lineage: session.lineage.clone(),
            host: session.host.clone(),
            retention: session.retention,
            retention_policy: session.retention_policy.clone(),
            released: session.released,
            last_activity: session.last_activity,
            expired_at: session.expired_at,
            parked: Some(session.parked),
            relaunch_failure: session.relaunch_failure.clone(),
            head: Some(session.head),
            ended_reason: session.ended_reason.clone(),
            content: session.content.clone(),
            render_tags: Some(session.render_tags),
            compaction_provider: session
                .compaction
                .as_ref()
                .map(|item| item.provider.clone()),
            frozen: Some(session.frozen.clone()),
            scope: session.launch.scope.clone(),
            selections: Some(session.launch.selections.clone()),
            commands: Some(
                session
                    .baseline
                    .user_commands
                    .iter()
                    .map(|command| CommandProvider {
                        provider: command.provider.clone(),
                    })
                    .collect(),
            ),
            pending_policy: session
                .change
                .pending
                .as_ref()
                .map(|pending| pending.policy.clone()),
            tools_changed: session
                .change
                .pending
                .as_ref()
                .map(|pending| pending.tools_changed),
            system_changed: session
                .change
                .pending
                .as_ref()
                .map(|pending| pending.system_changed),
            flush_requested: Some(session.change.flush_requested),
            reconcile: session
                .change
                .reconcile
                .as_ref()
                .map(|reconcile| json!(reconcile)),
            pending_since_ms: session.change.pending_since_ms,
            restore_recovery: Some(session.restore_recovery),
        }
    }
}

impl Runner {
    pub(super) fn sweep_session(&self, reference: &str) -> Result<Option<SweepSession>, Refusal> {
        let mut session = self
            .store
            .sweep_facts(reference, SweepSession::check_window)?;
        if let Some(session) = &mut session {
            if let Some(host) = &session.host {
                let reference = thalamus_harness::frozen_ref::frozen_ref(
                    &session.harness,
                    &session.project_root,
                    &host.native_id.0,
                );
                if self.store.moved_tags(&reference)? {
                    session.render_tags = Some(false);
                }
            }
        }
        Ok(session)
    }
}

#[cfg(test)]
mod tests;
