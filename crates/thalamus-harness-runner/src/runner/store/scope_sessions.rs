//! Finding the sessions and live runs recorded under a scope, whatever its epoch.
use crate::management::SessionScope;

/// A session whose recorded scope is the one asked for.
pub(in crate::runner) struct ScopeSession {
    pub session_ref: String,
    /// The agent that the daemon's stamp of that scope named at the session's start.
    pub agent: Option<String>,
}

/// A run that hasn't ended, and the scope it was recorded under.
pub(in crate::runner) struct ScopeRun {
    pub session_ref: String,
    pub run_id: String,
    pub scope: SessionScope,
}

fn same_scope(recorded: Option<&str>, scope: &SessionScope) -> Option<SessionScope> {
    let recorded: SessionScope = serde_json::from_str(recorded?).ok()?;
    (crate::module_identity::same_principal(&recorded.owner, &scope.owner)
        && recorded.scope_ref == scope.scope_ref)
        .then_some(recorded)
}

impl super::Store {
    /// Reads every session's record, so it is for when a scope's epoch has changed.
    pub(in crate::runner) fn scope_sessions(
        &self,
        scope: &SessionScope,
    ) -> Result<Vec<ScopeSession>, crate::Error> {
        Ok(self.db.with_read(|conn| {
            // The plain text search rules out nearly every record without parsing it. It looks
            // for the ref as JSON spells it.
            let mut query = conn.prepare_cached(
                "SELECT session_ref, json_extract(record,'$.launch.scope'),
                        json_extract(record,'$.launch.agent')
                 FROM harness_runner_session
                 WHERE CASE WHEN instr(record,json_quote(?1))=0 OR NOT json_valid(record) THEN 0
                       ELSE json_extract(record,'$.launch.scope.ref')=?1 END
                 ORDER BY session_ref",
            )?;
            let rows = query.query_map([&scope.scope_ref], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            })?;
            let mut sessions = Vec::new();
            for row in rows {
                let (session_ref, recorded, agent) = row?;
                if same_scope(recorded.as_deref(), scope).is_some() {
                    sessions.push(ScopeSession { session_ref, agent });
                }
            }
            Ok(sessions)
        })?)
    }

    pub(in crate::runner) fn scope_live_runs(
        &self,
        scope: &SessionScope,
    ) -> Result<Vec<ScopeRun>, crate::Error> {
        Ok(self.db.with_read(|conn| {
            let mut query = conn.prepare_cached(
                "SELECT r.session_ref, r.run_id, json_extract(r.summary,'$.scope')
                 FROM harness_runner_run r INDEXED BY harness_runner_live_run
                 CROSS JOIN harness_runner_session s ON s.session_ref=r.session_ref
                 WHERE json_extract(r.summary,'$.state') IN ('active','pending')
                   AND json_extract(r.summary,'$.scope.ref')=?1
                   AND json_extract(r.summary,'$.lineage')=json_extract(s.record,'$.lineage')
                 ORDER BY r.seq",
            )?;
            let rows = query.query_map([&scope.scope_ref], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            })?;
            let mut runs = Vec::new();
            for row in rows {
                let (session_ref, run_id, recorded) = row?;
                if let Some(scope) = same_scope(recorded.as_deref(), scope) {
                    runs.push(ScopeRun {
                        session_ref,
                        run_id,
                        scope,
                    });
                }
            }
            Ok(runs)
        })?)
    }
}
