use super::*;

impl Runner {
    /// Render the tools the session currently offers, not a proposed plan change's tools.
    /// Read without waiting for recovery: host setup waits for these registrations,
    /// while recovery may itself wait for host setup. Unreadable records are omitted.
    pub(crate) fn loader_registrations(
        &self,
        harness: &str,
        location: Option<&str>,
        native: Option<&str>,
    ) -> Result<Vec<Value>, &'static str> {
        let mut sessions = Vec::new();
        for reference in self.store.session_refs().map_err(|_| "shim_unavailable")? {
            let Ok(Some(record)) = self.session(&reference) else {
                continue;
            };
            let Some(host) = &record.host else {
                continue;
            };
            if record.ended_reason.is_some()
                || record.expired_at.is_some()
                || record.harness != harness
                || location.is_some_and(|location| record.project_root != location)
                || native.is_some_and(|native| host.id.0 != native)
                || self
                    .live_native_session(harness, &host.id.0)
                    .map_err(|_| "shim_unavailable")?
                    .as_deref()
                    != Some(&reference)
            {
                continue;
            }
            let Ok(surface) = self.surface_on_record(&reference) else {
                continue;
            };
            sessions.push(crate::plugin_swap::registration(&host.id.0, &surface));
        }
        Ok(sessions)
    }
}
