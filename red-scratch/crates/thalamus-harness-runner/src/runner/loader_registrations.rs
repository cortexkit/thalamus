use super::*;

impl Runner {
    /// Render the tools the session currently offers, not a proposed plan change's tools.
    /// Read without waiting for recovery: host setup waits for these registrations,
    /// while recovery may itself wait for host setup. Unreadable records are omitted.
    pub fn loader_registrations(
        &self,
        harness: &str,
        location: Option<&str>,
        native: Option<&str>,
    ) -> Result<Vec<Value>, &'static str> {
        // Candidates come from the in-memory index of live host sessions, which holds the
        // harness, host id and folder of each. Reading every stored record instead cost a
        // decode of each of the store's sessions, ended ones included, per plugin start.
        let candidates = match native {
            Some(native) => self
                .live_native_session(harness, native)
                .map_err(|_| "shim_unavailable")?
                .into_iter()
                .collect(),
            None => self.store.live_sessions_in_folder(harness, location),
        };
        let mut sessions = Vec::new();
        for reference in candidates {
            #[cfg(any(test, feature = "test-seams"))]
            super::tests_sweep_cost::count("loader registration record read", 1);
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
            sessions.push(super::loader_registrations::registration(
                &host.id.0, &surface,
            ));
        }
        Ok(sessions)
    }
}

/// The loader registration of `session`'s tool `surface`: its tools and the names it allows.
pub fn registration(session: &str, surface: &Value) -> Value {
    let tools = surface["tools"].as_array().cloned().unwrap_or_default();
    let allowed: Vec<&str> = tools
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    json!({"session_id":session, "tools":tools, "allowed":allowed})
}

#[cfg(test)]
mod tests {
    use crate::runner::stand_in::{fixture, owner};
    use serde_json::json;

    /// A plugin starting in a folder gets that folder's live sessions, and the module
    /// reads only their records: not those of ended sessions, nor of other folders.
    #[tokio::test]
    async fn registrations_read_only_the_folders_live_sessions() {
        let f = fixture();
        let reference = owner().session_ref().unwrap();
        f.call(
            &owner(),
            "session.send",
            json!({"prompt":"hello","send_id":"loader"}),
        )
        .await
        .unwrap();
        let record = f.runner.session(&reference).unwrap().unwrap();
        for at in 0..20 {
            let mut other = record.clone();
            other.host.as_mut().unwrap().id.0 = format!("other-native-{at}");
            if at % 2 == 0 {
                other.ended_reason = Some("expired".into());
            } else {
                other.project_root = format!("/elsewhere/{at}");
            }
            let other_ref = format!("{reference}-other-{at}");
            f.runner
                .store
                .write(&other_ref, |tx| tx.put_session(&other, 1))
                .unwrap();
        }
        let (registrations, reads) =
            super::super::tests_sweep_cost::count_work("loader registration record read", || {
                f.runner
                    .loader_registrations(&record.harness, Some(&record.project_root), None)
                    .unwrap()
            });
        assert_eq!(registrations.len(), 1);
        assert_eq!(
            reads, 1,
            "a registration read a record outside its folder's live sessions"
        );
    }
}
