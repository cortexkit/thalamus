use super::*;

impl Config {
    pub(crate) fn loaded_plugin(&self) -> &std::path::Path {
        self.loader.as_deref().unwrap_or(&self.plugin)
    }

    pub(crate) fn server_providers(&self) -> Value {
        let mut providers = if self.providers.is_object() {
            self.providers.clone()
        } else {
            json!({})
        };
        if self.loader.is_some() {
            // The wildcard must precede the named action: the host's last matching
            // permission wins, including when Code Mode falls back to direct tools.
            providers["permission"] = json!({"*": "deny", "thalamus": "allow"});
        }
        providers
    }
}

impl Opencode2Host {
    #[cfg(test)]
    pub(crate) fn loader_report_for_test(&self, reset: bool) -> Value {
        if reset {
            self.loader.reset();
        }
        self.loader.health().1
    }
    pub(crate) fn loader_location(&self, session: &str) -> Option<String> {
        let attached = self
            .attached
            .lock()
            .unwrap()
            .values()
            .find(|s| s.session.0 == session)
            .map(|s| s.directory.clone());
        attached.or_else(|| {
            let flight = self.forks.flight(session)?;
            self.runner
                .get()?
                .upgrade()?
                .session(&flight.session_ref)
                .ok()
                .flatten()
                .map(|s| s.project_root)
        })
    }

    pub(crate) async fn loader_ready(&self, client: &Client, session: &str) -> Result<(), String> {
        let Some(loader) = &self.config.loader else {
            return Ok(());
        };
        let directory = self
            .loader_location(session)
            .ok_or("no location for the loader readiness check")?;
        if self.loader.reported(&directory) {
            return Ok(());
        }
        let folder = std::fs::canonicalize(loader).map_err(|error| error.to_string())?;
        let listing = client
            .plugins(&directory)
            .await
            .map_err(|error| error.to_string())?;
        if crate::plugin_swap::active(&listing, &folder) {
            Ok(())
        } else {
            Err(format!(
                "loader {} is absent or failed in {directory}",
                folder.display()
            ))
        }
    }
}
