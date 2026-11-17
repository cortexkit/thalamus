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
        match self.loader.readiness(&directory) {
            Some(true) => return Ok(()),
            Some(false) => {
                return Err(format!(
                    "loader has no usable plugin version in {directory}"
                ))
            }
            None => {}
        }
        let folder = std::fs::canonicalize(loader).map_err(|error| error.to_string())?;
        let listing = client
            .plugins(&directory)
            .await
            .map_err(|error| error.to_string())?;
        // A report may arrive while the listing is being read. It still outranks the
        // listing, which proves only that the loader itself was loaded.
        if self
            .loader
            .readiness(&directory)
            .unwrap_or_else(|| crate::plugin_swap::active(&listing, &folder))
        {
            Ok(())
        } else {
            Err(format!(
                "loader {} is absent or failed in {directory}",
                folder.display()
            ))
        }
    }

    /// [`Self::loader_ready`], asked again until `limit` passes. A hand-over that finds
    /// its folder not ready waits in the runner's unavailable-host queue, but a fork's
    /// question can't: a person is waiting on the call. The common case is a server
    /// started since the folder was last used. The first check's plugin listing is what
    /// makes that server load the folder, so the loader has not reported its version yet,
    /// and it does within a second or two.
    pub(crate) async fn loader_ready_within(
        &self,
        client: &Client,
        session: &str,
        limit: std::time::Duration,
    ) -> Result<(), String> {
        let deadline = tokio::time::Instant::now() + limit;
        loop {
            let error = match self.loader_ready(client, session).await {
                Ok(()) => return Ok(()),
                Err(error) => error,
            };
            if tokio::time::Instant::now() >= deadline {
                return Err(error);
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::prompt_tests::{host, request, server};
    use super::*;
    use crate::runner::host::{HandoverError, Host};

    #[tokio::test]
    async fn a_fork_waits_for_a_folder_the_server_is_still_loading() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("index.ts"), "export default {};").unwrap();
        let host = Arc::new(host(root.path(), true));
        let loading =
            json!({"data":[{"source":{"path":root.path()}, "state":{"status":"loading"}}]});
        let server = server(vec![(200, loading); 64]).await;
        let report = |host: &Opencode2Host| {
            host.loader.hear(
                "/project",
                &[
                    ("x-thalamus-loader".into(), "opencode2-loader/1".into()),
                    ("x-thalamus-plugin".into(), "wanted".into()),
                ],
            )
        };
        // A single readiness check refuses while the folder is loading.
        assert!(host
            .loader_ready(&server.client, "ses_prompt")
            .await
            .is_err());
        let reporter = {
            let host = host.clone();
            tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                report(&host);
            })
        };
        host.loader_ready_within(
            &server.client,
            "ses_prompt",
            std::time::Duration::from_secs(5),
        )
        .await
        .unwrap();
        reporter.await.unwrap();
    }

    #[tokio::test]
    async fn a_fork_is_refused_when_the_folder_never_reports_within_its_limit() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("index.ts"), "export default {};").unwrap();
        let host = host(root.path(), true);
        let loading =
            json!({"data":[{"source":{"path":root.path()}, "state":{"status":"loading"}}]});
        let server = server(vec![(200, loading); 64]).await;
        let started = std::time::Instant::now();
        assert!(host
            .loader_ready_within(
                &server.client,
                "ses_prompt",
                std::time::Duration::from_millis(600)
            )
            .await
            .is_err());
        assert!(started.elapsed() >= std::time::Duration::from_millis(600));
    }

    #[tokio::test]
    async fn plugin_loader_unusable_reports_override_an_active_listing_until_recovery() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("index.ts"), "export default {};").unwrap();
        let host = host(root.path(), true);
        let listing =
            json!({"data":[{"source":{"path":root.path()}, "state":{"status":"active"}}]});
        let server = server(vec![(200, listing); 8]).await;
        let client = server.client.clone();
        host.seams
            .launch
            .set(Box::new(move || Ok(client.clone())))
            .ok()
            .unwrap();
        assert!(host
            .loader_ready(&server.client, "ses_prompt")
            .await
            .is_ok());
        for (version, failed) in [("none", "wanted"), ("wanted", "wanted")] {
            host.loader.hear(
                "/project",
                &[
                    ("x-thalamus-loader".into(), "opencode2-loader/1".into()),
                    ("x-thalamus-plugin".into(), version.into()),
                    ("x-thalamus-plugin-failed".into(), failed.into()),
                ],
            );
            assert!(
                host.loader_ready(&server.client, "ses_prompt")
                    .await
                    .is_err(),
                "{version} was ready"
            );
            assert!(matches!(
                host.hand_over("head", request()).await,
                Err(HandoverError::HostNotReady)
            ));
            assert!(host
                .ledger
                .lock()
                .unwrap()
                .record(&request().delivery_id)
                .unwrap()
                .is_none());
            host.loader.reset();
            assert!(host
                .loader_ready(&server.client, "ses_prompt")
                .await
                .is_err());
        }
        host.loader.hear(
            "/project",
            &[
                ("x-thalamus-loader".into(), "opencode2-loader/1".into()),
                ("x-thalamus-plugin".into(), "old-working".into()),
                ("x-thalamus-plugin-failed".into(), "wanted".into()),
            ],
        );
        assert!(host
            .loader_ready(&server.client, "ses_prompt")
            .await
            .is_ok());
        host.loader.hear(
            "/project",
            &[
                ("x-thalamus-loader".into(), "opencode2-loader/1".into()),
                ("x-thalamus-plugin".into(), "wanted".into()),
            ],
        );
        assert!(host
            .loader_ready(&server.client, "ses_prompt")
            .await
            .is_ok());
        assert_eq!(
            server.asked.lock().unwrap().len(),
            1,
            "a listing overruled a report"
        );
        let legacy_root = tempfile::tempdir().unwrap();
        let legacy = super::super::prompt_tests::host(legacy_root.path(), false);
        assert!(legacy
            .loader_ready(&server.client, "unknown-session")
            .await
            .is_ok());
        assert_eq!(server.asked.lock().unwrap().len(), 1);
    }
}
