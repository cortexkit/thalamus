//! What a server's own model list says: which models a folder offers, with their limits and inputs.

use super::*;

impl Opencode2Host {
    /// Learn from a folder's catalog only after its plugins have settled. The private
    /// launch file describes the server we reached, including when a failed sign-in plugin
    /// update left the earlier configuration in place. The read waits until one of
    /// `providers` has models in the catalog, unless the server was started with none of
    /// them: then none can ever appear, and nothing is learned.
    pub(super) async fn learn_models(
        &self,
        directory: &str,
        providers: &[&str],
    ) -> Result<(), crate::runner::host::ModelsUnknown> {
        use crate::runner::host::ModelsUnknown;

        let client = self.client().await.map_err(|error| {
            if machine_config::is_refusal(&error) {
                ModelsUnknown::LaunchRefused(error)
            } else {
                tracing::warn!(target: "opencode2", %directory, ?providers, %error,
                    "the server's model list couldn't be read");
                ModelsUnknown::Unavailable
            }
        })?;
        let read = async {
            let settings = self.catalog_settings()?;
            if !can_offer_one_of(&settings, providers) {
                return Ok(Vec::new());
            }
            let plugins = settings["plugin"]
                .as_array()
                .ok_or("no launch plugin list")?;
            let (mut models, plugins) = read_models(
                &client,
                directory,
                plugins,
                providers,
                thalamus_harness_opencode::v2::MODEL_READ_BUDGET,
            )
            .await?;
            // A saved plan can name a model the published list leaves out.
            catalog_compat::check_rows(&mut models, &settings, &plugins);
            Ok::<_, String>(models)
        };
        let models = read.await.map_err(|error| {
            tracing::warn!(target: "opencode2", %directory, ?providers, %error,
                "the server's model list couldn't be read");
            ModelsUnknown::Unavailable
        })?;
        let mut limits = self.limits.lock().unwrap();
        let mut inputs = self.inputs.lock().unwrap();
        let mut listed = self.listed.lock().unwrap();
        for info in models {
            let Some(provider) = info["providerID"].as_str() else {
                continue;
            };
            let ids = [info["id"].as_str(), info["modelID"].as_str()];
            for id in ids.into_iter().flatten() {
                let wanted = ModelInFolder::new(directory, provider, id);
                listed.insert(wanted.clone());
                if let (Some(context), Some(output)) = (
                    info["limit"]["context"].as_u64(),
                    info["limit"]["output"].as_u64(),
                ) {
                    limits.insert(wanted.clone(), (context, output));
                }
                if let Some(input) = info["capabilities"]["input"].as_array() {
                    let input = input
                        .iter()
                        .filter_map(|kind| kind.as_str().map(str::to_owned))
                        .collect();
                    inputs.insert(wanted, input);
                }
            }
        }
        Ok(())
    }

    pub(super) fn catalog_settings(&self) -> Result<Value, String> {
        let bytes = std::fs::read(self.state_dir.join("opencode.json"))
            .map_err(|error| error.to_string())?;
        serde_json::from_slice(&bytes).map_err(|error| error.to_string())
    }

    /// Wait for this server's plugins in a module-owned directory. The launcher disables
    /// project config, so the catalog doesn't depend on the session's working directory. Answers
    /// the directory, the launch settings and the server's list of its plugins.
    pub(crate) async fn settle_served_models<'a>(
        &'a self,
        client: &Client,
    ) -> Result<(&'a str, Value, Value), String> {
        let settings = self.catalog_settings()?;
        let plugins = settings["plugin"]
            .as_array()
            .ok_or("no launch plugin list")?;
        let directory = self
            .state_dir
            .to_str()
            .ok_or("server directory is not UTF-8")?;
        let settle = async {
            loop {
                if let Some(listing) = settled_plugins(client, directory, plugins).await? {
                    return Ok::<_, thalamus_harness_opencode::http::ClientError>(listing);
                }
                tokio::time::sleep(MODEL_POLL).await;
            }
        };
        let listing =
            tokio::time::timeout(thalamus_harness_opencode::v2::MODEL_READ_BUDGET, settle)
                .await
                .map_err(|_| "the server's plugins didn't settle within the model read budget")?
                .map_err(|error| error.to_string())?;
        Ok((directory, settings, listing))
    }
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct ModelInFolder {
    directory: String,
    provider: String,
    id: String,
}

impl ModelInFolder {
    pub(super) fn new(directory: &str, provider: &str, id: &str) -> Self {
        Self {
            directory: directory.into(),
            provider: provider.into(),
            id: id.into(),
        }
    }
}

pub(crate) const MODEL_POLL: std::time::Duration = std::time::Duration::from_millis(200);

/// The server's list of its plugins, once each of the `configured` ones has loaded or failed.
async fn settled_plugins(
    client: &Client,
    directory: &str,
    configured: &[Value],
) -> Result<Option<Value>, thalamus_harness_opencode::http::ClientError> {
    let listing = client.plugins(directory).await?;
    let plugins = listing["data"]
        .as_array()
        .ok_or(thalamus_harness_opencode::http::ClientError::InvalidResponse)?;
    // Configured entries are canonical file URIs. Match the inventory by source path:
    // a plugin that failed to load may not have declared its id.
    let settled = configured.iter().all(|uri| {
        plugins.iter().any(|plugin| {
            matches!(
                plugin["state"]["status"].as_str(),
                Some("active" | "failed")
            ) && plugin["source"]["path"].as_str().is_some_and(|path| {
                launcher::file_uri(std::path::Path::new(path)).is_ok_and(|path| *uri == path)
            })
        })
    });
    Ok(settled.then_some(listing))
}

/// Whether a server started with the launch file `settings` can ever list models of one of
/// `providers`: OpenCode loads no provider outside `enabled_providers`, whichever plugin
/// registers it. A launch file without that list rules none out.
fn can_offer_one_of(settings: &Value, providers: &[&str]) -> bool {
    let Some(enabled) = settings["enabled_providers"].as_array() else {
        return true;
    };
    enabled
        .iter()
        .filter_map(Value::as_str)
        .any(|enabled| providers.contains(&enabled))
}

/// The server's models, with the list of the plugins that answered for them.
async fn read_models(
    client: &Client,
    directory: &str,
    configured: &[Value],
    providers: &[&str],
    budget: std::time::Duration,
) -> Result<(Vec<Value>, Value), String> {
    let poll = async {
        let mut first_error = None;
        loop {
            let read = async {
                let Some(plugins) = settled_plugins(client, directory, configured).await? else {
                    return Ok::<_, thalamus_harness_opencode::http::ClientError>(None);
                };
                let models = client.models(directory).await?;
                // A plugin can finish setup before it registers its provider. Absence
                // is definitive only once one of the providers has models in the catalog.
                Ok(models
                    .iter()
                    .any(|row| {
                        row["providerID"]
                            .as_str()
                            .is_some_and(|provider| providers.contains(&provider))
                    })
                    .then_some((models, plugins)))
            };
            match read.await {
                Ok(Some(models)) => return Ok(models),
                Ok(None) => first_error = None,
                Err(error) => {
                    if let Some(first) = first_error.replace(error.to_string()) {
                        return Err(format!("{error} (first read: {first})"));
                    }
                    continue;
                }
            }
            tokio::time::sleep(MODEL_POLL).await;
        }
    };
    tokio::time::timeout(budget, poll).await.map_err(|_| {
        "the plugins or provider did not become ready within the model read budget".to_owned()
    })?
}
