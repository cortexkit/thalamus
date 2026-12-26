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
