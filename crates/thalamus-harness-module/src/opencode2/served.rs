//! The models that a running server offers: of the providers it was started with, those that a
//! sign-in plugin can put a login on requests for.

use super::{catalog_compat, installed, launcher, Client, Opencode2Host, MODEL_POLL};
use crate::runner::{key_providers::KeyProviders, serves};
use crate::vault_relay::share::Plugin;
use cortexkit_role_llm_runner::serves::ServesEntry;
use serde_json::{json, Value};
use std::{collections::BTreeSet, path::Path};

pub(super) async fn read_catalog(
    host: &Opencode2Host,
    client: &Client,
) -> Result<Vec<ServesEntry>, String> {
    let (directory, settings) = host.settle_served_models(client).await?;
    let enabled = settings["enabled_providers"]
        .as_array()
        .ok_or("no launch enabled provider list")?
        .iter()
        .map(|id| id.as_str().ok_or("invalid launch provider id"))
        .collect::<Result<BTreeSet<_>, _>>()?;
    let keys = signed_providers(client, directory, &settings).await?;
    let mut list = serves::wait_for_providers(
        &enabled,
        &keys,
        MODEL_POLL,
        |provider| host.without_login(provider, &keys),
        || async {
            let rows = client.models(directory).await?;
            host.note_listed(&rows);
            Ok::<_, thalamus_harness_opencode::http::ClientError>(rows)
        },
    )
    .await?;
    catalog_compat::check(&mut list, client, directory, &settings)
        .await
        .map_err(|error| error.to_string())?;
    Ok(list)
}

/// The API-key providers that the running server's own key plugin serves. The plugin can be
/// replaced in a running server, so its folder is asked of the server.
async fn signed_providers(
    client: &Client,
    directory: &str,
    settings: &Value,
) -> Result<KeyProviders, String> {
    let listing = client.plugins(directory).await;
    let listing = listing.map_err(|error| error.to_string())?;
    let configured = settings["plugin"].as_array().map_or(&[][..], Vec::as_slice);
    let folder = listing["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|plugin| plugin["source"]["path"].as_str())
        .map(Path::new)
        .filter(|path| Plugin::from_path(path) == Some(Plugin::Claustrum))
        .find(|path| launcher::file_uri(path).is_ok_and(|uri| configured.contains(&json!(uri))));
    Ok(folder.map_or_else(KeyProviders::built_in, installed::key_providers))
}

impl Opencode2Host {
    /// Whether the vault is known to hold nothing that `provider` could sign in with.
    fn without_login(&self, provider: &str, keys: &KeyProviders) -> bool {
        let Some(relay) = self
            .module
            .vault_relay
            .get()
            .and_then(crate::vault_relay::HostVault::relay)
        else {
            return false;
        };
        let hosts = &self.config.hosts;
        let mut logins = hosts
            .logins
            .iter()
            .filter(|login| login.provider == provider)
            .peekable();
        if logins.peek().is_none() && keys.has(provider) {
            // The key plugin that was installed since knows more providers.
            return relay.has_no_login(Plugin::Claustrum, provider);
        }
        !hosts.auth.contains_key(provider)
            && logins.peek().is_some()
            && logins.all(|login| {
                let plugin = login.plugin.as_deref().and_then(Plugin::from_id);
                plugin.is_some_and(|plugin| relay.has_no_login(plugin, provider))
            })
    }
}
