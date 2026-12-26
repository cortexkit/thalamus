//! The models that a running server offers: of the providers it was started with, those that a
//! sign-in plugin can put a login on requests for.

use super::{catalog_compat, installed, launcher, Client, Opencode2Host, MODEL_POLL};
use crate::management::OpenModel;
use crate::runner::{
    host::ModelLogin, key_providers::KeyProviders, provider_names::native_by_id, serves,
};
use crate::vault_relay::{share::Plugin, HostVault, HostedRelay};
use cortexkit_role_llm_runner::serves::ServesEntry;
use serde_json::{json, Value};
use std::{collections::BTreeSet, path::Path};

pub(super) async fn read_catalog(
    host: &Opencode2Host,
    client: &Client,
) -> Result<Vec<ServesEntry>, String> {
    let (directory, settings, plugins) = host.settle_served_models(client).await?;
    let enabled = settings["enabled_providers"]
        .as_array()
        .ok_or("no launch enabled provider list")?
        .iter()
        .map(|id| id.as_str().ok_or("invalid launch provider id"))
        .collect::<Result<BTreeSet<_>, _>>()?;
    let keys = signed_providers(&settings, &plugins);
    *host.module.keys.lock().unwrap() = Some(keys.clone());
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
    catalog_compat::check(&mut list, &settings, &plugins);
    Ok(list)
}

/// The API-key providers that the running server's own key plugin serves. The plugin can be
/// replaced in a running server, so its folder comes from the server's list `plugins`.
fn signed_providers(settings: &Value, plugins: &Value) -> KeyProviders {
    let configured = settings["plugin"].as_array().map_or(&[][..], Vec::as_slice);
    let folder = plugins["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|plugin| plugin["source"]["path"].as_str())
        .map(Path::new)
        .filter(|path| Plugin::from_path(path) == Some(Plugin::Claustrum))
        .find(|path| launcher::file_uri(path).is_ok_and(|uri| configured.contains(&json!(uri))));
    folder.map_or_else(KeyProviders::built_in, installed::key_providers)
}

impl Opencode2Host {
    /// Whether the vault is known to hold nothing that `provider` could sign in with.
    fn without_login(&self, provider: &str, keys: &KeyProviders) -> bool {
        let plugins = self.sign_in_plugins(provider, keys);
        self.relay().zip(plugins).is_some_and(|(relay, plugins)| {
            plugins
                .iter()
                .all(|plugin| relay.has_no_login(*plugin, provider))
        })
    }

    fn relay(&self) -> Option<&HostedRelay> {
        self.module.vault_relay.get().and_then(HostVault::relay)
    }

    /// The sign-in plugins whose logins `provider` is used with. `None` when it can also be
    /// used without one of the vault's, or nobody knows with what.
    fn sign_in_plugins(&self, provider: &str, keys: &KeyProviders) -> Option<Vec<Plugin>> {
        let hosts = &self.config.hosts;
        let mut logins = hosts
            .logins
            .iter()
            .filter(|login| login.provider == provider)
            .peekable();
        if logins.peek().is_none() && keys.has(provider) {
            // The key plugin that was installed since knows more providers.
            return Some(vec![Plugin::Claustrum]);
        }
        if hosts.auth.contains_key(provider) || logins.peek().is_none() {
            return None;
        }
        logins
            .map(|login| login.plugin.as_deref().and_then(Plugin::from_id))
            .collect()
    }

    /// Why no turn could run on `model`: nothing in the vault signs in to its provider. The
    /// key plugin's providers are known once a server's models were listed.
    pub(super) async fn sign_in(&self, model: &OpenModel) -> ModelLogin {
        let provider = native_by_id(model.clone()).provider;
        let plugins = {
            let keys = self.module.keys.lock().unwrap();
            let Some(keys) = keys.as_ref() else {
                return ModelLogin::Unverified;
            };
            let Some(plugins) = self.sign_in_plugins(&provider, keys) else {
                return ModelLogin::Available;
            };
            plugins
        };
        let Some(relay) = self.relay() else {
            return ModelLogin::Unverified;
        };
        relay.check_login(&plugins, &provider).await
    }
}

#[cfg(test)]
mod tests;
