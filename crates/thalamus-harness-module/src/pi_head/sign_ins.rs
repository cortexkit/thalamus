//! Whether Pi can sign in to a model's provider. A Pi that the module starts holds no credential
//! of its own (`pi_hosted::check_agent`): its sign-in packages get every one from the vault.

use super::PiHeadHost;
use crate::{
    management::OpenModel,
    runner::{
        host::ModelLogin,
        key_providers::KeyProviders,
        provider_names::{fleet_provider, native_by_id},
    },
    vault_relay::{share::Plugin, HostedRelay},
};
use std::sync::Mutex;

/// The relay that Pi's sign-in packages read the vault through, and which packages it loads.
/// Not known until the module looked at what a Pi runs with.
#[derive(Default)]
pub(super) struct SignIns(Mutex<Option<(HostedRelay, Vec<Plugin>)>>);

/// The sign-in package that a model's requests get their credential from. `None` for a provider
/// that no known package serves: Pi may have a way of its own.
fn package(model: &OpenModel) -> Option<Plugin> {
    let provider = native_by_id(OpenModel {
        provider: fleet_provider(&model.provider).to_owned(),
        id: model.id.clone(),
    })
    .provider;
    match provider.as_str() {
        "anthropic" => Some(Plugin::Anthropic),
        "openai" => Some(Plugin::OpenAi),
        "google" => Some(Plugin::Antigravity),
        key => KeyProviders::built_in()
            .has(key)
            .then_some(Plugin::Claustrum),
    }
}

impl PiHeadHost {
    pub(crate) fn set_sign_ins(&self, relay: Option<HostedRelay>, packages: Vec<Plugin>) {
        *self.sign_ins.0.lock().unwrap() = relay.map(|relay| (relay, packages));
    }

    /// Why no turn could run on `model`: nothing in the vault signs in to its provider.
    pub(super) async fn sign_in(&self, model: &OpenModel) -> ModelLogin {
        let Some(package) = package(model) else {
            return ModelLogin::Available;
        };
        let relay = {
            let sign_ins = self.sign_ins.0.lock().unwrap();
            let Some((relay, packages)) = sign_ins.as_ref() else {
                return ModelLogin::Unverified;
            };
            if !packages.contains(&package) {
                return ModelLogin::Unverified;
            }
            relay.clone()
        };
        relay.check_login(&[package], &model.provider).await
    }
}

#[cfg(test)]
mod tests;
