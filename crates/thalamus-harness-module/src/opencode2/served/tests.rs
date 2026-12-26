use super::*;
use crate::opencode2::{Config, Hosts};
use crate::runner::host::{Host, ModelUnavailable};
use crate::vault_relay::{server::Shared, stand_in::StandIn};

fn login(provider: &str, plugin: Option<Plugin>) -> launcher::Login {
    launcher::Login {
        provider: provider.into(),
        method: "vault".into(),
        plugin: plugin.map(|plugin| plugin.id().to_owned()),
    }
}

fn host(root: &Path, hosts: Hosts) -> Opencode2Host {
    let (_, ledger) = crate::tests::open(&root.join("store.db"));
    let config = Config {
        fork_tools: false,
        worker_server: false,
        drain_max_minutes: crate::config::default_drain_max_minutes(),
        executable: root.join("not-executed"),
        plugin: root.to_owned(),
        loader: None,
        providers: json!({}),
        hosts,
    };
    Opencode2Host::new(ledger, config, root)
}

/// A model needs a login of the plugin that signs in to its provider.
#[tokio::test]
async fn a_model_is_signed_out_when_its_plugins_login_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    let hosts = Hosts {
        logins: vec![
            login("anthropic", Some(Plugin::Anthropic)),
            login("google", Some(Plugin::Antigravity)),
            login("google-platform", Some(Plugin::Claustrum)),
            login("elsewhere", None),
            login("configured", Some(Plugin::Claustrum)),
        ],
        auth: [("configured".to_owned(), json!({"type": "api"}))]
            .into_iter()
            .collect(),
        ..Hosts::default()
    };
    let host = host(dir.path(), hosts);
    let vault = StandIn::new();
    let shared = Shared::new(vault.clone());
    let ask = |provider: &str, id: &str| {
        let model = OpenModel {
            provider: provider.into(),
            id: id.into(),
        };
        let host = &host;
        async move { host.model_unavailable(&model).await }
    };
    vault.list_only(&[]);
    assert_eq!(ask("anthropic", "a").await, None, "no relay");
    host.set_vault_relay(HostVault::Relay(HostedRelay::over(&shared)));
    assert_eq!(ask("anthropic", "a").await, None, "nothing was listed yet");
    *host.module.keys.lock().unwrap() = Some(KeyProviders::built_in());

    let signed_out = Some(ModelUnavailable::NotSignedIn);
    for (provider, id, login) in [
        ("anthropic", "a", "oauth:anthropic"),
        ("google", "antigravity-a", "antigravity:google"),
        ("google", "gemini-a", "apikey:google"),
        // The key plugin serves providers that the configured logins don't list.
        ("deepseek", "a", "apikey:deepseek"),
    ] {
        vault.list_only(&[]);
        assert_eq!(ask(provider, id).await, signed_out, "{provider}/{id}");
        vault.list_only(&[login]);
        assert_eq!(ask(provider, id).await, None, "{provider}/{id}");
    }
    vault.list_only(&[]);
    for provider in ["elsewhere", "configured", "opencode"] {
        assert_eq!(ask(provider, "a").await, None, "{provider}");
    }

    let other = Shared::new(vault.clone());
    host.set_vault_relay(HostVault::Relay(HostedRelay::over(&other)));
    vault.list_only(&["oauth:anthropic", "apikey:google"]);
    let ended = vault
        .listing
        .lock()
        .unwrap()
        .replace(r#""state":"active""#, r#""state":"locked""#);
    *vault.listing.lock().unwrap() = ended;
    assert_eq!(
        ask("anthropic", "a").await,
        Some(ModelUnavailable::SignInEnded {
            on: Some("consumer@example.invalid".into())
        })
    );
    assert_eq!(ask("google", "gemini-a").await, signed_out);
}
