use super::*;
use crate::runner::host::{Host, ModelUnavailable};
use crate::vault_relay::{server::Shared, stand_in::StandIn};

fn model(provider: &str, id: &str) -> OpenModel {
    OpenModel {
        provider: provider.into(),
        id: id.into(),
    }
}

/// Each model needs the login that its own sign-in package uses, by the fleet's name of its
/// provider as well as by Pi's.
#[tokio::test]
async fn a_model_is_signed_out_when_its_packages_login_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    let (_, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let host = PiHeadHost::new(ledger).unwrap();
    let claude = model("anthropic", "claude-example");
    assert_eq!(
        host.model_unavailable(&claude).await,
        None,
        "not looked yet"
    );

    let vault = StandIn::new();
    let models = [
        (claude.clone(), "oauth:anthropic"),
        (model("openai", "gpt-example"), "chatgpt:openai"),
        (model("openai-codex", "gpt-example"), "chatgpt:openai"),
        (model("openai-platform", "gpt-example"), "apikey:openai"),
        (model("google", "antigravity-example"), "antigravity:google"),
        (model("google", "gemini-example"), "apikey:google"),
        (model("google-platform", "gemini-example"), "apikey:google"),
        (model("deepseek", "example"), "apikey:deepseek"),
    ];
    let signed_out = Some(ModelUnavailable::NotSignedIn);
    for (model, login) in &models {
        // No earlier listing answers for this one.
        let shared = Shared::new(vault.clone());
        host.set_sign_ins(Some(HostedRelay::over(&shared)), Plugin::ALL.to_vec());
        vault.list_only(&[]);
        assert_eq!(host.model_unavailable(model).await, signed_out, "{model:?}");
        vault.list_only(&[*login]);
        let ended = vault
            .listing
            .lock()
            .unwrap()
            .replace(r#""state":"active""#, r#""state":"locked""#);
        *vault.listing.lock().unwrap() = ended;
        let expected = match *login {
            "oauth:anthropic" => ModelUnavailable::SignInEnded {
                on: Some("consumer@example.invalid".into()),
            },
            "chatgpt:openai" | "antigravity:google" => ModelUnavailable::SignInEnded { on: None },
            _ => ModelUnavailable::NotSignedIn,
        };
        assert_eq!(
            host.model_unavailable(model).await,
            Some(expected),
            "{model:?}"
        );
        vault.list_only(&[*login]);
        assert_eq!(host.model_unavailable(model).await, None, "{model:?}");
    }

    let shared = Shared::new(vault.clone());
    vault.list_only(&[]);
    let relay = Some(HostedRelay::over(&shared));
    host.set_sign_ins(relay.clone(), Plugin::ALL.to_vec());
    // Pi may have a way of its own to a provider that no known package serves.
    assert_eq!(host.model_unavailable(&model("elsewhere", "a")).await, None);
    host.set_sign_ins(relay, vec![Plugin::OpenAi]);
    assert_eq!(host.model_unavailable(&claude).await, None, "not loaded");
    host.set_sign_ins(None, Plugin::ALL.to_vec());
    assert_eq!(host.model_unavailable(&claude).await, None, "no relay");
}
