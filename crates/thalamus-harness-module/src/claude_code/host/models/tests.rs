use super::*;
use crate::listed_logins::{
    tests::{subscription, StandIn},
    ListedLogins,
};
use crate::runner::host::ModelUnavailable;
use cortexkit_claustrum_client::ListedCredential;
use std::sync::Arc;

/// Claude Code runs on a Claude subscription, or on a company gateway of the model's own
/// provider name.
#[tokio::test]
async fn a_model_is_signed_out_when_its_own_login_is_gone() {
    let (_dir, host) = super::super::tests::host();
    assert!(matches!(
        host.sign_in(PROVIDER).await,
        ModelLogin::Unverified
    ));
    let vault = Arc::new(StandIn::default());
    host.set_logins(ListedLogins::new(vault.clone()));

    let claude = subscription();
    let gateway = ListedCredential {
        id: "gateway:example".into(),
        auth_method: Some(crate::routing::GATEWAY_METHOD.into()),
        categories: vec!["llm-gateway".into()],
        provider_ids: vec!["example-gateway".into()],
        serves: vec!["anthropic".into()],
        ..claude.clone()
    };
    let gone = |row: &ListedCredential| ListedCredential {
        state: "retired".into(),
        ..row.clone()
    };
    let key = ListedCredential {
        auth_method: Some("apikey".into()),
        ..claude.clone()
    };
    let signed_out = || Some(ModelUnavailable::NotSignedIn);
    let ended = ListedCredential {
        state: "locked".into(),
        email: Some("claude@example.invalid".into()),
        ..claude.clone()
    };
    for (rows, claude_is, gateway_is) in [
        (vec![], signed_out(), signed_out()),
        (
            vec![&gone(&claude), &gone(&gateway)],
            signed_out(),
            signed_out(),
        ),
        // The gateway of the module never sends with a plain API key.
        (vec![&key, &gateway], signed_out(), None),
        (vec![&claude], None, signed_out()),
        (
            vec![&ended, &key],
            Some(ModelUnavailable::SignInEnded {
                on: ended.email.clone(),
            }),
            signed_out(),
        ),
    ] {
        vault.list(&rows);
        // A login in the kept listing answers for a minute; a host without one asks.
        let (_dir, host) = super::super::tests::host();
        host.set_logins(ListedLogins::new(vault.clone()));
        assert_eq!(
            host.sign_in(PROVIDER).await.problem(),
            claude_is,
            "{rows:?}"
        );
        assert_eq!(host.sign_in("example-gateway").await.problem(), gateway_is);
        // People sign in to these elsewhere, so a sign-in wouldn't bring them here.
        for vendor in ["openai", "google", "openrouter"] {
            assert_eq!(host.sign_in(vendor).await.problem(), None, "{vendor}");
        }
    }
    vault.list(&[]);
    *vault.refuses.lock().unwrap() = true;
    assert!(matches!(
        host.sign_in(PROVIDER).await,
        ModelLogin::Unverified
    ));
}
