use super::*;
use crate::listed_logins::{
    tests::{subscription, StandIn},
    ListedLogins,
};
use cortexkit_claustrum_client::ListedCredential;

#[tokio::test]
async fn a_google_model_is_signed_out_without_an_active_antigravity_login() {
    let login = ListedCredential {
        id: "antigravity:google".into(),
        auth_method: Some("antigravity".into()),
        refresh_adapter: Some("antigravity".into()),
        categories: vec!["llm-provider".into()],
        ..subscription()
    };
    let retired = ListedCredential {
        state: "retired".into(),
        ..login.clone()
    };
    let key = ListedCredential {
        auth_method: Some("apikey".into()),
        refresh_adapter: None,
        credential_type: "apikey".into(),
        provider_ids: vec!["google".into()],
        ..login.clone()
    };
    let ended = ListedCredential {
        state: "locked".into(),
        email: Some("google@example.invalid".into()),
        ..login.clone()
    };
    let model = |provider: &str| OpenModel {
        provider: provider.into(),
        id: "example-model".into(),
    };
    for (rows, away, expected) in [
        (vec![&login], false, None),
        (vec![], false, Some(ModelUnavailable::NotSignedIn)),
        (
            vec![&retired, &key],
            false,
            Some(ModelUnavailable::NotSignedIn),
        ),
        (vec![], true, None),
        (
            vec![&ended, &key],
            false,
            Some(ModelUnavailable::SignInEnded {
                on: ended.email.clone(),
            }),
        ),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let (_, ledger) = crate::tests::open(&temp.path().join("store.db"));
        let config = Config {
            executable: Default::default(),
            version: crate::antigravity::PINNED_VERSION.into(),
            gateway: true,
        };
        let host = AntigravityHost::new(ledger, config, temp.path());
        assert_eq!(host.model_unavailable(&model("google")).await, None);
        let vault = Arc::new(StandIn::default());
        vault.list(&rows);
        *vault.refuses.lock().unwrap() = away;
        host.set_logins(ListedLogins::new(vault));
        let answer = host.model_unavailable(&model("google")).await;
        assert_eq!(answer, expected, "{rows:?} {away}");
        assert_eq!(host.model_unavailable(&model("elsewhere")).await, None);
    }
}
