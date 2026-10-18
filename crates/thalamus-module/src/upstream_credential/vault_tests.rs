use super::*;
use cortexkit_claustrum_client::{
    ClaustrumCredentialResolver, CredentialGetTarget, CredentialResolverFuture,
};
use serde_json::{json, Value};

const TOKEN: &str = "e30.eyJjaGF0Z3B0X2FjY291bnRfaWQiOiJhIn0.synthetic-token-signature";
const REFRESH: &str = "synthetic-refresh-token-never-retain";

struct Target;
impl CredentialGetTarget for Target {
    fn credential_get<'a>(
        &'a self,
        _: &'a str,
        _: Option<u64>,
        _: bool,
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async { panic!("handle access is forbidden") })
    }

    fn credential_list_scoped(
        &self,
    ) -> CredentialResolverFuture<'_, Result<Value, CredentialResolverError>> {
        Box::pin(async {
            Ok(json!({"result": {
                "credentials": [{
                    "id": "chatgpt-a", "account_id": "a", "categories": ["openai-native"],
                    "type": "oauth", "serves": ["openai"], "provider_ids": ["openai"],
                    "auth_method": "chatgpt", "state": "active", "record_version": 1,
                    "operations": ["read"], "plan_tier": "pro_200", "plan_tier_source": "operator",
                    "payload": TOKEN, "access_token": TOKEN, "refresh_token": REFRESH,
                    "secret_extra": REFRESH
                }],
                "view": "typed-view", "grant_tuples": []
            }}))
        })
    }

    fn credential_get_scoped_with_min_ttl<'a>(
        &'a self,
        _: &'a str,
        _: u64,
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async {
            Ok(json!({"result": {
                "payload": TOKEN.as_bytes(), "record_version": 1,
                "account_id": "a", "expires_at_ms": 600_001
            }}))
        })
    }
}

struct ZeroClock;
impl Clock for ZeroClock {
    fn now_ms(&self) -> u64 {
        0
    }
}

#[tokio::test]
async fn typed_codex_roster_and_cached_credentials_debug_never_show_tokens() {
    let resolver = Arc::new(ClaustrumCredentialResolver::with_target(
        Arc::new(Target),
        0,
    ));
    let listing = resolver.list_scoped().await.unwrap();
    assert_eq!(listing.credentials.len(), 1);
    assert!(listing.undecodable_credentials.is_empty());
    assert_eq!(listing.credentials[0].plan_tier.as_deref(), Some("pro_200"));
    assert_eq!(
        listing.credentials[0].plan_tier_source.as_deref(),
        Some("operator")
    );

    let vault = VaultClient::new(resolver, Arc::new(ZeroClock), false, 120_000);
    let (rows, _) = vault.codex_roster(false).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].plan_tier.as_deref(), Some("pro_200"));
    let lease = vault.codex_read("chatgpt-a", false).await.unwrap();
    let roster = vault.codex_roster.lock().await;
    let slots = vault.codex_leases.lock().await;
    let cached = slots.get("chatgpt-a").unwrap().lock().await;
    assert_eq!(
        cached.as_ref().unwrap().credential.expose(),
        TOKEN.as_bytes()
    );
    for debug in [
        format!("{listing:?}"),
        format!("{rows:?}"),
        format!("{roster:?}"),
        format!("{cached:?}"),
        format!("{lease:?}"),
    ] {
        assert!(!debug.contains(TOKEN), "access token leaked in Debug");
        assert!(!debug.contains(REFRESH), "refresh token leaked in Debug");
    }
}
