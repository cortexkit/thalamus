//! A test build's way to point Claude Code's gateway at a stand-in model.
//!
//! This file is compiled only with the `test-support` feature, so a shipped build holds
//! no code that reads [`UPSTREAM_ENV`]. When a test build's environment names a loopback
//! address there, the gateway sends every model request to that address over plain HTTP
//! and signs it with the one fixed test subscription [`StandInVault`] lists, in place of
//! Anthropic and the module's vault. The real-routing test uses a separate setting:
//! it keeps the vault resolver to exercise scoped reads, but the upstream allowlist
//! contains only the fixture's synthetic credential IDs.

use super::{Upstream, Vault};
use cortexkit_claustrum_client::{
    CredentialErrorClass, CredentialResolver, CredentialResolverError, CredentialResolverFuture,
    ListedCredential, ResolvedCredential, ScopedCredentialListing,
};
use std::{net::SocketAddr, sync::Arc};

/// The variable naming the stand-in model's loopback `ip:port`.
pub const UPSTREAM_ENV: &str = "THALAMUS_TEST_CLAUDE_CODE_UPSTREAM";
const FIXTURE_UPSTREAM_ENV: &str = "THALAMUS_TEST_CLAUDE_ROUTING_UPSTREAM";
const FIXTURE_KEYS: [&str; 3] = [
    "apikey:anthropic:thalamus-fixture-initial",
    "apikey:anthropic:thalamus-fixture-approved",
    "apikey:anthropic:thalamus-fixture-replacement",
];

pub(crate) fn is_fixture_key(row: &ListedCredential) -> bool {
    std::env::var_os(FIXTURE_UPSTREAM_ENV).is_some()
        && row.auth_method.as_deref() == Some("apikey")
        && FIXTURE_KEYS.contains(&row.id.as_str())
}

/// Keep the daemon vault resolver, but accept only named synthetic test credentials
/// for the direct Anthropic endpoint. The fixture never exposes a company gateway.
pub(crate) fn with_fixture_vault(
    resolver: Arc<dyn CredentialResolver>,
) -> Result<Option<(Upstream, Vault)>, String> {
    const ENV: &str = FIXTURE_UPSTREAM_ENV;
    let Some(authority) = std::env::var_os(ENV) else {
        return Ok(None);
    };
    let authority = authority
        .to_str()
        .ok_or_else(|| format!("{ENV} isn't UTF-8"))?;
    let upstream = loopback(ENV, authority)?;
    let source = super::credential::TestUpstreams(
        FIXTURE_KEYS
            .into_iter()
            .map(|id| (id.to_owned(), upstream.clone()))
            .collect(),
    );
    Ok(Some((
        upstream,
        Vault::new(resolver).with_test_upstreams(source),
    )))
}

/// The one subscription the stand-in vault lists: its credential id, its account and the
/// token every request sent to the stand-in carries.
pub const CREDENTIAL_ID: &str = "oauth:anthropic:stand-in";
pub const ACCOUNT_ID: &str = "acct-stand-in";
pub const TOKEN: &str = "thalamus-stand-in-token";

/// The stand-in's upstream and vault when the environment names a stand-in, `None` when it
/// doesn't, and an error when it names anything but a loopback IP address and port.
pub fn from_environment() -> Result<Option<(Upstream, Vault)>, String> {
    match std::env::var_os(UPSTREAM_ENV) {
        None => Ok(None),
        Some(value) => {
            let value = value
                .into_string()
                .map_err(|_| format!("{UPSTREAM_ENV} isn't UTF-8"))?;
            ends(&value).map(Some)
        }
    }
}

/// Plain HTTP to the stand-in at `authority`, with the stand-in vault. Only a loopback IP
/// address and port is taken: a host name could resolve anywhere, and the stand-in's
/// requests must never leave the machine.
pub fn ends(authority: &str) -> Result<(Upstream, Vault), String> {
    Ok((
        loopback(UPSTREAM_ENV, authority)?,
        Vault::new(Arc::new(StandInVault)),
    ))
}

fn loopback(variable: &str, authority: &str) -> Result<Upstream, String> {
    let address: SocketAddr = authority.parse().map_err(|_| {
        format!("{variable} must be a loopback IP address and port, not {authority:?}")
    })?;
    if !address.ip().is_loopback() {
        return Err(format!(
            "{variable} must name a loopback address, not {address}"
        ));
    }
    Upstream::plain_http(&address.to_string())
}

/// A vault holding one Claude subscription, [`CREDENTIAL_ID`], whose token is [`TOKEN`]
/// and never expires.
struct StandInVault;

impl CredentialResolver for StandInVault {
    fn resolve<'a>(
        &'a self,
        _raw_handle: &'a str,
        _min_ttl_ms: Option<u64>,
        _force_refresh: bool,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(async { Err(CredentialResolverError::unavailable()) })
    }

    fn get_scoped<'a>(
        &'a self,
        credential_id: &'a str,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        self.get_scoped_with_min_ttl(credential_id, 0)
    }

    fn get_scoped_with_min_ttl<'a>(
        &'a self,
        credential_id: &'a str,
        _min_ttl_ms: u64,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(async move {
            if credential_id != CREDENTIAL_ID {
                return Err(CredentialResolverError::new(
                    CredentialErrorClass::CredentialAbsent,
                    "the stand-in vault holds one credential",
                ));
            }
            let mut credential =
                ResolvedCredential::new(TOKEN.as_bytes().to_vec(), "1".to_owned(), Some(i64::MAX));
            credential.account_id = Some(ACCOUNT_ID.to_owned());
            Ok(credential)
        })
    }

    fn report_auth_failure<'a>(
        &'a self,
        _credential_id: &'a str,
        _record_version: u64,
        _provider_status: u16,
    ) -> CredentialResolverFuture<'a, Result<bool, CredentialResolverError>> {
        // The token never changes, so there is nothing newer to read after a refusal.
        Box::pin(async { Ok(false) })
    }

    fn list_scoped(
        &self,
    ) -> CredentialResolverFuture<'_, Result<ScopedCredentialListing, CredentialResolverError>>
    {
        Box::pin(async {
            Ok(ScopedCredentialListing {
                credentials: vec![ListedCredential {
                    id: CREDENTIAL_ID.to_owned(),
                    categories: vec!["anthropic-native".to_owned()],
                    credential_type: "secret".to_owned(),
                    provider_ids: vec!["anthropic".to_owned()],
                    auth_method: Some("oauth".to_owned()),
                    refresh_adapter: Some("anthropic".to_owned()),
                    state: "active".to_owned(),
                    record_version: 1,
                    operations: vec!["read".to_owned()],
                    account_id: Some(ACCOUNT_ID.to_owned()),
                    ..ListedCredential::default()
                }],
                ..ScopedCredentialListing::default()
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Anything but a loopback IP address and port is refused, so a test build can't be
    /// pointed at another machine: a remote address, a host name, a bare address.
    #[test]
    fn only_a_loopback_address_and_port_is_taken() {
        for refused in [
            "10.0.0.7:443",
            "93.184.216.34:80",
            "[2001:db8::1]:443",
            "0.0.0.0:8080",
            "api.anthropic.com:443",
            "localhost:8080",
            "127.0.0.1",
            "",
        ] {
            let refusal = ends(refused)
                .err()
                .unwrap_or_else(|| panic!("{refused:?} was taken as the stand-in's address"));
            assert!(refusal.contains(UPSTREAM_ENV), "{refusal}");
        }
        for taken in ["127.0.0.1:9", "127.10.0.1:8080", "[::1]:443"] {
            assert!(ends(taken).is_ok(), "{taken:?} was refused");
        }
    }

    /// The vault a stand-in gets lists one subscription and serves its fixed test token,
    /// and nothing for any other credential.
    #[tokio::test]
    async fn the_stand_ins_vault_serves_only_the_fixed_test_subscription() {
        let (_, vault) = ends("127.0.0.1:9").unwrap();
        let account = super::super::credential::Account {
            credential_id: CREDENTIAL_ID.to_owned(),
            account_id: ACCOUNT_ID.to_owned(),
            plan_tier: None,
            routing: None,
        };
        let lease = vault.lease(&account, true).await.unwrap();
        assert_eq!(lease.token.bytes(), TOKEN.as_bytes());
        let other = super::super::credential::Account {
            credential_id: "oauth:anthropic:real".to_owned(),
            account_id: ACCOUNT_ID.to_owned(),
            plan_tier: None,
            routing: None,
        };
        assert!(vault.lease(&other, true).await.is_err());
    }
}
