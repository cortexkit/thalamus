//! Only the SDK connection is lazy here. Credential requests, retries and decoding
//! stay in the vault's client, so the gateway does not maintain a second protocol.
use cortexkit_claustrum_client::{
    ClaustrumCredentialResolver, CredentialResolver, CredentialResolverError,
    CredentialResolverFuture, ResolvedCredential, ScopedCredentialListing,
};
use std::{path::PathBuf, sync::Arc};
use subc_client_rs::SubcConsumer;

pub(super) struct ModuleResolver {
    connection_file: PathBuf,
    resolver: tokio::sync::OnceCell<ClaustrumCredentialResolver>,
}
impl ModuleResolver {
    pub(super) fn new(connection_file: PathBuf) -> Self {
        Self {
            connection_file,
            resolver: tokio::sync::OnceCell::new(),
        }
    }

    async fn resolver(&self) -> Result<&ClaustrumCredentialResolver, CredentialResolverError> {
        self.resolver
            .get_or_try_init(|| async {
                // A failed connect is not cached: this request sees a vault outage and
                // the next request can try again. The SDK owns reconnects after success.
                let consumer = SubcConsumer::connect(&self.connection_file, Default::default())
                    .await
                    .map_err(|_| {
                        CredentialResolverError::transport(
                            "the vault's daemon connection is unavailable",
                        )
                    })?;
                Ok(ClaustrumCredentialResolver::with_consumer(Arc::new(
                    consumer,
                )))
            })
            .await
    }
}

impl CredentialResolver for ModuleResolver {
    fn resolve<'a>(
        &'a self,
        handle: &'a str,
        min_ttl_ms: Option<u64>,
        force_refresh: bool,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(async move {
            self.resolver()
                .await?
                .resolve(handle, min_ttl_ms, force_refresh)
                .await
        })
    }

    fn get_scoped<'a>(
        &'a self,
        id: &'a str,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(async move { self.resolver().await?.get_scoped(id).await })
    }

    fn get_scoped_with_min_ttl<'a>(
        &'a self,
        id: &'a str,
        min_ttl_ms: u64,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(async move {
            self.resolver()
                .await?
                .get_scoped_with_min_ttl(id, min_ttl_ms)
                .await
        })
    }

    fn list_scoped(
        &self,
    ) -> CredentialResolverFuture<'_, Result<ScopedCredentialListing, CredentialResolverError>>
    {
        Box::pin(async move { self.resolver().await?.list_scoped().await })
    }

    fn report_auth_failure<'a>(
        &'a self,
        id: &'a str,
        record_version: u64,
        status: u16,
    ) -> CredentialResolverFuture<'a, Result<bool, CredentialResolverError>> {
        Box::pin(async move {
            self.resolver()
                .await?
                .report_auth_failure(id, record_version, status)
                .await
        })
    }
}

#[cfg(test)]
mod tests;
