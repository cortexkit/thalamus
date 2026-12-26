//! The gateway's pass-through mode, built only with the `test-support` feature, for live
//! tests on a real Claude model. Each request goes out with the `Authorization` header
//! Claude Code itself sent, from its own sign-in, byte for byte, instead of a credential
//! read from the vault, and no routing chooses an account for it. Every other step runs
//! as it does with the vault: the request must name a hosted session and carry that
//! session's launch key, it is rendered from the session's plan and compaction view, and
//! it must pass the outbound checks before anything leaves the machine.
//!
//! Claude Code uses its own sign-in only when it has no API key, so a live test launches
//! it without its launch key as the API key and has it send the key in
//! [`LAUNCH_KEY_HEADER`] instead (Claude Code adds the headers `ANTHROPIC_CUSTOM_HEADERS`
//! names to each request). This mode takes the launch key from that header and never
//! sends it on. The credential is never logged: a request's log line names only its
//! session and the provider's status, and the forwarded header is marked sensitive, so a
//! debug print of the headers hides it.

use super::*;
use cortexkit_claustrum_client::{
    CredentialResolver, CredentialResolverError, CredentialResolverFuture, ResolvedCredential,
    ScopedCredentialListing,
};
use hyper::header::AUTHORIZATION;

/// The header a pass-through launch of Claude Code carries its launch key in.
pub const LAUNCH_KEY_HEADER: &str = "x-thalamus-launch-key";

/// Every answer a test's pass-through gateways passed on from the provider: the session
/// and the provider's status.
#[cfg(test)]
pub(crate) static ANSWERED: std::sync::Mutex<Vec<(String, u16)>> =
    std::sync::Mutex::new(Vec::new());

impl Gateway {
    /// A gateway in pass-through mode (this module's doc) on a free loopback port, sending
    /// to `upstream`.
    pub async fn start_pass_through(
        upstream: Upstream,
        sessions: Arc<dyn GatewaySessions>,
    ) -> std::io::Result<Self> {
        Self::listen(State {
            pass_through: true,
            ..State::new(
                sessions,
                Arc::new(Vault::new(Arc::new(NoVault))),
                forward::Sender::new(upstream)?,
            )
        })
        .await
    }
}

/// The hosted session a request comes from, if it carries that session's launch key in
/// [`LAUNCH_KEY_HEADER`].
pub(super) fn authenticate(
    sessions: &dyn GatewaySessions,
    headers: &HeaderMap,
) -> Result<HostedSession, Refusal> {
    let presented = headers.get(LAUNCH_KEY_HEADER).map(HeaderValue::as_bytes);
    hosted_with_key(sessions, headers, presented)
}

/// Send a request that passed the gateway's checks, as `body` to `path`, with Claude
/// Code's own credential, and log and report the provider's answer.
pub(super) async fn send(
    cleared: forward::Cleared,
    state: &State,
    hosted: &HostedSession,
    parts: &hyper::http::request::Parts,
    path: &str,
    body: Bytes,
) -> Result<Response<Incoming>, Refusal> {
    let headers = upstream_headers(&parts.headers)?;
    state.sessions.provider_request_started(&hosted.session_ref);
    let response = state
        .sender
        .send(
            cleared,
            &super::Upstream::Subscription,
            path,
            headers,
            body,
            forward::Wait {
                since: tokio::time::Instant::now(),
                streamed: true,
                progress: Default::default(),
            },
        )
        .await?;
    let status = response.status().as_u16();
    let received_at = std::time::SystemTime::now();
    let retry_after_secs = credential::retry_wait_secs(status, response.headers(), received_at);
    if response.status().is_success() {
        tracing::info!(target: "claude_code", session = %hosted.session_ref, status,
            "gateway request on Claude Code's own sign-in");
    } else {
        tracing::warn!(target: "claude_code", session = %hosted.session_ref, status,
            "gateway request on Claude Code's own sign-in");
    }
    state.sessions.provider_answered(
        &hosted.session_ref,
        status,
        retry_after_secs,
        (status == 429).then(|| credential::backoff_at_ms(received_at, retry_after_secs)),
    );
    #[cfg(test)]
    ANSWERED
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .push((hosted.session_ref.clone(), status));
    Ok(response)
}

/// The headers sent upstream: Claude Code's own as the vault's requests send them
/// ([`forward::without_credential`]), without the launch key, and with the one
/// `Authorization` header Claude Code sent, unchanged. A request without exactly one is
/// refused: there is no other credential to send it with.
pub(super) fn upstream_headers(incoming: &HeaderMap) -> Result<HeaderMap, Refusal> {
    let mut sent = incoming.get_all(AUTHORIZATION).iter();
    let (Some(own), None) = (sent.next(), sent.next()) else {
        return Err(Refusal::credential(
            "the request doesn't carry exactly one Authorization header from Claude Code's own sign-in",
        ));
    };
    let mut own = own.clone();
    own.set_sensitive(true);
    let mut headers = forward::without_credential(incoming)?;
    headers.remove(LAUNCH_KEY_HEADER);
    headers.insert(AUTHORIZATION, own);
    Ok(headers)
}

/// The vault of a pass-through gateway, which never reads one: every call is answered as
/// unavailable, so a request that reached the vault anyway would be refused.
struct NoVault;

impl CredentialResolver for NoVault {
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
        _credential_id: &'a str,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(async { Err(CredentialResolverError::unavailable()) })
    }

    fn get_scoped_with_min_ttl<'a>(
        &'a self,
        _credential_id: &'a str,
        _min_ttl_ms: u64,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(async { Err(CredentialResolverError::unavailable()) })
    }

    fn report_auth_failure<'a>(
        &'a self,
        _credential_id: &'a str,
        _record_version: u64,
        _provider_status: u16,
    ) -> CredentialResolverFuture<'a, Result<bool, CredentialResolverError>> {
        Box::pin(async { Err(CredentialResolverError::unavailable()) })
    }

    fn list_scoped(
        &self,
    ) -> CredentialResolverFuture<'_, Result<ScopedCredentialListing, CredentialResolverError>>
    {
        Box::pin(async { Err(CredentialResolverError::unavailable()) })
    }
}
