//! The TLS settings for every upstream a gateway in this module calls: the machine's own
//! trust store, and the hybrid post-quantum key exchange first with X25519 as the fallback.

use hyper_rustls::ConfigBuilderExt;

/// Fails when the machine's trust store has no usable root certificate: a gateway never
/// falls back to trusting other authorities.
pub(crate) fn config() -> std::io::Result<rustls::ClientConfig> {
    let builder = rustls::ClientConfig::builder_with_provider(
        rustls::crypto::aws_lc_rs::default_provider().into(),
    )
    .with_safe_default_protocol_versions()
    .map_err(std::io::Error::other)?;
    Ok(builder.with_native_roots()?.with_no_client_auth())
}

#[test]
fn upstream_prefers_hybrid_tls_with_x25519_fallback() {
    let config = config().unwrap();
    let groups: Vec<_> = config
        .crypto_provider()
        .kx_groups
        .iter()
        .map(|group| group.name())
        .collect();
    assert_eq!(groups.first(), Some(&rustls::NamedGroup::X25519MLKEM768));
    assert!(groups.contains(&rustls::NamedGroup::X25519));
}
