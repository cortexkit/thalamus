//! The TLS settings for every connection of this module to the internet: the hybrid
//! post-quantum key exchange first with X25519 as the fallback, and the shared certificate
//! check. It asks the computer's own list only when the built-in one doesn't know an issuer, so
//! that chats and downloads also work behind an antivirus program or a company network that
//! opens encrypted connections with a certificate of its own.

pub(crate) fn config() -> std::io::Result<rustls::ClientConfig> {
    cortexkit_tls::client_config(rustls::crypto::aws_lc_rs::default_provider().into())
        .map_err(std::io::Error::other)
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
