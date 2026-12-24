//! The TLS settings for every connection of this module to the internet: the hybrid
//! post-quantum key exchange first with X25519 as the fallback, and the shared certificate
//! check. It asks the computer's own list only when the built-in one doesn't know an issuer, so
//! that chats and downloads also work behind an antivirus program or a company network that
//! opens encrypted connections with a certificate of its own.

use crate::runner::certificate::Fault;

pub(crate) fn config() -> std::io::Result<rustls::ClientConfig> {
    cortexkit_tls::client_config(rustls::crypto::aws_lc_rs::default_provider().into())
        .map_err(std::io::Error::other)
}

/// What was wrong with the server's certificate, when that ended the connection `error` tells of.
pub(crate) fn certificate_fault(error: &(dyn std::error::Error + 'static)) -> Option<Fault> {
    let mut next = Some(error);
    while let Some(error) = next {
        if let Some(rustls::Error::InvalidCertificate(why)) = error.downcast_ref() {
            use rustls::CertificateError as Why;
            return Some(match why {
                Why::Expired
                | Why::ExpiredContext { .. }
                | Why::NotValidYet
                | Why::NotValidYetContext { .. } => Fault::Expired,
                Why::NotValidForName | Why::NotValidForNameContext { .. } => Fault::WrongHost,
                _ => Fault::Untrusted,
            });
        }
        // `source` of an I/O error skips the error it was made from.
        next = match error.downcast_ref::<std::io::Error>() {
            Some(io) => io
                .get_ref()
                .map(|inner| inner as &(dyn std::error::Error + 'static)),
            None => error.source(),
        };
    }
    None
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use rustls::pki_types::PrivatePkcs8KeyDer;
    use std::{net::SocketAddr, sync::Arc};

    /// A server on this computer with a certificate that nobody has signed. It ends every
    /// connection after the handshake. Answers with its address.
    pub(crate) async fn untrusted_server() -> SocketAddr {
        let signed = rcgen::generate_simple_self_signed(["localhost".to_owned()]).unwrap();
        let key = PrivatePkcs8KeyDer::from(signed.key_pair.serialize_der());
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let config = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![signed.cert.der().clone()], key.into())
            .unwrap();
        let config = Arc::new(config);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        // A thread of its own: a test's runtime waits for its blocking tasks, and this loop
        // never ends.
        std::thread::spawn(move || {
            let listener = listener.into_std().unwrap();
            listener.set_nonblocking(false).unwrap();
            while let Ok((mut socket, _)) = listener.accept() {
                let mut tls = rustls::ServerConnection::new(config.clone()).unwrap();
                while tls.is_handshaking() && tls.complete_io(&mut socket).is_ok() {}
            }
        });
        address
    }

    #[test]
    fn a_certificates_fault_is_found_inside_the_connections_error() {
        use rustls::CertificateError as Why;
        for (why, fault) in [
            (Why::UnknownIssuer, Fault::Untrusted),
            (Why::BadSignature, Fault::Untrusted),
            (Why::Expired, Fault::Expired),
            (Why::NotValidYet, Fault::Expired),
            (Why::NotValidForName, Fault::WrongHost),
        ] {
            let error = std::io::Error::other(std::io::Error::other(
                rustls::Error::InvalidCertificate(why),
            ));
            assert_eq!(certificate_fault(&error), Some(fault));
        }
        let error = std::io::Error::from(std::io::ErrorKind::ConnectionRefused);
        assert_eq!(certificate_fault(&error), None);
        let error = std::io::Error::other(rustls::Error::HandshakeNotComplete);
        assert_eq!(certificate_fault(&error), None);
    }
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
