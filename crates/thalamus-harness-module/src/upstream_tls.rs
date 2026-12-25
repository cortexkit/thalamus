//! How this module connects to the internet: through the proxy where the computer has one, and
//! with one set of TLS settings.
//!
//! The settings offer the hybrid post-quantum key exchange first with X25519 as the fallback,
//! and the shared certificate check. It asks the computer's own list only when the built-in one
//! doesn't know an issuer, so that chats and downloads also work behind an antivirus program or
//! a company network that opens encrypted connections with a certificate of its own.

use crate::runner::connection::Fault;
use cortexkit_tls::proxy::{ConnectOptions, ProxyError};
use hyper::rt::{Read, ReadBufCursor, Write};
use hyper::Uri;
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::connect::{Connected, Connection, HttpConnector};
use hyper_util::rt::TokioIo;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

fn provider() -> std::sync::Arc<rustls::crypto::CryptoProvider> {
    rustls::crypto::aws_lc_rs::default_provider().into()
}

pub(crate) fn config() -> std::io::Result<rustls::ClientConfig> {
    cortexkit_tls::client_config(provider()).map_err(std::io::Error::other)
}

pub type Connector = HttpsConnector<Dialer>;

/// Shorter than every caller waits for a connection, so that a proxy which says nothing is named
/// as the cause.
const PROXY_WITHIN: Duration = Duration::from_secs(25);

/// The one way of this module to a server on the internet: `https` alone, speaking HTTP/1.1.
/// Each new connection takes the proxy that is set at that moment, or goes direct where none
/// is, or where the server is one the proxy is never asked for: this computer, a private
/// address, or a name in `NO_PROXY`. A proxy that fails is never gone around.
pub(crate) fn connector() -> std::io::Result<Connector> {
    connector_within(PROXY_WITHIN)
}

fn connector_within(proxy_within: Duration) -> std::io::Result<Connector> {
    let mut direct = HttpConnector::new();
    direct.enforce_http(false);
    Ok(HttpsConnectorBuilder::new()
        .with_tls_config(config()?)
        .https_only()
        .enable_http1()
        .wrap_connector(Dialer {
            direct,
            proxied: ConnectOptions::new().proxy_tls(provider()),
            proxy_within,
        }))
}

/// Opens the connection on which TLS to the server starts.
#[derive(Clone)]
pub struct Dialer {
    /// Moves on from an IPv6 address that doesn't answer to an IPv4 one within a third of a
    /// second. The library's own direct way tries one address after the other, each for 10
    /// seconds.
    direct: HttpConnector,
    proxied: ConnectOptions,
    proxy_within: Duration,
}

impl tower_service::Service<Uri> for Dialer {
    type Response = Dialed;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<Dialed, BoxError>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), BoxError>> {
        // Always so for a connector to TCP.
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let Self {
            mut direct,
            proxied,
            proxy_within,
        } = self.clone();
        let deadline = Instant::now() + proxy_within;
        Box::pin(async move {
            let scheme = uri.scheme_str().unwrap_or("https").to_owned();
            let host = uri.host().ok_or("the address has no host")?.to_owned();
            let port = uri.port_u16().unwrap_or(443);
            // Reading the computer's settings can hold its thread for some seconds.
            let proxy = {
                let (scheme, host) = (scheme.clone(), host.clone());
                let find = move || cortexkit_tls::proxy::for_target(&scheme, &host, port);
                tokio::task::spawn_blocking(find).await?
            };
            if proxy.is_none() {
                return Ok(Dialed(Box::pin(direct.call(uri).await?)));
            }
            let options = proxied.deadline(deadline);
            let stream = options.connect(&scheme, &host, port).await?;
            Ok(Dialed(Box::pin(TokioIo::new(stream))))
        })
    }
}

trait Stream: Read + Write + Send {}

impl<T: Read + Write + Send> Stream for T {}

/// A connection to the server, direct or through a proxy.
pub struct Dialed(Pin<Box<dyn Stream>>);

impl Connection for Dialed {
    fn connected(&self) -> Connected {
        // Not marked as one to a proxy: it leads to the server, and hyper would otherwise write
        // whole addresses into its requests.
        Connected::new()
    }
}

impl Read for Dialed {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: ReadBufCursor<'_>,
    ) -> Poll<std::io::Result<()>> {
        self.0.as_mut().poll_read(context, buffer)
    }
}

impl Write for Dialed {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        self.0.as_mut().poll_write(context, bytes)
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        self.0.as_mut().poll_flush(context)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        self.0.as_mut().poll_shutdown(context)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffers: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        self.0.as_mut().poll_write_vectored(context, buffers)
    }
}

/// Whose fault it was that the connection `error` tells of never came to stand, when it was the
/// server's certificate or the computer's proxy.
pub(crate) fn connection_fault(error: &(dyn std::error::Error + 'static)) -> Option<Fault> {
    match cortexkit_tls::fault(error) {
        cortexkit_tls::Fault::Untrusted => Some(Fault::Untrusted),
        cortexkit_tls::Fault::Expired => Some(Fault::Expired),
        cortexkit_tls::Fault::WrongHost => Some(Fault::WrongHost),
        cortexkit_tls::Fault::ProxyUnreachable => Some(Fault::ProxyUnreachable),
        cortexkit_tls::Fault::ProxyRefused => Some(Fault::ProxyRefused),
        cortexkit_tls::Fault::ProxyWantsSignIn => Some(Fault::ProxyWantsSignIn),
        _ => None,
    }
}

/// What the proxy did wrong, as a sentence for people: it names the proxy's host and port, never
/// its name or password. `None` when no proxy had a part in `error`.
pub(crate) fn proxy_words(error: &(dyn std::error::Error + 'static)) -> Option<String> {
    let mut next = Some(error);
    while let Some(error) = next {
        if let Some(error) = error.downcast_ref::<ProxyError>() {
            return error.proxy().map(|_| error.to_string());
        }
        // `source` of an I/O error skips the error it was made from.
        next = match error.downcast_ref::<std::io::Error>() {
            Some(io) => io.get_ref().map(|inner| inner as _),
            None => error.source(),
        };
    }
    None
}

#[cfg(test)]
pub(crate) mod proxy_tests;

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
            assert_eq!(connection_fault(&error), Some(fault));
        }
        let error = std::io::Error::from(std::io::ErrorKind::ConnectionRefused);
        assert_eq!(connection_fault(&error), None);
        let error = std::io::Error::other(rustls::Error::HandshakeNotComplete);
        assert_eq!(connection_fault(&error), None);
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
