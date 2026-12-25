//! A connection to a provider that never came to stand, by the fault of the server's certificate
//! or of the computer's proxy.
//!
//! Such a request was never sent, so the run gets the contract's own code for it and the apps can
//! say what to do. "The provider couldn't be reached" would send the person looking at their
//! internet connection.

use cortexkit_role_llm_runner::{errors::provider_codes as codes, run::RunError};

/// The contract's codes for a proxy. The role crate has constants with these names from 0.10.72
/// on, which take this module's place once it is the pinned version.
mod proxy_codes {
    pub(super) const PROXY_UNREACHABLE: &str = "proxy_unreachable";
    pub(super) const PROXY_REFUSED: &str = "proxy_refused";
    pub(super) const PROXY_WANTS_SIGN_IN: &str = "proxy_wants_sign_in";
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
    /// Nobody this computer trusts signed the certificate.
    Untrusted,
    /// Past its last day, or before its first: often this computer's clock is wrong.
    Expired,
    /// The certificate belongs to another address.
    WrongHost,
    /// The proxy that is set on this computer can't be reached or doesn't answer.
    ProxyUnreachable,
    /// The proxy doesn't connect to this server.
    ProxyRefused,
    /// The proxy wants a sign-in that it didn't get.
    ProxyWantsSignIn,
}

const ALL: [Fault; 6] = [
    Fault::Untrusted,
    Fault::Expired,
    Fault::WrongHost,
    Fault::ProxyUnreachable,
    Fault::ProxyRefused,
    Fault::ProxyWantsSignIn,
];

/// OpenSSL's and Node's names for these faults. OpenCode (Bun) and Pi (Node) both put them in
/// the message of a request that found no connection, with their own words around them.
const NAMES: &[(&str, Fault)] = &[
    ("UNABLE_TO_VERIFY_LEAF_SIGNATURE", Fault::Untrusted),
    ("UNABLE_TO_GET_ISSUER_CERT", Fault::Untrusted),
    ("SELF_SIGNED_CERT_IN_CHAIN", Fault::Untrusted),
    ("DEPTH_ZERO_SELF_SIGNED_CERT", Fault::Untrusted),
    ("CERT_UNTRUSTED", Fault::Untrusted),
    ("CERT_HAS_EXPIRED", Fault::Expired),
    ("CERT_NOT_YET_VALID", Fault::Expired),
    ("ERR_TLS_CERT_ALTNAME_INVALID", Fault::WrongHost),
];

impl Fault {
    pub fn code(self) -> &'static str {
        match self {
            Self::Untrusted => codes::TLS_UNTRUSTED,
            Self::Expired => codes::TLS_EXPIRED,
            Self::WrongHost => codes::TLS_WRONG_HOST,
            Self::ProxyUnreachable => proxy_codes::PROXY_UNREACHABLE,
            Self::ProxyRefused => proxy_codes::PROXY_REFUSED,
            Self::ProxyWantsSignIn => proxy_codes::PROXY_WANTS_SIGN_IN,
        }
    }

    /// Whether the next try ends the same way. Only a proxy that doesn't answer may do so again
    /// a little later.
    pub fn is_permanent(self) -> bool {
        self != Self::ProxyUnreachable
    }

    /// The fault a harness names in `message`, the text of its own connection error.
    ///
    /// Neither OpenCode nor Pi says that a proxy didn't answer: they write the same as for a
    /// server that didn't. So that fault is only read from a name that nobody knows, where it is
    /// certain.
    pub fn named(message: &str) -> Option<Self> {
        let certificate = NAMES.iter().find(|(name, _)| message.contains(name));
        certificate
            .map(|(_, fault)| *fault)
            .or_else(|| match refused_tunnel(message)? {
                "407" => Some(Self::ProxyWantsSignIn),
                _ => Some(Self::ProxyRefused),
            })
            .or_else(|| proxy_not_found(message).then_some(Self::ProxyUnreachable))
    }

    pub fn run_error(self, message: impl Into<String>) -> RunError {
        let class = if self.is_permanent() {
            "permanent"
        } else {
            "transient"
        };
        RunError::new(class, message.into(), self.code())
    }
}

/// The status with which a proxy refused to connect, in the words of Bun (OpenCode) and of undici
/// (Pi).
fn refused_tunnel(message: &str) -> Option<&str> {
    let after = ["Proxy refused to open a tunnel: ", "Proxy response ("];
    let status = after
        .iter()
        .find_map(|words| message.split_once(words)?.1.get(..3))?;
    status.bytes().all(|b| b.is_ascii_digit()).then_some(status)
}

/// The host of the address that stands for a proxy whose setting can't be used.
const UNUSABLE_PROXY: &str = "unusable-proxy-setting.invalid";

/// Whether the name that wasn't found is the proxy's. OpenCode says which server it wanted and
/// which name it looked up, and with a proxy the two differ.
fn proxy_not_found(message: &str) -> bool {
    let differ = || {
        let (server, rest) = message.split_once("Can't reach ")?.1.split_once(". ")?;
        let (_, looked_up) = rest.split_once("(getaddrinfo ")?.1.split_once(' ')?;
        Some(looked_up.split_once(')')?.0 != server)
    };
    message.contains(UNUSABLE_PROXY) || differ().unwrap_or(false)
}

/// What the text of a harness's own connection error means, where nobody could tell from its
/// words.
pub fn explained(message: &str) -> Option<&'static str> {
    if message.contains("UnsupportedProxyProtocol") {
        return Some("This harness can't use a SOCKS proxy.");
    }
    message
        .contains(UNUSABLE_PROXY)
        .then_some("The proxy that is set on this computer has an address that can't be used.")
}

/// Whether `code` is one of these faults.
pub fn is_code(code: &str) -> bool {
    ALL.iter().any(|fault| fault.code() == code)
}

/// Whether a run that ended with `error` had no connection to its provider. That is wider than
/// [`is_code`]: a harness mostly has no name for a server or a proxy that doesn't answer, and a
/// connection that broke in the middle of an answer looks the same.
pub fn failed(error: &RunError) -> bool {
    error.provider_code == "connection_failed"
        || is_code(&error.provider_code)
        || (error.status.is_none()
            && super::read::is_connection_error(&error.provider_code, &error.message))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::read::host_error;
    use serde_json::json;

    /// Messages of OpenCode 2.6.7 and Pi 1.11.0, recorded against a local server with a
    /// certificate of each kind.
    #[test]
    fn a_harness_that_meets_a_bad_certificate_ends_its_run_with_the_contracts_code() {
        let opencode = "\n\nIf this certificate is trusted elsewhere, the OpenCode background \
                        service may have started before it changed.";
        for (words, pi, code) in [
            (
                "UNABLE_TO_VERIFY_LEAF_SIGNATURE: unable to verify the first certificate",
                "unable to verify the first certificate; if the root CA is installed locally, \
                 try running Node.js with --use-system-ca (UNABLE_TO_VERIFY_LEAF_SIGNATURE)",
                "tls_untrusted",
            ),
            (
                "CERT_HAS_EXPIRED: certificate has expired",
                "certificate has expired (CERT_HAS_EXPIRED)",
                "tls_expired",
            ),
            (
                "ERR_TLS_CERT_ALTNAME_INVALID fetching \"https://localhost:62078/v1\"",
                "Hostname/IP does not match certificate's altnames: Host: localhost. is not in \
                 the cert's altnames: DNS:elsewhere.example (ERR_TLS_CERT_ALTNAME_INVALID)",
                "tls_wrong_host",
            ),
        ] {
            let message = format!("{words}{opencode}");
            let error = host_error(&json!({
                "name": "provider.transport", "data": {"message": message}
            }));
            assert_eq!(error.class, "permanent");
            assert_eq!(error.provider_code, code);
            assert_eq!(error.message, message);
            assert_eq!(
                error.provider_detail_code.as_deref(),
                Some("provider.transport")
            );
            let error = host_error(&json!({
                "name": "ProviderError", "data": {"message": format!("Connection error.: {pi}")}
            }));
            assert_eq!((&*error.class, &*error.provider_code), ("permanent", code));
        }
    }

    /// Messages of OpenCode 2.6.7 and Pi 1.11.0, recorded with a proxy that answers so.
    #[test]
    fn a_harness_whose_proxy_leads_nowhere_ends_its_run_with_the_contracts_code() {
        let opencode =
            |message: &str| json!({"name": "provider.transport", "data": {"message": message}});
        let pi = |message: &str| {
            let message = format!("Connection error.: {message}");
            json!({"name": "ProviderError", "data": {"message": message}})
        };
        let refused = |status| {
            [
                opencode(&format!(
                    "ERR_PROXY_TUNNEL: Proxy refused to open a tunnel: {status} Forbidden"
                )),
                pi(&format!(
                    "Proxy response ({status}) !== 200 when HTTP Tunneling (UND_ERR_ABORTED)"
                )),
            ]
        };
        let not_found = |server: &str, name: &str| {
            opencode(&format!(
                "Can't reach {server}. Check the network connection. \
                 (getaddrinfo ENOTFOUND {name})"
            ))
        };
        for (errors, class, code) in [
            (refused(403).to_vec(), "permanent", "proxy_refused"),
            (refused(502).to_vec(), "permanent", "proxy_refused"),
            (refused(407).to_vec(), "permanent", "proxy_wants_sign_in"),
            (
                vec![
                    not_found("provider.example", "proxy.example"),
                    pi("getaddrinfo ENOTFOUND unusable-proxy-setting.invalid"),
                ],
                "transient",
                "proxy_unreachable",
            ),
        ] {
            for error in errors {
                let run = host_error(&error);
                assert_eq!((&*run.class, &*run.provider_code), (class, code), "{error}");
                assert!(is_code(&run.provider_code));
            }
        }
        // These say as much of a server as of a proxy.
        for error in [
            not_found("provider.example", "provider.example"),
            opencode("ECONNREFUSED: Unable to connect. Is the computer able to access the url?"),
            pi("connect ECONNREFUSED 203.0.113.7:3128"),
        ] {
            let run = host_error(&error);
            assert!(!is_code(&run.provider_code) && failed(&run), "{error}");
        }
    }

    #[test]
    fn a_proxy_that_a_harness_cant_use_is_explained() {
        let error = host_error(&json!({"name": "provider.transport", "data": {
            "message": "UnsupportedProxyProtocol fetching \"https://provider.example/v1\". For more \
                        information, pass `verbose: true` in the second argument to fetch()"
        }}));
        assert_eq!(error.provider_code, "provider.transport");
        assert_eq!(error.message, "This harness can't use a SOCKS proxy.");
        // A provider's own words stay as they are.
        let error = host_error(&json!({"name": "provider.invalid-request", "data": {
            "message": "UnsupportedProxyProtocol", "status": 400
        }}));
        assert_eq!(error.message, "UnsupportedProxyProtocol");
    }

    #[test]
    fn a_provider_that_answered_never_ends_a_run_with_a_connections_code() {
        for (name, data) in [
            // An answer means that the connection stood.
            (
                "provider.transport",
                json!({"message": "CERT_HAS_EXPIRED", "status": 502}),
            ),
            (
                "provider.transport",
                json!({"message": "Proxy refused to open a tunnel: 403", "status": 502}),
            ),
            // The words of a provider or a tool, not of a connection.
            (
                "ProviderError",
                json!({"message": "your text says Proxy response (407)"}),
            ),
            (
                "provider.invalid-request",
                json!({"message": "your text says CERT_HAS_EXPIRED"}),
            ),
            (
                "ProviderError",
                json!({"message": "your text says CERT_HAS_EXPIRED"}),
            ),
        ] {
            let error = host_error(&json!({"name": name, "data": data}));
            assert!(!is_code(&error.provider_code), "{name}: {error:?}");
            assert!(!failed(&error), "{name}: {error:?}");
        }
    }
}
