//! A connection to a provider that ended at its certificate.
//!
//! Such a request was never sent, and trying again ends the same way, so the run gets the
//! contract's own code for it and the apps can say what to do. "The provider couldn't be
//! reached" would send the person looking at their internet connection.

use cortexkit_role_llm_runner::{errors::provider_codes as codes, run::RunError};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
    /// Nobody this computer trusts signed the certificate.
    Untrusted,
    /// Past its last day, or before its first: often this computer's clock is wrong.
    Expired,
    /// The certificate belongs to another address.
    WrongHost,
}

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
        }
    }

    /// The fault a harness names in `message`, the text of its own connection error.
    pub fn named(message: &str) -> Option<Self> {
        NAMES
            .iter()
            .find(|(name, _)| message.contains(name))
            .map(|(_, fault)| *fault)
    }

    pub fn run_error(self, message: impl Into<String>) -> RunError {
        RunError::new("permanent", message.into(), self.code())
    }
}

/// Whether `code` is one of these faults.
pub fn is_code(code: &str) -> bool {
    [
        codes::TLS_UNTRUSTED,
        codes::TLS_EXPIRED,
        codes::TLS_WRONG_HOST,
    ]
    .contains(&code)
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

    #[test]
    fn a_provider_that_answered_never_ends_a_run_with_a_certificate_code() {
        for (name, data) in [
            // An answer means that the connection stood.
            (
                "provider.transport",
                json!({"message": "CERT_HAS_EXPIRED", "status": 502}),
            ),
            // The words of a provider or a tool, not of a connection.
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
        }
    }
}
