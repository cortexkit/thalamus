//! Opt-in Codex routing, with a loopback-only escape hatch for offline tests.
use std::{ffi::OsStr, net::SocketAddr};
use thalamus_core::proxy::codex::CodexUpstream;

#[derive(Clone, Default)]
pub struct CodexConfig {
    pub enabled: bool,
    pub upstream: CodexUpstream,
}

impl CodexConfig {
    pub fn from_env() -> Result<Self, &'static str> {
        Self::parse(
            std::env::var_os("AIPROXY_CODEX").as_deref(),
            std::env::var_os("AIPROXY_CHATGPT_UPSTREAM_HTTP").as_deref(),
        )
    }

    fn parse(enabled: Option<&OsStr>, override_url: Option<&OsStr>) -> Result<Self, &'static str> {
        let enabled = match enabled.map(OsStr::to_str) {
            None | Some(Some("0")) => false,
            Some(Some("1")) => true,
            _ => return Err("invalid_aiproxy_codex"),
        };
        let upstream = match override_url {
            None => CodexUpstream::default(),
            Some(url) => {
                let address = url
                    .to_str()
                    .and_then(|v| v.strip_prefix("http://"))
                    .and_then(|v| v.parse::<SocketAddr>().ok())
                    .filter(|v| v.port() != 0 && v.port() != 9999)
                    .filter(|v| v.ip().to_string() == "127.0.0.1" || v.ip().to_string() == "::1")
                    .ok_or("invalid_chatgpt_test_upstream")?;
                CodexUpstream::from_base_url(&format!("http://{address}/backend-api/codex"))
                    .map_err(|_| "invalid_chatgpt_test_upstream")?
            }
        };
        Ok(Self { enabled, upstream })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codex_configuration_is_explicit_and_upstream_is_fixed_or_loopback() {
        let default = CodexConfig::parse(None, None).unwrap();
        assert!(!default.enabled);
        assert_eq!(
            default.upstream.responses_uri(),
            "https://chatgpt.com/backend-api/codex/responses"
        );
        for flag in ["", "true", "yes", "2", " 1"] {
            assert_eq!(
                CodexConfig::parse(Some(OsStr::new(flag)), None).err(),
                Some("invalid_aiproxy_codex")
            );
        }
        for url in ["http://127.0.0.1:1234", "http://[::1]:1234"] {
            let config = CodexConfig::parse(Some(OsStr::new("1")), Some(OsStr::new(url))).unwrap();
            assert!(config.enabled);
            assert_eq!(
                config.upstream.responses_uri(),
                format!("{url}/backend-api/codex/responses")
            );
        }
        for url in [
            "http://evil.example:80",
            "https://evil.example",
            "https://chatgpt.com",
            "http://192.0.2.1:80",
            "http://127.0.0.2:80",
            "http://localhost:80",
            "http://127.0.0.1:0",
            "http://127.0.0.1:9999",
            "http://127.0.0.1:80/foreign",
            "http://127.0.0.1:80?x=1",
            "http://user@127.0.0.1:80",
            "http://127.0.0.1:80#fragment",
        ] {
            // Even a disabled lane rejects a latent unsafe override at startup.
            assert_eq!(
                CodexConfig::parse(None, Some(OsStr::new(url))).err(),
                Some("invalid_chatgpt_test_upstream")
            );
        }
    }
}
