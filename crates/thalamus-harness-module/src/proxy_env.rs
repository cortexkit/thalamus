//! The proxy settings that a harness gets as environment variables when it is started.
//!
//! A harness that opens its own connections to the internet knows a proxy only from the
//! variables. So whatever names the computer's proxy, a variable or the settings of macOS or
//! Windows, reaches the harness here as variables, together with the servers that it has to
//! reach without the proxy.
//!
//! What OpenCode 2.6.7 (Bun) and Pi 1.11.0 (undici) do with them, measured:
//! - Both send their requests through `HTTPS_PROXY` and `HTTP_PROXY`, and sign in with the name
//!   and password in the address. Where both spellings of a name are set, the lower-case one
//!   wins.
//! - Pi asks the proxy even for 127.0.0.1 unless `NO_PROXY` names it; OpenCode never does.
//! - Pi doesn't start with an address that has no scheme, or with the scheme `socks5h`. With
//!   `socks5` it works and leaves the names to the proxy. OpenCode knows no SOCKS proxy at all.
//! - `NO_PROXY` leaves out a name with everything below it. Only OpenCode knows ranges of
//!   addresses there, such as `203.0.113.0/24`.
//!
//! A value may hold the name and password for the proxy, which the harness needs. Nothing here
//! logs one, and the launch digest and a holder's record never cover them. A harness that runs
//! keeps the variables of its start; [`crate::proxy_change`] notices when a start now would get
//! others.

use cortexkit_tls::proxy::{for_target, ProxyKind, ProxySource};
use hyper::Uri;
use serde_json::Value;
use std::collections::BTreeMap;

const HTTPS: &str = "HTTPS_PROXY";
const HTTP: &str = "HTTP_PROXY";
pub(crate) const EXCEPT: &str = "NO_PROXY";
/// Where this module and its holders listen.
const THIS_COMPUTER: [&str; 3] = ["localhost", "127.0.0.1", "::1"];
/// A name that nobody makes an exception for. It is never looked up or connected to.
const ON_THE_INTERNET: &str = "internet.example";
/// Stands for a proxy whose address can't be used. Nobody ever finds this name, so connections
/// fail, as they have to: going direct would lead past the proxy. The library uses it, too.
const UNUSABLE: &str = "http://unusable-proxy-setting.invalid:80";

/// What a harness is started with, as far as its proxy variables depend on it.
pub(crate) struct Harness<'a> {
    /// The variables that the person's settings give it. What they say about a proxy counts
    /// before anything else and is taken out, so that the harness finds each variable once.
    pub(crate) own: &'a mut BTreeMap<String, String>,
    /// Its settings for providers, with their addresses.
    pub(crate) providers: &'a Value,
    /// Whether it can use a SOCKS proxy. One from the computer's settings isn't handed to a
    /// harness that can't.
    pub(crate) knows_socks: bool,
}

impl Harness<'_> {
    pub(crate) fn asked(self) -> Asked {
        let mut own = BTreeMap::new();
        for name in [HTTPS, HTTP, EXCEPT] {
            for name in [name.to_owned(), name.to_lowercase()] {
                if let Some(value) = self.own.remove(&name) {
                    own.insert(name, value);
                }
            }
        }
        Asked {
            own,
            servers: servers(self.providers),
            knows_socks: self.knows_socks,
        }
    }
}

/// Everything but the computer's settings that a harness's proxy variables depend on. `own` can
/// hold a password, so this type can't be printed.
#[derive(Clone, PartialEq)]
pub(crate) struct Asked {
    own: BTreeMap<String, String>,
    servers: Vec<Uri>,
    knows_socks: bool,
}

/// The variables that a harness is started with; empty where the computer has no proxy. Reading
/// the computer's settings can hold the thread for some seconds.
pub(crate) fn read(asked: &Asked) -> BTreeMap<String, String> {
    variables(&asked.own, &asked.servers, asked.knows_socks)
}

/// The servers that `value`, a `NO_PROXY`, names.
pub(crate) fn exceptions(value: &str) -> std::collections::BTreeSet<&str> {
    let each = value.split([',', ' ']);
    each.filter(|name| !name.is_empty()).collect()
}

fn variables(
    own: &BTreeMap<String, String>,
    servers: &[Uri],
    knows_socks: bool,
) -> BTreeMap<String, String> {
    let own = |name: &str| set(name, |name| own.get(name).cloned());
    let mut handed = BTreeMap::new();
    for (name, scheme, port) in [(HTTPS, "https", 443), (HTTP, "http", 80)] {
        let of_the_computer = || {
            let proxy = for_target(scheme, ON_THE_INTERNET, port)?;
            let left_out = is_left_out(proxy.source(), proxy.address().kind(), knows_socks);
            (!left_out).then(|| proxy.url())
        };
        if let Some(address) = own(name).or_else(of_the_computer) {
            handed.insert(name.to_owned(), usable(&address));
        }
    }
    if handed.is_empty() {
        return handed;
    }
    let ours = || set(EXCEPT, |name| std::env::var(name).ok());
    let mut except = own(EXCEPT).or_else(ours).unwrap_or_default();
    let direct = servers.iter().filter_map(|server| {
        let https = server.scheme_str() == Some("https");
        let usual = if https { 443 } else { 80 };
        let port = server.port_u16().unwrap_or(usual);
        let direct = for_target(server.scheme_str()?, server.host()?, port).is_none();
        direct.then(|| server.host())?
    });
    for host in THIS_COMPUTER.into_iter().chain(direct) {
        let host = host.trim_matches(['[', ']']);
        if !except.split([',', ' ']).any(|each| each == host) {
            if !except.is_empty() {
                except.push(',');
            }
            except.push_str(host);
        }
    }
    handed.insert(EXCEPT.to_owned(), except);
    handed
}

/// Whether a harness isn't told of the computer's proxy, because it can't use one of this kind and
/// every chat would fail. One that somebody named in a variable is never kept from it.
fn is_left_out(source: ProxySource, kind: ProxyKind, knows_socks: bool) -> bool {
    !knows_socks && source == ProxySource::System && kind == ProxyKind::Socks5
}

/// The value of `name` in one of its spellings. An empty one counts as not set.
fn set(name: &str, variable: impl Fn(&str) -> Option<String>) -> Option<String> {
    [name.to_owned(), name.to_lowercase()]
        .iter()
        .filter_map(|name| variable(name))
        .find(|value| !value.trim().is_empty())
}

/// `address` in the form that every harness understands, or [`UNUSABLE`].
fn usable(address: &str) -> String {
    let address = address.trim();
    let address = match address.split_once("://") {
        None => format!("http://{address}"),
        Some(("socks5h", rest)) => format!("socks5://{rest}"),
        Some(_) => address.to_owned(),
    };
    let is_usable = address.parse::<Uri>().is_ok_and(|uri| {
        matches!(uri.scheme_str(), Some("http" | "https" | "socks5"))
            && uri.host().is_some_and(|host| !host.is_empty())
    });
    if is_usable {
        address
    } else {
        UNUSABLE.to_owned()
    }
}

/// The addresses of the servers in a harness's settings for providers. OpenCode writes
/// `baseURL`, Pi `baseUrl`.
fn servers(providers: &Value) -> Vec<Uri> {
    let mut found = Vec::new();
    let mut left = vec![providers];
    while let Some(value) = left.pop() {
        match value {
            Value::Object(members) => {
                for (name, member) in members {
                    let address = member
                        .as_str()
                        .filter(|_| name.eq_ignore_ascii_case("baseurl"));
                    found.extend(address.and_then(|address| address.parse::<Uri>().ok()));
                    left.push(member);
                }
            }
            Value::Array(items) => left.extend(items),
            _ => {}
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::upstream_tls::proxy_tests::in_a_process_of_its_own;
    use serde_json::json;

    fn handed(own: &[(&str, &str)], providers: Value) -> Vec<(String, String)> {
        let own = own
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect();
        variables(&own, &servers(&providers), true)
            .into_iter()
            .collect()
    }

    fn listed(variables: &[(&str, &str)]) -> Vec<(String, String)> {
        variables
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect()
    }

    #[test]
    fn without_a_proxy_nothing_is_handed_over() {
        let name = "proxy_env::tests::without_a_proxy_nothing_is_handed_over";
        if !in_a_process_of_its_own(name, &[("NO_PROXY", "corp.example")]) {
            assert_eq!(handed(&[], json!({})), []);
        }
    }

    /// Whatever variable names the proxy, and however its address is written.
    #[test]
    fn the_computers_proxy_is_handed_over_in_a_form_that_every_harness_understands() {
        let name = "proxy_env::tests::\
                    the_computers_proxy_is_handed_over_in_a_form_that_every_harness_understands";
        let settings = [
            ("https_proxy", "some one:pass@word@proxy.example:3128"),
            ("ALL_PROXY", "socks5h://proxy.example"),
            ("no_proxy", "corp.example, 127.0.0.1"),
        ];
        if !in_a_process_of_its_own(name, &settings) {
            assert_eq!(
                handed(&[], json!({})),
                listed(&[
                    (
                        "HTTPS_PROXY",
                        "http://some%20one:pass%40word@proxy.example:3128"
                    ),
                    ("HTTP_PROXY", "socks5://proxy.example:1080"),
                    ("NO_PROXY", "corp.example, 127.0.0.1,localhost,::1"),
                ])
            );
        }
    }

    /// A harness neither fails to start because of it nor goes past the proxy.
    #[test]
    fn a_proxy_that_is_written_wrong_leads_nowhere() {
        let name = "proxy_env::tests::a_proxy_that_is_written_wrong_leads_nowhere";
        let settings = [("HTTPS_PROXY", "http://proxy.example:port")];
        if !in_a_process_of_its_own(name, &settings) {
            let own = [("http_proxy", "socks4://proxy.example")];
            assert_eq!(
                handed(&own, json!({})),
                listed(&[
                    ("HTTPS_PROXY", UNUSABLE),
                    ("HTTP_PROXY", UNUSABLE),
                    ("NO_PROXY", "localhost,127.0.0.1,::1"),
                ])
            );
        }
    }

    #[test]
    fn a_harness_without_socks_isnt_told_of_a_socks_proxy_from_the_computers_settings() {
        use ProxyKind::{Http, Socks5};
        use ProxySource::{System, Variables};
        assert!(is_left_out(System, Socks5, false));
        for (source, kind, knows_socks) in [
            (System, Socks5, true),
            (System, Http, false),
            (Variables, Socks5, false),
        ] {
            assert!(!is_left_out(source, kind, knows_socks));
        }
    }

    /// A server that the proxy is never asked for stays reachable in a harness that knows
    /// exceptions only from the variable.
    #[test]
    fn a_harness_reaches_the_servers_in_its_settings_as_the_computer_does() {
        let name = "proxy_env::tests::\
                    a_harness_reaches_the_servers_in_its_settings_as_the_computer_does";
        let settings = [
            ("HTTP_PROXY", "http://proxy.example:3128"),
            ("HTTPS_PROXY", "http://proxy.example:3128"),
            ("NO_PROXY", "203.0.113.0/24"),
        ];
        if !in_a_process_of_its_own(name, &settings) {
            let providers = json!({"provider": {
                "a": {"options": {"baseURL": "http://192.168.1.5:11434/v1"}},
                "b": {"baseUrl": "https://provider.example/v1"},
                "c": [{"baseUrl": "https://203.0.113.7/v1"}],
                "d": {"baseUrl": "http://[fd00::5]:8080"},
                "e": {"baseUrl": "http://localhost:1234", "name": "http://10.0.0.1"},
            }});
            let handed = handed(&[], providers);
            let except: std::collections::BTreeSet<_> = handed[2].1.split(',').collect();
            let expected = [
                "203.0.113.0/24",
                "localhost",
                "127.0.0.1",
                "::1",
                "192.168.1.5",
                "203.0.113.7",
                "fd00::5",
            ];
            assert_eq!(except, expected.into());
        }
    }

    #[test]
    fn what_a_harnesss_own_settings_say_counts_first_and_is_handed_over_once() {
        let name = "proxy_env::tests::\
                    what_a_harnesss_own_settings_say_counts_first_and_is_handed_over_once";
        let settings = [("HTTPS_PROXY", "http://proxy.example:3128")];
        if in_a_process_of_its_own(name, &settings) {
            return;
        }
        let mut own = BTreeMap::from([
            ("https_proxy".to_owned(), "http://own.example:1".to_owned()),
            ("NO_PROXY".to_owned(), "own.example".to_owned()),
            ("OTHER".to_owned(), "stays".to_owned()),
        ]);
        let harness = Harness {
            own: &mut own,
            providers: &Value::Null,
            knows_socks: true,
        };
        let handed = read(&harness.asked());
        assert_eq!(own.into_keys().collect::<Vec<_>>(), ["OTHER"]);
        assert_eq!(
            handed.into_iter().collect::<Vec<_>>(),
            listed(&[
                ("HTTPS_PROXY", "http://own.example:1"),
                ("NO_PROXY", "own.example,localhost,127.0.0.1,::1"),
            ])
        );
    }
}
