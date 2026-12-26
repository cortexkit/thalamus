//! The relay against the stand-in vault: the switch's two states, the channel's guards,
//! each plugin's share, pass-through, the shared watches and restarts.

#[cfg(unix)]
use super::server::{NOT_FOUND, REPORT_NOT_FOUND, STATUS_NOT_FOUND};
use super::stand_in::{self, StandIn, SHARES};
#[cfg(unix)]
use super::stand_in::{NOTICES, ROWS, USAGE};
#[cfg(unix)]
use super::vault::{End, Service};
use super::*;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::time::Duration;

const CONDITION_LISTING: &str =
    include_str!("../../test-vectors/claustrum-login-conditions-v1/surfaces.json");

#[cfg(windows)]
#[tokio::test]
async fn two_plugins_can_round_trip_the_existing_vault_protocol_over_the_pipe() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::windows::named_pipe::ClientOptions;

    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    broca_owner_only::create_dir(&data).unwrap();
    let relay = Relay::start_wait(&data, StandIn::new()).await.unwrap();
    let (launch, _grant) = relay.hosted().temporary(share::Plugin::ALL.to_vec());
    assert!(!format!("{launch:?}").contains(&launch.address));

    tokio::time::timeout(Duration::from_secs(5), async {
        let mut clients = Vec::new();
        for &(plugin, share) in SHARES.iter().take(2) {
            let mut client = BufReader::new(ClientOptions::new().open(&launch.address).unwrap());
            let hello = json!({"token": launch.token, "plugin": plugin});
            client
                .write_all(format!("{hello}\n").as_bytes())
                .await
                .unwrap();
            let mut line = String::new();
            client.read_line(&mut line).await.unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&line).unwrap(),
                json!({"ready": true})
            );
            client
                .write_all(b"{\"id\":1,\"op\":\"credential.list_scoped\",\"params\":{}}\n")
                .await
                .unwrap();
            line.clear();
            client.read_line(&mut line).await.unwrap();
            let reply: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(reply["id"], 1);
            let actual: Vec<_> = reply["reply"]["result"]["credentials"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["id"].as_str().unwrap())
                .collect();
            assert_eq!(actual.as_slice(), share);
            clients.push(client);
        }
    })
    .await
    .unwrap();
}

#[test]
fn claustrum_login_condition_vectors_match_the_published_checksums() {
    use sha2::{Digest, Sha256};

    let manifest = include_str!("../../test-vectors/claustrum-login-conditions-v1/SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(manifest)),
        "a6ccbc2d37026abcdb1cdeec1ed7b18db0b753af3c2f6277654810596a9bad11"
    );
    let files = [
        ("consumer-ops.json", stand_in::CONDITION_OPS),
        (
            "peer-list.json",
            include_str!("../../test-vectors/claustrum-login-conditions-v1/peer-list.json"),
        ),
        ("surfaces.json", CONDITION_LISTING),
    ];
    let actual = files
        .map(|(name, contents)| format!("{:x}  {name}\n", Sha256::digest(contents)))
        .concat();
    assert_eq!(actual, manifest);
}

#[test]
fn without_the_relay_hosts_get_the_configured_vault_settings_unchanged() {
    let configured: BTreeMap<String, String> = [
        ("CLAUSTRUM_SUBC_CONNECTION", "/vault/claustrum.json"),
        (
            "OPENCODE_ANTHROPIC_AUTH_CLAUSTRUM_ENROLLMENT_FILE",
            "/vault/enrollment.json",
        ),
        ("OPENCODE_ANTIGRAVITY_AUTH_VAULT_DIR", "/state/antigravity"),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_owned(), value.to_owned()))
    .collect();
    assert_eq!(host_environment(&configured, None), configured);
}

#[test]
fn with_the_relay_hosts_get_it_instead_of_any_vault_connection_setting() {
    let configured: BTreeMap<String, String> = [
        ("CLAUSTRUM_SUBC_CONNECTION", "/vault/claustrum.json"),
        (
            "OPENCODE_ANTHROPIC_AUTH_CLAUSTRUM_CONNECTION_FILE",
            "/vault/c.json",
        ),
        (
            "OPENCODE_ANTHROPIC_AUTH_CLAUSTRUM_ENROLLMENT_FILE",
            "/vault/e.json",
        ),
        (
            "PI_ANTHROPIC_AUTH_CLAUSTRUM_CONNECTION_FILE",
            "/vault/pc.json",
        ),
        (
            "PI_ANTHROPIC_AUTH_CLAUSTRUM_ENROLLMENT_FILE",
            "/vault/pe.json",
        ),
        ("SUBC_CONNECTION_FILE", "/vault/subc.json"),
        ("OPENCODE_ANTIGRAVITY_AUTH_VAULT_DIR", "/state/antigravity"),
        ("OPENCODE_CLAUSTRUM_AUTH_STATE_DIR", "/state/claustrum-auth"),
        (TOKEN_ENV, "configured-token"),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_owned(), value.to_owned()))
    .collect();
    let relay = Launch {
        address: "/data/vault-relay/relay.sock".into(),
        token: "this-start".into(),
    };
    let mut environment = host_environment(&configured, Some(&HostVault::Unavailable));
    relay.install(&mut environment);
    let expected: BTreeMap<String, String> = [
        ("CORTEXKIT_VAULT_HOST", "thalamus"),
        ("OPENCODE_ANTIGRAVITY_AUTH_VAULT_DIR", "/state/antigravity"),
        ("OPENCODE_CLAUSTRUM_AUTH_STATE_DIR", "/state/claustrum-auth"),
        (ADDRESS_ENV, "/data/vault-relay/relay.sock"),
        (TOKEN_ENV, "this-start"),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_owned(), value.to_owned()))
    .collect();
    assert_eq!(environment, expected);
    assert!(!format!("{relay:?}").contains("this-start"));
    // Switched on but not started: the marker alone, and neither a vault connection nor a
    // relay address or token, even one the configuration names.
    let environment = host_environment(&configured, Some(&HostVault::Unavailable));
    let expected: BTreeMap<String, String> = [
        ("CORTEXKIT_VAULT_HOST", "thalamus"),
        ("OPENCODE_ANTIGRAVITY_AUTH_VAULT_DIR", "/state/antigravity"),
        ("OPENCODE_CLAUSTRUM_AUTH_STATE_DIR", "/state/claustrum-auth"),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_owned(), value.to_owned()))
    .collect();
    assert_eq!(environment, expected);
}

#[cfg(unix)]
mod relay {
    use super::*;
    use crate::logging::tests::{fields, Lines};
    use serde_json::value::RawValue;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
    use tokio::net::UnixStream;

    const WAIT: Duration = Duration::from_secs(10);

    struct TestRelay {
        relay: Relay,
        launch: Launch,
        _grant: Arc<capability::Capability>,
    }

    impl TestRelay {
        fn launch(&self) -> Launch {
            self.launch.clone()
        }
        fn shutdown(self) {
            self.relay.shutdown();
        }
    }

    impl std::ops::Deref for TestRelay {
        type Target = Relay;
        fn deref(&self) -> &Relay {
            &self.relay
        }
    }

    fn start(dir: &std::path::Path) -> (TestRelay, Arc<StandIn>) {
        let vault = StandIn::new();
        let relay = Relay::start(dir, vault.clone()).unwrap();
        let (launch, grant) = relay.hosted().temporary(share::Plugin::ALL.to_vec());
        (
            TestRelay {
                relay,
                launch,
                _grant: grant,
            },
            vault,
        )
    }

    /// A plugin's connection to the relay, speaking its line protocol.
    pub(crate) struct Client {
        reader: BufReader<OwnedReadHalf>,
        writer: OwnedWriteHalf,
        next_id: u64,
    }

    impl Client {
        pub(crate) async fn connect(launch: &Launch, plugin: &str) -> Self {
            let mut client = Self::open(&launch.address).await;
            client
                .send(json!({"token": launch.token, "plugin": plugin}))
                .await;
            assert_eq!(client.line().await.as_deref(), Some(r#"{"ready":true}"#));
            client
        }

        async fn open(address: &str) -> Self {
            let (read, writer) = UnixStream::connect(address).await.unwrap().into_split();
            Self {
                reader: BufReader::new(read),
                writer,
                next_id: 1,
            }
        }

        async fn send(&mut self, value: Value) {
            self.send_raw(&value.to_string()).await;
        }

        /// Send `text` as one line, exactly as written.
        async fn send_raw(&mut self, text: &str) {
            let mut line = text.to_owned();
            line.push('\n');
            self.writer.write_all(line.as_bytes()).await.unwrap();
        }

        /// The next line, or `None` once the relay closed the connection.
        async fn line(&mut self) -> Option<String> {
            let mut line = String::new();
            let read = tokio::time::timeout(WAIT, self.reader.read_line(&mut line))
                .await
                .expect("the relay answered nothing");
            match read {
                Ok(0) | Err(_) => None,
                Ok(_) => Some(line.trim_end().to_owned()),
            }
        }

        /// Send `op` and answer the reply body exactly as the relay passed it on, or the
        /// error code.
        pub(crate) async fn call(&mut self, op: &str, params: Value) -> Result<String, String> {
            let id = self.next_id;
            self.next_id += 1;
            self.send(json!({"id": id, "op": op, "params": params}))
                .await;
            loop {
                let line = self.line().await.expect("the relay closed the connection");
                #[derive(serde::Deserialize)]
                struct Answer<'a> {
                    id: u64,
                    #[serde(borrow, default)]
                    reply: Option<&'a serde_json::value::RawValue>,
                    #[serde(default)]
                    error: Option<Value>,
                }
                let answer: Answer = serde_json::from_str(&line).unwrap();
                if answer.id != id {
                    continue;
                }
                return match (answer.reply, answer.error) {
                    (Some(reply), _) => Ok(reply.get().to_owned()),
                    (None, Some(error)) => Err(error["code"].as_str().unwrap().to_owned()),
                    _ => panic!("neither a reply nor an error: {line}"),
                };
            }
        }

        async fn watch(&mut self, op: &str) -> u64 {
            let id = self.next_id;
            self.next_id += 1;
            self.send(json!({"id": id, "op": op, "params": {}})).await;
            id
        }

        async fn stop(&mut self, id: u64) {
            self.send(json!({"id": id, "stop": true})).await;
        }

        /// The next watch line, parsed.
        async fn event(&mut self) -> Value {
            serde_json::from_str(&self.line().await.expect("the relay closed the connection"))
                .unwrap()
        }
    }

    fn ids(reply: &str) -> Vec<String> {
        let reply: Value = serde_json::from_str(reply).unwrap();
        reply["result"]["credentials"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["id"].as_str().unwrap().to_owned())
            .collect()
    }

    async fn eventually(what: &str, done: impl Fn() -> bool) {
        let deadline = tokio::time::Instant::now() + WAIT;
        while !done() {
            assert!(tokio::time::Instant::now() < deadline, "never: {what}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn the_opencode2_servers_always_get_the_relay() {
        let dir = tempfile::tempdir().unwrap();
        let (_, ledger) = crate::tests::open(&dir.path().join("store.db"));
        let configured: BTreeMap<String, String> = [
            ("CLAUSTRUM_SUBC_CONNECTION", "/vault/claustrum.json"),
            ("OPENCODE_ANTIGRAVITY_AUTH_VAULT_DIR", "/state/antigravity"),
        ]
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect();
        let host = || {
            crate::opencode2::Opencode2Host::new(
                ledger.clone(),
                crate::opencode2::Config {
                    fork_tools: false,
                    worker_server: false,
                    drain_max_minutes: crate::config::default_drain_max_minutes(),
                    executable: "/opt/opencode".into(),
                    plugin: "/opt/plugin".into(),
                    loader: None,
                    providers: json!({}),
                    hosts: crate::opencode2::Hosts {
                        env: configured.clone(),
                        ..Default::default()
                    },
                },
                dir.path(),
            )
        };
        let vault = || -> Arc<dyn Vault> { StandIn::new() };
        let secrets = crate::module_secrets::Secrets::stand_in();
        let on = host();
        let relay = open_for_hosts(
            dir.path(),
            vault,
            Some(&on),
            &secrets,
            &Arc::new(crate::health::Health::default()),
        )
        .await
        .relay
        .expect("the relay started");
        let expected: BTreeMap<String, String> = [
            ("CORTEXKIT_VAULT_HOST", "thalamus"),
            ("OPENCODE_ANTIGRAVITY_AUTH_VAULT_DIR", "/state/antigravity"),
        ]
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect();
        assert_eq!(on.host_env(), expected);
        assert!(relay.hosted().address.ends_with("vault-relay/relay.sock"));
    }

    /// A relay that can't start leaves the module's start going: the cause
    /// is logged, and the server's plugins get the hosted marker with no relay and no
    /// vault connection, so each refuses vault reads instead of using its own enrollment.
    #[tokio::test(start_paused = true)]
    async fn a_relay_that_cant_start_is_retried_without_removing_the_hosted_marker() {
        let dir = tempfile::tempdir().unwrap();
        let (_, ledger) = crate::tests::open(&dir.path().join("store.db"));
        let configured: BTreeMap<String, String> = [
            ("CLAUSTRUM_SUBC_CONNECTION", "/vault/claustrum.json"),
            ("OPENCODE_ANTIGRAVITY_AUTH_VAULT_DIR", "/state/antigravity"),
        ]
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect();
        let host = crate::opencode2::Opencode2Host::new(
            ledger,
            crate::opencode2::Config {
                fork_tools: false,
                worker_server: false,
                drain_max_minutes: crate::config::default_drain_max_minutes(),
                executable: "/opt/opencode".into(),
                plugin: "/opt/plugin".into(),
                loader: None,
                providers: json!({}),
                hosts: crate::opencode2::Hosts {
                    env: configured,
                    ..Default::default()
                },
            },
            dir.path(),
        );
        // A file where the relay's folder goes: the socket can't be made.
        std::fs::write(dir.path().join("vault-relay"), "").unwrap();
        let (lines, _guard) = crate::logging::tests::Lines::of(&[
            "the vault relay couldn't open; hosts launched without it need another launch for vault access",
        ]);
        let vault = || -> Arc<dyn Vault> { StandIn::new() };
        let health = Arc::new(crate::health::Health::default());
        let opened = open_for_hosts(
            dir.path(),
            vault,
            Some(&host),
            &crate::module_secrets::Secrets::stand_in(),
            &health,
        )
        .await;
        assert!(opened.relay.is_none());
        let launch_vault = opened.hosts.clone();
        assert!(launch_vault.relay().is_none());
        let logged = lines.taken();
        assert_eq!(logged.len(), 1, "{logged:?}");
        assert_eq!(logged[0].target, "vault_relay");
        let cause = &logged[0].fields["error"];
        assert!(
            cause.contains(&format!(
                "{} isn't a folder",
                dir.path().join("vault-relay").display()
            )),
            "{cause}"
        );
        let expected: BTreeMap<String, String> = [
            ("CORTEXKIT_VAULT_HOST", "thalamus"),
            ("OPENCODE_ANTIGRAVITY_AUTH_VAULT_DIR", "/state/antigravity"),
        ]
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect();
        assert_eq!(host.host_env(), expected);

        std::fs::remove_file(dir.path().join("vault-relay")).unwrap();
        let relay = tokio::time::timeout(FIRST_OPEN_RETRY * 2, async {
            loop {
                if let Some(relay) = launch_vault.relay() {
                    return relay;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("the next launch gets a relay");
        assert_eq!(host.host_env(), expected);
        let (launch, _grant) = relay.temporary(vec![crate::vault_relay::share::Plugin::Anthropic]);
        tokio::time::resume();
        let mut client = Client::connect(&launch, "anthropic-auth").await;
        assert!(client
            .call("credential.list_scoped", json!({}))
            .await
            .is_ok());
        let component = &health.report().2["components"]["vault_relay"];
        assert_eq!(component["ready"], true);
        assert!(component["warning"]
            .as_str()
            .unwrap()
            .contains("another launch"));
    }

    #[tokio::test]
    async fn the_relay_folder_and_socket_are_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let (relay, _) = start(dir.path());
        let mode =
            |path: &std::path::Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(
            relay.launch().address,
            dir.path().join("vault-relay/relay.sock").to_str().unwrap()
        );
        assert_eq!(mode(&dir.path().join("vault-relay")), 0o700);
        assert_eq!(mode(&dir.path().join("vault-relay/relay.sock")), 0o600);
        assert_eq!(relay.launch().token.len(), 64);
    }

    /// A person's home can be so deep that no socket fits in the data folder. Plugins reach
    /// the relay all the same, at the same address after a restart.
    #[tokio::test]
    async fn a_data_folder_with_a_long_path_still_has_a_relay() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("a".repeat(60)).join("b".repeat(60));
        std::fs::create_dir_all(&data).unwrap();
        let mut addresses = Vec::new();
        for _ in 0..2 {
            let (relay, _) = start(&data);
            let launch = relay.launch();
            assert!(!launch.address.starts_with(dir.path().to_str().unwrap()));
            Client::connect(&launch, "anthropic-auth").await;
            addresses.push(launch.address);
            drop(relay);
        }
        assert_eq!(addresses[0], addresses[1]);
        let folder = std::path::Path::new(&addresses[0]).parent().unwrap();
        assert!(!folder.exists(), "{} is left", folder.display());
    }

    /// Health tells a person what to change.
    #[test]
    fn health_names_a_path_that_is_too_long() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("a".repeat(120));
        let error = crate::vault_relay::place::Place::open(&data, &[]).unwrap_err();
        let shown = crate::vault_relay::shown(&error);
        assert!(shown.contains("is too long"), "{shown}");
        assert!(shown.contains(data.to_str().unwrap()), "{shown}");
    }

    #[tokio::test]
    async fn a_connection_without_this_starts_token_gets_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let launch = relay.launch();
        let mut wrong = launch.token.clone();
        wrong.replace_range(63.., if wrong.ends_with('0') { "1" } else { "0" });
        for token in [wrong.as_str(), "", &launch.token[..32]] {
            let mut client = Client::open(&launch.address).await;
            client
                .send(json!({"token": token, "plugin": "anthropic-auth"}))
                .await;
            client
                .send(json!({"id": 1, "op": "credential.list_scoped", "params": {}}))
                .await;
            let mut rest = Vec::new();
            let read = tokio::time::timeout(WAIT, client.reader.read_to_end(&mut rest))
                .await
                .unwrap();
            // Closed unanswered: Linux reports the close as a reset when the relay left
            // the request unread.
            match read {
                Ok(_) => assert!(rest.is_empty(), "answered without the token: {rest:?}"),
                Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset),
            }
        }
        assert!(vault.requests.lock().unwrap().is_empty());
        // The right token is answered.
        let mut client = Client::connect(&launch, "anthropic-auth").await;
        assert!(client
            .call("credential.list_scoped", json!({}))
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn each_plugin_lists_exactly_its_share_with_the_vaults_rows_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, _) = start(dir.path());
        let vault_reply: Value = serde_json::from_str(&stand_in::listing()).unwrap();
        for (plugin, share) in SHARES {
            let mut client = Client::connect(&relay.launch(), plugin).await;
            let reply = client
                .call("credential.list_scoped", json!({}))
                .await
                .unwrap();
            assert_eq!(ids(&reply), *share, "{plugin}'s share");
            let reply: Value = serde_json::from_str(&reply).unwrap();
            // Every other field is the vault's, and every row is as the vault wrote it.
            for field in ["view", "grants", "grant_tuples"] {
                assert_eq!(
                    reply["result"][field], vault_reply["result"][field],
                    "{field}"
                );
            }
            for row in reply["result"]["credentials"].as_array().unwrap() {
                let original = ROWS
                    .iter()
                    .map(|row| serde_json::from_str::<Value>(row).unwrap())
                    .find(|original| original["id"] == row["id"])
                    .unwrap();
                assert_eq!(*row, original);
            }
            // Claustrum's own client reads the share as a listing.
            let listed = cortexkit_claustrum_client::decode_list_scoped_reply(reply).unwrap();
            assert_eq!(listed.credentials.len(), share.len());
        }
    }

    #[tokio::test]
    async fn a_pi_grant_never_asks_the_vault_for_another_plugins_share() {
        let dir = tempfile::tempdir().unwrap();
        let vault = StandIn::new();
        let relay = Relay::start(dir.path(), vault.clone()).unwrap();
        let (launch, _grant) = relay
            .hosted()
            .temporary(vec![crate::vault_relay::share::Plugin::Anthropic]);
        for plugin in ["openai-auth", "someone-else-auth"] {
            let mut client = Client::connect(&launch, plugin).await;
            for op in [
                "credential.list_scoped",
                "credential.get_scoped",
                "credential.status",
                "credential.report_auth_failure",
                "credential.report_condition",
                "credential.clear_condition",
                "usage.report_scoped",
                "usage.get",
            ] {
                assert_eq!(
                    client.call(op, json!({})).await.unwrap_err(),
                    "plugin_not_allowed"
                );
            }
            for op in ["auth.watch_scoped", "usage.watch"] {
                let id = client.watch(op).await;
                assert_eq!(
                    client.event().await,
                    json!({"id": id, "end": {"kind": "refused", "code": "plugin_not_allowed"}})
                );
            }
        }
        assert!(
            vault.requests.lock().unwrap().is_empty(),
            "the vault was asked"
        );
        let mut anthropic = Client::connect(&launch, "anthropic-auth").await;
        assert!(anthropic
            .call("credential.list_scoped", json!({}))
            .await
            .is_ok());
    }

    /// The refusals the relay gives are claustrum's: its own client decodes each as the
    /// uniform `not_found`/`permanent`, as it decodes the vault's.
    #[test]
    fn the_relays_refusals_are_claustrums_own() {
        use cortexkit_claustrum_client::{
            decode_credential_reply, decode_credential_status_reply,
            decode_report_auth_failure_reply, CredentialErrorClass,
        };
        let value = |text: &str| serde_json::from_str::<Value>(text).unwrap();
        // Match the vault's refusal examples byte for byte.
        assert_eq!(
            NOT_FOUND,
            "{\"result\":{\"error\":{\"class\":\"permanent\",\"code\":\"not_found\"}}}"
        );
        assert_eq!(
            STATUS_NOT_FOUND,
            "{\"result\":{\"last_error_code\":\"not_found\",\"lease_held\":true,\"ready\":false}}"
        );
        // Claustrum's Rust client reads the vault's `not_found` as an absent credential.
        let error = decode_credential_reply(value(NOT_FOUND)).err().unwrap();
        assert_eq!(error.class, CredentialErrorClass::CredentialAbsent);
        let error = decode_report_auth_failure_reply(value(REPORT_NOT_FOUND)).unwrap_err();
        assert_eq!(error.class, CredentialErrorClass::CredentialAbsent);
        let status = decode_credential_status_reply(value(STATUS_NOT_FOUND)).unwrap();
        assert_eq!(status.last_error_code.as_deref(), Some("not_found"));
        assert!(!status.ready);
    }

    #[tokio::test]
    async fn a_credential_outside_the_share_is_answered_as_an_unknown_one_without_asking() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut anthropic = Client::connect(&relay.launch(), "anthropic-auth").await;
        for outside in [
            "chatgpt:openai",
            "apikey:anthropic",
            "apikey:openai",
            "github_app:example-app",
            "no:such",
        ] {
            let id = json!({"credential_id": outside});
            for op in ["credential.get_scoped", "credential.status"] {
                assert_eq!(
                    anthropic.call(op, id.clone()).await,
                    Ok(if op == "credential.status" {
                        STATUS_NOT_FOUND
                    } else {
                        NOT_FOUND
                    }
                    .into()),
                    "{op} {outside}"
                );
            }
            let report = json!({"credential_id": outside, "provider_status": 401, "record_version": 3, "reporter_source": "direct"});
            assert_eq!(
                anthropic
                    .call("credential.report_auth_failure", report.clone())
                    .await,
                Ok(REPORT_NOT_FOUND.into())
            );
            let usage = json!({"credential_id": outside, "reading": {"provider": "claude"}});
            assert_eq!(
                anthropic.call("usage.report_scoped", usage.clone()).await,
                Ok(NOT_FOUND.into())
            );
        }
        // Only listings went to the vault: nothing about those credentials.
        let methods: Vec<String> = vault
            .requests
            .lock()
            .unwrap()
            .iter()
            .map(|(_, body)| {
                serde_json::from_str::<Value>(body).unwrap()["method"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect();
        assert!(
            methods
                .iter()
                .all(|method| method == "credential.list_scoped"),
            "{methods:?}"
        );
    }

    #[tokio::test]
    async fn an_undecided_vault_share_never_claims_a_credential_is_absent() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut client = Client::connect(&relay.launch(), "anthropic-auth").await;
        let refused = r#"{"result":{"error":{"class":"auth_required","code":"locked"}}}"#;
        *vault.listing.lock().unwrap() = refused.into();
        let id = json!({"credential_id": "oauth:anthropic"});
        for (op, params) in [
            ("credential.get_scoped", id.clone()),
            ("usage.get", json!({})),
            ("credential.list_scoped", json!({})),
        ] {
            assert_eq!(client.call(op, params).await, Ok(refused.into()));
        }

        let mut partial: Value = serde_json::from_str(&stand_in::listing()).unwrap();
        for row in partial["result"]["credentials"].as_array_mut().unwrap() {
            if row["id"] == "oauth:anthropic" {
                row["account_id"] = json!(17);
            }
        }
        *vault.listing.lock().unwrap() = partial.to_string();
        let reply = client
            .call("credential.get_scoped", id.clone())
            .await
            .unwrap();
        let reply: Value = serde_json::from_str(&reply).unwrap();
        assert_eq!(
            reply["result"]["error"],
            json!({"class":"transient","code":"share_unavailable"})
        );
        assert!(vault
            .sent(Service::Claustrum, "credential.get_scoped")
            .is_empty());
        assert!(vault.sent(Service::Insula, "usage.get").is_empty());

        // A login that can't be read takes no other one away.
        let mut other: Value = serde_json::from_str(&stand_in::listing()).unwrap();
        for row in other["result"]["credentials"].as_array_mut().unwrap() {
            if row["id"] != "oauth:anthropic" {
                row["account_id"] = json!(17);
            }
        }
        *vault.listing.lock().unwrap() = other.to_string();
        let listed = client.call("credential.list_scoped", json!({})).await;
        assert!(listed.unwrap().contains("oauth:anthropic"));

        *vault.listing.lock().unwrap() = stand_in::listing();
        let receipt = client.call("credential.get_scoped", id).await.unwrap();
        assert!(receipt.contains("oauth:anthropic"), "{receipt}");
        assert_eq!(
            vault
                .sent(Service::Claustrum, "credential.get_scoped")
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn paid_keys_and_subscriptions_use_only_the_requested_selector_in_their_share() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let cases = [
            ("claustrum-auth", "apikey:openai", "chatgpt:openai"),
            ("claustrum-auth", "apikey:anthropic", "oauth:anthropic"),
            ("openai-auth", "chatgpt:openai", "apikey:openai"),
            ("anthropic-auth", "oauth:anthropic", "apikey:anthropic"),
        ];
        for (plugin, own, other) in cases {
            let mut client = Client::connect(&relay.launch(), plugin).await;
            let get = "credential.get_scoped";
            assert_eq!(
                client.call(get, json!({"credential_id": other})).await,
                Ok(NOT_FOUND.into()),
                "{plugin}: {other}"
            );
            assert_eq!(
                client.call(get, json!({"credential_id": own})).await,
                Ok(stand_in::receipt(own)),
                "{plugin}: {own}"
            );
        }
        let requests = vault.sent(Service::Claustrum, "credential.get_scoped");
        let selectors: Vec<_> = requests
            .iter()
            .map(|request| request["params"]["credential_id"].as_str().unwrap())
            .collect();
        assert_eq!(
            selectors,
            [
                "apikey:openai",
                "apikey:anthropic",
                "chatgpt:openai",
                "oauth:anthropic"
            ]
        );
    }

    #[tokio::test]
    async fn a_receipt_passes_through_field_for_field_with_the_plugins_min_ttl() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut client = Client::connect(&relay.launch(), "anthropic-auth").await;
        let reply = client
            .call(
                "credential.get_scoped",
                json!({"credential_id": "oauth:anthropic", "min_ttl_ms": 300000,
                    "enrollment_token": "tttttttttttttttttttttttttttttttttttttttttttttttttttttttttttttttt"}),
            )
            .await
            .unwrap();
        // Byte for byte what the vault answered.
        assert_eq!(reply, stand_in::receipt("oauth:anthropic"));
        let served = cortexkit_claustrum_client::decode_credential_reply(
            serde_json::from_str(&reply).unwrap(),
        )
        .unwrap();
        assert_eq!(
            served.account_id.as_deref(),
            Some("00000000-0000-4000-8000-000000000000")
        );
        // The request is the fixture's `credential.get_scoped` request under the module's
        // own principal: no enrollment token, the plugin's `min_ttl_ms` unchanged.
        let mut fixture: Value = serde_json::from_str(
            "{\"enrollment_token\":\"tttttttttttttttttttttttttttttttttttttttttttttttttttttttttttttttt\",\"min_ttl_ms\":300000,\"credential_id\":\"oauth:anthropic\"}",
        )
        .unwrap();
        fixture.as_object_mut().unwrap().remove("enrollment_token");
        assert_eq!(
            vault.sent(Service::Claustrum, "credential.get_scoped"),
            [json!({"method": "credential.get_scoped", "params": fixture})]
        );
        // Without one, none is sent.
        client
            .call(
                "credential.get_scoped",
                json!({"credential_id": "oauth:anthropic"}),
            )
            .await
            .unwrap();
        assert_eq!(
            vault.sent(Service::Claustrum, "credential.get_scoped")[1],
            json!({"method": "credential.get_scoped", "params": {"credential_id": "oauth:anthropic"}})
        );
    }

    #[tokio::test]
    async fn failure_and_usage_reports_reach_the_vault_as_the_plugin_made_them() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut client = Client::connect(&relay.launch(), "anthropic-auth").await;
        // The fixture's scoped report, sent with an enrollment token the relay drops.
        let report: Value = serde_json::from_str("{\"credential_id\":\"oauth:anthropic\",\"enrollment_token\":\"tttttttttttttttttttttttttttttttttttttttttttttttttttttttttttttttt\",\"provider_status\":401,\"record_version\":12,\"reporter_source\":\"direct\"}").unwrap();
        assert_eq!(
            client
                .call("credential.report_auth_failure", report.clone())
                .await
                .unwrap(),
            r#"{"result":{"accepted":true}}"#
        );
        let mut expected = report;
        expected.as_object_mut().unwrap().remove("enrollment_token");
        assert_eq!(
            vault.sent(Service::Claustrum, "credential.report_auth_failure"),
            [json!({"method": "credential.report_auth_failure", "params": expected})]
        );
        // For a credential in the share, the reading reaches the vault byte for byte.
        let reading = r#"{"observedAtMs":1793600000000,"provider":"claude","headers":{"anthropic-ratelimit-unified-5h-utilization":"0.41"}}"#;
        client
            .send_raw(&format!(
                r#"{{"id":99,"op":"usage.report_scoped","params":{{"credential_id":"oauth:anthropic","reading":{reading}}}}}"#
            ))
            .await;
        assert_eq!(
            client.line().await.unwrap(),
            r#"{"id":99,"reply":{"result":{"accepted":true}}}"#
        );
        let sent: Vec<String> = vault
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body.contains("usage.report_scoped"))
            .map(|(_, body)| body.clone())
            .collect();
        assert_eq!(
            sent,
            [format!(
                r#"{{"method":"usage.report_scoped","params":{{"credential_id":"oauth:anthropic","reading":{reading}}}}}"#
            )]
        );
    }

    const REPORT_CONDITION: &str = "credential.report_condition";
    const CLEAR_CONDITION: &str = "credential.clear_condition";

    #[tokio::test]
    async fn condition_updates_forward_raw_params_without_the_enrollment_token() {
        let (lines, _guard) = Lines::of(&["an auth plugin updated a credential condition"]);
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut client = Client::connect(&relay.launch(), "antigravity-auth").await;
        // The escapes make a JSON decode/re-encode visible even if the values match.
        let report = r#""credential_id":"antigravity:\u0067oogle","record_version":5,"reason":"provider_verification_\u0072equired","provider_status":403,"action_url":"https:\/\/accounts.google.com/check?q=private""#;
        let clear = r#""credential_id":"antigravity:\u0067oogle","record_version":5"#;
        for (op, params, sample) in [
            (REPORT_CONDITION, report, "report_verification_required"),
            (CLEAR_CONDITION, clear, "clear_applied"),
        ] {
            client
                .send_raw(&format!(
                    r#"{{"id":99,"op":"{op}","params":{{{params},"enrollment_token":"plugin-token"}}}}"#
                ))
                .await;
            let expected = stand_in::condition_reply(sample);
            assert_eq!(
                client.line().await.unwrap(),
                format!(r#"{{"id":99,"reply":{expected}}}"#),
                "{op}"
            );
        }
        let requests = vault.requests.lock().unwrap();
        assert_eq!(
            requests[1..],
            [
                (
                    Service::Claustrum,
                    format!(r#"{{"method":"{REPORT_CONDITION}","params":{{{report}}}}}"#)
                ),
                (
                    Service::Claustrum,
                    format!(r#"{{"method":"{CLEAR_CONDITION}","params":{{{clear}}}}}"#)
                ),
            ]
        );
        let logged = lines.taken();
        assert_eq!(logged.len(), 2, "{logged:?}");
        for (event, (reason, outcome)) in logged.iter().zip([
            ("provider_verification_required", "accepted"),
            ("clear", "cleared"),
        ]) {
            assert_eq!(event.target, "vault_relay");
            assert_eq!(
                event.fields,
                fields(&[
                    ("plugin", "antigravity-auth"),
                    ("credential", "antigravity:google"),
                    ("reason", reason),
                    ("outcome", outcome),
                ])
            );
        }
    }

    #[tokio::test]
    async fn condition_updates_outside_the_plugins_share_do_not_reach_the_vault() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        for plugin in ["anthropic-auth", "unknown-auth"] {
            let mut client = Client::connect(&relay.launch(), plugin).await;
            for (op, sample) in [
                (REPORT_CONDITION, "report_not_found"),
                (CLEAR_CONDITION, "clear_not_found"),
            ] {
                let params = json!({"credential_id": "antigravity:google", "record_version": 5,
                    "reason": "provider_verification_required", "provider_status": 403});
                let expected = if plugin == "anthropic-auth" {
                    Ok(stand_in::condition_reply(sample))
                } else {
                    Err("plugin_not_allowed".into())
                };
                assert_eq!(client.call(op, params).await, expected, "{plugin} {op}");
            }
        }
        let requests = vault.requests.lock().unwrap();
        assert_eq!(requests.len(), 2, "{requests:?}");
        assert!(requests
            .iter()
            .all(|(service, body)| *service == Service::Claustrum
                && serde_json::from_str::<Value>(body).unwrap()["method"]
                    == "credential.list_scoped"));
    }

    #[tokio::test]
    async fn condition_updates_keep_the_vaults_refusals() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut client = Client::connect(&relay.launch(), "antigravity-auth").await;
        let params = json!({"credential_id": "antigravity:google", "record_version": 5,
            "reason": "provider_verification_required", "provider_status": 403});
        for sample in [
            "report_unknown_reason",
            "report_status_refused",
            "report_link_refused",
            "report_not_found",
        ] {
            *vault.condition_report.lock().unwrap() = sample;
            assert_eq!(
                client.call(REPORT_CONDITION, params.clone()).await,
                Ok(stand_in::condition_reply(sample)),
                "{sample}"
            );
        }
        *vault.condition_clear.lock().unwrap() = "clear_not_found";
        assert_eq!(
            client.call(CLEAR_CONDITION, params).await,
            Ok(stand_in::condition_reply("clear_not_found"))
        );
    }

    #[tokio::test]
    async fn a_conditioned_list_row_passes_through_without_rewriting() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let sample: Value = serde_json::from_str(CONDITION_LISTING).unwrap();
        let mut row = sample["listing_condition"]["result"]["credentials"][0].clone();
        // The sample grants this individual credential. Add llm-provider so the row
        // also belongs to the category the relay shares with its plugins.
        row["categories"]
            .as_array_mut()
            .unwrap()
            .push(json!("llm-provider"));
        let row = row
            .to_string()
            .replace(r#""condition":{"#, r#""condition": { "#);
        *vault.listing.lock().unwrap() = format!(
            r#"{{"result":{{"credentials":[{},{row}],"view":"{}","grants":1}}}}"#,
            ROWS[2],
            stand_in::VIEW
        );
        let mut client = Client::connect(&relay.launch(), "antigravity-auth").await;
        let reply = client
            .call("credential.list_scoped", json!({}))
            .await
            .unwrap();
        #[derive(serde::Deserialize)]
        struct Listing<'a> {
            #[serde(borrow)]
            result: ResultRows<'a>,
        }
        #[derive(serde::Deserialize)]
        struct ResultRows<'a> {
            #[serde(borrow)]
            credentials: Vec<&'a RawValue>,
        }
        let listed: Listing<'_> = serde_json::from_str(&reply).unwrap();
        assert_eq!(listed.result.credentials.len(), 1, "{reply}");
        assert_eq!(listed.result.credentials[0].get(), row);
    }

    #[tokio::test]
    async fn a_lost_condition_update_reply_is_unavailable_and_is_not_retried() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut client = Client::connect(&relay.launch(), "antigravity-auth").await;
        client
            .call("credential.list_scoped", json!({}))
            .await
            .unwrap();
        vault.set_unreachable(true);
        let params = json!({"credential_id": "antigravity:google", "record_version": 5,
            "reason": "provider_verification_required", "provider_status": 403});
        for op in [REPORT_CONDITION, CLEAR_CONDITION] {
            assert_eq!(
                client.call(op, params.clone()).await,
                Err("unavailable".into()),
                "{op}"
            );
            assert_eq!(vault.sent(Service::Claustrum, op).len(), 1, "{op}");
        }
    }

    #[tokio::test]
    async fn one_vault_watch_serves_every_plugin_and_each_stops_its_own() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut anthropic = Client::connect(&relay.launch(), "anthropic-auth").await;
        let mut openai = Client::connect(&relay.launch(), "openai-auth").await;
        let first = anthropic.watch("auth.watch_scoped").await;
        let second = openai.watch("auth.watch_scoped").await;
        eventually("both plugins watch", || {
            relay.shared().watching(Service::Claustrum) == 2
        })
        .await;
        assert_eq!(vault.open_watches(Service::Claustrum), 1);
        assert_eq!(
            vault.sent(Service::Claustrum, "auth.watch_scoped"),
            [json!({"method": "auth.watch_scoped", "params": {}})]
        );
        vault.notify(Service::Claustrum, NOTICES[0]);
        for (client, id) in [(&mut anthropic, first), (&mut openai, second)] {
            assert_eq!(
                client.line().await.unwrap(),
                format!(r#"{{"id":{id},"notice":{}}}"#, NOTICES[0])
            );
        }
        // One plugin stopping leaves the other's watch running.
        anthropic.stop(first).await;
        eventually("one plugin watches", || {
            relay.shared().watching(Service::Claustrum) == 1
        })
        .await;
        vault.notify(Service::Claustrum, NOTICES[1]);
        assert_eq!(
            openai.line().await.unwrap(),
            format!(r#"{{"id":{second},"notice":{}}}"#, NOTICES[1])
        );
        assert_eq!(vault.open_watches(Service::Claustrum), 1);
        // A plugin starting its watch now gets the newest notice at once.
        let late = anthropic.watch("auth.watch_scoped").await;
        assert_eq!(
            anthropic.line().await.unwrap(),
            format!(r#"{{"id":{late},"notice":{}}}"#, NOTICES[1])
        );
        assert_eq!(vault.opened.lock().unwrap().len(), 1);
        // The last one to stop closes the vault's watch.
        anthropic.stop(late).await;
        openai.stop(second).await;
        eventually("the vault watch closes", || {
            vault.open_watches(Service::Claustrum) == 0
        })
        .await;
    }

    #[tokio::test]
    async fn a_lost_vault_watch_is_transport_lost_to_every_plugin() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        for end in [End::Lost, End::Ended] {
            let mut anthropic = Client::connect(&relay.launch(), "anthropic-auth").await;
            let mut claustrum = Client::connect(&relay.launch(), "claustrum-auth").await;
            let first = anthropic.watch("auth.watch_scoped").await;
            let second = claustrum.watch("auth.watch_scoped").await;
            eventually("both watch", || {
                relay.shared().watching(Service::Claustrum) == 2
            })
            .await;
            vault.notify(Service::Claustrum, NOTICES[0]);
            anthropic.event().await;
            claustrum.event().await;
            vault.end_watches(Service::Claustrum, end.clone());
            for (client, id) in [(&mut anthropic, first), (&mut claustrum, second)] {
                assert_eq!(
                    client.event().await,
                    json!({"id": id, "end": {"kind": "transport_lost"}}),
                    "{end:?}"
                );
            }
        }
        // A refusal ends it with the vault's own reply.
        let mut client = Client::connect(&relay.launch(), "openai-auth").await;
        let id = client.watch("auth.watch_scoped").await;
        eventually("it watches", || vault.open_watches(Service::Claustrum) == 1).await;
        vault.end_watches(
            Service::Claustrum,
            End::Reply(NOT_FOUND.as_bytes().to_vec()),
        );
        assert_eq!(
            client.event().await,
            json!({"id": id, "end": {"kind": "refused", "reply": serde_json::from_str::<Value>(NOT_FOUND).unwrap()}})
        );
        // A vault unreachable at open is transport_lost too.
        vault.set_unreachable(true);
        let id = client.watch("auth.watch_scoped").await;
        assert_eq!(
            client.event().await,
            json!({"id": id, "end": {"kind": "transport_lost"}})
        );
    }

    #[tokio::test]
    async fn usage_reads_keep_the_plugins_entries_and_every_provider_level_one() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let usage: Value = serde_json::from_str(USAGE).unwrap();
        let entries = |reply: &str| -> Vec<Value> {
            serde_json::from_str::<Value>(reply).unwrap()["result"]
                .as_array()
                .unwrap()
                .clone()
        };
        // The provider-level entry names no account or credential: every plugin gets it.
        let provider_level = usage["result"][4].clone();
        assert!(provider_level.get("account").is_none());
        let mut anthropic = Client::connect(&relay.launch(), "anthropic-auth").await;
        let reply = anthropic.call("usage.get", json!({})).await.unwrap();
        // By account id, never by email: the entry carrying its account's email under
        // another account isn't its.
        assert_eq!(
            entries(&reply),
            [usage["result"][0].clone(), provider_level.clone()]
        );
        assert_eq!(
            serde_json::from_str::<Value>(&reply).unwrap()["completeProviders"],
            usage["completeProviders"]
        );
        let mut openai = Client::connect(&relay.launch(), "openai-auth").await;
        // By credential id.
        assert_eq!(
            entries(&openai.call("usage.get", json!({})).await.unwrap()),
            [usage["result"][1].clone(), provider_level.clone()]
        );
        let mut claustrum = Client::connect(&relay.launch(), "claustrum-auth").await;
        assert_eq!(
            entries(&claustrum.call("usage.get", json!({})).await.unwrap()),
            [provider_level]
        );
        assert_eq!(vault.sent(Service::Insula, "usage.get").len(), 3);
    }

    /// common-auth's `ChangeNoticeReader` (common-auth src/claustrum/watch.ts), which
    /// decides whether a plugin must re-read usage: a notice follows the last one when its
    /// kind is `changed`, its `seq` is one past the last and its `epoch` is the last one's.
    #[derive(Default)]
    struct NoticeReader {
        epoch: Option<String>,
        seq: u64,
    }

    impl NoticeReader {
        fn continuous(&mut self, notice: &Value) -> bool {
            let seq = notice["seq"].as_u64().unwrap();
            let epoch = notice["epoch"].as_str().unwrap().to_owned();
            let continuous = notice["kind"] == "changed"
                && seq == self.seq + 1
                && self.epoch.as_ref().is_none_or(|last| *last == epoch);
            self.epoch = Some(epoch);
            self.seq = seq;
            continuous
        }
    }

    /// The next usage notice `client` gets on watch `id`.
    async fn usage_notice(client: &mut Client, id: u64) -> Value {
        let line = client.event().await;
        assert_eq!(line["id"], id, "{line}");
        line["notice"].clone()
    }

    /// `upstream` as the relay forwards it as the plugin's notice number `seq`: every
    /// field as insula sent it but the number, and without its provider and account when
    /// `stripped`.
    fn renumbered(upstream: &str, seq: u64, stripped: bool) -> Value {
        let mut notice: Value = serde_json::from_str(upstream).unwrap();
        notice["seq"] = json!(seq);
        if stripped {
            let fields = notice.as_object_mut().unwrap();
            fields.remove("provider");
            fields.remove("account");
        }
        notice
    }

    fn usage_notice_for(account: Option<&str>, epoch: &str, seq: u64) -> String {
        let mut notice = json!({"epoch": epoch, "kind": "changed", "seq": seq});
        if let Some(account) = account {
            notice["provider"] = json!("claude");
            notice["account"] = json!(account);
        }
        notice.to_string()
    }

    const ANTHROPIC_ACCOUNT: &str = "00000000-0000-4000-8000-000000000000";
    const CLAUSTRUM_ACCOUNT: &str = "11111111-1111-4111-8111-111111111111";
    const NOBODYS_ACCOUNT: &str = "99999999-9999-4999-8999-999999999999";

    #[tokio::test]
    async fn each_plugin_numbers_its_usage_notices_without_gaps() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut anthropic = Client::connect(&relay.launch(), "anthropic-auth").await;
        let mut claustrum = Client::connect(&relay.launch(), "claustrum-auth").await;
        let first = anthropic.watch("usage.watch").await;
        let second = claustrum.watch("usage.watch").await;
        eventually("both watch", || {
            relay.shared().watching(Service::Insula) == 2
        })
        .await;
        // One insula watch for both.
        assert_eq!(vault.open_watches(Service::Insula), 1);
        assert_eq!(
            vault.sent(Service::Insula, "usage.watch"),
            [json!({"method": "usage.watch"})]
        );
        // Notices about each plugin's accounts and nobody's, interleaved, and one about a
        // provider with no account, which both get.
        let provider_level = r#"{"epoch":"e1","kind":"changed","provider":"gemini","seq":7}"#;
        let upstream = [
            usage_notice_for(None, "e1", 1),
            usage_notice_for(Some(ANTHROPIC_ACCOUNT), "e1", 2),
            usage_notice_for(Some(CLAUSTRUM_ACCOUNT), "e1", 3),
            usage_notice_for(Some(NOBODYS_ACCOUNT), "e1", 4),
            usage_notice_for(Some(ANTHROPIC_ACCOUNT), "e1", 5),
            usage_notice_for(Some(CLAUSTRUM_ACCOUNT), "e1", 6),
            provider_level.to_owned(),
            usage_notice_for(Some(ANTHROPIC_ACCOUNT), "e1", 8),
        ];
        for notice in &upstream {
            vault.notify(Service::Insula, notice);
        }
        for (client, id, theirs) in [
            (&mut anthropic, first, &[0, 1, 4, 6, 7][..]),
            (&mut claustrum, second, &[0, 2, 5, 6][..]),
        ] {
            let mut reader = NoticeReader::default();
            for (number, index) in theirs.iter().enumerate() {
                let notice = usage_notice(client, id).await;
                assert_eq!(
                    notice,
                    renumbered(&upstream[*index], number as u64 + 1, false)
                );
                // Every notice follows the last one, so nothing makes the plugin
                // re-read; its first names no provider, so it reads usage once.
                assert!(reader.continuous(&notice), "{notice}");
                if number == 0 {
                    assert!(notice.get("provider").is_none(), "{notice}");
                }
            }
        }
        vault.end_watches(Service::Insula, End::Refused("usage_watch_limit".into()));
        assert_eq!(
            claustrum.event().await,
            json!({"id": second, "end": {"kind": "refused", "code": "usage_watch_limit"}})
        );
    }

    #[tokio::test]
    async fn usage_notices_lost_before_the_relay_leave_a_gap_for_every_plugin() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut anthropic = Client::connect(&relay.launch(), "anthropic-auth").await;
        let mut claustrum = Client::connect(&relay.launch(), "claustrum-auth").await;
        // A listing for the relay to place notices by.
        anthropic.call("usage.get", json!({})).await.unwrap();
        let first = anthropic.watch("usage.watch").await;
        eventually("it watches", || vault.open_watches(Service::Insula) == 1).await;
        let opening = usage_notice_for(None, "e1", 1);
        let anthropics = usage_notice_for(Some(ANTHROPIC_ACCOUNT), "e1", 2);
        vault.notify(Service::Insula, &opening);
        vault.notify(Service::Insula, &anthropics);
        assert_eq!(
            usage_notice(&mut anthropic, first).await,
            renumbered(&opening, 1, false)
        );
        assert_eq!(
            usage_notice(&mut anthropic, first).await,
            renumbered(&anthropics, 2, false)
        );
        // A plugin that starts watching now gets the newest notice as its first, naming
        // nothing, so it reads usage.
        let second = claustrum.watch("usage.watch").await;
        assert_eq!(
            usage_notice(&mut claustrum, second).await,
            renumbered(&anthropics, 1, true)
        );
        let mut readers = [NoticeReader::default(), NoticeReader::default()];
        readers[0].seq = 2;
        readers[0].epoch = Some("e1".into());
        readers[1].seq = 1;
        readers[1].epoch = Some("e1".into());
        // insula's sequence skips 3: both plugins see a gap, the one the notice isn't about
        // without its account.
        let claustrums = usage_notice_for(Some(CLAUSTRUM_ACCOUNT), "e1", 4);
        vault.notify(Service::Insula, &claustrums);
        let notice = usage_notice(&mut anthropic, first).await;
        assert_eq!(notice, renumbered(&claustrums, 4, true));
        assert!(!readers[0].continuous(&notice));
        let notice = usage_notice(&mut claustrum, second).await;
        assert_eq!(notice, renumbered(&claustrums, 3, false));
        assert!(!readers[1].continuous(&notice));
        // Then on without gaps.
        let next = usage_notice_for(Some(ANTHROPIC_ACCOUNT), "e1", 5);
        vault.notify(Service::Insula, &next);
        let notice = usage_notice(&mut anthropic, first).await;
        assert_eq!(notice, renumbered(&next, 5, false));
        assert!(readers[0].continuous(&notice));
        // A new epoch (insula restarted) is a gap for both.
        let restarted = usage_notice_for(Some(ANTHROPIC_ACCOUNT), "e2", 1);
        vault.notify(Service::Insula, &restarted);
        let notice = usage_notice(&mut anthropic, first).await;
        assert_eq!(notice, renumbered(&restarted, 7, false));
        assert!(!readers[0].continuous(&notice));
        let notice = usage_notice(&mut claustrum, second).await;
        assert_eq!(notice, renumbered(&restarted, 5, true));
        assert!(!readers[1].continuous(&notice));
    }

    #[tokio::test]
    async fn a_usage_notice_the_relay_cant_place_is_a_gap_without_its_account() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut anthropic = Client::connect(&relay.launch(), "anthropic-auth").await;
        let first = anthropic.watch("usage.watch").await;
        eventually("it watches", || vault.open_watches(Service::Insula) == 1).await;
        // No listing was read, and none can be now.
        vault.set_unreachable(true);
        let opening = usage_notice_for(None, "e1", 1);
        let unplaced = usage_notice_for(Some(ANTHROPIC_ACCOUNT), "e1", 2);
        vault.notify(Service::Insula, &opening);
        vault.notify(Service::Insula, &unplaced);
        assert_eq!(
            usage_notice(&mut anthropic, first).await,
            renumbered(&opening, 1, false)
        );
        assert_eq!(
            usage_notice(&mut anthropic, first).await,
            renumbered(&unplaced, 3, true)
        );
    }

    #[tokio::test]
    async fn an_unreachable_vault_reads_as_unavailable() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut client = Client::connect(&relay.launch(), "anthropic-auth").await;
        vault.set_unreachable(true);
        for (op, params) in [
            ("credential.list_scoped", json!({})),
            (
                "credential.get_scoped",
                json!({"credential_id": "oauth:anthropic"}),
            ),
            ("usage.get", json!({})),
        ] {
            assert_eq!(
                client.call(op, params).await.unwrap_err(),
                "unavailable",
                "{op}"
            );
        }
    }

    /// "No login" decides which models the chats of a computer are offered, so it is said only
    /// from a listing that the vault still stands by.
    #[tokio::test]
    async fn a_provider_has_no_login_only_when_a_current_listing_says_so() {
        use super::super::share::Plugin;
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let hosted = relay.hosted();
        let mut client = Client::connect(&relay.launch(), "openai-auth").await;
        let none = |plugin, provider| hosted.has_no_login(plugin, provider);
        let no_claude = || none(Plugin::Anthropic, "anthropic");
        assert!(!no_claude(), "nothing was listed yet");
        let refused = r#"{"result":{"error":{"class":"transient","code":"locked"}}}"#;
        let empty = r#"{"result":{"credentials":[],"grants":1,"view":"empty"}}"#;
        for (listing, expected) in [
            (stand_in::listing().as_str(), false),
            (empty, true),
            (refused, false),
        ] {
            *vault.listing.lock().unwrap() = listing.to_owned();
            let _ = client.call("credential.list_scoped", json!({})).await;
            assert_eq!(no_claude(), expected, "{listing}");
        }
        let only_claude = json!({"result": {"credentials":
            [serde_json::from_str::<Value>(stand_in::ROWS[4]).unwrap()], "view": "one"}});
        *vault.listing.lock().unwrap() = only_claude.to_string();
        let _ = client.call("credential.list_scoped", json!({})).await;
        assert!(!no_claude() && none(Plugin::OpenAi, "openai"));
        assert!(none(Plugin::Claustrum, "deepseek"));

        // One API key says nothing about the providers of the others.
        let key = |provider: &str, state: &str| {
            json!({"id": format!("apikey:{provider}"), "type": "apikey", "auth_method": "apikey",
                "categories": ["llm-provider"], "provider_ids": [provider], "state": state})
        };
        let keys = json!({"result": {"view": "keys", "credentials":
            [key("deepseek", "active"), key("google", "active"), key("xai", "retired")]}});
        *vault.listing.lock().unwrap() = keys.to_string();
        let _ = client.call("credential.list_scoped", json!({})).await;
        for (provider, expected) in [
            ("deepseek", false),
            ("google-platform", false),
            ("openrouter", true),
            ("xai", true),
        ] {
            assert_eq!(none(Plugin::Claustrum, provider), expected, "{provider}");
        }
    }

    #[tokio::test]
    async fn a_credential_added_since_the_last_listing_is_found() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut client = Client::connect(&relay.launch(), "anthropic-auth").await;
        client
            .call("credential.list_scoped", json!({}))
            .await
            .unwrap();
        let added = r#"{"account_id":"22222222-2222-4222-8222-222222222222","auth_method":"oauth","categories":["anthropic-native","llm-provider"],"id":"oauth:anthropic:second","operations":["read"],"provider_ids":["anthropic"],"record_version":1,"refresh_adapter":"anthropic","serves":["anthropic"],"state":"active","type":"oauth"}"#;
        *vault.listing.lock().unwrap() =
            stand_in::listing().replacen("[", &format!("[{added},"), 1);
        vault.receipts.lock().unwrap().insert(
            "oauth:anthropic:second".into(),
            stand_in::receipt("oauth:anthropic:second"),
        );
        assert_eq!(
            client
                .call(
                    "credential.get_scoped",
                    json!({"credential_id": "oauth:anthropic:second"})
                )
                .await
                .unwrap(),
            stand_in::receipt("oauth:anthropic:second")
        );
    }

    #[tokio::test]
    async fn scoped_lookup_uses_the_current_listing_after_the_last_auth_watch_stops() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut client = Client::connect(&relay.launch(), "anthropic-auth").await;
        let watch = client.watch("auth.watch_scoped").await;
        eventually("the vault watch opened", || {
            vault.open_watches(Service::Claustrum) == 1
        })
        .await;
        vault.notify(Service::Claustrum, stand_in::NOTICES[0]);
        assert_eq!(client.event().await["id"], watch);
        client.stop(watch).await;
        eventually("the last vault watch closed", || {
            vault.open_watches(Service::Claustrum) == 0
        })
        .await;

        let mut listing: Value = serde_json::from_str(&stand_in::listing()).unwrap();
        let changed: Value = serde_json::from_str(stand_in::NOTICES[1]).unwrap();
        listing["result"]["view"] = changed["view"].clone();
        *vault.listing.lock().unwrap() = listing.to_string();
        client
            .call("credential.list_scoped", json!({}))
            .await
            .unwrap();
        assert_eq!(
            client
                .call(
                    "credential.get_scoped",
                    json!({"credential_id": "oauth:anthropic"})
                )
                .await
                .unwrap(),
            stand_in::receipt("oauth:anthropic"),
            "the closed watch's revision must not override a current listing"
        );
    }

    #[tokio::test]
    async fn a_new_vault_view_invalidates_a_previously_shared_credential() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut client = Client::connect(&relay.launch(), "anthropic-auth").await;
        client
            .call("credential.list_scoped", json!({}))
            .await
            .unwrap();
        let watch = client.watch("auth.watch_scoped").await;
        eventually("the vault watch opened", || {
            vault.open_watches(Service::Claustrum) == 1
        })
        .await;
        let notice = stand_in::NOTICES[0];
        let changed: Value = serde_json::from_str(notice).unwrap();
        let mut listing: Value = serde_json::from_str(&stand_in::listing()).unwrap();
        listing["result"]["view"] = changed["view"].clone();
        for row in listing["result"]["credentials"].as_array_mut().unwrap() {
            if row["id"] == "oauth:anthropic" {
                row["refresh_adapter"] = json!("other");
            }
        }
        // Claustrum still serves the credential to the module under the same id.
        *vault.listing.lock().unwrap() = listing.to_string();
        vault.notify(Service::Claustrum, notice);
        let forwarded: Value = serde_json::from_str(&client.line().await.unwrap()).unwrap();
        assert_eq!(forwarded["id"], watch);
        let reply = client
            .call(
                "credential.get_scoped",
                json!({"credential_id":"oauth:anthropic"}),
            )
            .await
            .unwrap();
        assert_eq!(
            reply,
            server::NOT_FOUND,
            "the previous share was still authorized"
        );
        assert!(vault
            .sent(Service::Claustrum, "credential.get_scoped")
            .is_empty());
    }

    #[tokio::test]
    async fn a_restart_closes_the_socket_and_the_next_start_takes_only_its_own_token() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let old = relay.launch();
        let mut client = Client::connect(&old, "anthropic-auth").await;
        let watch = client.watch("auth.watch_scoped").await;
        eventually("it watches", || vault.open_watches(Service::Claustrum) == 1).await;
        relay.shutdown();
        // The plugin hears its watch lost, then sees its connection closed, and the
        // vault's watch is closed.
        let mut seen = Vec::new();
        while let Some(line) = client.line().await {
            seen.push(line);
        }
        assert!(
            seen.iter()
                .all(|line| *line
                    == format!(r#"{{"end":{{"kind":"transport_lost"}},"id":{watch}}}"#)),
            "{seen:?}"
        );
        eventually("the vault watch closes", || {
            vault.open_watches(Service::Claustrum) == 0
        })
        .await;
        let (relay, _) = start(dir.path());
        let new = relay.launch();
        assert_eq!(new.address, old.address);
        assert_ne!(new.token, old.token);
        let mut stale = Client::open(&new.address).await;
        stale
            .send(json!({"token": old.token, "plugin": "anthropic-auth"}))
            .await;
        assert_eq!(stale.line().await, None);
        let mut client = Client::connect(&new, "anthropic-auth").await;
        assert!(client
            .call("credential.list_scoped", json!({}))
            .await
            .is_ok());
    }

    async fn refuses_bearer(launch: &Launch) {
        let mut client = Client::open(&launch.address).await;
        client
            .send(json!({"token": launch.token, "plugin": "anthropic-auth"}))
            .await;
        assert_eq!(client.line().await, None);
    }

    fn holder_record(name: &str) -> thalamus_holder::record::HolderRecord {
        use thalamus_holder::record::*;
        let identity = thalamus_harness::process_identity::read_identity(std::process::id())
            .unwrap()
            .unwrap();
        HolderRecord {
            version: RECORD_VERSION,
            host_id: name.into(),
            holder: HolderEntry {
                identity: identity.clone(),
                exe_digest: String::new(),
                protocol: thalamus_holder::protocol::HOLDER_PROTOCOL.into(),
            },
            keeper: None,
            host: Some(HostEntry {
                identity,
                kind: "pi".into(),
                launched_at_ms: None,
            }),
            control_endpoint: "127.0.0.1:1".into(),
            launch_digest: String::new(),
            digest_algorithm: None,
            relay_provisioned: true,
            plugin: PluginEntry::default(),
            highest_generation: 1,
            instance: None,
            pi: None,
            pin: "/proc/self/exe".into(),
            stopped: false,
            exit_reason: None,
            exit_status: None,
        }
    }

    fn record_as_gone(root: &std::path::Path, record: &mut thalamus_holder::record::HolderRecord) {
        use thalamus_holder::record::*;
        record.holder.identity.start.push_str("-former");
        record
            .host
            .as_mut()
            .unwrap()
            .identity
            .start
            .push_str("-former");
        let holders = thalamus_holder::holders_dir(root);
        private_dir(&holders).unwrap();
        write_record(&record_path(&holders, &record.host_id), record).unwrap();
    }

    const TEST_HOLDER_SECRET: &str = "test holder secret";

    async fn save_grant(secrets: &crate::module_secrets::Secrets, host: &str, launch: &Launch) {
        let saved = capability::Saved {
            bearer: capability::hash(&launch.token),
            holder: capability::hash(TEST_HOLDER_SECRET),
            plugins: vec![share::Plugin::Anthropic],
            proxy: None,
        };
        secrets
            .put(
                &crate::module_secrets::relay_name(host),
                &serde_json::to_vec(&saved).unwrap(),
                None,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_host_proven_gone_revokes_its_connected_and_unconnected_clients() {
        let dir = tempfile::tempdir().unwrap();
        let secrets = crate::module_secrets::Secrets::stand_in();
        let vault = StandIn::new();
        let relay = Relay::start(dir.path(), vault.clone()).unwrap();
        let hosted = relay.hosted();
        secrets.set_relay(hosted.clone());
        let launch = hosted.mint();
        let mut record = holder_record("pi-retired");
        save_grant(&secrets, &record.host_id, &launch).await;
        secrets
            .restore_relay(&record, TEST_HOLDER_SECRET)
            .await
            .unwrap();
        let mut client = Client::connect(&launch, "anthropic-auth").await;
        client.watch("auth.watch_scoped").await;
        eventually("it watches", || vault.open_watches(Service::Claustrum) == 1).await;

        // A different Pi's connection stays live when this one is retired.
        let (other_launch, _other_grant) =
            hosted.temporary(vec![crate::vault_relay::share::Plugin::Anthropic]);
        let mut other = Client::connect(&other_launch, "anthropic-auth").await;
        record_as_gone(dir.path(), &mut record);
        secrets.prune_gone(dir.path()).await;
        assert!(secrets
            .get(&crate::module_secrets::relay_name(&record.host_id))
            .await
            .unwrap()
            .is_none());
        assert!(client.line().await.is_none());
        refuses_bearer(&launch).await;
        assert!(other
            .call("credential.list_scoped", json!({}))
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn a_restart_reinstalls_only_the_adopted_hosts_restricted_grant() {
        let dir = tempfile::tempdir().unwrap();
        let secrets = crate::module_secrets::Secrets::stand_in();
        let relay = Relay::start(dir.path(), StandIn::new()).unwrap();
        let hosted = relay.hosted();
        secrets.set_relay(hosted.clone());
        let survivor = holder_record("pi-carried");
        let mut gone = holder_record("pi-gone");
        let carried_launch = hosted.mint();
        let gone_launch = hosted.mint();
        assert_ne!(carried_launch.token, gone_launch.token);
        for (record, launch) in [(&survivor, &carried_launch), (&gone, &gone_launch)] {
            save_grant(&secrets, &record.host_id, launch).await;
            secrets
                .restore_relay(record, TEST_HOLDER_SECRET)
                .await
                .unwrap();
            Client::connect(launch, "anthropic-auth").await;
        }
        record_as_gone(dir.path(), &mut gone);
        drop(relay);
        let secrets = secrets.new_instance();
        secrets.prune_gone(dir.path()).await;
        let relay = Relay::start(dir.path(), StandIn::new()).unwrap();
        secrets.set_relay(relay.hosted());
        refuses_bearer(&carried_launch).await;
        secrets
            .restore_relay(&survivor, "a different holder's control secret")
            .await
            .unwrap();
        refuses_bearer(&carried_launch).await;
        secrets
            .restore_relay(&survivor, TEST_HOLDER_SECRET)
            .await
            .unwrap();
        let mut carried = Client::connect(&carried_launch, "anthropic-auth").await;
        assert!(carried
            .call("credential.list_scoped", json!({}))
            .await
            .is_ok());
        let mut denied = Client::connect(&carried_launch, "openai-auth").await;
        assert_eq!(
            denied
                .call("credential.list_scoped", json!({}))
                .await
                .unwrap_err(),
            "plugin_not_allowed"
        );
        secrets
            .restore_relay(&gone, TEST_HOLDER_SECRET)
            .await
            .unwrap();
        refuses_bearer(&gone_launch).await;
    }

    #[tokio::test(start_paused = true)]
    async fn an_unreadable_opencode_relay_grant_delays_the_drain_comparison() {
        use crate::holder_launch::compat::{Compat, Digests, Verdict, READ_AGAIN_FOR};
        use crate::module_secrets::{memory::Memory, relay_name, Secrets};
        let dir = tempfile::tempdir().unwrap();
        let id = crate::opencode2::held::HOST_ID;
        let mut record = holder_record(id);
        let digests = Digests {
            algorithm: crate::holder_launch::digest::ALGORITHM.into(),
            launch: "same-launch".into(),
            plugin: "same-plugin".into(),
        };
        record.digest_algorithm = Some(digests.algorithm.clone());
        record.launch_digest = digests.launch.clone();
        record.plugin.digest = digests.plugin.clone();
        let mut compat = Compat::this_build();
        compat.digests.insert(id.into(), digests.into());
        compat.source = Some(crate::holder_launch::digest::source(
            dir.path(),
            Arc::new(crate::config::LaunchConfig {
                opencode2: Some(
                    serde_json::from_value(json!({"executable":"opencode", "plugin":"plugin"}))
                        .unwrap(),
                ),
                ..Default::default()
            }),
        ));
        let memory = Arc::new(Memory::default());
        let secrets = Secrets::new(memory.clone());
        let relay = Relay::start(dir.path(), StandIn::new()).unwrap();
        let hosted = relay.hosted();
        let launch = hosted.mint();
        secrets.set_relay(hosted);
        save_grant(&secrets, id, &launch).await;

        let check = || async {
            compat.check_relay_read(
                &record,
                secrets.restore_relay(&record, TEST_HOLDER_SECRET).await,
            )
        };
        *memory.damaged.lock().unwrap() = Some(relay_name(id));
        assert!(check()
            .await
            .unwrap_err()
            .contains("relay grant can't be read"));
        assert!(secrets.relay_grant(id).is_none());
        assert_eq!(
            compat.verdict(&record),
            Verdict::Adopt,
            "no drain was recorded"
        );

        tokio::time::advance(READ_AGAIN_FOR / 2).await;
        *memory.damaged.lock().unwrap() = None;
        check().await.unwrap();
        assert!(secrets.relay_grant(id).is_some());
        assert_eq!(compat.verdict(&record), Verdict::Adopt);

        secrets.revoke_relay(id);
        *memory.damaged.lock().unwrap() = Some(relay_name(id));
        assert!(check().await.is_err());
        tokio::time::advance(READ_AGAIN_FOR).await;
        check().await.unwrap();
        assert!(secrets.relay_grant(id).is_none());
        assert!(
            matches!(compat.verdict(&record), Verdict::Drain(reason) if reason.contains("vault relay"))
        );
    }

    #[tokio::test]
    async fn the_old_shared_relay_token_is_refused() {
        use thalamus_holder::record::*;
        let dir = tempfile::tempdir().unwrap();
        let record = holder_record("pi-carried");
        let holders = thalamus_holder::holders_dir(dir.path());
        private_dir(&holders).unwrap();
        write_record(&record_path(&holders, &record.host_id), &record).unwrap();
        let secrets = crate::module_secrets::Secrets::stand_in();
        let legacy = thalamus_holder::secret::random_hex(32);
        secrets
            .put("vault-relay.token", legacy.as_bytes(), None)
            .await
            .unwrap();
        let relay = open_for_hosts(
            dir.path(),
            || StandIn::new(),
            None,
            &secrets,
            &Arc::new(crate::health::Health::default()),
        )
        .await
        .relay
        .unwrap();
        refuses_bearer(&Launch {
            address: relay.hosted().address,
            token: legacy,
        })
        .await;
    }

    /// The canary for turning the relay on: one read through a running module's relay,
    /// with the live vault behind it. Give it the relay's address and token
    /// (`THALAMUS_VAULT_RELAY`, `THALAMUS_VAULT_RELAY_TOKEN`, as the OpenCode 2 server's
    /// launch environment carries them) and, optionally, the plugin to read as
    /// (`VAULT_RELAY_CANARY_PLUGIN`, `anthropic-auth` by default). It prints the share's
    /// credential ids and one receipt's record version and account, never material.
    #[tokio::test]
    #[ignore = "reads the live vault through a running module's relay"]
    async fn canary_reads_through_a_running_relay() {
        let variable = |name: &str| {
            std::env::var(name).unwrap_or_else(|_| panic!("set {name} to the running relay's"))
        };
        let launch = Launch {
            address: variable(ADDRESS_ENV),
            token: variable(TOKEN_ENV),
        };
        let plugin =
            std::env::var("VAULT_RELAY_CANARY_PLUGIN").unwrap_or_else(|_| "anthropic-auth".into());
        let mut client = Client::connect(&launch, &plugin).await;
        let listing = client
            .call("credential.list_scoped", json!({}))
            .await
            .expect("the relay answered the listing");
        let listed = cortexkit_claustrum_client::decode_list_scoped_reply(
            serde_json::from_str(&listing).unwrap(),
        )
        .expect("the vault listed the share");
        let ids: Vec<&str> = listed
            .credentials
            .iter()
            .map(|row| row.id.as_str())
            .collect();
        println!("{plugin}'s share: {ids:?}");
        let first = *ids.first().expect("the share holds a credential");
        let receipt = client
            .call(
                "credential.get_scoped",
                json!({"credential_id": first, "min_ttl_ms": 300000}),
            )
            .await
            .expect("the relay answered the read");
        let served = cortexkit_claustrum_client::decode_credential_reply(
            serde_json::from_str(&receipt).unwrap(),
        )
        .expect("the vault served the credential");
        println!(
            "{first}: record version {}, account {:?}",
            served.record_version, served.account_id
        );
    }

    #[tokio::test]
    async fn the_relay_asks_the_vault_only_what_the_design_allows() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut client = Client::connect(&relay.launch(), "anthropic-auth").await;
        for op in [
            "credential.get",
            "credential.sign",
            "admin.enroll_approve",
            "auth.enroll_propose",
        ] {
            assert_eq!(
                client
                    .call(op, json!({"credential_id": "oauth:anthropic"}))
                    .await
                    .unwrap_err(),
                "unknown_method"
            );
        }
        assert!(vault.requests.lock().unwrap().is_empty());
    }
}
